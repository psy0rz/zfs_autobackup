from __future__ import annotations

import os
import select
import subprocess
from typing import Any, Callable, List, Sequence, Union, cast

from .CmdPipe import CmdPipe, CmdItem
from .LogStub import LogStub

try:
    from shlex import quote as cmd_quote
except ImportError:
    from pipes import quote as cmd_quote


# one part of a command: a string, or ExecuteNode.PIPE
CommandPart = Union[str, int]

# output of a command: a list of lines, or with tab_split a list of fields for each line
OutputLines = Union[List[str], List[List[str]]]


class ExecuteError(Exception):
    pass


class SshError(Exception):
    """Ssh itself failed, so we don't know if the command was executed.

    This is not an ExecuteError on purpose: code that expects that a command can fail should not hide this.
    """


class ExecuteNode(LogStub):
    """an endpoint to execute local or remote commands via ssh"""

    PIPE = 1

    # Linux refuses an argument of 128 KiB or more, and the command line for a shell or for ssh is only one argument.
    MAX_COMMAND_LINE_BYTES = 100 * 1024

    def __init__(self, ssh_config: str | None = None, ssh_to: str | None = None, readonly: bool = False,
                 debug_output: bool = False) -> None:
        """ssh_config: custom ssh config
           ssh_to: server you want to ssh to. none means local
           readonly: only execute commands that don't make any changes (useful for testing-runs)
           debug_output: show output and exit codes of commands in debugging output.
        """

        self.ssh_config = ssh_config
        self.ssh_to = ssh_to
        self.readonly = readonly
        self.debug_output = debug_output

    def __repr__(self) -> str:
        if self.ssh_to is None:
            return "(local)"
        else:
            return self.ssh_to

    def _parse_stdout(self, line: str) -> None:
        """parse stdout. can be overridden in subclass"""
        if self.debug_output:
            self.debug("STDOUT > " + line.rstrip())

    def _parse_stderr(self, line: str, hide_errors: bool) -> None:
        """parse stderr. can be overridden in subclass"""
        if hide_errors:
            self.debug("STDERR > " + line.rstrip())
        else:
            self.error("STDERR > " + line.rstrip())

    def _quote(self, cmd: CommandPart) -> str:
        """return quoted version of command. if it has value PIPE it will add an actual | """
        if cmd == self.PIPE:
            return ('|')
        else:
            return cmd_quote(cast("str", cmd))

    def _shell_cmd(self, cmd: Sequence[CommandPart], cwd: str | None) -> list[str]:
        """prefix specified ssh shell to command and escape shell characters"""

        ret: list[str] = []

        # add remote shell
        if not self.is_local():
            # note: dont escape this part (executed directly without shell)
            ret = ["ssh"]

            if self.ssh_config is not None:
                ret.extend(["-F", self.ssh_config])

            ret.append(self.ssh_to)

        # note: DO escape from here, executed in either local or remote shell.

        shell_str = ""

        # add cwd change?
        if cwd is not None:
            shell_str = shell_str + "cd " + self._quote(cwd) + "; "

        shell_str = shell_str + " ".join(map(self._quote, cmd))

        ret.append(shell_str)

        return ret

    def is_local(self) -> bool:
        return self.ssh_to is None

    def run(self, cmd: Sequence[CommandPart], inp: CmdPipe | str | None = None, tab_split: bool = False,
            valid_exitcodes: list[int] | None = None, readonly: bool = False, hide_errors: bool = False,
            return_stderr: bool = False, pipe: bool = False, return_all: bool = False, cwd: str | None = None
            ) -> OutputLines | tuple[OutputLines, OutputLines] | tuple[OutputLines, OutputLines, int | None] | CmdPipe:
        """run a command on the node , checks output and parses/handle output and returns it

        Takes care of proper quoting/escaping/ssh and logging of stdout/err/exit codes.

        Either uses a local shell (sh -c) or remote shell (ssh) to execute the command.
        Therefore the command can have stuff like actual pipes in it, if you dont want to use pipe=True to pipe stuff.

        If the command is too long for that, a shell reads it from stdin. (not possible in combination with inp or pipe)

        Exit code 255 of a remote command raises a SshError, also if all exit codes are accepted. (except with pipe=True)
        Its not allowed in valid_exitcodes. If the command itself can also return 255, then use a PIPE to cat to hide its
        exit code.

        :param cmd: the actual command, should be a list, where the first item is the command
                    and the rest are parameters. use ExecuteNode.PIPE to add an unescaped |
                    (if you want to use system piping instead of python piping)
        :param pipe: return CmdPipe instead of executing it. (pipe this into another run() command via inp=...)
        :param inp: Can be None, a string or a CmdPipe that was previously returned.
        :param tab_split: split tabbed files in output into a list
        :param valid_exitcodes: list of valid exit codes for this command. Use [] to accept all exit codes. Default [0]
        :param readonly: make this True if the command doesn't make any changes and is safe to execute in testmode
        :param hide_errors: don't show stderr output as error, instead show it as debugging output (use to hide expected errors)
        :param return_stderr: return both stdout and stderr as a tuple. (normally only returns stdout)
        :param return_all: return both stdout and stderr and exit_code as a tuple. (normally only returns stdout)
        :param cwd: Change current working directory before executing command.
        """

        shell_cmd = self._shell_cmd(cmd, cwd)
        command_line = shell_cmd[-1]
        # NOTE: only if its necessary, because the ssh server could be configured to only allow zfs commands
        is_command_line_from_stdin = (len(command_line.encode('utf-8')) > self.MAX_COMMAND_LINE_BYTES
                                      and inp is None and not pipe)
        if is_command_line_from_stdin:
            shell_cmd[-1] = "sh"
            inp = command_line + "\n"

        # create new pipe?
        if not isinstance(inp, CmdPipe):
            cmd_pipe = CmdPipe(self.readonly, inp)
        else:
            # add stuff to existing pipe
            cmd_pipe = inp

        # stderr parser
        error_lines: list[Any] = []
        last_error_line = ""

        def stderr_handler(line: str) -> None:
            nonlocal last_error_line
            last_error_line = line.rstrip()
            if tab_split:
                error_lines.append(line.rstrip().split('\t'))
            else:
                error_lines.append(line.rstrip())
            self._parse_stderr(line, hide_errors)

        # exit code hanlder
        if valid_exitcodes is None:
            valid_exitcodes = [0]
        elif 255 in valid_exitcodes:
            # also for local commands, otherwise we only notice the mistake when somebody uses ssh
            raise ValueError("Exit code 255 can't be valid, because ssh uses it if the connection fails.")

        def exit_handler(exit_code: int) -> bool:
            if self.debug_output:
                self.debug("EXIT   > {}".format(exit_code))

            # NOTE: on the sending side of a pipe, ssh also returns 255 if the receiving side stops early. So we can't
            # blame ssh in that case, and its handled as a normal error.
            if exit_code == 255 and not self.is_local() and not pipe:
                raise SshError("SSH failed for {}: {}".format(self.ssh_to, last_error_line))

            if (valid_exitcodes != []) and (exit_code not in valid_exitcodes):
                self.error("Command \"{}\" returned exit code {} (valid codes: {})".format(cmd_item, exit_code,
                                                                                           valid_exitcodes))
                return False

            return True

        # stdout parser
        output_lines: list[Any] = []

        if pipe:
            # dont specify output handler, so it will get piped to next process
            stdout_handler = None
        else:
            # handle output manually, dont pipe it
            def stdout_handler(line: str) -> None:
                if tab_split:
                    output_lines.append(line.rstrip().split('\t'))
                else:
                    output_lines.append(line.rstrip())
                self._parse_stdout(line)

        # add shell command and handlers to pipe
        cmd_item = CmdItem(cmd=shell_cmd, readonly=readonly, stderr_handler=stderr_handler,
                           exit_handler=exit_handler, shell=self.is_local(), stdout_handler=stdout_handler)
        cmd_pipe.add(cmd_item)

        # return CmdPipe instead of executing?
        if pipe:
            return cmd_pipe

        if cmd_pipe.should_execute():
            self.debug("CMD    > {}".format(cmd_pipe))
        else:
            self.debug("CMDSKIP> {}".format(cmd_pipe))
        if is_command_line_from_stdin:
            self.debug("STDIN  > {}".format(command_line))

        # execute and calls handlers in CmdPipe
        if not cmd_pipe.execute():
            raise (ExecuteError("Last command returned error"))

        if return_all:
            return output_lines, error_lines, cmd_item.process and cmd_item.process.returncode
        elif return_stderr:
            return output_lines, error_lines
        else:
            return output_lines

    def script(self, lines: list[str], inp: CmdPipe | str | None = None,
               stdout_handler: Callable[[str], None] | None = None,
               stderr_handler: Callable[[str], None] | None = None,
               exit_handler: Callable[[int], Any] | None = None,
               valid_exitcodes: list[int] | None = None,
               readonly: bool = False, hide_errors: bool = False, pipe: bool = False) -> CmdPipe | bool:
        """Run a multiline script on the node.

        This is much more low level than run() and allows for finer grained control.

        Either uses a local shell (sh -c) or remote shell (ssh) to execute the command.
        You need to do your own escaping/quoting.
        It will do logging of stderr and exit codes, but you should
        specify your stdout handler when calling CmdPipe.execute.
        Also specify the optional stderr/exit code handlers if you need them.
        Handlers are called for each line.
        It wont collect lines internally like run() does, so streams of data can be of unlimited size.

        :param lines: list of lines of the actual script.
        :param inp: Can be None, a string or a CmdPipe that was previously returned.
        :param readonly: make this True if the command doesn't make any changes and is safe to execute in testmode
        :param valid_exitcodes: list of valid exit codes for this command. Use [] to accept all exit codes. Default [0]
        :param hide_errors: don't show stderr output as error, instead show it as debugging output (use to hide expected errors)
        :param pipe: return CmdPipe instead of executing it. (pipe this into another run() command via inp=...)

        """

        # create new pipe?
        if not isinstance(inp, CmdPipe):
            cmd_pipe = CmdPipe(self.readonly, inp)
        else:
            # add stuff to existing pipe
            cmd_pipe = inp

        internal_stdout_handler = None
        if stdout_handler is not None:
            if self.debug_output:
                def internal_stdout_handler(line: str) -> None:
                    self.debug("STDOUT > " + line.rstrip())
                    stdout_handler(line)
            else:
                internal_stdout_handler = stdout_handler

        def internal_stderr_handler(line: str) -> None:
            self._parse_stderr(line, hide_errors)
            if stderr_handler is not None:
                stderr_handler(line)

        # exit code hanlder
        if valid_exitcodes is None:
            valid_exitcodes = [0]

        def internal_exit_handler(exit_code: int) -> bool:
            if self.debug_output:
                self.debug("EXIT   > {}".format(exit_code))

            if exit_handler is not None:
                exit_handler(exit_code)

            if (valid_exitcodes != []) and (exit_code not in valid_exitcodes):
                self.error("Script returned exit code {} (valid codes: {})".format(exit_code, valid_exitcodes))
                return False

            return True

        # build command
        cmd: list[str] = []

        # add remote shell
        if not self.is_local():
            # note: dont escape this part (executed directly without shell)
            cmd.append("ssh")

            if self.ssh_config is not None:
                cmd.extend(["-F", self.ssh_config])

            cmd.append(self.ssh_to)

        # convert to script
        cmd.append("\n".join(lines))

        # add shell command and handlers to pipe
        cmd_item = CmdItem(cmd=cmd, readonly=readonly, stderr_handler=internal_stderr_handler,
                           exit_handler=internal_exit_handler, stdout_handler=internal_stdout_handler,
                           shell=self.is_local())
        cmd_pipe.add(cmd_item)

        self.debug("SCRIPT > {}".format(cmd_pipe))

        if pipe:
            return cmd_pipe
        else:
            return cmd_pipe.execute()
