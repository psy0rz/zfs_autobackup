"""The low level pipes of processes. These tests don't need ZFS or root."""
from __future__ import annotations

import pytest

from zfs_autobackup.CmdPipe import CmdItem, CmdPipe


class RecordedItem(CmdItem):
    """A command that records its results."""

    def __init__(self, *command: str, handle_stdout: bool = False, readonly: bool = False,
                 valid_exit_code: int = 0) -> None:
        """
        :param handle_stdout: record stdout, instead of sending it to the next command in the pipe
        """
        self.stdout: list[str] = []
        self.stderr: list[str] = []
        self.exit_code: int | None = None

        def exit_handler(exit_code: int) -> bool:
            self.exit_code = exit_code
            return exit_code == valid_exit_code

        super().__init__(list(command), readonly=readonly, stderr_handler=self.stderr.append,
                         exit_handler=exit_handler, stdout_handler=self.stdout.append if handle_stdout else None)


def create_pipe(*items: CmdItem, readonly: bool = False, inp: str | None = None) -> CmdPipe:
    pipe = CmdPipe(readonly=readonly, inp=inp)
    for item in items:
        pipe.add(item)
    return pipe


def test_single_command():
    """Stdout and stderr each go to their own handler, line by line."""
    item = RecordedItem("sh", "-c", "echo out1; echo err1 >&2; echo out2; echo err2 >&2", handle_stdout=True)
    assert create_pipe(item).execute() is True
    assert item.stdout == ["out1", "out2"]
    assert item.stderr == ["err1", "err2"]


def test_input():
    """The first command gets the input string on its stdin."""
    item = RecordedItem("cat", handle_stdout=True)
    create_pipe(item, inp="test").execute()
    assert item.stdout == ["test"]


def test_multiple_commands():
    """Every command has its own stderr and exit code."""
    items = [RecordedItem("sh", "-c", "echo test; echo err1 >&2; exit 1", valid_exit_code=1),
             RecordedItem("sh", "-c", "tr e E; echo err2 >&2; exit 2", valid_exit_code=2),
             RecordedItem("sh", "-c", "tr t T; echo err3 >&2; exit 3", valid_exit_code=3, handle_stdout=True)]

    assert create_pipe(*items).execute() is True

    assert items[-1].stdout == ["TEsT"]
    assert [item.stderr for item in items] == [["err1"], ["err2"], ["err3"]]
    assert [item.exit_code for item in items] == [1, 2, 3]


@pytest.mark.parametrize("commands", [["false", "true"], ["true", "false"]])
def test_one_invalid_exit_code_fails_the_pipe(commands: list[str]):
    """Not only the exit code of the last command counts, like it does in a shell."""
    assert not create_pipe(*[RecordedItem(command) for command in commands]).execute()


def test_string_is_copy_pastable():
    """The user should be able to paste a command from the log in a shell, so the arguments are quoted."""
    assert str(create_pipe(CmdItem(["echo", "two words"]), CmdItem(["tr", "e", "E"]))) == \
           "(echo 'two words') | (tr e E)"


def test_readonly_pipe_with_only_readonly_commands_is_executed():
    """These commands change nothing, so they can also run with --test."""
    item = RecordedItem("cat", readonly=True, handle_stdout=True)
    assert create_pipe(RecordedItem("echo", "test", readonly=True), item, readonly=True).execute()
    assert item.stdout == ["test"]


def test_readonly_pipe_is_skipped_if_one_command_makes_changes():
    """The readonly commands are skipped as well, and it still counts as a success."""
    item = RecordedItem("cat", readonly=True, handle_stdout=True)
    assert create_pipe(RecordedItem("echo", "test", readonly=False), item, readonly=True).execute()
    assert item.stdout == []


def test_output_handler_is_required():
    """A pipe without any handler is a mistake in the code that uses it."""
    with pytest.raises(Exception, match="without any output handlers"):
        create_pipe(CmdItem(["echo"])).execute()


def test_manual_pipe():
    """An item in the middle with its own stdout_handler: the handler has to send the data to the next item."""
    last_item = RecordedItem("tr", "e", "E", handle_stdout=True)
    first_item = CmdItem(["echo", "test"],
                         stdout_handler=lambda line: last_item.process.stdin.write(line.encode("utf8")))
    create_pipe(first_item, last_item).execute()
    assert last_item.stdout == ["tEst"]


def test_parallel_commands():
    """Without sending data to the next item, it just runs the commands at the same time."""
    items = [RecordedItem("echo", text, handle_stdout=True) for text in ["test1", "test2", "test3"]]
    create_pipe(*items).execute()
    assert [item.stdout for item in items] == [["test1"], ["test2"], ["test3"]]
