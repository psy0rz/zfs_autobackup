"""Running commands locally and over ssh. These tests don't need ZFS, but they do need ssh access to localhost."""
from __future__ import annotations

import os
import shutil
import time
from pathlib import Path

import pytest

from regression.zfs_test_environment import write_ssh_config
from zfs_autobackup.ExecuteNode import ExecuteError, ExecuteNode, SshError

PIPE = ExecuteNode.PIPE

# Together these are much more than the 128 KiB that Linux allows for one argument, and than the buffer of a pipe.
MANY_ARGUMENTS = ["it's argument {}".format(number) for number in range(20000)]


def create_node(node_type: str, tmp_path: Path) -> ExecuteNode:
    if node_type == "local":
        return ExecuteNode(debug_output=True)

    ssh_config_path = str(tmp_path / "ssh_config")
    write_ssh_config(ssh_config_path)
    return ExecuteNode(ssh_to="localhost", ssh_config=ssh_config_path, debug_output=True)


@pytest.fixture(params=["local", "ssh"])
def node(request: pytest.FixtureRequest, tmp_path: Path) -> ExecuteNode:
    return create_node(request.param, tmp_path)


@pytest.fixture(params=["from_local", "from_ssh"])
def sending_node(request: pytest.FixtureRequest, tmp_path: Path) -> ExecuteNode:
    return create_node(request.param.replace("from_", ""), tmp_path)


@pytest.fixture(params=["to_local", "to_ssh"])
def receiving_node(request: pytest.FixtureRequest, tmp_path: Path) -> ExecuteNode:
    return create_node(request.param.replace("to_", ""), tmp_path)


# ---- run()


def test_output(node: ExecuteNode):
    """The different forms in which run() can return the output."""
    lines = "l1c1\tl1c2\nl2c1\tl2c2"
    assert node.run(["echo", lines]) == ["l1c1\tl1c2", "l2c1\tl2c2"]
    assert node.run(["echo", lines], tab_split=True) == [["l1c1", "l1c2"], ["l2c1", "l2c2"]]
    assert node.run(["sh", "-c", "echo error >&2"], return_stderr=True) == ([], ["error"])


def test_arguments_are_escaped(node: ExecuteNode):
    """No shell should interpret the special characters, also not the one on the other side of ssh."""
    special_characters = "><`'\"@&$()$bla\\/.* !#test _+-={}[]|${bla} $bla"
    assert node.run(["echo", special_characters]) == [special_characters]
    assert node.run(["echo", "|"]) == ["|"]


def test_very_long_command(node: ExecuteNode, tmp_path: Path):
    """The output, pipes, the working directory and the exit code should work in the same way as for a short command."""
    assert node.run(["echo", *MANY_ARGUMENTS]) == [" ".join(MANY_ARGUMENTS)]
    assert node.run(["echo", *MANY_ARGUMENTS, PIPE, "pwd"], cwd=str(tmp_path)) == [str(tmp_path)]
    with pytest.raises(ExecuteError):
        node.run(["false", *MANY_ARGUMENTS])


def test_very_long_command_if_ssh_fails(tmp_path: Path):
    """Ssh stops before it reads the command. This should not give a broken pipe, because that hides all our output."""
    ssh_config_path = str(tmp_path / "ssh_config")
    write_ssh_config(ssh_config_path, "Port 1")  # nothing listens there
    node = ExecuteNode(ssh_to="localhost", ssh_config=ssh_config_path)
    with pytest.raises(SshError):
        node.run(["echo", *MANY_ARGUMENTS])


def test_exit_codes(node: ExecuteNode):
    """By default only 0 is valid, but valid_exitcodes can change that."""
    with pytest.raises(ExecuteError):
        node.run(["false"])
    node.run(["false"], valid_exitcodes=[1])
    node.run(["false"], valid_exitcodes=[])  # accept everything


def test_waits_for_slow_command_without_output(node: ExecuteNode):
    """run() should only return after the command has stopped, not as soon as there is nothing to read."""
    start_time = time.monotonic()
    node.run(["sleep", "0.5"])
    assert time.monotonic() - start_time >= 0.5


def test_input(node: ExecuteNode):
    """The command gets the input string on its stdin. Without input, its stdin is empty."""
    assert node.run(["cat"], inp="test") == ["test"]
    assert node.run(["cat"]) == []  # should not wait forever


def test_shell_pipe_and_working_directory(node: ExecuteNode, tmp_path: Path):
    """PIPE is a real shell pipe, not an argument. The working directory can contain spaces."""
    assert node.run(["echo", "abc", PIPE, "tr", "a", "A"]) == ["Abc"]

    # both sides of the pipe should use the directory
    directory = tmp_path / "with space"
    directory.mkdir()
    assert node.run(["pwd", PIPE, "cat"], cwd=str(directory)) == [str(directory)]
    assert node.run(["cat", PIPE, "pwd"], cwd=str(directory)) == [str(directory)]


def test_readonly_node_only_runs_readonly_commands():
    """This is how --test works: a command that makes changes is skipped, and gives empty output."""
    node = ExecuteNode(readonly=True)
    assert node.run(["echo", "test"], readonly=False) == []
    assert node.run(["echo", "test"], readonly=True) == ["test"]


def test_ssh_without_config_file(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    """Without --ssh-config, ssh uses the config of the user. We don't want to depend on that config or change it, so this
    puts another ssh command in the PATH, that adds our own config."""
    ssh_config_path = tmp_path / "ssh_config"
    write_ssh_config(str(ssh_config_path))
    ssh_wrapper_path = tmp_path / "ssh"
    ssh_wrapper_path.write_text("#!/bin/sh\nexec {} -F {} \"$@\"\n".format(shutil.which("ssh"), ssh_config_path))
    ssh_wrapper_path.chmod(0o755)
    monkeypatch.setenv("PATH", str(tmp_path), prepend=os.pathsep)

    node = ExecuteNode(ssh_to="localhost")
    assert node.run(["echo", "test"]) == ["test"]
    script_output = []
    node.script(["echo test"], stdout_handler=script_output.append)
    assert script_output == ["test"]


# ---- pipes between nodes


def test_pipe_between_nodes(sending_node: ExecuteNode, receiving_node: ExecuteNode):
    """This is how zfs send is connected to zfs recv. All the data should arrive."""
    pipe = sending_node.run(["head", "-c", "500000", "/dev/zero"], pipe=True)
    [received_byte_count] = receiving_node.run(["wc", "-c"], inp=pipe)
    assert int(received_byte_count) == 500000  # FreeBSD adds spaces


def test_pipe_exit_codes(sending_node: ExecuteNode, receiving_node: ExecuteNode):
    """An error on one of the sides is enough to fail. Each side has its own valid_exitcodes."""
    for sending_command, receiving_command in [("false", "true"), ("true", "false"), ("false", "false")]:
        with pytest.raises(ExecuteError):
            receiving_node.run([receiving_command], inp=sending_node.run([sending_command], pipe=True))

    receiving_node.run(["true"], inp=sending_node.run(["true"], pipe=True))
    receiving_node.run(["false"], inp=sending_node.run(["false"], pipe=True, valid_exitcodes=[]), valid_exitcodes=[])


def test_pipe_only_returns_stderr_of_receiving_side(sending_node: ExecuteNode, receiving_node: ExecuteNode):
    """The errors of the sending side should not be mixed with the result of the receiving command."""
    pipe = sending_node.run(["sh", "-c", "echo sending error >&2"], pipe=True)
    assert receiving_node.run(["sh", "-c", "echo receiving error >&2"], inp=pipe,
                              return_stderr=True) == ([], ["receiving error"])


# ---- script()


def test_script(node: ExecuteNode):
    """The handlers get stdout, stderr and the exit code of a script with more than one line."""
    results = []
    node.script(["echo line1", "echo line2 >&2", "exit 123"], stdout_handler=results.append,
                stderr_handler=results.append, exit_handler=results.append, valid_exitcodes=[123])
    assert sorted(results[:2]) == ["line1", "line2"]
    assert results[2:] == [123]


def test_script_without_debug_output():
    """debug_output is only for the log, so the handler should always get the output."""
    script_output = []
    ExecuteNode(debug_output=False).script(["echo line1", "echo line2"], stdout_handler=script_output.append)
    assert script_output == ["line1", "line2"]


def test_script_pipes(node: ExecuteNode):
    """A script can get its input from another script, or from run()."""
    results = []
    node.script(["tr e E"], inp=node.script(["echo test1"], pipe=True), stdout_handler=results.append)
    # mixed with run()
    node.script(["tr e E"], inp=node.run(["echo", "test2"], pipe=True), stdout_handler=results.append)
    assert results == ["tEst1", "tEst2"]
