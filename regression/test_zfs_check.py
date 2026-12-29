"""zfs-check: generate and compare hashes of files, directories and snapshots."""
from __future__ import annotations

import contextlib
import hashlib
import io
import os
import subprocess
import sys
from pathlib import Path

import pytest

from regression.zfs_test_environment import ZfsTestEnvironment
from zfs_autobackup.ExecuteNode import ExecuteError
from zfs_autobackup.ZfsCheck import ZfsCheck
from zfs_autobackup.util import tmp_name

VOLUME_MEGABYTES = 200
CHUNK_BYTES = 100 * 1024 * 1024  # default of zfs-check


def sha1(content: bytes) -> str:
    return hashlib.sha1(content).hexdigest()


def run_zfs_check(capsys: pytest.CaptureFixture, *arguments: str) -> tuple[int, list[str]]:
    """:return: exit code and the lines on stdout"""
    capsys.readouterr()
    exit_code = ZfsCheck(list(arguments), print_arguments=False).run()
    return exit_code, capsys.readouterr().out.splitlines()


# ---- files and directories, these don't need ZFS or root


def test_file(capsys: pytest.CaptureFixture, tmp_path: Path):
    """Generate the hash of a file, and use it to check the file before and after a change."""
    file_path = tmp_path / "file"
    file_path.write_bytes(b"correct")
    assert run_zfs_check(capsys, str(file_path)) == (0, ["0\t" + sha1(b"correct")])

    hashes_path = tmp_path / "hashes"
    hashes_path.write_text("0\t" + sha1(b"correct"))
    assert run_zfs_check(capsys, str(file_path), "--check=" + str(hashes_path)) == (0, [])

    file_path.write_bytes(b"wrong")
    assert run_zfs_check(capsys, str(file_path), "--check=" + str(hashes_path)) == (
        1, ["Chunk 0 failed: {} {}".format(sha1(b"correct"), sha1(b"wrong"))])


def test_hashes_from_stdin(capsys: pytest.CaptureFixture, tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    """--check without a file name reads the hashes from stdin."""
    file_path = tmp_path / "file"
    file_path.write_bytes(b"correct")
    monkeypatch.setattr(sys, "stdin", io.StringIO("0\t{}\n0\t{}\n".format(sha1(b"correct"), sha1(b"wrong"))))
    assert run_zfs_check(capsys, str(file_path), "--check") == (
        1, ["Chunk 0 failed: {} {}".format(sha1(b"wrong"), sha1(b"correct"))])


def test_input_lines_without_tab_are_ignored(capsys: pytest.CaptureFixture, tmp_path: Path):
    """For example comments and empty lines. The lines after them should still be checked."""
    file_path = tmp_path / "file"
    file_path.write_bytes(b"correct")
    hashes_path = tmp_path / "hashes"
    hashes_path.write_text("some comment\n\n0\t{}\n".format(sha1(b"wrong")))
    assert run_zfs_check(capsys, str(file_path), "--check=" + str(hashes_path)) == (
        1, ["Chunk 0 failed: {} {}".format(sha1(b"wrong"), sha1(b"correct"))])


def test_directory_with_skip(capsys: pytest.CaptureFixture, tmp_path: Path):
    """Skipping can be done while generating, and also while comparing with a complete list."""
    directory = tmp_path / "directory"
    directory.mkdir()
    for file_number in range(5):
        (directory / str(file_number)).write_bytes(b"correct")

    exit_code, all_hashes = run_zfs_check(capsys, str(directory))
    assert exit_code == 0
    assert sorted(all_hashes) == ["{}\t0\t{}".format(file_number, sha1(b"correct")) for file_number in range(5)]
    assert run_zfs_check(capsys, str(directory), "--skip=1") == (0, all_hashes[::2])

    hashes_path = tmp_path / "hashes"
    hashes_path.write_text("\n".join(all_hashes))
    for file_number in range(5):
        (directory / str(file_number)).write_bytes(b"wrong")
    exit_code, differences = run_zfs_check(capsys, str(directory), "--check=" + str(hashes_path))
    assert exit_code == 5
    assert run_zfs_check(capsys, str(directory), "--check=" + str(hashes_path), "--skip=1") == (3, differences[::2])


@pytest.mark.parametrize("target_is_directory", [False, True], ids=["file", "directory"])
def test_xxh64(capsys: pytest.CaptureFixture, tmp_path: Path, target_is_directory: bool):
    """--check should recognize the algorithm without --hash."""
    xxhash = pytest.importorskip("xxhash")
    directory = tmp_path / "directory"
    directory.mkdir()
    file_path = directory / "file"
    file_path.write_bytes(b"correct")
    target_path = str(directory if target_is_directory else file_path)

    exit_code, hashes = run_zfs_check(capsys, target_path, "--hash=xxh64")
    expected_hash = xxhash.xxh64(b"correct").hexdigest()
    assert (exit_code, hashes) == (0, [("file\t" if target_is_directory else "") + "0\t" + expected_hash])

    hashes_path = tmp_path / "hashes"
    hashes_path.write_text("\n".join(hashes))
    assert run_zfs_check(capsys, target_path, "--check=" + str(hashes_path)) == (0, [])

    file_path.write_bytes(b"wrong")
    assert run_zfs_check(capsys, target_path, "--check=" + str(hashes_path)) == (
        1, ["{}Chunk 0 failed: {} {}".format("file: " if target_is_directory else "", expected_hash,
                                             xxhash.xxh64(b"wrong").hexdigest())])


def test_xxh64_without_module(capsys: pytest.CaptureFixture, tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    """It should never silently use another algorithm."""
    # this makes the import fail, also if it's installed
    monkeypatch.setitem(sys.modules, "xxhash", None)
    file_path = tmp_path / "file"
    file_path.write_bytes(b"correct")

    with pytest.raises(SystemExit) as system_exit:
        run_zfs_check(capsys, str(file_path), "--hash=xxh64")
    assert system_exit.value.code == 1
    assert "pip install xxhash" in capsys.readouterr().err

    hashes_path = tmp_path / "hashes"
    hashes_path.write_text("0\t0123456789abcdef")
    assert ZfsCheck([str(file_path), "--check=" + str(hashes_path)], print_arguments=False).run() == 255
    captured_output = capsys.readouterr()
    assert captured_output.out == ""
    assert "pip install xxhash" in captured_output.err


# ---- snapshots


def temporary_mounts(env: ZfsTestEnvironment) -> list[str]:
    """Snapshots that are still mounted, and temporary clones that still exist. (OmniOS mounts a clone instead)"""
    mounted_snapshots = [line for line in env.shell("mount").splitlines()
                         if line.startswith(env.source.pool_name) and "@" in line]
    return mounted_snapshots + [dataset for dataset in env.source.datasets() if dataset != "data"]


@pytest.fixture
def filesystem_snapshot(env: ZfsTestEnvironment) -> str:
    env.source.create("data")
    mountpoint = Path(env.source.property("data", "mountpoint"))
    (mountpoint / "file").write_bytes(b"correct")
    env.source.snapshot("data@snapshot")
    (mountpoint / "file").write_bytes(b"changed after the snapshot")
    return env.source.name("data@snapshot")


@pytest.fixture
def volume_snapshot(env: ZfsTestEnvironment) -> str:
    env.source.create("volume", "-s", "-V", "{}M".format(VOLUME_MEGABYTES))
    env.source.snapshot("volume@snapshot")
    return env.source.name("volume@snapshot")


def test_filesystem_snapshot(env: ZfsTestEnvironment, filesystem_snapshot: str, capsys: pytest.CaptureFixture,
                             tmp_path: Path):
    """It should read the file in the snapshot, not the changed one. Nothing should stay mounted after that."""
    assert run_zfs_check(capsys, filesystem_snapshot) == (0, ["file\t0\t" + sha1(b"correct")])

    hashes_path = tmp_path / "hashes"
    hashes_path.write_text("file\t0\t" + sha1(b"other"))
    assert run_zfs_check(capsys, filesystem_snapshot, "--check=" + str(hashes_path)) == (
        1, ["file: Chunk 0 failed: {} {}".format(sha1(b"other"), sha1(b"correct"))])

    assert temporary_mounts(env) == []


def test_volume_snapshot(env: ZfsTestEnvironment, volume_snapshot: str, capsys: pytest.CaptureFixture, tmp_path: Path):
    """An empty volume of two chunks. It's read through a temporary clone."""
    empty_chunk_hash = sha1(bytes(CHUNK_BYTES))
    assert run_zfs_check(capsys, volume_snapshot) == (0, ["0\t" + empty_chunk_hash, "1\t" + empty_chunk_hash])

    hashes_path = tmp_path / "hashes"
    hashes_path.write_text("0\t{}\n1\t{}".format(empty_chunk_hash, sha1(b"other")))
    assert run_zfs_check(capsys, volume_snapshot, "--check=" + str(hashes_path)) == (
        1, ["Chunk 1 failed: {} {}".format(sha1(b"other"), empty_chunk_hash)])

    # the temporary clone is gone
    assert env.source.datasets() == ["volume"]


def test_missing_snapshot(env: ZfsTestEnvironment, capsys: pytest.CaptureFixture):
    """This is a general error, so the exit code can't be confused with a number of differences."""
    assert run_zfs_check(capsys, env.source.name("data@missing")) == (255, [])


def run_with_broken_pipe(snapshot: str) -> None:
    """Run zfs-check, while the reader of its output stops when the hashing starts. Use --debug, because the extra output
    during the cleanup is a problem if SIGPIPE isn't handled correctly."""
    # NOTE: not with a shell pipe, because the shell of OmniOS doesn't wait until zfs-check is done with its cleanup.
    with subprocess.Popen([sys.executable, "-m", "zfs_autobackup.ZfsCheck", snapshot, "--debug"],
                          stdout=subprocess.PIPE, universal_newlines=True,
                          cwd=str(Path(__file__).parent.parent)) as zfs_check_process:
        assert zfs_check_process.stdout is not None
        # this stops reading at the first match, and the end of the with block closes the pipe and waits
        assert any("Hashing " in line for line in zfs_check_process.stdout), "The hashing never started"


def test_broken_pipe_unmounts_filesystem_snapshot(env: ZfsTestEnvironment, filesystem_snapshot: str):
    """It should still clean up if the reader stops early, for example with: zfs-check ... | head"""
    run_with_broken_pipe(filesystem_snapshot)
    assert temporary_mounts(env) == []


def test_broken_pipe_destroys_volume_clone(env: ZfsTestEnvironment, volume_snapshot: str):
    """The same for a volume: the temporary clone should not stay behind."""
    run_with_broken_pipe(volume_snapshot)
    assert env.source.datasets() == ["volume"]


class BreakingStdout(io.StringIO):
    """Fails one time, after a number of lines. After that it accepts everything again, like sigpipe_handler() does."""

    def __init__(self, line_count_before_break: int | None = None) -> None:
        super().__init__()
        self.line_count_before_break = line_count_before_break
        self.is_broken = False

    def flush(self) -> None:
        if not self.is_broken and self.getvalue().count("\n") == self.line_count_before_break:
            self.is_broken = True
            raise BrokenPipeError()


def test_broken_pipe_at_every_line(env: ZfsTestEnvironment, filesystem_snapshot: str, monkeypatch: pytest.MonkeyPatch):
    """It should always clean up, also if the pipe breaks while it is preparing or cleaning up."""
    arguments = [filesystem_snapshot, "--debug"]

    complete_stdout = BreakingStdout()
    monkeypatch.setattr(sys, "stdout", complete_stdout)
    assert ZfsCheck(arguments, print_arguments=False).run() == 0

    for line_number, line in enumerate(complete_stdout.getvalue().splitlines(), start=1):
        breaking_stdout = BreakingStdout(line_count_before_break=line_number)
        monkeypatch.setattr(sys, "stdout", breaking_stdout)
        # with --debug it shows most errors as an exception
        with contextlib.suppress(BrokenPipeError, ExecuteError):
            ZfsCheck(arguments, print_arguments=False).run()

        assert breaking_stdout.is_broken
        assert temporary_mounts(env) == [], "Still mounted after a broken pipe at: " + line
        assert not os.path.exists("/tmp/" + tmp_name()), "Directory still exists after a broken pipe at: " + line
