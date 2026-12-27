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
    file_path = tmp_path / "file"
    file_path.write_bytes(b"correct")
    monkeypatch.setattr(sys, "stdin", io.StringIO("0\t{}\n0\t{}\n".format(sha1(b"correct"), sha1(b"wrong"))))
    assert run_zfs_check(capsys, str(file_path), "--check") == (
        1, ["Chunk 0 failed: {} {}".format(sha1(b"wrong"), sha1(b"correct"))])


def test_input_lines_without_tab_are_ignored(capsys: pytest.CaptureFixture, tmp_path: Path):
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


# ---- snapshots


def mounted_snapshots(env: ZfsTestEnvironment) -> list[str]:
    return [line for line in env.shell("mount").splitlines() if line.startswith(env.source.pool_name) and "@" in line]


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
    assert run_zfs_check(capsys, filesystem_snapshot) == (0, ["file\t0\t" + sha1(b"correct")])

    hashes_path = tmp_path / "hashes"
    hashes_path.write_text("file\t0\t" + sha1(b"other"))
    assert run_zfs_check(capsys, filesystem_snapshot, "--check=" + str(hashes_path)) == (
        1, ["file: Chunk 0 failed: {} {}".format(sha1(b"other"), sha1(b"correct"))])

    assert mounted_snapshots(env) == []


def test_volume_snapshot(env: ZfsTestEnvironment, volume_snapshot: str, capsys: pytest.CaptureFixture, tmp_path: Path):
    empty_chunk_hash = sha1(bytes(CHUNK_BYTES))
    assert run_zfs_check(capsys, volume_snapshot) == (0, ["0\t" + empty_chunk_hash, "1\t" + empty_chunk_hash])

    hashes_path = tmp_path / "hashes"
    hashes_path.write_text("0\t{}\n1\t{}".format(empty_chunk_hash, sha1(b"other")))
    assert run_zfs_check(capsys, volume_snapshot, "--check=" + str(hashes_path)) == (
        1, ["Chunk 1 failed: {} {}".format(sha1(b"other"), empty_chunk_hash)])

    # the temporary clone is gone
    assert env.source.datasets() == ["volume"]


def test_missing_snapshot(env: ZfsTestEnvironment, capsys: pytest.CaptureFixture):
    assert run_zfs_check(capsys, env.source.name("data@missing")) == (255, [])


def run_with_broken_pipe(snapshot: str) -> None:
    """Run zfs-check, while the reader of its output stops when the hashing starts. Use --debug, because the extra output
    during the cleanup is a problem if SIGPIPE isn't handled correctly."""
    subprocess.run("{} -m zfs_autobackup.ZfsCheck {} --debug | grep -m1 'Hashing '".format(sys.executable, snapshot),
                   shell=True, check=True, cwd=str(Path(__file__).parent.parent))


def test_broken_pipe_unmounts_filesystem_snapshot(env: ZfsTestEnvironment, filesystem_snapshot: str):
    run_with_broken_pipe(filesystem_snapshot)
    assert mounted_snapshots(env) == []


def test_broken_pipe_destroys_volume_clone(env: ZfsTestEnvironment, volume_snapshot: str):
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
        assert mounted_snapshots(env) == [], "Still mounted after a broken pipe at: " + line
        assert not os.path.exists("/tmp/" + tmp_name()), "Directory still exists after a broken pipe at: " + line
