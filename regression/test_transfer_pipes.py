"""Programs between zfs send and zfs recv: custom pipes, compression, buffers and rate limiting."""
from __future__ import annotations

import os
import platform
import shutil
import time

import pytest

from regression.zfs_test_environment import ZfsTestEnvironment
from zfs_autobackup.compressors import COMPRESS_CMDS

# Over ssh the commands are quoted in another way.
# The host names are different, so that source and target don't share one ssh master connection (ControlMaster). With
# older ssh versions (like 8.9) that one hangs forever, if it has to write to a full pipe that only it can read.
local_and_ssh = pytest.mark.parametrize("ssh_options", [[], ["--ssh-source=localhost", "--ssh-target=127.0.0.1"]],
                                        ids=["local", "ssh"])


@local_and_ssh
def test_custom_pipes(env: ZfsTestEnvironment, ssh_options: list[str]):
    """All the data should go through every custom pipe, on both sides."""
    env.source.create("data")
    env.source.write("data")
    # a "tee" stores a copy of everything that goes through the pipe
    pipe_output_paths = [os.path.join(env.directory, name) for name in ["send1", "send2", "recv1", "recv2"]]

    env.backup("--send-pipe=tee " + pipe_output_paths[0], "--send-pipe=tee " + pipe_output_paths[1],
               "--recv-pipe=tee " + pipe_output_paths[2], "--recv-pipe=tee " + pipe_output_paths[3],
               *ssh_options, at=0)

    assert env.target.snapshots("data") == [0]
    for pipe_output_path in pipe_output_paths:
        assert os.path.getsize(pipe_output_path) > 1024 * 1024


@local_and_ssh
def test_custom_pipes_that_make_their_own_connection(env: ZfsTestEnvironment, ssh_options: list[str]):
    """Like netcat: the custom send pipe has no output, so it only works if all the other commands are before it."""
    env.source.create("data")
    env.source.write("data")
    connection_path = os.path.join(env.directory, "connection")
    os.mkfifo(connection_path)

    output = env.backup("--send-pipe=dd status=none bs=64k of=" + connection_path,
                        "--recv-pipe=dd status=none bs=64k if=" + connection_path,
                        "--compress=gzip", "--buffer=2M", "--rate=100M", "--debug", *ssh_options, at=0)

    assert "| gzip -3 | mbuffer -q -s128k -m2M -R100M | dd status=none bs=64k of=" in output
    assert "{} | gzip -dc | mbuffer -q -s128k -m2M | zfs recv".format(connection_path) in output
    assert env.target.snapshots("data") == [0]


@pytest.mark.parametrize("compressor", COMPRESS_CMDS)
def test_compress(env: ZfsTestEnvironment, compressor: str):
    """Every compressor should work with its own decompress command."""
    # on the other systems a missing program is an error, otherwise nobody notices it
    if compressor == "lzo" and platform.system() == "SunOS" and shutil.which("lzop") is None:
        pytest.skip("OmniOS has no package for lzop")

    env.source.create("data")
    env.source.write("data")
    env.backup("--compress=" + compressor, at=0)
    assert env.target.snapshots("data") == [0]


def test_zfs_compressed(env: ZfsTestEnvironment):
    """zfs send -c sends the blocks as they are on disk, without decompressing them first."""
    env.source.create("data", "-o", "compression=gzip")
    env.source.write("data")
    assert "zfs send -L -e -c " in env.backup("--zfs-compressed", "--debug", at=0)
    assert env.target.snapshots("data") == [0]


@local_and_ssh
def test_buffer(env: ZfsTestEnvironment, ssh_options: list[str]):
    """mbuffer should get the specified buffer size and chunk size."""
    env.source.create("data")
    env.source.write("data")

    output = env.backup("--buffer=2M", "--buffer-chunk-size=64k", "--debug", *ssh_options, at=0)

    # a buffer on the receiving side is only useful if it's another machine
    assert output.count("mbuffer -q -s64k -m2M") == (2 if ssh_options else 1)
    assert env.target.snapshots("data") == [0]


def test_no_progress(env: ZfsTestEnvironment):
    """Without progress, zfs send shouldn't be asked for it."""
    env.source.create("data")
    # all the tests use --no-progress by default
    assert " -v -P " not in env.backup("--debug", at=0)
    assert " -v -P " in env.backup("--debug", "--allow-empty", "--progress", at=1)


def test_rate_limit_and_progress(env: ZfsTestEnvironment):
    """The rate limit makes the transfer slow enough to see the progress."""
    env.source.create("data")
    env.source.write("data", megabytes=5)

    # with a small buffer, otherwise zfs send would be ready immediately and show no progress
    start_time = time.monotonic()
    output = env.backup("--rate=2M", "--buffer=1M", "--progress", at=0)

    assert time.monotonic() - start_time > 1.5
    assert "minutes left" in output
    assert env.target.snapshots("data") == [0]
