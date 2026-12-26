"""Source and target over SSH. Needs root access to localhost with a key, see regression/run_tests."""
from __future__ import annotations

import pytest

from regression.zfs_test_environment import ZfsTestEnvironment


@pytest.mark.parametrize("ssh_options", [
    ["--ssh-source=localhost"],
    ["--ssh-target=localhost"],
    ["--ssh-source=localhost", "--ssh-target=localhost"],
], ids=["pull", "push", "both"])
def test_ssh(env: ZfsTestEnvironment, ssh_options: list[str]):
    env.source.create("data")
    env.check_test_mode(*ssh_options, at=0)
    env.backup(*ssh_options, at=0)
    env.backup("--allow-empty", *ssh_options, at=1)
    assert env.target.snapshots("data") == [0, 1]
