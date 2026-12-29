"""Count the commands that a backup runs. Every extra command per dataset or snapshot is slow over ssh.

If one of these fails because your change needs less commands: great, lower the number.
"""
import platform
from unittest import mock

import pytest

from regression.zfs_test_environment import ZfsTestEnvironment
from zfs_autobackup.ExecuteNode import ExecuteNode

# Enough to make the commands per item much more important than the fixed number of commands per run.
ITEM_COUNT = 40


def commands_per_item(env: ZfsTestEnvironment, at: int) -> float:
    with mock.patch.object(ExecuteNode, "run", autospec=True, side_effect=ExecuteNode.run) as run_mock:
        # predictable=False, because we don't want to count the commands of the run with --test
        env.backup("--allow-empty", "--no-holds", "--keep-source=1000", "--keep-target=1000", at=at, predictable=False)
    print("Commands: {}, per item: {}".format(run_mock.call_count, run_mock.call_count / ITEM_COUNT))
    return run_mock.call_count / ITEM_COUNT


def test_commands_per_snapshot(env: ZfsTestEnvironment):
    """One dataset with many snapshots."""
    env.source.create("data")
    for snapshot_time in range(ITEM_COUNT):
        env.source.snapshot("data", at=snapshot_time)

    # sends all the snapshots
    assert commands_per_item(env, at=ITEM_COUNT) == pytest.approx(5, abs=0.9)

    # existing snapshots should not cost anything
    assert commands_per_item(env, at=ITEM_COUNT + 1) < 0.9


def test_commands_per_dataset(env: ZfsTestEnvironment):
    """Many datasets with one new snapshot each: first a full send, and then an incremental."""
    for dataset_number in range(ITEM_COUNT):
        env.source.create("data{}".format(dataset_number))

    assert commands_per_item(env, at=0) == pytest.approx(9, abs=0.9)
    # OmniOS sends from the snapshot instead of its bookmark, so it has to compare their GUIDs
    expected_commands = 13 if platform.system() == "SunOS" else 12
    assert commands_per_item(env, at=1) == pytest.approx(expected_commands, abs=0.9)
