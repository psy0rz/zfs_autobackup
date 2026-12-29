"""Destroying old snapshots on both sides, and not sending snapshots that would be destroyed anyway."""
from __future__ import annotations

import re

import pytest

from regression.zfs_test_environment import DAY, YEAR, TimeOrName, ZfsTestEnvironment


def test_thinning(env: ZfsTestEnvironment):
    """Our old snapshots are destroyed on both sides, but the snapshot that isn't ours should stay."""
    env.source.create("data")
    env.source.snapshot("data@other")
    env.backup("--allow-empty", at=0)
    env.backup("--allow-empty", at=5 * DAY)

    # one per day, for two days
    env.backup("--allow-empty", "--keep-source=1d2d", "--keep-target=1d2d", at=6 * DAY)

    assert env.source.snapshots("data") == ["other", 5 * DAY, 6 * DAY]
    assert env.target.snapshots("data") == [5 * DAY, 6 * DAY]


def test_no_thinning(env: ZfsTestEnvironment):
    """Nothing should be destroyed, and all the waiting snapshots should be sent. The keep options are ignored."""
    env.source.create("data")
    options = ["--allow-empty", "--no-thinning", "--keep-source=0", "--keep-target=0"]

    env.backup("--no-send", *options, at=0)
    env.backup(*options, at=1)
    assert env.target.snapshots("data") == [0, 1]

    env.backup("--no-send", *options, at=2)
    env.backup(*options, at=3)
    assert env.target.snapshots("data") == [0, 1, 2, 3]
    assert env.source.snapshots("data") == [0, 1, 2, 3]


def test_keep_nothing(env: ZfsTestEnvironment):
    """Only a bookmark stays behind on the source, and that's enough for the next incremental."""
    env.source.create("data")
    options = ["--allow-empty", "--keep-source=0", "--keep-target=0"]

    env.backup(*options, at=0)
    assert env.source.snapshots("data") == []
    assert env.source.bookmarks("data") == [0]

    # the last snapshot is always kept, since it isn't sent yet
    env.backup(*options, send=False, at=1)
    env.backup(*options, send=False, at=2)
    assert env.source.snapshots("data") == [2]
    assert env.source.bookmarks("data") == [0]

    env.backup(*options, at=3)
    assert env.source.snapshots("data") == []
    assert env.source.bookmarks("data") == [3]
    assert env.target.snapshots("data") == [3]


def test_keep_nothing_without_bookmarks(env: ZfsTestEnvironment):
    """The common snapshot should stay on the source, protected by a hold."""
    env.source.create("data")
    options = ["--allow-empty", "--keep-source=0", "--keep-target=0", "--no-bookmarks"]

    env.backup(*options, at=0)
    env.backup(*options, send=False, at=1)
    env.backup(*options, send=False, at=2)
    assert env.source.snapshots("data") == [0, 2]

    env.backup(*options, "--no-holds", at=3)
    assert env.source.snapshots("data") == [3]
    assert env.target.snapshots("data") == [3]


@pytest.mark.parametrize("bookmark_options, expected_source_snapshots", [([], []), (["--no-bookmarks"], [2])],
                         ids=["bookmarks", "no_bookmarks"])
def test_snapshots_that_are_not_sent_yet_are_kept(env: ZfsTestEnvironment, bookmark_options: list[str],
                                                  expected_source_snapshots: list[int]):
    """The source wants to keep nothing, but it should wait until the target has them. (issue #84)"""
    env.source.create("data")
    options = ["--allow-empty", "--keep-source=0", "--keep-target=10", *bookmark_options]

    env.backup("--no-send", *options, at=0)
    env.backup("--no-send", *options, at=1)
    env.backup(*options, at=2)

    assert env.source.snapshots("data") == expected_source_snapshots
    assert env.target.snapshots("data") == [0, 1, 2]


def source_steps(env: ZfsTestEnvironment, output: str) -> list[tuple[str, TimeOrName]]:
    """What the backup did with the snapshots of the source, in the correct order. For example: [("send", 0)]"""
    return [("send" if action == "->" else "destroy", env.time_or_suffix(suffix))
            for suffix, action in re.findall(r"\[Source] \S+@(\S+): (->|Destroying)", output)]


@pytest.mark.parametrize("use_bookmarks", [True, False], ids=["bookmarks", "no_bookmarks"])
def test_thinning_during_transfer(env: ZfsTestEnvironment, use_bookmarks: bool):
    """Snapshots should be destroyed as soon as possible, and never be sent if the target doesn't want them."""
    unwanted = 0  # over a year old
    only_target = YEAR  # the monthly
    both = YEAR + 31 * DAY  # the next monthly, and a daily
    only_source = YEAR + 32 * DAY  # a daily
    now = YEAR + 33 * DAY

    env.source.create("data")
    for snapshot_time in [unwanted, only_target, "other1", both, "other2", only_source]:
        if isinstance(snapshot_time, int):
            env.source.snapshot("data", at=snapshot_time)
        else:
            env.source.snapshot("data@" + snapshot_time)

    options = ["--keep-source=1d10d", "--keep-target=1m10m", "--other-snapshots", "--allow-empty"]
    if not use_bookmarks:
        options.append("--no-bookmarks")
    output = env.backup(*options, at=now)

    # without a bookmark, only_target is still needed to send other1
    after_only_target = [("destroy", only_target), ("send", "other1")]
    if not use_bookmarks:
        after_only_target.reverse()
    assert source_steps(env, output) == [("destroy", unwanted), ("send", only_target), *after_only_target,
                                         ("send", both), ("send", "other2"), ("send", now)]

    assert env.source.snapshots("data") == ["other1", both, "other2", only_source, now]
    assert env.source.bookmarks("data") == ([now] if use_bookmarks else [])
    assert env.target.snapshots("data") == [only_target, "other1", both, "other2", now]


def test_other_snapshots_do_not_count_for_keep_target(env: ZfsTestEnvironment):
    """--keep-target=3 should keep 3 of our own snapshots, regardless of how many other snapshots there are."""
    env.source.create("data")
    env.source.snapshot("data", at=0)
    env.source.snapshot("data", at=1)
    env.source.snapshot("data@other1")
    env.source.snapshot("data", at=2)
    env.source.snapshot("data@other2")

    # other snapshots that still have to be sent
    env.backup("--allow-empty", "--other-snapshots", "--keep-target=3", at=3)
    assert env.target.snapshots("data") == [1, "other1", 2, "other2", 3]

    # other snapshots that are already on the target
    env.backup("--allow-empty", "--keep-target=3", at=4)
    assert env.target.snapshots("data") == ["other1", 2, "other2", 3, 4]

    # another snapshot is the latest one
    env.source.snapshot("data@other3")
    env.backup("--no-snapshot", "--other-snapshots", "--keep-target=1", at=5)
    assert env.target.snapshots("data") == ["other1", "other2", 4, "other3"]


def test_missing_datasets_are_thinned(env: ZfsTestEnvironment):
    """Target datasets that are not selected on the source anymore are thinned as well, unless the user disables it."""
    env.source.create("data")
    env.source.create("parent/missing")
    env.backup("--allow-empty", at=0)
    env.backup("--allow-empty", at=1)
    env.source.set_autobackup("parent/missing", None)

    output = env.backup("--no-snapshot", "--keep-target=1", "--no-thinning-missing", at=2)
    assert env.target.all_snapshots() == {"data": [1], "parent/missing": [0, 1]}
    assert env.target.name("parent/missing") + ": Missing on source, not thinning" in output
    # parent of a dataset that is still used
    assert env.target.dataset_prefix + ": Missing" not in output

    env.backup("--no-snapshot", "--keep-target=1", at=2)
    assert env.target.all_snapshots() == {"data": [1], "parent/missing": [1]}
