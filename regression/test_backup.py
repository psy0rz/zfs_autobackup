"""The basics: snapshotting and sending."""
from __future__ import annotations

import os

import pytest

from regression.zfs_test_environment import ZfsTestEnvironment


def test_incremental(env: ZfsTestEnvironment):
    """The first backup is a full send, the second one is an incremental."""
    env.source.create("data")
    env.backup(at=0)
    env.backup("--allow-empty", at=1)
    assert env.target.snapshots("data") == [0, 1]


def test_volume(env: ZfsTestEnvironment):
    """A full send and an incremental of a volume. It should also be a volume on the target."""
    env.source.create("volume", "-V", "10M")
    env.backup(at=0)
    env.backup("--allow-empty", at=1)
    assert env.target.snapshots("volume") == [0, 1]
    assert env.target.property("volume", "type") == "volume"


def test_no_snapshot_without_changes(env: ZfsTestEnvironment):
    """Without --allow-empty, a dataset only gets a new snapshot if it has changed since the last one."""
    env.source.create("data")
    env.backup(at=0)
    env.backup(at=1)
    assert env.source.snapshots("data") == [0]

    env.source.write("data")
    env.backup(at=2)
    assert env.source.snapshots("data") == [0, 2]
    assert env.target.snapshots("data") == [0, 2]


def test_min_change(env: ZfsTestEnvironment):
    """A dataset with less changed bytes than --min-change gets no new snapshot."""
    env.source.create("data")
    env.backup("--min-change=3000000", at=0)

    env.source.write("data", megabytes=1)
    env.backup("--min-change=3000000", at=1)
    assert env.source.snapshots("data") == [0]

    env.source.write("data", megabytes=5)
    env.backup("--min-change=3000000", at=2)
    assert env.source.snapshots("data") == [0, 2]


def test_snapshot_only_mode(env: ZfsTestEnvironment):
    """Without a target path it makes snapshots, but sends nothing."""
    env.source.create("data")
    env.backup(send=False, at=0)
    env.backup("--allow-empty", send=False, at=1)
    assert env.source.snapshots("data") == [0, 1]
    assert env.target.datasets() == []


def test_no_send(env: ZfsTestEnvironment):
    """There is a target path, but --no-send only makes the snapshot."""
    env.source.create("data")
    env.backup("--no-send", at=0)
    assert env.source.snapshots("data") == [0]
    assert env.target.datasets() == []


def test_no_snapshot(env: ZfsTestEnvironment):
    """There are no snapshots yet and --no-snapshot makes no new one, so there is nothing to send."""
    env.source.create("data")
    env.backup("--no-snapshot", at=0)
    assert env.source.snapshots("data") == []
    assert env.target.datasets() == []


def test_existing_snapshots_are_reused(env: ZfsTestEnvironment):
    """Send to two targets, while the snapshot name is still the same. (issue #332)"""
    env.source.create("changed")
    env.source.create("unchanged")
    first_target = env.create_target("first")
    second_target = env.create_target("second")
    env.backup(target=first_target, at=0)

    env.source.write("changed")
    command_log_path = env.directory + "/commands"
    output = env.backup("--pre-snapshot-cmd=touch " + command_log_path, target=second_target, at=0)

    assert "changed: Reusing existing snapshot" in output
    assert not os.path.exists(command_log_path)
    for datasets in [env.source, first_target, second_target]:
        assert datasets.snapshots("changed") == [0]
        assert datasets.snapshots("unchanged") == [0]


def test_existing_snapshots_with_a_tag_are_reused(env: ZfsTestEnvironment):
    """A second run at the same time and with the same tag should not try to make the snapshot again."""
    env.source.create("data")
    env.backup("--tag=test", at=0)

    assert "Reusing existing snapshot" in env.backup("--tag=test", "--allow-empty", at=0)
    assert env.source.snapshots("data") == [env.snapshot_suffix(0) + "__test"]


@pytest.mark.parametrize("first_options, second_options", [
    (["--tag=first"], ["--tag=second"]),
    (["--tag=first"], []),
    ([], ["--tag=second"]),
], ids=["other_tag", "tag_removed", "tag_added"])
def test_same_time_with_another_tag(env: ZfsTestEnvironment, first_options: list[str], second_options: list[str]):
    """Two snapshots of a dataset can't have the same time, because bookmarks and the thinner ignore the tag."""
    env.source.create("data")
    env.backup(*first_options, at=0)
    first_snapshots = env.source.snapshots("data")

    assert "already has the same time" in env.backup(*second_options, "--allow-empty", at=0, fails=True)
    assert env.source.snapshots("data") == first_snapshots

    # its no problem if there is nothing to snapshot
    env.backup(*second_options, at=0)
    assert env.source.snapshots("data") == first_snapshots


@pytest.mark.parametrize("is_existing_changed", [False, True])
def test_partly_existing_snapshots(env: ZfsTestEnvironment, is_existing_changed: bool):
    """A snapshot of only the missing datasets would not be consistent with the existing snapshots."""
    env.source.create("existing")
    env.source.create("missing")
    env.source.snapshot("existing", at=0)
    if is_existing_changed:
        env.source.write("existing")

    command_log_path = env.directory + "/commands"
    output = env.backup("--pre-snapshot-cmd=touch " + command_log_path, at=0, fails=True)

    assert "already has the same time" in output
    assert not os.path.exists(command_log_path)
    assert env.source.all_snapshots() == {"existing": [0]}


def test_unchanged_dataset_does_not_need_the_existing_snapshot(env: ZfsTestEnvironment):
    """Only the changed dataset has a snapshot with this time. That one can be reused, because no other is missing."""
    env.source.create("changed")
    env.source.create("unchanged")
    env.backup(at=0)
    env.source.write("changed")
    env.backup(at=1)

    env.source.write("changed")
    env.backup(at=1)

    assert env.source.all_snapshots() == {"changed": [0, 1], "unchanged": [0]}


def test_existing_snapshots_in_another_pool(env: ZfsTestEnvironment):
    """Snapshots are only consistent per pool, so the other pool can still get its snapshots."""
    env.source.create("data")
    env.target.create("data", "-o", "autobackup:{}=true".format(env.backup_name))
    env.source.snapshot("data", at=0)

    env.backup(send=False, at=0)

    assert env.source.all_snapshots() == {"data": [0]}
    assert env.target.all_snapshots() == {"data": [0]}


def test_snapshots_are_atomic_per_pool(env: ZfsTestEnvironment):
    """All the snapshots of one pool are made by one command, also if datasets of more than one pool are selected."""
    autobackup_property = "autobackup:{}=true".format(env.backup_name)
    for dataset in ["data1", "data2"]:
        env.source.create(dataset)
        env.target.create(dataset, "-o", autobackup_property)

    env.backup(send=False, at=0)

    for pool in [env.source, env.target]:
        assert pool.all_snapshots() == {"data1": [0], "data2": [0]}
        # separate zfs snapshot commands never get the same transaction group
        assert pool.property("data1", "createtxg", at=0) == pool.property("data2", "createtxg", at=0)


@pytest.mark.parametrize("ssh_options", [[], ["--ssh-source=localhost"]], ids=["local", "ssh"])
def test_very_long_snapshot_command(env: ZfsTestEnvironment, ssh_options: list[str]):
    """More than 128 KiB, normally because of more than 1000 datasets. (issue #285) Long properties are much faster."""
    env.source.create("data1")
    env.source.create("data2")
    long_properties = ["test:property{}={}".format(number, "x" * 8000) for number in range(20)]

    env.backup("--set-snapshot-properties=" + ",".join(long_properties), *ssh_options, send=False, at=0)

    assert env.source.all_snapshots() == {"data1": [0], "data2": [0]}
    assert env.source.property("data2", "test:property19", at=0) == "x" * 8000
    assert env.source.property("data1", "createtxg", at=0) == env.source.property("data2", "createtxg", at=0)


def test_no_snapshot_in_unchanged_pool(env: ZfsTestEnvironment):
    """If nothing has changed in one pool, the other pool should still get its snapshots."""
    env.source.create("data")
    env.target.create("data", "-o", "autobackup:{}=true".format(env.backup_name))
    env.backup(send=False, at=0)

    env.target.write("data")
    env.backup(send=False, at=1)

    assert env.source.snapshots("data") == [0]
    assert env.target.snapshots("data") == [0, 1]


def test_failed_snapshot_in_second_pool(env: ZfsTestEnvironment):
    """The snapshots are only atomic per pool, so the snapshots of the first pool stay."""
    env.source.create("data")
    # the name of the dataset is allowed, but the name of its snapshot is longer than the 255 characters of zfs
    long_dataset = "x" * (240 - len(env.target.name("")))
    env.target.create(long_dataset, "-o", "autobackup:{}=true".format(env.backup_name))

    env.backup(send=False, at=0, fails=True, predictable=False)
    assert env.source.all_snapshots() == {"data": [0]}
    assert env.target.all_snapshots() == {}


def test_partly_existing_snapshots_in_second_pool(env: ZfsTestEnvironment):
    """All the pools are checked first, so nothing is created in the first pool."""
    autobackup_property = "autobackup:{}=true".format(env.backup_name)
    env.source.create("data")
    env.target.create("existing_snapshot", "-o", autobackup_property)
    env.target.create("no_snapshot", "-o", autobackup_property)
    env.target.snapshot("existing_snapshot", at=0)

    env.backup("--allow-empty", send=False, at=0, fails=True)
    assert env.source.all_snapshots() == {}
    assert env.target.all_snapshots() == {"existing_snapshot": [0]}

    env.backup("--allow-empty", send=False, at=1)
    assert env.source.all_snapshots() == {"data": [1]}
    assert env.target.all_snapshots() == {"existing_snapshot": [0, 1], "no_snapshot": [1]}


def test_selected_parent_without_snapshots(env: ZfsTestEnvironment):
    """There is nothing to send for the parent, but the child still needs it on the target."""
    env.source.create("parent")
    env.source.create("parent/child")
    env.source.snapshot("parent/child", at=0)

    env.backup("--no-snapshot", at=1)

    assert env.target.all_snapshots() == {"parent/child": [0]}


def test_selected_parent_is_not_created_if_nothing_is_sent(env: ZfsTestEnvironment):
    """An empty parent would be in the way when the parent is sent later."""
    env.source.create("parent")
    env.source.create("parent/child")

    env.backup("--no-snapshot", at=0)
    assert env.target.datasets() == []

    env.backup(at=1)
    assert env.target.all_snapshots() == {"parent": [1], "parent/child": [1]}


def test_failed_parent_is_not_replaced_by_an_empty_one(env: ZfsTestEnvironment):
    """The child should not create an empty parent, because that would block the parent in the next backup."""
    env.source.create("parent")
    env.source.create("parent/child")

    # zfs recv refuses this value
    env.backup("--set-properties=recordsize=1", at=0, fails=True, predictable=False)
    assert "parent" not in env.target.datasets()

    env.backup(at=1)
    assert env.target.snapshots("parent") == [0]


def test_failed_grandparent_is_not_replaced_by_an_empty_one(env: ZfsTestEnvironment):
    """The parent has nothing to send, so only the grandparent and the child fail."""
    env.source.create("grandparent")
    env.source.create("grandparent/parent")
    env.source.create("grandparent/parent/child")
    env.source.snapshot("grandparent", at=0)
    env.source.snapshot("grandparent/parent/child", at=0)

    # zfs recv refuses this value
    env.backup("--no-snapshot", "--set-properties=recordsize=1", at=1, fails=True, predictable=False)
    assert env.target.datasets() == []

    env.backup("--no-snapshot", at=2)
    assert env.target.all_snapshots() == {"grandparent": [0], "grandparent/parent/child": [0]}


def test_missing_parent_is_created_if_an_existing_grandparent_failed(env: ZfsTestEnvironment):
    """The grandparent already exists on the target, so its failure is no problem for the datasets below it."""
    env.source.create("grandparent")
    env.backup(at=0)
    env.target.write("grandparent")

    env.source.create("grandparent/parent")
    env.source.create("grandparent/parent/child")
    env.source.snapshot("grandparent", at=1)
    env.source.snapshot("grandparent/parent/child", at=1)

    assert "Use --destroy-changes" in env.backup("--no-snapshot", at=2, fails=True)
    assert env.target.all_snapshots() == {"grandparent": [0], "grandparent/parent/child": [1]}


def test_other_snapshots(env: ZfsTestEnvironment):
    """Snapshots that are not ours are only sent with --other-snapshots, except the excluded ones."""
    env.source.create("data")
    env.source.snapshot("data@other")
    env.source.snapshot("data@other-20001111000000")  # looks like it's from another backup

    default_target = env.create_target("default")
    env.backup(target=default_target, at=0)
    assert default_target.snapshots("data") == [0]

    other_snapshots_target = env.create_target("other_snapshots")
    env.backup("--other-snapshots", "--exclude-snapshot-pattern=^other$", target=other_snapshots_target, at=1)
    assert other_snapshots_target.snapshots("data") == ["other-20001111000000", 0]


def test_snapshot_commands(env: ZfsTestEnvironment):
    """The commands run in the specified order, but never with --test."""
    env.source.create("data")
    command_log_path = env.directory + "/commands"
    options = ["--pre-snapshot-cmd=sh -c 'echo pre1 >> {}'".format(command_log_path),
               "--pre-snapshot-cmd=sh -c 'echo pre2 >> {}'".format(command_log_path),
               "--post-snapshot-cmd=false",  # should be ignored
               "--post-snapshot-cmd=sh -c 'echo post >> {}'".format(command_log_path)]

    env.backup("--test", *options, at=0)
    assert not os.path.exists(command_log_path)

    env.backup(*options, at=0, predictable=False)
    assert env.shell("cat " + command_log_path).split() == ["pre1", "pre2", "post"]

    # zfs refuses this property, so the snapshot fails. The post command should still clean up.
    env.backup("--allow-empty", "--set-snapshot-properties=invalid", *options, at=1, fails=True, predictable=False)
    assert env.source.snapshots("data") == [0]
    assert env.shell("cat " + command_log_path).split() == ["pre1", "pre2", "post"] * 2


def test_failing_pre_snapshot_command(env: ZfsTestEnvironment):
    """The next pre command and the snapshot are skipped, but the post command should still clean up."""
    env.source.create("data")
    env.backup("--pre-snapshot-cmd=false",
               "--pre-snapshot-cmd=touch {}/pre".format(env.directory),
               "--post-snapshot-cmd=touch {}/post".format(env.directory),
               at=0, fails=True, predictable=False)

    assert env.source.snapshots("data") == []
    assert env.shell("cd {}; ls pre post 2>/dev/null || true".format(env.directory)).split() == ["post"]


def test_failed_dataset_does_not_stop_the_others(env: ZfsTestEnvironment):
    """The run fails at the end, but the good dataset is still sent."""
    env.source.create("bad")
    env.source.create("good")
    env.target.create("bad")  # exists without snapshots, so it's incompatible

    assert "1 dataset(s) failed!" in env.backup(at=0, fails=True)
    assert env.target.all_snapshots() == {"good": [0]}


def test_debug_stops_at_first_failed_dataset(env: ZfsTestEnvironment):
    """With --debug the exception is not caught, so the good dataset is not sent."""
    env.source.create("bad")
    env.source.create("good")
    env.target.create("bad")

    # predictable=False, because the run with --test would already raise the exception
    with pytest.raises(Exception, match="has no snapshots"):
        env.backup("--debug", at=0, predictable=False)
    assert env.target.all_snapshots() == {}


def test_missing_target_path(env: ZfsTestEnvironment):
    """We don't create the target path, but tell the user to do it."""
    env.source.create("data")
    missing_target = env.create_target("missing")
    env.shell("zfs destroy " + missing_target.path)

    assert "Please create this dataset" in env.backup(target=missing_target, at=0, fails=True)
