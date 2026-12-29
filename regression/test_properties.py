"""ZFS properties of the datasets and snapshots, and what gets mounted because of them."""
from __future__ import annotations

from regression.zfs_test_environment import ZfsTestEnvironment


def test_filter_properties(env: ZfsTestEnvironment):
    """The target gets all the properties of the source, except the filtered ones."""
    env.source.create("data", "-o", "refreservation=1M", "-o", "compression=gzip", "-o", "atime=off")

    env.backup("--clear-refreservation", "--filter-properties=compression", at=0)

    assert env.target.property("data", "refreservation") == "0"
    assert env.target.property("data", "compression") != "gzip"
    assert env.target.property("data", "atime") == "off"


def test_set_properties(env: ZfsTestEnvironment):
    """--set-properties can replace a property of the source, and add a new one."""
    env.source.create("data", "-o", "test:replaced=source")

    # values can contain a = as well
    env.backup("--set-properties=test:replaced=target,test:options=rw=@10.0.0.0/24", at=0)

    assert env.target.property("data", "test:replaced") == "target"
    assert env.target.property("data", "test:options") == "rw=@10.0.0.0/24"


def test_set_snapshot_properties(env: ZfsTestEnvironment):
    """The new snapshot on the source gets all the specified properties."""
    env.source.create("data")
    env.backup("--set-snapshot-properties=test:one=1,test:two=2", at=0)

    assert env.source.property("data", "test:one", at=0) == "1"
    assert env.source.property("data", "test:two", at=0) == "2"


def test_autobackup_properties_are_never_sent(env: ZfsTestEnvironment):
    """Otherwise the backup could be selected by accident on the target. Properties that the user has set on the target
    should stay. (issue #221)"""
    our_property = "autobackup:" + env.backup_name
    env.source.create("data", "-o", "autobackup:other=true")
    env.backup(at=0)
    assert env.target.property("data", our_property) == "-"
    assert env.target.property("data", "autobackup:other") == "-"

    env.shell("zfs set {}=false autobackup:target=true {}".format(our_property, env.target.name("data")))
    env.backup("--allow-empty", at=1)

    assert env.target.property("data", our_property) == "false"
    assert env.target.property("data", "autobackup:other") == "-"
    assert env.target.property("data", "autobackup:target") == "true"


# ---- mounting


def create_datasets_to_mount(env: ZfsTestEnvironment) -> None:
    env.source.create("parent/data")  # the parent isn't selected
    env.source.create("volume", "-V", "10M")


def mounted_target_datasets(env: ZfsTestEnvironment) -> list[str]:
    return [dataset for dataset in env.target.datasets() if env.target.property(dataset, "mounted") == "yes"]


def test_received_filesystems_are_mounted(env: ZfsTestEnvironment):
    """But not the parents that we had to create. (issue #112)"""
    create_datasets_to_mount(env)
    env.backup(at=0)

    assert mounted_target_datasets(env) == ["parent/data"]
    assert env.target.property("parent", "canmount") == "off"


def test_clear_mountpoint(env: ZfsTestEnvironment):
    """With canmount=noauto nothing gets mounted on the target, so there are no mount conflicts."""
    create_datasets_to_mount(env)
    env.backup("--clear-mountpoint", at=0)

    assert mounted_target_datasets(env) == []
    assert env.target.property("parent/data", "canmount") == "noauto"
