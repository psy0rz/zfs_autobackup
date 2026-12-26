"""--destroy-missing: destroy target datasets that don't exist anymore on the source."""
from regression.zfs_test_environment import DAY, ZfsTestEnvironment


def test_destroy_missing_after_deadline(env: ZfsTestEnvironment):
    env.source.create("data")
    env.source.create("missing")
    env.backup(at=0)
    env.backup("--allow-empty", at=5 * DAY)
    env.source.set_autobackup("missing", None)

    # the age of the last snapshot counts
    assert ": Waiting for deadline" in env.backup("--no-snapshot", "--destroy-missing=2d", at=6 * DAY)
    assert env.target.all_snapshots() == {"data": [0, 5 * DAY], "missing": [0, 5 * DAY]}

    env.check_test_mode("--no-snapshot", "--destroy-missing=2d", at=8 * DAY)
    env.backup("--no-snapshot", "--destroy-missing=2d", at=8 * DAY)
    assert env.target.datasets() == ["data"]


def test_missing_parent_waits_for_its_children(env: ZfsTestEnvironment):
    env.source.create("parent")
    env.source.create("parent/child", autobackup=None)  # inherits it from parent
    env.backup(at=0)
    env.backup("--allow-empty", at=1)

    # only the last snapshot of the parent is kept
    env.source.set_autobackup("parent", "child")
    assert "Still has children here" in env.backup("--no-snapshot", "--destroy-missing=0s", at=2)
    assert env.target.all_snapshots() == {"parent": [1], "parent/child": [0, 1]}


def test_missing_dataset_with_other_snapshots_is_kept(env: ZfsTestEnvironment):
    env.source.create("data")
    env.backup(at=0)
    env.target.snapshot("data@other")
    env.source.set_autobackup("data", "false")

    assert "Still in use by other snapshots" in env.backup("--destroy-missing=0s", at=1)
    assert env.target.snapshots("data") == [0, "other"]


def test_missing_dataset_with_a_clone_is_kept(env: ZfsTestEnvironment):
    env.source.create("data")
    env.backup(at=0)
    env.shell("zfs clone {} {}/clone".format(env.target.name("data", at=0), env.target.path))
    env.source.set_autobackup("data", "false")

    assert "Error during --destroy-missing" in env.backup("--destroy-missing=0s", at=1)
    assert env.target.snapshots("data") == [0]


def test_missing_dataset_without_our_snapshots_is_kept(env: ZfsTestEnvironment):
    env.source.create("data")
    env.target.create("unknown")

    assert "has no snapshots made by us" in env.backup("--destroy-missing=0s", at=0)
    assert env.target.datasets() == ["data", "unknown"]
