"""--destroy-missing: destroy target datasets that don't exist anymore on the source."""
from regression.zfs_test_environment import DAY, ZfsTestEnvironment


def test_destroy_missing_after_deadline(env: ZfsTestEnvironment):
    """A missing dataset stays until the specified time has passed."""
    env.source.create("data")
    env.source.create("missing")
    env.backup(at=0)
    env.backup("--allow-empty", at=5 * DAY)
    env.source.set_autobackup("missing", None)

    # the age of the last snapshot counts
    assert ": Waiting for deadline" in env.backup("--no-snapshot", "--destroy-missing=2d", at=6 * DAY)
    assert env.target.all_snapshots() == {"data": [0, 5 * DAY], "missing": [0, 5 * DAY]}

    env.backup("--no-snapshot", "--destroy-missing=2d", at=8 * DAY)
    assert env.target.datasets() == ["data"]


def test_missing_dataset_is_thinned_first(env: ZfsTestEnvironment):
    """The thinner and --destroy-missing both destroy snapshots of the same dataset in one run."""
    env.source.create("data")
    env.source.create("missing")
    for backup_time in [0, 1, 2]:
        env.backup("--allow-empty", at=backup_time)
    env.source.set_autobackup("missing", None)

    # it should not try to destroy the thinned snapshots again
    output = env.backup("--no-snapshot", "--keep-target=1", "--destroy-missing=0s", at=3)
    assert "Error" not in output
    assert env.target.datasets() == ["data"]


def test_missing_dataset_with_a_partial_receive_is_kept(env: ZfsTestEnvironment):
    """ZFS refuses to destroy it, until the partial receive is aborted."""
    env.source.create("data")
    env.source.create("missing")
    env.backup(at=0)
    env.leave_partial_receive("missing", at=1)
    env.source.set_autobackup("missing", None)

    assert "Error during --destroy-missing" in env.backup("--no-snapshot", "--destroy-missing=0s", at=2)
    assert env.target.snapshots("missing") == [0]


def test_missing_clone_is_destroyed_before_its_origin(env: ZfsTestEnvironment):
    """Datasets are processed in alphabetical order, so sometimes this needs a second run."""
    env.source.create("data")
    env.source.create("origin")
    env.backup(at=0)
    for clone in ["a_clone", "z_clone"]:
        env.source.clone("origin@" + env.snapshot_suffix(0), clone)
    env.backup("--allow-empty", at=1)
    for dataset in ["origin", "a_clone", "z_clone"]:
        env.source.set_autobackup(dataset, None)

    assert "Error during --destroy-missing" in env.backup("--no-snapshot", "--destroy-missing=0s", at=2)
    assert env.target.datasets() == ["data", "origin"]

    assert "Error" not in env.backup("--no-snapshot", "--destroy-missing=0s", at=2)
    assert env.target.datasets() == ["data"]


def test_missing_parent_waits_for_its_children(env: ZfsTestEnvironment):
    """The child is still selected, so the parent can't be destroyed yet."""
    env.source.create("parent")
    env.source.create("parent/child", autobackup=None)  # inherits it from parent
    env.backup(at=0)
    env.backup("--allow-empty", at=1)

    # only the last snapshot of the parent is kept
    env.source.set_autobackup("parent", "child")
    assert "Still has children here" in env.backup("--no-snapshot", "--destroy-missing=0s", at=2)
    assert env.target.all_snapshots() == {"parent": [1], "parent/child": [0, 1]}


def test_missing_dataset_with_other_snapshots_is_kept(env: ZfsTestEnvironment):
    """We never destroy snapshots that are not ours, so the dataset has to stay."""
    env.source.create("data")
    env.backup(at=0)
    env.target.snapshot("data@other")
    env.source.set_autobackup("data", "false")

    assert "Still in use by other snapshots" in env.backup("--destroy-missing=0s", at=1)
    assert env.target.snapshots("data") == [0, "other"]


def test_missing_dataset_with_a_clone_is_kept(env: ZfsTestEnvironment):
    """ZFS refuses to destroy it, because the clone of the user depends on it."""
    env.source.create("data")
    env.backup(at=0)
    env.shell("zfs clone {} {}/clone".format(env.target.name("data", at=0), env.target.path))
    env.source.set_autobackup("data", "false")

    assert "Error during --destroy-missing" in env.backup("--destroy-missing=0s", at=1)
    assert env.target.snapshots("data") == [0]


def test_missing_dataset_without_our_snapshots_is_kept(env: ZfsTestEnvironment):
    """Nothing shows that this dataset is a backup of ours, so we never destroy it."""
    env.source.create("data")
    env.target.create("unknown")

    assert "has no snapshots made by us" in env.backup("--destroy-missing=0s", at=0)
    assert env.target.datasets() == ["data", "unknown"]
