"""The basics: selecting, snapshotting, sending and thinning."""
from regression.zfs_test_environment import DAY, ZfsTestEnvironment


def test_incremental(env: ZfsTestEnvironment):
    env.source.create("data")
    env.backup(at=0)
    env.backup("--allow-empty", at=1)
    assert env.target.snapshots("data") == [0, 1]


def test_no_snapshot_without_changes(env: ZfsTestEnvironment):
    env.source.create("data")
    env.backup(at=0)
    env.backup(at=1)
    assert env.source.snapshots("data") == [0]

    env.source.write("data")
    env.backup(at=2)
    assert env.source.snapshots("data") == [0, 2]
    assert env.target.snapshots("data") == [0, 2]


def test_selection(env: ZfsTestEnvironment):
    env.source.create("data")
    env.source.create("data/child", autobackup=None)  # inherits it from data
    env.source.create("data/excluded", autobackup="false")
    env.source.create("only_children", autobackup="child")
    env.source.create("only_children/child", autobackup=None)
    env.source.create("unselected", autobackup=None)

    env.backup(at=0)

    assert env.target.all_snapshots() == {"data": [0], "data/child": [0], "only_children/child": [0]}


def test_change_selection_later(env: ZfsTestEnvironment):
    env.source.create("data")
    env.source.create("later", autobackup=None)
    env.backup(at=0)
    assert env.target.all_snapshots() == {"data": [0]}

    env.source.set_autobackup("later", "true")
    env.backup("--allow-empty", at=1)
    assert env.target.all_snapshots() == {"data": [0, 1], "later": [1]}

    # the existing backup should stay
    env.source.set_autobackup("data", None)
    env.backup("--allow-empty", at=2)
    assert env.target.all_snapshots() == {"data": [0, 1], "later": [1, 2]}


def test_snapshot_only_mode(env: ZfsTestEnvironment):
    env.source.create("data")
    env.backup(send=False, at=0)
    env.backup("--allow-empty", send=False, at=1)
    assert env.source.snapshots("data") == [0, 1]
    assert env.target.datasets() == []


def test_test_mode_changes_nothing(env: ZfsTestEnvironment):
    env.source.create("data")
    env.check_test_mode(at=0)

    env.backup(at=0)
    env.check_test_mode("--allow-empty", at=1)
    env.check_test_mode("--allow-empty", "--keep-source=0", "--keep-target=0", at=1)


def test_thinning(env: ZfsTestEnvironment):
    env.source.create("data")
    env.source.snapshot("data@other")
    env.backup("--allow-empty", at=0)
    env.backup("--allow-empty", at=5 * DAY)

    # one per day, for two days
    env.backup("--allow-empty", "--keep-source=1d2d", "--keep-target=1d2d", at=6 * DAY)

    assert env.source.snapshots("data") == ["other", 5 * DAY, 6 * DAY]
    assert env.target.snapshots("data") == [5 * DAY, 6 * DAY]
