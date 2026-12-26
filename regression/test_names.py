"""Names of snapshots and holds."""
from regression.zfs_test_environment import DAY, ZfsTestEnvironment


def test_tags(env: ZfsTestEnvironment):
    env.source.create("data")
    env.backup("--tag=first", at=0)
    env.backup("--tag=second", "--allow-empty", at=1)
    tagged_snapshots = [env.snapshot_suffix(0) + "__first", env.snapshot_suffix(1) + "__second"]
    assert env.source.snapshots("data") == tagged_snapshots
    assert env.target.snapshots("data") == tagged_snapshots

    # the thinner should see them as our own snapshots
    env.backup("--allow-empty", "--keep-source=2", "--keep-target=2", at=2)
    assert env.source.snapshots("data") == [tagged_snapshots[1], 2]
    assert env.target.snapshots("data") == [tagged_snapshots[1], 2]


def test_snapshot_format(env: ZfsTestEnvironment):
    env.source.create("data")
    options = ["--allow-empty", "--snapshot-format=snap-{}-%Y-%m-%d"]
    env.backup(*options, at=0)
    assert env.target.snapshots("data") == ["snap-{}-2010-11-11".format(env.backup_name)]

    # the thinner should see them as our own snapshots
    env.backup(*options, "--keep-target=1", at=DAY)
    assert env.target.snapshots("data") == ["snap-{}-2010-11-12".format(env.backup_name)]


def test_hold_format(env: ZfsTestEnvironment):
    env.source.create("data")
    env.backup("--hold-format=custom_hold_{}", at=0)

    assert not env.target.has_hold("data", at=0)
    assert "custom_hold_" + env.backup_name in env.shell("zfs holds -H " + env.target.name("data", at=0))
