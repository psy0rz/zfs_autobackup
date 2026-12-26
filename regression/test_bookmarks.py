"""The common snapshot on the source is protected by a bookmark, or by a hold if bookmarks can't be used."""
import pytest

from regression.zfs_test_environment import ZfsTestEnvironment


def test_bookmark_replaces_hold(env: ZfsTestEnvironment):
    env.source.create("data")
    env.backup(at=0)
    env.backup("--allow-empty", at=1)

    # only the last one is needed
    assert env.source.bookmarks("data") == [1]
    assert not env.source.has_hold("data", at=1)
    assert env.target.has_hold("data", at=1)


@pytest.mark.parametrize("side_without_features", ["source", "target"])
def test_pool_without_bookmark_support_uses_hold(env: ZfsTestEnvironment, side_without_features: str):
    # disables all the features
    getattr(env, side_without_features).recreate("-d")
    env.source.create("data")

    env.backup(at=0)
    env.backup("--allow-empty", at=1)

    assert env.target.snapshots("data") == [0, 1]
    assert env.source.has_hold("data", at=1)


def test_missing_bookmark_falls_back_to_snapshot(env: ZfsTestEnvironment):
    env.source.create("data")
    env.backup(at=0)
    env.shell("zfs list -H -o name -t bookmark {} | xargs -n1 zfs destroy".format(env.source.name("data")))
    assert env.source.bookmarks("data") == []

    env.backup("--allow-empty", at=1)

    assert env.target.snapshots("data") == [0, 1]
    assert env.source.bookmarks("data") == [1]


def test_no_common_snapshot_fails(env: ZfsTestEnvironment):
    env.source.create("data")
    env.backup("--no-bookmarks", "--no-holds", at=0)
    env.source.destroy("data", at=0)

    assert "Use --destroy-incompatible-datasets" in env.backup(at=1, fails=True)
    assert env.target.snapshots("data") == [0]

    # starts over, with the snapshot that the failed run already made
    env.backup("--destroy-incompatible-datasets", at=2)
    assert env.target.snapshots("data") == [1]


def test_bookmark_is_enough_for_incremental(env: ZfsTestEnvironment):
    env.source.create("data")
    env.backup("--keep-source=0", at=0)
    assert env.source.snapshots("data") == []
    assert env.source.bookmarks("data") == [0]

    env.backup("--allow-empty", at=1)

    assert env.target.snapshots("data") == [0, 1]
