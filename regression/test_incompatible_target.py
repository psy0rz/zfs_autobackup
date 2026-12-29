"""Target datasets that can't be used as they are. Nothing on the target may ever be destroyed, unless the user specified
the --destroy option for exactly that level."""
import pytest

from regression.zfs_test_environment import ZfsTestEnvironment


# ---- --destroy-changes


def test_changes_after_the_latest_snapshot(env: ZfsTestEnvironment):
    """The changes only block a backup that has something to send, and only --destroy-changes may destroy them."""
    env.source.create("data")
    env.backup("--destroy-changes", at=0)  # no problem if there is no target yet
    env.target.write("data")

    # there is nothing to send, so the changes are no problem
    env.backup("--no-snapshot", "--destroy-changes", at=1)
    assert env.target.has_written_data("data")

    assert "Use --destroy-changes" in env.backup("--allow-empty", at=1, fails=True)
    assert env.target.has_written_data("data")

    env.backup("--allow-empty", "--destroy-changes", at=2)
    assert not env.target.has_written_data("data")
    assert env.target.snapshots("data") == [0, 1, 2]


def test_compatible_snapshots_are_never_destroyed(env: ZfsTestEnvironment):
    """Snapshots without changes are no problem for zfs. They should stay if the changes after them are destroyed."""
    env.source.create("data")
    env.backup(at=0)
    env.target.snapshot("data@compatible1")
    env.backup("--allow-empty", at=1)
    env.target.snapshot("data@compatible2")
    env.target.write("data")

    env.backup("--allow-empty", "--destroy-incompatible-datasets", at=2)

    assert env.target.snapshots("data") == [0, "compatible1", 1, "compatible2", 2]
    assert not env.target.has_written_data("data")


# ---- --destroy-incompatible-snapshots


def test_incompatible_snapshot(env: ZfsTestEnvironment):
    """The target has a newer snapshot that contains changes, so --destroy-changes is not enough."""
    env.source.create("data")
    env.backup(at=0)
    env.target.write("data")
    env.target.snapshot("data@incompatible")
    env.target.write("data")

    output = env.backup("--allow-empty", "--destroy-changes", at=1, fails=True)
    assert "@incompatible: Incompatible snapshot" in output
    assert "Use --destroy-incompatible-snapshots" in output
    assert env.target.snapshots("data") == [0, "incompatible"]
    assert env.target.has_written_data("data")

    env.backup("--allow-empty", "--destroy-incompatible-snapshots", at=2)
    assert env.target.snapshots("data") == [0, 1, 2]
    assert not env.target.has_written_data("data")


def test_incompatible_snapshots_with_the_same_name_are_replaced(env: ZfsTestEnvironment):
    """The snapshots of the source should be sent, so there is no gap in the history of the target."""
    env.source.create("data")
    env.backup(at=0)
    for pool in (env.source, env.target):
        pool.write("data")
        pool.snapshot("data", at=1)

    env.backup("--allow-empty", "--destroy-incompatible-snapshots", at=2)

    assert env.target.snapshots("data") == [0, 1, 2]
    assert env.target.property("data", "guid", at=1) == env.source.property("data", "guid", at=1)


@pytest.mark.parametrize("keep_snapshot", [False, True], ids=["snapshot_destroyed", "snapshot_exists"])
def test_newer_bookmark_blocks_the_rollback(env: ZfsTestEnvironment, keep_snapshot: bool):
    """For example of a second backup, that uses our target as its source. ZFS can't roll back past a bookmark."""
    env.source.create("data")
    env.backup(at=0)
    env.target.write("data")
    env.target.snapshot("data@other")
    env.shell("zfs bookmark {} {}".format(env.target.name("data@other"), env.target.name("data#other_bookmark")))
    if not keep_snapshot:
        env.target.destroy("data@other")
    env.target.write("data")

    # always name the option that is really needed, also if --destroy-changes is not specified yet
    for insufficient_options in ([], ["--destroy-changes"]):
        output = env.backup("--allow-empty", *insufficient_options, at=1, fails=True)
        assert "#other_bookmark: Incompatible bookmark" in output
        assert "Use --destroy-incompatible-snapshots" in output
        assert env.target.bookmarks("data") == ["other_bookmark"]
        assert env.target.has_written_data("data")

    env.backup("--allow-empty", "--destroy-incompatible-snapshots", at=2)
    assert env.target.bookmarks("data") == []
    assert env.target.snapshots("data") == [0, 1, 2]
    assert not env.target.has_written_data("data")


def test_bookmarks_that_are_not_in_the_way_are_never_destroyed(env: ZfsTestEnvironment):
    """A bookmark is only in the way if we have to roll back past it."""
    env.source.create("data")
    env.backup(at=0)
    env.shell("zfs bookmark {} {}".format(env.target.name("data", at=0), env.target.name("data#of_latest")))
    env.target.write("data")

    # a bookmark of the snapshot that we roll back to is no problem
    env.backup("--allow-empty", "--destroy-changes", at=1)
    assert env.target.bookmarks("data") == ["of_latest"]

    # a newer bookmark is no problem if there is nothing to roll back
    env.target.snapshot("data@other")
    env.shell("zfs bookmark {} {}".format(env.target.name("data@other"), env.target.name("data#newer")))
    env.target.destroy("data@other")
    env.backup("--allow-empty", "--destroy-incompatible-snapshots", at=2)

    assert env.target.bookmarks("data") == ["of_latest", "newer"]
    assert env.target.snapshots("data") == [0, 1, 2]


def test_bookmark_of_a_compatible_snapshot_is_never_destroyed(env: ZfsTestEnvironment):
    """We roll back to the compatible snapshot, so its bookmark is not in the way. It is newer than the common snapshot."""
    env.source.create("data")
    env.backup(at=0)
    env.target.snapshot("data@compatible")
    env.shell("zfs bookmark {} {}".format(env.target.name("data@compatible"), env.target.name("data#of_compatible")))
    env.target.write("data")

    # this would fail if the bookmark was seen as incompatible
    env.backup("--allow-empty", "--destroy-changes", at=1)
    assert env.target.bookmarks("data") == ["of_compatible"]

    env.target.write("data")
    env.backup("--allow-empty", "--destroy-incompatible-snapshots", at=2)
    assert env.target.bookmarks("data") == ["of_compatible"]
    assert env.target.snapshots("data") == [0, "compatible", 1, 2]
    assert not env.target.has_written_data("data")


@pytest.mark.parametrize("block_destroy_command, expected_error", [
    ("zfs clone {snapshot} {target_path}/clone", "snapshot has dependent clones"),
    ("zfs hold keep {snapshot}", "it's being held"),
], ids=["clone", "hold"])
def test_incompatible_snapshot_that_is_in_use(env: ZfsTestEnvironment, block_destroy_command: str, expected_error: str):
    """ZFS refuses to destroy it. The user should already know that after a run with --test."""
    env.source.create("data")
    env.backup(at=0)
    env.target.write("data")
    env.target.snapshot("data@in_use")
    env.shell(block_destroy_command.format(snapshot=env.target.name("data@in_use"), target_path=env.target.path))

    options = ["--allow-empty", "--destroy-incompatible-snapshots"]
    assert expected_error in env.backup("--test", *options, at=1, fails=True)
    env.backup(*options, at=1, fails=True)  # shows the error of zfs itself, which depends on the zfs version

    assert env.target.snapshots("data") == [0, "in_use"]


# ---- --destroy-incompatible-datasets


def test_no_common_snapshot(env: ZfsTestEnvironment):
    """The source lost the only common snapshot, so the target can only be overwritten with a full send."""
    env.source.create("data")
    env.backup("--no-bookmarks", "--no-holds", at=0)
    env.source.destroy("data", at=0)

    output = env.backup("--destroy-incompatible-snapshots", at=1, fails=True)
    assert "Incompatible dataset!" in output
    assert "Use --destroy-incompatible-datasets" in output
    assert env.target.snapshots("data") == [0]

    # starts over, with the snapshot that the failed run already made
    assert "Overwriting incompatible dataset" in env.backup("--destroy-incompatible-datasets", at=2)
    assert env.target.snapshots("data") == [1]


def test_no_common_snapshot_with_a_bookmark_on_the_target(env: ZfsTestEnvironment):
    """There is nothing to roll back to. ZFS can overwrite the dataset while it has bookmarks, so we leave them."""
    env.source.create("data")
    env.target.create("data")
    env.target.write("data")
    env.target.snapshot("data@unrelated")
    env.shell("zfs bookmark {} {}".format(env.target.name("data@unrelated"), env.target.name("data#of_unrelated")))

    output = env.backup("--destroy-incompatible-snapshots", at=0, fails=True)
    assert "Use --destroy-incompatible-datasets" in output
    assert env.target.snapshots("data") == ["unrelated"]
    assert env.target.bookmarks("data") == ["of_unrelated"]

    env.backup("--destroy-incompatible-datasets", at=1)
    assert env.target.snapshots("data") == [0]
    assert env.target.bookmarks("data") == ["of_unrelated"]
    assert not env.target.has_written_data("data")

    # the old bookmark is also no problem for the next backups
    env.backup("--allow-empty", at=2)
    assert env.target.snapshots("data") == [0, 2]


def test_origin_and_clone_are_both_incompatible(env: ZfsTestEnvironment):
    """The origin can't be destroyed because of the clone, and the origin is always the first one."""
    env.source.create("data")
    env.source.snapshot("data@base")
    env.source.clone("data@base", "clone")
    env.backup(at=0)

    env.shell("zfs destroy -r {}; zfs destroy -r {}".format(env.source.name("clone"), env.source.name("data")))
    env.source.create("data")
    env.source.snapshot("data@base")
    env.source.clone("data@base", "clone")

    output = env.backup("--destroy-incompatible-datasets", at=1, fails=True)
    assert "snapshot has dependent clones" in output
    assert "ZFS can't overwrite a clone" in output
    assert env.target.all_snapshots() == {"data": ["base", 0], "clone": [0]}


def test_incompatible_clone_is_never_destroyed(env: ZfsTestEnvironment):
    """ZFS can't overwrite a clone, so destroying its snapshots would only lose the old backup."""
    env.source.create("data")
    env.source.snapshot("data@base")
    env.source.clone("data@base", "clone")
    env.backup("--allow-empty", at=0)

    env.shell("zfs destroy -r " + env.source.name("clone"))
    env.source.clone("data@base", "clone")

    # dont advise an option that doesnt help
    output = env.backup("--allow-empty", at=1, fails=True)
    assert "ZFS can't overwrite a clone" in output
    assert "Use --destroy-incompatible-datasets" not in output

    assert "ZFS can't overwrite a clone" in env.backup(
        "--allow-empty", "--destroy-incompatible-datasets", at=2, fails=True)
    assert env.target.snapshots("clone") == [0]

    # the user follows the advice
    env.shell("zfs rename {} {}".format(env.target.name("clone"), env.target.name("old_clone")))
    env.backup("--allow-empty", at=3)
    assert env.target.snapshots("old_clone") == [0]
    assert env.target.snapshots("clone") == [1, 2, 3]
    assert env.target.origin("clone") == "data@base"


def test_existing_dataset_without_snapshots(env: ZfsTestEnvironment):
    """There are no snapshots to destroy, but the data of the dataset would be lost. So this needs the highest level."""
    env.source.create("data")
    env.target.create("data")
    env.target.write("data")

    output = env.backup("--destroy-incompatible-snapshots", at=0, fails=True)
    assert "Use --destroy-incompatible-datasets" in output
    assert env.target.has_written_data("data")

    env.backup("--destroy-incompatible-datasets", at=1)
    assert env.target.snapshots("data") == [0]
    assert not env.target.has_written_data("data")


def test_unrelated_snapshots_with_the_same_name_are_not_thinned(env: ZfsTestEnvironment):
    """They are not from our source, so the thinner shouldn't touch them."""
    env.source.create("data")
    env.target.create("data")
    for snapshot_time in [0, 1]:
        env.source.snapshot("data", at=snapshot_time)
        env.target.write("data")
        env.target.snapshot("data", at=snapshot_time)

    env.backup("--allow-empty", "--keep-target=1", "--destroy-incompatible-snapshots", at=2, fails=True)

    assert env.target.snapshots("data") == [0, 1]


def test_nothing_is_destroyed_if_nothing_is_sent(env: ZfsTestEnvironment):
    """Otherwise the user would lose the old data, without getting a new backup for it."""
    env.source.create("data")
    env.target.create("data")
    env.target.snapshot("data@unknown")
    env.target.write("data")

    env.backup("--no-snapshot", "--destroy-incompatible-datasets", at=0)  # source has no snapshots yet
    env.backup("--no-send", "--destroy-incompatible-datasets", at=0)

    assert env.target.snapshots("data") == ["unknown"]
    assert env.target.has_written_data("data")
