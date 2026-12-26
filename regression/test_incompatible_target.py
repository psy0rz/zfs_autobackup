"""Target datasets that can't be used as they are. Nothing on the target may ever be destroyed, unless the user specified
the --destroy option for exactly that level."""
from regression.zfs_test_environment import ZfsTestEnvironment


# ---- --destroy-changes


def test_changes_after_the_latest_snapshot(env: ZfsTestEnvironment):
    env.source.create("data")
    env.backup("--destroy-changes", at=0)  # no problem if there is no target yet
    env.target.write("data")

    # there is nothing to send, so the changes are no problem
    env.backup("--no-snapshot", "--destroy-changes", at=1)
    assert env.target.has_written_data("data")

    for test_options in [["--test"], []]:
        assert "Use --destroy-changes" in env.backup("--allow-empty", *test_options, at=1, fails=True)
    assert env.target.has_written_data("data")

    env.check_test_mode("--allow-empty", "--destroy-changes", at=2)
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
    env.source.create("data")
    env.backup(at=0)
    env.target.write("data")
    env.target.snapshot("data@incompatible")
    env.target.write("data")

    for test_options in [["--test"], []]:
        output = env.backup("--allow-empty", "--destroy-changes", *test_options, at=1, fails=True)
        assert "@incompatible: Incompatible snapshot" in output
        assert "Use --destroy-incompatible-snapshots" in output
    assert env.target.snapshots("data") == [0, "incompatible"]
    assert env.target.has_written_data("data")

    env.check_test_mode("--allow-empty", "--destroy-incompatible-snapshots", at=2)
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

    env.check_test_mode("--allow-empty", "--destroy-incompatible-snapshots", at=2)
    env.backup("--allow-empty", "--destroy-incompatible-snapshots", at=2)

    assert env.target.snapshots("data") == [0, 1, 2]
    assert env.target.property("data", "guid", at=1) == env.source.property("data", "guid", at=1)


# ---- --destroy-incompatible-datasets


def test_no_common_snapshot(env: ZfsTestEnvironment):
    env.source.create("data")
    env.backup("--no-bookmarks", "--no-holds", at=0)
    env.source.destroy("data", at=0)

    for test_options in [["--test"], []]:
        output = env.backup("--destroy-incompatible-snapshots", *test_options, at=1, fails=True)
        assert "Incompatible dataset!" in output
        assert "Use --destroy-incompatible-datasets" in output
    assert env.target.snapshots("data") == [0]

    # starts over, with the snapshot that the failed run already made
    assert "Overwriting incompatible dataset" in env.check_test_mode("--destroy-incompatible-datasets", at=2)
    env.backup("--destroy-incompatible-datasets", at=2)
    assert env.target.snapshots("data") == [1]


def test_existing_dataset_without_snapshots(env: ZfsTestEnvironment):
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
    env.source.create("data")
    env.target.create("data")
    env.target.snapshot("data@unknown")
    env.target.write("data")

    env.backup("--no-snapshot", "--destroy-incompatible-datasets", at=0)  # source has no snapshots yet
    env.backup("--no-send", "--destroy-incompatible-datasets", at=0)

    assert env.target.snapshots("data") == ["unknown"]
    assert env.target.has_written_data("data")
