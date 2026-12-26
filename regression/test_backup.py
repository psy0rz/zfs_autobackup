"""The basics: snapshotting and sending."""
import pytest

from regression.zfs_test_environment import ZfsTestEnvironment


def test_incremental(env: ZfsTestEnvironment):
    env.source.create("data")
    env.backup(at=0)
    env.backup("--allow-empty", at=1)
    assert env.target.snapshots("data") == [0, 1]


def test_volume(env: ZfsTestEnvironment):
    env.source.create("volume", "-V", "10M")
    env.check_test_mode(at=0)
    env.backup(at=0)
    env.backup("--allow-empty", at=1)
    assert env.target.snapshots("volume") == [0, 1]
    assert env.target.property("volume", "type") == "volume"


def test_no_snapshot_without_changes(env: ZfsTestEnvironment):
    env.source.create("data")
    env.backup(at=0)
    env.backup(at=1)
    assert env.source.snapshots("data") == [0]

    env.source.write("data")
    env.backup(at=2)
    assert env.source.snapshots("data") == [0, 2]
    assert env.target.snapshots("data") == [0, 2]


def test_min_change(env: ZfsTestEnvironment):
    env.source.create("data")
    env.backup("--min-change=3000000", at=0)

    env.source.write("data", megabytes=1)
    env.backup("--min-change=3000000", at=1)
    assert env.source.snapshots("data") == [0]

    env.source.write("data", megabytes=5)
    env.backup("--min-change=3000000", at=2)
    assert env.source.snapshots("data") == [0, 2]


def test_snapshot_only_mode(env: ZfsTestEnvironment):
    env.source.create("data")
    env.backup(send=False, at=0)
    env.backup("--allow-empty", send=False, at=1)
    assert env.source.snapshots("data") == [0, 1]
    assert env.target.datasets() == []


def test_no_send(env: ZfsTestEnvironment):
    env.source.create("data")
    env.backup("--no-send", at=0)
    assert env.source.snapshots("data") == [0]
    assert env.target.datasets() == []


def test_no_snapshot(env: ZfsTestEnvironment):
    env.source.create("data")
    env.backup("--no-snapshot", at=0)
    assert env.source.snapshots("data") == []
    assert env.target.datasets() == []


def test_test_mode_changes_nothing(env: ZfsTestEnvironment):
    env.source.create("data")
    env.check_test_mode(at=0)

    env.backup(at=0)
    env.check_test_mode("--allow-empty", at=1)
    env.check_test_mode("--allow-empty", "--keep-source=0", "--keep-target=0", at=1)


def test_other_snapshots(env: ZfsTestEnvironment):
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
    env.source.create("data")
    command_log_path = env.directory + "/commands"
    options = ["--pre-snapshot-cmd=sh -c 'echo pre1 >> {}'".format(command_log_path),
               "--pre-snapshot-cmd=sh -c 'echo pre2 >> {}'".format(command_log_path),
               "--post-snapshot-cmd=false",  # should be ignored
               "--post-snapshot-cmd=sh -c 'echo post >> {}'".format(command_log_path)]

    env.check_test_mode(*options, at=0)
    env.backup(*options, at=0)
    assert env.shell("cat " + command_log_path).split() == ["pre1", "pre2", "post"]

    # snapshot already exists, so this fails. The post command should still clean up.
    env.backup("--allow-empty", *options, at=0, fails=True)
    assert env.shell("cat " + command_log_path).split() == ["pre1", "pre2", "post"] * 2


def test_failing_pre_snapshot_command(env: ZfsTestEnvironment):
    env.source.create("data")
    env.backup("--pre-snapshot-cmd=false",
               "--pre-snapshot-cmd=touch {}/pre".format(env.directory),
               "--post-snapshot-cmd=touch {}/post".format(env.directory),
               at=0, fails=True)

    assert env.source.snapshots("data") == []
    assert env.shell("cd {}; ls pre post 2>/dev/null || true".format(env.directory)).split() == ["post"]


def test_failed_dataset_does_not_stop_the_others(env: ZfsTestEnvironment):
    env.source.create("bad")
    env.source.create("good")
    env.target.create("bad")  # exists without snapshots, so it's incompatible

    assert "1 dataset(s) failed!" in env.backup(at=0, fails=True)
    assert env.target.all_snapshots() == {"good": [0]}


def test_debug_stops_at_first_failed_dataset(env: ZfsTestEnvironment):
    env.source.create("bad")
    env.source.create("good")
    env.target.create("bad")

    with pytest.raises(Exception, match="has no snapshots"):
        env.backup("--debug", at=0)
    assert env.target.all_snapshots() == {}


def test_missing_target_path(env: ZfsTestEnvironment):
    env.source.create("data")
    missing_target = env.create_target("missing")
    env.shell("zfs destroy " + missing_target.path)

    assert "Please create this dataset" in env.backup(target=missing_target, at=0, fails=True)
