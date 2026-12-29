"""Finding the latest common snapshot, and protecting it: on the source with a bookmark, or with a hold if bookmarks
can't be used. On the target always with a hold."""
from __future__ import annotations

import pytest

from regression.zfs_test_environment import ZfsTestEnvironment


def test_bookmark_replaces_hold(env: ZfsTestEnvironment):
    """The normal situation: a bookmark on the source, and a hold on the target."""
    env.source.create("data")
    env.backup(at=0)
    env.backup("--allow-empty", at=1)

    # only the last one is needed
    assert env.source.bookmarks("data") == [1]
    assert not env.source.has_hold("data", at=1)
    assert env.target.has_hold("data", at=1)


@pytest.mark.parametrize("side_without_features", ["source", "target"])
def test_pool_without_bookmark_support_uses_hold(env: ZfsTestEnvironment, side_without_features: str):
    """Bookmarks are only used if both pools support them."""
    # disables all the features
    getattr(env, side_without_features).recreate("-d")
    env.source.create("data")

    env.backup(at=0)
    env.backup("--allow-empty", at=1)

    assert env.target.snapshots("data") == [0, 1]
    assert env.source.has_hold("data", at=1)


def test_failing_bookmark_falls_back_to_hold(env: ZfsTestEnvironment, monkeypatch: pytest.MonkeyPatch):
    """For example if the user has no permission to make bookmarks. (see zfs allow)"""
    # the real zfs command, but it refuses to make bookmarks
    wrapper_directory = env.write_command_wrapper(
        "zfs",
        "[ \"$1\" != bookmark ] || { echo 'cannot create bookmark: permission denied' >&2; exit 1; }\n"
        "exec \"$REAL_COMMAND\" \"$@\"\n")
    env.source.create("data")
    env.source.snapshot("data", at=0)
    env.source.snapshot("data", at=1)
    options = ["--allow-empty", "--keep-source=0"]

    with monkeypatch.context() as without_bookmark_permission:
        without_bookmark_permission.setenv("PATH", wrapper_directory, prepend=":")

        # it shouldn't try it again for every snapshot. (--test can't know that it will fail)
        output = env.backup(*options, at=2, predictable=False)
        assert output.count("cannot create bookmark: permission denied") == 1
        assert env.target.snapshots("data") == [0, 1, 2]
        assert env.source.snapshots("data") == [2]
        assert env.source.has_hold("data", at=2)

        env.backup(*options, at=3, predictable=False)
        assert env.target.snapshots("data") == [0, 1, 2, 3]
        assert env.source.snapshots("data") == [3]
        assert env.source.has_hold("data", at=3)

    # bookmarks are used again as soon as its possible
    env.backup(*options, at=4)
    assert env.target.snapshots("data") == [0, 1, 2, 3, 4]
    assert env.source.bookmarks("data") == [4]


def test_bookmark_without_support_for_all_send_options(env: ZfsTestEnvironment, monkeypatch: pytest.MonkeyPatch):
    """The zfs of OmniOS can't send properties if the incremental base is a bookmark. So it should use the snapshot
    itself, as long as that exists."""
    # the real zfs command, with the same limitation
    wrapper_directory = env.write_command_wrapper(
        "zfs",
        "case \"$*\" in 'send '*'-p -i #'*)\n"
        "    echo 'Error: Unsupported flag with filesystem or bookmark.' >&2; exit 1;; esac\n"
        "exec \"$REAL_COMMAND\" \"$@\"\n")
    monkeypatch.setenv("PATH", wrapper_directory, prepend=":")
    env.source.create("data")
    env.backup(at=0)

    env.shell("zfs set test:sent=with_snapshot " + env.source.name("data"))
    assert "Sending without properties" not in env.backup("--allow-empty", at=1)
    assert env.target.property("data", "test:sent") == "with_snapshot"
    assert env.source.bookmarks("data") == [1]

    env.source.destroy("data", at=1)
    env.shell("zfs set test:sent=with_bookmark " + env.source.name("data"))
    assert "Sending without properties" in env.backup("--allow-empty", at=2)
    assert env.target.property("data", "test:sent") == "with_snapshot"
    assert env.target.snapshots("data") == [0, 1, 2]


def test_missing_bookmark_falls_back_to_snapshot(env: ZfsTestEnvironment):
    """Somebody destroyed the bookmark, but the source still has the snapshot itself."""
    env.source.create("data")
    env.backup(at=0)
    env.shell("zfs list -H -o name -t bookmark -d 1 {} | xargs -n1 zfs destroy".format(env.source.name("data")))
    assert env.source.bookmarks("data") == []

    env.backup("--allow-empty", at=1)

    assert env.target.snapshots("data") == [0, 1]
    assert env.source.bookmarks("data") == [1]


def test_existing_bookmark_is_used_again(env: ZfsTestEnvironment):
    """If the target dataset is gone, the same snapshot is sent again. Its bookmark already exists at that moment."""
    env.source.create("data")
    env.backup("--no-holds", at=0)
    env.shell("zfs destroy -r " + env.target.name("data"))
    assert env.source.bookmarks("data") == [0]

    env.backup("--no-holds", "--allow-empty", at=1)

    assert env.target.snapshots("data") == [0, 1]
    assert env.source.bookmarks("data") == [1]


def test_bookmark_of_another_snapshot_is_ignored(env: ZfsTestEnvironment):
    """The bookmark has the correct name, but it was made from another snapshot."""
    env.source.create("data")
    env.backup(at=0)
    bookmark_name = env.shell("zfs list -H -o name -t bookmark -d 1 " + env.source.name("data")).strip()
    env.source.snapshot("data@other")
    env.shell("zfs destroy {bookmark}; zfs bookmark {other_snapshot} {bookmark}".format(
        bookmark=bookmark_name, other_snapshot=env.source.name("data@other")))

    assert "Bookmark has mismatching GUID" in env.backup("--allow-empty", at=1)

    # it's not ours, so it shouldn't be destroyed
    assert env.source.bookmarks("data") == [0, 1]
    assert env.target.snapshots("data") == [0, 1]


def test_disable_bookmarks_later(env: ZfsTestEnvironment):
    """The existing bookmark should be left alone, and holds should be used instead."""
    env.source.create("data")
    env.backup(at=0)

    env.backup("--allow-empty", "--no-bookmarks", at=1)
    assert env.source.bookmarks("data") == [0]
    assert env.source.has_hold("data", at=1)

    env.backup("--allow-empty", at=2)
    assert env.source.bookmarks("data") == [0, 2]
    assert env.target.snapshots("data") == [0, 1, 2]


@pytest.mark.parametrize("destroy_source_snapshot", [False, True], ids=["snapshot_and_bookmark", "only_bookmark"])
def test_bookmark_of_other_snapshot_is_replaced(env: ZfsTestEnvironment, destroy_source_snapshot: bool):
    """A snapshot that isn't ours should be cleaned up in the same way, if it was the common snapshot."""
    env.source.create("data")
    env.source.snapshot("data@other")
    env.backup("--no-snapshot", "--other-snapshots", at=0)
    assert env.source.bookmarks("data") == ["other"]
    assert env.target.property("data@other", "userrefs") == "1"
    if destroy_source_snapshot:
        env.source.destroy("data@other")

    env.backup(at=1)

    assert env.target.snapshots("data") == ["other", 1]
    assert env.source.bookmarks("data") == [1]
    assert env.target.property("data@other", "userrefs") == "0"


def test_every_target_has_its_own_bookmark(env: ZfsTestEnvironment):
    """A backup to one target should not destroy the bookmark that another target still needs."""
    env.source.create("data")
    first_target = env.create_target("first")
    second_target = env.create_target("second")

    env.backup(target=first_target, at=0)
    env.backup("--no-snapshot", target=second_target, at=0)
    env.backup("--allow-empty", target=second_target, at=1)

    # bookmarks of the other target are shown with their name
    assert env.source.bookmarks("data", target=first_target)[0] == 0
    assert env.source.bookmarks("data", target=second_target)[1] == 1
    assert len(env.source.bookmarks("data")) == 2

    # still needs its old bookmark
    env.backup("--no-snapshot", "--keep-source=0", target=first_target, at=2)
    assert first_target.snapshots("data") == [0, 1]


# ---- holds


def test_hold_moves_to_the_latest_snapshot(env: ZfsTestEnvironment):
    """Only the latest common snapshot needs a hold, so the old one is released on both sides."""
    env.source.create("data")
    env.backup("--no-bookmarks", at=0)
    env.backup("--no-bookmarks", "--allow-empty", at=1)

    for pool in (env.source, env.target):
        assert not pool.has_hold("data", at=0)
        assert pool.has_hold("data", at=1)


def test_enable_bookmarks_later(env: ZfsTestEnvironment):
    """The old hold on the source should be released. For example after an upgrade from 3.x, that only used holds."""
    env.source.create("data")
    env.backup("--no-bookmarks", at=0)
    assert env.source.has_hold("data", at=0)

    env.backup("--allow-empty", at=1)

    assert env.source.snapshots("data") == [0, 1]
    assert not env.source.has_hold("data", at=0)
    assert env.source.bookmarks("data") == [1]


def test_new_clone_keeps_the_hold_on_its_origin(env: ZfsTestEnvironment):
    """The origin is also the common snapshot of its own dataset."""
    env.source.create("data")
    env.backup("--no-bookmarks", at=0)
    env.source.clone("data@" + env.snapshot_suffix(0), "clone")

    # only the clone gets a new snapshot, since data has no changes
    env.backup("--no-bookmarks", at=1)

    assert env.target.all_snapshots() == {"data": [0], "clone": [1]}
    assert env.source.has_hold("data", at=0)
    assert env.source.has_hold("clone", at=1)


def test_no_holds(env: ZfsTestEnvironment):
    """The user doesn't want holds, also if there is no bookmark to replace them."""
    env.source.create("data")
    env.backup("--no-bookmarks", "--no-holds", at=0)

    assert not env.source.has_hold("data", at=0)
    assert not env.target.has_hold("data", at=0)


# ---- common snapshots that were not made by us


@pytest.mark.parametrize("change_source_command", [
    "true",
    "zfs rename {data}@migrate {data}@renamed",
    "zfs bookmark {data}@migrate {data}#renamed; zfs destroy {data}@migrate",
], ids=["same_name", "renamed_snapshot", "renamed_bookmark"])
def test_migrate_from_another_tool(env: ZfsTestEnvironment, change_source_command: str):
    """Continue with any common snapshot or bookmark, also if only the guid is the same."""
    env.source.create("data")
    env.source.snapshot("data@migrate")
    env.shell("zfs create {}; zfs send {} | zfs recv {}".format(
        env.target.dataset_prefix, env.source.name("data@migrate"), env.target.name("data")))
    env.shell(change_source_command.format(data=env.source.name("data")))

    env.backup(at=0)

    assert env.target.snapshots("data") == ["migrate", 0]


def test_same_name_is_not_enough(env: ZfsTestEnvironment):
    """Snapshots with the same name but another guid are not a common snapshot."""
    env.source.create("data")
    env.backup(at=0)
    for pool in (env.source, env.target):
        pool.snapshot("data@same_name")

    # without the check, only zfs itself notices it
    env.backup("--allow-empty", "--no-guid-check", at=1, fails=True, predictable=False)
    env.backup("--no-snapshot", at=2)

    assert env.target.snapshots("data") == [0, "same_name", 1]
