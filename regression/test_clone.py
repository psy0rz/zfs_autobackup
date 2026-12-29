"""Source datasets that are clones should also become clones on the target."""
from regression.zfs_test_environment import ZfsTestEnvironment


def test_clone_stays_a_clone(env: ZfsTestEnvironment):
    """Note that "clone" comes before "data" in the list of datasets, but its origin has to be sent first."""
    env.source.create("data")
    env.source.snapshot("data@base")
    env.source.clone("data@base", "clone")

    output = env.backup(at=0)
    assert env.target.name("data") + " (new)\n" in output
    assert env.target.name("clone") + " (new clone)\n" in output

    # base is not ours, but it's sent because the clone needs it
    assert env.target.all_snapshots() == {"data": ["base", 0], "clone": [0]}
    assert env.target.origin("clone") == "data@base"

    # after that its just a normal incremental
    output = env.backup("--allow-empty", at=1)
    assert env.target.name("clone") + "\n" in output
    assert "(new" not in output
    assert env.target.all_snapshots() == {"data": ["base", 0, 1], "clone": [0, 1]}


def test_new_clone_is_mounted(env: ZfsTestEnvironment):
    """The initial transfer of a clone is an incremental from its origin, but it's still a new dataset."""
    env.source.create("data")
    env.source.snapshot("data@base")
    env.source.clone("data@base", "clone")

    env.backup(at=0)
    assert env.target.origin("clone") == "data@base"
    assert env.target.property("clone", "mounted") == "yes"

    # only the initial transfer should mount it
    env.shell("zfs unmount " + env.target.name("clone"))
    env.backup("--allow-empty", at=1)
    assert env.target.snapshots("clone") == [0, 1]
    assert env.target.property("clone", "mounted") == "no"


def test_clone_is_processed_before_its_child(env: ZfsTestEnvironment):
    """If the child is received first, an empty parent is created on the target. That would block the clone."""
    env.source.create("data")
    env.source.snapshot("data@base")
    env.source.clone("data@base", "clone")
    env.source.create("clone/child", autobackup=None)  # inherits it from clone

    env.backup(at=0)

    assert env.target.all_snapshots() == {"data": ["base", 0], "clone": [0], "clone/child": [0]}
    assert env.target.origin("clone") == "data@base"
    assert env.target.origin("clone/child") is None


def test_clone_is_processed_before_descendants_of_an_unselected_child(env: ZfsTestEnvironment):
    """The same problem, but the selected dataset is not a direct child of the clone."""
    env.source.create("data")
    env.source.snapshot("data@base")
    env.source.clone("data@base", "clone")
    env.source.create("clone/unselected", autobackup="false")
    env.source.create("clone/unselected/child")

    env.backup(at=0)

    assert env.target.all_snapshots() == {"data": ["base", 0], "clone": [0], "clone/unselected/child": [0]}
    assert env.target.origin("clone") == "data@base"


def test_clone_of_an_existing_backup(env: ZfsTestEnvironment):
    """The origin is a snapshot of our own, that an earlier backup already sent."""
    env.source.create("data")
    env.backup(at=0)
    env.source.clone("data@" + env.snapshot_suffix(0), "clone")

    env.backup("--allow-empty", at=1)

    assert env.target.all_snapshots() == {"data": [0, 1], "clone": [1]}
    assert env.target.origin("clone") == "data@" + env.snapshot_suffix(0)


def test_clone_of_a_clone(env: ZfsTestEnvironment):
    """Every origin has to be sent before its clone, which is the reverse of the alphabetical order here."""
    env.source.create("data")
    env.source.snapshot("data@base")
    env.source.clone("data@base", "clone")
    env.source.snapshot("clone@base")
    env.source.clone("clone@base", "a_clone")

    env.backup(at=0)

    assert env.target.origin("clone") == "data@base"
    assert env.target.origin("a_clone") == "clone@base"


def test_origin_is_kept_by_zfs(env: ZfsTestEnvironment):
    """The thinner doesn't know about clones, so it tries to destroy the origin. This shows an error, but it shouldn't stop
    the backup."""
    env.source.create("data")
    env.backup(at=0)
    env.source.clone("data@" + env.snapshot_suffix(0), "clone")

    assert "snapshot has dependent clones" in env.backup("--allow-empty", "--keep-source=0", at=1)

    assert env.source.all_snapshots() == {"data": [0]}
    assert env.target.all_snapshots() == {"data": [0, 1], "clone": [1]}


# ---- cases where it's impossible to send it as a clone


def test_origin_is_not_selected(env: ZfsTestEnvironment):
    """The origin will never be on the target, so the clone becomes a normal dataset."""
    env.source.create("data", autobackup=None)
    env.source.snapshot("data@base")
    env.source.clone("data@base", "clone")

    assert "Cannot replicate as clone" in env.backup(at=0)

    assert env.target.all_snapshots() == {"clone": [0]}
    assert env.target.origin("clone") is None


def test_origin_is_a_child_of_the_clone(env: ZfsTestEnvironment):
    """This happens after a zfs promote. The parent always has to be sent first, so it can't be a clone."""
    env.source.create("data")
    env.source.snapshot("data@base")
    env.source.clone("data@base", "data/child", autobackup=None)
    env.shell("zfs promote " + env.source.name("data/child"))
    assert env.source.origin("data") == "data/child@base"

    assert "lives on a namespace descendant" in env.backup(at=0)

    assert env.target.all_snapshots() == {"data": [0], "data/child": ["base", 0]}


def test_clones_with_origins_below_each_other(env: ZfsTestEnvironment):
    """p is a clone of q/x and q is a clone of p/y, so one of them has to be a full send. Clones that are not part of this
    circle should not be affected, even if they have to wait for it."""
    env.source.create("old_p/y")
    env.source.snapshot("old_p/y@base")
    env.source.clone("old_p/y@base", "q")
    env.source.create("q/x")
    env.source.snapshot("q/x@base")
    env.source.clone("q/x@base", "p")
    # OmniOS can't rename it below another dataset while it's mounted
    env.shell("zfs unmount {old_name}; zfs rename {old_name} {new_name}; zfs mount {new_name}".format(
        old_name=env.source.name("old_p/y"), new_name=env.source.name("p/y")))
    env.source.clone("q/x@base", "a_clone")

    assert env.backup(at=0).count("Cannot replicate as clone") == 1
    env.backup("--allow-empty", at=1)

    # it doesn't matter which one of the two is still a clone
    assert (env.target.origin("p"), env.target.origin("q")) in [("q/x@base", None), (None, "p/y@base")]
    assert env.target.origin("a_clone") == "q/x@base"


def test_target_was_created_as_a_parent(env: ZfsTestEnvironment):
    """A child of the clone was selected first, so the clone already exists on the target as an empty parent. ZFS can
    never receive a clone into an existing dataset."""
    env.source.create("data")
    env.source.snapshot("data@base")
    env.source.clone("data@base", "clone", autobackup=None)
    env.source.create("clone/child")
    env.backup("--other-snapshots", at=0)
    env.source.set_autobackup("clone", "true")

    output = env.backup("--allow-empty", at=1, fails=True)
    assert "Use --destroy-incompatible-datasets" in output
    assert "Cannot replicate as clone" not in output  # it's not doing a full send, so it shouldn't say so

    output = env.backup("--allow-empty", "--destroy-incompatible-datasets", at=2)
    assert "Cannot replicate as clone: target dataset already exists" in output
    assert env.target.origin("clone") is None

    # the next one is a normal incremental, and the child should not be harmed
    assert "Cannot replicate as clone" not in env.backup("--allow-empty", at=3)
    assert env.target.snapshots("clone") == [1, 2, 3]
    assert env.target.snapshots("clone/child") == [0, 1, 2, 3]


def test_target_has_incompatible_snapshots(env: ZfsTestEnvironment):
    """The target already has an unrelated dataset with the name of the clone. Only overwrite it with permission."""
    env.source.create("data")
    env.source.snapshot("data@base")
    env.source.clone("data@base", "clone")
    env.target.create("clone")
    env.target.snapshot("clone@unrelated")

    env.backup(at=0, fails=True)
    assert env.target.snapshots("clone") == ["unrelated"]

    env.backup("--allow-empty", "--destroy-incompatible-datasets", at=1)
    assert env.target.snapshots("clone") == [0, 1]


def test_no_clone_option_does_a_full_send(env: ZfsTestEnvironment):
    """The clone becomes a normal dataset, so the snapshot of its origin is not sent either."""
    env.source.create("data")
    env.source.snapshot("data@base")
    env.source.clone("data@base", "clone")

    env.backup("--no-clone", at=0)

    assert env.target.all_snapshots() == {"data": [0], "clone": [0]}
    assert env.target.origin("clone") is None
