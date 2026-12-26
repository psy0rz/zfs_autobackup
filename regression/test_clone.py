"""Source datasets that are clones should also become clones on the target."""
from regression.zfs_test_environment import ZfsTestEnvironment


def test_clone_stays_a_clone(env: ZfsTestEnvironment):
    env.source.create("data")
    env.source.snapshot("data@base")
    env.source.clone("data@base", "clone")

    env.check_test_mode(at=0)
    env.backup(at=0)

    # base is not ours, but it's sent because the clone needs it
    assert env.target.all_snapshots() == {"data": ["base", 0], "clone": [0]}
    assert env.target.origin("clone") == "data@base"

    # after that its just a normal incremental
    env.backup("--allow-empty", at=1)
    assert env.target.all_snapshots() == {"data": ["base", 0, 1], "clone": [0, 1]}


def test_clone_is_processed_before_its_child(env: ZfsTestEnvironment):
    """If the child is received first, an empty parent is created on the target. That would block the clone."""
    env.source.create("data")
    env.source.snapshot("data@base")
    env.source.clone("data@base", "clone")
    env.source.create("clone/child", autobackup=None)  # inherits it from clone

    env.check_test_mode(at=0)
    env.backup(at=0)

    assert env.target.all_snapshots() == {"data": ["base", 0], "clone": [0], "clone/child": [0]}
    assert env.target.origin("clone") == "data@base"
    assert env.target.origin("clone/child") is None


def test_no_clone_option_does_a_full_send(env: ZfsTestEnvironment):
    env.source.create("data")
    env.source.snapshot("data@base")
    env.source.clone("data@base", "clone")

    env.check_test_mode("--no-clone", at=0)
    env.backup("--no-clone", at=0)

    assert env.target.all_snapshots() == {"data": [0], "clone": [0]}
    assert env.target.origin("clone") is None
