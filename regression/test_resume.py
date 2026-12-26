"""Resuming or aborting an interrupted transfer."""
from regression.zfs_test_environment import ZfsTestEnvironment


def test_resume_initial(env: ZfsTestEnvironment):
    env.source.create("data")
    env.leave_partial_receive("data", at=0)

    assert ": resuming" in env.check_test_mode(at=1)
    assert ": resuming" in env.backup(at=1)
    assert env.target.snapshots("data") == [0]


def test_resume_incremental(env: ZfsTestEnvironment):
    env.source.create("data")
    env.backup(at=0)
    env.leave_partial_receive("data", at=1)

    assert ": resuming" in env.check_test_mode(at=2)
    assert ": resuming" in env.backup(at=2)
    assert env.target.snapshots("data") == [0, 1]


def test_abort_invalid_resume(env: ZfsTestEnvironment):
    """The snapshot that was being sent is gone, so it can't be resumed."""
    env.source.create("data")
    env.backup(at=0)
    env.leave_partial_receive("data", at=1)
    env.source.destroy("data", at=1)

    assert "Aborting resume, its no longer valid" in env.backup(at=2)
    assert env.target.snapshots("data") == [0, 2]
