"""Resuming or aborting an interrupted transfer, and other transfer errors."""
import pytest

from regression.zfs_test_environment import ZfsTestEnvironment


def test_resume_initial(env: ZfsTestEnvironment):
    """The very first transfer of the dataset was interrupted, so the target has no snapshots yet."""
    env.source.create("data")
    env.leave_partial_receive("data", at=0)

    assert env.target.name("data") + " (new, resuming)\n" in env.backup(at=1)
    assert env.target.snapshots("data") == [0]


def test_resume_incremental(env: ZfsTestEnvironment):
    """The interrupted snapshot is resumed first, and after that the new snapshot is sent."""
    env.source.create("data")
    env.backup(at=0)
    env.leave_partial_receive("data", at=1)

    # only the first transfer is a resume
    output = env.backup("--allow-empty", at=2)
    assert output.count(env.target.name("data") + " (resuming)\n") == 1
    assert output.count(env.target.name("data") + "\n") == 1
    assert env.target.snapshots("data") == [0, 1, 2]


def test_resume_clone(env: ZfsTestEnvironment):
    """The clone already exists on the target because of the partial receive, but it should still become a clone."""
    env.source.create("data")
    env.source.snapshot("data@base")
    env.backup("--other-snapshots", at=0)
    env.source.clone("data@base", "clone")
    env.leave_partial_receive("clone", at=1)

    assert env.target.name("clone") + " (new clone, resuming)\n" in env.backup(at=2)
    assert env.target.snapshots("clone") == [1]
    assert env.target.origin("clone") == "data@base"


def test_ssh_failure_does_not_abort_the_resume(env: ZfsTestEnvironment, monkeypatch: pytest.MonkeyPatch):
    """If ssh fails while checking the resume token, we don't know if it's still valid. So keep it for the next run."""
    # the real ssh command, but it fails for the command that checks the token
    wrapper_directory = env.write_command_wrapper(
        "ssh",
        "case \"$*\" in *'zfs send -t '*' -n '*) echo 'ssh: connection failed' >&2; exit 255;; esac\n"
        "exec \"$REAL_COMMAND\" \"$@\"\n")
    env.source.create("data")
    env.leave_partial_receive("data", at=0)

    with monkeypatch.context() as failing_ssh:
        failing_ssh.setenv("PATH", wrapper_directory, prepend=":")
        assert "SSH failed" in env.backup("--ssh-source=localhost", at=1, fails=True)

    assert env.target.name("data") + " (new, resuming)\n" in env.backup("--ssh-source=localhost", at=2)
    assert env.target.snapshots("data") == [0]


# ---- resumes that have to be aborted


def test_abort_invalid_initial(env: ZfsTestEnvironment):
    """The snapshot that was being sent is gone, so it can't be resumed."""
    env.source.create("data")
    env.leave_partial_receive("data", at=0)
    env.source.destroy("data", at=0)

    assert "Aborting resume, its no longer valid" in env.backup(at=1)
    assert env.target.snapshots("data") == [1]


def test_abort_invalid_clone(env: ZfsTestEnvironment):
    """The partial clone is gone after the abort, so the next transfer can still make it a clone."""
    env.source.create("data")
    env.source.snapshot("data@base")
    env.backup("--other-snapshots", at=0)
    env.source.clone("data@base", "clone")
    env.leave_partial_receive("clone", at=1)
    env.source.destroy("clone", at=1)

    assert "Aborting resume, its no longer valid" in env.backup("--allow-empty", at=2)
    assert env.target.snapshots("clone") == [2]
    assert env.target.origin("clone") == "data@base"


def test_abort_invalid_incremental(env: ZfsTestEnvironment):
    """After the abort it continues with a normal incremental, from the snapshot that the target already has."""
    env.source.create("data")
    env.backup(at=0)
    env.leave_partial_receive("data", at=1)
    env.source.destroy("data", at=1)

    assert "Aborting resume, its no longer valid" in env.backup(at=2)
    assert env.target.snapshots("data") == [0, 2]


def test_abort_unwanted(env: ZfsTestEnvironment):
    """The target doesn't want to keep the snapshot that was being sent anymore."""
    env.source.create("data")
    env.backup(at=0)
    env.leave_partial_receive("data", at=1)

    assert "Aborting resume" in env.backup("--allow-empty", "--keep-target=0", at=2)
    assert env.target.snapshots("data") == [2]


def test_invalid_resume_without_anything_to_send(env: ZfsTestEnvironment):
    """The interrupted snapshot is gone and there is no newer one. This should not be an error."""
    env.source.create("data")
    env.backup(at=0)
    env.leave_partial_receive("data", at=1)
    env.source.destroy("data", at=1)

    env.backup("--no-snapshot", at=2)
    assert env.target.snapshots("data") == [0]


@pytest.mark.parametrize("is_clone", [False, True], ids=["normal", "clone"])
def test_abort_while_overwriting_an_existing_dataset(env: ZfsTestEnvironment, is_clone: bool):
    """Normally the target dataset is gone after aborting an initial transfer. But this one already existed, so it's still
    there and we need permission to overwrite it."""
    if is_clone:
        env.source.create("origin")
        env.source.snapshot("origin@base")
        env.source.clone("origin@base", "data")
    else:
        env.source.create("data")
    env.target.create("data")

    env.leave_partial_receive("data", at=0)
    env.source.destroy("data", at=0)
    output = env.backup(at=1, fails=True)
    assert "Aborting resume, its no longer valid" in output
    assert "Use --destroy-incompatible-datasets" in output
    env.source.destroy("data", at=1)

    env.leave_partial_receive("data", at=2)
    env.source.destroy("data", at=2)
    output = env.backup("--destroy-incompatible-datasets", at=3)
    assert "Aborting resume, its no longer valid" in output
    assert ("Cannot replicate as clone: target dataset already exists" in output) == is_clone
    assert env.target.snapshots("data") == [3]


# ---- other transfer errors


def test_ignore_transfer_errors(env: ZfsTestEnvironment, monkeypatch: pytest.MonkeyPatch):
    """Sometimes zfs recv returns an error, while the snapshot was received correctly."""
    # the real zfs command, but with another exit code
    wrapper_directory = env.write_command_wrapper(
        "zfs",
        "\"$REAL_COMMAND\" \"$@\" || exit $?\n"
        "[ \"$1\" != recv ]\n")
    monkeypatch.setenv("PATH", wrapper_directory, prepend=":")
    env.source.create("data")

    env.backup(at=0, fails=True, predictable=False)
    env.backup("--allow-empty", "--ignore-transfer-errors", at=1)
    assert env.target.snapshots("data") == [0, 1]
