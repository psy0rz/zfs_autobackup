"""Tests of the test environment itself."""
import os
import subprocess
import sys
import tempfile
from pathlib import Path
from typing import Iterator

import pytest

from regression.zfs_test_environment import ZfsTestEnvironment, remove_stale_environments


@pytest.fixture
def other_env(env: ZfsTestEnvironment) -> Iterator[ZfsTestEnvironment]:
    """a second environment, that exists at the same time"""
    other_environment = ZfsTestEnvironment()
    try:
        other_environment.setup()
        yield other_environment
    finally:
        other_environment.teardown()


def test_environments_do_not_see_each_other(env: ZfsTestEnvironment, other_env: ZfsTestEnvironment):
    """The tests run in parallel, so a backup should only select the datasets of its own environment."""
    env.source.create("data")
    other_env.source.create("other_data")

    env.backup(at=0)

    assert env.target.all_snapshots() == {"data": [0]}
    assert other_env.source.all_snapshots() == {}
    assert other_env.target.datasets() == []


def test_backup_checks_the_prediction_of_test_mode(env: ZfsTestEnvironment):
    """--test can't know that this command will fail, so backup() should notice the difference."""
    env.source.create("data")
    with pytest.raises(AssertionError, match="--test predicted something else"):
        env.backup("--pre-snapshot-cmd=false", at=0, fails=True)


def test_teardown_removes_everything(env: ZfsTestEnvironment):
    """Both pools and the directory should be gone, also after a backup."""
    # env is only used to check the requirements
    environment = ZfsTestEnvironment()
    environment.setup()
    environment.source.create("data")
    environment.source.write("data")
    environment.backup(at=0)

    environment.teardown()

    assert not environment.source.pool_exists()
    assert not environment.target.pool_exists()
    assert not os.path.exists(environment.directory)


def test_destroy_pool_with_a_dataset_mounted_over_its_child(env: ZfsTestEnvironment):
    """A bug in the program can cause this. It should not block the test runs after that."""
    env.source.create("data/child")
    # -O is only necessary on OmniOS, because the directory is not empty
    env.shell("zfs unmount {data}; zfs mount {data}/child; zfs mount -O {data}".format(data=env.source.name("data")))

    env.source.destroy_pool()

    assert not env.source.pool_exists()


def test_only_stale_environments_are_removed(env: ZfsTestEnvironment, tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    """An environment is stale if its process is gone. Environments of other running tests should stay."""
    # use our own temporary directory, otherwise another test run that starts now would remove the stale one
    monkeypatch.setattr(tempfile, "tempdir", str(tmp_path))

    # a process that dies without a teardown
    killed_process_code = ("import os, sys, tempfile; from regression.zfs_test_environment import ZfsTestEnvironment; "
                           "tempfile.tempdir = sys.argv[1]; "
                           "environment = ZfsTestEnvironment(); environment.setup(); "
                           "print(environment.directory, flush=True); os._exit(1)")
    killed_process = subprocess.run([sys.executable, "-c", killed_process_code, str(tmp_path)],
                                    stdout=subprocess.PIPE, universal_newlines=True,
                                    env=dict(os.environ, PYTHONPATH=os.pathsep.join(sys.path)))
    stale_directory = killed_process.stdout.strip()
    stale_environment = ZfsTestEnvironment(environment_id=stale_directory.rpartition("_")[2])
    assert stale_environment.directory == stale_directory
    assert stale_environment.source.pool_exists()

    # Number 1 is already used by env, but that one is in the normal directory.
    live_environment = ZfsTestEnvironment(environment_id="{}x1000".format(os.getpid()))
    os.mkdir(live_environment.directory)
    try:
        live_environment.setup()

        remove_stale_environments()

        assert not stale_environment.source.pool_exists()
        assert not stale_environment.target.pool_exists()
        assert not os.path.exists(stale_directory)

        assert live_environment.source.pool_exists()
        assert live_environment.target.pool_exists()
    finally:
        live_environment.teardown()


def test_autobackup_property_is_only_set_on_source(env: ZfsTestEnvironment):
    """This is the same for create() and clone()."""
    autobackup_property = "autobackup:" + env.backup_name

    env.source.create("data")
    env.source.create("excluded", autobackup="false")
    env.source.create("unset", autobackup=None)
    env.target.create("data")

    assert env.source.property("data", autobackup_property) == "true"
    assert env.source.property("excluded", autobackup_property) == "false"
    assert env.source.property("unset", autobackup_property) == "-"
    assert env.target.property("data", autobackup_property) == "-"

    for pool in (env.source, env.target):
        pool.snapshot("data@base")
        pool.clone("data@base", "clone")
    env.source.clone("data@base", "unset_clone", autobackup=None)

    assert env.source.property("clone", autobackup_property) == "true"
    assert env.source.property("unset_clone", autobackup_property) == "-"
    assert env.target.property("clone", autobackup_property) == "-"


def test_names_and_times(env: ZfsTestEnvironment):
    """The translation between the short names and times in the tests, and the real names in ZFS."""
    env.source.create("data/child")
    env.source.snapshot("data/child@base")
    env.source.snapshot("data/child", at=0)
    env.source.snapshot("data/child", at=61)

    assert env.source.name("data/child", at=61) == "{}/data/child@{}-20101111000101".format(
        env.source.pool_name, env.backup_name)
    assert env.source.datasets() == ["data", "data/child"]
    assert env.source.snapshots("data") == []
    assert env.source.all_snapshots() == {"data/child": ["base", 0, 61]}
