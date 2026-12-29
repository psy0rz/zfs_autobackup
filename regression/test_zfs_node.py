"""ZfsNode without a complete backup."""
from __future__ import annotations

import datetime
import time
from pathlib import Path
from typing import Iterator

import pytest

from regression.zfs_test_environment import ZfsTestEnvironment, write_ssh_config
from zfs_autobackup.ExecuteNode import SshError
from zfs_autobackup.LogStub import LogStub
from zfs_autobackup.Thinner import Thinner
from zfs_autobackup.ZfsNode import ZfsNode
from zfs_autobackup.util import datetime_now

SNAPSHOT_FORMAT = "test-%Y%m%d%H%M%S"


def create_node(utc: bool = False, thinner: Thinner | None = None, ssh_to: str | None = None,
                ssh_config: str | None = None) -> ZfsNode:
    return ZfsNode(logger=LogStub(), utc=utc, snapshot_time_format=SNAPSHOT_FORMAT, hold_name="test",
                   ssh_config=ssh_config, ssh_to=ssh_to, readonly=False, description="[Test]", debug_output=False,
                   thinner=thinner, exclude_snapshot_patterns=[], tag_seperator="__")


# ---- timestamps, these don't need ZFS or root


@pytest.fixture(params=["UTC0", "EST5", "JST-9"])
def system_timezone(request: pytest.FixtureRequest, monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    with monkeypatch.context() as timezone_patch:
        timezone_patch.setenv("TZ", request.param)
        time.tzset()
        yield
    time.tzset()


@pytest.mark.usefixtures("system_timezone")
@pytest.mark.parametrize("utc", [False, True], ids=["local", "utc"])
def test_snapshot_age_does_not_depend_on_timezone(utc: bool):
    """The time in the snapshot name has no time zone, so it should be read in the same way as it was written."""
    node = create_node(utc=utc, thinner=Thinner("1min3h"))
    snapshots = [
        node.get_snapshot("pool/data@" + (datetime_now(utc) - datetime.timedelta(hours=hours)).strftime(SNAPSHOT_FORMAT))
        for hours in [4, 1, 0]]

    keeps, removes = node.thin_list(snapshots, keep_snapshots=[])

    assert keeps == snapshots[1:]
    assert removes == snapshots[:1]


# ---- detecting which options are supported


def test_supported_options(env: ZfsTestEnvironment):
    """An option is supported if zfs accepts it, also if the command then fails because the dataset doesn't exist."""
    # NOTE: over ssh, because this did hang there if file handles were not closed correctly
    node = create_node(ssh_to="localhost", ssh_config=env.ssh_config_path)
    assert not node.valid_command(["zfs", "send", "--invalid-option", "nonexisting"])
    assert node.valid_command(["zfs", "send", "-v", "nonexisting"])
    assert node.supported_send_options == ["-L", "-e", "-c"]
    assert node.supported_recv_options == ["-s"]


def test_ssh_failure_is_not_an_unsupported_option(tmp_path: Path):
    """Otherwise we would continue without that option for the rest of the run. (without resume support for example)"""
    ssh_config_path = str(tmp_path / "ssh_config")
    write_ssh_config(ssh_config_path, "Port 1")  # nothing listens there, so ssh fails
    node = create_node(ssh_to="localhost", ssh_config=ssh_config_path)

    with pytest.raises(SshError):
        node.valid_command(["zfs", "recv", "-s", "nonexisting"])

    for _ in range(2):  # the failure should not be cached as a result
        with pytest.raises(SshError):
            print(node.supported_recv_options)
