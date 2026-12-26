import unittest
from unittest.mock import MagicMock

from zfs_autobackup.LogStub import LogStub
from zfs_autobackup.ZfsNode import ZfsNode


def _make_node():
    node = ZfsNode(
        logger=LogStub(),
        utc=False,
        snapshot_time_format="group1-%Y-%m-%d-%H%M",
        hold_name="zfs_autobackup:group1",
        ssh_config=None,
        ssh_to=None,
        readonly=False,
        description="[Source]",
        debug_output=False,
        thinner=None,
        exclude_snapshot_patterns=None,
        tag_seperator="__",
    )
    node.run = MagicMock(return_value=[])
    return node


def _make_dataset(node, name, existing_snap_names, written_since_ours):
    ds = node.get_container(name, force_exists=True)
    ds._snapshots_bookmarks = [
        node.get_snapshot("{}@{}".format(name, s), force_exists=True)
        for s in existing_snap_names
    ]
    ds._written_since_ours = written_since_ours
    return ds


class TestConsistentSnapshotExisting(unittest.TestCase):
    def test_all_changed_snapshots_already_exist_skips_snapshotting(self):
        # Issue #332: second target run in same minute bucket sees written > 0
        # on a dataset whose snapshot already exists; should skip snapshotting.
        node = _make_node()
        snap = "group1-2026-10-03-1605"
        ds_a = _make_dataset(node, "tank/appA", [snap], written_since_ours=4096)
        ds_b = _make_dataset(node, "tank/appB", ["group1-2026-10-02-1905"], written_since_ours=0)

        node.consistent_snapshot(
            [ds_a, ds_b],
            snap,
            min_changed_bytes=1,
            pre_snapshot_cmds=["echo pre"],
            post_snapshot_cmds=["echo post"],
        )

        node.run.assert_not_called()

    def test_some_snapshots_exist_raises_clear_error_without_snapshotting(self):
        # Partial existence would produce inconsistent cross-TXG snapshots;
        # refuse with an informative error and do not invoke zfs snapshot.
        node = _make_node()
        snap = "group1-2026-10-03-1605"
        ds_a = _make_dataset(node, "tank/appA", [snap], written_since_ours=4096)
        ds_b = _make_dataset(node, "tank/appB", ["group1-2026-10-02-1905"], written_since_ours=4096)

        with self.assertRaisesRegex(Exception, "already exists"):
            node.consistent_snapshot(
                [ds_a, ds_b],
                snap,
                min_changed_bytes=1,
                pre_snapshot_cmds=["echo pre"],
                post_snapshot_cmds=["echo post"],
            )

        node.run.assert_not_called()
        # ds_b's snapshot cache must not have been polluted with the uncreated snapshot
        self.assertEqual([s.name for s in ds_b.snapshots], ["tank/appB@group1-2026-10-02-1905"])

    def test_no_snapshots_exist_creates_atomic_pool_snapshot(self):
        node = _make_node()
        snap = "group1-2026-10-03-1605"
        ds_a = _make_dataset(node, "tank/appA", ["group1-2026-10-03-1600"], written_since_ours=4096)
        ds_b = _make_dataset(node, "tank/appB", ["group1-2026-10-03-1600"], written_since_ours=4096)

        node.consistent_snapshot(
            [ds_a, ds_b],
            snap,
            min_changed_bytes=1,
            pre_snapshot_cmds=["echo pre"],
            post_snapshot_cmds=["echo post"],
        )

        cmds = [call.kwargs.get("cmd", call.args[0] if call.args else None) for call in node.run.call_args_list]
        self.assertEqual(cmds, [
            ["echo", "pre"],
            ["zfs", "snapshot", "tank/appA@" + snap, "tank/appB@" + snap],
            ["echo", "post"],
        ])


if __name__ == "__main__":
    unittest.main()
