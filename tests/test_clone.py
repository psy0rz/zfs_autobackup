from basetest import *


class TestZfsAutobackupClone(unittest.TestCase):
    """ZFS clone replication: source datasets that are themselves clones get
    replicated to the target as clones of the corresponding target-side origin
    snapshot, via 'zfs send -i <origin_snap> <clone>@<snap>'."""

    def setUp(self):
        prepare_zpools()
        self.longMessage = True

    def run_backup(self, snapshot_time, extra_options=""):
        """run a backup to test_target1 and return (exit_code, output)"""

        arguments = "test test_target1 --no-progress --verbose --allow-empty " + extra_options

        with OutputIO() as buf_out, OutputIO() as buf_err:
            with redirect_stdout(buf_out), redirect_stderr(buf_err):
                with mocktime(snapshot_time):
                    exit_code = ZfsAutobackup(arguments.split()).run()
            output = buf_out.getvalue() + buf_err.getvalue()

        print(output)
        return exit_code, output

    def assert_target_origin(self, target_name, expected_origin):
        """check the origin of a dataset on the target ("-" if its not a clone)"""
        origin = shelltest("zfs get -H -o value origin test_target1/" + target_name).strip()
        self.assertEqual(origin, expected_origin)

    def test_clone_happy_path(self):
        """Single run, both origin and clone selected. The origin snapshot is
        auto-included because a clone in the selection depends on it, so the user
        doesn't need --other-snapshots."""

        shelltest("zfs snapshot test_source1/fs1@base")
        shelltest("zfs clone test_source1/fs1@base test_source1/fs1_clone")
        shelltest("zfs set autobackup:test=true test_source1/fs1_clone")

        before = shelltest("zfs list -H -o name -r -t snapshot " + TEST_POOLS)

        with OutputIO() as buf_out, OutputIO() as buf_err:
            with redirect_stdout(buf_out), redirect_stderr(buf_err):
                with mocktime("20101111000000"):
                    self.assertFalse(ZfsAutobackup(
                        "test test_target1 --no-progress --verbose --test".split(" ")).run())
            combined = buf_out.getvalue() + buf_err.getvalue()

        print(combined)
        self.assertNotIn("guid", combined) # testing can give guid errors
        self.assertNotIn("STDERR", combined)
        after = shelltest("zfs list -H -o name -r -t snapshot " + TEST_POOLS)
        self.assertMultiLineEqual(before, after)

        with mocktime("20101111000000"):
            self.assertFalse(ZfsAutobackup(
                "test test_target1 --no-progress --verbose".split(" ")).run())

        r = shelltest("zfs list -H -o name -r -t snapshot,filesystem " + TEST_POOLS)
        self.assertMultiLineEqual(r, """
test_source1
test_source1/fs1
test_source1/fs1@base
test_source1/fs1@test-20101111000000
test_source1/fs1/sub
test_source1/fs1/sub@test-20101111000000
test_source1/fs1_clone
test_source1/fs1_clone@test-20101111000000
test_source2
test_source2/fs2
test_source2/fs2/sub
test_source2/fs2/sub@test-20101111000000
test_source2/fs3
test_source2/fs3/sub
test_target1
test_target1/test_source1
test_target1/test_source1/fs1
test_target1/test_source1/fs1@base
test_target1/test_source1/fs1@test-20101111000000
test_target1/test_source1/fs1/sub
test_target1/test_source1/fs1/sub@test-20101111000000
test_target1/test_source1/fs1_clone
test_target1/test_source1/fs1_clone@test-20101111000000
test_target1/test_source2
test_target1/test_source2/fs2
test_target1/test_source2/fs2/sub
test_target1/test_source2/fs2/sub@test-20101111000000
""")

        origin = shelltest("zfs get -H -o value origin test_target1/test_source1/fs1_clone").strip()
        self.assertEqual(origin, "test_target1/test_source1/fs1@base")

    def test_clone_origin_not_on_target_falls_back_to_full_send(self):
        """If the clone's origin isn't replicated, warn and fall back to full send."""

        shelltest("zfs inherit autobackup:test test_source1/fs1")
        shelltest("zfs snapshot test_source1/fs1@base")
        shelltest("zfs clone test_source1/fs1@base test_source1/fs1_clone")
        shelltest("zfs set autobackup:test=true test_source1/fs1_clone")

        before = shelltest("zfs list -H -o name -r -t snapshot " + TEST_POOLS)

        with OutputIO() as buf_out, OutputIO() as buf_err:
            with redirect_stdout(buf_out), redirect_stderr(buf_err):
                with mocktime("20101111000000"):
                    self.assertFalse(ZfsAutobackup(
                        "test test_target1 --no-progress --verbose --test".split(" ")).run())
            combined = buf_out.getvalue() + buf_err.getvalue()

        print(combined)
        self.assertIn("Cannot replicate as clone", combined)
        self.assertNotIn("STDERR", combined)
        after = shelltest("zfs list -H -o name -r -t snapshot " + TEST_POOLS)
        self.assertMultiLineEqual(before, after)

        with OutputIO() as buf_out, OutputIO() as buf_err:
            with redirect_stdout(buf_out), redirect_stderr(buf_err):
                with mocktime("20101111000000"):
                    self.assertFalse(ZfsAutobackup(
                        "test test_target1 --no-progress --verbose".split(" ")).run())
            combined = buf_out.getvalue() + buf_err.getvalue()

        print(combined)
        self.assertIn("Cannot replicate as clone", combined)
        self.assertNotIn("STDERR", combined)

        origin = shelltest("zfs get -H -o value origin test_target1/test_source1/fs1_clone").strip()
        self.assertEqual(origin, "-")

    def test_clone_after_initial_origin_backup(self):
        """First run backs up the origin; second run replicates a clone of it."""

        with mocktime("20101111000000"):
            self.assertFalse(ZfsAutobackup(
                "test test_target1 --no-progress --verbose".split(" ")).run())

        shelltest("zfs clone test_source1/fs1@test-20101111000000 test_source1/fs1_clone")
        shelltest("zfs set autobackup:test=true test_source1/fs1_clone")

        before = shelltest("zfs list -H -o name -r -t snapshot " + TEST_POOLS)

        with OutputIO() as buf_out, OutputIO() as buf_err:
            with redirect_stdout(buf_out), redirect_stderr(buf_err):
                with mocktime("20101111000001"):
                    self.assertFalse(ZfsAutobackup(
                        "test test_target1 --no-progress --verbose --allow-empty --test".split(" ")).run())
            combined = buf_out.getvalue() + buf_err.getvalue()

        print(combined)
        self.assertNotIn("STDERR", combined)
        after = shelltest("zfs list -H -o name -r -t snapshot " + TEST_POOLS)
        self.assertMultiLineEqual(before, after)

        with mocktime("20101111000001"):
            self.assertFalse(ZfsAutobackup(
                "test test_target1 --no-progress --verbose --allow-empty".split(" ")).run())

        origin = shelltest("zfs get -H -o value origin test_target1/test_source1/fs1_clone").strip()
        self.assertEqual(origin, "test_target1/test_source1/fs1@test-20101111000000")

    def test_no_clone_flag_disables_clone_replication(self):
        """--no-clone reverts to the previous full-send behaviour for clones."""

        shelltest("zfs snapshot test_source1/fs1@base")
        shelltest("zfs clone test_source1/fs1@base test_source1/fs1_clone")
        shelltest("zfs set autobackup:test=true test_source1/fs1_clone")

        before = shelltest("zfs list -H -o name -r -t snapshot " + TEST_POOLS)

        with OutputIO() as buf_out, OutputIO() as buf_err:
            with redirect_stdout(buf_out), redirect_stderr(buf_err):
                with mocktime("20101111000000"):
                    self.assertFalse(ZfsAutobackup(
                        "test test_target1 --no-progress --verbose --no-clone --test".split(" ")).run())
            combined = buf_out.getvalue() + buf_err.getvalue()

        print(combined)
        self.assertNotIn("STDERR", combined)
        after = shelltest("zfs list -H -o name -r -t snapshot " + TEST_POOLS)
        self.assertMultiLineEqual(before, after)

        with mocktime("20101111000000"):
            self.assertFalse(ZfsAutobackup(
                "test test_target1 --no-progress --verbose --no-clone".split(" ")).run())

        origin = shelltest("zfs get -H -o value origin test_target1/test_source1/fs1_clone").strip()
        self.assertEqual(origin, "-")

    def test_subsequent_incremental_after_clone_send(self):
        """A second run after a clone has been sent is a plain incremental."""

        shelltest("zfs snapshot test_source1/fs1@base")
        shelltest("zfs clone test_source1/fs1@base test_source1/fs1_clone")
        shelltest("zfs set autobackup:test=true test_source1/fs1_clone")

        with mocktime("20101111000000"):
            self.assertFalse(ZfsAutobackup(
                "test test_target1 --no-progress --verbose".split(" ")).run())

        before = shelltest("zfs list -H -o name -r -t snapshot " + TEST_POOLS)

        with OutputIO() as buf_out, OutputIO() as buf_err:
            with redirect_stdout(buf_out), redirect_stderr(buf_err):
                with mocktime("20101111000001"):
                    self.assertFalse(ZfsAutobackup(
                        "test test_target1 --no-progress --verbose --allow-empty --test".split(" ")).run())
            combined = buf_out.getvalue() + buf_err.getvalue()

        print(combined)
        self.assertNotIn("STDERR", combined)
        after = shelltest("zfs list -H -o name -r -t snapshot " + TEST_POOLS)
        self.assertMultiLineEqual(before, after)

        with mocktime("20101111000001"):
            self.assertFalse(ZfsAutobackup(
                "test test_target1 --no-progress --verbose --allow-empty".split(" ")).run())

        r = shelltest("zfs list -H -o name -t snapshot test_target1/test_source1/fs1_clone")
        self.assertMultiLineEqual(r, """
test_target1/test_source1/fs1_clone@test-20101111000000
test_target1/test_source1/fs1_clone@test-20101111000001
""")

        origin = shelltest("zfs get -H -o value origin test_target1/test_source1/fs1_clone").strip()
        self.assertEqual(origin, "test_target1/test_source1/fs1@base")

    def test_topological_sort_processes_origin_before_clone(self):
        """When the clone alphabetically precedes its origin, the topo sort still
        processes the origin first so the clone can pin to its target origin."""

        shelltest("zfs snapshot test_source1/fs1@base")
        shelltest("zfs clone test_source1/fs1@base test_source1/aaa_clone")
        shelltest("zfs set autobackup:test=true test_source1/aaa_clone")

        before = shelltest("zfs list -H -o name -r -t snapshot " + TEST_POOLS)

        with OutputIO() as buf_out, OutputIO() as buf_err:
            with redirect_stdout(buf_out), redirect_stderr(buf_err):
                with mocktime("20101111000000"):
                    self.assertFalse(ZfsAutobackup(
                        "test test_target1 --no-progress --verbose --test".split(" ")).run())
            combined = buf_out.getvalue() + buf_err.getvalue()

        print(combined)
        self.assertNotIn("STDERR", combined)
        after = shelltest("zfs list -H -o name -r -t snapshot " + TEST_POOLS)
        self.assertMultiLineEqual(before, after)

        with mocktime("20101111000000"):
            self.assertFalse(ZfsAutobackup(
                "test test_target1 --no-progress --verbose".split(" ")).run())

        origin = shelltest("zfs get -H -o value origin test_target1/test_source1/aaa_clone").strip()
        self.assertEqual(origin, "test_target1/test_source1/fs1@base")

    def test_test_mode_makes_no_changes_for_clones(self):
        """--test must not modify anything, even when clone handling is exercised."""

        shelltest("zfs snapshot test_source1/fs1@base")
        shelltest("zfs clone test_source1/fs1@base test_source1/fs1_clone")
        shelltest("zfs set autobackup:test=true test_source1/fs1_clone")

        with OutputIO() as buf_out, OutputIO() as buf_err:
            with redirect_stdout(buf_out), redirect_stderr(buf_err):
                with mocktime("20101111000000"):
                    self.assertFalse(ZfsAutobackup(
                        "test test_target1 --no-progress --verbose --test".split(" ")).run())
            combined = buf_out.getvalue() + buf_err.getvalue()

        print(combined)
        self.assertNotIn("STDERR", combined)

        r = shelltest("zfs list -H -o name -r -t snapshot,filesystem test_target1")
        self.assertMultiLineEqual(r, """
test_target1
""")

    def test_clone_is_processed_before_its_children(self):
        """A clone that has a (non-clone) child: the clone has to be received before the child, otherwise an empty
        parent is created on the target, which blocks the clone."""

        shelltest("zfs snapshot test_source1/fs1@base")
        shelltest("zfs clone test_source1/fs1@base test_source1/fs1_clone")
        shelltest("zfs create test_source1/fs1_clone/child")
        shelltest("zfs set autobackup:test=true test_source1/fs1_clone")

        exit_code, output = self.run_backup("20101111000000", "--test")
        self.assertEqual(exit_code, 0)
        self.assertNotIn("STDERR", output)

        exit_code, output = self.run_backup("20101111000000")
        self.assertEqual(exit_code, 0)

        # next one should be a normal incremental
        exit_code, output = self.run_backup("20101111000001")
        self.assertEqual(exit_code, 0)

        r = shelltest("zfs list -H -o name -r -t snapshot,filesystem test_target1/test_source1")
        self.assertMultiLineEqual(r, """
test_target1/test_source1
test_target1/test_source1/fs1
test_target1/test_source1/fs1@base
test_target1/test_source1/fs1@test-20101111000000
test_target1/test_source1/fs1@test-20101111000001
test_target1/test_source1/fs1/sub
test_target1/test_source1/fs1/sub@test-20101111000000
test_target1/test_source1/fs1/sub@test-20101111000001
test_target1/test_source1/fs1_clone
test_target1/test_source1/fs1_clone@test-20101111000000
test_target1/test_source1/fs1_clone@test-20101111000001
test_target1/test_source1/fs1_clone/child
test_target1/test_source1/fs1_clone/child@test-20101111000000
test_target1/test_source1/fs1_clone/child@test-20101111000001
""")
        self.assert_target_origin("test_source1/fs1_clone", "test_target1/test_source1/fs1@base")

    def test_clone_is_processed_before_descendants_of_unselected_child(self):
        """Same, but the dataset between the clone and its selected descendant is not selected itself."""

        shelltest("zfs snapshot test_source1/fs1@base")
        shelltest("zfs clone test_source1/fs1@base test_source1/fs1_clone")
        shelltest("zfs create -p test_source1/fs1_clone/unselected/selected")
        shelltest("zfs set autobackup:test=true test_source1/fs1_clone")
        shelltest("zfs set autobackup:test=false test_source1/fs1_clone/unselected")
        shelltest("zfs set autobackup:test=true test_source1/fs1_clone/unselected/selected")

        exit_code, output = self.run_backup("20101111000000")
        self.assertEqual(exit_code, 0)

        r = shelltest("zfs list -H -o name -r -t snapshot,filesystem test_target1/test_source1/fs1_clone")
        self.assertMultiLineEqual(r, """
test_target1/test_source1/fs1_clone
test_target1/test_source1/fs1_clone@test-20101111000000
test_target1/test_source1/fs1_clone/unselected
test_target1/test_source1/fs1_clone/unselected/selected
test_target1/test_source1/fs1_clone/unselected/selected@test-20101111000000
""")
        self.assert_target_origin("test_source1/fs1_clone", "test_target1/test_source1/fs1@base")

    def test_clones_with_origins_below_eachother(self):
        """p is a clone of q/x and q is a clone of p/y, so its impossible to process both origins first. One of them
        should become a full send, and the other one should still be a clone. Clones that are not part of this circle
        should not be affected, even if they have to wait for it."""

        shelltest("zfs create -p test_source1/old_p/y")
        shelltest("zfs snapshot test_source1/old_p/y@base")
        shelltest("zfs clone test_source1/old_p/y@base test_source1/q")
        shelltest("zfs create test_source1/q/x")
        shelltest("zfs snapshot test_source1/q/x@base")
        shelltest("zfs clone test_source1/q/x@base test_source1/p")
        shelltest("zfs rename test_source1/old_p/y test_source1/p/y")
        shelltest("zfs destroy test_source1/old_p")
        shelltest("zfs clone test_source1/q/x@base test_source1/a_clone")
        shelltest("zfs set autobackup:test=true test_source1/p")
        shelltest("zfs set autobackup:test=true test_source1/q")
        shelltest("zfs set autobackup:test=true test_source1/a_clone")

        exit_code, output = self.run_backup("20101111000000", "--test")
        self.assertEqual(exit_code, 0)
        self.assertNotIn("STDERR", output)

        exit_code, output = self.run_backup("20101111000000")
        self.assertEqual(exit_code, 0)
        self.assertEqual(output.count("Cannot replicate as clone"), 1)

        exit_code, output = self.run_backup("20101111000001")
        self.assertEqual(exit_code, 0)

        # it doesnt matter which one of the two is still a clone
        target_origins = shelltest("zfs get -H -o value origin test_target1/test_source1/p test_target1/test_source1/q")
        self.assertIn(target_origins.split(), [
            ["-", "test_target1/test_source1/p/y@base"],
            ["test_target1/test_source1/q/x@base", "-"],
        ])
        self.assert_target_origin("test_source1/a_clone", "test_target1/test_source1/q/x@base")

    def test_clone_when_target_was_created_as_parent(self):
        """If a child of the clone was selected first, the clone already exists on the target as an empty parent. ZFS can
        never receive a clone into an existing dataset, so we should do a full send if the user allows overwriting."""

        exit_code, output = self.run_backup("20101111000000")
        self.assertEqual(exit_code, 0)

        # note that the origin is available on the target
        shelltest("zfs clone test_source1/fs1@test-20101111000000 test_source1/fs1_clone")
        shelltest("zfs create test_source1/fs1_clone/child")
        shelltest("zfs set autobackup:test=true test_source1/fs1_clone/child")

        exit_code, output = self.run_backup("20101111000001")
        self.assertEqual(exit_code, 0)

        shelltest("zfs set autobackup:test=true test_source1/fs1_clone")

        # not allowed to overwrite
        exit_code, output = self.run_backup("20101111000002")
        self.assertEqual(exit_code, 1)
        self.assertIn("Use --destroy-incompatible-datasets", output)
        # its not doing a full send, so it shouldnt say so
        self.assertNotIn("Cannot replicate as clone", output)

        exit_code, output = self.run_backup("20101111000003", "--destroy-incompatible-datasets --test")
        self.assertEqual(exit_code, 0)
        self.assertNotIn("STDERR", output)

        exit_code, output = self.run_backup("20101111000003", "--destroy-incompatible-datasets")
        self.assertEqual(exit_code, 0)
        self.assertIn("Cannot replicate as clone: target dataset already exists", output)

        # next one should be a normal incremental, without warnings
        exit_code, output = self.run_backup("20101111000004")
        self.assertEqual(exit_code, 0)
        self.assertNotIn("Cannot replicate as clone", output)

        # the child should not be harmed
        r = shelltest("zfs list -H -o name -r -t snapshot,filesystem test_target1/test_source1/fs1_clone")
        self.assertMultiLineEqual(r, """
test_target1/test_source1/fs1_clone
test_target1/test_source1/fs1_clone@test-20101111000002
test_target1/test_source1/fs1_clone@test-20101111000003
test_target1/test_source1/fs1_clone@test-20101111000004
test_target1/test_source1/fs1_clone/child
test_target1/test_source1/fs1_clone/child@test-20101111000001
test_target1/test_source1/fs1_clone/child@test-20101111000002
test_target1/test_source1/fs1_clone/child@test-20101111000003
test_target1/test_source1/fs1_clone/child@test-20101111000004
""")
        self.assert_target_origin("test_source1/fs1_clone", "-")

    def test_clone_when_target_has_incompatible_snapshots(self):
        """The target of the clone exists and has only unrelated snapshots: overwrite it with a full send."""

        shelltest("zfs snapshot test_source1/fs1@base")
        shelltest("zfs clone test_source1/fs1@base test_source1/fs1_clone")
        shelltest("zfs set autobackup:test=true test_source1/fs1_clone")
        shelltest("zfs create -p test_target1/test_source1/fs1_clone")
        shelltest("zfs snapshot test_target1/test_source1/fs1_clone@unrelated")

        # nothing should be destroyed without permission
        exit_code, output = self.run_backup("20101111000000")
        self.assertEqual(exit_code, 1)
        r = shelltest("zfs list -H -o name -r -t snapshot test_target1/test_source1/fs1_clone")
        self.assertMultiLineEqual(r, """
test_target1/test_source1/fs1_clone@unrelated
""")

        exit_code, output = self.run_backup("20101111000001", "--destroy-incompatible-datasets")
        self.assertEqual(exit_code, 0)
        r = shelltest("zfs list -H -o name -r -t snapshot test_target1/test_source1/fs1_clone")
        self.assertMultiLineEqual(r, """
test_target1/test_source1/fs1_clone@test-20101111000000
test_target1/test_source1/fs1_clone@test-20101111000001
""")

    def test_resume_partial_clone(self):
        """A partially received clone exists on the target, but we should still resume it as a clone."""

        shelltest("zfs snapshot test_source1/fs1@base")
        exit_code, output = self.run_backup("20101111000000", "--other-snapshots")
        self.assertEqual(exit_code, 0)

        shelltest("zfs clone test_source1/fs1@base test_source1/fs1_clone")
        shelltest("dd if=/dev/urandom of=/test_source1/fs1_clone/data bs=1M count=20")
        shelltest("zfs snapshot test_source1/fs1_clone@test-20101111000001")
        shelltest("zfs set autobackup:test=true test_source1/fs1_clone")

        # this fails and leaves a resume token
        shelltest("zfs send -i test_source1/fs1@base test_source1/fs1_clone@test-20101111000001 | head -c 9000000 | "
                  "zfs recv -s -u test_target1/test_source1/fs1_clone || true")
        resume_token = shelltest("zfs get -H -o value receive_resume_token test_target1/test_source1/fs1_clone").strip()
        self.assertNotEqual(resume_token, "-")

        exit_code, output = self.run_backup("20101111000002", "--test")
        self.assertEqual(exit_code, 0)
        self.assertIn(": resuming", output)

        exit_code, output = self.run_backup("20101111000002")
        self.assertEqual(exit_code, 0)
        self.assertIn(": resuming", output)

        r = shelltest("zfs list -H -o name -r -t snapshot test_target1/test_source1/fs1_clone")
        self.assertMultiLineEqual(r, """
test_target1/test_source1/fs1_clone@test-20101111000001
test_target1/test_source1/fs1_clone@test-20101111000002
""")
        self.assert_target_origin("test_source1/fs1_clone", "test_target1/test_source1/fs1@base")

    def test_clone_aborted_resume_on_existing_dataset(self):
        """A full send that was overwriting an existing empty dataset can't be resumed anymore. After aborting it, the
        empty dataset still exists, so we still can't send it as a clone."""

        shelltest("zfs snapshot test_source1/fs1@base")
        exit_code, output = self.run_backup("20101111000000", "--other-snapshots")
        self.assertEqual(exit_code, 0)

        shelltest("zfs clone test_source1/fs1@base test_source1/fs1_clone")
        shelltest("dd if=/dev/urandom of=/test_source1/fs1_clone/data bs=1M count=20")
        shelltest("zfs set autobackup:test=true test_source1/fs1_clone")

        # leave an invalid resume token on an existing dataset
        shelltest("zfs create test_target1/test_source1/fs1_clone")
        shelltest("zfs snapshot test_source1/fs1_clone@test-20101111000001")
        shelltest("zfs send test_source1/fs1_clone@test-20101111000001 | head -c 9000000 | "
                  "zfs recv -F -s -u test_target1/test_source1/fs1_clone || true")
        resume_token = shelltest("zfs get -H -o value receive_resume_token test_target1/test_source1/fs1_clone").strip()
        self.assertNotEqual(resume_token, "-")
        shelltest("zfs destroy test_source1/fs1_clone@test-20101111000001")

        exit_code, output = self.run_backup("20101111000002", "--destroy-incompatible-datasets")
        self.assertEqual(exit_code, 0)
        self.assertIn("Aborting resume, its no longer valid", output)
        self.assertIn("Cannot replicate as clone: target dataset already exists", output)

        r = shelltest("zfs list -H -o name -r -t snapshot test_target1/test_source1/fs1_clone")
        self.assertMultiLineEqual(r, """
test_target1/test_source1/fs1_clone@test-20101111000002
""")
        self.assert_target_origin("test_source1/fs1_clone", "-")

    def test_promoted_clone_origin_on_namespace_descendant_warns_and_falls_back(self):
        """After 'zfs promote', the original parent becomes a clone whose origin lives
        on one of its own namespace descendants. The parent has to be received first,
        so its origin can't be on the target yet: we detect this upfront, warn, and fall
        back to a full send. This should work without any --destroy-... options."""

        shelltest("zfs snapshot test_source1/fs1@s1")
        shelltest("zfs clone test_source1/fs1@s1 test_source1/fs1/inner_clone")
        shelltest("zfs promote test_source1/fs1/inner_clone")

        origin = shelltest("zfs get -H -o value origin test_source1/fs1").strip()
        self.assertEqual(origin, "test_source1/fs1/inner_clone@s1")

        before = shelltest("zfs list -H -o name -r -t snapshot " + TEST_POOLS)

        with OutputIO() as buf_out, OutputIO() as buf_err:
            with redirect_stdout(buf_out), redirect_stderr(buf_err):
                with mocktime("20101111000000"):
                    result = ZfsAutobackup(
                        "test test_target1 --no-progress --verbose --test".split(" ")).run()
            combined = buf_out.getvalue() + buf_err.getvalue()

        print(combined)
        self.assertFalse(result)
        self.assertIn("lives on a namespace descendant", combined)
        self.assertNotIn("STDERR", combined)
        after = shelltest("zfs list -H -o name -r -t snapshot " + TEST_POOLS)
        self.assertMultiLineEqual(before, after)

        with OutputIO() as buf_out, OutputIO() as buf_err:
            with redirect_stdout(buf_out), redirect_stderr(buf_err):
                with mocktime("20101111000000"):
                    result = ZfsAutobackup(
                        "test test_target1 --no-progress --verbose".split(" ")).run()
            combined = buf_out.getvalue() + buf_err.getvalue()

        print(combined)
        self.assertFalse(result)
        self.assertIn("lives on a namespace descendant", combined)
