from basetest import *


class TestNoThinningMissing(unittest.TestCase):

    def setUp(self):
        prepare_zpools()
        self.longMessage = True

    def run_backup(self, args):
        with OutputIO() as buf:
            with redirect_stdout(buf), redirect_stderr(buf):
                self.assertFalse(ZfsAutobackup(args.split(" ")).run())
            print(buf.getvalue())
            return buf.getvalue()

    def test_no_thinning_missing(self):
        with mocktime("20101111000000"):
            self.run_backup("test test_target1 --no-progress --verbose --allow-empty")
        with mocktime("20101112000000"):
            self.run_backup("test test_target1 --no-progress --verbose --allow-empty")

        # deselected, which makes it missing on the source just as destroying it would
        shelltest("zfs set autobackup:test=false test_source1/fs1/sub")

        with self.subTest("missing dataset keeps its history, present ones are thinned"):
            with mocktime("20101113000000"):
                out = self.run_backup(
                    "test test_target1 --no-progress --verbose --no-snapshot --keep-target 1 --no-thinning-missing")

            self.assertIn("test_target1/test_source1/fs1/sub: Missing on source, not thinning", out)
            self.assertNotIn("test_target1/test_source1/fs1/sub@test-20101111000000: Destroying", out)
            self.assertIn("test_target1/test_source1/fs1@test-20101111000000: Destroying", out)
            # parents of datasets still backed up are not reported
            self.assertNotIn("test_target1/test_source1: Missing", out)
            self.assertNotIn("test_target1: Missing", out)

            r = shelltest("zfs list -H -o name -t snapshot -r test_target1/test_source1/fs1/sub")
            self.assertMultiLineEqual(r, """
test_target1/test_source1/fs1/sub@test-20101111000000
test_target1/test_source1/fs1/sub@test-20101112000000
""")

        with self.subTest("without the option, missing datasets are thinned as before"):
            with mocktime("20101113000000"):
                out = self.run_backup("test test_target1 --no-progress --verbose --no-snapshot --keep-target 1")

            self.assertIn("test_target1/test_source1/fs1/sub@test-20101111000000: Destroying", out)

            r = shelltest("zfs list -H -o name -t snapshot -r test_target1/test_source1/fs1/sub")
            self.assertMultiLineEqual(r, """
test_target1/test_source1/fs1/sub@test-20101112000000
""")
