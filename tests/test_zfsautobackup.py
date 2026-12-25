from zfs_autobackup.CmdPipe import CmdPipe

from basetest import *
import time

from zfs_autobackup.LogConsole import LogConsole
from zfs_autobackup.ZfsSnapshot import ZfsSnapshot


class TestZfsAutobackup(unittest.TestCase):

    def setUp(self):
        prepare_zpools()
        self.longMessage = True

    def test_invalidpars(self):

        self.assertEqual(ZfsAutobackup("test test_target1 --no-progress --keep-source -1".split(" ")).run(), 255)

        with OutputIO() as buf:
            with redirect_stdout(buf):
                self.assertEqual(
                    ZfsAutobackup("test test_target1 --no-progress --resume --verbose --no-snapshot".split(" ")).run(),
                    0)

            print(buf.getvalue())
            self.assertIn("The --resume", buf.getvalue())

        with OutputIO() as buf:
            with redirect_stderr(buf):
                self.assertEqual(ZfsAutobackup("test test_target_nonexisting --no-progress".split(" ")).run(), 255)

            print(buf.getvalue())
            # correct message?
            self.assertIn("Please create this dataset", buf.getvalue())

    def test_snapshotmode(self):
        """test snapshot tool mode"""

        with mocktime("20101111000000"):
            self.assertFalse(ZfsAutobackup("test --no-progress --verbose".split(" ")).run())

        r = shelltest("zfs list -H -o name -r -t snapshot,filesystem " + TEST_POOLS)
        self.assertMultiLineEqual(r, """
test_source1
test_source1/fs1
test_source1/fs1@test-20101111000000
test_source1/fs1/sub
test_source1/fs1/sub@test-20101111000000
test_source2
test_source2/fs2
test_source2/fs2/sub
test_source2/fs2/sub@test-20101111000000
test_source2/fs3
test_source2/fs3/sub
test_target1
""")

    def test_defaults(self):
        self.maxDiff = 2000

        with self.subTest("no datasets selected"):
            with OutputIO() as buf:
                with redirect_stderr(buf):
                    with mocktime("20101111000000"):
                        self.assertTrue(
                            ZfsAutobackup("nonexisting test_target1 --verbose --debug --no-progress".split(" ")).run())

                print(buf.getvalue())
                # correct message?
                self.assertIn("No source filesystems selected", buf.getvalue())

        with self.subTest("defaults with full verbose and debug"):
            with mocktime("20101111000000"):
                self.assertFalse(ZfsAutobackup("test test_target1 --verbose --debug --no-progress".split(" ")).run())

            r = shelltest("zfs list -H -o name -r -t snapshot,filesystem " + TEST_POOLS)
            self.assertMultiLineEqual(r, """
test_source1
test_source1/fs1
test_source1/fs1@test-20101111000000
test_source1/fs1/sub
test_source1/fs1/sub@test-20101111000000
test_source2
test_source2/fs2
test_source2/fs2/sub
test_source2/fs2/sub@test-20101111000000
test_source2/fs3
test_source2/fs3/sub
test_target1
test_target1/test_source1
test_target1/test_source1/fs1
test_target1/test_source1/fs1@test-20101111000000
test_target1/test_source1/fs1/sub
test_target1/test_source1/fs1/sub@test-20101111000000
test_target1/test_source2
test_target1/test_source2/fs2
test_target1/test_source2/fs2/sub
test_target1/test_source2/fs2/sub@test-20101111000000
""")

        with self.subTest("bare defaults, allow empty"):
            with mocktime("20101111000001"):
                self.assertFalse(
                    ZfsAutobackup("test test_target1 --allow-empty --no-progress --no-bookmarks".split(" ")).run())

            r = shelltest("zfs list -H -o name -r -t snapshot,filesystem " + TEST_POOLS)
            self.assertMultiLineEqual(r, """
test_source1
test_source1/fs1
test_source1/fs1@test-20101111000000
test_source1/fs1@test-20101111000001
test_source1/fs1/sub
test_source1/fs1/sub@test-20101111000000
test_source1/fs1/sub@test-20101111000001
test_source2
test_source2/fs2
test_source2/fs2/sub
test_source2/fs2/sub@test-20101111000000
test_source2/fs2/sub@test-20101111000001
test_source2/fs3
test_source2/fs3/sub
test_target1
test_target1/test_source1
test_target1/test_source1/fs1
test_target1/test_source1/fs1@test-20101111000000
test_target1/test_source1/fs1@test-20101111000001
test_target1/test_source1/fs1/sub
test_target1/test_source1/fs1/sub@test-20101111000000
test_target1/test_source1/fs1/sub@test-20101111000001
test_target1/test_source2
test_target1/test_source2/fs2
test_target1/test_source2/fs2/sub
test_target1/test_source2/fs2/sub@test-20101111000000
test_target1/test_source2/fs2/sub@test-20101111000001
""")

        with self.subTest("verify holds"):
            r = shelltest("zfs get -t filesystem,snapshot -r userrefs test_source1 test_source2 test_target1")
            self.assertMultiLineEqual(r, """
NAME                                                   PROPERTY  VALUE     SOURCE
test_source1                                           userrefs  -         -
test_source1/fs1                                       userrefs  -         -
test_source1/fs1@test-20101111000000                   userrefs  0         -
test_source1/fs1@test-20101111000001                   userrefs  1         -
test_source1/fs1/sub                                   userrefs  -         -
test_source1/fs1/sub@test-20101111000000               userrefs  0         -
test_source1/fs1/sub@test-20101111000001               userrefs  1         -
test_source2                                           userrefs  -         -
test_source2/fs2                                       userrefs  -         -
test_source2/fs2/sub                                   userrefs  -         -
test_source2/fs2/sub@test-20101111000000               userrefs  0         -
test_source2/fs2/sub@test-20101111000001               userrefs  1         -
test_source2/fs3                                       userrefs  -         -
test_source2/fs3/sub                                   userrefs  -         -
test_target1                                           userrefs  -         -
test_target1/test_source1                              userrefs  -         -
test_target1/test_source1/fs1                          userrefs  -         -
test_target1/test_source1/fs1@test-20101111000000      userrefs  0         -
test_target1/test_source1/fs1@test-20101111000001      userrefs  1         -
test_target1/test_source1/fs1/sub                      userrefs  -         -
test_target1/test_source1/fs1/sub@test-20101111000000  userrefs  0         -
test_target1/test_source1/fs1/sub@test-20101111000001  userrefs  1         -
test_target1/test_source2                              userrefs  -         -
test_target1/test_source2/fs2                          userrefs  -         -
test_target1/test_source2/fs2/sub                      userrefs  -         -
test_target1/test_source2/fs2/sub@test-20101111000000  userrefs  0         -
test_target1/test_source2/fs2/sub@test-20101111000001  userrefs  1         -
""")

        # make sure time handling is correctly. try to make snapshots a year appart and verify that only snapshots mostly 1y old are kept
        # So in this case we only want to see 2 snapshots of 2011, and none of the 2010's anymore.
        with self.subTest("test time checking"):
            with mocktime("20111211000000"):
                self.assertFalse(
                    ZfsAutobackup("test test_target1 --allow-empty --verbose --no-progress".split(" ")).run())

            with mocktime("20111212000000"):
                self.assertFalse(ZfsAutobackup(
                    "test test_target1 --allow-empty --verbose --keep-source 1d1y --keep-target 1d1y --no-progress".split(
                        " ")).run())

            r = shelltest("zfs list -H -o name -r -t snapshot,filesystem " + TEST_POOLS)
            self.assertMultiLineEqual("""
test_source1
test_source1/fs1
test_source1/fs1@test-20111211000000
test_source1/fs1@test-20111212000000
test_source1/fs1/sub
test_source1/fs1/sub@test-20111211000000
test_source1/fs1/sub@test-20111212000000
test_source2
test_source2/fs2
test_source2/fs2/sub
test_source2/fs2/sub@test-20111211000000
test_source2/fs2/sub@test-20111212000000
test_source2/fs3
test_source2/fs3/sub
test_target1
test_target1/test_source1
test_target1/test_source1/fs1
test_target1/test_source1/fs1@test-20111211000000
test_target1/test_source1/fs1@test-20111212000000
test_target1/test_source1/fs1/sub
test_target1/test_source1/fs1/sub@test-20111211000000
test_target1/test_source1/fs1/sub@test-20111212000000
test_target1/test_source2
test_target1/test_source2/fs2
test_target1/test_source2/fs2/sub
test_target1/test_source2/fs2/sub@test-20111211000000
test_target1/test_source2/fs2/sub@test-20111212000000
""", r)

    def test_ignore_othersnaphots(self):

        r = shelltest("zfs snapshot test_source1/fs1@othersimple")
        r = shelltest("zfs snapshot test_source1/fs1@otherdate-20001111000000")

        with mocktime("20101111000000"):
            self.assertFalse(ZfsAutobackup("test test_target1 --no-progress --verbose".split(" ")).run())

            r = shelltest("zfs list -H -o name -r -t snapshot,filesystem " + TEST_POOLS)
            self.assertMultiLineEqual(r, """
test_source1
test_source1/fs1
test_source1/fs1@othersimple
test_source1/fs1@otherdate-20001111000000
test_source1/fs1@test-20101111000000
test_source1/fs1/sub
test_source1/fs1/sub@test-20101111000000
test_source2
test_source2/fs2
test_source2/fs2/sub
test_source2/fs2/sub@test-20101111000000
test_source2/fs3
test_source2/fs3/sub
test_target1
test_target1/test_source1
test_target1/test_source1/fs1
test_target1/test_source1/fs1@test-20101111000000
test_target1/test_source1/fs1/sub
test_target1/test_source1/fs1/sub@test-20101111000000
test_target1/test_source2
test_target1/test_source2/fs2
test_target1/test_source2/fs2/sub
test_target1/test_source2/fs2/sub@test-20101111000000
""")

    def test_othersnaphots(self):

        r = shelltest("zfs snapshot test_source1/fs1@othersimple")
        r = shelltest("zfs snapshot test_source1/fs1@otherdate-20001111000000")

        with mocktime("20101111000000"):
            self.assertFalse(
                ZfsAutobackup("test test_target1 --no-progress --verbose --other-snapshots".split(" ")).run())

            r = shelltest("zfs list -H -o name -r -t snapshot,filesystem " + TEST_POOLS)
            self.assertMultiLineEqual(r, """
test_source1
test_source1/fs1
test_source1/fs1@othersimple
test_source1/fs1@otherdate-20001111000000
test_source1/fs1@test-20101111000000
test_source1/fs1/sub
test_source1/fs1/sub@test-20101111000000
test_source2
test_source2/fs2
test_source2/fs2/sub
test_source2/fs2/sub@test-20101111000000
test_source2/fs3
test_source2/fs3/sub
test_target1
test_target1/test_source1
test_target1/test_source1/fs1
test_target1/test_source1/fs1@othersimple
test_target1/test_source1/fs1@otherdate-20001111000000
test_target1/test_source1/fs1@test-20101111000000
test_target1/test_source1/fs1/sub
test_target1/test_source1/fs1/sub@test-20101111000000
test_target1/test_source2
test_target1/test_source2/fs2
test_target1/test_source2/fs2/sub
test_target1/test_source2/fs2/sub@test-20101111000000
""")

    def test_nosnapshot(self):

        with mocktime("20101111000000"):
            self.assertFalse(ZfsAutobackup("test test_target1 --verbose --no-snapshot --no-progress".split(" ")).run())

            r = shelltest("zfs list -H -o name -r -t snapshot,filesystem " + TEST_POOLS)
            # (only parents are created )
            # TODO: it probably shouldn't create these
            self.assertMultiLineEqual(r, """
test_source1
test_source1/fs1
test_source1/fs1/sub
test_source2
test_source2/fs2
test_source2/fs2/sub
test_source2/fs3
test_source2/fs3/sub
test_target1
test_target1/test_source1
test_target1/test_source2
test_target1/test_source2/fs2
""")

    def test_nosend(self):

        with mocktime("20101111000000"):
            self.assertFalse(ZfsAutobackup("test test_target1 --verbose --no-send --no-progress".split(" ")).run())

            r = shelltest("zfs list -H -o name -r -t snapshot,filesystem " + TEST_POOLS)
            self.assertMultiLineEqual(r, """
test_source1
test_source1/fs1
test_source1/fs1@test-20101111000000
test_source1/fs1/sub
test_source1/fs1/sub@test-20101111000000
test_source2
test_source2/fs2
test_source2/fs2/sub
test_source2/fs2/sub@test-20101111000000
test_source2/fs3
test_source2/fs3/sub
test_target1
""")

    def test_ignorereplicated(self):
        r = shelltest("zfs snapshot test_source1/fs1@otherreplication")

        with mocktime("20101111000000"):
            self.assertFalse(
                ZfsAutobackup("test test_target1 --no-progress --verbose --ignore-replicated".split(" ")).run())

            r = shelltest("zfs list -H -o name -r -t snapshot,filesystem " + TEST_POOLS)
            self.assertMultiLineEqual(r, """
test_source1
test_source1/fs1
test_source1/fs1@otherreplication
test_source1/fs1/sub
test_source1/fs1/sub@test-20101111000000
test_source2
test_source2/fs2
test_source2/fs2/sub
test_source2/fs2/sub@test-20101111000000
test_source2/fs3
test_source2/fs3/sub
test_target1
test_target1/test_source1
test_target1/test_source1/fs1
test_target1/test_source1/fs1/sub
test_target1/test_source1/fs1/sub@test-20101111000000
test_target1/test_source2
test_target1/test_source2/fs2
test_target1/test_source2/fs2/sub
test_target1/test_source2/fs2/sub@test-20101111000000
""")

    def test_noholds(self):

        with mocktime("20101111000000"):
            self.assertFalse(ZfsAutobackup("test test_target1 --verbose --no-holds --no-progress".split(" ")).run())

            r = shelltest("zfs get -t filesystem,snapshot -r userrefs test_source1 test_source2 test_target1")
            self.assertMultiLineEqual(r, """
NAME                                                   PROPERTY  VALUE     SOURCE
test_source1                                           userrefs  -         -
test_source1/fs1                                       userrefs  -         -
test_source1/fs1@test-20101111000000                   userrefs  0         -
test_source1/fs1/sub                                   userrefs  -         -
test_source1/fs1/sub@test-20101111000000               userrefs  0         -
test_source2                                           userrefs  -         -
test_source2/fs2                                       userrefs  -         -
test_source2/fs2/sub                                   userrefs  -         -
test_source2/fs2/sub@test-20101111000000               userrefs  0         -
test_source2/fs3                                       userrefs  -         -
test_source2/fs3/sub                                   userrefs  -         -
test_target1                                           userrefs  -         -
test_target1/test_source1                              userrefs  -         -
test_target1/test_source1/fs1                          userrefs  -         -
test_target1/test_source1/fs1@test-20101111000000      userrefs  0         -
test_target1/test_source1/fs1/sub                      userrefs  -         -
test_target1/test_source1/fs1/sub@test-20101111000000  userrefs  0         -
test_target1/test_source2                              userrefs  -         -
test_target1/test_source2/fs2                          userrefs  -         -
test_target1/test_source2/fs2/sub                      userrefs  -         -
test_target1/test_source2/fs2/sub@test-20101111000000  userrefs  0         -
""")

    def test_strippath(self):

        with mocktime("20101111000000"):
            self.assertFalse(ZfsAutobackup("test test_target1 --verbose --strip-path=1 --no-progress".split(" ")).run())

            r = shelltest("zfs list -H -o name -r -t snapshot,filesystem " + TEST_POOLS)
            self.assertMultiLineEqual(r, """
test_source1
test_source1/fs1
test_source1/fs1@test-20101111000000
test_source1/fs1/sub
test_source1/fs1/sub@test-20101111000000
test_source2
test_source2/fs2
test_source2/fs2/sub
test_source2/fs2/sub@test-20101111000000
test_source2/fs3
test_source2/fs3/sub
test_target1
test_target1/fs1
test_target1/fs1@test-20101111000000
test_target1/fs1/sub
test_target1/fs1/sub@test-20101111000000
test_target1/fs2
test_target1/fs2/sub
test_target1/fs2/sub@test-20101111000000
""")

    def test_strippath_collision(self):
        with self.assertRaisesRegex(Exception, "collision"):
            ZfsAutobackup("test test_target1 --verbose --strip-path=2 --no-progress --debug".split(" ")).run()

    def test_strippath_toomuch(self):
        with self.assertRaisesRegex(Exception, "too much"):
            ZfsAutobackup("test test_target1 --verbose --strip-path=3 --no-progress --debug".split(" ")).run()

    def test_property_format(self):
        """--property-format selects datasets via a custom ZFS user-property name.

        The literal "{}" in the format is substituted with BACKUP-NAME, producing
        the actual property name that zfs-autobackup looks for on each dataset.
        """

        # the default "autobackup:test" property on test_source1/fs1 and test_source2/fs2
        # should be ignored once we change --property-format. Set a property using the
        # custom format on test_source2/fs3 instead, which is normally not selected.
        shelltest("zfs set mybackup:test=true test_source2/fs3")

        with mocktime("20101111000000"):
            self.assertFalse(ZfsAutobackup(
                "test test_target1 --no-progress --verbose --property-format mybackup:{}".split(" ")).run())

        r = shelltest("zfs list -H -o name -r -t snapshot,filesystem " + TEST_POOLS)
        self.assertMultiLineEqual(r, """
test_source1
test_source1/fs1
test_source1/fs1/sub
test_source2
test_source2/fs2
test_source2/fs2/sub
test_source2/fs3
test_source2/fs3@test-20101111000000
test_source2/fs3/sub
test_source2/fs3/sub@test-20101111000000
test_target1
test_target1/test_source2
test_target1/test_source2/fs3
test_target1/test_source2/fs3@test-20101111000000
test_target1/test_source2/fs3/sub
test_target1/test_source2/fs3/sub@test-20101111000000
""")

    def test_snapshot_format(self):
        """--snapshot-format controls the snapshot name after the "@".

        "{}" is substituted with BACKUP-NAME, then strftime codes are expanded
        against the current time. The result must not contain the tag-seperator.
        """

        with mocktime("20101111000000"):
            self.assertFalse(ZfsAutobackup(
                "test test_target1 --no-progress --verbose --snapshot-format snap-{}-%Y-%m-%d".split(" ")).run())

        r = shelltest("zfs list -H -o name -r -t snapshot,filesystem " + TEST_POOLS)
        self.assertMultiLineEqual(r, """
test_source1
test_source1/fs1
test_source1/fs1@snap-test-2010-11-11
test_source1/fs1/sub
test_source1/fs1/sub@snap-test-2010-11-11
test_source2
test_source2/fs2
test_source2/fs2/sub
test_source2/fs2/sub@snap-test-2010-11-11
test_source2/fs3
test_source2/fs3/sub
test_target1
test_target1/test_source1
test_target1/test_source1/fs1
test_target1/test_source1/fs1@snap-test-2010-11-11
test_target1/test_source1/fs1/sub
test_target1/test_source1/fs1/sub@snap-test-2010-11-11
test_target1/test_source2
test_target1/test_source2/fs2
test_target1/test_source2/fs2/sub
test_target1/test_source2/fs2/sub@snap-test-2010-11-11
""")

    def test_snapshot_format_tagseperator_collision(self):
        """If --snapshot-format produces a name that contains the tag-seperator, refuse to run."""

        with OutputIO() as buf:
            with redirect_stderr(buf):
                with mocktime("20101111000000"):
                    # rendered snapshot-format "test__2010_11_11" contains default tag-seperator "__" -> sys.exit(255)
                    with self.assertRaises(SystemExit) as cm:
                        ZfsAutobackup("test test_target1 --no-progress --snapshot-format {}__%Y_%m_%d".split(" "))
                    self.assertEqual(cm.exception.code, 255)

            self.assertIn("Tag seperator", buf.getvalue())

    def test_tagseperator_invalid(self):
        """--tag-seperator must be non-empty and contain only characters valid in ZFS snapshot names ('_.: -')."""

        # empty string
        with OutputIO() as buf:
            with redirect_stderr(buf):
                with self.assertRaises(SystemExit) as cm:
                    ZfsAutobackup("test test_target1 --no-progress --tag-seperator=".split(" "))
                self.assertEqual(cm.exception.code, 255)
            self.assertIn("Invalid tag seperator", buf.getvalue())

        # single invalid character
        with OutputIO() as buf:
            with redirect_stderr(buf):
                with self.assertRaises(SystemExit) as cm:
                    ZfsAutobackup("test test_target1 --no-progress --tag-seperator=!".split(" "))
                self.assertEqual(cm.exception.code, 255)
            self.assertIn("Invalid tag seperator", buf.getvalue())

        # multi-char string where one character is invalid
        with OutputIO() as buf:
            with redirect_stderr(buf):
                with self.assertRaises(SystemExit) as cm:
                    ZfsAutobackup("test test_target1 --no-progress --tag-seperator=_!".split(" "))
                self.assertEqual(cm.exception.code, 255)
            self.assertIn("Invalid tag seperator", buf.getvalue())

    def test_target_path_absolute_rejected(self):
        """TARGET-PATH must be a ZFS path; a leading '/' is rejected (it's not a filesystem mountpoint)."""

        with OutputIO() as buf:
            with redirect_stderr(buf):
                with self.assertRaises(SystemExit) as cm:
                    ZfsAutobackup("test /test_target1 --no-progress".split(" "))
                self.assertEqual(cm.exception.code, 255)
            self.assertIn("Target should not start with a /", buf.getvalue())

    def test_tag_contains_seperator_rejected(self):
        """--tag must not contain the tag-seperator (otherwise tagless_suffix parsing breaks)."""

        with OutputIO() as buf:
            with redirect_stderr(buf):
                with self.assertRaises(SystemExit) as cm:
                    # default tag-seperator is "__"; a tag containing "__" should be rejected.
                    ZfsAutobackup("test test_target1 --no-progress --tag=foo__bar".split(" "))
                self.assertEqual(cm.exception.code, 255)
            self.assertIn("may not contain tag seperator", buf.getvalue())

    def test_ignore_replicated_renamed_warning(self):
        """--ignore-replicated is the old name; it should warn and be mapped to --exclude-unchanged."""

        with mocktime("20101111000000"):
            with OutputIO() as buf:
                with redirect_stdout(buf):
                    # --ignore-replicated is hidden in --help but still accepted; run a no-op
                    # invocation so we can capture the rename warning without doing real work.
                    self.assertFalse(ZfsAutobackup(
                        "test --no-progress --verbose --no-snapshot --ignore-replicated".split(" ")).run())

                self.assertIn("--ignore-replicated has been renamed", buf.getvalue())

    def test_hold_format(self):
        """--hold-format controls the zfs-hold name placed on snapshots."""

        with mocktime("20101111000000"):
            self.assertFalse(ZfsAutobackup(
                "test test_target1 --no-progress --verbose --no-bookmark --hold-format myhold_{}".split(" ")).run())

        r = shelltest("zfs holds -H test_source1/fs1@test-20101111000000")
        self.assertIn("myhold_test", r)
        self.assertNotIn("zfs_autobackup:test", r)

    def test_clearrefres(self):

        # on zfs utils 0.6.x -x isnt supported
        r = shelltest("zfs recv -x bla test >/dev/null </dev/zero; echo $?")
        if r == "\n2\n":
            self.skipTest("This zfs-userspace version doesnt support -x")

        r = shelltest("zfs set refreservation=1M test_source1/fs1")

        with mocktime("20101111000000"):
            self.assertFalse(
                ZfsAutobackup("test test_target1 --no-progress --verbose --clear-refreservation".split(" ")).run())

            r = shelltest("zfs get -t filesystem,snapshot -r refreservation test_source1 test_source2 test_target1")
            self.assertMultiLineEqual(r, """
NAME                                                   PROPERTY        VALUE      SOURCE
test_source1                                           refreservation  none       default
test_source1/fs1                                       refreservation  1M         local
test_source1/fs1@test-20101111000000                   refreservation  -          -
test_source1/fs1/sub                                   refreservation  none       default
test_source1/fs1/sub@test-20101111000000               refreservation  -          -
test_source2                                           refreservation  none       default
test_source2/fs2                                       refreservation  none       default
test_source2/fs2/sub                                   refreservation  none       default
test_source2/fs2/sub@test-20101111000000               refreservation  -          -
test_source2/fs3                                       refreservation  none       default
test_source2/fs3/sub                                   refreservation  none       default
test_target1                                           refreservation  none       default
test_target1/test_source1                              refreservation  none       default
test_target1/test_source1/fs1                          refreservation  none       default
test_target1/test_source1/fs1@test-20101111000000      refreservation  -          -
test_target1/test_source1/fs1/sub                      refreservation  none       default
test_target1/test_source1/fs1/sub@test-20101111000000  refreservation  -          -
test_target1/test_source2                              refreservation  none       default
test_target1/test_source2/fs2                          refreservation  none       default
test_target1/test_source2/fs2/sub                      refreservation  none       default
test_target1/test_source2/fs2/sub@test-20101111000000  refreservation  -          -
""")

    def test_setproperties_equals_sign(self):
        """the value of a --set-properties property can contain a = as well (e.g. sharenfs=rw=@10.0.0.0/24)"""

        # on zfs utils 0.6.x -o isnt supported
        r = shelltest("zfs recv -o bla=1 test >/dev/null </dev/zero; echo $?")
        if r == "\n2\n":
            self.skipTest("This zfs-userspace version doesnt support -o")

        with mocktime("20101111000000"):
            self.assertFalse(
                ZfsAutobackup("test test_target1 --no-progress --verbose --clear-mountpoint "
                              "--set-properties test:opts=rw=@10.0.0.0/24,test:other=1".split(" ")).run())

            r = shelltest("zfs get -H -o property,value,source test:opts,test:other,canmount test_target1/test_source1/fs1")
            self.assertMultiLineEqual(r, """
test:opts\trw=@10.0.0.0/24\tlocal
test:other\t1\tlocal
canmount\tnoauto\tlocal
""")

    def test_clearmount(self):

        # on zfs utils 0.6.x -o isnt supported
        r = shelltest("zfs recv -o bla=1 test >/dev/null </dev/zero; echo $?")
        if r == "\n2\n":
            self.skipTest("This zfs-userspace version doesnt support -o")

        with mocktime("20101111000000"):
            self.assertFalse(
                ZfsAutobackup("test test_target1 --no-progress --verbose --clear-mountpoint --debug".split(" ")).run())

            r = shelltest("zfs get -r canmount -t filesystem,snapshot test_source1 test_source2 test_target1")
            self.assertMultiLineEqual(r, """
NAME                                                   PROPERTY  VALUE     SOURCE
test_source1                                           canmount  on        default
test_source1/fs1                                       canmount  on        default
test_source1/fs1@test-20101111000000                   canmount  -         -
test_source1/fs1/sub                                   canmount  on        default
test_source1/fs1/sub@test-20101111000000               canmount  -         -
test_source2                                           canmount  on        default
test_source2/fs2                                       canmount  on        default
test_source2/fs2/sub                                   canmount  on        default
test_source2/fs2/sub@test-20101111000000               canmount  -         -
test_source2/fs3                                       canmount  on        default
test_source2/fs3/sub                                   canmount  on        default
test_target1                                           canmount  on        default
test_target1/test_source1                              canmount  off       local
test_target1/test_source1/fs1                          canmount  noauto    local
test_target1/test_source1/fs1@test-20101111000000      canmount  -         -
test_target1/test_source1/fs1/sub                      canmount  noauto    local
test_target1/test_source1/fs1/sub@test-20101111000000  canmount  -         -
test_target1/test_source2                              canmount  off       local
test_target1/test_source2/fs2                          canmount  off       local
test_target1/test_source2/fs2/sub                      canmount  noauto    local
test_target1/test_source2/fs2/sub@test-20101111000000  canmount  -         -
""")

    def test_destroy_levels(self):
        """each destroy level should include the less dangerous levels, but never a more dangerous one"""

        for (options, expected_levels) in [
            ("", (False, False, False)),
            (" --destroy-changes", (True, False, False)),
            (" --destroy-incompatible-snapshots", (True, True, False)),
            (" --destroy-incompatible-datasets", (True, True, True)),
        ]:
            args = ZfsAutobackup("test test_target1 --no-progress{}".format(options).split(" ")).args
            self.assertEqual(expected_levels, (args.destroy_changes, args.destroy_incompatible_snapshots,
                                               args.destroy_incompatible_datasets))

    def test_destroy_changes(self):

        # initial backup
        with mocktime("20101111000000"):
            self.assertFalse(ZfsAutobackup("test test_target1 --no-progress --verbose".split(" ")).run())

        # make change (zfs only updates the written property after a sync)
        r = shelltest("touch /test_target1/test_source1/fs1/change.txt")
        r = shelltest("zpool sync test_target1")

        with mocktime("20101111000001"):
            # nothing to send, so changes are no problem
            self.assertFalse(
                ZfsAutobackup("test test_target1 --no-progress --verbose --no-snapshot".split(" ")).run())
            self.assertFalse(
                ZfsAutobackup("test test_target1 --no-progress --verbose --no-snapshot --destroy-changes".split(
                    " ")).run())
            self.assertTrue(os.path.exists("/test_target1/test_source1/fs1/change.txt"))

            # should fail (modified) and tell what to do, also with --test
            for extra_args in [" --test", ""]:
                with OutputIO() as buf:
                    with redirect_stderr(buf):
                        self.assertTrue(ZfsAutobackup(
                            ("test test_target1 --no-progress --verbose --allow-empty" + extra_args).split(" ")).run())
                    self.assertIn("Use --destroy-changes to discard these changes.", buf.getvalue())

        self.assertTrue(os.path.exists("/test_target1/test_source1/fs1/change.txt"))

        with mocktime("20101111000002"):
            # does a rollback, should succeed
            self.assertFalse(ZfsAutobackup(
                "test test_target1 --no-progress --verbose --allow-empty --destroy-changes".split(" ")).run())

        self.assertFalse(os.path.exists("/test_target1/test_source1/fs1/change.txt"))

    def test_destroy_changes_initial(self):
        """--destroy-changes should also work if the target datasets dont exist yet"""

        with mocktime("20101111000000"):
            self.assertFalse(
                ZfsAutobackup("test test_target1 --no-progress --verbose --destroy-changes".split(" ")).run())

        r = shelltest("zfs list -H -o name -r -t snapshot,filesystem test_target1")
        self.assertMultiLineEqual(r, """
test_target1
test_target1/test_source1
test_target1/test_source1/fs1
test_target1/test_source1/fs1@test-20101111000000
test_target1/test_source1/fs1/sub
test_target1/test_source1/fs1/sub@test-20101111000000
test_target1/test_source2
test_target1/test_source2/fs2
test_target1/test_source2/fs2/sub
test_target1/test_source2/fs2/sub@test-20101111000000
""")

    def test_destroy_changes_keeps_snapshots(self):
        """with a common snapshot, all destroy levels should only discard the changes after the latest target
        snapshot. They should not destroy newer (compatible) target snapshots, like zfs recv -F does."""

        # initial backup
        with mocktime("20101111000000"):
            self.assertFalse(ZfsAutobackup("test test_target1 --no-progress --verbose".split(" ")).run())

        # compatible snapshot of someone else, and a change after that
        shelltest("zfs snapshot test_target1/test_source1/fs1@compatible1")
        shelltest("touch /test_target1/test_source1/fs1/change.txt")
        shelltest("zpool sync test_target1")

        with mocktime("20101111000001"):
            # should fail (modified)
            self.assertTrue(ZfsAutobackup("test test_target1 --no-progress --verbose --allow-empty".split(" ")).run())

        with mocktime("20101111000002"):
            self.assertFalse(ZfsAutobackup(
                "test test_target1 --no-progress --verbose --allow-empty --destroy-incompatible-datasets".split(
                    " ")).run())

        r = shelltest("zfs list -H -o name -t snapshot test_target1/test_source1/fs1")
        self.assertMultiLineEqual(r, """
test_target1/test_source1/fs1@test-20101111000000
test_target1/test_source1/fs1@compatible1
test_target1/test_source1/fs1@test-20101111000001
test_target1/test_source1/fs1@test-20101111000002
""")
        self.assertFalse(os.path.exists("/test_target1/test_source1/fs1/change.txt"))

    def test_destroy_nothing_if_nothing_is_sent(self):
        """an incompatible target is no problem if we dont send anything, and should never be destroyed in that case"""

        # no common snapshot, and changes after the latest snapshot
        shelltest("zfs create -p test_target1/test_source1/fs1")
        shelltest("zfs snapshot test_target1/test_source1/fs1@unknown")
        shelltest("touch /test_target1/test_source1/fs1/unknown.txt")
        shelltest("zpool sync test_target1")

        with mocktime("20101111000000"):
            # source has no snapshots yet, so nothing to send
            self.assertFalse(ZfsAutobackup(
                "test test_target1 --no-progress --verbose --no-snapshot --destroy-incompatible-datasets".split(
                    " ")).run())

            # there is something to send now, but we dont want to
            self.assertFalse(ZfsAutobackup(
                "test test_target1 --no-progress --verbose --no-send --destroy-incompatible-datasets".split(
                    " ")).run())
            self.assertFalse(ZfsAutobackup(
                "test test_target1 --no-progress --verbose --no-snapshot --no-send".split(" ")).run())

            # should fail if we do want to send
            self.assertTrue(ZfsAutobackup(
                "test test_target1 --no-progress --verbose --no-snapshot".split(" ")).run())

        r = shelltest("zfs list -H -o name -t snapshot test_target1/test_source1/fs1")
        self.assertMultiLineEqual(r, """
test_target1/test_source1/fs1@unknown
""")
        self.assertTrue(os.path.exists("/test_target1/test_source1/fs1/unknown.txt"))

    def test_destroy_incompatible_datasets_without_snapshots(self):
        """an existing target dataset without snapshots should only be overwritten with
        --destroy-incompatible-datasets, not with --destroy-incompatible-snapshots"""

        shelltest("zfs create -p test_target1/test_source1/fs1")
        shelltest("touch /test_target1/test_source1/fs1/unknown.txt")

        with mocktime("20101111000000"):
            self.assertTrue(ZfsAutobackup(
                "test test_target1 --no-progress --verbose --destroy-incompatible-snapshots".split(" ")).run())

        self.assertTrue(os.path.exists("/test_target1/test_source1/fs1/unknown.txt"))
        r = shelltest("zfs list -H -o name -t snapshot test_target1/test_source1/fs1")
        self.assertMultiLineEqual(r, "\n")

        with mocktime("20101111000001"):
            self.assertFalse(ZfsAutobackup(
                "test test_target1 --no-progress --verbose --allow-empty --destroy-incompatible-datasets".split(
                    " ")).run())

        self.assertFalse(os.path.exists("/test_target1/test_source1/fs1/unknown.txt"))
        r = shelltest("zfs list -H -o name -t snapshot test_target1/test_source1/fs1")
        self.assertMultiLineEqual(r, """
test_target1/test_source1/fs1@test-20101111000000
test_target1/test_source1/fs1@test-20101111000001
""")

    def test_incompatible_snapshots_with_same_name_are_not_thinned(self):
        """target snapshots with the same name as a source snapshot, but another guid, are incompatible: the thinner should
        never destroy them. There is no common snapshot here, so --destroy-incompatible-snapshots is not enough and the run
        should fail without destroying anything."""

        # target snapshots that are not related to the source, but have the same names
        shelltest("zfs create -p test_target1/test_source1/fs1")
        for snapshot_name in ["test-20101111000000", "test-20101111000001", "test-20101111000002"]:
            shelltest("zfs snapshot test_source1/fs1@" + snapshot_name)
            shelltest("touch /test_target1/test_source1/fs1/" + snapshot_name)
            shelltest("zfs snapshot test_target1/test_source1/fs1@" + snapshot_name)

        with mocktime("20101111000003"):
            self.assertTrue(ZfsAutobackup(
                "test test_target1 --no-progress --verbose --allow-empty --keep-target=1 --destroy-incompatible-snapshots".split(
                    " ")).run())

        r = shelltest("zfs list -H -o name -t snapshot test_target1/test_source1/fs1")
        self.assertMultiLineEqual(r, """
test_target1/test_source1/fs1@test-20101111000000
test_target1/test_source1/fs1@test-20101111000001
test_target1/test_source1/fs1@test-20101111000002
""")

    def test_incompatible_snapshots_with_same_name_are_replaced(self):
        """if incompatible target snapshots are destroyed, the source snapshots with the same names should be sent, so
        there is no gap in the target history."""

        with mocktime("20101111000000"):
            self.assertFalse(ZfsAutobackup("test test_target1 --no-progress --verbose --allow-empty".split(" ")).run())

        # different snapshots with the same names on source and target
        for snapshot_name in ["test-20101111000001", "test-20101111000002"]:
            shelltest("touch /test_source1/fs1/source_" + snapshot_name)
            shelltest("zfs snapshot test_source1/fs1@" + snapshot_name)
            shelltest("touch /test_target1/test_source1/fs1/target_" + snapshot_name)
            shelltest("zfs snapshot test_target1/test_source1/fs1@" + snapshot_name)

        with mocktime("20101111000003"):
            # --test should also succeed
            self.assertFalse(ZfsAutobackup(
                "test test_target1 --no-progress --verbose --allow-empty --destroy-incompatible-snapshots --test".split(
                    " ")).run())

        with mocktime("20101111000003"):
            self.assertFalse(ZfsAutobackup(
                "test test_target1 --no-progress --verbose --allow-empty --destroy-incompatible-snapshots".split(
                    " ")).run())

        r = shelltest("zfs list -H -o name -t snapshot test_target1/test_source1/fs1")
        self.assertMultiLineEqual(r, """
test_target1/test_source1/fs1@test-20101111000000
test_target1/test_source1/fs1@test-20101111000001
test_target1/test_source1/fs1@test-20101111000002
test_target1/test_source1/fs1@test-20101111000003
""")

        # should be the snapshots from the source
        self.assertMultiLineEqual(
            shelltest("zfs list -H -o guid -t snapshot test_source1/fs1"),
            shelltest("zfs list -H -o guid -t snapshot test_target1/test_source1/fs1"))

    def test_destroyincompat(self):

        # initial backup
        with mocktime("20101111000000"):
            self.assertFalse(ZfsAutobackup("test test_target1 --no-progress --verbose".split(" ")).run())

        # add multiple compatible snapshot (written is still 0)
        r = shelltest("zfs snapshot test_target1/test_source1/fs1@compatible1")
        r = shelltest("zfs snapshot test_target1/test_source1/fs1@compatible2")

        with mocktime("20101111000001"):
            # should be ok, is compatible
            self.assertFalse(ZfsAutobackup("test test_target1 --no-progress --verbose --allow-empty".split(" ")).run())

        # add incompatible snapshot by changing and snapshotting
        r = shelltest("touch /test_target1/test_source1/fs1/change.txt")
        r = shelltest("zfs snapshot test_target1/test_source1/fs1@incompatible1")

        with mocktime("20101111000002"):
            # --test should fail, now incompatible
            self.assertTrue(
                ZfsAutobackup("test test_target1 --no-progress --verbose --allow-empty --test".split(" ")).run())

        with mocktime("20101111000002"):
            # should fail, now incompatible
            self.assertTrue(ZfsAutobackup("test test_target1 --no-progress --verbose --allow-empty".split(" ")).run())

        with OutputIO() as buf:
            with redirect_stderr(buf), mocktime("20101111000002"):
                # --destroy-changes should fail without destroying anything
                self.assertTrue(ZfsAutobackup(
                    "test test_target1 --no-progress --verbose --no-snapshot --destroy-changes".split(" ")).run())
            self.assertIn("Use --destroy-incompatible-snapshots to destroy them.", buf.getvalue())

        self.assertIn("@incompatible1", shelltest("zfs list -H -o name -t snapshot test_target1/test_source1/fs1"))
        self.assertTrue(os.path.exists("/test_target1/test_source1/fs1/change.txt"))

        # also a change after the incompatible snapshot
        shelltest("touch /test_target1/test_source1/fs1/change2.txt")

        with mocktime("20101111000003"):
            # --test should succeed by destroying incompatibles
            self.assertFalse(ZfsAutobackup(
                "test test_target1 --no-progress --verbose --allow-empty --destroy-incompatible-snapshots --test".split(
                    " ")).run())

        with mocktime("20101111000003"):
            # should succeed by destroying incompatibles
            self.assertFalse(ZfsAutobackup(
                "test test_target1 --no-progress --verbose --allow-empty --destroy-incompatible-snapshots".split(
                    " ")).run())

        r = shelltest("zfs list -H -o name -r -t snapshot,filesystem test_target1")
        self.assertMultiLineEqual(r, """
test_target1
test_target1/test_source1
test_target1/test_source1/fs1
test_target1/test_source1/fs1@test-20101111000000
test_target1/test_source1/fs1@compatible1
test_target1/test_source1/fs1@compatible2
test_target1/test_source1/fs1@test-20101111000001
test_target1/test_source1/fs1@test-20101111000002
test_target1/test_source1/fs1@test-20101111000003
test_target1/test_source1/fs1/sub
test_target1/test_source1/fs1/sub@test-20101111000000
test_target1/test_source1/fs1/sub@test-20101111000001
test_target1/test_source1/fs1/sub@test-20101111000002
test_target1/test_source1/fs1/sub@test-20101111000003
test_target1/test_source2
test_target1/test_source2/fs2
test_target1/test_source2/fs2/sub
test_target1/test_source2/fs2/sub@test-20101111000000
test_target1/test_source2/fs2/sub@test-20101111000001
test_target1/test_source2/fs2/sub@test-20101111000002
test_target1/test_source2/fs2/sub@test-20101111000003
""")

    def test_ssh(self):

        # test all ssh directions

        with mocktime("20101111000000"):
            self.assertFalse(ZfsAutobackup(
                "test test_target1 --no-progress --verbose --allow-empty --ssh-source localhost".split(
                    " ")).run())

        with mocktime("20101111000001"):
            self.assertFalse(ZfsAutobackup(
                "test test_target1 --no-progress --verbose --allow-empty --ssh-target localhost".split(
                    " ")).run())

        with mocktime("20101111000002"):
            self.assertFalse(ZfsAutobackup(
                "test test_target1 --no-progress --verbose --allow-empty --ssh-source localhost --ssh-target localhost".split(
                    " ")).run())

        r = shelltest("zfs list -H -o name -r -t snapshot,filesystem " + TEST_POOLS)
        self.assertMultiLineEqual(r, """
test_source1
test_source1/fs1
test_source1/fs1@test-20101111000000
test_source1/fs1@test-20101111000001
test_source1/fs1@test-20101111000002
test_source1/fs1/sub
test_source1/fs1/sub@test-20101111000000
test_source1/fs1/sub@test-20101111000001
test_source1/fs1/sub@test-20101111000002
test_source2
test_source2/fs2
test_source2/fs2/sub
test_source2/fs2/sub@test-20101111000000
test_source2/fs2/sub@test-20101111000001
test_source2/fs2/sub@test-20101111000002
test_source2/fs3
test_source2/fs3/sub
test_target1
test_target1/test_source1
test_target1/test_source1/fs1
test_target1/test_source1/fs1@test-20101111000000
test_target1/test_source1/fs1@test-20101111000001
test_target1/test_source1/fs1@test-20101111000002
test_target1/test_source1/fs1/sub
test_target1/test_source1/fs1/sub@test-20101111000000
test_target1/test_source1/fs1/sub@test-20101111000001
test_target1/test_source1/fs1/sub@test-20101111000002
test_target1/test_source2
test_target1/test_source2/fs2
test_target1/test_source2/fs2/sub
test_target1/test_source2/fs2/sub@test-20101111000000
test_target1/test_source2/fs2/sub@test-20101111000001
test_target1/test_source2/fs2/sub@test-20101111000002
""")

    def test_minchange(self):

        # initial
        with mocktime("20101111000000"):
            self.assertFalse(
                ZfsAutobackup("test test_target1 --no-progress --verbose --min-change 100000".split(" ")).run())

        # make small change, use umount to reflect the changes immediately
        r = shelltest("zfs set compress=off test_source1")
        r = shelltest("touch /test_source1/fs1/change.txt")
        r = shelltest("zfs umount test_source1/fs1; zfs mount test_source1/fs1")

        # too small change, takes no snapshots
        with mocktime("20101111000001"):
            self.assertFalse(
                ZfsAutobackup("test test_target1 --no-progress --verbose --min-change 100000".split(" ")).run())

        # make big change
        r = shelltest("dd if=/dev/zero of=/test_source1/fs1/change.txt bs=200000 count=1")
        r = shelltest("zfs umount test_source1/fs1; zfs mount test_source1/fs1")

        # bigger change, should take snapshot
        with mocktime("20101111000002"):
            self.assertFalse(
                ZfsAutobackup("test test_target1 --no-progress --verbose --min-change 100000".split(" ")).run())

        r = shelltest("zfs list -H -o name -r -t snapshot,filesystem " + TEST_POOLS)
        self.assertMultiLineEqual(r, """
test_source1
test_source1/fs1
test_source1/fs1@test-20101111000000
test_source1/fs1@test-20101111000002
test_source1/fs1/sub
test_source1/fs1/sub@test-20101111000000
test_source2
test_source2/fs2
test_source2/fs2/sub
test_source2/fs2/sub@test-20101111000000
test_source2/fs3
test_source2/fs3/sub
test_target1
test_target1/test_source1
test_target1/test_source1/fs1
test_target1/test_source1/fs1@test-20101111000000
test_target1/test_source1/fs1@test-20101111000002
test_target1/test_source1/fs1/sub
test_target1/test_source1/fs1/sub@test-20101111000000
test_target1/test_source2
test_target1/test_source2/fs2
test_target1/test_source2/fs2/sub
test_target1/test_source2/fs2/sub@test-20101111000000
""")

    def test_test(self):

        # initial
        with mocktime("20101111000000"):
            self.assertFalse(ZfsAutobackup("test test_target1 --no-progress --verbose --test".split(" ")).run())

        r = shelltest("zfs list -H -o name -r -t snapshot,filesystem " + TEST_POOLS)
        self.assertMultiLineEqual(r, """
test_source1
test_source1/fs1
test_source1/fs1/sub
test_source2
test_source2/fs2
test_source2/fs2/sub
test_source2/fs3
test_source2/fs3/sub
test_target1
""")

        # actual make initial backup
        with mocktime("20101111000001"):
            self.assertFalse(ZfsAutobackup("test test_target1 --no-progress --verbose".split(" ")).run())

        # test incremental
        with mocktime("20101111000002"):
            self.assertFalse(
                ZfsAutobackup("test test_target1 --no-progress --allow-empty --verbose --test".split(" ")).run())

        r = shelltest("zfs list -H -o name -r -t snapshot,filesystem " + TEST_POOLS)
        self.assertMultiLineEqual(r, """
test_source1
test_source1/fs1
test_source1/fs1@test-20101111000001
test_source1/fs1/sub
test_source1/fs1/sub@test-20101111000001
test_source2
test_source2/fs2
test_source2/fs2/sub
test_source2/fs2/sub@test-20101111000001
test_source2/fs3
test_source2/fs3/sub
test_target1
test_target1/test_source1
test_target1/test_source1/fs1
test_target1/test_source1/fs1@test-20101111000001
test_target1/test_source1/fs1/sub
test_target1/test_source1/fs1/sub@test-20101111000001
test_target1/test_source2
test_target1/test_source2/fs2
test_target1/test_source2/fs2/sub
test_target1/test_source2/fs2/sub@test-20101111000001
""")

    def test_migrate(self):
        """test migration from other snapshotting systems. zfs-autobackup should be able to continue from any common snapshot, not just its own."""

        shelltest("zfs snapshot test_source1/fs1@migrate1")
        shelltest("zfs create test_target1/test_source1")
        shelltest("zfs send  test_source1/fs1@migrate1| zfs recv test_target1/test_source1/fs1")

        with mocktime("20101111000000"):
            self.assertFalse(ZfsAutobackup("test test_target1 --no-progress --verbose".split(" ")).run())

        r = shelltest("zfs list -H -o name -r -t snapshot,filesystem " + TEST_POOLS)
        self.assertMultiLineEqual(r, """
test_source1
test_source1/fs1
test_source1/fs1@migrate1
test_source1/fs1@test-20101111000000
test_source1/fs1/sub
test_source1/fs1/sub@test-20101111000000
test_source2
test_source2/fs2
test_source2/fs2/sub
test_source2/fs2/sub@test-20101111000000
test_source2/fs3
test_source2/fs3/sub
test_target1
test_target1/test_source1
test_target1/test_source1/fs1
test_target1/test_source1/fs1@migrate1
test_target1/test_source1/fs1@test-20101111000000
test_target1/test_source1/fs1/sub
test_target1/test_source1/fs1/sub@test-20101111000000
test_target1/test_source2
test_target1/test_source2/fs2
test_target1/test_source2/fs2/sub
test_target1/test_source2/fs2/sub@test-20101111000000
""")

    def test_keep0(self):
        """test if keep-source=0 and keep-target=0 dont delete common snapshot and break backup, LEGACY NO BOOKMARK MODE"""

        # backup mode
        with mocktime("20101111000000"):
            self.assertFalse(ZfsAutobackup(
                "test test_target1 --no-progress --verbose --keep-source=0 --keep-target=0 --no-bookmark".split(
                    " ")).run())

        # snapshot mode, shouldnt delete 0
        with mocktime("20101111000001"):
            self.assertFalse(ZfsAutobackup(
                "test --no-progress --verbose --keep-source=0 --keep-target=0 --allow-empty".split(" ")).run())

        # snapshot mode, shouldnt delete 0 since it has holds, but will delete 1 since it has no holds
        with mocktime("20101111000002"):
            self.assertFalse(ZfsAutobackup(
                "test --no-progress --verbose --keep-source=0 --keep-target=0 --allow-empty".split(" ")).run())

        r = shelltest("zfs list -H -o name -r -t snapshot,filesystem,bookmark " + TEST_POOLS)
        self.assertMultiLineEqual(r, """
test_source1
test_source1/fs1
test_source1/fs1@test-20101111000000
test_source1/fs1@test-20101111000002
test_source1/fs1/sub
test_source1/fs1/sub@test-20101111000000
test_source1/fs1/sub@test-20101111000002
test_source2
test_source2/fs2
test_source2/fs2/sub
test_source2/fs2/sub@test-20101111000000
test_source2/fs2/sub@test-20101111000002
test_source2/fs3
test_source2/fs3/sub
test_target1
test_target1/test_source1
test_target1/test_source1/fs1
test_target1/test_source1/fs1@test-20101111000000
test_target1/test_source1/fs1/sub
test_target1/test_source1/fs1/sub@test-20101111000000
test_target1/test_source2
test_target1/test_source2/fs2
test_target1/test_source2/fs2/sub
test_target1/test_source2/fs2/sub@test-20101111000000
""")

        # make another backup but with no-holds. we should naturally endup with only number 3
        with mocktime("20101111000003"):
            self.assertFalse(ZfsAutobackup(
                "test test_target1 --no-progress --verbose --keep-source=0 --keep-target=0 --no-holds --allow-empty --debug --no-bookmark".split(
                    " ")).run())

        r = shelltest("zfs list -H -o name -r -t snapshot,filesystem,bookmark " + TEST_POOLS)
        self.assertMultiLineEqual(r, """
test_source1
test_source1/fs1
test_source1/fs1@test-20101111000003
test_source1/fs1/sub
test_source1/fs1/sub@test-20101111000003
test_source2
test_source2/fs2
test_source2/fs2/sub
test_source2/fs2/sub@test-20101111000003
test_source2/fs3
test_source2/fs3/sub
test_target1
test_target1/test_source1
test_target1/test_source1/fs1
test_target1/test_source1/fs1@test-20101111000003
test_target1/test_source1/fs1/sub
test_target1/test_source1/fs1/sub@test-20101111000003
test_target1/test_source2
test_target1/test_source2/fs2
test_target1/test_source2/fs2/sub
test_target1/test_source2/fs2/sub@test-20101111000003
""")

        # run with snapshot-only for 4, since we used no-holds, it will delete 3 on the source, breaking the backup
        with mocktime("20101111000004"):
            self.assertFalse(ZfsAutobackup(
                "test --no-progress --verbose --keep-source=0 --keep-target=0 --allow-empty".split(" ")).run())

        r = shelltest("zfs list -H -o name -r -t snapshot,filesystem " + TEST_POOLS)
        self.assertMultiLineEqual(r, """
test_source1
test_source1/fs1
test_source1/fs1@test-20101111000004
test_source1/fs1/sub
test_source1/fs1/sub@test-20101111000004
test_source2
test_source2/fs2
test_source2/fs2/sub
test_source2/fs2/sub@test-20101111000004
test_source2/fs3
test_source2/fs3/sub
test_target1
test_target1/test_source1
test_target1/test_source1/fs1
test_target1/test_source1/fs1@test-20101111000003
test_target1/test_source1/fs1/sub
test_target1/test_source1/fs1/sub@test-20101111000003
test_target1/test_source2
test_target1/test_source2/fs2
test_target1/test_source2/fs2/sub
test_target1/test_source2/fs2/sub@test-20101111000003
""")

    def test_progress(self):

        r = shelltest("dd if=/dev/urandom of=/test_source1/data.txt bs=5M count=1")
        r = shelltest("zfs snapshot test_source1@test")

        l = LogConsole(show_verbose=True, show_debug=True, color=False)
        n = ZfsNode(utc=False, snapshot_time_format="bla", hold_name="bla", logger=l, readonly=False,
                    debug_output=False, thinner=None, exclude_snapshot_patterns=None, ssh_to=None, ssh_config=None,
                    description=None, tag_seperator="_")
        d = ZfsSnapshot(n, "test_source1@test")

        sp = d.send_pipe([], prev_snapshot=None, resume_token=None, show_progress=True, raw=False, send_pipes=[],
                         send_properties=True, write_embedded=True, zfs_compressed=True)

        with OutputIO() as buf:
            with redirect_stderr(buf):
                try:

                    p = n.run(["mbuffer", "-R1M", "-m4096", "-o", "/dev/null"], inp=sp)
                    # p=n.run(["dd", "of=/dev/null"], inp=sp)

                except:
                    pass

            print(list(buf.getvalue()))
            # correct message?
            self.assertRegex(buf.getvalue(), ".*>>> .*minutes left.*")
