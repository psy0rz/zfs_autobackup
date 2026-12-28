from __future__ import annotations

import argparse
import itertools
import time
from signal import signal, SIGPIPE
from typing import Any, Generator, Iterable

from . import util
from .TreeHasher import TreeHasher
from .BlockHasher import BlockHasher, HEXDIGEST_LENGTHS, get_hash_class, recognize_hash_name
from .ZfsNode import ZfsNode
from .util import *
from .CliBase import CliBase
from .ZfsSnapshot import ZfsSnapshot


# NOTE: zfscheck has no ssh support, because it would be too problematic during cleanup of temporary mounts and clones.
class ZfsCheck(CliBase):

    def __init__(self, argv: list[str], print_arguments: bool = True) -> None:

        # NOTE: common options argument parsing are in CliBase
        super(ZfsCheck, self).__init__(argv, print_arguments)

        self.node = ZfsNode(self.log, utc=self.args.utc, readonly=self.args.test, debug_output=self.args.debug_output,
                            ssh_to=None, ssh_config=None, exclude_snapshot_patterns=None, thinner=None,
                            tag_seperator='__', description="", hold_name=None, snapshot_time_format=None)

        self.block_hasher = BlockHasher(count=self.args.count, bs=self.args.block_size, skip=self.args.skip,
                                        hash_class=get_hash_class(self.args.hash))

    def get_parser(self) -> argparse.ArgumentParser:

        parser = super(ZfsCheck, self).get_parser()

        # positional arguments
        parser.add_argument('target', metavar='TARGET', default=None, nargs='?',
                            help='Target to checkum. (can be blockdevice, directory or ZFS snapshot)')

        group = parser.add_argument_group('Checker options')

        group.add_argument('--block-size', metavar="BYTES", default=4096, help="Read block-size, default %(default)s",
                           type=int)
        group.add_argument('--count', metavar="COUNT", default=int((100 * (1024 ** 2)) / 4096),
                           help="Hash chunks of COUNT blocks. Default %(default)s . (CHUNK size is BYTES * COUNT) ",
                           type=int)  # 100MiB

        group.add_argument('--hash', default="sha1", choices=list(HEXDIGEST_LENGTHS),
                           help="Hash algorithm to use: %(choices)s. Default %(default)s. xxh64 is faster, but you have to "
                                "install the Python module xxhash yourself. (--check recognizes the algorithm "
                                "automatically)")

        group.add_argument('--check', '-c', metavar="FILE", default=None, const=True, nargs='?',
                           help="Read hashes from STDIN (or FILE) and compare them")

        group.add_argument('--skip', '-s', metavar="NUMBER", default=0, type=int,
                           help="Skip this number of chunks after every hash. %(default)s")

        return parser

    def parse_args(self, argv: list[str]) -> argparse.Namespace:
        args = super(ZfsCheck, self).parse_args(argv)

        if args.test:
            self.warning("TEST MODE - WILL ONLY DO READ-ONLY STUFF")

        if args.target is None:
            self.error("Please specify TARGET")
            sys.exit(1)

        # is the module for this algorithm installed?
        try:
            get_hash_class(args.hash)
        except Exception as e:
            self.error(str(e))
            sys.exit(1)

        self.verbose("Target               : {}".format(args.target))
        if args.check is None:
            self.verbose("Hash algorithm       : {}".format(args.hash))
        self.verbose("Block size           : {} bytes".format(args.block_size))
        self.verbose("Block count          : {}".format(args.count))
        self.verbose("Effective chunk size : {} bytes".format(args.count * args.block_size))
        self.verbose("Skip chunk count     : {} (checks {:.2f}% of data)".format(args.skip, 100 / (1 + args.skip)))
        self.verbose("")

        return args

    def prepare_zfs_filesystem(self, snapshot: ZfsSnapshot) -> str:
        mnt = "/tmp/" + tmp_name()
        self.debug("Create temporary mount point {}".format(mnt))
        self.node.run(["mkdir", mnt])
        if is_illumos():
            # this can't mount a snapshot, so mount a temporary clone of it
            clone = snapshot.clone(get_tmp_clone_name(snapshot), ["mountpoint=legacy", "readonly=on"])
            clone.mount(mnt)
        else:
            snapshot.mount(mnt)
        return mnt

    def cleanup_zfs_filesystem(self, snapshot: ZfsSnapshot) -> None:
        mnt = "/tmp/" + tmp_name()
        try:
            snapshot.unmount(mnt)
        finally:
            # also if it was never mounted, because we were interrupted before that
            self.debug("Cleaning up temporary mount point")
            self.node.run(["rmdir", mnt], hide_errors=True, valid_exitcodes=[])
            if is_illumos():
                self.node.get_container(get_tmp_clone_name(snapshot)).destroy()

    # NOTE: https://www.google.com/search?q=Mount+Path+Limit+freebsd
    # Freebsd has limitations regarding path length, so we have to clone it so the part stays sort
    def prepare_zfs_volume(self, snapshot: ZfsSnapshot) -> str:
        """clone volume, waits and tries to findout /dev path to the volume, in a compatible way. (linux/freebsd/smartos)"""

        clone_name = get_tmp_clone_name(snapshot)
        clone = snapshot.clone(clone_name)

        locations = [
            "/dev/zvol/" + clone_name,
            "/dev/zvol/dsk/" + clone_name,  # OmniOS and SmartOS
        ]

        clone.debug("Waiting for /dev entry to appear in: {}".format(locations))
        time.sleep(0.1)

        start_time = time.time()
        while time.time() - start_time < 10:
            for location in locations:
                if os.path.exists(location):
                    return location

                # fake it in testmode
                if self.args.test:
                    return location

            time.sleep(1)

        raise (Exception(
            "Timeout while waiting for /dev entry to appear. (looking in: {}). Hint: did you forget to load the encryption key?".format(
                locations)))

    def cleanup_zfs_volume(self, snapshot: ZfsSnapshot) -> None:
        """destroys temporary volume snapshot"""
        clone_name = get_tmp_clone_name(snapshot)
        clone = snapshot.zfs_node.get_container(clone_name)
        clone.destroy()

    # NOTE: these use "yield from", because that also closes the inner generator (and its open file) on python 3.12.3. See
    # TreeHasher.
    def generate_tree_hashes(self, prepared_target: str) -> Generator[tuple[str, int, str], None, None]:

        tree_hasher = TreeHasher(self.block_hasher)
        self.debug("Hashing tree: {}".format(prepared_target))
        yield from tree_hasher.generate(prepared_target)

    def generate_tree_compare(self, prepared_target: str,
                              input_generator: Iterable[tuple[str, int | str, str]] | None = None
                              ) -> Generator[tuple[str, int | str, str, str], None, None]:

        tree_hasher = TreeHasher(self.block_hasher)
        self.debug("Comparing tree: {}".format(prepared_target))
        yield from tree_hasher.compare(prepared_target, input_generator)

    def generate_file_hashes(self, prepared_target: str) -> Generator[tuple[int, str], None, None]:

        self.debug("Hashing file: {}".format(prepared_target))
        yield from self.block_hasher.generate(prepared_target)

    def generate_file_compare(self, prepared_target: str,
                              input_generator: Iterable[tuple[int | str, str]] | None = None
                              ) -> Generator[tuple[int | str, str, str], None, None]:

        self.debug("Comparing file: {}".format(prepared_target))
        yield from self.block_hasher.compare(prepared_target, input_generator)

    def generate_input(self) -> Generator[Any, None, None]:
        """parse input lines and yield items to use in compare functions

        Each item is a list of strings: 2 fields for a file or device, 3 fields for a tree.
        """

        if self.args.check is True:
            input_fh = sys.stdin
        else:
            input_fh = open(self.args.check, 'r')

        last_progress_time = time.time()
        progress_checked = 0
        progress_skipped = 0

        line = input_fh.readline()
        skip = 0
        while line:
            i = line.rstrip().split("\t")
            # ignores lines without tabs
            if (len(i) > 1):

                if skip == 0:
                    progress_checked = progress_checked + 1
                    yield i
                    skip = self.args.skip
                else:
                    skip = skip - 1
                    progress_skipped = progress_skipped + 1

                if self.args.progress and time.time() - last_progress_time > 1:
                    last_progress_time = time.time()
                    self.progress("Checked {} hashes (skipped {})".format(progress_checked, progress_skipped))

            line = input_fh.readline()

        self.verbose("Checked {} hashes (skipped {})".format(progress_checked, progress_skipped))

    def use_hash_algorithm_of_input(self, input_generator: Iterable[list[str]]) -> Iterable[list[str]]:
        """Look at the first hash of the input, and use the same algorithm to compare.

        :return: the complete input, including that first hash
        """

        input_iterator = iter(input_generator)
        first_item = next(input_iterator, None)
        if first_item is None:
            return []

        hash_name = recognize_hash_name(first_item[-1])
        if hash_name is not None:
            self.verbose("Hash algorithm of the input: {}".format(hash_name))
            self.block_hasher.hash_class = get_hash_class(hash_name)

        return itertools.chain([first_item], input_iterator)

    def print_hashes(self,hash_generator: Iterable[tuple[int, str] | tuple[str, int, str]]) -> int:
        """prints hashes that are yielded by the specified hash_generator"""

        last_progress_time = time.time()
        progress_count = 0

        for i in hash_generator:

            if len(i) == 3:
                print("{}\t{}\t{}".format(*i))
            else:
                print("{}\t{}".format(*i))
            progress_count = progress_count + 1

            if self.args.progress and time.time() - last_progress_time > 1:
                last_progress_time = time.time()
                self.progress("Generated {} hashes.".format(progress_count))

            sys.stdout.flush()

        self.verbose("Generated {} hashes.".format(progress_count))
        self.clear_progress()

        return 0

    def print_errors(self, compare_generator: Iterable[tuple[int | str, str, str] | tuple[str, int | str, str, str]]) -> int:
        """prints errors that are yielded by the specified compare_generator"""
        errors = 0
        for i in compare_generator:
            errors = errors + 1

            if len(i) == 4:
                (file_name, chunk_nr, compare_hexdigest, actual_hexdigest) = i
                print("{}: Chunk {} failed: {} {}".format(file_name, chunk_nr, compare_hexdigest, actual_hexdigest))
            else:
                (chunk_nr, compare_hexdigest, actual_hexdigest) = i
                print("Chunk {} failed: {} {}".format(chunk_nr, compare_hexdigest, actual_hexdigest))

            sys.stdout.flush()

        self.verbose("Total errors: {}".format(errors))
        self.clear_progress()

        return errors

    def prepare_target(self) -> str:

        if "@" in self.args.target:
            # zfs snapshot
            snapshot = self.node.get_snapshot(self.args.target)
            if not snapshot.exists:
                raise Exception("ZFS snapshot {} does not exist!".format(snapshot))
            dataset_type = snapshot.parent.properties['type']

            if dataset_type == 'volume':
                return self.prepare_zfs_volume(snapshot)
            elif dataset_type == 'filesystem':
                return self.prepare_zfs_filesystem(snapshot)
            else:
                raise Exception("Unknown dataset type")
        return self.args.target

    def cleanup_target(self) -> None:
        if "@" in self.args.target:
            # zfs snapshot
            snapshot = self.node.get_snapshot(self.args.target)
            if not snapshot.exists:
                return

            dataset_type = snapshot.parent.properties['type']

            if dataset_type == 'volume':
                self.cleanup_zfs_volume(snapshot)
            elif dataset_type == 'filesystem':
                self.cleanup_zfs_filesystem(snapshot)

    def run(self) -> int:

        compare_generator: Generator[Any, None, None] | None = None
        hash_generator: Generator[Any, None, None] | None = None
        try:
            prepared_target = self.prepare_target()
            is_dir = os.path.isdir(prepared_target)

            # run as compare
            if self.args.check is not None:
                input_generator = self.use_hash_algorithm_of_input(self.generate_input())
                if is_dir:
                    compare_generator = self.generate_tree_compare(prepared_target, input_generator)
                else:
                    compare_generator = self.generate_file_compare(prepared_target, input_generator)
                errors = self.print_errors(compare_generator)
            # run as generator
            else:
                if is_dir:
                    hash_generator = self.generate_tree_hashes(prepared_target)
                else:
                    hash_generator = self.generate_file_hashes(prepared_target)

                errors = self.print_hashes(hash_generator)

        except Exception as e:
            self.error("Exception: " + str(e))
            if self.args.debug:
                raise
            return 255
        except KeyboardInterrupt:
            self.error("Aborted")
            return 255

        finally:
            # the pipe can also break during the cleanup, and that shouldn't stop it
            self.log.ignore_broken_pipe = True

            # close generators, to make sure files are not in use anymore when cleaning up
            if hash_generator is not None:
                hash_generator.close()
            if compare_generator is not None:
                compare_generator.close()
            self.cleanup_target()

        return errors


def cli() -> None:
    import sys
    signal(SIGPIPE, sigpipe_handler)
    failed = ZfsCheck(sys.argv[1:], False).run()
    sys.exit(min(failed, 255))


if __name__ == "__main__":
    cli()
