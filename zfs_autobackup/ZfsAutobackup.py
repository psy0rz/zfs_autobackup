from __future__ import annotations

import argparse
from signal import signal, SIGPIPE
from typing import Callable

from . import compressors
from .ExecuteNode import CommandPart, ExecuteNode
from .Thinner import Thinner
from .ZfsAuto import ZfsAuto
from .ZfsContainer import ZfsContainer
from .ZfsNode import ZfsNode
from .sync_datasets import sync_datasets
from .util import sigpipe_handler, datetime_now


class ZfsAutobackup(ZfsAuto):
    """The main zfs-autobackup class. Start here, at run() :)"""

    def __init__(self, argv: list[str], print_arguments: bool = True) -> None:

        # NOTE: common options and parameters are in ZfsAuto
        super(ZfsAutobackup, self).__init__(argv, print_arguments)

    def parse_args(self, argv: list[str]) -> argparse.Namespace:
        """do extra checks on common args"""

        args = super(ZfsAutobackup, self).parse_args(argv)

        if not args.no_holds:
            self.verbose("Hold name                  : {}".format(self.hold_name))

        if args.allow_empty:
            args.min_change = 0

        # With --keep-source=0 nothing survives on the source between runs, so the
        # per-dataset is_changed_ours() check has no reference snapshot to compare
        # against — every dataset would get a fresh snapshot anyway. Force min-change=0
        # to skip the our_snapshots / written@... lookups entirely (significant speedup
        # on large dataset counts).
        if args.keep_source == "0" and args.min_change > 0:
            self.verbose("NOTE: --keep-source=0: forcing --min-change=0 (no source reference to compare against).")
            args.min_change = 0

        # each destroy level includes the less dangerous levels
        if args.destroy_incompatible_datasets:
            args.destroy_incompatible_snapshots = True
        if args.destroy_incompatible_snapshots:
            args.destroy_changes = True

        if args.resume:
            self.warning("The --resume option isn't needed anymore (it's autodetected now)")

        if args.raw:
            self.warning(
                "The --raw option isn't needed anymore (it's autodetected now). Also see --encrypt and --decrypt.")

        if args.compress and args.ssh_source is None and args.ssh_target is None:
            self.warning("Using compression, but transfer is local.")

        if args.compress and args.zfs_compressed:
            self.warning("Using --compress with --zfs-compressed, might be inefficient.")

        if args.decrypt:
            self.warning(
                "Properties will not be sent over for datasets that will be decrypted. (zfs bug https://github.com/openzfs/zfs/issues/16275)")

        return args

    def get_parser(self) -> argparse.ArgumentParser:
        """extend common parser with  extra stuff needed for zfs-autobackup"""

        parser = super(ZfsAutobackup, self).get_parser()

        group = parser.add_argument_group("Snapshot options")
        group.add_argument('--no-snapshot', action='store_true',
                           help='Don\'t create new snapshots (useful for finishing uncompleted backups, or cleanups)')
        group.add_argument('--pre-snapshot-cmd', metavar="COMMAND", default=[], action='append',
                           help='Run COMMAND before snapshotting (can be used multiple times.')
        group.add_argument('--post-snapshot-cmd', metavar="COMMAND", default=[], action='append',
                           help='Run COMMAND after snapshotting (can be used multiple times.')
        group.add_argument('--min-change', metavar='BYTES', type=int, default=1,
                           help='Only create snapshot if enough bytes are changed. (default %('
                                'default)s)')
        group.add_argument('--allow-empty', action='store_true',
                           help='If nothing has changed, still create empty snapshots. (Same as --min-change=0)')
        group.add_argument('--other-snapshots', action='store_true',
                           help='Send over other snapshots as well, not just the ones created by this tool.')
        group.add_argument('--set-snapshot-properties', metavar='PROPERTY=VALUE,...', type=str,
                           help='List of properties to set on the snapshot.')
        group.add_argument('--no-guid-check', action='store_true',
                           help='Dont check guid of common snapshots. (faster)')

        group = parser.add_argument_group("Transfer options")
        group.add_argument('--no-send', action='store_true',
                           help='Don\'t transfer snapshots (useful for cleanups, or if you want a separate send-cronjob)')
        group.add_argument('--no-holds', action='store_true',
                           help='Don\'t hold snapshots. (Faster. Allows you to destroy common snapshot.)')
        group.add_argument('--no-bookmarks', action='store_true',
                           help='Don\'t use bookmarks.')
        group.add_argument('--no-clone', action='store_true',
                           help="Don't preserve clone relationships during replication. "
                                "Source datasets that are clones will be replicated as full standalone datasets.")

        group.add_argument('--clear-refreservation', action='store_true',
                           help='Filter "refreservation" property. (recommended, saves space. same as '
                                '--filter-properties refreservation)')
        group.add_argument('--clear-mountpoint', action='store_true',
                           help='Set property canmount=noauto for new datasets. (recommended, prevents mount '
                                'conflicts. same as --set-properties canmount=noauto)')
        group.add_argument('--filter-properties', metavar='PROPERTY,...', type=str,
                           help='List of properties to "filter" when receiving filesystems. (you can still restore '
                                'them with zfs inherit -S)')
        group.add_argument('--set-properties', metavar='PROPERTY=VALUE,...', type=str,
                           help='List of propererties to override when receiving filesystems. (you can still restore '
                                'them with zfs inherit -S)')

        group.add_argument('--destroy-changes', action='store_true',
                           help='Discard changes made on the target after its latest snapshot. (normally you can '
                                'prevent changes by setting the readonly property on the target_path to on)')
        group.add_argument('--destroy-incompatible-snapshots', action='store_true',
                           help='Destroy incompatible target snapshots that are newer than the common snapshot, also '
                                'if they were not made by this tool. Also destroys target bookmarks that prevent the '
                                'rollback. Use with care! (implies --destroy-changes)')
        group.add_argument('--destroy-incompatible-datasets', action='store_true',
                           help='DANGER: Overwrite existing target datasets that have no common snapshot, destroying '
                                'ALL their snapshots and data. (implies --destroy-incompatible-snapshots. Useful to '
                                'start over, or for the first run with --strip-path=1. Target datasets that are a '
                                'clone are never overwritten, since ZFS can\'t do that)')
        group.add_argument('--ignore-transfer-errors', action='store_true',
                           help='Ignore transfer errors (still checks if received filesystem exists. useful for '
                                'acltype errors)')

        group.add_argument('--decrypt', action='store_true',
                           help='Decrypt data before sending it over.')
        group.add_argument('--encrypt', action='store_true',
                           help='Encrypt data after receiving it.')

        group.add_argument('--zfs-compressed', action='store_true',
                           help='Transfer blocks that already have zfs-compression as-is.')

        group = parser.add_argument_group("Data transfer options")
        group.add_argument('--compress', metavar='TYPE', default=None, nargs='?', const='zstd-fast',
                           choices=compressors.choices(),
                           help='Use compression during transfer, defaults to zstd-fast if TYPE is not specified. ({})'.format(
                               ", ".join(compressors.choices())))
        group.add_argument('--rate', metavar='DATARATE', default=None,
                           help='Limit data transfer rate in Bytes/sec (e.g. 128K. requires mbuffer.)')
        group.add_argument('--buffer', metavar='SIZE', default=None,
                           help='Add zfs send and recv buffers to smooth out IO bursts. (e.g. 128M. requires mbuffer)')
        group.add_argument('--buffer-chunk-size', metavar="BUFFERCHUNKSIZE", default=None,
                           help='Tune chunk size when mbuffer is used. (requires mbuffer.)')
        group.add_argument('--send-pipe', metavar="COMMAND", default=[], action='append',
                           help='pipe zfs send output through COMMAND (can be used multiple times)')
        group.add_argument('--recv-pipe', metavar="COMMAND", default=[], action='append',
                           help='pipe zfs recv input through COMMAND (can be used multiple times)')

        group = parser.add_argument_group("Thinner options")
        group.add_argument('--no-thinning', action='store_true', help="Do not destroy any snapshots.")
        group.add_argument('--no-thinning-missing', action='store_true',
                           help="Do not thin the snapshots of target datasets that are missing on the source, "
                                "keeping their whole history. They are only reported. Implied by --no-thinning.")
        group.add_argument('--keep-source', metavar='SCHEDULE', type=str, default="10,1d1w,1w1m,1m1y",
                           help='Thinning schedule for old source snapshots. Default: %(default)s')
        group.add_argument('--keep-target', metavar='SCHEDULE', type=str, default="10,1d1w,1w1m,1m1y",
                           help='Thinning schedule for old target snapshots. Default: %(default)s')
        group.add_argument('--destroy-missing', metavar="SCHEDULE", type=str, default=None,
                           help='Destroy datasets on target that are missing on the source. Specify the time since '
                                'the last snapshot, e.g: --destroy-missing 30d')

        # obsolete
        parser.add_argument('--resume', action='store_true', help=argparse.SUPPRESS)
        parser.add_argument('--raw', action='store_true', help=argparse.SUPPRESS)

        return parser

    def get_send_pipes(self, logger: Callable[[str], None]) -> list[CommandPart]:
        """determine the zfs send pipe"""

        ret: list[CommandPart] = []
        _mbuffer = False
        _buffer = "16M"
        _cs = "128k"
        _rate = False

        # IO buffer
        if self.args.buffer:
            logger("zfs send buffer        : {}".format(self.args.buffer))
            _mbuffer = True
            _buffer = self.args.buffer

        # IO chunk size
        if self.args.buffer_chunk_size:
            logger("zfs send chunk size    : {}".format(self.args.buffer_chunk_size))
            _mbuffer = True
            _cs = self.args.buffer_chunk_size

        # compression
        if self.args.compress != None:
            ret.append(ExecuteNode.PIPE)
            cmd = compressors.compress_cmd(self.args.compress)
            ret.extend(cmd)
            logger("zfs send compression   : {}".format(" ".join(cmd)))

        # transfer rate
        if self.args.rate:
            logger("zfs send transfer rate : {}".format(self.args.rate))
            _mbuffer = True
            _rate = self.args.rate

        if _mbuffer:
            cmd = [ExecuteNode.PIPE, "mbuffer", "-q", "-s{}".format(_cs), "-m{}".format(_buffer)]
            if _rate:
                cmd.append("-R{}".format(self.args.rate))
            ret.extend(cmd)

        # custom pipes. These have to be last: a command like netcat sends the data to the target itself, so the commands
        # after it get no data.
        for send_pipe in self.args.send_pipe:
            ret.append(ExecuteNode.PIPE)
            ret.extend(send_pipe.split(" "))
            logger("zfs send custom pipe   : {}".format(send_pipe))

        return ret

    def get_recv_pipes(self, logger: Callable[[str], None]) -> list[CommandPart]:

        ret: list[CommandPart] = []

        # custom pipes. These have to be first, since the custom send pipes are last.
        for recv_pipe in self.args.recv_pipe:
            ret.extend(recv_pipe.split(" "))
            ret.append(ExecuteNode.PIPE)
            logger("zfs recv custom pipe   : {}".format(recv_pipe))

        # decompression
        if self.args.compress != None:
            cmd = compressors.decompress_cmd(self.args.compress)
            ret.extend(cmd)
            ret.append(ExecuteNode.PIPE)
            logger("zfs recv decompression : {}".format(" ".join(cmd)))

        # IO buffer
        if self.args.buffer or self.args.buffer_chunk_size:
            _cs = "128k"
            _buffer = "16M"
            # only add second buffer if its usefull. (e.g. non local transfer or other pipes active)
            if self.args.ssh_source != None or self.args.ssh_target != None or self.args.recv_pipe or self.args.send_pipe or self.args.compress != None:
                logger("zfs recv buffer        : {}".format(self.args.buffer))

                if self.args.buffer_chunk_size:
                    _cs = self.args.buffer_chunk_size
                if self.args.buffer:
                    _buffer = self.args.buffer

                ret.extend(["mbuffer", "-q", "-s{}".format(_cs), "-m{}".format(_buffer), ExecuteNode.PIPE])

        return ret

    def check_target_names(self, source_node: ZfsNode, source_datasets: list[ZfsContainer],
                           target_node: ZfsNode) -> None:
        """check all target names for collesions etc due to strip-options"""

        self.debug("Checking target names:")
        target_datasets: dict[str, ZfsContainer] = {}
        for source_dataset in source_datasets:

            target_name = source_dataset.map_to_target_path(self.args.target_path, self.args.strip_path)
            source_dataset.debug("-> {}".format(target_name))

            if target_name in target_datasets:
                raise Exception(
                    "Target collision: Target path {} encountered twice, due to: {} and {}".format(target_name,
                                                                                                   source_dataset,
                                                                                                   target_datasets[
                                                                                                       target_name]))

            target_datasets[target_name] = source_dataset

    def thin_source(self, source_datasets: list[ZfsContainer]) -> None:

        self.set_title("Thinning source")

        for source_dataset in source_datasets:
            source_dataset.thin(skip_holds=True)

    def filter_properties_list(self) -> list[str]:

        if self.args.filter_properties:
            filter_properties = self.args.filter_properties.split(",")
        else:
            filter_properties = []

        if self.args.clear_refreservation:
            filter_properties.append("refreservation")

        return filter_properties

    def set_properties_list(self) -> list[str]:

        if self.args.set_properties:
            set_properties = self.args.set_properties.split(",")
        else:
            set_properties = []

        if self.args.clear_mountpoint:
            set_properties.append("canmount=noauto")

        return set_properties

    def set_snapshot_properties_list(self) -> list[str]:

        if self.args.set_snapshot_properties:
            set_snapshot_properties = self.args.set_snapshot_properties.split(",")
        else:
            set_snapshot_properties = []

        return set_snapshot_properties

    def run(self) -> int:

        try:

            ################ create source zfsNode
            self.set_title("Source settings")

            description = "[Source]"
            if self.args.no_thinning:
                source_thinner = None
            else:
                source_thinner = Thinner(self.args.keep_source)
            source_node = ZfsNode(utc=self.args.utc,
                                  snapshot_time_format=self.snapshot_time_format, hold_name=self.hold_name, logger=self,
                                  ssh_config=self.args.ssh_config,
                                  ssh_to=self.args.ssh_source, readonly=self.args.test,
                                  debug_output=self.args.debug_output, description=description, thinner=source_thinner,
                                  exclude_snapshot_patterns=self.args.exclude_snapshot_pattern,
                                  tag_seperator=self.tag_seperator)

            ################# select source datasets
            self.set_title("Selecting")
            if self.args.progress:
                self.progress(f"Loading...")

            (source_datasets, excluded_datasets) = source_node.selected_datasets(property_name=self.property_name,
                                                                                 exclude_paths=self.exclude_paths,
                                                                                 exclude_unchanged=self.args.exclude_unchanged)
            if not source_datasets and not excluded_datasets:
                self.print_error_sources()
                return 255

            ################# snapshotting
            if not self.args.no_snapshot:
                self.set_title("Snapshotting")
                snapshot_name = datetime_now(self.args.utc).strftime(self.snapshot_time_format)
                if self.args.tag:
                    snapshot_name = snapshot_name + self.tag_seperator + self.args.tag

                source_node.consistent_snapshot(source_datasets, snapshot_name,
                                                min_changed_bytes=self.args.min_change,
                                                pre_snapshot_cmds=self.args.pre_snapshot_cmd,
                                                post_snapshot_cmds=self.args.post_snapshot_cmd,
                                                set_snapshot_properties=self.set_snapshot_properties_list())

            ################# sync
            # if target is specified, we sync the datasets, otherwise we just thin the source. (e.g. snapshot mode)
            if self.args.target_path:

                # create target_node
                self.set_title("Target settings")
                if self.args.no_thinning:
                    target_thinner = None
                else:
                    target_thinner = Thinner(self.args.keep_target)
                target_node = ZfsNode(utc=self.args.utc,
                                      snapshot_time_format=self.snapshot_time_format, hold_name=self.hold_name,
                                      logger=self, ssh_config=self.args.ssh_config,
                                      ssh_to=self.args.ssh_target,
                                      readonly=self.args.test, debug_output=self.args.debug_output,
                                      description="[Target]",
                                      exclude_snapshot_patterns=self.args.exclude_snapshot_pattern,
                                      thinner=target_thinner, tag_seperator=self.tag_seperator)
                target_node.verbose("Receive datasets under: {}".format(self.args.target_path))

                # check if exists, to prevent vague errors
                target_dataset = target_node.get_container(self.args.target_path)
                if not target_dataset.exists:
                    raise (Exception(
                        "Target path '{}' does not exist. Please create this dataset first.".format(target_dataset)))

                bookmark_tag = target_dataset.properties['guid']
                target_node.verbose("Bookmark tag: {}".format(bookmark_tag))

                self.set_title("Synchronising")

                # check for collisions due to strip-path
                self.check_target_names(source_node, source_datasets, target_node)

                # do the actual sync
                # NOTE: even with no_send, no_thinning and no_snapshot it does a usefull thing because it checks if the common snapshots and shows incompatible snapshots
                fail_count = sync_datasets(
                    self.log,
                    source_node=source_node,
                    source_datasets=source_datasets,
                    target_node=target_node,
                    bookmark_tag=bookmark_tag,
                    send_pipes=self.get_send_pipes(source_node.verbose),
                    recv_pipes=self.get_recv_pipes(target_node.verbose),
                    target_path=self.args.target_path,
                    strip_path=self.args.strip_path,
                    no_clone=self.args.no_clone,
                    no_send=self.args.no_send,
                    no_bookmarks=self.args.no_bookmarks,
                    no_thinning=self.args.no_thinning,
                    no_thinning_missing=self.args.no_thinning_missing,
                    filter_properties=self.filter_properties_list(),
                    set_properties=self.set_properties_list(),
                    ignore_transfer_errors=self.args.ignore_transfer_errors,
                    holds=not self.args.no_holds,
                    other_snapshots=self.args.other_snapshots,
                    destroy_changes=self.args.destroy_changes,
                    destroy_incompatible_snapshots=self.args.destroy_incompatible_snapshots,
                    destroy_incompatible_datasets=self.args.destroy_incompatible_datasets,
                    decrypt=self.args.decrypt,
                    encrypt=self.args.encrypt,
                    zfs_compressed=self.args.zfs_compressed,
                    guid_check=not self.args.no_guid_check,
                    property_format=self.args.property_format,
                    debug=self.args.debug,
                    target_dataset_base=target_dataset,
                    destroy_missing=self.args.destroy_missing,
                    utc=self.args.utc)

            # no target specified, run in snapshot-only mode
            else:
                if not self.args.no_thinning:
                    self.thin_source(source_datasets)
                fail_count = 0

            if not fail_count:
                if self.args.test:
                    self.set_title("All tests successful.")
                else:
                    self.set_title("All operations completed successfully")
                    if not self.args.target_path:
                        self.verbose("(No target_path specified, only operated as snapshot tool.)")

            else:
                if fail_count != 255:
                    self.error("{} dataset(s) failed!".format(fail_count))

            if self.args.test:
                self.verbose("")
                self.warning("TEST MODE - DID NOT MAKE ANY CHANGES!")

            self.clear_progress()
            return fail_count

        except Exception as e:
            self.error("Exception: " + str(e))
            if self.args.debug:
                raise
            return 255
        except KeyboardInterrupt:
            self.error("Aborted")
            return 255


def cli() -> None:
    import sys

    signal(SIGPIPE, sigpipe_handler)

    failed_datasets = ZfsAutobackup(sys.argv[1:], False).run()
    sys.exit(min(failed_datasets, 255))


if __name__ == "__main__":
    cli()
