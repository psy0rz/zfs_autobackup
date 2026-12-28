from __future__ import annotations

import re
import shlex

import time
from typing import Pattern, cast

from .CliBase import CliBase
from .ExecuteNode import ExecuteNode
from .LogConsole import LogConsole
from .Thinner import Thinner
from .ZfsContainer import ZfsContainer
from .ZfsPool import ZfsPool
from .ZfsDataset import ZfsDataset
from .ZfsSnapshot import ZfsSnapshot
from .ZfsBookmark import ZfsBookmark
from .ExecuteNode import ExecuteError
from .util import datetime_now



class ZfsNode(ExecuteNode):
    """a node that contains zfs datasets. implements global (systemwide/pool wide) zfs commands"""

    # def __init__(self, logger, utc=False, snapshot_time_format="", hold_name="", ssh_config=None, ssh_to=None,
    #              readonly=False,
    #              description="",
    #              debug_output=False, thinner=None, exclude_snapshot_patterns=None, tag_seperator='~'):
    def __init__(self, logger: CliBase | LogConsole, utc: bool, snapshot_time_format: str | None,
                 hold_name: str | None, ssh_config: str | None, ssh_to: str | None,
                 readonly: bool,
                 description: str,
                 debug_output: bool, thinner: Thinner | None,
                 exclude_snapshot_patterns: list[Pattern[str]] | None, tag_seperator: str) -> None:

        self.utc = utc
        self.snapshot_time_format = snapshot_time_format
        self.tag_seperator = tag_seperator
        self.hold_name = hold_name

        self.description = description

        self.logger = logger

        self._supported_send_options: list[str] | None = None
        self._supported_recv_options: list[str] | None = None
        self._bookmark_supports_all_send_options: bool | None = None

        self.exclude_snapshot_patterns = exclude_snapshot_patterns

        if ssh_config:
            self.verbose("Using custom SSH config: {}".format(ssh_config))

        if ssh_to:
            self.verbose("SSH to: {}".format(ssh_to))
        # else:
        #     self.verbose("Datasets are local")

        if thinner is not None:
            rules = thinner.human_rules()
            if rules:
                for rule in rules:
                    self.verbose(rule)
            else:
                self.verbose("Keep no old snaphots")

        self._thinner = thinner

        # list of ZfsPools
        self._pools: dict[str, ZfsPool] = {}
        self._datasets: dict[str, ZfsContainer | ZfsBookmark | ZfsSnapshot] = {}

        self._progress_total_bytes = 0
        self._progress_start_time = time.time()

        ExecuteNode.__init__(self, ssh_config=ssh_config, ssh_to=ssh_to, readonly=readonly, debug_output=debug_output)

    def thin_list(self, snapshots: list[ZfsSnapshot], keep_snapshots: list[ZfsSnapshot]
                  ) -> tuple[list[ZfsSnapshot], list[ZfsSnapshot]]:
        """Returns a list of snapshots to keep and remove, according to current time and thinner settings.

        :return: ( keeps, removes )
        """
        # NOTE: if thinning is disabled with --no-thinning, self._thinner will be none.
        if self._thinner is not None:

            return self._thinner.thin(snapshots, keep_snapshots, datetime_now(self.utc).timestamp())
        else:
            # keep everything: _plan_sync only transfers snapshots that are in this list
            return (snapshots, [])

    @property
    def supported_send_options(self) -> list[str]:
        """list of supported options, for optimizing sends"""
        # not every zfs implementation supports them all

        if self._supported_send_options is None:
            supported_options = []
            for option in ["-L", "-e", "-c"]:
                if self.valid_command(["zfs", "send", option, "zfs_autobackup_option_test"]):
                    supported_options.append(option)
            self._supported_send_options = supported_options
        return self._supported_send_options

    @property
    def bookmark_supports_all_send_options(self) -> bool:
        """Can zfs send use -p, -v and -P if the incremental base is a bookmark? The zfs of OmniOS refuses that."""

        if self._bookmark_supports_all_send_options is None:
            # NOTE: a missing dataset gives the same exit code, so we need to look at the message.
            (_, error_lines, _) = cast("tuple[list[str], list[str], int | None]", self.run(
                ["zfs", "send", "-p", "-i", "#zfs_autobackup_option_test", "zfs_autobackup_option_test@test"],
                readonly=True, hide_errors=True, valid_exitcodes=[0, 1], return_all=True))
            self._bookmark_supports_all_send_options = not any(
                "Unsupported flag" in error_line for error_line in error_lines)

        return self._bookmark_supports_all_send_options

    @property
    def supported_recv_options(self) -> list[str]:
        """list of supported options"""
        # not every zfs implementation supports them all

        if self._supported_recv_options is None:
            supported_options = []
            for option in ["-s"]:
                if self.valid_command(["zfs", "recv", option, "zfs_autobackup_option_test"]):
                    supported_options.append(option)
            self._supported_recv_options = supported_options

        return self._supported_recv_options

    def valid_command(self, cmd: list[str]) -> bool:
        """test if a specified zfs options are valid exit code. use this to determine support options"""

        # NOTE: dont catch SshError here. Reporting the option as unsupported would silently drop it for the rest of the
        # run, for example zfs recv -s, after which an interrupted transfer cant be resumed and everything it received
        # is lost.
        try:
            self.run(cmd, hide_errors=True, valid_exitcodes=[0, 1])
        except ExecuteError:
            return False

        return True

    def get_pool(self, dataset: ZfsDataset) -> ZfsPool:
        """get a ZfsPool() object from dataset. stores objects internally to enable caching"""

        if not isinstance(dataset, ZfsDataset):
            raise (Exception("{} is not a ZfsDataset".format(dataset)))

        zpool_name = dataset.name.split("/")[0]

        return self._pools.setdefault(zpool_name, ZfsPool(self, zpool_name))

    def get_dataset(self, name: str, force_exists: bool | None = None
                    ) -> ZfsContainer | ZfsBookmark | ZfsSnapshot:
        """get a ZfsDataset() object from name. stores objects internally to enable caching"""

        if name in self._datasets:
            return self._datasets[name]

        if '@' in name:

            self._datasets[name] = ZfsSnapshot(self, name, force_exists=force_exists)
        elif '#' in name:

            self._datasets[name] = ZfsBookmark(self, name, force_exists=force_exists)
        else:

            self._datasets[name] = ZfsContainer(self, name, force_exists=force_exists)

        return self._datasets[name]

    def get_container(self, name: str, force_exists: bool | None = None) -> ZfsContainer:
        """get a ZfsContainer from name, asserting the name contains no @ or #."""
        dataset = self.get_dataset(name, force_exists=force_exists)
        assert isinstance(dataset, ZfsContainer)
        return dataset

    def get_snapshot(self, name: str, force_exists: bool | None = None) -> ZfsSnapshot:
        """get a ZfsSnapshot from name, asserting the name contains @."""
        dataset = self.get_dataset(name, force_exists=force_exists)
        assert isinstance(dataset, ZfsSnapshot)
        return dataset

    def get_bookmark(self, name: str, force_exists: bool | None = None) -> ZfsBookmark:
        """get a ZfsBookmark from name, asserting the name contains #."""
        dataset = self.get_dataset(name, force_exists=force_exists)
        assert isinstance(dataset, ZfsBookmark)
        return dataset

    def get_datasets(self, names: list[str], force_exists: bool | None = None
                     ) -> list[ZfsContainer | ZfsBookmark | ZfsSnapshot]:
        """get a list of ZfsDataset() object from names. stores objects internally to enable caching"""

        ret = []
        for name in names:
            ret.append(self.get_dataset(name, force_exists))

        return ret

    # def reset_progress(self):
    #     """reset progress output counters"""
    #     self._progress_total_bytes = 0
    #     self._progress_start_time = time.time()

    def parse_zfs_progress(self, line: str, hide_errors: bool, prefix: str) -> None:
        """try to parse progress output of zfs recv -Pv, and don't show it as error to the user """

        # is it progress output?
        progress_fields = line.rstrip().split("\t")

        if (line.find("nvlist version") == 0 or
                line.find("resume token contents") == 0 or
                len(progress_fields) != 1 or
                line.find("skipping ") == 0 or
                re.match("send from .*estimated size is ", line)):

            # always output for debugging offcourse
            self.debug(prefix + line.rstrip())

            # actual useful info
            if len(progress_fields) >= 3:
                if progress_fields[0] == 'full' or progress_fields[0] == 'size':
                    # Reset the total bytes and start the timer again (otherwise the MB/s
                    # counter gets confused)
                    self._progress_total_bytes = int(progress_fields[2])
                    self._progress_start_time = time.time()
                elif progress_fields[0] == 'incremental':
                    # Reset the total bytes and start the timer again (otherwise the MB/s
                    # counter gets confused)
                    self._progress_total_bytes = int(progress_fields[3])
                    self._progress_start_time = time.time()
                elif progress_fields[1].isnumeric():
                    bytes_ = int(progress_fields[1])
                    elapsed = time.time() - self._progress_start_time
                    if self._progress_total_bytes and elapsed > 0 and bytes_ > 0:
                        percentage = min(100, int(bytes_ * 100 / self._progress_total_bytes))
                        speed = int(bytes_ / elapsed / (1024 * 1024))
                        bytes_left = self._progress_total_bytes - bytes_
                        minutes_left = int(bytes_left / (bytes_ / elapsed) / 60)

                        self.logger.progress(
                            "Transfering {}% {}MB/s (total {}MB, {} minutes left)".format(percentage, speed, int(
                                self._progress_total_bytes / (1024 * 1024)), minutes_left))

            return

        # still do the normal stderr output handling
        if hide_errors:
            self.debug(prefix + line.rstrip())
        else:
            self.error(prefix + line.rstrip())

    # def _parse_stderr_pipe(self, line, hide_errors):
    #     self.parse_zfs_progress(line, hide_errors, "STDERR|> ")

    def _parse_stderr(self, line: str, hide_errors: bool) -> None:
        self.parse_zfs_progress(line, hide_errors, "STDERR > ")

    def verbose(self, txt: str) -> None:
        self.logger.verbose("{} {}".format(self.description, txt))

    def error(self, txt: str) -> None:
        self.logger.error("{} {}".format(self.description, txt))

    def warning(self, txt: str) -> None:
        self.logger.warning("{} {}".format(self.description, txt))

    def debug(self, txt: str) -> None:
        self.logger.debug("{} {}".format(self.description, txt))

    def consistent_snapshot(self, datasets: list[ZfsContainer], snapshot_name: str, min_changed_bytes: int,
                            pre_snapshot_cmds: list[str] = [], post_snapshot_cmds: list[str] = [],
                            set_snapshot_properties: list[str] = []) -> None:
        """create a consistent (atomic) snapshot of specified datasets, per pool. Reuses the snapshots of a pool if they
        already exist, for example because a previous run to a different target made them."""

        datasets_per_pool: dict[str, list[ZfsContainer]] = {}
        for dataset in datasets:
            datasets_per_pool.setdefault(self.get_pool(dataset).name, []).append(dataset)

        # check all the pools before we change anything
        datasets_to_snapshot_per_pool: dict[str, list[ZfsContainer]] = {}
        for (pool_name, pool_datasets) in datasets_per_pool.items():
            datasets_to_snapshot = self._find_datasets_to_snapshot(pool_datasets, snapshot_name, min_changed_bytes)
            if datasets_to_snapshot:
                datasets_to_snapshot_per_pool[pool_name] = datasets_to_snapshot

        if not datasets_to_snapshot_per_pool:
            self.verbose("No snapshots to create.")
            return

        try:
            for cmd in pre_snapshot_cmds:
                self.verbose("Running pre-snapshot-cmd")
                self.run(cmd=shlex.split(cmd), readonly=False)

            for (pool_name, datasets_to_snapshot) in datasets_to_snapshot_per_pool.items():
                self.verbose("Creating snapshots {} in pool {}".format(snapshot_name, pool_name))
                self._create_atomic_snapshot(datasets_to_snapshot, snapshot_name, set_snapshot_properties)

        finally:
            for cmd in post_snapshot_cmds:
                self.verbose("Running post-snapshot-cmd")
                try:
                    self.run(cmd=shlex.split(cmd), readonly=False)
                except Exception as e:
                    pass

    def _find_datasets_to_snapshot(self, pool_datasets: list[ZfsContainer], snapshot_name: str,
                                   min_changed_bytes: int) -> list[ZfsContainer]:
        """Returns the changed datasets that don't have this snapshot yet. Raises an exception if there are any, while the
        pool already has snapshots with the same time.

        :param pool_datasets: all the selected datasets of one pool
        """
        tagless_snapshot_name = snapshot_name.split(self.tag_seperator)[0]
        same_time_snapshots: list[ZfsSnapshot] = []
        datasets_to_snapshot: list[ZfsContainer] = []

        #find any snapshots already existing for this time, and figure out new snapshots we should create
        for dataset in pool_datasets:
            same_time_snapshot = dataset.find_snapshot(tagless_snapshot_name)
            if same_time_snapshot is not None:
                same_time_snapshots.append(same_time_snapshot)
                if same_time_snapshot.suffix == snapshot_name:
                    dataset.verbose("Reusing existing snapshot {}".format(snapshot_name))
                    continue

            if dataset.is_changed_ours(min_changed_bytes):
                datasets_to_snapshot.append(dataset)
            else:
                dataset.verbose("No changes since {}".format(dataset.our_snapshots[-1].suffix))

        #if we both want to make new snapshots, and there are already snapshots for this time, refuse
        if same_time_snapshots and datasets_to_snapshot:
            raise Exception("Cannot create snapshot {}@{}: {} already has the same time. Try again later.".format(
                datasets_to_snapshot[0], snapshot_name, same_time_snapshots[0]))

        return datasets_to_snapshot

    def _create_atomic_snapshot(self, pool_datasets: list[ZfsContainer], snapshot_name: str,
                                set_snapshot_properties: list[str]) -> None:
        """Snapshot all these datasets in one zfs command. They have to be in the same pool."""
        cmd = ["zfs", "snapshot"]
        for snapshot_property in set_snapshot_properties:
            cmd += ["-o", snapshot_property]
        cmd += [dataset.name + "@" + snapshot_name for dataset in pool_datasets]
        self.run(cmd, readonly=False)

        #cache all created snapshots
        for dataset in pool_datasets:
            snapshot = self.get_snapshot(dataset.name + "@" + snapshot_name, force_exists=True)
            if self.readonly:
                snapshot.simulate_properties()
            dataset.cache_snapshot_bookmark(snapshot)

    def selected_datasets(self, property_name: str, exclude_paths: list[str], exclude_unchanged: int
                          ) -> tuple[list[ZfsContainer], list[ZfsContainer]]:
        """determine filesystems that should be backed up by looking at the special autobackup-property, systemwide

           returns: ( list of selected ZfsContainer, list of excluded ZfsContainer)
        """

        self.debug("Getting selected datasets")

        # get all source filesystems that have the backup property
        lines = cast("list[list[str]]", self.run(tab_split=True, readonly=True, cmd=[
            "zfs", "get", "-t", "volume,filesystem", "-o", "name,value,source", "-H",
            property_name
        ]))

        # The returnlist of selected ZfsContainer's:
        selected_filesystems = []
        excluded_filesystems = []

        # list of sources, used to resolve inherited sources
        sources: dict[str, str] = {}

        for line in lines:
            (name, value, raw_source) = line
            dataset = self.get_container(name, force_exists=True)

            # "resolve" inherited sources
            sources[name] = raw_source
            if raw_source.find("inherited from ") == 0:
                inherited = True
                inherited_from = re.sub("^inherited from ", "", raw_source)
                source = sources[inherited_from]
            else:
                inherited = False
                source = raw_source

            # determine it
            selected = dataset.is_selected(value=value, source=source, inherited=inherited,
                                           exclude_paths=exclude_paths, exclude_unchanged=exclude_unchanged)

            if selected == True:
                selected_filesystems.append(dataset)
            elif selected == False:
                excluded_filesystems.append(dataset)
            # returns None when no property is set.

        return (selected_filesystems, excluded_filesystems)

    def get_resume_snapshot(self, target_resume_token: str) -> ZfsSnapshot | None:
        """returns snapshot that will be resumed by this resume token (run this
        on source node with target-token)
        """
        # use zfs send -n option to determine this
        # NOTE: on smartos stderr, on linux stdout
        # NOTE: zfs returns 255 for an invalid token, just like ssh does if it fails. The cat hides the exit code of zfs.
        (stdout, stderr) = cast("tuple[list[str], list[str]]", self.run(
            ["zfs", "send", "-t", target_resume_token, "-n", "-v", self.PIPE, "cat"],
            readonly=True, return_stderr=True))
        if stdout:
            lines = stdout
        else:
            lines = stderr
        for line in lines:
            matches = re.findall("toname = (.*@.*)", line)
            if matches:
                snapshot = self.get_snapshot(matches[0])
                snapshot.debug("resume token belongs to this snapshot")
                return snapshot

        return None
