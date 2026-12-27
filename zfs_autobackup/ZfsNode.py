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

        try:
            (_, error_lines, exit_code) = cast("tuple[list[str], list[str], int | None]", self.run(
                cmd, hide_errors=True, valid_exitcodes=[0, 1, 255], return_all=True))
        except ExecuteError:
            return False

        if exit_code == 255:
            if self.is_local():
                return False

            # ssh exits with 255 when the connection fails: the command never ran, so we dont know if the option
            # is supported. Reporting it as unsupported would silently drop it for the rest of the run, for example
            # zfs recv -s, after which an interrupted transfer cant be resumed and everything it received is lost.
            raise (ExecuteError("SSH failed while testing for supported options: {}".format("; ".join(error_lines))))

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
        """create a consistent (atomic) snapshot of specified datasets, per pool."""

        pools: dict[str, list[ZfsSnapshot]] = {}
        already_existing_snapshots: list[ZfsSnapshot] = []

        # collect snapshots that we want to make, per pool
        # self.debug(datasets)
        for dataset in datasets:
            if not dataset.is_changed_ours(min_changed_bytes):
                dataset.verbose("No changes since {}".format(dataset.our_snapshots[-1].suffix))
                continue

            # force_exist, since we're making it
            snapshot = self.get_snapshot(dataset.name + "@" + snapshot_name, force_exists=True)

            if self.readonly:
                if snapshot in dataset.snapshots:
                    already_existing_snapshots.append(snapshot)
                snapshot.simulate_properties()

            pool = dataset.split_path()[0]
            if pool not in pools:
                pools[pool] = []

            pools[pool].append(snapshot)

            dataset.cache_snapshot_bookmark(snapshot, force=self.readonly)

        if not pools:
            self.verbose("No changes anywhere: not creating snapshots.")
            return

        try:
            for cmd in pre_snapshot_cmds:
                self.verbose("Running pre-snapshot-cmd")
                self.run(cmd=shlex.split(cmd), readonly=False)

            # create consistent snapshot per pool
            for (pool_name, snapshots) in pools.items():
                cmd = ["zfs", "snapshot"]
                for snapshot_property in set_snapshot_properties:
                    cmd += ['-o', snapshot_property]

                cmd.extend(map(lambda snapshot_: snapshot_.name, snapshots))

                self.verbose("Creating snapshots {} in pool {}".format(snapshot_name, pool_name))
                self.run(cmd, readonly=False)

                # nothing was really created in test mode, so show the error that zfs would have given
                for snapshot in snapshots:
                    if snapshot in already_existing_snapshots:
                        raise ExecuteError("Cannot create snapshot {}: it already exists".format(snapshot))

        finally:
            for cmd in post_snapshot_cmds:
                self.verbose("Running post-snapshot-cmd")
                try:
                    self.run(cmd=shlex.split(cmd), readonly=False)
                except Exception as e:
                    pass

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
        (stdout, stderr) = cast("tuple[list[str], list[str]]", self.run(
            ["zfs", "send", "-t", target_resume_token, "-n", "-v"], valid_exitcodes=[0, 255],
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
