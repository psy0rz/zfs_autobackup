# python 2 compatibility
from __future__ import print_function
import re
import shlex

import time

from .ExecuteNode import ExecuteNode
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
    def __init__(self, logger, utc, snapshot_time_format, hold_name, ssh_config, ssh_to,
                 readonly,
                 description,
                 debug_output, thinner, exclude_snapshot_patterns, tag_seperator):

        self.utc = utc
        self.snapshot_time_format = snapshot_time_format
        self.tag_seperator = tag_seperator
        self.hold_name = hold_name

        self.description = description

        self.logger = logger

        self._supported_send_options = None
        self._supported_recv_options = None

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
        self._pools = {}  # type: dict[str, ZfsPool]
        self._datasets = {}  # type: dict[str, ZfsContainer | ZfsBookmark | ZfsSnapshot]

        self._progress_total_bytes = 0
        self._progress_start_time = time.time()

        ExecuteNode.__init__(self, ssh_config=ssh_config, ssh_to=ssh_to, readonly=readonly, debug_output=debug_output)

    def thin_list(self, snapshots, keep_snapshots):
        """Returns a list of snapshots to keep and remove, according to current time and thinner settings.

        :return: ( keeps, removes )
        :type snapshots: list[ZfsSnapshot]
        :type keep_snapshots: list[ZfsSnapshot]
        :rtype: ( list[ZfsSnapshot], list[ZfsSnapshot] )
        """
        # NOTE: if thinning is disabled with --no-thinning, self._thinner will be none.
        if self._thinner is not None:

            return self._thinner.thin(snapshots, keep_snapshots, datetime_now(self.utc).timestamp())
        else:
            # keep everything: _plan_sync only transfers snapshots that are in this list
            return (snapshots, [])

    @property
    def supported_send_options(self):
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
    def supported_recv_options(self):
        """list of supported options"""
        # not every zfs implementation supports them all

        if self._supported_recv_options is None:
            supported_options = []
            for option in ["-s"]:
                if self.valid_command(["zfs", "recv", option, "zfs_autobackup_option_test"]):
                    supported_options.append(option)
            self._supported_recv_options = supported_options

        return self._supported_recv_options

    def valid_command(self, cmd):
        """test if a specified zfs options are valid exit code. use this to determine support options"""

        try:
            (_, error_lines, exit_code) = self.run(cmd, hide_errors=True, valid_exitcodes=[0, 1, 255],
                                                   return_all=True)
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

    def get_pool(self, dataset):
        """get a ZfsPool() object from dataset. stores objects internally to enable caching"""

        if not isinstance(dataset, ZfsDataset):
            raise (Exception("{} is not a ZfsDataset".format(dataset)))

        zpool_name = dataset.name.split("/")[0]

        return self._pools.setdefault(zpool_name, ZfsPool(self, zpool_name))

    def get_dataset(self, name, force_exists=None):
        """get a ZfsDataset() object from name. stores objects internally to enable caching
        :type name: str
        :rtype: ZfsContainer | ZfsBookmark | ZfsSnapshot
        """

        if name in self._datasets:
            return self._datasets[name]

        if '@' in name:

            self._datasets[name] = ZfsSnapshot(self, name, force_exists=force_exists)
        elif '#' in name:

            self._datasets[name] = ZfsBookmark(self, name, force_exists=force_exists)
        else:

            self._datasets[name] = ZfsContainer(self, name, force_exists=force_exists)

        return self._datasets[name]

    def get_container(self, name, force_exists=None):
        """get a ZfsContainer from name, asserting the name contains no @ or #.
        :type name: str
        :rtype: ZfsContainer
        """
        dataset = self.get_dataset(name, force_exists=force_exists)
        assert isinstance(dataset, ZfsContainer)
        return dataset

    def get_snapshot(self, name, force_exists=None):
        """get a ZfsSnapshot from name, asserting the name contains @.
        :type name: str
        :rtype: ZfsSnapshot
        """
        dataset = self.get_dataset(name, force_exists=force_exists)
        assert isinstance(dataset, ZfsSnapshot)
        return dataset

    def get_bookmark(self, name, force_exists=None):
        """get a ZfsBookmark from name, asserting the name contains #.
        :type name: str
        :rtype: ZfsBookmark
        """
        dataset = self.get_dataset(name, force_exists=force_exists)
        assert isinstance(dataset, ZfsBookmark)
        return dataset

    def get_datasets(self, names, force_exists=None):
        """get a list of ZfsDataset() object from names. stores objects internally to enable caching
        :rtype: list[ZfsContainer | ZfsBookmark | ZfsSnapshot]

        """

        ret = []
        for name in names:
            ret.append(self.get_dataset(name, force_exists))

        return ret

    # def reset_progress(self):
    #     """reset progress output counters"""
    #     self._progress_total_bytes = 0
    #     self._progress_start_time = time.time()

    def parse_zfs_progress(self, line, hide_errors, prefix):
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

    def _parse_stderr(self, line, hide_errors):
        self.parse_zfs_progress(line, hide_errors, "STDERR > ")

    def verbose(self, txt):
        self.logger.verbose("{} {}".format(self.description, txt))

    def error(self, txt):
        self.logger.error("{} {}".format(self.description, txt))

    def warning(self, txt):
        self.logger.warning("{} {}".format(self.description, txt))

    def debug(self, txt):
        self.logger.debug("{} {}".format(self.description, txt))

    def consistent_snapshot(self, datasets, snapshot_name, min_changed_bytes, pre_snapshot_cmds=[],
                            post_snapshot_cmds=[], set_snapshot_properties=[]):
        """create a consistent (atomic) snapshot of specified datasets, per pool.
        Args:
            :type datasets: list[ZfsContainer]
        """

        pools = {}  # type: dict[str, list[tuple[ZfsContainer, ZfsSnapshot]]]
        existing_names = []  # type: list[str]
        to_create = []  # type: list[tuple[ZfsContainer, str]]

        # collect snapshots that we want to make
        # self.debug(datasets)
        for dataset in datasets:
            if not dataset.is_changed_ours(min_changed_bytes):
                dataset.verbose("No changes since {}".format(dataset.our_snapshots[-1].suffix))
                continue

            full_name = dataset.name + "@" + snapshot_name
            if any(s.name == full_name for s in dataset.snapshots):
                existing_names.append(full_name)
            else:
                to_create.append((dataset, full_name))

        if existing_names and to_create:
            missing_names = [name for _, name in to_create]
            raise Exception(
                "Snapshot {} already exists for some datasets ({}) but not others ({}); "
                "refusing to create inconsistent partial snapshots.".format(
                    snapshot_name, ", ".join(existing_names), ", ".join(missing_names)
                )
            )

        if existing_names:
            self.verbose("Snapshots {} already exist: skipping snapshotting.".format(snapshot_name))
            return

        if not to_create:
            self.verbose("No changes anywhere: not creating snapshots.")
            return

        for dataset, full_name in to_create:
            # force_exist, since we're making it
            snapshot = self.get_snapshot(full_name, force_exists=True)

            if self.readonly:
                snapshot.simulate_properties()

            pool = dataset.split_path()[0]
            if pool not in pools:
                pools[pool] = []

            pools[pool].append((dataset, snapshot))

        try:
            for cmd in pre_snapshot_cmds:
                self.verbose("Running pre-snapshot-cmd")
                self.run(cmd=shlex.split(cmd), readonly=False)

            # create consistent snapshot per pool
            for (pool_name, pool_entries) in pools.items():
                cmd = ["zfs", "snapshot"]
                for snapshot_property in set_snapshot_properties:
                    cmd += ['-o', snapshot_property]

                cmd.extend(map(lambda entry: entry[1].name, pool_entries))

                self.verbose("Creating snapshots {} in pool {}".format(snapshot_name, pool_name))
                self.run(cmd, readonly=False)

                for (dataset, snapshot) in pool_entries:
                    dataset.cache_snapshot_bookmark(snapshot, force=self.readonly)

        finally:
            for cmd in post_snapshot_cmds:
                self.verbose("Running post-snapshot-cmd")
                try:
                    self.run(cmd=shlex.split(cmd), readonly=False)
                except Exception as e:
                    pass

    def selected_datasets(self, property_name, exclude_paths, exclude_unchanged):
        """determine filesystems that should be backed up by looking at the special autobackup-property, systemwide

           returns: ( list of selected ZfsContainer, list of excluded ZfsContainer)
        """

        self.debug("Getting selected datasets")

        # get all source filesystems that have the backup property
        lines = self.run(tab_split=True, readonly=True, cmd=[
            "zfs", "get", "-t", "volume,filesystem", "-o", "name,value,source", "-H",
            property_name
        ])

        # The returnlist of selected ZfsContainer's:
        selected_filesystems = []
        excluded_filesystems = []

        # list of sources, used to resolve inherited sources
        sources = {}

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

    def get_resume_snapshot(self, target_resume_token):
        """returns snapshot that will be resumed by this resume token (run this
        on source node with target-token)

        Args:
            :type target_resume_token: str
            :rtype: ZfsSnapshot|None
        """
        # use zfs send -n option to determine this
        # NOTE: on smartos stderr, on linux stdout
        (stdout, stderr) = self.run(["zfs", "send", "-t", target_resume_token, "-n", "-v"], valid_exitcodes=[0, 255],
                                    readonly=True, return_stderr=True)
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
