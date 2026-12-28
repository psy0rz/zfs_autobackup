"""Test environment for the pytest regression tests: a source pool and a target pool on files in /tmp.

Every environment has unique pool names and a unique backup name, so tests can run in parallel. The backup name has to be
unique as well, because zfs-autobackup looks for its property in all the pools of the machine.

Tests never see those unique names: dataset "data" means "source_<id>/data" on the source, and
"target_<id>/source_<id>/data" on the target. Snapshots of the backup are called by their time: "at" is the number of
seconds since BASE_TIME.
"""
# don't evaluate the annotations, so we can use new syntax on old python versions
from __future__ import annotations

import contextlib
import datetime
import difflib
import fcntl
import io
import os
import re
import shutil
import subprocess
import tempfile
import time
from typing import Any, ContextManager, Iterator, NamedTuple, Union
from unittest import mock

import zfs_autobackup.util
from zfs_autobackup.ExecuteNode import ExecuteNode
from zfs_autobackup.ZfsAutobackup import ZfsAutobackup

BASE_TIME = datetime.datetime(2010, 11, 11)
SNAPSHOT_TIME_FORMAT = "%Y%m%d%H%M%S"

# same lengths as the thinner uses
DAY = 24 * 3600
MONTH = 30 * DAY
YEAR = 365 * DAY

# how tests see a snapshot or bookmark: the time ("at") if our backup made it, otherwise the name
TimeOrName = Union[int, str]

# sparse, so it only uses the space that is really written
POOL_IMAGE_BYTES = 256 * 1024 * 1024

DIRECTORY_PREFIX = "zfs_autobackup_test_"
POOL_LIST_LOCK_PATH = os.path.join(tempfile.gettempdir(), "zfs_autobackup_test.pools.lock")
CLEANUP_LOCK_PATH = os.path.join(tempfile.gettempdir(), "zfs_autobackup_test.cleanup.lock")


def run_command(*command: str) -> str:
    """Run a command (list of arguments) and return its stdout. The exception contains stderr if it fails."""
    return _check_completed_command(subprocess.run(command, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                                                   universal_newlines=True))


def run_shell_command(command: str) -> str:
    """Same, but for a shell command line."""
    return _check_completed_command(subprocess.run(command, shell=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                                                   universal_newlines=True))


def _check_completed_command(completed_command: subprocess.CompletedProcess[str]) -> str:
    if completed_command.returncode != 0:
        raise RuntimeError("Command failed with exit code {}: {}\n{}".format(
            completed_command.returncode, completed_command.args, completed_command.stderr))
    return completed_command.stdout


def write_ssh_config(ssh_config_path: str, *extra_options: str) -> None:
    """Create a ssh config to connect to localhost without questions, and without touching the config of the user."""
    options = ["BatchMode yes", "StrictHostKeyChecking no", "UserKnownHostsFile /dev/null", "LogLevel ERROR",
               *extra_options]
    with open(ssh_config_path, "w") as ssh_config_file:
        ssh_config_file.write("Host *\n" + "".join("    {}\n".format(option) for option in options))


@contextlib.contextmanager
def _locked_file(lock_file_path: str, lock_mode: int) -> Iterator[None]:
    """The lock file is never removed, because another process could be waiting for it."""
    with open(lock_file_path, "a") as lock_file:
        fcntl.flock(lock_file, lock_mode)
        yield  # closing the file releases the lock


def _locked_pool_list(lock_mode: int) -> ContextManager[None]:
    """Lock the list of pools of this machine, for all the test processes.

    zfs-autobackup looks at all the pools. It shows an error if one of them disappears at that moment, so another test
    shouldn't create or destroy pools (LOCK_EX) during a backup (LOCK_SH).
    """
    return _locked_file(POOL_LIST_LOCK_PATH, lock_mode)


class BackupRun(NamedTuple):
    """The result of one run of zfs-autobackup, with or without --test."""
    exit_code: int
    output: str
    changing_commands: list[str]

    def predictable_part(self) -> list[str]:
        """Everything that should be the same with and without --test."""
        output_lines = self.output.splitlines()

        # These are the normal messages and warnings. The titles at the end and the --debug output are different by design.
        messages = [line for line in output_lines if line.startswith("  ") and line.strip()
                    and not line.startswith("  #### ")
                    and "TEST MODE" not in line and "only operated as snapshot tool" not in line]

        # --test can't know the exact error messages of zfs, but it should know that there will be an error
        shows_errors = any(line.startswith("! ") for line in output_lines)

        return ["exit code: {}".format(self.exit_code), "shows errors: {}".format(shows_errors),
                "commands:", *self.changing_commands, "messages:", *messages]


@contextlib.contextmanager
def _recorded_changing_commands() -> Iterator[list[str]]:
    """Record the commands that zfs-autobackup uses to change something. With --test those are the skipped commands."""
    changing_commands: list[str] = []
    original_run = ExecuteNode.run

    def recording_run(node: ExecuteNode, cmd: list[Any], *arguments: Any, **named_arguments: Any) -> Any:
        # a zfs send changes nothing, but it shows what is going to be sent
        is_send = named_arguments.get("pipe", False)
        # --test always releases a hold, without checking if there is one. And it can't know what has to be mounted.
        is_unpredictable = cmd[:2] in (["zfs", "release"], ["zfs", "mount"])
        if (is_send or not named_arguments.get("readonly", False)) and not is_unpredictable:
            changing_commands.append(" ".join("|" if word is ExecuteNode.PIPE else word for word in cmd))
        return original_run(node, cmd, *arguments, **named_arguments)

    with mock.patch.object(ExecuteNode, "run", recording_run):
        yield changing_commands


def why_zfs_is_unusable() -> str | None:
    """Returns the reason why we can't create pools on this machine, or None if we can."""
    if shutil.which("zpool") is None:
        return "This test needs ZFS, but there is no zpool command. Use regression/run_tests_vm instead?"
    if os.geteuid() != 0:
        return "This test needs root, to create ZFS pools."
    return None


class ZfsTestDatasets:
    """The datasets of the test below one path: env.source, env.target or a target of env.create_target()."""

    def __init__(self, env: ZfsTestEnvironment, path: str, dataset_prefix: str) -> None:
        """
        :param path: real name of the pool or dataset that contains everything. For a target this is the TARGET-PATH.
        :param dataset_prefix: real name of the dataset that contains the datasets of the test
        """
        self.env = env
        self.path = path
        self.pool_name = path.split("/")[0]
        self.dataset_prefix = dataset_prefix

    # ---- translate names

    def name(self, dataset: str, at: int | None = None) -> str:
        """Real ZFS name of a dataset, snapshot or bookmark. With at: the snapshot of our backup at that time."""
        real_name = self.dataset_prefix + "/" + dataset
        if at is not None:
            real_name += "@" + self.env.snapshot_suffix(at)
        return real_name

    def _short_name(self, real_name: str) -> str:
        """Reverse of name(). Names of datasets that are not below our prefix are left as they are."""
        if real_name.startswith(self.dataset_prefix + "/"):
            return real_name[len(self.dataset_prefix) + 1:]
        return real_name

    # ---- change things

    def create(self, dataset: str, *zfs_create_options: str) -> None:
        """Create a dataset, and its parents if needed. For example: create("volume", "-V", "10M")"""
        run_command("zfs", "create", "-p", *zfs_create_options, self.name(dataset))

    def snapshot(self, name: str, at: int | None = None) -> None:
        """snapshot("data@base"), or snapshot("data", at=1) for a snapshot that looks like it was made by our backup"""
        run_command("zfs", "snapshot", self.name(name, at))

    def clone(self, snapshot: str, dataset: str) -> None:
        run_command("zfs", "clone", self.name(snapshot), self.name(dataset))

    def destroy(self, name: str, at: int | None = None) -> None:
        run_command("zfs", "destroy", self.name(name, at))

    def write(self, dataset: str, megabytes: int = 1) -> None:
        """Write a file with (incompressible) random data. Replaces the file of the previous write()."""
        with open(self._random_data_path(dataset), "wb") as random_data_file:
            for _ in range(megabytes):
                random_data_file.write(os.urandom(1024 * 1024))

        # otherwise zfs doesn't see it as a change yet
        run_command("zpool", "sync", self.pool_name)

    def _random_data_path(self, dataset: str) -> str:
        mountpoint = self.property(dataset, "mountpoint")
        assert os.path.ismount(mountpoint), "{} is not mounted".format(self.name(dataset))
        return os.path.join(mountpoint, "random_data")

    # ---- look at things

    def has_written_data(self, dataset: str) -> bool:
        """Does the file of write() still exist?"""
        return os.path.exists(self._random_data_path(dataset))

    def property(self, dataset: str, property_name: str, at: int | None = None) -> str:
        """Value of a property of a dataset, or of a snapshot. See name()"""
        return run_command("zfs", "get", "-H", "-p", "-o", "value", property_name,
                           self.name(dataset, at)).rstrip("\n")

    def origin(self, dataset: str) -> str | None:
        """Origin snapshot of a clone, or None if it's not a clone."""
        real_origin = self.property(dataset, "origin")
        return None if real_origin == "-" else self._short_name(real_origin)

    def has_hold(self, dataset: str, at: int) -> bool:
        """Does our backup have a hold on this snapshot?"""
        hold_lines = run_command("zfs", "holds", "-H", self.name(dataset, at)).splitlines()
        return "zfs_autobackup:" + self.env.backup_name in [hold_line.split("\t")[1] for hold_line in hold_lines]

    def datasets(self) -> list[str]:
        """All the datasets of the test. A dataset in an unexpected place is shown with its real name."""
        real_names = run_command("zfs", "list", "-H", "-r", "-o", "name", "-t", "filesystem,volume",
                                 self.path).splitlines()
        return [self._short_name(real_name) for real_name in real_names
                if real_name not in (self.path, self.dataset_prefix)]

    def snapshots(self, dataset: str) -> list[TimeOrName]:
        """Snapshots of a dataset, oldest first: the time for snapshots of our backup, otherwise the name.
        For example: ["base", 0, 1]"""
        return self._list_snapshots("-d", "1", self.name(dataset)).get(dataset, [])

    def all_snapshots(self) -> dict[str, list[TimeOrName]]:
        """Snapshots of all the datasets that have any. For example: {"data": [0, 1]}. A dataset in an unexpected place
        is shown with its real name."""
        return self._list_snapshots("-r", self.path)

    def _list_snapshots(self, *zfs_list_arguments: str) -> dict[str, list[TimeOrName]]:
        snapshots_per_dataset: dict[str, list[TimeOrName]] = {}
        for real_name in run_command("zfs", "list", "-H", "-o", "name", "-t", "snapshot", "-s", "createtxg",
                                     *zfs_list_arguments).splitlines():
            real_dataset_name, suffix = real_name.split("@")
            snapshots_per_dataset.setdefault(self._short_name(real_dataset_name), []).append(
                self.env.time_or_suffix(suffix))
        return snapshots_per_dataset

    def bookmarks(self, dataset: str, target: ZfsTestDatasets | None = None) -> list[TimeOrName]:
        """Bookmarks of a dataset, oldest first: the time for bookmarks that our backup made for this target (default
        env.target), otherwise the name."""
        target_path = (target or self.env.target).path
        our_bookmark_tag = "__" + run_command("zfs", "get", "-H", "-p", "-o", "value", "guid", target_path).strip()
        bookmarks: list[TimeOrName] = []
        for real_name in run_command("zfs", "list", "-H", "-o", "name", "-t", "bookmark", "-s", "createtxg", "-d", "1",
                                     self.name(dataset)).splitlines():
            suffix = real_name.split("#")[1]
            if suffix.endswith(our_bookmark_tag):
                bookmarks.append(self.env.time_or_suffix(suffix[:-len(our_bookmark_tag)]))
            else:
                bookmarks.append(suffix)
        return bookmarks

    def describe(self) -> str:
        """Everything below the path with the real names, to compare or to show to a human."""
        return run_command("zfs", "list", "-r", "-t", "all", "-o", "name,guid,origin,userrefs,receive_resume_token",
                           self.path)


class ZfsTestPool(ZfsTestDatasets):
    """env.source or env.target: a complete pool."""

    def __init__(self, env: ZfsTestEnvironment, pool_name: str, dataset_prefix: str, image_path: str) -> None:
        super().__init__(env, pool_name, dataset_prefix)
        self.image_path = image_path

    def create_pool(self, *zpool_create_options: str) -> None:
        with open(self.image_path, "wb") as image_file:
            image_file.truncate(POOL_IMAGE_BYTES)

        # The altroot (-R) keeps all the mounts inside our own directory. Without a cachefile, the pool doesn't come
        # back after a reboot.
        with _locked_pool_list(fcntl.LOCK_EX):
            run_command("zpool", "create", "-R", self.env.mount_directory, "-o", "cachefile=none",
                        *zpool_create_options, self.pool_name, self.image_path)

    def pool_exists(self) -> bool:
        return self.pool_name in run_command("zpool", "list", "-H", "-o", "name").split()

    def destroy_pool(self) -> None:
        """Destroy the pool if it exists, and only after that remove its image."""
        give_up_time = time.monotonic() + 10
        while self.pool_exists():
            try:
                with _locked_pool_list(fcntl.LOCK_EX):
                    run_command("zpool", "destroy", "-f", self.pool_name)
            except RuntimeError:
                # can be busy for a moment, for example because udev is looking at a new volume
                if time.monotonic() > give_up_time:
                    raise
                self._unmount_last_mounted_first()
                time.sleep(0.2)

        if os.path.exists(self.image_path):
            os.remove(self.image_path)

    def _unmount_last_mounted_first(self) -> None:
        """If a dataset was mounted over its own child, zpool destroy fails because it tries to unmount the child first."""
        for mount_line in reversed(run_command("mount").splitlines()):
            mount_match = re.match(r"^([^/@ ]+)\S* on (\S+) ", mount_line)
            if mount_match and mount_match.group(1) == self.pool_name:
                # if this fails, zpool destroy will fail again as well
                subprocess.run(["umount", mount_match.group(2)], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)

    def recreate(self, *zpool_create_options: str) -> None:
        """Replace this pool by an empty one, created with other options. (e.g. "-d" to disable all features)"""
        self.destroy_pool()
        self.create_pool(*zpool_create_options)


class ZfsTestSourcePool(ZfsTestPool):
    """env.source: the only side where datasets are selected for the backup."""

    def create(self, dataset: str, *zfs_create_options: str, autobackup: str | None = "true") -> None:
        """Create a dataset, and its parents if needed. For example: create("volume", "-V", "10M")

        :param autobackup: value of the autobackup property of our backup: "true", "false", "child" or "parent". Use
                           None to not set it, so it's inherited from the parent. (the created parents never get it)
        """
        super().create(dataset, *self._autobackup_property_options(autobackup), *zfs_create_options)

    def clone(self, snapshot: str, dataset: str, autobackup: str | None = "true") -> None:
        """Create a clone of a snapshot. See create() for autobackup."""
        run_command("zfs", "clone", *self._autobackup_property_options(autobackup), self.name(snapshot),
                    self.name(dataset))

    def set_autobackup(self, dataset: str, autobackup: str | None) -> None:
        """Change the autobackup property of an existing dataset. See create() for the values, None removes it."""
        property_name = "autobackup:" + self.env.backup_name
        if autobackup is None:
            run_command("zfs", "inherit", property_name, self.name(dataset))
        else:
            run_command("zfs", "set", property_name + "=" + autobackup, self.name(dataset))

    def _autobackup_property_options(self, autobackup: str | None) -> list[str]:
        if autobackup is None:
            return []
        return ["-o", "autobackup:{}={}".format(self.env.backup_name, autobackup)]


class ZfsTestEnvironment:
    """The "env" fixture: a source pool, a target pool, and a backup from one to the other."""

    def __init__(self, environment_id: str | None = None) -> None:
        """
        :param environment_id: only used to clean up an existing environment. Default is a new one.
        """
        if environment_id is None:
            environment_id = self._create_environment_directory()

        self.backup_name = "test_" + environment_id
        self.directory = os.path.join(tempfile.gettempdir(), DIRECTORY_PREFIX + environment_id)
        self.mount_directory = os.path.join(self.directory, "mnt")
        self.ssh_config_path = os.path.join(self.directory, "ssh_config")

        source_pool_name = "source_" + environment_id
        target_pool_name = "target_" + environment_id
        self.source = ZfsTestSourcePool(self, source_pool_name, source_pool_name,
                                        os.path.join(self.directory, "source.img"))
        self.target = ZfsTestPool(self, target_pool_name, target_pool_name + "/" + source_pool_name,
                                  os.path.join(self.directory, "target.img"))

    @staticmethod
    def _create_environment_directory() -> str:
        """Claim a unique id by creating its directory. The id contains our pid, to be able to recognise stale ones."""
        environment_number = 1
        while True:
            environment_id = "{}x{}".format(os.getpid(), environment_number)
            try:
                os.mkdir(os.path.join(tempfile.gettempdir(), DIRECTORY_PREFIX + environment_id), 0o700)
                return environment_id
            except FileExistsError:
                environment_number += 1

    def setup(self) -> None:
        os.mkdir(self.mount_directory)
        write_ssh_config(self.ssh_config_path,
                         "ControlMaster auto",
                         "ControlPersist 60",
                         "ControlPath {}/ssh-%C".format(self.directory))
        self.source.create_pool()
        self.target.create_pool()

    def teardown(self) -> None:
        """Remove everything. Also works if the environment is incomplete."""
        self._stop_ssh_master_connections()
        self.source.destroy_pool()
        self.target.destroy_pool()
        shutil.rmtree(self.directory)

    def _stop_ssh_master_connections(self) -> None:
        for file_name in os.listdir(self.directory):
            if file_name.startswith("ssh-"):
                # its no problem if its already gone
                subprocess.run(["ssh", "-F", self.ssh_config_path, "-o",
                                "ControlPath=" + os.path.join(self.directory, file_name), "-O", "exit", "localhost"],
                               stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)

    # ---- translate times

    def snapshot_suffix(self, at: int) -> str:
        """Name of the snapshot that our backup makes at this time."""
        snapshot_time = BASE_TIME + datetime.timedelta(seconds=at)
        return self.backup_name + "-" + snapshot_time.strftime(SNAPSHOT_TIME_FORMAT)

    def time_or_suffix(self, suffix: str) -> TimeOrName:
        """Reverse of snapshot_suffix(). Returns suffix as is, if its not exactly a name of our backup."""
        time_string = suffix[len(self.backup_name) + 1:]
        if suffix.startswith(self.backup_name + "-") and re.match("^[0-9]{14}$", time_string):
            snapshot_time = datetime.datetime.strptime(time_string, SNAPSHOT_TIME_FORMAT)
            return int((snapshot_time - BASE_TIME).total_seconds())
        return suffix

    # ---- steps for the tests

    def create_target(self, dataset: str, *zfs_create_options: str) -> ZfsTestDatasets:
        """Create a dataset in the target pool to use as an extra target path, see the target option of backup()."""
        target_path = self.target.pool_name + "/" + dataset
        run_command("zfs", "create", *zfs_create_options, target_path)
        return ZfsTestDatasets(self, target_path, target_path + "/" + self.source.pool_name)

    def backup(self, *options: str, at: int, fails: bool = False, send: bool = True,
               target: ZfsTestDatasets | None = None, predictable: bool = True) -> str:
        """Run zfs-autobackup from source to target, and check if it succeeds.

        Before that, it does the same run with --test. That should change nothing, and predict exactly what the real run
        does. (see BackupRun.predictable_part)

        :param at: current time during the run
        :param fails: the run should fail instead
        :param send: False to specify no target path, so it only makes and thins snapshots
        :param target: send to this target of create_target(), instead of env.target
        :param predictable: False to skip the run with --test, if it's impossible to predict what the real run does
        :return: output of the real run (stdout and stderr)
        """
        __tracebackhide__ = True

        arguments = list(options)
        if send:
            arguments.insert(0, (target or self.target).path)

        test_run = self._run_test_mode(arguments, at) if predictable else None
        real_run = self._run_zfs_autobackup(arguments, at)

        if fails:
            assert real_run.exit_code != 0, "The backup at={} should have failed".format(at)
        else:
            assert real_run.exit_code == 0, "The backup at={} failed with exit code {}".format(at, real_run.exit_code)

        if test_run is not None:
            wrong_predictions = "\n".join(difflib.unified_diff(
                test_run.predictable_part(), real_run.predictable_part(), "--test", "real run", n=0, lineterm=""))
            assert not wrong_predictions, "--test predicted something else at={}:\n{}".format(at, wrong_predictions)

        return real_run.output

    def _run_test_mode(self, arguments: list[str], at: int) -> BackupRun:
        """Run zfs-autobackup with --test, and check that it changes nothing."""
        __tracebackhide__ = True

        state_before = self.describe()
        test_run = self._run_zfs_autobackup([*arguments, "--test"], at)
        assert self.describe() == state_before, "--test changed something"
        return test_run

    def _run_zfs_autobackup(self, arguments: list[str], at: int) -> BackupRun:
        # older python versions (like 3.10) don't accept options between the backup name and the target path
        all_arguments = ["--verbose", "--no-progress", "--ssh-config=" + self.ssh_config_path, self.backup_name,
                         *arguments]
        current_time = BASE_TIME + datetime.timedelta(seconds=at)
        output_buffer = io.StringIO()
        try:
            with contextlib.redirect_stdout(output_buffer), contextlib.redirect_stderr(output_buffer):
                with mock.patch.object(zfs_autobackup.util, "datetime_now_mock", current_time):
                    with _locked_pool_list(fcntl.LOCK_SH), _recorded_changing_commands() as changing_commands:
                        exit_code = ZfsAutobackup(all_arguments).run()
        finally:
            # pytest shows this if the test fails
            print("######## backup {} at={}".format(" ".join(arguments), at))
            print(output_buffer.getvalue())

        return BackupRun(exit_code, output_buffer.getvalue(), changing_commands)

    def leave_partial_receive(self, dataset: str, at: int, target: ZfsTestDatasets | None = None) -> None:
        """Make a snapshot with new data, and interrupt its transfer. This leaves a resume token on the target.

        Sends it in the same way as the backup: as an incremental or a clone if possible, and otherwise as a full send
        that overwrites the target dataset if it exists.
        """
        target = target or self.target
        self.source.write(dataset, megabytes=20)
        self.source.snapshot(dataset, at=at)

        send_command = "zfs send"
        receive_command = "zfs recv -s -u"
        if dataset not in target.datasets():
            run_command("zfs", "create", "-p", target.name(dataset).rpartition("/")[0])
            origin = self.source.origin(dataset)
            if origin is not None:
                send_command += " -i " + self.source.name(origin)
        elif target.snapshots(dataset):
            last_backup_time = max(snapshot for snapshot in target.snapshots(dataset) if isinstance(snapshot, int))
            send_command += " -i " + self.source.name(dataset, at=last_backup_time)
        else:
            receive_command += " -F"

        run_shell_command("{} {} | head -c 9000000 | {} {} || true".format(
            send_command, self.source.name(dataset, at=at), receive_command, target.name(dataset)))

        assert target.property(dataset, "receive_resume_token") != "-", "There is no resume token"

    def shell(self, command: str) -> str:
        """For special cases. Use name() of source and target to get the real names."""
        return run_shell_command(command)

    def write_command_wrapper(self, command_name: str, script: str) -> str:
        """Make a shell script with the name of an existing command, to simulate errors of that command.

        :param script: can use "$REAL_COMMAND" to run the existing command
        :return: the directory of the wrapper, to put in the PATH
        """
        wrapper_directory = os.path.join(self.directory, "bin")
        os.makedirs(wrapper_directory, exist_ok=True)
        wrapper_path = os.path.join(wrapper_directory, command_name)
        with open(wrapper_path, "w") as wrapper_file:
            wrapper_file.write("#!/bin/sh\nREAL_COMMAND={}\n{}".format(shutil.which(command_name), script))
        os.chmod(wrapper_path, 0o755)
        return wrapper_directory

    def describe(self) -> str:
        return self.source.describe() + "\n" + self.target.describe()


def remove_stale_environments() -> None:
    """Remove the environments of processes that don't exist anymore. (because they were killed for example)"""
    # another test run could be starting at the same time
    with _locked_file(CLEANUP_LOCK_PATH, fcntl.LOCK_EX):
        for directory_name in os.listdir(tempfile.gettempdir()):
            directory_match = re.match("^" + DIRECTORY_PREFIX + "(([0-9]+)x[0-9]+)$", directory_name)
            if directory_match and not _process_exists(int(directory_match.group(2))):
                ZfsTestEnvironment(environment_id=directory_match.group(1)).teardown()


def _process_exists(pid: int) -> bool:
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        pass
    return True
