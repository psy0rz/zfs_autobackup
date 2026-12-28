from __future__ import annotations

from typing import TYPE_CHECKING, Iterator, Sequence, cast

from .CmdPipe import CmdPipe
from .ExecuteNode import CommandPart, ExecuteError
from .ZfsBookmark import ZfsBookmark
from .ZfsPointInTime import ZfsPointInTime

if TYPE_CHECKING:
    from .ZfsContainer import ZfsContainer


class ZfsSnapshot(ZfsPointInTime):
    """A ZFS snapshot"""

    @property
    def prefix(self) -> str:
        (filesystem, snapshot) = self.name.split("@")
        return filesystem

    @property
    def suffix(self) -> str:
        (filesystem, snapshot_name) = self.name.split("@")
        return snapshot_name

    @property
    def typed_suffix(self) -> str:
        return "@" + self.suffix


    @property
    def is_snapshot_excluded(self) -> bool:
        """true if this is a snapshot and matches the exclude pattern"""
        suffix = self.suffix
        for pattern in self.zfs_node.exclude_snapshot_patterns:
            if pattern.search(suffix) is not None:
                self.debug("Excluded (path matches snapshot exclude pattern)")
                return True
        return False

    def find_snapshot_by_suffix(self, snapshot_bookmarks: Sequence[ZfsSnapshot | ZfsBookmark]
                                ) -> ZfsSnapshot | ZfsBookmark | None:
        """return ZfsSnapshot|ZfsBookmark from the list of snapshot_bookmarks, if it matches our snapshot_name. Otherwise None"""

        for snapshot_bookmark in snapshot_bookmarks:
            if snapshot_bookmark.tagless_suffix == self.tagless_suffix:
                return snapshot_bookmark

        return None

    def send_pipe(self, features: list[str], prev_snapshot: ZfsSnapshot | ZfsBookmark | None,
                  resume_token: str | None, show_progress: bool, raw: bool, send_properties: bool,
                  write_embedded: bool, send_pipes: list[CommandPart], zfs_compressed: bool) -> CmdPipe:
        """returns a pipe with zfs send output for this snapshot

        If prev_snapshot is on a different parent dataset (clone-of-origin case),
        its full name is passed to zfs send -i; otherwise the short @suffix form is used.

        :param resume_token: resume sending from this token. (in that case we don't
                             need to know snapshot names)
        :param send_pipes: output cmd array that will be added to actual zfs send command. (e.g. mbuffer or compression program)
        """
        if (isinstance(prev_snapshot, ZfsBookmark) and not resume_token and (send_properties or show_progress)
                and not self.zfs_node.bookmark_supports_all_send_options):
            # the snapshot itself has no limitations, so use that if it still exists
            bookmarked_snapshot = prev_snapshot.find_bookmarked_snapshot()
            if bookmarked_snapshot is not None:
                prev_snapshot = bookmarked_snapshot
            else:
                if send_properties:
                    self.warning("Sending without properties: this version of ZFS can't send them if only the bookmark "
                                 "of the common snapshot exists. (--no-bookmarks keeps the snapshot instead)")
                send_properties = False
                show_progress = False

        # build source command
        cmd: list[CommandPart] = []

        cmd.extend(["zfs", "send", ])

        # all kind of performance options:
        if 'large_blocks' in features and "-L" in self.zfs_node.supported_send_options:
            # large block support (only if recordsize>128k which is seldomly used)
            cmd.append("-L")  # --large-block

        if write_embedded and 'embedded_data' in features and "-e" in self.zfs_node.supported_send_options:
            cmd.append("-e")  # --embed; WRITE_EMBEDDED, more compact stream

        if zfs_compressed and "-c" in self.zfs_node.supported_send_options:
            cmd.append("-c")  # --compressed; use compressed WRITE records

        # raw? (send over encrypted data in its original encrypted form without decrypting)
        if raw:
            cmd.append("--raw")

        # progress output
        if show_progress:
            cmd.append("-v")  # --verbose
            cmd.append("-P")  # --parsable

        # resume a previous send? (don't need more parameters in that case)
        if resume_token:
            cmd.extend(["-t", resume_token])

        else:
            # send properties
            if send_properties:
                cmd.append("-p")  # --props

            # incremental?
            if prev_snapshot:
                if prev_snapshot.prefix != self.prefix:
                    # cross-dataset (clone replicated from its origin snapshot): full path required
                    cmd.extend(["-i", prev_snapshot.name])
                else:
                    cmd.extend(["-i", prev_snapshot.typed_suffix])

            cmd.append(self.name)

        cmd.extend(send_pipes)

        output_pipe = cast("CmdPipe", self.zfs_node.run(cmd, pipe=True, readonly=True))

        return output_pipe

    def recv_pipe(self, pipe: CmdPipe, features: list[str], recv_pipes: list[CommandPart],
                  filter_properties: list[str] | None = None, set_properties: list[str] | None = None,
                  ignore_exit_code: bool = False, force: bool = False) -> None:
        """starts a zfs recv for this snapshot and uses pipe as input

        note: you can it both on a snapshot or filesystem object. The
        resulting zfs command is the same, only our object cache is invalidated
        differently.

        :param recv_pipes: input cmd array that will be prepended to actual zfs recv command. (e.g. mbuffer or decompression program)
        """

        if set_properties is None:
            set_properties = []

        if filter_properties is None:
            filter_properties = []

        # build target command
        cmd: list[CommandPart] = []

        cmd.extend(recv_pipes)

        cmd.extend(["zfs", "recv"])

        # don't let zfs recv mount everything thats received (even with canmount=noauto!)
        cmd.append("-u")

        for property_ in filter_properties:
            cmd.extend(["-x", property_])

        for property_ in set_properties:
            cmd.extend(["-o", property_])

        # verbose output
        cmd.append("-v")

        if force:
            cmd.append("-F")

        if 'extensible_dataset' in features and "-s" in self.zfs_node.supported_recv_options:
            # support resuming
            self.debug("Enabled resume support")
            cmd.append("-s")

        cmd.append(self.prefix)

        if ignore_exit_code:
            valid_exitcodes = []
        else:
            valid_exitcodes = [0]

        # self.zfs_node.reset_progress()
        self.zfs_node.run(cmd, inp=pipe, valid_exitcodes=valid_exitcodes)

        # invalidate cache
        self.invalidate_cache()

        # in test mode we pretend everything was ok and it exists
        if self.zfs_node.readonly:
            self.force_exists = True
            self.simulate_properties()
            self.parent.partial_receive_dataset.force_exists = False

        # check if transfer was really ok (exit codes have been wrong before due to bugs in zfs-utils and some
        # errors should be ignored, thats where the ignore_exitcodes is for.)
        if not self.exists:
            self.error("error during transfer")
            raise (Exception("Target doesn't exist after transfer, something went wrong."))

        # at this point we're sure the actual dataset exists
        self.parent.force_exists = True

    def transfer_snapshot(self, target_snapshot: ZfsSnapshot, features: list[str],
                          prev_snapshot: ZfsSnapshot | ZfsBookmark | None, show_progress: bool,
                          filter_properties: list[str] | None, set_properties: list[str] | None,
                          ignore_recv_exit_code: bool, resume_token: str | None, raw: bool, send_properties: bool,
                          write_embedded: bool, send_pipes: list[CommandPart], recv_pipes: list[CommandPart],
                          zfs_compressed: bool, force: bool) -> None:
        """transfer this snapshot to target_snapshot. specify prev_snapshot for
        incremental transfer

        connects a send_pipe() to recv_pipe()
        """

        if set_properties is None:
            set_properties = []
        if filter_properties is None:
            filter_properties = []

        self.debug("Transfer snapshot to {}".format(target_snapshot.prefix))

        if show_progress:
            self.zfs_node.logger.progress("Transferring...")

        # do it
        pipe = self.send_pipe(features=features, show_progress=show_progress, prev_snapshot=prev_snapshot,
                              resume_token=resume_token, raw=raw, send_properties=send_properties,
                              write_embedded=write_embedded, send_pipes=send_pipes, zfs_compressed=zfs_compressed)
        target_snapshot.recv_pipe(pipe, features=features, filter_properties=filter_properties,
                                  set_properties=set_properties, ignore_exit_code=ignore_recv_exit_code,
                                  recv_pipes=recv_pipes, force=force)

    def bookmark(self, tag: str) -> ZfsBookmark | None:
        """Bookmark this snapshot, and return the bookmark. If the bookmark already exist, it returns it. Returns None if
        zfs refuses to make the bookmark, for example because the user has no permission for it. (see zfs allow)"""
        # NOTE: we use the tag to add the target_path GUID, so that we can have multiple bookmarks for the same snapshot, but for different targets.
        # This is to make sure you can send a backup to two locations, without them interfering with eachothers bookmarks.


        bookmark_name = self.prefix + "#" + self.tagless_suffix + self.zfs_node.tag_seperator + tag

        # does this exact bookmark (including tag) already exists?
        existing_bookmark = self.parent.find_exact_bookmark(bookmark_name)
        if existing_bookmark is not None:
            return existing_bookmark

        self.debug("Bookmarking {}".format(bookmark_name))

        cmd = [
            "zfs", "bookmark", self.name, bookmark_name
        ]

        # NOTE: other exit codes are still an exception, for example 255 if the ssh connection fails.
        (_, _, exit_code) = cast("tuple[list[str], list[str], int | None]", self.zfs_node.run(
            cmd=cmd, valid_exitcodes=[0, 1], return_all=True))
        if exit_code == 1:
            return None

        bookmark = self.zfs_node.get_bookmark(bookmark_name, force_exists=True)
        bookmark.bookmarked_snapshot = self
        self.parent.cache_snapshot_bookmark(bookmark)
        return bookmark

    @property
    def holds(self) -> Iterator[str]:

        output = cast("list[list[str]]", self.zfs_node.run(
            ["zfs", "holds", "-H", self.name], valid_exitcodes=[0], tab_split=True, readonly=True))
        return map(lambda fields: fields[1], output)

    def is_hold(self) -> bool:
        """did we hold this snapshot?"""
        return self.zfs_node.hold_name in self.holds

    def hold(self) -> None:
        """hold snapshot"""
        self.debug("holding")
        self.zfs_node.run(["zfs", "hold", self.zfs_node.hold_name, self.name], valid_exitcodes=[0, 1])

    def release(self) -> None:
        """release snapshot"""
        if self.zfs_node.readonly or self.is_hold():
            self.debug("releasing")
            self.zfs_node.run(["zfs", "release", self.zfs_node.hold_name, self.name], valid_exitcodes=[0, 1])


    def rollback(self) -> None:

        self.debug("Rolling back")
        self.zfs_node.run(["zfs", "rollback", self.name])

    def destroy(self, fail_exception: bool = False, deferred: bool = False) -> bool:

        self.verbose("Destroying")
        self.release()
        return super().destroy(fail_exception=fail_exception, deferred=deferred)

    def simulate_destroy_errors(self) -> None:
        # a clone could already be destroyed in this same (simulated) run
        clone_names = [clone_name for clone_name in self.properties.get('clones', '-').split(",")
                       if clone_name not in ('', '-') and self.zfs_node.get_container(clone_name).exists]
        if clone_names:
            self.error("cannot destroy: snapshot has dependent clones: {}".format(", ".join(clone_names)))
            raise ExecuteError("Snapshot has dependent clones")

        # our own hold would already be released. (most snapshots have no holds, so prevent the extra command)
        if self.properties.get('userrefs', '0') not in ('0', '-'):
            other_holds = [hold_name for hold_name in self.holds if hold_name != self.zfs_node.hold_name]
            if other_holds:
                self.error("cannot destroy: it's being held: {}".format(", ".join(other_holds)))
                raise ExecuteError("Snapshot is being held")

    def clone(self, name: str, set_properties: Sequence[str] = ()) -> ZfsContainer:
        """clones this snapshot and returns ZfsContainer of the clone

        :param set_properties: properties for the clone, for example "readonly=on"
        """

        self.debug("Cloning to {}".format(name))

        cmd = ["zfs", "clone"]
        for set_property in set_properties:
            cmd.extend(["-o", set_property])
        cmd.extend([self.name, name])

        self.zfs_node.run(cmd=cmd, valid_exitcodes=[0])

        return self.zfs_node.get_container(name, force_exists=True)

