"""Snapshot-level replication: sync the snapshots of one dataset to a target dataset,
thinning out obsolete snapshots on both sides along the way."""
from __future__ import annotations


from .ExecuteNode import CommandPart
from .ZfsBookmark import ZfsBookmark
from .ZfsContainer import ZfsContainer
from .ZfsNode import ZfsNode
from .ZfsSnapshot import ZfsSnapshot


def _resolve_clone_origin(source_dataset: ZfsContainer, target_node: ZfsNode, target_path: str, strip_path: int,
                          guid_check: bool) -> ZfsSnapshot | None:
    """Return the source-side origin snapshot to use as zfs send -i base for a clone,
    or None if the clone relationship cannot be preserved on the target.
    """

    source_origin_snap = source_dataset.origin
    if source_origin_snap is None:
        return None

    # Reverse-clone topology (after 'zfs promote' of a child): origin lives on a namespace descendant
    # of this dataset. This dataset has to be received before its descendants, so the origin can't be on
    # the target yet and replication can't preserve the relationship.
    origin_parent_path = source_origin_snap.prefix
    if origin_parent_path == source_dataset.name or origin_parent_path.startswith(source_dataset.name + "/"):
        source_dataset.warning(
            "Cannot replicate as clone: origin '{}' lives on a namespace descendant of this dataset. "
            "Falling back to full send.".format(source_origin_snap.name))
        return None

    try:
        target_origin_parent = source_origin_snap.parent.map_to_target_path(target_path, strip_path)
    except Exception as e:
        source_dataset.warning(
            "Cannot replicate as clone: cannot map origin '{}' to target ({}). "
            "Falling back to full send.".format(source_origin_snap.name, str(e)))
        return None

    target_origin_snap = target_node.get_snapshot(target_origin_parent + source_origin_snap.typed_suffix)

    if not target_origin_snap.exists:
        source_dataset.warning(
            "Cannot replicate as clone: origin '{}' not available on target. "
            "Falling back to full send.".format(source_origin_snap.name))
        return None

    if guid_check and not source_origin_snap.guid_matches(target_origin_snap):
        source_dataset.warning(
            "Cannot replicate as clone: origin guid mismatch between source and target. "
            "Falling back to full send.")
        return None

    return source_origin_snap


def _pre_clean(source_dataset: ZfsContainer, target_dataset: ZfsContainer,
               source_common_snapshot: ZfsSnapshot | ZfsBookmark | None, source_obsoletes: list[ZfsSnapshot],
               target_obsoletes: list[ZfsSnapshot], target_transfers: list[ZfsSnapshot]) -> None:
    """cleanup old stuff on source and target before starting snapshot syncing"""

    # on source: delete all obsoletes that are not in target_transfers (except common snapshot, if its not a bookmark)
    for source_snapshot in source_dataset.snapshots:
        if (source_snapshot in source_obsoletes
                and source_common_snapshot != source_snapshot
                and source_snapshot.find_snapshot_by_suffix(target_transfers) is None):
            source_snapshot.destroy()

    # on target: destroy everything thats obsolete, except the common snapshot
    if not target_dataset.exists:
        return

    for target_snapshot in target_dataset.snapshots:
        if (target_snapshot in target_obsoletes
                and (not source_common_snapshot
                     or target_snapshot.tagless_suffix != source_common_snapshot.tagless_suffix)
                and target_snapshot.exists):
            target_snapshot.destroy()


def _handle_incompatible_target(target_dataset: ZfsContainer, incompatible_target_snapshots: list[ZfsSnapshot],
                                incompatible_target_bookmarks: list[ZfsBookmark],
                                destroy_changes: bool, destroy_incompatible_snapshots: bool,
                                destroy_incompatible_datasets: bool, has_common_snapshot: bool,
                                is_resume: bool) -> None:
    """Destroy everything on the target that is in the way of the transfer. Raises an exception that tells the user what
    to do, if the option for that specific level is not specified. (only call this if there is something to transfer)
    """

    if not target_dataset.exists:
        return

    if has_common_snapshot:
        _roll_back_target(target_dataset, incompatible_target_snapshots, incompatible_target_bookmarks,
                          destroy_changes=destroy_changes,
                          destroy_incompatible_snapshots=destroy_incompatible_snapshots)

    elif is_resume and not target_dataset.snapshots:
        # its the partial result of an interrupted transfer, that we are going to resume
        return

    else:
        _clear_target_to_overwrite(target_dataset, incompatible_target_snapshots,
                                   destroy_incompatible_datasets=destroy_incompatible_datasets)


def _roll_back_target(target_dataset: ZfsContainer, incompatible_target_snapshots: list[ZfsSnapshot],
                      incompatible_target_bookmarks: list[ZfsBookmark],
                      destroy_changes: bool, destroy_incompatible_snapshots: bool) -> None:
    """There is a common snapshot: if something is in the way, roll back to the latest snapshot that stays. (the common
    snapshot, or a newer compatible one)"""

    for snapshot in incompatible_target_snapshots:
        snapshot.warning("Incompatible snapshot")

    for bookmark in incompatible_target_bookmarks:
        bookmark.warning("Incompatible bookmark")

    # is there something in the way, and may we destroy it?
    if incompatible_target_snapshots:
        if not destroy_incompatible_snapshots:
            raise Exception("Target has newer snapshots that are not on the source. "
                            "Use --destroy-incompatible-snapshots to destroy them.")
    elif incompatible_target_bookmarks:
        if not destroy_incompatible_snapshots:
            raise Exception("Target was changed after its latest snapshot, and newer bookmarks prevent a rollback. "
                            "Use --destroy-incompatible-snapshots to destroy these bookmarks and changes.")
    elif int(target_dataset.properties['written']) != 0:
        if not destroy_changes:
            raise Exception("Target was changed after its latest snapshot. "
                            "Use --destroy-changes to discard these changes.")
    else:
        return

    if not incompatible_target_snapshots:
        target_dataset.warning("Discarding changes after latest snapshot")

    for snapshot in incompatible_target_snapshots:
        snapshot.destroy(fail_exception=True)

    for bookmark in incompatible_target_bookmarks:
        bookmark.destroy(fail_exception=True)

    # the changes inside the destroyed snapshots are still in the dataset itself
    target_dataset.rollback()


def _clear_target_to_overwrite(target_dataset: ZfsContainer, incompatible_target_snapshots: list[ZfsSnapshot],
                               destroy_incompatible_datasets: bool) -> None:
    """There is no common snapshot, so the whole dataset is incompatible: destroy all its snapshots, so that zfs recv -F
    can overwrite it."""

    for snapshot in incompatible_target_snapshots:
        snapshot.warning("Incompatible snapshot")

    # recv -F always refuses to overwrite a clone. Stop before anything is destroyed, otherwise the user loses the old
    # backup without getting a new one.
    if target_dataset.origin is not None:
        target_dataset.error("Incompatible dataset!")
        raise Exception("Source and target have no common snapshot, and ZFS can't overwrite a clone. (of {}) "
                        "Destroy or rename the target dataset manually to start over.".format(
                            target_dataset.origin))

    if not destroy_incompatible_datasets:
        target_dataset.error("Incompatible dataset!")
        if incompatible_target_snapshots:
            raise Exception("Source and target have no common snapshot. Use --destroy-incompatible-datasets to destroy "
                            "this target dataset and its {} snapshot(s), and start over.".format(
                                len(incompatible_target_snapshots)))
        else:
            raise Exception("Target dataset exists, but has no snapshots. "
                            "Use --destroy-incompatible-datasets to overwrite it.")

    target_dataset.warning("Overwriting incompatible dataset.")

    for snapshot in incompatible_target_snapshots:
        snapshot.destroy(fail_exception=True)


def _validate_resume_token(source_dataset: ZfsContainer, target_dataset: ZfsContainer,
                           start_snapshot: ZfsSnapshot | None) -> str | None:
    """validate and return the resume token, or abort (destroy) the resume state if its no longer valid"""

    if not target_dataset.exists or 'receive_resume_token' not in target_dataset.properties:
        return None

    if start_snapshot is None:
        target_dataset.verbose("Aborting resume, its obsolete.")
        target_dataset.abort_resume()
        return None

    resume_token = target_dataset.properties['receive_resume_token']

    # not valid anymore?
    resume_snapshot = source_dataset.zfs_node.get_resume_snapshot(resume_token)
    if not resume_snapshot or start_snapshot.suffix != resume_snapshot.suffix:
        target_dataset.verbose("Aborting resume, its no longer valid.")
        target_dataset.abort_resume()
        return None

    return resume_token


def _plan_sync(source_dataset: ZfsContainer, target_dataset: ZfsContainer, also_other_snapshots: bool,
               guid_check: bool, raw: bool, bookmark_tag: str, no_clone: bool, target_path: str | None,
               strip_path: int, required_snapshots: set[ZfsSnapshot] | None = None
               ) -> tuple[ZfsSnapshot | ZfsBookmark | None, bool, list[ZfsSnapshot], list[ZfsSnapshot],
                          list[ZfsSnapshot], list[ZfsSnapshot], list[ZfsBookmark]]:
    """Determine at what snapshot to start syncing to target_dataset and what to sync and what to keep.

    Returns:
        tuple: A tuple containing:
            - ZfsSnapshot|ZfsBookmark|None: The source common snapshot. (the clone origin snapshot when is_clone_origin is True)
            - bool: is_clone_origin: the common snapshot is actually the clone origin, which lives on a different dataset.
            - list[ZfsSnapshot]: Our obsolete source snapshots, after transfer is done. (will be thinned asap)
            - list[ZfsSnapshot]: Our obsolete target snapshots, after transfer is done. (will be thinned asap)
            - list[ZfsSnapshot]: Transfer target snapshots. These need to be transferred.
            - list[ZfsSnapshot]: Incompatible target snapshots. Target snapshots that are in the way, after the common snapshot. (need to be destroyed to continue)
            - list[ZfsBookmark]: Incompatible target bookmarks. Target bookmarks that prevent a necessary rollback. (need to be destroyed to continue)
    """

    ### 1: determine common and start snapshot if target already exists:
    if target_dataset.exists:
        target_dataset.debug("Determining start snapshot")
        (source_common_snapshot, target_common_snapshot) = source_dataset.find_common_snapshot(
            target_dataset, guid_check=guid_check, bookmark_tag=bookmark_tag)
        incompatible_target_snapshots = target_dataset.find_incompatible_snapshots(target_common_snapshot, raw)
    else:
        source_common_snapshot = None
        target_common_snapshot = None
        incompatible_target_snapshots = []

    # let thinner decide whats obsolete on source after the transfer is done
    if source_dataset.our_snapshots:
        source_obsoletes = source_dataset.thin_list()[1]
    else:
        source_obsoletes = []

    ### 2: determine possible target snapshots

    # start with snapshots that already exist, minus incompatibles
    if target_dataset.exists:
        possible_target_snapshots = [snapshot for snapshot in target_dataset.snapshots
                                     if snapshot not in incompatible_target_snapshots]
    else:
        possible_target_snapshots = []

    # add all snapshots from the source, starting after the common snapshot if it exists
    if source_common_snapshot is not None:
        source_snapshot = source_dataset.find_next_snapshot(source_common_snapshot)
    elif source_dataset.snapshots:
        source_snapshot = source_dataset.snapshots[0]
    else:
        source_snapshot = None

    while source_snapshot:
        # we want it?
        is_required = required_snapshots is not None and source_snapshot in required_snapshots
        if is_required and not source_snapshot.is_ours and not also_other_snapshots:
            source_snapshot.verbose("Including as clone origin for a selected clone")
        if (also_other_snapshots or source_snapshot.is_ours or is_required) \
                and not source_snapshot.is_snapshot_excluded:
            # create virtual target snapshot
            # NOTE: if the target has an incompatible snapshot with the same name (but another guid), we get that existing
            # one instead. Thats ok: it has to be destroyed before we can transfer anything, so from then on its virtual.
            target_snapshot = target_dataset.zfs_node.get_snapshot(
                target_dataset.name + source_snapshot.typed_suffix, force_exists=False)
            possible_target_snapshots.append(target_snapshot)
        source_snapshot = source_dataset.find_next_snapshot(source_snapshot)

    ### 3: let the thinner decide what it wants by looking at all our possible target snapshots at once.
    # The thinner may only see our own snapshots, otherwise the other ones count for the "keep last N" of the schedule.
    # Always keep our last one. (also if there are newer snapshots that are not ours)
    our_possible_target_snapshots = [snapshot for snapshot in possible_target_snapshots if snapshot.is_ours]
    (our_target_keeps, target_obsoletes) = target_dataset.zfs_node.thin_list(
        our_possible_target_snapshots, keep_snapshots=our_possible_target_snapshots[-1:])

    # snapshots that are not ours are always kept. (this has to stay in the order of the transfer)
    target_keeps = [snapshot for snapshot in possible_target_snapshots
                    if not snapshot.is_ours or snapshot in our_target_keeps]

    # never let _pre_clean destroy incompatible snapshots: only _handle_incompatible_target may do that, since that
    # checks if the user allows it.
    target_obsoletes = [snapshot for snapshot in target_obsoletes
                        if snapshot not in incompatible_target_snapshots]

    ### 4: look at what the thinner wants to keep and create a list of snapshots we still need to transfer
    # (incompatible ones still exist now, but will be destroyed before the transfer starts)
    target_transfers = [target_keep for target_keep in target_keeps
                        if not target_keep.exists or target_keep in incompatible_target_snapshots]

    ### 5: determine which target bookmarks are in the way
    # A bookmark is no problem for zfs recv, it only prevents a rollback to an older snapshot. (without a common snapshot
    # there is no rollback: zfs recv -F overwrites the dataset)
    incompatible_target_bookmarks: list[ZfsBookmark] = []
    if (target_transfers and target_common_snapshot is not None
            and (incompatible_target_snapshots or int(target_dataset.properties['written']) != 0)):
        # we roll back to the latest snapshot that still exists after _pre_clean, which never destroys the common snapshot
        staying_target_snapshots = [snapshot for snapshot in target_dataset.snapshots
                                    if snapshot == target_common_snapshot
                                    or snapshot not in incompatible_target_snapshots + target_obsoletes]
        incompatible_target_bookmarks = target_dataset.find_newer_bookmarks(staying_target_snapshots[-1])

    ### 6: no common snapshot, but the source is a clone? then the origin acts as the common snapshot:
    # the first send becomes an incremental from the origin, so zfs recv reconstructs the clone
    # relationship on the target.
    is_clone_origin = False
    if source_common_snapshot is None and not no_clone and target_transfers:
        source_common_snapshot = _resolve_clone_origin(source_dataset, target_dataset.zfs_node, target_path,
                                                       strip_path, guid_check)
        is_clone_origin = source_common_snapshot is not None

    return (source_common_snapshot, is_clone_origin, source_obsoletes, target_obsoletes, target_transfers,
            incompatible_target_snapshots, incompatible_target_bookmarks)


def _active_properties(source_dataset: ZfsContainer, filter_properties: list[str], set_properties: list[str],
                       property_format: str) -> tuple[list[str], list[str]]:
    """determine the property filter/set lists to use for this transfer"""

    (active_filter_properties, active_set_properties) = source_dataset.get_allowed_properties(filter_properties,
                                                                                              set_properties)

    # always filter properties that start with the property-format prefix (https://github.com/psy0rz/zfs_autobackup/issues/221)
    property_prefix = property_format.split(':')[0]
    for prop in source_dataset.properties:
        if prop.startswith(property_prefix):
            active_filter_properties.append(prop)

    return active_filter_properties, active_set_properties


def _post_transfer_source_cleanup(source_snapshot: ZfsSnapshot, prev_base: ZfsSnapshot | ZfsBookmark | None,
                                  source_obsoletes: list[ZfsSnapshot], holds: bool, use_bookmarks: bool,
                                  bookmark_tag: str) -> ZfsSnapshot | ZfsBookmark:
    """after source_snapshot was transferred: hold or bookmark it as the new common snapshot, and
    release/destroy the previous one if its obsolete. Returns the source-side point-in-time to use
    as base for the next incremental send. (this is source_snapshot itself if it couldn't be bookmarked)
    """

    source_bookmark = None
    if use_bookmarks:
        # bookmark the new common snapshot, so the snapshot itself can be destroyed when obsolete
        source_bookmark = source_snapshot.bookmark(bookmark_tag)
        if source_bookmark is None:
            source_snapshot.warning("Can't make a bookmark, so this snapshot is kept as common snapshot instead. "
                                    "(use --no-bookmarks to never make bookmarks)")

    if source_bookmark is not None:
        if source_snapshot in source_obsoletes:
            source_snapshot.destroy()

        # TODO: make a better is_ours specially for bookmarks, as part of the next refactoring splitting in more classes
        # delete the previous bookmark if its ours (ends in our tag_separator + tag)
        if isinstance(prev_base, ZfsBookmark) and prev_base.name.endswith(
                source_snapshot.zfs_node.tag_seperator + bookmark_tag):
            prev_base.destroy()

    elif holds:
        # not using bookmarks: hold the new common snapshot instead
        source_snapshot.hold()

    # release hold and cleanup the previous common snapshot if its obsolete. (also if we use bookmarks now: the hold can
    # be from a run without bookmarks, or from an older version)
    # A clone origin belongs to another dataset, that can still need its hold.
    if isinstance(prev_base, ZfsSnapshot) and prev_base.prefix == source_snapshot.prefix:
        prev_base.release()
        if prev_base in source_obsoletes:
            prev_base.destroy()

    return source_snapshot if source_bookmark is None else source_bookmark


def sync_snapshots(source_dataset: ZfsContainer,
                   target_dataset: ZfsContainer,
                   features: list[str],
                   show_progress: bool,
                   filter_properties: list[str],
                   set_properties: list[str],
                   ignore_recv_exit_code: bool,
                   holds: bool,
                   decrypt: bool,
                   encrypt: bool,
                   also_other_snapshots: bool,
                   no_send: bool,
                   destroy_changes: bool,
                   destroy_incompatible_snapshots: bool,
                   destroy_incompatible_datasets: bool,
                   send_pipes: list[CommandPart],
                   recv_pipes: list[CommandPart],
                   zfs_compressed: bool,
                   guid_check: bool,
                   use_bookmarks: bool,
                   bookmark_tag: str,
                   property_format: str,
                   no_clone: bool = True,
                   target_path: str | None = None,
                   strip_path: int = 0,
                   required_snapshots: set[ZfsSnapshot] | None = None) -> None:
    """sync source_dataset's snapshots to target_dataset, while also thinning out old snapshots along the way."""

    # determine how to handle encryption during the transfer:
    send_properties = True
    raw = False

    # source dataset encrypted?
    if source_dataset.properties.get('encryption', 'off') != 'off':
        # user wants to send it over decrypted?
        if decrypt:
            # when decrypting, zfs can't send properties
            send_properties = False
        else:
            # keep data encrypted by sending it raw (including properties)
            raw = True

    (source_common_snapshot, is_clone_origin, source_obsoletes, target_obsoletes, target_transfers,
     incompatible_target_snapshots, incompatible_target_bookmarks) = \
        _plan_sync(source_dataset, target_dataset=target_dataset, also_other_snapshots=also_other_snapshots,
                   guid_check=guid_check, raw=raw, bookmark_tag=bookmark_tag,
                   no_clone=no_clone, target_path=target_path, strip_path=strip_path,
                   required_snapshots=required_snapshots)

    source_dataset.zfs_node.logger.progress("Pre-cleaning..")

    # NOTE: we do a pre-clean because we dont want filesystems to fillup when backups keep failing.
    # Also usefull with no_send to still cleanup stuff.
    _pre_clean(
        source_dataset, target_dataset=target_dataset, source_common_snapshot=source_common_snapshot,
        source_obsoletes=source_obsoletes, target_obsoletes=target_obsoletes, target_transfers=target_transfers)

    # nothing to transfer, so we're done for now
    if no_send or len(target_transfers) == 0:
        return

    # check if we can resume
    source_dataset.zfs_node.logger.progress("Verifying resume token...")
    resume_token = _validate_resume_token(source_dataset, target_dataset, target_transfers[0])

    source_dataset.zfs_node.logger.progress("Preparing...")

    # a clone origin is not a real common snapshot of this dataset: it lives on a different
    # target dataset, so it doesnt make existing content of this target dataset compatible.
    has_common_snapshot = source_common_snapshot is not None and not is_clone_origin

    # handle incompatible stuff on target
    _handle_incompatible_target(target_dataset, incompatible_target_snapshots, incompatible_target_bookmarks,
                                destroy_changes=destroy_changes,
                                destroy_incompatible_snapshots=destroy_incompatible_snapshots,
                                destroy_incompatible_datasets=destroy_incompatible_datasets,
                                has_common_snapshot=has_common_snapshot, is_resume=resume_token is not None)

    # zfs can only receive a clone as a new dataset, it can never overwrite an existing one. (not even with recv -F)
    if is_clone_origin and target_dataset.exists and resume_token is None:
        source_dataset.warning("Cannot replicate as clone: target dataset already exists. Falling back to full send.")
        source_common_snapshot = None
        is_clone_origin = False

    # now actually transfer the snapshots
    (active_filter_properties, active_set_properties) = _active_properties(source_dataset, filter_properties,
                                                                           set_properties, property_format)

    # encrypt at target?
    write_embedded = True
    if encrypt and not raw:
        # filter out encryption properties to let encryption on the target take place
        active_filter_properties.extend(["keylocation", "pbkdf2iters", "keyformat", "encryption"])
        write_embedded = False

    # the source-side point-in-time (snapshot, bookmark or clone origin) to use as base for the
    # next incremental send
    incremental_base = source_common_snapshot

    # the target-side counterpart of the common snapshot. (a clone origin has no counterpart here:
    # it lives on the origin's target dataset)
    if is_clone_origin:
        prev_target_snapshot = None
    else:
        prev_target_snapshot = target_dataset.find_snapshot(source_common_snapshot)

    for target_snapshot in target_transfers:

        source_snapshot = source_dataset.find_snapshot(target_snapshot)
        assert source_snapshot is not None

        # tell the user what kind of transfer it is. (a normal incremental has no remarks)
        transfer_remarks = []
        if not has_common_snapshot:
            transfer_remarks.append("new clone" if is_clone_origin else "new")
        if resume_token is not None:
            transfer_remarks.append("resuming")
        source_snapshot.verbose("-> {}{}".format(
            target_dataset, " ({})".format(", ".join(transfer_remarks)) if transfer_remarks else ""))

        # only use recv -F to overwrite a dataset that has nothing to rollback to. In other cases a rollback is
        # enough, and recv -F would also destroy all the target snapshots after the common snapshot.
        source_snapshot.transfer_snapshot(target_snapshot, features=features,
                                          prev_snapshot=incremental_base, show_progress=show_progress,
                                          filter_properties=active_filter_properties,
                                          set_properties=active_set_properties,
                                          ignore_recv_exit_code=ignore_recv_exit_code,
                                          resume_token=resume_token, write_embedded=write_embedded, raw=raw,
                                          send_properties=send_properties, send_pipes=send_pipes,
                                          recv_pipes=recv_pipes, zfs_compressed=zfs_compressed,
                                          force=destroy_incompatible_datasets and not has_common_snapshot)

        # the resume token is only valid for the first transfer
        resume_token = None

        # try to automount it, if its the initial transfer. (also for a clone, although that is an incremental send)
        # in test mode it doesnt actually exist, so dont try to mount it/read properties.
        if not has_common_snapshot and not target_dataset.zfs_node.readonly:
            target_dataset.automount()

        # the snapshot we just transferred
        has_common_snapshot = True

        # hold/release common snapshot on the target.
        if holds:
            target_snapshot.hold()

            if prev_target_snapshot:
                prev_target_snapshot.release()

        # cleanup on the source and determine the base for the next incremental send
        incremental_base = _post_transfer_source_cleanup(source_snapshot, incremental_base, source_obsoletes,
                                                         holds, use_bookmarks, bookmark_tag)

        # bookmarking failed? then dont try it again for the other snapshots of this dataset
        if incremental_base == source_snapshot:
            use_bookmarks = False

        # destroy the previous target snapshot if obsolete (usually this is only the common_snapshot,
        # the rest was already destroyed or will not be send)
        if prev_target_snapshot is not None and prev_target_snapshot in target_obsoletes:
            prev_target_snapshot.destroy()

        prev_target_snapshot = target_snapshot
