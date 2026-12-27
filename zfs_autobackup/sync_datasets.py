"""Dataset-level replication: sync a selection of source datasets to a target node,
and thin or destroy target datasets that are missing on the source."""

from .ThinnerRule import ThinnerRule
from .ZfsContainer import ZfsContainer
from .sync_snapshots import sync_snapshots
from .util import datetime_now


def _missing_datasets(target_dataset, used_target_datasets):
    """list the datasets under target_dataset that are not used as a backup target (anymore)

    :type target_dataset: ZfsContainer
    :type used_target_datasets: list[ZfsContainer]
    :rtype: list[ZfsContainer]
    """

    return [dataset for dataset in target_dataset.recursive_datasets if dataset not in used_target_datasets]


def thin_missing_targets(logger, target_dataset, used_target_datasets):
    """thin target datasets that are missing on the source.

    :type logger: LogConsole
    :type target_dataset: ZfsContainer
    :type used_target_datasets: list[ZfsContainer]
    """

    logger.debug("Thinning obsolete datasets")
    missing_datasets = _missing_datasets(target_dataset, used_target_datasets)

    for count, dataset in enumerate(missing_datasets, start=1):
        logger.debug("analyse missing {}".format(dataset))
        logger.progress("Analysing missing..", count, len(missing_datasets), 0)

        try:
            dataset.debug("Missing on source, thinning")
            dataset.thin()
        except Exception as e:
            dataset.error("Error during thinning of missing datasets ({})".format(str(e)))


def report_missing_targets(target_dataset, used_target_datasets):
    """report target datasets that are missing on the source, without thinning them.
    Parents of used target datasets are not reported, as they only hold the hierarchy.

    :type target_dataset: ZfsContainer
    :type used_target_datasets: list[ZfsContainer]
    """

    for dataset in _missing_datasets(target_dataset, used_target_datasets):
        prefix = dataset.name + "/"
        if not any(used.name.startswith(prefix) for used in used_target_datasets):
            dataset.verbose("Missing on source, not thinning")


def _destroy_missing_dataset(dataset, destroy_missing, utc):
    """destroy a single missing dataset if it meets all the requirements, otherwise tell the user why not.

    :type dataset: ZfsContainer
    :type destroy_missing: str
    :type utc: bool
    """

    # cant do anything without our own snapshots
    if not dataset.our_snapshots:
        if dataset.datasets:
            # its not a leaf, just ignore
            dataset.debug("Destroy missing: ignoring")
        else:
            dataset.verbose("Destroy missing: has no snapshots made by us (please destroy manually).")
        return

    # past the deadline?
    deadline_ttl = ThinnerRule("0s" + destroy_missing).ttl
    now = datetime_now(utc).timestamp()
    if dataset.our_snapshots[-1].timestamp + deadline_ttl > now:
        dataset.verbose("Destroy missing: Waiting for deadline.")
        return

    dataset.debug("Destroy missing: Removing our snapshots.")

    # remove all our snaphots, except last, to safe space in case we fail later on
    for snapshot in dataset.our_snapshots[:-1]:
        snapshot.destroy(fail_exception=True)

    # does it have other snapshots?
    if any(not snapshot.is_ours for snapshot in dataset.snapshots):
        dataset.verbose("Destroy missing: Still in use by other snapshots")
        return

    if dataset.datasets:
        dataset.verbose("Destroy missing: Still has children here.")
        return

    dataset.verbose("Destroy missing.")
    dataset.our_snapshots[-1].destroy(fail_exception=True)
    dataset.destroy(fail_exception=True)


def destroy_missing_targets(logger, target_dataset, used_target_datasets, destroy_missing, utc):
    """destroy target datasets that are missing on the source and that meet the requirements

    :type logger: LogConsole
    :type target_dataset: ZfsContainer
    :type used_target_datasets: list[ZfsContainer]
    :type destroy_missing: str
    :type utc: bool
    """

    logger.debug("Destroying obsolete datasets")
    missing_datasets = _missing_datasets(target_dataset, used_target_datasets)

    for count, dataset in enumerate(missing_datasets, start=1):
        logger.progress("Analysing destroy missing...", count, len(missing_datasets), 0)

        try:
            _destroy_missing_dataset(dataset, destroy_missing, utc)
        except Exception as e:
            dataset.error("Error during --destroy-missing: {}".format(str(e)))


def _clone_dependencies(source_datasets):
    """yield (clone_dataset, origin_snapshot, origin_dataset) for every selected dataset that is a
    clone of another selected dataset.

    :type source_datasets: list[ZfsContainer]
    """

    for dataset in source_datasets:
        origin_snapshot = dataset.origin
        if origin_snapshot is None:
            continue
        origin_dataset = origin_snapshot.parent
        # only a dependency if the origin dataset is itself in the selection
        if origin_dataset in source_datasets and origin_dataset is not dataset:
            yield dataset, origin_snapshot, origin_dataset


def _nearest_selected_ancestors(source_datasets):
    """Build a map dataset -> nearest dataset above it that is also in the selection. (the direct parent
    might not be selected). Datasets without a selected ancestor are not in the map.

    :type source_datasets: list[ZfsContainer]
    :rtype: dict[ZfsContainer, ZfsContainer]
    """

    selected_datasets = set(source_datasets)

    selected_ancestors = {}
    for dataset in source_datasets:
        ancestor = dataset.parent
        while ancestor is not None and ancestor not in selected_datasets:
            ancestor = ancestor.parent

        if ancestor is not None:
            selected_ancestors[dataset] = ancestor

    return selected_ancestors


def _sort_parents_and_origins_first(source_datasets):
    """Reorder source_datasets so that every dataset comes after its parents, and every clone comes after its origin.
    Other than that, the original order is kept as much as possible.

    Parents have to go first, because otherwise they are created as empty datasets on the target. ZFS can never receive
    a clone into an existing dataset.

    After a zfs promote or rename its possible that parents and origins are waiting for each other. In that case the
    parent goes first, and that parent will become a full send instead of a clone.

    :type source_datasets: list[ZfsContainer]
    :rtype: list[ZfsContainer]
    """

    selected_ancestors = _nearest_selected_ancestors(source_datasets)
    clone_origins = {clone_dataset: origin_dataset
                     for clone_dataset, origin_snapshot, origin_dataset in _clone_dependencies(source_datasets)}

    sorted_datasets = []
    done_datasets = {None}  # None: has no selected ancestor or origin to wait for
    waiting_datasets = source_datasets
    while waiting_datasets:

        still_waiting_datasets = []
        for dataset in waiting_datasets:
            if selected_ancestors.get(dataset) in done_datasets and clone_origins.get(dataset) in done_datasets:
                sorted_datasets.append(dataset)
                done_datasets.add(dataset)
            else:
                still_waiting_datasets.append(dataset)

        if len(still_waiting_datasets) == len(waiting_datasets):
            # some are waiting for each other: follow what they're waiting for until we're going in circles, and let one
            # that only waits for its origin go ahead. (there always is one, since ancestors alone can never form a circle)
            dataset = still_waiting_datasets[0]
            followed_datasets = set()
            while dataset not in followed_datasets or selected_ancestors.get(dataset) not in done_datasets:
                followed_datasets.add(dataset)
                if selected_ancestors.get(dataset) not in done_datasets:
                    dataset = selected_ancestors[dataset]
                else:
                    dataset = clone_origins[dataset]

            dataset.debug("Not waiting for clone origin, because that needs this dataset first.")
            del clone_origins[dataset]

        waiting_datasets = still_waiting_datasets

    return sorted_datasets


def _required_origin_snapshots(source_datasets):
    """Build a map origin_dataset -> set of origin snapshots that downstream clones (also in the
    selection) need pinned on the target. Used to force-include those specific snapshots even
    without --other-snapshots.

    :type source_datasets: list[ZfsContainer]
    :rtype: dict[ZfsContainer, set[ZfsSnapshot]]
    """

    required = {}
    for clone_dataset, origin_snapshot, origin_dataset in _clone_dependencies(source_datasets):
        required.setdefault(origin_dataset, set()).add(origin_snapshot)
    return required


def sync_datasets(logger, source_node, source_datasets, target_node, bookmark_tag,
                  send_pipes, recv_pipes, target_path, strip_path,
                  no_clone, no_send, no_bookmarks, no_thinning, no_thinning_missing,
                  filter_properties, set_properties,
                  ignore_transfer_errors, holds, other_snapshots,
                  destroy_changes, destroy_incompatible_snapshots, destroy_incompatible_datasets,
                  decrypt, encrypt, zfs_compressed, guid_check, property_format, debug,
                  target_dataset_base, destroy_missing, utc):
    """Sync datasets, or thin-only on both sides.

    :type logger: LogConsole
    :type source_node: ZfsNode
    :type source_datasets: list[ZfsContainer]
    :type target_node: ZfsNode
    :type bookmark_tag: str
    :type send_pipes: list[str]
    :type recv_pipes: list[str]
    :type target_path: str
    :type strip_path: int
    :type no_clone: bool
    :type no_send: bool
    :type no_bookmarks: bool
    :type no_thinning: bool
    :type no_thinning_missing: bool
    :type filter_properties: list[str]
    :type set_properties: list[str]
    :type ignore_transfer_errors: bool
    :type holds: bool
    :type other_snapshots: bool
    :type destroy_changes: bool
    :type destroy_incompatible_snapshots: bool
    :type destroy_incompatible_datasets: bool
    :type decrypt: bool
    :type encrypt: bool
    :type zfs_compressed: bool
    :type guid_check: bool
    :type property_format: str
    :type debug: bool
    :type target_dataset_base: ZfsContainer
    :type destroy_missing: str|None
    :type utc: bool
    :rtype: int
    """

    if not no_clone:
        source_datasets = _sort_parents_and_origins_first(source_datasets)
        required_origin_snapshots = _required_origin_snapshots(source_datasets)
    else:
        required_origin_snapshots = {}

    fail_count = 0
    target_datasets = []
    failed_target_datasets = []
    bookmarks_unsupported_pools = set()  # source pools we've already warned about
    for count, source_dataset in enumerate(source_datasets, start=1):

        logger.progress("Analysing dataset...", count, len(source_datasets), fail_count)

        try:
            # determine corresponding target_dataset
            target_name = source_dataset.map_to_target_path(target_path, strip_path)
            target_dataset = target_node.get_container(target_name)
            target_datasets.append(target_dataset)

            # ensure parents exists
            target_parent = target_dataset.parent
            if not no_send and target_parent is not None and not target_parent.exists:
                # a selected parent is normally created by its own transfer, so its only missing here if it had nothing
                # to send or if it failed.
                parent_is_selected = target_parent in target_datasets

                # never create a parent that failed: the empty dataset would be in the way when its sent by the next run
                missing_parent_failed = any(
                    not failed_dataset.exists and target_dataset.name.startswith(failed_dataset.name + "/")
                    for failed_dataset in failed_target_datasets)

                if not missing_parent_failed and (not parent_is_selected or source_dataset.snapshots):
                    target_dataset.debug("Creating unmountable parents")
                    target_parent.create_filesystem(parents=True)

            # determine common zpool features
            source_pool = source_node.get_pool(source_dataset)
            source_features = source_pool.features
            target_features = target_node.get_pool(target_dataset).features
            common_features = [feature for feature in source_features if feature in target_features]

            use_bookmarks = not no_bookmarks
            if use_bookmarks and 'bookmarks' not in common_features:
                if source_pool.name not in bookmarks_unsupported_pools:
                    source_pool.warning("Disabling bookmarks, not supported on both pools.")
                    bookmarks_unsupported_pools.add(source_pool.name)
                use_bookmarks = False

            # sync the snapshots of this dataset
            sync_snapshots(source_dataset, target_dataset, show_progress=True,
                           features=common_features, filter_properties=filter_properties,
                           set_properties=set_properties,
                           ignore_recv_exit_code=ignore_transfer_errors,
                           holds=holds,
                           also_other_snapshots=other_snapshots,
                           no_send=no_send,
                           destroy_changes=destroy_changes,
                           destroy_incompatible_snapshots=destroy_incompatible_snapshots,
                           destroy_incompatible_datasets=destroy_incompatible_datasets,
                           send_pipes=send_pipes, recv_pipes=recv_pipes,
                           decrypt=decrypt, encrypt=encrypt,
                           zfs_compressed=zfs_compressed,
                           guid_check=guid_check, use_bookmarks=use_bookmarks,
                           bookmark_tag=bookmark_tag,
                           property_format=property_format,
                           no_clone=no_clone,
                           target_path=target_path, strip_path=strip_path,
                           required_snapshots=required_origin_snapshots.get(source_dataset))
        except Exception as e:
            fail_count = fail_count + 1
            # map_to_target_path() can't fail here, since check_target_names() already used it
            failed_target_datasets.append(target_dataset)
            source_dataset.error("FAILED: " + str(e))
            if debug:
                logger.verbose("Debug mode, aborting on first error")
                raise

    if no_thinning_missing:
        report_missing_targets(target_dataset=target_dataset_base, used_target_datasets=target_datasets)
    elif not no_thinning:
        thin_missing_targets(logger, target_dataset=target_dataset_base, used_target_datasets=target_datasets)

    if destroy_missing is not None:
        destroy_missing_targets(logger, target_dataset=target_dataset_base, used_target_datasets=target_datasets,
                                destroy_missing=destroy_missing, utc=utc)

    return fail_count
