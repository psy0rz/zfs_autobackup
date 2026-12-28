from __future__ import annotations

from typing import TYPE_CHECKING, Any

from .ZfsPointInTime import ZfsPointInTime

if TYPE_CHECKING:
    from .ZfsNode import ZfsNode
    from .ZfsSnapshot import ZfsSnapshot


class ZfsBookmark(ZfsPointInTime):
    """A ZFS bookmark"""

    def __init__(self, zfs_node: ZfsNode, name: str, force_exists: bool | None = None) -> None:
        super().__init__(zfs_node, name, force_exists)

        # only known if we made the bookmark during this run
        self.bookmarked_snapshot: ZfsSnapshot | None = None

    def find_bookmarked_snapshot(self) -> ZfsSnapshot | None:
        """The snapshot that this bookmark was made from. None if it doesn't exist anymore, or has another name."""

        if self.bookmarked_snapshot is not None:
            return self.bookmarked_snapshot if self.bookmarked_snapshot.exists else None

        snapshot = self.parent.find_snapshot(self)
        if snapshot is not None and snapshot.exists and snapshot.guid_matches(self):
            return snapshot

        return None

    @property
    def prefix(self) -> str:
        (filesystem, snapshot) = self.name.split("#")
        return filesystem

    @property
    def suffix(self) -> str:
        (filesystem, snapshot_name) = self.name.split("#")
        return snapshot_name

    @property
    def typed_suffix(self) -> str:
        return "#" + self.suffix

    @property
    def tag(self) -> str | None:
        """The tag-part of the bookmark. We also make bookmarks of snapshots that are not ours. (--other-snapshots)
        In that case only a number is a tag, since we always use the GUID of the target path."""

        if self.is_ours:
            return super().tag

        (_, _, possible_guid) = self.suffix.rpartition(self.zfs_node.tag_seperator)
        if possible_guid != self.suffix and possible_guid.isdigit():
            return possible_guid

        return None

    @property
    def tagless_suffix(self) -> str:
        """Name of the snapshot that this bookmark was made from, if it's a bookmark that we made."""

        if self.is_ours or self.tag is None:
            return super().tagless_suffix

        return self.suffix.rpartition(self.zfs_node.tag_seperator)[0]

    def destroy(self, fail_exception: bool = False, **kwargs: Any) -> bool:

        self.debug("Destroying")
        return super().destroy(fail_exception=fail_exception)
