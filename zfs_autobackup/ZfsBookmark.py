from __future__ import annotations

from typing import Any

from .ZfsPointInTime import ZfsPointInTime


class ZfsBookmark(ZfsPointInTime):
    """A ZFS bookmark"""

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
