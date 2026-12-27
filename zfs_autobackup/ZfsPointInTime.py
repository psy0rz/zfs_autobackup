from __future__ import annotations

import sys

from .ZfsDataset import ZfsDataset
from datetime import datetime
import time
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from .ZfsContainer import ZfsContainer
    from .ZfsNode import ZfsNode


class ZfsPointInTime(ZfsDataset):
    """contains stuff that is common to snapshots and bookmarks"""


    def __init__(self, zfs_node: ZfsNode, name: str, force_exists: bool | None = None) -> None:


        if type(self) is ZfsPointInTime:
            raise TypeError(
                "should not be instantiated directly.")

        super().__init__(zfs_node, name, force_exists)


    #implemented in subclass
    @property
    def suffix(self) -> str:
        return ""

    #implemented in subclass
    @property
    def prefix(self) -> str:
        return ""


    @property
    def parent(self) -> ZfsContainer:
        """get parent dataset"""
        return self.zfs_node.get_container(self.prefix)


    @property
    def timestamp(self) -> float | None:
        """get timestamp from snapshot/bookmark name. Only works for our own snapshots
        with the correct format. Snapshots that are not ours always return None

        Note that the tag-part in the name is ignored, so snapsnots are ours regardless of their tag.
        """

        #note: cant use self.tagless_suffix here, because it depends on us
        if self.zfs_node.tag_seperator in self.suffix:
            tagless_suffix = self.suffix.split(self.zfs_node.tag_seperator)[0]
        else:
            tagless_suffix = self.suffix

        try:
            dt = datetime.strptime(tagless_suffix, self.zfs_node.snapshot_time_format)
        except ValueError:
            return None

        if sys.version_info[0] >= 3:
            from datetime import timezone
            if self.zfs_node.utc:
                dt = dt.replace(tzinfo=timezone.utc)
            seconds = dt.timestamp()
        else:
            # python2 has no good functions to deal with UTC. Yet the unix timestamp
            # must be in UTC to allow comparison against `time.time()` in on other parts
            # of this project (e.g. Thinner.py). If we are handling UTC timestamps,
            # we must adjust for that here.
            if self.zfs_node.utc:
                seconds = (dt - datetime(1970, 1, 1)).total_seconds()
            else:
                seconds = time.mktime(dt.timetuple())
        return seconds

    @property
    def is_ours(self) -> bool:
        """return true if this snapshot name belong to the current backup_name and snapshot formatting"""
        return self.timestamp is not None


    @property
    def tagless_suffix(self) -> str:
        """snapshot or bookmark part of the name, but without the tag. (if its our snapshot we remove the tag)"""

        if self.is_ours and self.zfs_node.tag_seperator in self.suffix:
            return self.suffix.split(self.zfs_node.tag_seperator)[0]
        else:
            return self.suffix

    @property
    def tag(self) -> str | None:
        """the tag-part of a snapshot or bookmark, if any. can return None"""

        if self.is_ours and self.zfs_node.tag_seperator in self.suffix:
            return self.suffix.split(self.zfs_node.tag_seperator)[1]
        else:
            return None


