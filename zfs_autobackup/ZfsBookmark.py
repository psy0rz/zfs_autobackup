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



    def destroy(self, fail_exception: bool = False, **kwargs: Any) -> bool:

        self.debug("Destroying")
        return super().destroy(fail_exception=fail_exception)
