from __future__ import annotations

from logging import warning
from typing import TYPE_CHECKING, cast

if TYPE_CHECKING:
    from .ZfsNode import ZfsNode


class ZfsPool():
    """a zfs pool"""

    def __init__(self, zfs_node: ZfsNode, name: str) -> None:
        """name: name of the pool
        """

        self.zfs_node = zfs_node
        self.name = name
        self._properties: dict[str, str] | None = None

    def invalidate_cache(self) -> None:
        self._properties = None

    def __repr__(self) -> str:
        return "{}: {}".format(self.zfs_node, self.name)

    def __str__(self) -> str:
        return self.name

    def __eq__(self, obj: object) -> bool:
        if not isinstance(obj, ZfsPool):
            return False

        return self.name == obj.name

    def verbose(self, txt: str) -> None:
        self.zfs_node.verbose("zpool {}: {}".format(self.name, txt))

    def warning(self, txt: str) -> None:
        self.zfs_node.warning("zpool {}: {}".format(self.name, txt))

    def error(self, txt: str) -> None:
        self.zfs_node.error("zpool {}: {}".format(self.name, txt))

    def debug(self, txt: str) -> None:
        self.zfs_node.debug("zpool {}: {}".format(self.name, txt))

    @property
    def properties(self) -> dict[str, str]:
        """all zpool properties"""

        if self._properties is None:

            self.debug("Getting zpool properties")

            cmd = [
                "zpool", "get", "-H", "-p", "all", self.name
            ]

            self._properties = {}

            for pair in cast("list[list[str]]", self.zfs_node.run(
                    tab_split=True, cmd=cmd, readonly=True, valid_exitcodes=[0])):
                self._properties[pair[1]] = pair[2]

        return self._properties

    @property
    def features(self) -> list[str]:
        """get list of active zpool features"""

        ret = []
        for (key, value) in self.properties.items():
            if key.startswith("feature@"):
                feature = key.split("@")[1]
                if value == 'enabled' or value == 'active':
                    ret.append(feature)

        return ret
