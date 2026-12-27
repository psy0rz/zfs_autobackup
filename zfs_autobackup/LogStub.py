# Used for baseclasses that dont implement their own logging (Like ExecuteNode)
# Usually logging is implemented in subclasses (Like ZfsNode thats a subclass of ExecuteNode), but for regression testing its nice to have these stubs.

from __future__ import annotations


class LogStub:
    """Just a stub, usually overriden in subclasses."""

    # simple logging stubs
    def debug(self, txt: str) -> None:
        print("DEBUG  : " + txt)

    def verbose(self, txt: str) -> None:
        print("VERBOSE: " + txt)

    def warning(self, txt: str) -> None:
        print("WARNING: " + txt)

    def error(self, txt: str) -> None:
        print("ERROR  : " + txt)
