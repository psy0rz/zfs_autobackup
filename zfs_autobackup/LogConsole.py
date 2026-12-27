# python 2 compatibility
from __future__ import print_function

import sys
import time

try:
    import colorama
    _COLORAMA_AVAILABLE = True
except ImportError:
    _COLORAMA_AVAILABLE = False


class LogConsole:
    """Log-class that outputs to console, adding colors if needed"""

    # ANSI escape used as a fallback when colorama isn't available
    _CLEAR_LINE = "\033[2K\r"

    def __init__(self, show_debug, show_verbose, color):
        self.last_log = ""
        self.show_debug = show_debug
        self.show_verbose = show_verbose
        self.show_progress=True

        # Normally a broken pipe raises an exception, to stop the program. Set this during a cleanup that has to continue.
        self.ignore_broken_pipe = False

        self._progress_uncleared = False

        self.colorama = color and _COLORAMA_AVAILABLE

        self._failed=None
        self._current=None
        self._total=None

    def _write(self, txt, stream, end="\n"):
        try:
            print(txt, end=end, file=stream)
            stream.flush()
        except BrokenPipeError:
            if not self.ignore_broken_pipe:
                raise

    def error(self, txt):
        self.clear_progress()
        if self.colorama:
            self._write(colorama.Fore.RED + colorama.Style.BRIGHT + "! " + txt + colorama.Style.RESET_ALL, sys.stderr)
        else:
            self._write("! " + txt, sys.stderr)

    def warning(self, txt):
        self.clear_progress()
        if self.colorama:
            self._write(colorama.Fore.YELLOW + colorama.Style.NORMAL + "  NOTE: " + txt + colorama.Style.RESET_ALL,
                        sys.stdout)
        else:
            self._write("  NOTE: " + txt, sys.stdout)

    def verbose(self, txt):
        if self.show_verbose:
            self.clear_progress()
            if self.colorama:
                self._write(colorama.Style.NORMAL + "  " + txt + colorama.Style.RESET_ALL, sys.stdout)
            else:
                self._write("  " + txt, sys.stdout)

    def debug(self, txt):
        if self.show_debug:
            self.clear_progress()
            if self.colorama:
                self._write(colorama.Fore.GREEN + "# " + txt + colorama.Style.RESET_ALL, sys.stdout)
            else:
                self._write("# " + txt, sys.stdout)

    def progress(self, txt, current=None, total=None, failed=None):
        if not self.show_progress:
            return

        if current is not None:
            self._current=current

        if total is not None:
            self._total=total

        if failed is not None:
            self._failed=failed

        """print progress output to stderr (stays on same line)"""
        self.clear_progress()
        self._progress_uncleared = True

        if self._current is None:
            line=f">>> {txt}"
        else:
            if self._failed:
                line=f">>> [{self._current}/{self._total}] {txt} ({self._failed} failed)"
            else:
                line=f">>> [{self._current}/{self._total}] {txt}"

        self._write(line, sys.stderr, end="\r")

    def clear_progress(self):
        if not self.show_progress:
            return

        if self._progress_uncleared:
            self._progress_uncleared = False
            if self.colorama:
                self._write(colorama.ansi.clear_line(), sys.stderr, end="")
            else:
                self._write(self._CLEAR_LINE, sys.stderr, end="")
