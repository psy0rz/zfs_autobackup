from __future__ import annotations

import contextlib
import itertools
import os
from typing import Generator, Iterable

from .BlockHasher import BlockHasher


class TreeHasher():
    """uses BlockHasher recursively on a directory tree

    Input and output generators are in the format: ( relative-filepath, chunk_nr, hexdigest)

    NOTE: The generators of BlockHasher are closed explicitly. Python 3.12.3 (Ubuntu 24.04) doesn't do that when our own
    generator is closed, so the file would stay open and the filesystem could not be unmounted.

    """

    def __init__(self, block_hasher: BlockHasher) -> None:
        self.block_hasher = block_hasher

    def generate(self, start_path: str) -> Generator[tuple[str, int, str], None, None]:
        """Use BlockHasher on every file in a tree, yielding the results

        note that it only checks the contents of actual files. It ignores metadata like permissions and mtimes.
        It also ignores empty directories, symlinks and special files.
        """

        def walkerror(e: OSError) -> None:
            raise e

        for (dirpath, dirnames, filenames) in os.walk(start_path, onerror=walkerror):
            for f in filenames:
                file_path = os.path.join(dirpath, f)

                if (not os.path.islink(file_path)) and os.path.isfile(file_path):
                    with contextlib.closing(self.block_hasher.generate(file_path)) as block_hashes:
                        for (chunk_nr, hash) in block_hashes:
                            yield (os.path.relpath(file_path, start_path), chunk_nr, hash)

    def compare(self, start_path: str, generator: Iterable[tuple[str, int | str, str]]
                ) -> Generator[tuple[str, int | str, str, str], None, None]:
        """reads from generator and compares blocks

        yields mismatches in the form: ( relative_filename, chunk_nr, compare_hexdigest, actual_hexdigest )
        yields errors in the form:     ( relative_filename, chunk_nr, compare_hexdigest, "message" )

        """

        count = 0

        def filter_file_name(file_name: str, chunk_nr: int | str, hexdigest: str) -> tuple[int | str, str]:
            return (chunk_nr, hexdigest)

        for file_name, group_generator in itertools.groupby(generator, lambda x: x[0]):
            count = count + 1
            block_generator = itertools.starmap(filter_file_name, group_generator)
            with contextlib.closing(self.block_hasher.compare(
                    os.path.join(start_path, file_name), block_generator)) as block_errors:
                for (chunk_nr, compare_hexdigest, actual_hexdigest) in block_errors:
                    yield (file_name, chunk_nr, compare_hexdigest, actual_hexdigest)
