"""BlockHasher and TreeHasher, used by zfs-check. These tests don't need ZFS or root."""
from __future__ import annotations

import hashlib
import os
from pathlib import Path

import pytest

from zfs_autobackup.BlockHasher import BlockHasher
from zfs_autobackup.TreeHasher import TreeHasher

BLOCK_SIZE = 4096
BLOCK_A = b"a" * BLOCK_SIZE
BLOCK_B = b"b" * BLOCK_SIZE
PARTIAL_BLOCK = b"c" * 100


def sha1(content: bytes) -> str:
    return hashlib.sha1(content).hexdigest()


def write_file(path: Path, content: bytes) -> str:
    path.write_bytes(content)
    return str(path)


# ---- BlockHasher


@pytest.mark.parametrize("content, blocks_per_chunk, expected_chunks", [
    (b"", 1, []),
    (PARTIAL_BLOCK, 1, [PARTIAL_BLOCK]),
    (BLOCK_A, 1, [BLOCK_A]),
    (BLOCK_A + BLOCK_B, 1, [BLOCK_A, BLOCK_B]),
    (BLOCK_A + BLOCK_B + PARTIAL_BLOCK, 1, [BLOCK_A, BLOCK_B, PARTIAL_BLOCK]),
    (BLOCK_A + BLOCK_B + PARTIAL_BLOCK, 2, [BLOCK_A + BLOCK_B, PARTIAL_BLOCK]),
    (BLOCK_A + BLOCK_B + PARTIAL_BLOCK, 10, [BLOCK_A + BLOCK_B + PARTIAL_BLOCK]),
], ids=["empty", "partial", "one_block", "two_blocks", "two_and_partial", "two_per_chunk", "chunk_bigger_than_file"])
def test_block_hashes(tmp_path: Path, content: bytes, blocks_per_chunk: int, expected_chunks: list[bytes]):
    """Every chunk gets one hash, also the incomplete one at the end. The same file should give no differences."""
    file_path = write_file(tmp_path / "file", content)
    block_hasher = BlockHasher(count=blocks_per_chunk, bs=BLOCK_SIZE)

    hashes = list(block_hasher.generate(file_path))

    assert hashes == [(chunk_number, sha1(chunk)) for chunk_number, chunk in enumerate(expected_chunks)]
    assert list(block_hasher.compare(file_path, hashes)) == []
    # the order should not matter
    assert list(block_hasher.compare(file_path, reversed(hashes))) == []


def test_compare_with_a_different_file(tmp_path: Path):
    """The other file has one different block and is too short."""
    block_hasher = BlockHasher(count=1, bs=BLOCK_SIZE)
    hashes = list(block_hasher.generate(write_file(tmp_path / "file", BLOCK_A + BLOCK_B + PARTIAL_BLOCK)))
    different_path = write_file(tmp_path / "different", BLOCK_A + BLOCK_A)

    assert list(block_hasher.compare(different_path, hashes)) == [
        (1, sha1(BLOCK_B), sha1(BLOCK_A)),
        (2, sha1(PARTIAL_BLOCK), "EOF")]


@pytest.mark.parametrize("skip, block_count, expected_chunks_per_file", [
    # the pattern continues in the next file
    (1, 1, [[0], [], [0]]),
    (1, 2, [[0], [0]]),
    (1, 3, [[0, 2], [1]]),
    (6, 3, [[0], [], [1]]),
    (9, 10, [[0], [0]]),
    (9, 11, [[0, 10], [9]]),
])
def test_skip(tmp_path: Path, skip: int, block_count: int, expected_chunks_per_file: list[list[int]]):
    """After every hash a number of chunks is skipped. The last block of the file is not complete, that should count as a
    chunk as well."""
    file_path = write_file(tmp_path / "file", BLOCK_A * (block_count - 1) + PARTIAL_BLOCK)
    block_hasher = BlockHasher(count=1, bs=BLOCK_SIZE, skip=skip)

    for expected_chunks in expected_chunks_per_file:
        hashes = list(block_hasher.generate(file_path))
        assert [chunk_number for chunk_number, _ in hashes] == expected_chunks
        assert list(block_hasher.compare(file_path, hashes)) == []


@pytest.mark.parametrize("skip", [1, 9])
def test_skip_up_to_the_end_of_a_file_with_only_whole_blocks(tmp_path: Path, skip: int):
    """There should be no extra chunk after the end of the file. (issue #176)"""
    file_path = write_file(tmp_path / "file", BLOCK_A + BLOCK_B * skip)
    assert list(BlockHasher(count=1, bs=BLOCK_SIZE, skip=skip).generate(file_path)) == [(0, sha1(BLOCK_A))]


# ---- TreeHasher


@pytest.fixture
def tree_path(tmp_path: Path) -> Path:
    """Two files, and all kinds of things that should be ignored."""
    tree_path = tmp_path / "tree"
    (tree_path / "directory").mkdir(parents=True)
    write_file(tree_path / "file", BLOCK_A)
    write_file(tree_path / "directory" / "file", BLOCK_A + BLOCK_B)

    write_file(tree_path / "empty_file", b"")
    (tree_path / "empty_directory").mkdir()
    (tree_path / "symlink").symlink_to("file")
    (tree_path / "directory_symlink").symlink_to("directory")
    os.mkfifo(str(tree_path / "fifo"))
    return tree_path


def test_tree_hashes(tree_path: Path):
    """Only normal files with content get hashes, with their path relative to the tree."""
    tree_hasher = TreeHasher(BlockHasher(count=1, bs=BLOCK_SIZE))

    hashes = list(tree_hasher.generate(str(tree_path)))

    # the order of files is not defined
    assert sorted(hashes) == [("directory/file", 0, sha1(BLOCK_A)),
                              ("directory/file", 1, sha1(BLOCK_B)),
                              ("file", 0, sha1(BLOCK_A))]
    assert list(tree_hasher.compare(str(tree_path), hashes)) == []


def test_compare_with_a_different_tree(tree_path: Path):
    """One file has a different block, and another file is missing."""
    tree_hasher = TreeHasher(BlockHasher(count=1, bs=BLOCK_SIZE))
    hashes = sorted(tree_hasher.generate(str(tree_path)))
    write_file(tree_path / "directory" / "file", BLOCK_A + BLOCK_A)
    (tree_path / "file").unlink()

    differences = list(tree_hasher.compare(str(tree_path), hashes))

    assert differences == [
        ("directory/file", 1, sha1(BLOCK_B), sha1(BLOCK_A)),
        ("file", "-", "-", "ERROR: [Errno 2] No such file or directory: '{}'".format(tree_path / "file"))]
