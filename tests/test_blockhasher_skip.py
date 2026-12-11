import os
import tempfile
import unittest

from zfs_autobackup.BlockHasher import BlockHasher


DATA_DIR = os.path.join(os.path.dirname(__file__), "data")


class TestBlockHasherSkip(unittest.TestCase):
    def test_skip_exact_multiple_single_file_no_eof(self):
        # data/whole_whole2 is exactly 2 chunks of 4096 bytes.
        # With skip=1, chunk 0 is hashed and chunk 1 is skipped; there is no chunk 2.
        path = os.path.join(DATA_DIR, "whole_whole2")
        hasher = BlockHasher(count=1, bs=4096, skip=1)
        hashes = list(hasher.generate(path))
        self.assertEqual(hashes, [
            (0, "3c0bf91170d873b8e327d3bafb6bc074580d11b7"),
        ])
        self.assertEqual(list(hasher.compare(path, hashes)), [])

    def test_skip_9_on_10_chunk_aligned_file_no_eof(self):
        # Matches issue #176: --skip 9 on a volume whose size is a multiple of 10 chunks.
        chunk_size = 4096
        with tempfile.NamedTemporaryFile(delete=False) as tf:
            tf.write(b"a" * (10 * chunk_size))
            tmp_path = tf.name
        try:
            hasher = BlockHasher(count=1, bs=chunk_size, skip=9)
            hashes = list(hasher.generate(tmp_path))
            self.assertEqual(len(hashes), 1)
            self.assertEqual(hashes[0][0], 0)
            self.assertEqual(list(hasher.compare(tmp_path, hashes)), [])
        finally:
            os.unlink(tmp_path)

    def test_skip_carries_across_chunk_aligned_files(self):
        # data/whole is 1 chunk (4096 bytes). With skip=1 across three files:
        # file 1 chunk 0 hashed, file 2 chunk 0 skipped, file 3 chunk 0 hashed.
        path = os.path.join(DATA_DIR, "whole")
        hasher = BlockHasher(count=1, bs=4096, skip=1)
        self.assertEqual(list(hasher.generate(path)), [
            (0, "3c0bf91170d873b8e327d3bafb6bc074580d11b7"),
        ])
        self.assertEqual(list(hasher.generate(path)), [])
        self.assertEqual(list(hasher.generate(path)), [
            (0, "3c0bf91170d873b8e327d3bafb6bc074580d11b7"),
        ])

    def test_skip_non_multiple_still_hashes_trailing_partial_chunk(self):
        # 10 full chunks + 1 trailing byte with skip=9: chunk 0 and chunk 10 are hashed.
        chunk_size = 4096
        with tempfile.NamedTemporaryFile(delete=False) as tf:
            tf.write(b"a" * (10 * chunk_size) + b"z")
            tmp_path = tf.name
        try:
            hasher = BlockHasher(count=1, bs=chunk_size, skip=9)
            hashes = list(hasher.generate(tmp_path))
            self.assertEqual([h[0] for h in hashes], [0, 10])
            self.assertEqual(list(hasher.compare(tmp_path, hashes)), [])
        finally:
            os.unlink(tmp_path)


if __name__ == "__main__":
    unittest.main()
