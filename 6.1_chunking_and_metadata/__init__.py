<<<<<<< Updated upstream:6.1_chunking_and_metadata/__init__.py
# 6.1 – Chunking and Metadata package
=======
>>>>>>> Stashed changes:chunking_and_metadata/__init__.py
from .chunking_metadata import (
    CHUNK_SIZE,
    DATAGRAM_MTU,
    FileManifest,
    ChunkFragment,
    split_file,
    save_manifest,
    load_manifest,
    fragment_chunk,
    reassemble_fragments,
    iter_chunks,
)
__all__ = [
    "CHUNK_SIZE", "DATAGRAM_MTU",
    "FileManifest", "ChunkFragment",
    "split_file", "save_manifest", "load_manifest",
    "fragment_chunk", "reassemble_fragments", "iter_chunks",
]
