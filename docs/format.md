# Format 01

Fields below are unsigned little-endian integers. A frame has a 32-bit body
length, its bitwise complement, an IEEE CRC-32 of the body, and the body. File
sizes, lengths, sorted order, generation IDs, and trailing bytes are checked
before structures are trusted. Invalid complete frames fail closed.

| File | Contents |
| --- | --- |
| `SHALELOCK` | Advisory lock file, retained in the directory |
| `MANIFEST` | One frame with `SHALMF01` (8 bytes), generation, checkpoint sequence and encoded live bytes (64 bits each), then a 32-bit run count and that many 64-bit table IDs, newest first |
| `wal-G` | Header frame with `SHALWL01` and 64-bit generation. Each following frame has a 64-bit sequence and one row |
| `sst-G` | Header frame with `SHALST01` and 64-bit generation, then zero or more framed data blocks, one index frame and one footer frame |
| `.manifest.next`, `.wal.init` | Internal publication and initialization staging files |

`G` is a lower-case 16-digit hexadecimal generation. The row encoding is a
16-bit key length, 32-bit value length, 8-bit operation (zero for tombstone,
one for value), key bytes, then value bytes if any. An empty value uses
operation one and value length zero.

Data blocks are runs of encoded rows in strictly increasing lexicographic
byte order. Blocks close upon reaching 32 KiB and can be larger when the final
row crosses that threshold. The index contains a 65,536-byte Bloom bitmap, a
32-bit block count, and for each block a 64-bit offset, 32-bit framed length,
two 16-bit fence lengths, and the first and last key bytes. Five probes are
derived from a 64-bit FNV-1a hash of the key and an odd stride from its high
32 bits. The footer body stores the 64-bit file offset of the index frame.

## Publishing and recovering a generation

1. Append and, in sync mode, synchronize the mutation frame before acknowledgment.
2. For checkpointing, write the next sorted table and synchronize it.
3. Write and synchronize the next empty WAL. Synchronize the database directory.
4. Write and synchronize the pending manifest. Rename it over the current
   manifest, then synchronize the directory again.
5. Retire files outside the current generation after publication. At reopen,
   verify live run data before removing leftovers from an interrupted publication.

Before rename, recovery follows the old manifest and replays the old WAL.
After rename, the new table includes everything through the manifest's
checkpoint. The new WAL accepts only later sequences. A contiguous partial
final frame is discarded. A complete frame with damaged header, CRC,
sequence, or row encoding causes an error.

The process-crash model assumes the kernel, mounted filesystem and database
directory remain available, with no external file editor or disk failure.
Synchronization adds normal operating-system persistence barriers. Validating
physical power-loss durability would require separate hardware and filesystem
testing. Acknowledge uncertainty after any mutation error and reopen before
deciding whether to retry.
