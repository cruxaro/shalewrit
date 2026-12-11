# Checkpoints and restore

Close the writer, then copy one complete database into a new checkpoint directory. Keep the printed SHA-256 receipt separately from the image. The receipt binds the file names, byte lengths, contents, mutation sequence and visible encoded size.

```sh
shalewrit ./catalog backup ./catalog-checkpoint
shalewrit ./catalog-checkpoint restore ./recovered "$checkpoint_sha256"
shalewrit ./recovered verify
```

Set `checkpoint_sha256` to the 64-character lowercase digest printed by the backup. Both commands require a new destination below an existing parent directory. Supply a sibling or another location outside the source. The destination may be on another supported local filesystem. The filesystem must support exclusive rename and directory synchronization. A writer already using the source produces a busy error.

```rust
use shalewrit::{create_checkpoint, restore_checkpoint_verified, Result};
use std::path::Path;

fn round_trip(store: &Path, image: &Path, restored: &Path) -> Result<()> {
    let receipt = create_checkpoint(store, image)?;
    let result = restore_checkpoint_verified(image, restored, &receipt.sha256)?;
    assert_eq!(result, receipt);
    Ok(())
}
```

The library also provides `restore_checkpoint(image, destination)` for a trusted image whose files should be checked against its enclosed receipt. A separately retained receipt is required to detect substitution of an entire coherent image. The SHA-256 digest identifies content. Any party that controls both a replacement image and the retained receipt can replace the pair. Keys and values remain plaintext. Restrict access to the original, image and restored directory.

## Contents and limits

An image contains `CHECKPOINT` and `data/`. The receipt begins with `SHALCP01`, followed by the sequence and live-byte count. Each subsequent line records one generated storage filename, its decimal length and its lowercase SHA-256. The order is manifest, active WAL, then sorted runs in the manifest's order. Restore derives the filenames from the independently validated storage manifest and checks the canonical receipt against the actual bytes. Lengths and file names from the receipt never select a filesystem path. Files under `data/` are independent copies of the original format-01 files. The image includes its own empty lock. The restored directory is a regular Shalewrit database and can accept new writes independently.

The storage members together may occupy at most 512 MiB. The copy uses a 64 KiB transfer buffer, up to eight referenced runs and a receipt of at most 2 KiB. The logical store retains its ordinary 256 MiB visible-data limit. Internal stale generations and unrelated files in the source stay outside the image. Restore rejects extra image members. An incomplete WAL tail blocks creation and restore. Run read-only verification first, preserve an evidence copy if needed, then choose ordinary writer recovery to truncate the tail before retrying. A complete corrupt frame is an error.

## Publication and interruption

The source lock spans verification and copying. The destination is assembled privately under its own parent. Every output file is synchronized, the copied database is verified read-only, and its file contents are hashed again. Publication uses one exclusive directory rename, followed by a parent directory sync. Existing destinations, including empty directories and symlinks, are preserved. An error after the rename can leave the complete destination visible with uncertain directory durability. Inspect it before retrying.

A killed process may leave a private `.shalewrit-stage-*` sibling. The staging name differs from the requested basename even on a case-insensitive volume. The requested destination stays absent until publication unless another process creates it. Before publication, retrying to the original absent destination stages a fresh copy. After publication, verify or restore the existing result. The process-kill tests cover both sides of publication with a mounted filesystem. Power-loss durability depends on the filesystem and hardware. Ordinary errors attempt to remove only the unpublished staging directory owned by the operation.
