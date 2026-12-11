use super::*;

/// Maximum number of operations in an atomic checkpoint batch.
pub const MAX_BATCH_OPS: usize = 1024;
/// Maximum sum of encoded operation sizes in a batch, before coalescing.
pub const MAX_BATCH_BYTES: usize = 1024 * 1024;

/// Borrowed operation in an ordered batch. Empty values and deletes are distinct.
#[derive(Clone, Copy, Debug)]
pub enum Mutation<'a> {
    /// Store the bytes at the given key.
    Put(&'a [u8], &'a [u8]),
    /// Record the deletion of the given key.
    Delete(&'a [u8]),
}

/// Inclusive range of mutation sequences committed together.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BatchReceipt {
    /// Sequence assigned to the first operation.
    pub first_sequence: u64,
    /// Sequence assigned to the last operation.
    pub last_sequence: u64,
}

impl Database {
    /// Last published or appended mutation on the current available handle.
    pub fn sequence(&self) -> Result<u64> {
        self.ready()?;
        Ok(self.last_sequence)
    }

    /// Apply the operations in order and publish one synchronous format-01 checkpoint.
    /// Snapshots and recovered readers see all or none of the edits. Earlier pending WAL
    /// updates participate in the checkpoint. Reopen after a publication I/O error.
    pub fn write_batch(&mut self, operations: &[Mutation<'_>]) -> Result<BatchReceipt> {
        self.write_batch_at(self.last_sequence, operations)
    }

    /// Commit only if the database is still at the supplied sequence. This prevents a
    /// blind replay after an uncertain result on the same uninterrupted database history.
    pub fn write_batch_at(
        &mut self,
        expected: u64,
        operations: &[Mutation<'_>],
    ) -> Result<BatchReceipt> {
        self.ready()?;
        if expected != self.last_sequence {
            return Err(Error::Conflict {
                expected,
                actual: self.last_sequence,
            });
        }
        if operations.is_empty() || operations.len() > MAX_BATCH_OPS {
            return Err(Error::Invalid("batch must contain 1 to 1024 operations"));
        }
        let last_sequence = expected
            .checked_add(operations.len() as u64)
            .ok_or(Error::Limit("sequence space exhausted"))?;
        self.manifest
            .generation
            .checked_add(1)
            .ok_or(Error::Limit("file generation space exhausted"))?;
        let mut pending = Mem::new();
        let mut bytes = 0;
        for &op in operations {
            let (key, value) = match op {
                Mutation::Put(k, v) => (k, Some(v)),
                Mutation::Delete(k) => (k, None),
            };
            check_key(key)?;
            if value.is_some_and(|v| v.len() > MAX_VALUE) {
                return Err(Error::Invalid("value exceeds 65536 bytes"));
            }
            bytes += 7 + key.len() + value.map_or(0, <[u8]>::len);
            if bytes > MAX_BATCH_BYTES {
                return Err(Error::Limit("batch exceeds one MiB"));
            }
            pending.insert(key.to_vec(), value.map(<[u8]>::to_vec));
        }
        // Charge the final replacement for each key once. Transient values between
        // operations are never visible and do not count toward the live-space ceiling.
        let mut old_bytes = 0;
        let mut new_bytes = 0;
        for (key, value) in &pending {
            old_bytes += row_bytes(key, self.get(key)?.as_deref());
            new_bytes += row_bytes(key, value.as_deref());
        }
        let live_bytes = self
            .live_bytes
            .checked_sub(old_bytes)
            .ok_or(Error::Corrupt("live-byte total contradicts batch input"))?
            + new_bytes;
        if live_bytes > MAX_LIVE_BYTES {
            return Err(Error::Limit("live records exceed 256 MiB"));
        }
        // From this point until publish returns, the handle is inaccessible on error.
        // No batch record is appended to the old WAL. Only the manifest rename can
        // make the staged values and sequence visible to a subsequent open.
        self.failed = true;
        self.mem.extend(pending);
        self.last_sequence = last_sequence;
        self.live_bytes = live_bytes;
        self.publish(self.tables.len() == MAX_TABLES)?;
        Ok(BatchReceipt {
            first_sequence: expected + 1,
            last_sequence,
        })
    }
}
