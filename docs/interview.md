# Engineering discussion

- Why a log and sorted runs? The append path gives recovery a contiguous
  history. Sorting once in memory makes checkpoints and range scans simple.
- Why a manifest rename? The reader gets one decision about which group of
  files is authoritative. The directory barriers order that decision against
  file creation and retirement.
- How do deletes survive compaction? Newer records shadow older records
  during a merge. A full merge has every older value in scope, so a winning
  tombstone and all its masked records can disappear together.
- How do snapshots survive compaction? A snapshot owns the in-memory state
  at creation and holds file descriptors to its immutable runs. A new
  manifest or an unlinked path cannot change that view.
- What did review find? Checkpoint paths followed a changed working
  directory, crash recovery could discard old files before validating new
  blocks, and a whole-set compaction might exceed table capacity. Absolute
  path anchoring, recovery validation before retirement, and live-byte
  accounting addressed those issues.
- What would change at larger scale? Segment large ranges, adopt per-level
  compaction and an amortized scheduling policy, reduce snapshot cloning,
  and measure real fsync and write amplification with long-running workloads.
