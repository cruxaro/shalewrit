# Publish several keys together

Use a batch when two or more byte-string keys form one application change. A catalog can publish its new entry and change its current-version pointer in one commit. `examples/catalog_change.rs` shows the library API. An owned snapshot taken before the batch keeps its previous view.

```sh
shalewrit ./catalog init
printf 'put\t61\t31\nput\t62\t32\n' > changes.tsv
shalewrit ./catalog batch 0 changes.tsv
shalewrit ./catalog verify
```

Each row uses literal tabs and hexadecimal keys and values without a prefix. Use two fields for a delete and three for a put. A trailing tab represents an empty value. A blank line is invalid. Do not place secrets on a command line or in a shared file. Repeating the example against an already advanced sequence exits 4. An existing batch input file is never modified by the command.

A batch contains 1 to 1,024 operations and at most 1 MiB of encoded rows before repeated keys are coalesced. Later operations on the same key take precedence. Each submitted operation advances the sequence. The live-byte limit applies to the final visible keyspace. An invalid batch or a mismatched expected sequence leaves its changes unapplied. Treat a publication I/O error as uncertain. Close the handle, verify and reopen the same database, then compare its sequence and values before deciding what to do. Replacing a database with an older backup can reuse a sequence. Keep application identity and backup receipts separately.

Each batch publishes a sorted run and an empty WAL with a format-01 manifest. All edits, together with earlier pending WAL writes, become visible at the manifest rename. A successful batch waits for the storage publication barriers even if the handle uses buffered single-key writes. Reopening with the v0.1 reader remains possible. A restored checkpoint is an independent copy.

This operation incurs at least one sorted run, including its fixed Bloom filter. At eight runs it can compact the live keyspace. Use ordinary WAL writes when changes are independent. The engine does not group unrelated callers' transactions or promise a maximum commit latency. See the benchmark and recovery notes for the tested workload.
