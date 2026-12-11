# Security and data integrity

Run Shalewrit as an ordinary user in a dedicated directory whose contents and
ancestors are controlled by that user. The database has no network listener.
Database records are plaintext. CRC-32 detects accidental damage, and can be
recomputed by anyone who can modify the files. Keep a coherent backup of the
entire directory made with the database closed. Same-generation files from
different databases may pass their individual file checks.

The directory lock is advisory and only coordinates cooperating Shalewrit
handles. Reserved paths are checked for symlinks, multiple hard links and
non-regular types. Filesystem pathname checks assume no concurrent modification
by other programs or directory owners. Opening the database can truncate an
incomplete WAL tail and remove recognized obsolete generations. Make a copy
first if you need to preserve the original state for recovery or diagnosis.

Point reads verify blocks when loaded. The cache can continue serving previously
verified rows if the filesystem is modified externally. `inspect` bypasses the
cache and checks every active block. An incomplete final WAL frame and an
external truncation at the same offset look identical under the declared
recovery model. Corruption detection is scoped to the format invariants.

Report a suspected security problem through a private channel to the repository
owner. Include a version and a description without credentials or database files.
