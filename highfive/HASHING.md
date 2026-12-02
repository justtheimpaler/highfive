# Hash format

HighFive's hash format version 2 frames the data before hashing it with SHA-256.
Each row starts with byte `02`. Each null value is encoded as byte `00`;
each non-null value is encoded as byte `01`, followed by its length as four
big-endian bytes and then the serialized value bytes. An empty value is not a
null value. Hashes are cumulative across rows, as before.

This changes every non-empty table hash and makes version 2 incompatible with
older hash files and dumps. Regenerate baseline `.hash` and `.dump` files from
the source database with this version before using `verify` or `hashc`.
Version 2 files identify their format in their headers; this version rejects
unversioned and unsupported baselines rather than comparing incompatible hashes.
Do not use older HighFive versions to compare version 2 files: older versions
do not understand the format marker. Keep old baselines separately if needed.

## Hash-file publication

The `hash` and `verify` commands publish their `.hash` output only after the
entire schema has finished hashing. Validation errors, interrupted reads, and
serialization failures leave any existing output untouched; if no output
existed, no partial hash file is published. A verification mismatch still
publishes the fully computed live hashes for inspection.

Output is written to a temporary file in the destination directory and then
atomically replaces the target. The filesystem must support atomic replacement;
HighFive fails rather than falling back to a non-atomic overwrite. Temporary
files are removed on handled publication failures. A forcibly terminated process
may leave a `.highfive-*.hash.tmp` staging file, which is not a published baseline.

When using `HashFileWriter` directly, call `complete()` after all tables finish
successfully. Calling `close()` alone does not publish output.