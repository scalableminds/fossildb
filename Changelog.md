# Changelog

## Added
 - New API endpoint `GetDatabaseInfo`, returning information about the database and its collections (estimated version counts, sizes, compression, LSM levels, memtables, compaction state, first and last key). It reads only RocksDB metadata, so it stays fast on large databases.
 - New `--blockCacheSizeMB` option (default 512) for a block cache shared by all column families. It does not apply when `--rocksOptionsFile` is set. [#68](https://github.com/scalableminds/fossildb/pull/68)
 - New API endpoints `DeleteAllByPrefix` and `PutMultipleVersions`. [#47](https://github.com/scalableminds/fossildb/pull/47)
 - New API endpoints `GetMultipleKeysByListWithMultipleVersions` and `PutMultipleKeysWithMultipleVersions` for reading and writing multiple keys/versions in one request. [#48](https://github.com/scalableminds/fossildb/pull/48)
 - `ListKeys` now supports optional `prefix` field
 - New API endpoint `GetMultipleKeysByList`. [#52](https://github.com/scalableminds/fossildb/pull/52)

## Changed
- `CompactAllData` now rewrites files with an outdated compression one at a time (`--compactionThreads`, default 2), instead of compacting whole collections at once. Writes no longer stall while it runs, it is faster, and it continues where it stopped if called again. It no longer compacts level-0 files or drops deleted entries across files. `ExportDB` still compacts the new database completely.
- RocksDB now runs up to 8 background jobs (`--maxBackgroundJobs`) instead of 2, so once compactions fall behind, several run in parallel instead of one long compaction blocking all others and stalling writes. With `--rocksOptionsFile`, the value from that file applies unless `--maxBackgroundJobs` is set.
- New SST files use lz4 compression, and zstd for the bottommost level, instead of snappy for all levels. Existing snappy files stay readable, but are only converted when a compaction rewrites them, which may never happen for old data. Run `CompactAllData` to convert all files at once. See [Compression](README.md#compression). [#66](https://github.com/scalableminds/fossildb/pull/66)

## Breaking Changes

 - `CompactAllData` no longer frees the space of deleted and overwritten entries by default, it only rewrites files with an outdated compression. Set the new `full` field of `CompactAllDataRequest` to compact all data at once and free that space, as before. This may stall writes while it runs.
 - The `GetMultipleKeys` call now takes a `startAfterKey` instead of a `key` for pagination. The returned list will only start *after* this key. [#38](https://github.com/scalableminds/fossildb/pull/38)
 - Now needs Java 17+. [#71](https://github.com/scalableminds/fossildb/pull/71)
 - Upgraded RocksDB from 9.4 to 11.8. Data and backups written by this version may not be readable by older FossilDB versions, so make a backup before upgrading if you might need to roll back. [#71](https://github.com/scalableminds/fossildb/pull/71)

## Fixes

 - Fixed `CompactAllData` and `ExportDB` not compacting any data. They only compacted the (empty) default column family. Now they compact all column families, including their bottommost level.
 - Fixed native resource leaks: `ExportDB` now closes the exported DB (releasing its lock), and backup engines, RocksDB options and other native handles are released.
 - Fixed keys with non-ASCII characters being returned garbled and not matching `get` lookups or `prefix` filters. Keys are now always encoded as UTF-8.
 - Fixed `GetMultipleKeys` becoming extremely slow (and eventually overflowing the stack) on collections with many keys.
 - `PutMultipleVersions`, `PutMultipleKeysWithMultipleVersions`, `DeleteMultipleVersions` and `DeleteAllByPrefix` are now atomic: if the request fails, nothing is written.
 - Fixed a bug where the pagination for `GetMultipleKeys` could lead to an endless loop if some keys are prefixes of others. [#38](https://github.com/scalableminds/fossildb/pull/38)
 - Empty entries are now removed in the response of `GetMultipleKeysByListWithMultipleVersions`. Those could previously occur if no versions matched the requested range. [#51](https://github.com/scalableminds/fossildb/pull/51)
