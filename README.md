# <img src="logo.svg" alt="FossilDB" width="200">

Versioned Key-Value Store with RocksDB backend and gRPC API

[![CircleCI](https://dl.circleci.com/status-badge/img/gh/scalableminds/fossildb/tree/master.svg?style=svg)](https://dl.circleci.com/status-badge/redirect/gh/scalableminds/fossildb/tree/master)

## Installation & Usage
You can download the [executable jar](https://github.com/scalableminds/fossildb/releases/latest),
```
java -jar fossildb.jar -c default
```
or use a [docker image](https://hub.docker.com/r/scalableminds/fossildb/tags) and run
```
docker run scalableminds/fossildb:master fossildb -c default
```

For further options, see `help`:
```
  -p, --port <num>         port to listen on. Default: 7155
  -d, --dataDir <path>     database directory. Default: data
  -b, --backupDir <path>   backup directory. Default: backup
  -c, --columnFamilies <cf1>,<cf2>...
                           column families of the database (created if there is no db yet)
  -r, --rocksOptionsFile <filepath>
                           rocksdb options file. Default: None
  --blockCacheSizeMB <MB>  size of the block cache shared by all column families, in MB (10^6 bytes). Has no effect if --rocksOptionsFile is set, then the table options from that file apply. Default: 512
  --maxBackgroundJobs <num>
                           maximum number of concurrent background compactions and flushes (rocksdb max_background_jobs). Overrides the value from --rocksOptionsFile. Default: the value from --rocksOptionsFile if set, else 8
```

## RocksDB Options File
With `--rocksOptionsFile`, collections are **not** stored in the column families of the same name.
FossilDB opens the column families listed in the options file first (in file order, usually starting with `default`),
followed by all collections given with `-c`. The n-th collection in `-c` then uses the n-th of these column families.

For example, with an options file that only lists `default` and `-c collectionA,collectionB`,
`collectionA` is stored in the column family `default` and `collectionB` in the column family `collectionA`.

This mapping is kept for compatibility with existing databases. To keep reading the same data:
 - Always start the database with the same options file, or one that lists the same column families in the same order.
 - Do not reorder or remove collections in `-c`.
 - Do not drop `--rocksOptionsFile` for a database that was created with it, or vice versa.
 - Tools like `ldb` show the column family names, not the collection names.

## Compression
SST files are compressed with lz4, and with zstd for the bottommost level, which holds most of the data.
This applies to column families that are not configured via `--rocksOptionsFile`.

Older FossilDB versions used snappy for all levels. When opening such a database, the existing snappy files
stay readable and new files use lz4/zstd, so the database contains a mix of both. Old files are only converted
when a compaction rewrites them, which may never happen for data that isn't written anymore.
To convert all files at once, call [`CompactAllData`](#compactalldata).

## CompactAllData
`CompactAllData` compacts all data of all collections, or of the collection given in the request, into the
bottommost level. This drops deleted entries together with their deletion markers, which frees their space and
speeds up reads that would otherwise skip them, and rewrites old files with the current options, e.g. converts
snappy files to lz4/zstd. The call returns when it is done, the progress is logged.

It works through the key range in chunks, each about 10 GB of the bottommost level plus whatever the upper levels
hold in that range. Each chunk is a separate manual compaction, so it needs free disk space for about one chunk at a
time, and automatic compactions keep running meanwhile. Before each chunk, it waits until automatic compactions
have caught up (writes aren't stalled, and level 0 and the pending compactions are below half of the limits at which
RocksDB slows down writes), so it doesn't cause write stalls, and logs why it waits once a minute. If they haven't
caught up after 10 minutes, it compacts the chunk anyway. Column families with `disable_auto_compactions` don't count
here. Writes continue, but the heavy disk I/O slows down reads and writes, and on large databases it runs for hours.

Chunks whose files are all clean are skipped: no deletion markers, and the current compression (or none, if the
data didn't compress). So calling it again after it was interrupted (e.g. by a restart) continues where it stopped,
and on a clean database it returns quickly. Entries that a second put of the same key and version overwrote are not
detected, they stay until normal compaction picks up their files.

After deleting many entries (e.g. with `DeleteMultipleVersions` or `DeleteAllByPrefix`), call `CompactAllData` to
free their space. Until then, the deleted entries and their deletion markers stay on disk.

## API
FossilDB can be used via its [gRPC API](src/main/protobuf/fossildbapi.proto).
