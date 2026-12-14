package com.scalableminds.fossildb.db

import com.typesafe.scalalogging.LazyLogging
import org.rocksdb._

import java.nio.charset.StandardCharsets
import java.nio.file.Paths
import java.util.Arrays
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.locks.ReadWriteLock
import scala.jdk.CollectionConverters.{ListHasAsScala, MapHasAsScala}
import scala.util.Using

case class ColumnFamily(collection: String, handle: ColumnFamilyHandle, options: ColumnFamilyOptions)

/**
 * Compacts all data of the given column families into the bottommost level, one key range (chunk) at a time.
 *
 * A single CompactRange over a whole large column family runs for hours. Meanwhile, it holds compaction slots that
 * automatic compactions need, so level-0 files pile up and RocksDB stalls writes, and it needs free disk space for
 * almost the whole column family. Here, each chunk covers about chunkBytes of the bottommost level (plus whatever
 * the upper levels hold in its key range). Each chunk is compacted through all levels into the bottommost one, which
 * rewrites its files with the current options (e.g. compression) and drops deleted entries together with their
 * deletion markers, as they meet there. Between chunks, automatic compactions get their slots back.
 *
 * Chunks whose files are all clean are skipped: no deletion markers, and the compression the options want for their
 * level. So a second call does almost nothing, and an interrupted call continues where it stopped, apart from chunks
 * that changed meanwhile. This does not detect entries that a second put of the same key overwrote, they stay until
 * a compaction picks up their files.
 *
 * Chunk boundaries are read again from the current files before each chunk, as compactions change them. Chunks are
 * inclusive key ranges, the next one starts right after the end of the previous one (end + 0x00, the next larger
 * key), the first and last one are open, so together they cover all keys.
 *
 * @param closing   set once the database is closing, then no further chunks are compacted
 * @param closeLock held for reading while this uses the database, close() takes it for writing, so the database
 *                  isn't closed in between (calls on a closed RocksDB object crash the JVM)
 */
class ChunkedCompaction(db: RocksDB, columnFamilies: Seq[ColumnFamily], chunkBytes: Long, subcompactions: Int,
                        closing: AtomicBoolean, closeLock: ReadWriteLock) extends LazyLogging {

  private case class FileInfo(level: Int, metaData: SstFileMetaData) {
    def name: String = baseName(metaData.fileName())
    def size: Long = metaData.size()
    def smallestKey: Array[Byte] = metaData.smallestKey()
    def largestKey: Array[Byte] = metaData.largestKey()
  }

  // The result of one chunk
  private case class Chunk(end: Option[Array[Byte]], bottommostFileCount: Int, bottommostBytes: Long,
                           compacted: Boolean, description: String)

  def run(): Unit = {
    val start = System.nanoTime()
    columnFamilies.foreach(compactColumnFamily)
    logger.info(s"Compacted ${columnFamilies.map(_.collection).mkString(", ")} in ${formatDuration(System.nanoTime() - start)}")
  }

  private def compactColumnFamily(cf: ColumnFamily): Unit = {
    val start = System.nanoTime()
    // Data in the memtable isn't part of any file yet, e.g. recent deletions
    whileOpen(Using.resource(new FlushOptions().setWaitForFlush(true))(db.flush(_, cf.handle)))
    val totalBytes = whileOpen(bottommostFiles(levelFiles(cf)).map(_.size).sum)
    logger.info(s"${cf.collection}: compacting ${formatBytes(totalBytes)} in the bottommost level, in chunks of about " +
      s"${formatBytes(chunkBytes)}")
    var begin: Option[Array[Byte]] = None
    var processedBytes = 0L
    var chunkCount = 0
    var compactedCount = 0
    var done = false
    while (!done) {
      val chunkStart = System.nanoTime()
      val chunk = whileOpen(compactChunk(cf, begin))
      chunkCount += 1
      if (chunk.compacted) compactedCount += 1
      processedBytes += chunk.bottommostBytes
      val elapsed = System.nanoTime() - start
      val remaining = if (processedBytes > 0) (elapsed.toDouble * math.max(0L, totalBytes - processedBytes) / processedBytes).toLong else 0L
      val action = if (chunk.compacted) s"compacted in ${formatDuration(System.nanoTime() - chunkStart)}" else "skipped"
      logger.info(s"${cf.collection}: chunk $chunkCount ${formatRange(begin, chunk.end)} (${chunk.bottommostFileCount} " +
        s"bottommost files, ${formatBytes(chunk.bottommostBytes)}) $action, ${chunk.description}. Progress: " +
        s"${formatBytes(processedBytes)}/${formatBytes(totalBytes)}" +
        s"${if (totalBytes > 0) s" (${math.min(100L, processedBytes * 100 / totalBytes)}%)" else ""}, " +
        s"${formatDuration(elapsed)} elapsed, about ${formatDuration(remaining)} left")
      chunk.end match {
        case Some(end) => begin = Some(Arrays.copyOf(end, end.length + 1)) // end + 0x00, the next larger key
        case None => done = true
      }
    }
    logger.info(s"${cf.collection}: compacted $compactedCount of $chunkCount chunks, skipped the clean ones, in " +
      s"${formatDuration(System.nanoTime() - start)}")
  }

  private def compactChunk(cf: ColumnFamily, begin: Option[Array[Byte]]): Chunk = {
    val files = levelFiles(cf)
    val bottommostLevel = files.map(_.level).maxOption.getOrElse(0)
    val bottommost = bottommostFiles(files)
    // Files of level 1 and below are sorted by key and don't overlap. Level-0 files may overlap each other, so if
    // there is no other level, they are compacted as one chunk.
    val (chunkFiles, end) =
      if (bottommostLevel == 0) (bottommost, None)
      else {
        val remaining = bottommost.filter(file => begin.forall(compare(file.largestKey, _) >= 0))
        val taken = takeChunk(remaining)
        (taken, if (taken.size < remaining.size) Some(taken.last.largestKey) else None)
      }
    val overlapping = files.filter(file =>
      begin.forall(compare(file.largestKey, _) >= 0) && end.forall(compare(file.smallestKey, _) <= 0))
    val dirty = dirtyFiles(cf, overlapping, bottommostLevel)
    val chunk = Chunk(end, chunkFiles.size, chunkFiles.map(_.size).sum, compacted = dirty.nonEmpty, describe(dirty, overlapping.size))
    if (dirty.nonEmpty) {
      // A manual compaction compacts each level into the next one, and finally the bottommost level into itself.
      // That last step is only needed if bottommost files themselves are dirty, the files that the level above
      // compacts into the bottommost level are rewritten anyway.
      val bottommostCompaction =
        if (dirty.exists(_._1.level == bottommostLevel)) CompactRangeOptions.BottommostLevelCompaction.kForceOptimized
        else CompactRangeOptions.BottommostLevelCompaction.kSkip
      Using.resource(new CompactRangeOptions()
        .setBottommostLevelCompaction(bottommostCompaction)
        // Let automatic compactions run meanwhile, otherwise they wait for the whole chunk and level 0 piles up
        .setExclusiveManualCompaction(false)
        // Wait instead of compacting if that would stall writes (the default)
        .setAllowWriteStall(false)
        .setMaxSubcompactions(subcompactions)) { compactRangeOptions =>
        try db.compactRange(cf.handle, begin.orNull, end.orNull, compactRangeOptions) catch {
          case e: RocksDBException if closing.get() || Option(e.getStatus).map(_.getCode).contains(Status.Code.ShutdownInProgress) =>
            throw new Exception("Compaction aborted because the database is closing", e)
        }
      }
    }
    chunk
  }

  // At least one file, then more until the chunk has chunkBytes
  private def takeChunk(files: Seq[FileInfo]): Seq[FileInfo] = {
    val sizesBefore = files.scanLeft(0L)(_ + _.size)
    files.zip(sizesBefore).takeWhile { case (_, sizeBefore) => sizeBefore < chunkBytes }.map(_._1)
  }

  // The files that keep the chunk from being clean, with the reason
  private def dirtyFiles(cf: ColumnFamily, files: Seq[FileInfo], bottommostLevel: Int): Seq[(FileInfo, String)] =
    if (files.isEmpty) Seq.empty
    else {
      // getPropertiesOfTablesInRange would read only the files of the chunk, but it is broken in all RocksJava
      // versions so far (its native code returns an array instead of a map, see
      // https://github.com/meta/rocksdb/issues/13643). The properties are cached, and reading them for all files
      // takes much less time than compacting a chunk.
      val properties = db.getPropertiesOfAllTables(cf.handle).asScala.map { case (path, p) => baseName(path) -> p }.toMap
      files.flatMap { file =>
        properties.get(file.name) match {
          // Just written or deleted by another compaction, check the chunk anyway
          case None => Some(file -> "changed meanwhile")
          case Some(p) if p.getNumDeletions > 0 || p.getNumRangeDeletions > 0 =>
            Some(file -> s"${p.getNumDeletions + p.getNumRangeDeletions} deletion markers")
          case Some(p) =>
            val compression = RocksDBStore.compressionName(p)
            Option.when(ChunkedCompaction.needsRewrite(cf.options, compression, file.level == bottommostLevel))(file -> s"$compression compression")
        }
      }
    }

  private def describe(dirty: Seq[(FileInfo, String)], fileCount: Int): String =
    if (dirty.isEmpty) s"all $fileCount files clean"
    else s"${dirty.size} of $fileCount files dirty: " + dirty.take(5).map { case (file, reason) =>
      s"L${file.level} ${file.name} ($reason)"
    }.mkString(", ") + (if (dirty.size > 5) ", …" else "")

  private def levelFiles(cf: ColumnFamily): Seq[FileInfo] =
    db.getColumnFamilyMetaData(cf.handle).levels().asScala.toSeq.flatMap(level =>
      level.files().asScala.map(FileInfo(level.level(), _)))

  private def bottommostFiles(files: Seq[FileInfo]): Seq[FileInfo] =
    files.map(_.level).maxOption.map(bottommost => files.filter(_.level == bottommost).sortWith((a, b) =>
      compare(a.smallestKey, b.smallestKey) < 0)).getOrElse(Seq.empty)

  private def whileOpen[T](block: => T): T = {
    closeLock.readLock().lock()
    try {
      if (closing.get()) throw new Exception("Compaction aborted because the database is closing")
      block
    } finally {
      closeLock.readLock().unlock()
    }
  }

  // RocksDB's default comparator, bytewise
  private def compare(a: Array[Byte], b: Array[Byte]): Int = Arrays.compareUnsigned(a, b)

  private def baseName(path: String): String = Paths.get(path).getFileName.toString

  private def formatRange(begin: Option[Array[Byte]], end: Option[Array[Byte]]): String = {
    def formatKey(key: Array[Byte]): String = {
      val text = new String(key, StandardCharsets.UTF_8)
      if (text.length > 60) text.take(60) + "…" else text
    }
    // A chunk begins right after the end of the previous one (end + 0x00), so show that end, exclusive
    val from = begin.map(key => s"(${formatKey(key.dropRight(1))}").getOrElse("[start")
    s"$from … ${end.map(formatKey).getOrElse("end")}]"
  }

  private def formatBytes(bytes: Long): String =
    if (bytes >= 1000L * 1000 * 1000) f"${bytes / 1e9}%.1f GB" else s"${bytes / 1000000} MB"

  private def formatDuration(nanos: Long): String = {
    val seconds = TimeUnit.NANOSECONDS.toSeconds(nanos)
    if (seconds >= 3600) f"${seconds / 3600}h ${seconds % 3600 / 60}%02dm"
    else if (seconds >= 60) f"${seconds / 60}m ${seconds % 60}%02ds"
    else f"${nanos / 1e9}%.1fs"
  }
}

object ChunkedCompaction {

  // As written to the table properties of SST files, see RocksDBStore.compressionName
  private val compressionNames: Map[CompressionType, String] = Map(
    CompressionType.NO_COMPRESSION -> "NoCompression",
    CompressionType.SNAPPY_COMPRESSION -> "Snappy",
    CompressionType.ZLIB_COMPRESSION -> "Zlib",
    CompressionType.BZLIB2_COMPRESSION -> "BZip2",
    CompressionType.LZ4_COMPRESSION -> "LZ4",
    CompressionType.LZ4HC_COMPRESSION -> "LZ4HC",
    CompressionType.XPRESS_COMPRESSION -> "Xpress",
    CompressionType.ZSTD_COMPRESSION -> "ZSTD"
  )

  /**
   * Whether a file has a compression that a compaction into its level would not use with the given options.
   * In the bottommost level, that is the bottommost compression, if set. Elsewhere, it is any of the configured
   * compressions: RocksDB chooses the one of a level from compression_per_level relative to the current base level,
   * which isn't known here, and only outdated compressions (e.g. snappy from older FossilDB versions) matter anyway.
   *
   * RocksDB stores a block uncompressed if compression doesn't pay off, and since RocksDB 10, files list only the
   * compression types they actually use (RocksDBStore.compressionName joins several with "+"). A file of
   * incompressible data reports no compression, and rewriting it wouldn't change that, so that is fine everywhere.
   *
   * @param fileCompression as returned by RocksDBStore.compressionName
   */
  def needsRewrite(options: ColumnFamilyOptions, fileCompression: String, isBottommost: Boolean): Boolean = {
    val bottommost = Some(options.bottommostCompressionType()).filter(_ != CompressionType.DISABLE_COMPRESSION_OPTION)
    val expected =
      if (isBottommost && bottommost.isDefined) bottommost.toSeq
      else {
        // RocksDB ignores compression if compression_per_level is set
        val perLevel = options.compressionPerLevel().asScala.toSeq
        (if (perLevel.nonEmpty) perLevel else Seq(options.compressionType())) ++ bottommost
      }
    val expectedNames = expected.flatMap(compressionNames.get).toSet + "NoCompression"
    !fileCompression.split('+').forall(expectedNames.contains)
  }
}
