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
 * The table properties of a column family's SST files, by file name. SST files never change, so this reads the
 * properties of all files again only when asked for a file it doesn't know yet, e.g. one that a flush or compaction
 * wrote since. Reading them for every chunk would take long on a large database: each read opens every file whose
 * properties aren't in the table cache.
 *
 * getPropertiesOfTablesInRange would read only the files of a range, but it is broken in all RocksJava versions so
 * far (its native code returns an array instead of a map, see https://github.com/meta/rocksdb/issues/13643).
 */
class TablePropertiesCache(db: RocksDB, handle: ColumnFamilyHandle) {
  private var properties: Map[String, TableProperties] = Map.empty
  private var reads = 0

  /** How often this read the properties of all files so far */
  def readCount: Int = reads

  /** The properties of the files of the given names. Leaves out files that don't exist anymore. */
  def get(fileNames: Iterable[String]): Map[String, TableProperties] = {
    if (!fileNames.forall(properties.contains)) {
      // Replaces the whole map, so it drops the files that were deleted meanwhile
      properties = db.getPropertiesOfAllTables(handle).asScala.map { case (path, p) =>
        Paths.get(path).getFileName.toString -> p
      }.toMap
      reads += 1
    }
    fileNames.flatMap(name => properties.get(name).map(name -> _)).toMap
  }
}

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
 * Before each chunk it compacts, this waits until automatic compactions have caught up, so that it doesn't push the
 * database towards a write stall (see busyReason), but at most maxWaitMillis per chunk. While waiting, it logs the
 * reason once a minute.
 *
 * @param columnFamilies    the column families to compact
 * @param allColumnFamilies all column families of the database, whose backlog of automatic compactions to wait for
 * @param closing           set once the database is closing, then no further chunks are compacted
 * @param closeLock         held for reading while this uses the database, close() takes it for writing, so the
 *                          database isn't closed in between (calls on a closed RocksDB object crash the JVM)
 * @param maxWaitMillis     how long to wait at most before each chunk for automatic compactions to catch up. If they
 *                          don't catch up by then, waiting longer doesn't seem to help, so compact the chunk anyway.
 */
class ChunkedCompaction(db: RocksDB, columnFamilies: Seq[ColumnFamily], allColumnFamilies: Seq[ColumnFamily],
                        chunkBytes: Long, subcompactions: Int, closing: AtomicBoolean, closeLock: ReadWriteLock,
                        pollIntervalMillis: Long = 1000,
                        maxWaitMillis: Long = ChunkedCompaction.defaultMaxWaitMillis) extends LazyLogging {

  private case class FileInfo(level: Int, metaData: SstFileMetaData) {
    def name: String = baseName(metaData.fileName())
    def size: Long = metaData.size()
    def smallestKey: Array[Byte] = metaData.smallestKey()
    def largestKey: Array[Byte] = metaData.largestKey()
  }

  // A chunk from begin to end (None: up to the last key), and the files that keep it from being clean
  private case class Chunk(begin: Option[Array[Byte]], end: Option[Array[Byte]], bottommostFileCount: Int,
                           bottommostBytes: Long, dirty: Seq[(FileInfo, String)], bottommostLevel: Int,
                           description: String)

  def run(): Unit = {
    val start = System.nanoTime()
    columnFamilies.foreach(compactColumnFamily)
    logger.info(s"Compacted ${columnFamilies.map(_.collection).mkString(", ")} in ${formatDuration(System.nanoTime() - start)}")
  }

  private def compactColumnFamily(cf: ColumnFamily): Unit = {
    val start = System.nanoTime()
    val properties = new TablePropertiesCache(db, cf.handle)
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
      val chunk = whileOpen(planChunk(cf, properties, begin))
      val waited = if (chunk.dirty.nonEmpty) waitForAutomaticCompactions() else 0L
      val chunkStart = System.nanoTime()
      if (chunk.dirty.nonEmpty) whileOpen(compactChunk(cf, properties, chunk))
      chunkCount += 1
      if (chunk.dirty.nonEmpty) compactedCount += 1
      processedBytes += chunk.bottommostBytes
      val elapsed = System.nanoTime() - start
      val remaining = if (processedBytes > 0) (elapsed.toDouble * math.max(0L, totalBytes - processedBytes) / processedBytes).toLong else 0L
      val action =
        if (chunk.dirty.isEmpty) "skipped"
        else s"compacted in ${formatDuration(System.nanoTime() - chunkStart)}" +
          (if (waited > 0) s" after waiting ${formatDuration(waited)} for automatic compactions" else "")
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

  private def planChunk(cf: ColumnFamily, properties: TablePropertiesCache, begin: Option[Array[Byte]]): Chunk = {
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
    val dirty = dirtyFiles(cf, properties, overlapping, bottommostLevel)
    Chunk(begin, end, chunkFiles.size, chunkFiles.map(_.size).sum, dirty, bottommostLevel, describe(dirty, overlapping.size))
  }

  // The files may have changed since planChunk (e.g. while waiting), but the key range stays valid
  private def compactChunk(cf: ColumnFamily, properties: TablePropertiesCache, chunk: Chunk): Unit = {
    // A manual compaction compacts each level into the next one, and finally the bottommost level into itself.
    // That last step is only needed if bottommost files themselves are dirty, the files that the level above
    // compacts into the bottommost level are rewritten anyway.
    val bottommostDirty = chunk.dirty.exists(_._1.level == chunk.bottommostLevel)
    compactRange(cf, chunk.begin, chunk.end,
      if (bottommostDirty) CompactRangeOptions.BottommostLevelCompaction.kForceOptimized
      else CompactRangeOptions.BottommostLevelCompaction.kSkip)
    if (!bottommostDirty) {
      // Except if a file overlaps no file of the next level: then the compaction moves it there as it is, without
      // rewriting it (a trivial move), down to the bottommost level, where kSkip leaves it. So compact the dirty
      // files that still exist again, now through the bottommost level, only their own key range.
      val dirtyNames = chunk.dirty.map(_._1.name).toSet
      val files = levelFiles(cf)
      val bottommostLevel = files.map(_.level).maxOption.getOrElse(0)
      dirtyFiles(cf, properties, files.filter(file => dirtyNames.contains(file.name)), bottommostLevel)
        .filter { case (_, reason) => reason != changedMeanwhile }
        .foreach { case (file, reason) =>
          logger.info(s"${cf.collection}: L${file.level} ${file.name} ($reason) was moved down without being " +
            "rewritten, compacting it again")
          compactRange(cf, Some(file.smallestKey), Some(file.largestKey), CompactRangeOptions.BottommostLevelCompaction.kForceOptimized)
        }
    }
  }

  private def compactRange(cf: ColumnFamily, begin: Option[Array[Byte]], end: Option[Array[Byte]],
                           bottommostCompaction: CompactRangeOptions.BottommostLevelCompaction): Unit =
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

  // Returns how long it waited, in nanoseconds. Doesn't hold closeLock while sleeping, so close() isn't delayed.
  private def waitForAutomaticCompactions(): Long = {
    val start = System.nanoTime()
    val maxWait = TimeUnit.MILLISECONDS.toNanos(maxWaitMillis)
    var lastLog: Option[Long] = None
    var reason = whileOpen(busyReason())
    while (reason.isDefined && System.nanoTime() - start < maxWait) {
      if (lastLog.forall(System.nanoTime() - _ >= TimeUnit.MINUTES.toNanos(1))) {
        val waitedSoFar = if (lastLog.isDefined) s", waited ${formatDuration(System.nanoTime() - start)} so far" else ""
        logger.info(s"Waiting before the next chunk until automatic compactions catch up: ${reason.get}$waitedSoFar")
        lastLog = Some(System.nanoTime())
      }
      Thread.sleep(pollIntervalMillis)
      reason = whileOpen(busyReason())
    }
    reason.foreach(r => logger.warn(s"Automatic compactions didn't catch up within ${formatDuration(maxWait)}, " +
      s"compacting the next chunk anyway: $r"))
    if (lastLog.isDefined || reason.isDefined) System.nanoTime() - start else 0L
  }

  /**
   * Why compacting a chunk now could push the database towards a write stall, if it could. RocksDB stalls writes
   * when level 0 reaches level0_slowdown_writes_trigger files (20 by default) or the estimated bytes that automatic
   * compactions still have to compact reach soft_pending_compaction_bytes_limit (64 GB by default), in any column
   * family. A chunk's compaction takes compaction slots and, while it compacts level 0, keeps automatic compactions
   * from compacting level 0. So wait while writes are already stalled, or either value is at half its limit.
   *
   * Column families with disable_auto_compactions don't count: RocksDB doesn't stall their writes because of level
   * 0 or pending bytes, and waiting wouldn't reduce them.
   */
  private def busyReason(): Option[String] = {
    lazy val delayedWriteRate = db.getLongProperty("rocksdb.actual-delayed-write-rate")
    if (db.getLongProperty("rocksdb.is-write-stopped") > 0) Some("writes are stopped")
    else if (delayedWriteRate > 0) Some(s"writes are slowed down to ${formatBytes(delayedWriteRate)}/s")
    else allColumnFamilies.iterator.filterNot(_.options.disableAutoCompactions()).flatMap { cf =>
      val level0Files = db.getProperty(cf.handle, "rocksdb.num-files-at-level0").toLong
      val level0Limit = cf.options.level0SlowdownWritesTrigger()
      val pendingBytes = db.getLongProperty(cf.handle, "rocksdb.estimate-pending-compaction-bytes")
      val pendingLimit = cf.options.softPendingCompactionBytesLimit()
      if (level0Limit > 0 && level0Files >= math.max(1, level0Limit / 2))
        Some(s"${cf.collection} has $level0Files level-0 files, writes slow down at $level0Limit")
      else if (pendingLimit > 0 && pendingBytes >= pendingLimit / 2)
        Some(s"${cf.collection} has ${formatBytes(pendingBytes)} of pending compactions, writes slow down at " +
          formatBytes(pendingLimit))
      else None
    }.nextOption()
  }

  // At least one file, then more until the chunk has chunkBytes
  private def takeChunk(files: Seq[FileInfo]): Seq[FileInfo] = {
    val sizesBefore = files.scanLeft(0L)(_ + _.size)
    files.zip(sizesBefore).takeWhile { case (_, sizeBefore) => sizeBefore < chunkBytes }.map(_._1)
  }

  private val changedMeanwhile = "changed meanwhile"

  // The files that keep the chunk from being clean, with the reason
  private def dirtyFiles(cf: ColumnFamily, properties: TablePropertiesCache, files: Seq[FileInfo],
                         bottommostLevel: Int): Seq[(FileInfo, String)] = {
    val propertiesByName = if (files.isEmpty) Map.empty[String, TableProperties] else properties.get(files.map(_.name))
    files.flatMap { file =>
      propertiesByName.get(file.name) match {
        // Deleted by another compaction since levelFiles, check the chunk anyway
        case None => Some(file -> changedMeanwhile)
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

  // About 10 files with the target file size of 1 GiB
  val defaultChunkBytes: Long = 10L * 1024 * 1024 * 1024

  val defaultMaxWaitMillis: Long = TimeUnit.MINUTES.toMillis(10)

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
