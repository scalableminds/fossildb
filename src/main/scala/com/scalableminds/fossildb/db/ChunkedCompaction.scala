package com.scalableminds.fossildb.db

import com.scalableminds.fossildb.db.Formatter.{formatBytes, formatDuration, formatKeyRange}
import com.typesafe.scalalogging.LazyLogging
import org.rocksdb.*

import java.nio.file.Paths
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.locks.ReadWriteLock
import scala.jdk.CollectionConverters.{ListHasAsScala, MapHasAsScala}
import scala.util.Using

case class ColumnFamily(collection: String, handle: ColumnFamilyHandle, options: ColumnFamilyOptions)

/**
 * The table properties of a column family's SST files, by file name. SST files never change, so this reads the
 * properties of all files again only when asked for a file it doesn't know yet, e.g. one that a flush or compaction
 * wrote since.
 *
 * getPropertiesOfTablesInRange would read only the files of a range, but it is broken in all RocksJava versions so
 * far (its native code returns an array instead of a map, see https://github.com/meta/rocksdb/issues/13643).
 */
class TablePropertiesCache(db: RocksDB, handle: ColumnFamilyHandle) {
  private var properties: Map[String, TableProperties] = Map.empty
  private var reads = 0

  /** Just for the tests: How often this read the properties of all files so far */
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
 * Chunks whose files are all clean are skipped, making this resumable.
 *
 * Chunk boundaries are read again from the current files before each chunk, as compactions change them. Chunks are
 * inclusive key ranges, the next one starts right after the end of the previous one (end + 0x00, the next larger
 * key), the first and last one are open, so together they cover all keys.
 *
 * Before each chunk it compacts, this waits until automatic compactions have caught up, so that it doesn't push the
 * database towards a write stall, but at most maxWaitMillis per chunk.
 */
class ChunkedCompaction(db: RocksDB, columnFamilies: Seq[ColumnFamily], allColumnFamilies: Seq[ColumnFamily],
                        chunkBytes: Long, subcompactions: Int, dbIsClosing: AtomicBoolean, closeLock: ReadWriteLock,
                        pollIntervalMillis: Long = 1000,
                        maxWaitMillis: Long = ChunkedCompaction.defaultMaxWaitMillis) extends LazyLogging {

  private case class SstFileInfo(level: Int, metaData: SstFileMetaData) {
    def name: String = baseName(metaData.fileName())
    def size: Long = metaData.size()
    def smallestKey: Array[Byte] = metaData.smallestKey()
    def largestKey: Array[Byte] = metaData.largestKey()
  }

  // A chunk from begin to end (None: up to the last key), and the files that keep it from being clean
  private case class Chunk(begin: Option[Array[Byte]], end: Option[Array[Byte]], bottommostFileCount: Int,
                           bottommostBytes: Long, dirtyFiles: Seq[(SstFileInfo, String)], bottommostLevel: Int,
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
    whileDbIsOpen(Using.resource(new FlushOptions().setWaitForFlush(true))(db.flush(_, cf.handle)))
    val totalBytes = whileDbIsOpen(bottommostFiles(levelFiles(cf)).map(_.size).sum)
    logger.info(s"${cf.collection}: compacting ${formatBytes(totalBytes)} in the bottommost level, in chunks of about " +
      s"${formatBytes(chunkBytes)}")
    var begin: Option[Array[Byte]] = None
    var processedBytes = 0L
    var chunkCount = 0
    var compactedCount = 0
    var done = false
    while (!done) {
      val chunk = whileDbIsOpen(planChunk(cf, properties, begin))
      chunkCount += 1
      processedBytes += chunk.bottommostBytes
      if (chunk.dirtyFiles.isEmpty) logProgress(cf, start, chunk, chunkCount, processedBytes, totalBytes, None)
      else {
        val waited = waitForAutomaticCompactions()
        val chunkStart = System.nanoTime()
        whileDbIsOpen(compactChunk(cf, properties, chunk))
        compactedCount += 1
        logProgress(cf, start, chunk, chunkCount, processedBytes, totalBytes, Some((waited, System.nanoTime() - chunkStart)))
      }
      chunk.end match {
        case Some(end) => begin = Some(java.util.Arrays.copyOf(end, end.length + 1)) // end + 0x00, the next larger key
        case None => done = true
      }
    }
    logger.info(s"${cf.collection}: compacted $compactedCount of $chunkCount chunks, skipped the clean ones, in " +
      s"${formatDuration(System.nanoTime() - start)}")
  }

  /**
   * @param processedBytes bottommost bytes of the chunks so far, including this one
   * @param compaction     how long it waited for automatic compactions and then compacted the chunk, in
   *                       nanoseconds, or None if the chunk was clean and skipped
   */
  private def logProgress(cf: ColumnFamily, start: Long, chunk: Chunk, chunkNumber: Int, processedBytes: Long,
                          totalBytes: Long, compaction: Option[(Long, Long)]): Unit = {
    val elapsed = System.nanoTime() - start
    val remaining = if (processedBytes > 0) (elapsed.toDouble * math.max(0L, totalBytes - processedBytes) / processedBytes).toLong else 0L
    val action = compaction match {
      case None => "skipped"
      case Some((waited, compacted)) =>
        s"compacted in ${formatDuration(compacted)}" +
          (if (waited > 0) s" after waiting ${formatDuration(waited)} for automatic compactions" else "")
    }
    logger.info(s"${cf.collection}: chunk $chunkNumber ${formatKeyRange(chunk.begin, chunk.end)} (${chunk.bottommostFileCount} " +
      s"bottommost files, ${formatBytes(chunk.bottommostBytes)}) $action, ${chunk.description}. Progress: " +
      s"${formatBytes(processedBytes)}/${formatBytes(totalBytes)}" +
      s"${if (totalBytes > 0) s" (${math.min(100L, processedBytes * 100 / totalBytes)}%)" else ""}, " +
      s"${formatDuration(elapsed)} elapsed, about ${formatDuration(remaining)} left")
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
        val remaining = bottommost.filter(file => begin.forall(compareKeys(file.largestKey, _) >= 0))
        val taken = takeChunk(remaining)
        (taken, if (taken.size < remaining.size) Some(taken.last.largestKey) else None)
      }
    val overlappingFiles = files.filter(file =>
      begin.forall(compareKeys(file.largestKey, _) >= 0) && end.forall(compareKeys(file.smallestKey, _) <= 0))
    val dirty = dirtyFiles(cf, properties, overlappingFiles, bottommostLevel)
    Chunk(begin, end, chunkFiles.size, chunkFiles.map(_.size).sum, dirty, bottommostLevel, describe(dirty, overlappingFiles.size))
  }

  // The files may have changed since planChunk (e.g. while waiting), but the key range stays valid
  private def compactChunk(cf: ColumnFamily, properties: TablePropertiesCache, chunk: Chunk): Unit = {
    // A manual compaction compacts each level into the next one, and finally the bottommost level into itself.
    // That last step is only needed if bottommost files themselves are dirty, the files that the level above
    // compacts into the bottommost level are rewritten anyway.
    val bottommostHasDirtyFiles = chunk.dirtyFiles.exists(_._1.level == chunk.bottommostLevel)
    compactRange(cf, chunk.begin, chunk.end,
      if (bottommostHasDirtyFiles) CompactRangeOptions.BottommostLevelCompaction.kForceOptimized
      else CompactRangeOptions.BottommostLevelCompaction.kSkip)
    if (!bottommostHasDirtyFiles) {
      // Except if a file overlaps no file of the next level: then the compaction moves it there as it is, without
      // rewriting it (a trivial move), down to the bottommost level, where kSkip leaves it. So compact the dirty
      // files that still exist again, now through the bottommost level, only their own key range.
      val dirtyFileNames = chunk.dirtyFiles.map(_._1.name).toSet
      val allLevelFiles = levelFiles(cf)
      val bottommostLevel = allLevelFiles.map(_.level).maxOption.getOrElse(0)
      dirtyFiles(cf, properties, allLevelFiles.filter(file => dirtyFileNames.contains(file.name)), bottommostLevel)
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
      try {
        db.compactRange(cf.handle, begin.orNull, end.orNull, compactRangeOptions)
      } catch {
        case e: RocksDBException if dbIsClosing.get() || Option(e.getStatus).map(_.getCode).contains(Status.Code.ShutdownInProgress) =>
          throw new Exception("Compaction aborted because the database is closing", e)
      }
    }

  // Returns how long it waited, in nanoseconds. Doesn't hold closeLock while sleeping, so close() isn't delayed.
  private def waitForAutomaticCompactions(): Long = {
    val start = System.nanoTime()
    val maxWait = TimeUnit.MILLISECONDS.toNanos(maxWaitMillis)
    var lastLog: Option[Long] = None
    var reason = whileDbIsOpen(getBusyReasonOpt())
    while (reason.isDefined && System.nanoTime() - start < maxWait) {
      if (lastLog.forall(System.nanoTime() - _ >= TimeUnit.MINUTES.toNanos(1))) {
        val waitedSoFar = if (lastLog.isDefined) s", waited ${formatDuration(System.nanoTime() - start)} so far" else ""
        logger.info(s"Waiting before the next chunk until automatic compactions catch up: ${reason.get}$waitedSoFar")
        lastLog = Some(System.nanoTime())
      }
      Thread.sleep(pollIntervalMillis)
      reason = whileDbIsOpen(getBusyReasonOpt())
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
  private def getBusyReasonOpt(): Option[String] = {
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
  private def takeChunk(files: Seq[SstFileInfo]): Seq[SstFileInfo] = {
    val sizesBefore = files.scanLeft(0L)(_ + _.size)
    files.zip(sizesBefore).takeWhile { case (_, sizeBefore) => sizeBefore < chunkBytes }.map(_._1)
  }

  private val changedMeanwhile = "changed meanwhile"

  // The files that keep the chunk from being clean, with the reason
  private def dirtyFiles(cf: ColumnFamily, properties: TablePropertiesCache, files: Seq[SstFileInfo],
                         bottommostLevel: Int): Seq[(SstFileInfo, String)] = {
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

  private def describe(dirty: Seq[(SstFileInfo, String)], fileCount: Int): String =
    if (dirty.isEmpty) s"all $fileCount files clean"
    else s"${dirty.size} of $fileCount files dirty: " + dirty.take(5).map { case (file, reason) =>
      s"L${file.level} ${file.name} ($reason)"
    }.mkString(", ") + (if (dirty.size > 5) ", …" else "")

  private def levelFiles(cf: ColumnFamily): Seq[SstFileInfo] =
    db.getColumnFamilyMetaData(cf.handle).levels().asScala.toSeq.flatMap(level =>
      level.files().asScala.map(SstFileInfo(level.level(), _)))

  private def bottommostFiles(files: Seq[SstFileInfo]): Seq[SstFileInfo] =
    files.map(_.level).maxOption.map(bottommost => files.filter(_.level == bottommost).sortWith((a, b) =>
      compareKeys(a.smallestKey, b.smallestKey) < 0)).getOrElse(Seq.empty)

  private def whileDbIsOpen[T](block: => T): T = {
    closeLock.readLock().lock()
    try {
      if (dbIsClosing.get()) throw new Exception("Compaction aborted because the database is closing")
      block
    } finally {
      closeLock.readLock().unlock()
    }
  }

  // RocksDB's default comparator, bytewise
  private def compareKeys(a: Array[Byte], b: Array[Byte]): Int = java.util.Arrays.compareUnsigned(a, b)

  private def baseName(path: String): String = Paths.get(path).getFileName.toString
}

object ChunkedCompaction {

  // About 10 files with the target file size of 1 GiB
  val defaultChunkBytes: Long = 10L * 1024 * 1024 * 1024

  private val defaultMaxWaitMillis: Long = TimeUnit.MINUTES.toMillis(10)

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
