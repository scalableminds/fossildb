package com.scalableminds.fossildb

import com.scalableminds.fossildb.db.{ChunkedCompaction, ColumnFamily, RocksDBStore, StoreManager, TablePropertiesCache, VersionedKey}
import org.rocksdb.{ColumnFamilyDescriptor, ColumnFamilyHandle, ColumnFamilyOptions, CompactRangeOptions, CompactionJobInfo, CompactionOptions, CompressionType, DBOptions, FlushOptions, RocksDB, TableProperties}
import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec

import java.io.File
import java.nio.charset.StandardCharsets
import java.nio.file.Paths
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.locks.ReentrantReadWriteLock
import scala.concurrent.duration.DurationInt
import scala.concurrent.{Await, ExecutionContext, Future}
import scala.jdk.CollectionConverters.{ListHasAsScala, MapHasAsScala, SeqHasAsJava}
import scala.util.{Random, Using}

class CompactAllDataSuite extends AnyFlatSpec with BeforeAndAfterEach with TestHelpers {

  private val testTempDir = "testDataCompactAllData"
  private val dataDir = Paths.get(testTempDir, "data")
  private val backupDir = Paths.get(testTempDir, "backup")

  private val collectionA = "collectionA"
  private val collectionB = "collectionB"
  private val collections = List(collectionA, collectionB)

  private val keyCount = 3000
  private val valueSize = 1000
  // Small files, so that the test data spreads over many of them (about 45 per collection). Tests through
  // StoreManager use the default chunk size, so each collection is one chunk. Tests that need several chunks use
  // ChunkedCompaction directly, with small chunks.
  private val targetFileSize = 64L * 1024
  private val chunkBytes = 300L * 1000

  private case class SstFile(collection: String, level: Int, name: String, smallestKey: String, largestKey: String,
                             compression: String, entries: Long, deletions: Long)

  override def beforeEach(): Unit = {
    deleteRecursively(new File(testTempDir))
    new File(testTempDir).mkdir()
  }

  override def afterEach(): Unit = {
    deleteRecursively(new File(testTempDir))
  }

  private def key(i: Int): String = f"key$i%05d"

  private def withRawDB[T](compression: CompressionType, readOnly: Boolean = false)(block: (RocksDB, Seq[ColumnFamilyHandle]) => T): T = {
    RocksDB.loadLibrary()
    dataDir.toFile.mkdirs()
    Using.Manager { use =>
      val columnOptions = use(new ColumnFamilyOptions().setCompressionType(compression).setTargetFileSizeBase(targetFileSize))
      if (compression == CompressionType.LZ4_COMPRESSION) columnOptions.setBottommostCompressionType(CompressionType.ZSTD_COMPRESSION)
      val descriptors = (RocksDB.DEFAULT_COLUMN_FAMILY +: collections.map(_.getBytes)).map(new ColumnFamilyDescriptor(_, columnOptions))
      val handles = new java.util.ArrayList[ColumnFamilyHandle]
      val options = use(new DBOptions().setCreateIfMissing(true).setCreateMissingColumnFamilies(true))
      val db = use(
        if (readOnly) RocksDB.openReadOnly(options, dataDir.toString, descriptors.asJava, handles)
        else RocksDB.open(options, dataDir.toString, descriptors.asJava, handles))
      handles.asScala.foreach(use(_))
      block(db, handles.asScala.toSeq.tail)
    }.get
  }

  // Writes keyCount keys with one version each to both collections, all in the bottommost level
  private def writeTestData(compression: CompressionType): Unit =
    withRawDB(compression) { (db, handles) =>
      val random = new Random(0)
      handles.foreach { handle =>
        (0 until keyCount).foreach { i =>
          db.put(handle, VersionedKey(key(i), 0).toString.getBytes, random.nextBytes(valueSize))
        }
        Using.resource(new CompactRangeOptions().setBottommostLevelCompaction(CompactRangeOptions.BottommostLevelCompaction.kForce)) { options =>
          db.compactRange(handle, null, null, options)
        }
      }
    }

  private def sstFiles(): Seq[SstFile] =
    withRawDB(CompressionType.LZ4_COMPRESSION, readOnly = true) { (db, handles) =>
      collections.zip(handles).flatMap { case (collection, handle) =>
        val properties = db.getPropertiesOfAllTables(handle).asScala.map { case (path, p) => Paths.get(path).getFileName.toString -> p }
        db.getColumnFamilyMetaData(handle).levels().asScala.toSeq.flatMap { level =>
          level.files().asScala.map { file =>
            val name = Paths.get(file.fileName()).getFileName.toString
            val p = properties(name)
            SstFile(collection, level.level(), name, new String(file.smallestKey(), StandardCharsets.UTF_8),
              new String(file.largestKey(), StandardCharsets.UTF_8), RocksDBStore.compressionName(p), p.getNumEntries,
              p.getNumDeletions)
          }
        }
      }
    }

  private def withStoreManager[T](block: StoreManager => T): T = {
    val storeManager = new StoreManager(dataDir, backupDir, collections, None, ConfigDefaults.blockCacheSizeMB)
    try block(storeManager) finally storeManager.close
  }

  private def keysOf(storeManager: StoreManager, collection: String): Seq[String] = {
    val store = storeManager.getStore(collection)
    store.withRawRocksIterator(it => store.listKeys(it, None, None, None)).toSeq
  }

  "needsRewrite" should "accept no compression, and the bottommost compression only in the bottommost level" in {
    Using.resource(new ColumnFamilyOptions().setCompressionType(CompressionType.LZ4_COMPRESSION)
      .setBottommostCompressionType(CompressionType.ZSTD_COMPRESSION)) { options =>
      assert(!ChunkedCompaction.needsRewrite(options, "ZSTD", isBottommost = true))
      assert(!ChunkedCompaction.needsRewrite(options, "NoCompression", isBottommost = true))
      assert(!ChunkedCompaction.needsRewrite(options, "NoCompression+ZSTD", isBottommost = true))
      assert(ChunkedCompaction.needsRewrite(options, "LZ4", isBottommost = true))
      assert(ChunkedCompaction.needsRewrite(options, "Snappy+ZSTD", isBottommost = true))
      assert(!ChunkedCompaction.needsRewrite(options, "LZ4", isBottommost = false))
      assert(!ChunkedCompaction.needsRewrite(options, "ZSTD", isBottommost = false))
      assert(ChunkedCompaction.needsRewrite(options, "Snappy", isBottommost = false))
    }
    // Without a bottommost compression, the bottommost level uses the normal one
    Using.resource(new ColumnFamilyOptions().setCompressionType(CompressionType.SNAPPY_COMPRESSION)) { options =>
      assert(!ChunkedCompaction.needsRewrite(options, "Snappy", isBottommost = true))
      assert(ChunkedCompaction.needsRewrite(options, "ZSTD", isBottommost = true))
    }
    // compression doesn't apply if compression_per_level is set
    Using.resource(new ColumnFamilyOptions().setCompressionType(CompressionType.SNAPPY_COMPRESSION).setCompressionPerLevel(
      java.util.Arrays.asList(CompressionType.NO_COMPRESSION, CompressionType.LZ4_COMPRESSION))) { options =>
      assert(ChunkedCompaction.needsRewrite(options, "Snappy", isBottommost = false))
      assert(!ChunkedCompaction.needsRewrite(options, "LZ4", isBottommost = true))
    }
  }

  "CompactAllData" should "skip chunks that are already clean" in {
    writeTestData(CompressionType.LZ4_COMPRESSION)
    val before = sstFiles()
    assert(before.count(_.collection == collectionA) > 20)
    // Random values don't compress, so some files report no compression
    assert(before.forall(file => file.level == before.map(_.level).max && file.deletions == 0))
    assert(before.map(_.compression).toSet == Set("ZSTD", "NoCompression"))

    withStoreManager(_.compactAllData())

    assert(sstFiles() == before)
  }

  it should "compact only the chunks with deletions, and drop the deleted entries" in {
    writeTestData(CompressionType.LZ4_COMPRESSION)
    val before = sstFiles()
    val deletedKeys = (1500 until 1510).map(key)

    withChunkedCompaction(currentOptions) { (db, columnFamilies, run) =>
      deletedKeys.foreach(k => db.delete(columnFamilies.head.handle, VersionedKey(k, 0).toString.getBytes))
      run()
    }
    withStoreManager(storeManager => assert(keysOf(storeManager, collectionA) == (0 until keyCount).map(key).diff(deletedKeys)))

    val after = sstFiles()
    assert(after.forall(_.deletions == 0))
    assert(after.filter(_.collection == collectionA).map(_.entries).sum == keyCount - deletedKeys.size)
    // The files with the deleted keys were rewritten, but most others are unchanged
    val filesWithDeletedKeys = before.filter(file => file.collection == collectionA &&
      deletedKeys.exists(k => file.smallestKey <= VersionedKey(k, 0).toString && VersionedKey(k, 0).toString <= file.largestKey))
    assert(filesWithDeletedKeys.nonEmpty && filesWithDeletedKeys.forall(file => !after.exists(_.name == file.name)))
    val unchangedA = before.filter(file => file.collection == collectionA && after.contains(file))
    assert(unchangedA.size > before.count(_.collection == collectionA) / 2)
    // collectionB has no deletions
    assert(after.filter(_.collection == collectionB) == before.filter(_.collection == collectionB))
  }

  it should "convert outdated compression in all chunks" in {
    writeTestData(CompressionType.SNAPPY_COMPRESSION)
    assert(sstFiles().count(_.compression == "Snappy") > 40)

    withChunkedCompaction(currentOptions)((_, _, run) => run())
    withStoreManager(storeManager => assert(keysOf(storeManager, collectionB) == (0 until keyCount).map(key)))

    val after = sstFiles()
    assert(after.forall(file => Set("ZSTD", "NoCompression").contains(file.compression)))
    assert(after.filter(_.collection == collectionA).map(_.entries).sum == keyCount)
  }

  it should "compact only the given collection" in {
    writeTestData(CompressionType.SNAPPY_COMPRESSION)

    withStoreManager { storeManager =>
      storeManager.compactAllData(Some(collectionB))
      assertThrows[NoSuchElementException](storeManager.compactAllData(Some("unknownCollection")))
    }

    val after = sstFiles()
    assert(after.filter(_.collection == collectionA).forall(file => Set("Snappy", "NoCompression").contains(file.compression)))
    assert(after.filter(_.collection == collectionB).forall(file => Set("ZSTD", "NoCompression").contains(file.compression)))
  }

  it should "stop without crashing when the database is closed meanwhile" in {
    writeTestData(CompressionType.SNAPPY_COMPRESSION)
    val storeManager = new StoreManager(dataDir, backupDir, collections, None, ConfigDefaults.blockCacheSizeMB)
    val compaction = Future(storeManager.compactAllData())(using ExecutionContext.global)
    Thread.sleep(20)
    storeManager.close
    // Depending on the timing, the compaction finished before, or was aborted
    Await.ready(compaction, 1.minute)
    compaction.value.get.failed.foreach(e => assert(e.getMessage.contains("closing")))

    withStoreManager(storeManager => assert(keysOf(storeManager, collectionA) == (0 until keyCount).map(key)))
  }

  it should "wait while automatic compactions are behind, and stop waiting when the database is closed" in {
    // Small memtables pile up as level-0 files, more than half of the slowdown limit, but too few to trigger an
    // automatic compaction
    val optionsFile = new File(testTempDir, "options.ini")
    writeToFile(optionsFile, "[Version]\n  rocksdb_version=11.8.1\n  options_file_version=1.1\n\n[DBOptions]\n\n" +
      "[CFOptions \"default\"]\n  level0_file_num_compaction_trigger=20\n  level0_slowdown_writes_trigger=20\n" +
      "  write_buffer_size=65536\n\n")
    val storeManager = new StoreManager(dataDir, backupDir, collections, Some(optionsFile.getPath),
      ConfigDefaults.blockCacheSizeMB)
    val store = storeManager.getStore(collectionA)
    val random = new Random(0)
    (0 until 1000).foreach(i => store.put(key(i), 0, random.nextBytes(valueSize)))
    store.withRawRocksIterator(it => (0 until 10).foreach(i => store.deleteMultipleVersions(it, key(i))))

    val compaction = Future(storeManager.compactAllData())(using ExecutionContext.global)
    Thread.sleep(3000)
    assert(!compaction.isCompleted)
    val closeStart = System.nanoTime()
    storeManager.close
    assert(System.nanoTime() - closeStart < 5.seconds.toNanos)
    Await.ready(compaction, 1.minute)
    assert(compaction.value.get.failed.toOption.exists(_.getMessage.contains("closing")))
  }

  // The compression StoreManager uses without an options file
  private def currentOptions(options: ColumnFamilyOptions): ColumnFamilyOptions =
    options.setCompressionType(CompressionType.LZ4_COMPRESSION).setBottommostCompressionType(CompressionType.ZSTD_COMPRESSION)

  // A database with the given options for all column families, used directly by ChunkedCompaction, with small chunks
  private def withChunkedCompaction[T](configure: ColumnFamilyOptions => ColumnFamilyOptions, maxWaitMillis: Long = 60000)
                                      (block: (RocksDB, Seq[ColumnFamily], () => Unit) => T): T = {
    RocksDB.loadLibrary()
    dataDir.toFile.mkdirs()
    Using.Manager { use =>
      val columnOptions = use(configure(new ColumnFamilyOptions().setTargetFileSizeBase(targetFileSize)))
      val descriptors = (RocksDB.DEFAULT_COLUMN_FAMILY +: collections.map(_.getBytes)).map(new ColumnFamilyDescriptor(_, columnOptions))
      val handles = new java.util.ArrayList[ColumnFamilyHandle]
      val options = use(new DBOptions().setCreateIfMissing(true).setCreateMissingColumnFamilies(true))
      val db = use(RocksDB.open(options, dataDir.toString, descriptors.asJava, handles))
      handles.asScala.foreach(use(_))
      val columnFamilies = collections.zip(handles.asScala.toSeq.tail).map { case (collection, handle) =>
        ColumnFamily(collection, handle, columnOptions)
      }
      val compaction = new ChunkedCompaction(db, columnFamilies, columnFamilies, chunkBytes, 1, new AtomicBoolean(false),
        new ReentrantReadWriteLock(), pollIntervalMillis = 100, maxWaitMillis = maxWaitMillis)
      block(db, columnFamilies, () => compaction.run())
    }.get
  }

  private def level0FileCount(db: RocksDB, cf: ColumnFamily): Long = db.getProperty(cf.handle, "rocksdb.num-files-at-level0").toLong

  // Writes 1000 keys to collectionA in memtables of 64 KiB, so they become about 15 level-0 files, and deletes some,
  // so that there is something to compact
  private def writeLevel0Files(db: RocksDB, cf: ColumnFamily): Unit = {
    val random = new Random(0)
    (0 until 1000).foreach(i => db.put(cf.handle, VersionedKey(key(i), 0).toString.getBytes, random.nextBytes(valueSize)))
    (0 until 10).foreach(i => db.delete(cf.handle, VersionedKey(key(i), 0).toString.getBytes))
    Using.resource(new FlushOptions().setWaitForFlush(true))(db.flush(_, cf.handle))
  }

  it should "compact the next chunk anyway once it waited the maximum time" in {
    withChunkedCompaction(_.setWriteBufferSize(64 * 1024).setLevel0FileNumCompactionTrigger(20)
      .setLevel0SlowdownWritesTrigger(20), maxWaitMillis = 2000) { (db, columnFamilies, run) =>
      val cf = columnFamilies.head
      writeLevel0Files(db, cf)
      assert(level0FileCount(db, cf) >= 10 && level0FileCount(db, cf) < 20)
      val start = System.nanoTime()
      run()
      assert(System.nanoTime() - start >= 2.seconds.toNanos)
      assert(level0FileCount(db, cf) == 0)
    }
  }

  it should "not wait for column families without automatic compactions" in {
    withChunkedCompaction(_.setWriteBufferSize(64 * 1024).setDisableAutoCompactions(true)
      .setLevel0SlowdownWritesTrigger(4)) { (db, columnFamilies, run) =>
      val cf = columnFamilies.head
      writeLevel0Files(db, cf)
      assert(level0FileCount(db, cf) >= 10)
      val start = System.nanoTime()
      run()
      assert(System.nanoTime() - start < 30.seconds.toNanos)
      assert(level0FileCount(db, cf) == 0)
    }
  }

  private def compactLevel0Into(db: RocksDB, handle: ColumnFamilyHandle, level: Int): Unit = {
    Using.resource(new FlushOptions().setWaitForFlush(true))(db.flush(_, handle))
    val level0Files = db.getColumnFamilyMetaData(handle).levels().asScala.find(_.level() == 0).get.files().asScala.map(_.fileName())
    Using.Manager { use =>
      db.compactFiles(use(new CompactionOptions()), handle, level0Files.toList.asJava, level, -1, use(new CompactionJobInfo()))
    }.get
  }

  it should "rewrite dirty files that a compaction moves to the bottommost level without rewriting them" in {
    // Without dynamic level sizes, RocksDB doesn't move the level-5 file down on its own. Without a bottommost
    // compression, all levels use the same, so a compaction may move a file without rewriting it.
    def options(compression: CompressionType)(o: ColumnFamilyOptions) =
      o.setCompressionType(compression).setLevelCompactionDynamicLevelBytes(false)
    withChunkedCompaction(options(CompressionType.LZ4_COMPRESSION)) { (db, columnFamilies, _) =>
      val handle = columnFamilies.head.handle
      (0 until 1000).foreach(i => db.put(handle, VersionedKey(key(i), 0).toString.getBytes, Array.fill(valueSize)(i.toByte)))
      compactLevel0Into(db, handle, 6)
    }
    // A snappy file in level 5, beyond the keys of the bottommost level
    withChunkedCompaction(options(CompressionType.SNAPPY_COMPRESSION)) { (db, columnFamilies, _) =>
      val handle = columnFamilies.head.handle
      (5000 until 5050).foreach(i => db.put(handle, VersionedKey(key(i), 0).toString.getBytes, Array.fill(valueSize)(i.toByte)))
      compactLevel0Into(db, handle, 5)
    }
    val before = sstFiles().filter(_.collection == collectionA)
    assert(before.exists(file => file.level == 5 && file.compression == "Snappy"))
    assert(before.filter(_.level != 5).forall(file => file.level == 6 && file.compression == "LZ4"))

    withChunkedCompaction(options(CompressionType.LZ4_COMPRESSION))((_, _, run) => run())

    val after = sstFiles().filter(_.collection == collectionA)
    assert(after.forall(file => file.level == 6 && Set("LZ4", "NoCompression").contains(file.compression)))
    assert(after.map(_.entries).sum == 1050)
  }

  "TablePropertiesCache" should "return the same properties as reading them directly, and read them only after files changed" in {
    def project(p: TableProperties) =
      (RocksDBStore.compressionName(p), p.getNumEntries, p.getNumDeletions, p.getNumRangeDeletions, p.getDataSize)
    withChunkedCompaction(_.setCompressionType(CompressionType.SNAPPY_COMPRESSION)) { (db, columnFamilies, _) =>
      val handle = columnFamilies.head.handle
      val cache = new TablePropertiesCache(db, handle)
      def fileNames() = db.getColumnFamilyMetaData(handle).levels().asScala.toSeq.flatMap(_.files().asScala.map(file =>
        Paths.get(file.fileName()).getFileName.toString))
      def assertSameAsDirect(): Unit = {
        val direct = db.getPropertiesOfAllTables(handle).asScala.map { case (path, p) => Paths.get(path).getFileName.toString -> project(p) }.toMap
        val names = fileNames()
        assert(names.nonEmpty && direct.keySet == names.toSet)
        assert(cache.get(names).view.mapValues(project).toMap == direct)
      }

      val random = new Random(0)
      (0 until 1000).foreach(i => db.put(handle, VersionedKey(key(i), 0).toString.getBytes, random.nextBytes(valueSize)))
      Using.resource(new FlushOptions().setWaitForFlush(true))(db.flush(_, handle))
      assertSameAsDirect()
      assert(cache.readCount == 1)
      // Nothing changed, so the properties come from the cache, also for a part of the files
      assertSameAsDirect()
      cache.get(fileNames().take(2))
      assert(cache.readCount == 1)

      // New files with deletions, and compacted ones
      (0 until 100).foreach(i => db.delete(handle, VersionedKey(key(i), 0).toString.getBytes))
      Using.resource(new FlushOptions().setWaitForFlush(true))(db.flush(_, handle))
      assertSameAsDirect()
      assert(cache.readCount == 2)
      db.compactRange(handle)
      assertSameAsDirect()
      assert(cache.readCount == 3)
      assert(cache.get(Seq("missing.sst")).isEmpty)
    }
  }
}
