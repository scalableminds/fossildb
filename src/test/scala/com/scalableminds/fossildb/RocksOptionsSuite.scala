package com.scalableminds.fossildb

import java.io.File
import java.nio.file.{Files, Paths}
import com.scalableminds.fossildb.db.{RocksDBStore, StoreManager, VersionedKey}
import org.rocksdb.{ColumnFamilyDescriptor, ColumnFamilyHandle, ColumnFamilyOptions, CompactionOptions, CompressionType, ConfigOptions, DBOptions, Env, FlushOptions, Options, RocksDB, SstFileReader, TableProperties}
import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec

import scala.collection.mutable
import scala.jdk.CollectionConverters.{BufferHasAsJava, IteratorHasAsScala, ListHasAsScala, SeqHasAsJava}
import scala.util.Using


class RocksOptionsSuite extends AnyFlatSpec with BeforeAndAfterEach with TestHelpers {

  private val testTempDir = "testData2"
  private val dataDir = Paths.get(testTempDir, "data")
  private val backupDir = Paths.get(testTempDir, "backup")

  private val collectionA = "collectionA"
  private val collectionB = "collectionB"

  private val columnFamilies = List(collectionA, collectionB)


  override def beforeEach(): Unit = {
    deleteRecursively(new File(testTempDir))
    new File(testTempDir).mkdir()
  }

  override def afterEach(): Unit = {
    deleteRecursively(new File(testTempDir))
  }


  // RocksDB stores blocks uncompressed if compression does not pay off, and then reports no compression for the file
  private val compressibleValue = ("some compressible value " * 100).getBytes

  private def sstFileProperties(): Seq[TableProperties] =
    Using.resource(Files.list(dataDir))(_.iterator().asScala.filter(_.toString.endsWith(".sst")).toList).map { path =>
      Using.Manager { use =>
        val reader = use(new SstFileReader(use(new Options())))
        reader.open(path.toString)
        reader.getTableProperties
      }.get
    }

  "Initializing the StoreManager" should "load and use a specified config file" in {
    val file = new File(testTempDir, "testConfig.ini")
    writeToFile(file, "[Version]\n  rocksdb_version=5.11.3\n  options_file_version=1.1\n\n[DBOptions]\n  stats_dump_period_sec=700\n\n[CFOptions \"default\"]\n\n")

    val storeManager = new StoreManager(dataDir, backupDir, columnFamilies, Some(file.getPath), ConfigDefaults.blockCacheSizeMB)

    val options = new DBOptions()
      .setStatsDumpPeriodSec(100)
    val cfListRef: mutable.Buffer[ColumnFamilyDescriptor] = mutable.Buffer()
    val configOptions = new ConfigOptions()
    // if successful, the rocksdb writes the loaded options to a file that can then be retrieved with loadLatestOptions
    // we test that that one now includes the value 700 from the file above, rather than the 100 specified as a default
    org.rocksdb.OptionsUtil.loadLatestOptions(configOptions, dataDir.toString, options, cfListRef.asJava)
    assert(options.statsDumpPeriodSec() == 700)
    storeManager.close
  }

  it should "use the shared block cache with the configured size without a config file" in {
    val storeManager = new StoreManager(dataDir, backupDir, columnFamilies, None, blockCacheSizeMB = 64)
    val store = storeManager.getStore(collectionA)
    store.put("aKey", 0, Array[Byte](1))
    storeManager.compactAllData()
    assert(store.withRawRocksIterator(it => store.get(it, "aKey", None)).exists(_.value.sameElements(Array[Byte](1))))
    storeManager.close

    val optionsFileContent = new String(Files.readAllBytes(Files.list(dataDir).iterator().asScala.filter(_.getFileName.toString.startsWith("OPTIONS-")).max))
    assert(optionsFileContent.contains("cache_index_and_filter_blocks=false"))
    // The cache capacity is not part of the OPTIONS file, but RocksDB logs it when opening the DB
    val logContent = new String(Files.readAllBytes(dataDir.resolve("LOG")))
    assert(logContent.contains("capacity : 64000000"))
  }

  "CompactAllData" should "compact the data of all column families and drop deleted entries" in {
    val storeManager = new StoreManager(dataDir, backupDir, columnFamilies, None, ConfigDefaults.blockCacheSizeMB)
    try {
      Seq(collectionA, collectionB).foreach { collection =>
        val store = storeManager.getStore(collection)
        (0 until 100).foreach(i => store.put(s"key$i", 0, Array[Byte](1)))
        store.withRawRocksIterator(it => (0 until 50).foreach(i => store.deleteMultipleVersions(it, s"key$i")))
      }
      storeManager.compactAllData()
      val store = storeManager.getStore(collectionB)
      assert(store.withRawRocksIterator(it => store.listKeys(it, None, None, None)).size == 50)
    } finally {
      storeManager.close
    }
    // All data of both column families is flushed and compacted into SST files, without the deleted entries
    val properties = sstFileProperties()
    assert(properties.map(p => new String(p.getColumnFamilyName)).sorted == Seq(collectionA, collectionB))
    assert(properties.map(_.getNumEntries).sum == 100)
    assert(properties.map(_.getNumDeletions).sum == 0)
  }

  it should "rewrite bottommost files with the current options" in {
    // Write lz4 files to the bottommost level, which should use zstd
    RocksDB.loadLibrary()
    dataDir.toFile.mkdirs()
    Using.Manager { use =>
      val columnOptions = use(new ColumnFamilyOptions().setCompressionType(CompressionType.LZ4_COMPRESSION))
      val descriptors = (RocksDB.DEFAULT_COLUMN_FAMILY +: columnFamilies.map(_.getBytes)).map(new ColumnFamilyDescriptor(_, columnOptions))
      val handles = new java.util.ArrayList[ColumnFamilyHandle]
      val db = use(RocksDB.open(use(new DBOptions().setCreateIfMissing(true).setCreateMissingColumnFamilies(true)), dataDir.toString, descriptors.asJava, handles))
      handles.asScala.foreach(use(_))
      db.put(handles.get(1), VersionedKey("aKey", 0).toString.getBytes, compressibleValue)
      db.compactRange(handles.get(1))
    }.get
    assert(sstFileProperties().map(RocksDBStore.compressionName) == Seq("LZ4"))

    val storeManager = new StoreManager(dataDir, backupDir, columnFamilies, None, ConfigDefaults.blockCacheSizeMB)
    try {
      storeManager.compactAllData()
      val store = storeManager.getStore(collectionA)
      assert(store.withRawRocksIterator(it => store.get(it, "aKey", None)).exists(_.value.sameElements(compressibleValue)))
    } finally {
      storeManager.close
    }
    assert(sstFileProperties().map(RocksDBStore.compressionName) == Seq("ZSTD"))
  }

  it should "compress with lz4, and zstd for the bottommost level, without a config file" in {
    val storeManager = new StoreManager(dataDir, backupDir, columnFamilies, None, ConfigDefaults.blockCacheSizeMB)
    val store = storeManager.getStore(collectionA)
    val value = ("some compressible value " * 100).getBytes
    (0 until 1000).foreach(i => store.put(s"key$i", 0, value))
    // CompactAllData writes everything to the bottommost level, which uses zstd
    storeManager.compactAllData()
    assert(store.withRawRocksIterator(it => store.get(it, "key500", None)).map(_.value.toSeq).contains(value.toSeq))
    storeManager.close

    val options = new DBOptions()
    val cfListRef: mutable.Buffer[ColumnFamilyDescriptor] = mutable.Buffer()
    org.rocksdb.OptionsUtil.loadLatestOptions(new ConfigOptions(), dataDir.toString, options, cfListRef.asJava)
    val cfOptions = cfListRef.find(cf => new String(cf.getName) == collectionA).get.getOptions
    assert(cfOptions.compressionType() == CompressionType.LZ4_COMPRESSION)
    assert(cfOptions.bottommostCompressionType() == CompressionType.ZSTD_COMPRESSION)
    assert(sstFileProperties().forall(RocksDBStore.compressionName(_) == "ZSTD"))
  }

  it should "convert snappy files to zstd" in {
    // Write snappy files (the RocksDB default before 11)
    RocksDB.loadLibrary()
    dataDir.toFile.mkdirs()
    Using.Manager { use =>
      val columnOptions = use(new ColumnFamilyOptions().setCompressionType(CompressionType.SNAPPY_COMPRESSION))
      val descriptors = (RocksDB.DEFAULT_COLUMN_FAMILY +: columnFamilies.map(_.getBytes)).map(new ColumnFamilyDescriptor(_, columnOptions))
      val handles = new java.util.ArrayList[ColumnFamilyHandle]
      val db = use(RocksDB.open(use(new DBOptions().setCreateIfMissing(true).setCreateMissingColumnFamilies(true)), dataDir.toString, descriptors.asJava, handles))
      handles.asScala.foreach(use(_))
      db.put(handles.get(1), VersionedKey("aKey", 0).toString.getBytes, compressibleValue)
      db.compactRange(handles.get(1))
    }.get
    assert(sstFileProperties().map(RocksDBStore.compressionName) == Seq("Snappy"))

    val storeManager = new StoreManager(dataDir, backupDir, columnFamilies, None, ConfigDefaults.blockCacheSizeMB)
    try {
      storeManager.compactAllData()
      val store = storeManager.getStore(collectionA)
      assert(store.withRawRocksIterator(it => store.get(it, "aKey", None)).exists(_.value.sameElements(compressibleValue)))
    } finally {
      storeManager.close
    }
    assert(sstFileProperties().map(RocksDBStore.compressionName) == Seq("ZSTD"))
  }

  it should "fail if specified config file does not exist" in {
    assertThrows[Exception] {
      new StoreManager(dataDir, backupDir, columnFamilies, Some("nonExistingPath.ini"), ConfigDefaults.blockCacheSizeMB)
    }
  }

  it should "fail if specified config file is invalid" in {
    val file = new File(testTempDir, "testConfig.ini")
    writeToFile(file, "[Version]\n  rocksdb_version=5.11.3\n  options_file_version=1.1\n\n[DBOptions]\n  stats_dump_period_sec=700")

    assertThrows[Exception] {
      new StoreManager(dataDir, backupDir, columnFamilies, Some(file.getPath), ConfigDefaults.blockCacheSizeMB)
    }
  }

  private def maxBackgroundJobsInOptionsFile(): Int =
    Using.resources(new DBOptions(), new ConfigOptions()) { (options, configOptions) =>
      val cfListRef: mutable.Buffer[ColumnFamilyDescriptor] = mutable.Buffer()
      org.rocksdb.OptionsUtil.loadLatestOptions(configOptions, dataDir.toString, options, cfListRef.asJava)
      options.maxBackgroundJobs()
    }

  "maxBackgroundJobs" should "default to 8 without a config file" in {
    new StoreManager(dataDir, backupDir, columnFamilies, None, ConfigDefaults.blockCacheSizeMB).close
    assert(maxBackgroundJobsInOptionsFile() == 8)
  }

  it should "use the value from the config file if not set" in {
    val file = new File(testTempDir, "testConfig.ini")
    writeToFile(file, "[Version]\n  rocksdb_version=5.11.3\n  options_file_version=1.1\n\n[DBOptions]\n  max_background_jobs=3\n\n[CFOptions \"default\"]\n\n")
    new StoreManager(dataDir, backupDir, columnFamilies, Some(file.getPath), ConfigDefaults.blockCacheSizeMB).close
    assert(maxBackgroundJobsInOptionsFile() == 3)
  }

  it should "override the value from the config file if set" in {
    val file = new File(testTempDir, "testConfig.ini")
    writeToFile(file, "[Version]\n  rocksdb_version=5.11.3\n  options_file_version=1.1\n\n[DBOptions]\n  max_background_jobs=3\n\n[CFOptions \"default\"]\n\n")
    new StoreManager(dataDir, backupDir, columnFamilies, Some(file.getPath), ConfigDefaults.blockCacheSizeMB, maxBackgroundJobs = Some(5)).close
    assert(maxBackgroundJobsInOptionsFile() == 5)
  }

  // Number of files per level of collectionA's column family, opened read-only (which never moves files)
  private def levelFileCounts(): Seq[Int] =
    Using.Manager { use =>
      val descriptors = (RocksDB.DEFAULT_COLUMN_FAMILY +: columnFamilies.map(_.getBytes)).map(new ColumnFamilyDescriptor(_, use(new ColumnFamilyOptions())))
      val handles = new java.util.ArrayList[ColumnFamilyHandle]
      val db = use(RocksDB.openReadOnly(use(new DBOptions()), dataDir.toString, descriptors.asJava, handles))
      handles.asScala.foreach(use(_))
      db.getColumnFamilyMetaData(handles.get(1)).levels().asScala.toSeq.map(_.files().size)
    }.get

  // disable_auto_compactions of each column family in the latest OPTIONS file RocksDB wrote
  private def autoCompactionsDisabledInLatestOptionsFile(): Map[String, Boolean] = {
    val optionsFileName = """OPTIONS-(\d+)""".r
    val latest = Using.resource(Files.list(dataDir))(_.iterator().asScala.toList)
      .flatMap(path => path.getFileName.toString match {
        case optionsFileName(number) => Some(path -> number.toLong)
        case _ => None
      })
      .maxBy(_._2)._1
    val section = """\[CFOptions "([^"]+)"\]""".r
    var current: Option[String] = None
    Files.readAllLines(latest).asScala.flatMap { line =>
      section.findFirstMatchIn(line.trim).foreach(m => current = Some(m.group(1)))
      if (line.trim.startsWith("[") && section.findFirstMatchIn(line.trim).isEmpty) current = None
      current.flatMap(name => line.trim.split("=", 2) match {
        case Array("disable_auto_compactions", value) => Some(name -> value.toBoolean)
        case _ => None
      })
    }.toMap
  }

  "Opening the database" should "not move files down into empty levels" in {
    // A file in L3 above empty levels L4 and L5, as normal compactions leave them with little data
    RocksDB.loadLibrary()
    dataDir.toFile.mkdirs()
    Using.Manager { use =>
      val columnOptions = use(new ColumnFamilyOptions().setDisableAutoCompactions(true))
      val descriptors = (RocksDB.DEFAULT_COLUMN_FAMILY +: columnFamilies.map(_.getBytes)).map(new ColumnFamilyDescriptor(_, columnOptions))
      val handles = new java.util.ArrayList[ColumnFamilyHandle]
      val db = use(RocksDB.open(use(new DBOptions().setCreateIfMissing(true).setCreateMissingColumnFamilies(true)), dataDir.toString, descriptors.asJava, handles))
      handles.asScala.foreach(use(_))
      val handle = handles.get(1)
      val flushOptions = use(new FlushOptions().setWaitForFlush(true))
      (0 until 100).foreach(i => db.put(handle, VersionedKey(s"key$i", 0).toString.getBytes, compressibleValue))
      db.flush(flushOptions, handle)
      db.compactRange(handle)
      (0 until 100).foreach(i => db.put(handle, VersionedKey(s"key$i", 1).toString.getBytes, compressibleValue))
      db.flush(flushOptions, handle)
      val level0File = db.getColumnFamilyMetaData(handle).levels().get(0).files().get(0).fileName()
      db.compactFiles(use(new CompactionOptions()), handle, java.util.List.of(dataDir.toAbsolutePath.toString + level0File), 3, 0, null)
    }.get
    assert(levelFileCounts() == Seq(0, 0, 0, 1, 0, 0, 1))

    val storeManager = new StoreManager(dataDir, backupDir, columnFamilies, None, ConfigDefaults.blockCacheSizeMB)
    val store = storeManager.getStore(collectionA)
    assert(store.withRawRocksIterator(it => store.get(it, "key5", None)).map(_.version).contains(1))
    storeManager.close

    // Automatic compactions may compact the file down (in this small database, L6 is the base level), but that
    // respects how much it overlaps
    val logs = Using.resource(Files.list(dataDir))(_.iterator().asScala.filter(_.getFileName.toString.startsWith("LOG")).toList)
    assert(logs.nonEmpty && logs.forall(log => !new String(Files.readAllBytes(log)).contains("Trivially move files down")))
  }

  it should "enable auto compactions after opening" in {
    new StoreManager(dataDir, backupDir, columnFamilies, None, ConfigDefaults.blockCacheSizeMB).close
    assert(autoCompactionsDisabledInLatestOptionsFile() == Map("default" -> false, collectionA -> false, collectionB -> false))
  }

  it should "keep auto compactions disabled where the config file disables them" in {
    // The "default" options also apply to collectionB, which the file doesn't list
    val file = new File(testTempDir, "testConfig.ini")
    writeToFile(file, "[Version]\n  rocksdb_version=11.8.1\n  options_file_version=1.1\n\n[DBOptions]\n\n" +
      "[CFOptions \"default\"]\n  disable_auto_compactions=true\n\n[CFOptions \"collectionA\"]\n\n")
    new StoreManager(dataDir, backupDir, columnFamilies, Some(file.getPath), ConfigDefaults.blockCacheSizeMB).close
    assert(autoCompactionsDisabledInLatestOptionsFile() == Map("default" -> true, collectionA -> false, collectionB -> true))
  }

}
