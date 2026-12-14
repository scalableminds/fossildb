package com.scalableminds.fossildb

import java.io.File
import java.nio.file.{Files, Paths}
import com.scalableminds.fossildb.db.{RocksDBStore, StoreManager, VersionedKey}
import org.rocksdb.{ColumnFamilyDescriptor, ColumnFamilyHandle, ColumnFamilyOptions, CompressionType, ConfigOptions, DBOptions, Env, Options, RocksDB, SstFileReader, TableProperties}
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

}
