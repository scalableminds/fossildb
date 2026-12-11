package com.scalableminds.fossildb

import java.io.{PrintWriter, StringWriter}
import com.google.protobuf.ByteString
import com.scalableminds.fossildb.db.{CollectionInfo, StoreManager, VersionedKey, VersionedKeyValuePair}
import com.scalableminds.fossildb.proto.fossildbapi._
import scalapb.GeneratedMessage
import com.typesafe.scalalogging.LazyLogging
import fossildb.BuildInfo
import org.rocksdb.RocksDB

import scala.concurrent.Future

class FossilDBGrpcImpl(storeManager: StoreManager)
  extends FossilDBGrpc.FossilDB
    with LazyLogging {

  private val startTimeMillis = System.currentTimeMillis()

  override def health(req: HealthRequest): Future[HealthReply] = withExceptionHandler(req) {
    HealthReply(success = true)
  } { errorMsg => HealthReply(success = false, errorMsg) }

  override def get(req: GetRequest): Future[GetReply] = withExceptionHandler(req) {
    val store = storeManager.getStore(req.collection)
    val versionedKeyValuePairOpt = store.withRawRocksIterator{rocksIt => store.get(rocksIt, req.key, req.version)}
    versionedKeyValuePairOpt match {
      case Some(pair) => GetReply(success = true, None, ByteString.copyFrom(pair.value), pair.version)
      case None =>
        if (!req.mayBeEmpty.getOrElse(false)) throw new NoSuchElementException
        GetReply(success = false, Some("No such element"), ByteString.EMPTY, 0)
    }
  } { errorMsg => GetReply(success = false, errorMsg, ByteString.EMPTY, 0) }

  override def put(req: PutRequest): Future[PutReply] = withExceptionHandler(req) {
    val store = storeManager.getStore(req.collection)
    val version = store.withRawRocksIterator{rocksIt => req.version.getOrElse(store.get(rocksIt, req.key, None).map(_.version + 1).getOrElse(0L))}
    require(version >= 0, "Version numbers must be non-negative")
    store.put(req.key, version, req.value.toByteArray)
    PutReply(success = true)
  } { errorMsg => PutReply(success = false, errorMsg) }

  override def putMultipleVersions(req: PutMultipleVersionsRequest): Future[PutMultipleVersionsReply] = withExceptionHandler(req) {
    val store = storeManager.getStore(req.collection)
    require(req.versions.length == req.values.length, s"Must supply as many versions as values, got ${req.versions.length} versions vs ${req.values.length} values.")
    require(req.versions.forall(_ >= 0), "Version numbers must be non-negative")
    store.putMultiple(req.versions.zip(req.values).map { case (version, value) =>
      VersionedKeyValuePair(VersionedKey(req.key, version), value.toByteArray)
    })
    PutMultipleVersionsReply(success = true)
  } { errorMsg => PutMultipleVersionsReply(success = false, errorMsg)}

  override def delete(req: DeleteRequest): Future[DeleteReply] = withExceptionHandler(req) {
    val store = storeManager.getStore(req.collection)
    store.delete(req.key, req.version)
    DeleteReply(success = true)
  } { errorMsg => DeleteReply(success = false, errorMsg) }

  override def getMultipleVersions(req: GetMultipleVersionsRequest): Future[GetMultipleVersionsReply] = withExceptionHandler(req) {
    val store = storeManager.getStore(req.collection)
    val (values, versions) = store.withRawRocksIterator{rocksIt => store.getMultipleVersions(rocksIt, req.key, req.oldestVersion, req.newestVersion)}
    GetMultipleVersionsReply(success = true, None, values.map(ByteString.copyFrom), versions)
  } { errorMsg => GetMultipleVersionsReply(success = false, errorMsg) }

  override def getMultipleKeys(req: GetMultipleKeysRequest): Future[GetMultipleKeysReply] = withExceptionHandler(req) {
    val store = storeManager.getStore(req.collection)
    val (keys, values, versions) = store.withRawRocksIterator{rocksIt => store.getMultipleKeys(rocksIt, req.startAfterKey, req.prefix, req.version, req.limit)}
    GetMultipleKeysReply(success = true, None, keys, values.map(ByteString.copyFrom), versions)
  } { errorMsg => GetMultipleKeysReply(success = false, errorMsg) }

  override def getMultipleKeysByListWithMultipleVersions(req: GetMultipleKeysByListWithMultipleVersionsRequest): Future[GetMultipleKeysByListWithMultipleVersionsReply] = withExceptionHandler(req) {
    val store = storeManager.getStore(req.collection)
    val keyVersionsValuesPairs = req.keys.map { key =>
      val (values, versions) = store.withRawRocksIterator{rocksIt => store.getMultipleVersions(rocksIt, key, req.oldestVersion, req.newestVersion)}
      val versionValuePairs = values.zip(versions).map { case (value, version) =>
        VersionValuePairProto(version, ByteString.copyFrom(value))
      }
      KeyVersionsValuesPairProto(key, versionValuePairs)
    }.filter(_.versionValuePairs.nonEmpty)
    GetMultipleKeysByListWithMultipleVersionsReply(success = true, None, keyVersionsValuesPairs)
  } { errorMsg => GetMultipleKeysByListWithMultipleVersionsReply(success = false, errorMsg) }

  override def getMultipleKeysByList(req: GetMultipleKeysByListRequest): Future[GetMultipleKeysByListReply] = withExceptionHandler(req) {
    val store = storeManager.getStore(req.collection)
    val versionValueBoxes = req.keys.map { key =>
      val versionedKeyValuePairOpt = store.withRawRocksIterator { rocksIt => store.get(rocksIt, key, req.version) }
      versionedKeyValuePairOpt match {
        case Some(pair) => VersionValueBoxProto(Some(VersionValuePairProto(pair.version, ByteString.copyFrom(pair.value))), errorMessage = None)
        case None => VersionValueBoxProto(None, errorMessage = None)
      }
    }
    GetMultipleKeysByListReply(success = true, None, versionValueBoxes)
  } { errorMsg => GetMultipleKeysByListReply(success = false, errorMsg) }

  override def putMultipleKeysWithMultipleVersions(req: PutMultipleKeysWithMultipleVersionsRequest): Future[PutMultipleKeysWithMultipleVersionsReply] = withExceptionHandler(req) {
    val store = storeManager.getStore(req.collection)
    require(req.versionedKeyValuePairs.forall(_.version >= 0), "Version numbers must be non-negative")
    store.putMultiple(req.versionedKeyValuePairs.map { pair =>
      VersionedKeyValuePair(VersionedKey(pair.key, pair.version), pair.value.toByteArray)
    })
    PutMultipleKeysWithMultipleVersionsReply(success = true, None)
  } { errorMsg => PutMultipleKeysWithMultipleVersionsReply(success = false, errorMsg) }

  override def deleteMultipleVersions(req: DeleteMultipleVersionsRequest): Future[DeleteMultipleVersionsReply] = withExceptionHandler(req) {
    val store = storeManager.getStore(req.collection)
    store.withRawRocksIterator{rocksIt => store.deleteMultipleVersions(rocksIt, req.key, req.oldestVersion, req.newestVersion)}
    DeleteMultipleVersionsReply(success = true)
  } { errorMsg => DeleteMultipleVersionsReply(success = false, errorMsg) }

  override def deleteAllByPrefix(req: DeleteAllByPrefixRequest): Future[DeleteAllByPrefixReply] = withExceptionHandler(req) {
    val store = storeManager.getStore(req.collection)
    store.withRawRocksIterator{rocksIt => store.deleteAllByPrefix(rocksIt, req.prefix)}
    DeleteAllByPrefixReply(success = true)
  } { errorMsg => DeleteAllByPrefixReply(success = false, errorMsg)}

  override def listKeys(req: ListKeysRequest): Future[ListKeysReply] = withExceptionHandler(req) {
    val store = storeManager.getStore(req.collection)
    val keys = store.withRawRocksIterator{rocksIt => store.listKeys(rocksIt, req.limit, req.startAfterKey, req.prefix)}
    ListKeysReply(success = true, None, keys)
  } { errorMsg => ListKeysReply(success = false, errorMsg) }

  override def listVersions(req: ListVersionsRequest): Future[ListVersionsReply] = withExceptionHandler(req) {
    val store = storeManager.getStore(req.collection)
    val versions = store.withRawRocksIterator{rocksIt => store.listVersions(rocksIt, req.key, req.limit, req.offset)}
    ListVersionsReply(success = true, None, versions)
  } { errorMsg => ListVersionsReply(success = false, errorMsg) }

  override def backup(req: BackupRequest): Future[BackupReply] = withExceptionHandler(req) {
    val backupInfoOpt = storeManager.backup
    backupInfoOpt match {
      case Some(backupInfo) => BackupReply(success = true, None, backupInfo.id, backupInfo.timestamp, backupInfo.size)
      case _ => throw new Exception("Backup did not return valid BackupInfo")
    }
  } { errorMsg => BackupReply(success = false, errorMsg, 0, 0, 0) }

  override def restoreFromBackup(req: RestoreFromBackupRequest): Future[RestoreFromBackupReply] = withExceptionHandler(req) {
    storeManager.restoreFromBackup()
    RestoreFromBackupReply(success = true)
  } { errorMsg => RestoreFromBackupReply(success = false, errorMsg) }

  override def compactAllData(req: CompactAllDataRequest): Future[CompactAllDataReply] = withExceptionHandler(req) {
    storeManager.compactAllData(req.full.getOrElse(false))
    CompactAllDataReply(success = true)
  } { errorMsg => CompactAllDataReply(success = false, errorMsg) }

  override def exportDB(req: ExportDBRequest): Future[ExportDBReply] = withExceptionHandler(req) {
    storeManager.exportDB(req.newDataDir, req.optionsFile)
    ExportDBReply(success = true)
  } { errorMsg => ExportDBReply(success = false, errorMsg) }

  override def getDatabaseInfo(req: GetDatabaseInfoRequest): Future[GetDatabaseInfoReply] = withExceptionHandler(req) {
    val info = storeManager.databaseInfo
    val rocksInfo = info.rocksDBInfo
    GetDatabaseInfoReply(success = true, None, Some(DatabaseInfoProto(
      fossildbVersion = BuildInfo.version,
      rocksdbVersion = RocksDB.rocksdbVersion().toString,
      startTimeMillis = startTimeMillis,
      dataDir = info.dataDir,
      backupDir = info.backupDir,
      rocksOptionsFile = info.rocksOptionsFile,
      diskTotalBytes = info.diskTotalBytes,
      diskUsableBytes = info.diskUsableBytes,
      walSizeBytes = rocksInfo.walSizeBytes,
      backupInProgress = info.backupInProgress,
      compactionInProgress = info.compactionInProgress,
      writesStopped = rocksInfo.writesStopped,
      delayedWriteRateBytesPerSecond = rocksInfo.delayedWriteRateBytesPerSecond,
      backgroundErrors = rocksInfo.backgroundErrors,
      runningCompactions = rocksInfo.runningCompactions.toInt,
      runningFlushes = rocksInfo.runningFlushes.toInt,
      collections = rocksInfo.collections.map(collectionInfoToProto)
    )))
  } { errorMsg => GetDatabaseInfoReply(success = false, errorMsg) }

  private def collectionInfoToProto(info: CollectionInfo): CollectionInfoProto = CollectionInfoProto(
    name = info.name,
    columnFamily = info.columnFamily,
    estimatedVersionCount = info.estimatedVersionCount,
    sstFileCount = info.sstFileCount,
    totalSstFilesBytes = info.totalSstFilesBytes,
    liveSstFilesBytes = info.liveSstFilesBytes,
    estimatedLiveDataBytes = info.estimatedLiveDataBytes,
    sstEntries = info.sstEntries,
    sstDeletions = info.sstDeletions,
    rawKeyBytes = info.rawKeyBytes,
    rawValueBytes = info.rawValueBytes,
    indexBytes = info.indexBytes,
    filterBytes = info.filterBytes,
    memtableBytes = info.memtableBytes,
    memtableEntries = info.memtableEntries,
    memtableDeletions = info.memtableDeletions,
    tableReadersMemoryBytes = info.tableReadersMemoryBytes,
    estimatedPendingCompactionBytes = info.estimatedPendingCompactionBytes,
    compactionPending = info.compactionPending,
    oldestSstFileCreationTimeSeconds = info.oldestSstFileCreationTimeSeconds,
    newestSstFileCreationTimeSeconds = info.newestSstFileCreationTimeSeconds,
    firstKey = info.firstKey,
    lastKey = info.lastKey,
    blockCacheCapacityBytes = info.blockCacheCapacityBytes,
    blockCacheUsageBytes = info.blockCacheUsageBytes,
    blockCachePinnedUsageBytes = info.blockCachePinnedUsageBytes,
    levels = info.levels.map(level => LevelInfoProto(level.level, level.fileCount, level.sizeBytes, level.compressions))
  )

  private def withExceptionHandler[T, R <: GeneratedMessage](request: R)(tryBlock: => T)(onErrorBlock: Option[String] => T): Future[T] = {
    try {
      logger.debug("received " + requestToString(request))
      Future.successful(tryBlock)
    } catch {
      case e: Exception =>
        log(e, request)
        Future.successful(onErrorBlock(Some(e.toString)))
    }
  }

  private def log[R <: GeneratedMessage](e: Exception, request: R): Unit = {
    logger.warn(getStackTraceAsString(e) + "\nrequest that caused this error: " + requestToString(request) + "\n")
  }

  private def requestToString[R <: GeneratedMessage](request: R) =
    request.getClass.getSimpleName + "(" + request.toString.replaceAll("\n", " ") + ")"

  private def getStackTraceAsString(t: Throwable) = {
    val sw = new StringWriter
    t.printStackTrace(new PrintWriter(sw))
    sw.toString.dropRight(1)
  }
}
