import os
import threading
from concurrent import futures

import grpc
import pytest

os.environ.setdefault("QT_QPA_PLATFORM", "offscreen")

from fossildb_gui.api import pb, pb_grpc  # noqa: E402


class FakeFossilDB(pb_grpc.FossilDBServicer):
    """In-memory FossilDB. With legacy=True, it lacks GetDatabaseInfo like servers before it was added."""

    def __init__(self, legacy: bool = False):
        self.legacy = legacy
        self.data: dict[str, dict[str, dict[int, bytes]]] = {"collectionA": {}, "collectionB": {}}
        self.compactions: list[str | None] = []  # the collection of each compaction, None for all
        self.backups = 0
        self.exports: list[tuple[str, str | None]] = []
        self.multiple_versions_requests = 0
        self.info_requests = 0
        self.list_versions_requests = 0
        # Cleared to hold back ListKeys replies
        self.list_keys_gate = threading.Event()
        self.list_keys_gate.set()

    def put(self, collection: str, key: str, version: int, value: bytes) -> None:
        self.data[collection].setdefault(key, {})[version] = value

    def _store(self, collection, context_reply):
        if collection not in self.data:
            raise KeyError(f"java.util.NoSuchElementException: No store for column family {collection}")
        return self.data[collection]

    def Health(self, request, context):
        return pb.HealthReply(success=True)

    def GetDatabaseInfo(self, request, context):
        self.info_requests += 1
        if self.legacy:
            context.abort(grpc.StatusCode.UNIMPLEMENTED, "Method not found")
        collections = [
            pb.CollectionInfoProto(
                name=name,
                columnFamily=name,
                estimatedVersionCount=sum(len(v) for v in keys.values()),
                sstFileCount=1,
                totalSstFilesBytes=1000,
                liveSstFilesBytes=1000,
                estimatedLiveDataBytes=1000,
                sstEntries=10,
                sstDeletions=0,
                rawKeyBytes=100,
                rawValueBytes=4000,
                indexBytes=10,
                filterBytes=0,
                memtableBytes=0,
                memtableEntries=0,
                memtableDeletions=0,
                tableReadersMemoryBytes=100,
                estimatedPendingCompactionBytes=0,
                compactionPending=False,
                levels=[pb.LevelInfoProto(level=6, fileCount=1, sizeBytes=1000, compressions=["ZSTD"])],
                **({"firstKey": min(keys), "lastKey": max(keys)} if keys else {}),
            )
            for name, keys in self.data.items()
        ]
        return pb.GetDatabaseInfoReply(
            success=True,
            databaseInfo=pb.DatabaseInfoProto(
                fossildbVersion="test",
                rocksdbVersion="9.4.0",
                startTimeMillis=0,
                dataDir="/data",
                backupDir="/backup",
                diskTotalBytes=10**12,
                diskUsableBytes=10**11,
                walSizeBytes=0,
                backupInProgress=False,
                compactionInProgress=False,
                writesStopped=False,
                delayedWriteRateBytesPerSecond=0,
                backgroundErrors=0,
                runningCompactions=0,
                runningFlushes=0,
                collections=collections,
            ),
        )

    def ListKeys(self, request, context):
        self.list_keys_gate.wait(10)
        try:
            keys = sorted(self._store(request.collection, None))
        except KeyError as e:
            return pb.ListKeysReply(success=False, errorMessage=str(e))
        if request.HasField("prefix"):
            keys = [k for k in keys if k.startswith(request.prefix)]
        if request.HasField("startAfterKey"):
            keys = [k for k in keys if k > request.startAfterKey]
        if request.HasField("limit"):
            keys = keys[: request.limit]
        return pb.ListKeysReply(success=True, keys=keys)

    def ListVersions(self, request, context):
        self.list_versions_requests += 1
        versions = sorted(self.data[request.collection].get(request.key, {}), reverse=True)[request.offset :]
        if request.HasField("limit"):
            versions = versions[: request.limit]
        return pb.ListVersionsReply(success=True, versions=versions)

    def Get(self, request, context):
        # Like FossilDB: the newest version that is not newer than the requested one
        versions = self.data[request.collection].get(request.key, {})
        found = [v for v in versions if v <= request.version]
        if not found:
            return pb.GetReply(success=False, errorMessage="No such element", value=b"", actualVersion=0)
        return pb.GetReply(success=True, value=versions[max(found)], actualVersion=max(found))

    def GetMultipleVersions(self, request, context):
        self.multiple_versions_requests += 1
        versions = self.data[request.collection].get(request.key, {})
        newest = request.newestVersion if request.HasField("newestVersion") else max(versions, default=0)
        oldest = request.oldestVersion if request.HasField("oldestVersion") else 0
        chosen = sorted((v for v in versions if oldest <= v <= newest), reverse=True)
        return pb.GetMultipleVersionsReply(success=True, versions=chosen, values=[versions[v] for v in chosen])

    def Delete(self, request, context):
        self.data[request.collection].get(request.key, {}).pop(request.version, None)
        if not self.data[request.collection].get(request.key, True):
            del self.data[request.collection][request.key]
        return pb.DeleteReply(success=True)

    def DeleteMultipleVersions(self, request, context):
        self.data[request.collection].pop(request.key, None)
        return pb.DeleteMultipleVersionsReply(success=True)

    def DeleteAllByPrefix(self, request, context):
        store = self.data[request.collection]
        for key in [k for k in store if k.startswith(request.prefix)]:
            del store[key]
        return pb.DeleteAllByPrefixReply(success=True)

    def Backup(self, request, context):
        self.backups += 1
        return pb.BackupReply(success=True, id=self.backups, timestamp=0, size=1_500_000)

    def ExportDB(self, request, context):
        self.exports.append((request.newDataDir, request.optionsFile if request.HasField("optionsFile") else None))
        return pb.ExportDBReply(success=True)

    def CompactAllData(self, request, context):
        self.compactions.append(request.collection if request.HasField("collection") else None)
        return pb.CompactAllDataReply(success=True)


def _serve(fake: FakeFossilDB):
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=8))
    pb_grpc.add_FossilDBServicer_to_server(fake, server)
    port = server.add_insecure_port("127.0.0.1:0")
    server.start()
    return server, f"127.0.0.1:{port}"


@pytest.fixture(autouse=True)
def decimal_sizes():
    """The size units are global, so each test starts with the default."""
    from fossildb_gui import fmt

    fmt.set_decimal(True)
    yield
    fmt.set_decimal(True)


@pytest.fixture(autouse=True)
def no_local_scan(monkeypatch):
    """The connect dialog looks for FossilDB servers on this computer, which tests shouldn't depend on."""
    from fossildb_gui import discovery

    monkeypatch.setattr(discovery, "listening_local_ports", lambda: set())


@pytest.fixture(params=[False, True], ids=["current", "legacy"])
def fake_server(request):
    fake = FakeFossilDB(legacy=request.param)
    server, address = _serve(fake)
    yield fake, address
    server.stop(None)


@pytest.fixture
def current_server():
    fake = FakeFossilDB()
    server, address = _serve(fake)
    yield fake, address
    server.stop(None)


@pytest.fixture(scope="session")
def qt_app():
    from PySide6.QtCore import QCoreApplication
    from PySide6.QtWidgets import QApplication

    QCoreApplication.setOrganizationName("scalableminds-tests")
    QCoreApplication.setApplicationName("fossildb-gui-tests")
    app = QApplication.instance() or QApplication([])
    yield app
