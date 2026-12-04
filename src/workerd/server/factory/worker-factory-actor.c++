// Copyright (c) 2026 Cloudflare, Inc.
// Licensed under the Apache 2.0 license found in the LICENSE file or at:
//     https://opensource.org/licenses/Apache-2.0

#include "worker-factory-impl.h"

#include <workerd/api/actor-state.h>
#include <workerd/io/actor-cache.h>
#include <workerd/io/actor-sqlite.h>
#include <workerd/io/io-context.h>
#include <workerd/server/actor-id-impl.h>
#include <workerd/server/host-container.h>
#include <workerd/server/workerd-api.h>

namespace workerd::server {

// =======================================================================================
// ActorStorage

namespace {

// The directory a clustered namespace's SQLite opens its files through. Opening fails once this
// instance's cluster lease has lapsed, and writes to a WAL are reported to the cluster, which cuts
// commits from them. It has no fd, so SQLite uses the KJ VFS, on every platform.
class ClusterDirectory final: public kj::Directory {
 public:
  ClusterDirectory(kj::Own<const kj::Directory> inner, const ActorNamespaceHandle& actors)
      : inner(kj::mv(inner)),
        actors(actors) {}

  Metadata stat() const override {
    return inner->stat();
  }
  void sync() const override {
    inner->sync();
  }
  void datasync() const override {
    inner->datasync();
  }
  kj::Own<const FsNode> cloneFsNode() const override {
    return kj::heap<ClusterDirectory>(inner->clone(), actors);
  }
  kj::Array<kj::String> listNames() const override {
    return inner->listNames();
  }
  kj::Array<Entry> listEntries() const override {
    return inner->listEntries();
  }
  bool exists(kj::PathPtr path) const override {
    return inner->exists(path);
  }
  kj::Maybe<Metadata> tryLstat(kj::PathPtr path) const override {
    return inner->tryLstat(path);
  }
  kj::Maybe<kj::Own<const kj::ReadableFile>> tryOpenFile(kj::PathPtr path) const override {
    actors.check_open();
    return inner->tryOpenFile(path);
  }
  kj::Maybe<kj::Own<const kj::ReadableDirectory>> tryOpenSubdir(kj::PathPtr path) const override {
    return inner->tryOpenSubdir(path);
  }
  kj::Maybe<kj::String> tryReadlink(kj::PathPtr path) const override {
    return inner->tryReadlink(path);
  }
  kj::Maybe<kj::Own<const kj::File>> tryOpenFile(
      kj::PathPtr path, kj::WriteMode mode) const override {
    actors.check_open();
    auto name = path.toString();
    return inner->tryOpenFile(path, mode)
        .map([&](kj::Own<const kj::File>&& file) -> kj::Own<const kj::File> {
      if (!name.endsWith(".sqlite-wal")) return kj::mv(file);
      return kj::heap<WalFile>(kj::mv(file), kj::mv(name), actors);
    });
  }
  kj::Own<Replacer<kj::File>> replaceFile(kj::PathPtr path, kj::WriteMode mode) const override {
    return inner->replaceFile(path, mode);
  }
  kj::Own<const kj::File> createTemporary() const override {
    actors.check_open();
    return inner->createTemporary();
  }
  kj::Maybe<kj::Own<kj::AppendableFile>> tryAppendFile(
      kj::PathPtr path, kj::WriteMode mode) const override {
    return inner->tryAppendFile(path, mode);
  }
  kj::Maybe<kj::Own<const kj::Directory>> tryOpenSubdir(
      kj::PathPtr path, kj::WriteMode mode) const override {
    return inner->tryOpenSubdir(path, mode);
  }
  kj::Own<Replacer<kj::Directory>> replaceSubdir(
      kj::PathPtr path, kj::WriteMode mode) const override {
    return inner->replaceSubdir(path, mode);
  }
  bool trySymlink(kj::PathPtr linkpath, kj::StringPtr content, kj::WriteMode mode) const override {
    return inner->trySymlink(linkpath, content, mode);
  }
  bool tryTransfer(kj::PathPtr toPath,
      kj::WriteMode toMode,
      const kj::Directory& fromDirectory,
      kj::PathPtr fromPath,
      kj::TransferMode mode) const override {
    return inner->tryTransfer(toPath, toMode, fromDirectory, fromPath, mode);
  }
  bool tryRemove(kj::PathPtr path) const override {
    return inner->tryRemove(path);
  }

 private:
  // A WAL file: each write, once it succeeds, goes to the cluster.
  class WalFile final: public kj::File {
   public:
    WalFile(kj::Own<const kj::File> inner, kj::String name, const ActorNamespaceHandle& actors)
        : inner(kj::mv(inner)),
          name(kj::mv(name)),
          actors(actors) {}

    Metadata stat() const override {
      return inner->stat();
    }
    void sync() const override {
      inner->sync();
    }
    void datasync() const override {
      inner->datasync();
    }
    kj::Own<const FsNode> cloneFsNode() const override {
      return kj::heap<WalFile>(inner->clone(), kj::str(name), actors);
    }
    size_t read(uint64_t offset, kj::ArrayPtr<kj::byte> buffer) const override {
      return inner->read(offset, buffer);
    }
    kj::Array<const kj::byte> mmap(uint64_t offset, uint64_t size) const override {
      return inner->mmap(offset, size);
    }
    kj::Array<kj::byte> mmapPrivate(uint64_t offset, uint64_t size) const override {
      return inner->mmapPrivate(offset, size);
    }
    void write(uint64_t offset, kj::ArrayPtr<const kj::byte> data) const override {
      inner->write(offset, data);
      actors.wal_write(
          toRust(name), offset, ::rust::Slice<const uint8_t>(data.begin(), data.size()));
    }
    void zero(uint64_t offset, uint64_t size) const override {
      inner->zero(offset, size);
    }
    void truncate(uint64_t size) const override {
      inner->truncate(size);
    }
    kj::Own<const kj::WritableFileMapping> mmapWritable(
        uint64_t offset, uint64_t size) const override {
      return inner->mmapWritable(offset, size);
    }

   private:
    kj::Own<const kj::File> inner;
    kj::String name;
    const ActorNamespaceHandle& actors;
  };

  kj::Own<const kj::Directory> inner;
  const ActorNamespaceHandle& actors;
};

}  // namespace

ActorStorage::Impl::Impl(const WorkerFactory& factory,
    kj::Maybe<kj::Own<const kj::Directory>> directoryParam,
    kj::String uniqueKey,
    ::rust::Box<ActorNamespaceHandle> actorsParam)
    : actors(kj::mv(actorsParam)),
      directory(kj::mv(directoryParam)),
      vfsDirectory(directory.map([](kj::Own<const kj::Directory>& d) { return d->clone(); })
                       .orDefault([&]() {
                         return kj::newInMemoryDirectory(kj::systemPreciseCalendarClock());
                       })),
      sqliteDirectory(actors->replicated()
              ? kj::heap<ClusterDirectory>(vfsDirectory->clone(), *actors)
              : vfsDirectory->clone()),
      vfs(*sqliteDirectory, {.sync = factory.getImpl().options->syncStorage}),
      uniqueKey(kj::mv(uniqueKey)),
      alarmScheduler(kj::heap<AlarmScheduler>(kj::systemPreciseCalendarClock(),
          factory.getImpl().timer,
          vfs,
          kj::Path({"metadata.sqlite"}),
          [this](const ActorKey& actor) -> kj::Own<WorkerInterface> {
            // The id carries the persisted name so that `ctx.id.name` is set when the alarm runs.
            auto id = ActorIdFactoryImpl(this->uniqueKey)
                          .idFromStringNamed(kj::str(actor.actorId),
                              actor.name.map([](kj::StringPtr n) { return kj::str(n); }));
            return actors->actor_for_alarm(kj::heap<ActorIdHandle>(kj::mv(id)));
          })) {}

kj::Maybe<kj::Own<FacetTreeIndex>> ActorStorage::Impl::getFacetTreeIndexIfNotEmpty(
    const kj::Directory& dir, kj::StringPtr rootKey) {
  return dir.tryOpenFile(kj::Path({kj::str(rootKey, ".facets")}), kj::WriteMode::MODIFY)
      .map([](kj::Own<const kj::File>&& file) { return kj::heap<FacetTreeIndex>(kj::mv(file)); });
}

kj::Path ActorStorage::Impl::getSqlitePath(
    kj::StringPtr rootKey, uint facetId, kj::StringPtr suffix) {
  if (facetId == 0) {
    return kj::Path({kj::str(rootKey, ".sqlite", suffix)});
  }
  return kj::Path({kj::str(rootKey, '.', facetId, ".sqlite", suffix)});
}

void ActorStorage::Impl::deleteFacet(
    const kj::Directory& dir, kj::StringPtr rootKey, FacetTreeIndex& index, uint facetId) {
  index.forEachChild(
      facetId, [&](uint childId, kj::StringPtr) { deleteFacet(dir, rootKey, index, childId); });
  // The database may not exist at all if the facet never ran.
  dir.tryRemove(getSqlitePath(rootKey, facetId));
  dir.tryRemove(getSqlitePath(rootKey, facetId, "-wal"));
  dir.tryRemove(getSqlitePath(rootKey, facetId, "-shm"));
}

void ActorStorage::Impl::deleteDescendantStorage(
    const kj::Directory& dir, kj::StringPtr rootKey, uint parentId) {
  KJ_IF_SOME(index, getFacetTreeIndexIfNotEmpty(dir, rootKey)) {
    index->forEachChild(
        parentId, [&](uint childId, kj::StringPtr) { deleteFacet(dir, rootKey, *index, childId); });
  } else {
    // No index, so no facets other than the root.
    KJ_ASSERT(parentId == 0);
  }
}

void ActorStorage::Impl::cloneFacet(const kj::Directory& dir,
    kj::StringPtr rootKey,
    FacetTreeIndex& index,
    uint srcId,
    uint dstId) {
  // Snapshot the children first: allocating the destination's ids mutates the index.
  struct Child {
    uint id;
    kj::String name;
  };
  kj::Vector<Child> children;
  index.forEachChild(srcId, [&](uint childId, kj::StringPtr childName) {
    children.add(Child{childId, kj::str(childName)});
  });
  for (auto& child: children) {
    cloneFacet(dir, rootKey, index, child.id, index.getId(dstId, child.name));
  }

  // A source without a database has no data, which is what the destination already has. The WAL
  // holds commits not yet checkpointed, so it is copied with the database.
  for (const auto& suffix: {""_kj, "-wal"_kj}) {
    auto src = getSqlitePath(rootKey, srcId, suffix);
    if (!dir.exists(src)) return;
    dir.transfer(
        getSqlitePath(rootKey, dstId, suffix), kj::WriteMode::CREATE, src, kj::TransferMode::COPY);
  }
  // A cluster captures a database's commits from its WAL's start, so the copy's WAL is folded
  // into it, out of the cluster's sight.
  if (actors->replicated()) {
    SqliteDatabase::Vfs vfs(dir);
    SqliteDatabase(vfs, getSqlitePath(rootKey, dstId), kj::WriteMode::MODIFY)
        .run("PRAGMA wal_checkpoint(TRUNCATE);");
    dir.tryRemove(getSqlitePath(rootKey, dstId, "-wal"));
  }
}

ActorStorage::ActorStorage(kj::Own<Impl> impl): impl(kj::mv(impl)) {}
ActorStorage::~ActorStorage() noexcept(false) = default;
ActorStorage::Impl& ActorStorage::getImpl() const {
  return *impl;
}

kj::Own<ActorStorage> factory_new_actor_storage(const WorkerFactory& factory,
    ::rust::Str path,
    ::rust::Str uniqueKey,
    ::rust::Box<ActorNamespaceHandle> actors) {
  kj::Maybe<kj::Own<const kj::Directory>> directory;
  if (!path.empty()) {
    auto& fs = factory.getImpl().fs;
    auto base = fs.getRoot().openSubdir(fs.getCurrentPath().evalNative(kj::str(path)),
        kj::WriteMode::CREATE | kj::WriteMode::MODIFY);
    directory = base->openSubdir(
        kj::Path({kj::str(uniqueKey)}), kj::WriteMode::CREATE | kj::WriteMode::MODIFY);
  }
  return kj::heap<ActorStorage>(kj::refcounted<ActorStorage::Impl>(
      factory, kj::mv(directory), kj::str(uniqueKey), kj::mv(actors)));
}

void actor_storage_set_alarm(
    const ActorStorage& storage, ::rust::Str actor, ::rust::Str name, uint64_t atMs) {
  auto key = ActorKey(kj::str(actor), name.empty() ? kj::Maybe<kj::String>() : kj::str(name));
  auto time = kj::UNIX_EPOCH + atMs * kj::MILLISECONDS;
  auto& scheduler = *storage.getImpl().alarmScheduler;
  // Only ever earlier: waking an object early is a no-op, late is a missed alarm.
  KJ_IF_SOME(current, scheduler.getAlarm(key)) {
    if (current <= time) return;
  }
  scheduler.setAlarm(key, time);
}

void actor_storage_delete_all(const ActorStorage& storage) {
  storage.getImpl().alarmScheduler->deleteAll();
}

void actor_storage_delete_facet(const ActorStorage& storage,
    ::rust::Str rootKey,
    kj::Maybe<uint32_t> parentFacetId,
    ::rust::Str name) {
  auto& impl = storage.getImpl();
  auto& dir = *KJ_UNWRAP_OR(impl.directory, return);
  auto key = kj::str(rootKey);
  // Without an index there can be no facet storage.
  KJ_IF_SOME(index, impl.getFacetTreeIndexIfNotEmpty(dir, key)) {
    impl.deleteFacet(dir, key, *index, index->getId(parentFacetId.orDefault(0), kj::str(name)));
  }
}

void actor_storage_clear(const ActorStorage& storage, ::rust::Str rootKey) {
  auto& impl = storage.getImpl();
  auto& dir = *KJ_UNWRAP_OR(impl.directory, return);
  auto key = kj::str(rootKey);
  impl.deleteDescendantStorage(dir, key, 0);
  for (const auto& suffix: {""_kj, "-wal"_kj, "-shm"_kj}) {
    dir.tryRemove(impl.getSqlitePath(key, 0, suffix));
  }
  dir.tryRemove(kj::Path({kj::str(key, ".facets")}));
}

void actor_storage_clone_facet(const ActorStorage& storage,
    ::rust::Str rootKey,
    kj::Maybe<uint32_t> parentFacetId,
    ::rust::Str src,
    ::rust::Str dst) {
  auto& impl = storage.getImpl();
  auto& dir = *KJ_UNWRAP_OR(impl.directory, return);
  auto key = kj::str(rootKey);
  // Without an index there is no storage to delete or copy.
  KJ_IF_SOME(index, impl.getFacetTreeIndexIfNotEmpty(dir, key)) {
    uint parentId = parentFacetId.orDefault(0);
    // The destination's storage goes first, as deleting the facet would; then the copy. A source
    // without a database has no data, which the emptied destination matches.
    uint dstId = index->getId(parentId, kj::str(dst));
    impl.deleteFacet(dir, key, *index, dstId);
    impl.cloneFacet(dir, key, *index, index->getId(parentId, kj::str(src)), dstId);
  }
}

kj::Maybe<uint32_t> actor_storage_facet_id(const ActorStorage& storage,
    ::rust::Str rootKey,
    kj::Maybe<uint32_t> parentFacetId,
    ::rust::Str name) {
  auto& dir = *KJ_UNWRAP_OR(storage.getImpl().directory, return kj::none);
  // The index is read from disk for this one lookup; the server keeps the number it yields.
  auto file = dir.openFile(
      kj::Path({kj::str(rootKey, ".facets")}), kj::WriteMode::CREATE | kj::WriteMode::MODIFY);
  return FacetTreeIndex(kj::mv(file)).getId(parentFacetId.orDefault(0), kj::str(name));
}

// =======================================================================================
// Actors

namespace {

// The actor's hooks into the server: the requests it raises for itself (alarms, hibernated
// WebSocket events, which restart the actor if needed), its facets, and its transitions between
// idle and active. The actor owns a reference as its loopback, so the hooks it borrows as its
// facet manager live as long as it does.
class ActorHooksImpl final: public Worker::Actor::Loopback,
                            public Worker::Actor::FacetManager,
                            public RequestTracker::Hooks,
                            public kj::Refcounted {
 public:
  explicit ActorHooksImpl(::rust::Box<ActorHooks> hooks): hooks(kj::mv(hooks)) {}

  const ActorHooks& getHooks() const {
    return *hooks;
  }

  kj::Own<WorkerInterface> getWorker(IoChannelFactory::SubrequestMetadata metadata) override {
    return hooks->start_request(kj::heap<RequestMetadata>(kj::mv(metadata)));
  }
  kj::Own<Worker::Actor::Loopback> addRef() override {
    return kj::addRef(*this);
  }

  uint getDepth() const override {
    return hooks->depth();
  }
  kj::Rc<IoChannelFactory::ActorChannel> getFacet(
      kj::StringPtr name, kj::Function<kj::Promise<StartInfo>()> getStartInfo) override {
    return subrequest_channel_into_kj(
        hooks->facet(toRust(name), kj::heap<FacetStart>(kj::mv(getStartInfo))));
  }
  void abortFacet(kj::StringPtr name, kj::Exception reason) override {
    hooks->abort_facet(toRust(name), reason);
  }
  void deleteFacet(kj::StringPtr name) override {
    hooks->delete_facet(toRust(name));
    lockOutputWhileCommitting();
  }
  void cloneFacet(kj::StringPtr src, kj::StringPtr dst) override {
    hooks->clone_facet(toRust(src), toRust(dst));
    lockOutputWhileCommitting();
  }

  void configureContainerOwner(CompiledWorker::Impl& worker, RequestTracker& requests) {
    compiledWorker = &worker;
    tracker = &requests;
  }

  kj::Own<Worker::Actor::WaitUntilTaskTracker> bindContainer(
      IoChannelFactory::HostContainerChannel& grant,
      kj::Rc<IoChannelFactory::SubrequestChannel> outbound,
      kj::Maybe<rpc::Container::Client>& client);

  IoChannelFactory::HostContainerAttachment attachHostContainer(HostContainerOwner& owner,
      ResolveHostContainerLease resolve,
      CaptureHostContainerSnapshot capture,
      kj::Rc<IoChannelFactory::SubrequestChannel> outbound) override;
  void requireHostContainerGrant(const IoChannelFactory::HostContainerChannel& grant) override;
  kj::Promise<void> ensureHostContainerAttached(
      const IoChannelFactory::HostContainerChannel& grant) override;
  kj::Promise<void> hostContainerStarted(const IoChannelFactory::HostContainerChannel& grant,
      kj::Maybe<kj::StringPtr> newLeaseKey) override;
  void revokeHostContainerCallbacks(
      kj::Maybe<const IoChannelFactory::HostContainerChannel&> grant = kj::none) override;
  kj::Maybe<kj::Own<IoChannelFactory::HostContainerEgressRegistrar>>
  getHostContainerEgressRegistrar() override {
    KJ_IF_SOME(value, registrar) {
      return kj::addRef(*value);
    }
    return kj::none;
  }

  void active() override {
    hooks->active();
  }
  void inactive() override {
    hooks->inactive();
  }

 private:
  ::rust::Box<ActorHooks> hooks;
  CompiledWorker::Impl* compiledWorker = nullptr;
  RequestTracker* tracker = nullptr;
  IoChannelFactory::HostContainerChannel* attachingGrant = nullptr;
  kj::Maybe<kj::Own<Worker::Actor::WaitUntilTaskTracker>> attachingTracker;
  kj::Rc<HostContainerState> requireHostContainerState(
      const IoChannelFactory::HostContainerChannel& grant);
  kj::Maybe<kj::Own<IoChannelFactory::HostContainerEgressRegistrar>> registrar;

  // In a cluster a change to the facet tree is acknowledged once it is durable, as a commit is.
  void lockOutputWhileCommitting() {
    if (!hooks->replicated()) return;
    auto& context = IoContext::current();
    auto commit = result_task_run(hooks->committer()->commit());
    context.addTask(context.lockOutputWhile(kj::mv(commit)).catch_([](kj::Exception&&) {
      // A failed commit broke the output gate, which breaks the actor.
    }));
  }
};

// Schedules a root actor's alarms with the namespace's scheduler, at once, and in a cluster indexes
// them after `priorTask`, as production's alarm manager orders its requests: the index takes them
// in the order they were made.
class ActorSqliteHooks final: public ActorSqlite::Hooks {
 public:
  ActorSqliteHooks(kj::Own<ActorStorage::Impl> storage, ActorKey actor)
      : storage(kj::mv(storage)),
        actor(kj::mv(actor)) {}

  kj::Promise<void> scheduleRun(
      kj::Maybe<kj::Date> newAlarmTime, kj::Promise<void> priorTask) override {
    uint64_t atMs = 0;
    KJ_IF_SOME(scheduledTime, newAlarmTime) {
      storage->alarmScheduler->setAlarm(actor, scheduledTime);
      atMs = (scheduledTime - kj::UNIX_EPOCH) / kj::MILLISECONDS;
    } else {
      storage->alarmScheduler->deleteAlarm(actor);
    }
    if (!storage->actors->replicated()) return kj::READY_NOW;
    // A new or earlier alarm is in the cluster's index before the commit setting it starts, so
    // that a peer wakes the object if this instance dies once it is durable, acknowledged or not.
    auto name = kj::str(kj::Maybe<kj::StringPtr>(actor.name).orDefault(""_kj));
    return priorTask.then(
        [storage = kj::addRef(*storage), id = kj::str(actor.actorId), name = kj::mv(name), atMs]() {
      return result_task_run(storage->actors->alarm_set(toRust(id), toRust(name), atMs));
    });
  }

  // The object came here with an alarm at `time`, which this instance has not scheduled. A failed
  // index write is written again by the index's next tidy.
  void opened(kj::Date time) {
    storage->alarmScheduler->setAlarm(actor, time);
    auto name = kj::Maybe<kj::StringPtr>(actor.name).orDefault(""_kj);
    auto atMs = (time - kj::UNIX_EPOCH) / kj::MILLISECONDS;
    result_task_run(storage->actors->alarm_opened(toRust(actor.actorId), toRust(name), atMs))
        .detach([](kj::Exception&& e) {
      KJ_LOG(WARNING, "indexing an alarm that came with its object failed", e);
    });
  }

 private:
  kj::Own<ActorStorage::Impl> storage;
  ActorKey actor;
};

// Facets have their own storage but no alarms: the scheduler delivers only to root actors.
class FacetAlarmHooks final: public ActorSqlite::Hooks {
 public:
  kj::Promise<void> scheduleRun(
      kj::Maybe<kj::Date> newAlarmTime, kj::Promise<void> priorTask) override {
    // The same message as the production storage factory's.
    JSG_FAIL_REQUIRE(Error, "Facets currently cannot set alarms.");
  }
};

// The actor's storage: SQLite in the namespace's directory, or an in-memory cache over empty
// storage when the namespace has no directory. None for an ephemeral actor.
Worker::Actor::MakeActorCacheFunc makeActorCacheFunc(kj::Own<ActorStorage::Impl> storage,
    const ActorStorageSpec& spec,
    kj::String rootKey,
    kj::Maybe<kj::String> actorName,
    kj::Maybe<::rust::Box<Committer>> committer) {
  return [storage = kj::mv(storage), durable = spec.durable, facetId = spec.facet_id,
             rootKey = kj::mv(rootKey), actorName = kj::mv(actorName),
             committer = kj::mv(committer)](const ActorCache::SharedLru& sharedLru,
             OutputGate& outputGate, ActorCache::Hooks& hooks,
             SqliteObserver& sqliteObserver) mutable -> kj::Maybe<kj::Own<ActorCacheInterface>> {
    if (!durable) return kj::none;
    if (storage->directory == kj::none) {
      // The cache never flushes (see NullIsolateLimitEnforcer), so this is in-memory storage.
      return kj::heap<ActorCache>(newEmptyReadOnlyActorStorage(), sharedLru, outputGate, hooks);
    }

    kj::Own<ActorSqlite::Hooks> sqliteHooks;
    kj::Maybe<ActorSqliteHooks&> rootHooks;
    uint selfId = facetId.orDefault(0);
    if (facetId == kj::none) {
      auto root =
          kj::heap<ActorSqliteHooks>(kj::addRef(*storage), ActorKey(rootKey.asPtr(), actorName));
      rootHooks = *root;
      sqliteHooks = kj::mv(root);
    } else {
      sqliteHooks = kj::heap<FacetAlarmHooks>();
    }

    auto db = kj::heap<SqliteDatabase>(storage->vfs, storage->getSqlitePath(rootKey, selfId),
        kj::WriteMode::CREATE | kj::WriteMode::MODIFY);
    // The database runs in WAL mode, also after `reset()` (which `deleteAll()` uses, and which
    // also deletes the child facets' storage; that is not transactional with the reset, as it is
    // in production).
    db->run("PRAGMA journal_mode=WAL;");
    db->afterReset([storage = kj::addRef(*storage), rootKey = kj::str(rootKey), selfId](
                       SqliteDatabase& db) mutable {
      storage->actors->database_reset(toRust(storage->getSqlitePath(rootKey, selfId).toString()));
      db.run("PRAGMA journal_mode=WAL;");
      storage->deleteDescendantStorage(*KJ_ASSERT_NONNULL(storage->directory), rootKey, selfId);
    });
    kj::Function<kj::Promise<void>(SpanParent)> commit = [](SpanParent) -> kj::Promise<void> {
      return kj::READY_NOW;
    };
    KJ_IF_SOME(c, committer) {
      commit = [c = kj::mv(c)](
                   SpanParent) -> kj::Promise<void> { return result_task_run(c->commit()); };
      committer = kj::none;
    }
    auto sqlite = kj::heap<ActorSqlite>(kj::mv(db), outputGate, kj::mv(commit), *sqliteHooks);
    KJ_IF_SOME(root, rootHooks) {
      if (storage->actors->replicated()) {
        KJ_IF_SOME(alarm, sqlite->getAlarm({}).tryGet<kj::Maybe<kj::Date>>()) {
          KJ_IF_SOME(time, alarm) {
            root.opened(time);
          }
        }
      }
    }
    return sqlite.attach(kj::mv(sqliteHooks));
  };
}

kj::Own<ContainerClient> acquireContainerClient(WorkerFactory::Impl& factory,
    config::Worker::ContainerEngine::Reader engine,
    kj::StringPtr id,
    kj::Maybe<kj::String> imageName,
    ContainerPrivileges privileges,
    kj::Maybe<kj::Rc<IoChannelFactory::SubrequestChannel>> outbound) {
  KJ_REQUIRE(!factory.containerShutdownStarted,
      "cannot acquire a container client after graceful shutdown has begun");
  KJ_REQUIRE(engine.isLocalDocker(),
      "dockerPath must be defined to enable containers on this Durable Object.");
  auto docker = engine.getLocalDocker();
  auto& state = *factory.containers.findOrCreate(id, [&]() {
    return decltype(factory.containers)::Entry{
      kj::str(id), kj::heap<WorkerFactory::Impl::Container>()};
  });
  KJ_IF_SOME(client, state.client) {
    return client.addRef();
  }

  KJ_REQUIRE(docker.hasContainerEgressInterceptorImage(),
      "containerEgressInterceptorImage must be configured for containers.");
  kj::Maybe<kj::String> sessionId;
  if (docker.getSessionId().size() > 0) sessionId = kj::str(docker.getSessionId());

  // Docker may still be removing the container for the client before this one, which would race
  // this client: that removal is cancelled, and this client waits for it to have ended.
  auto previousCleanup = state.cleanup.addBranch();
  state.canceler.cancel("a new container client took the container over"_kj);
  auto client = kj::refcounted<ContainerClient>(factory.byteStreamFactory, factory.timer,
      factory.network, factory.weakNetwork.addWeak(), kj::mv(outbound),
      kj::str(docker.getSocketPath()), kj::str(id), kj::mv(imageName),
      kj::str(docker.getContainerEgressInterceptorImage()), kj::mv(sessionId), factory.tasks,
      kj::mv(previousCleanup), [&state, &tasks = factory.tasks](kj::Promise<void> cleanup) {
    // The client's shutdown began: the next incarnation of the actor gets a new client.
    state.client = kj::none;
    state.cleanup = state.canceler.wrap(kj::mv(cleanup)).catch_([](kj::Exception&&) {}).fork();
    tasks.add(state.cleanup.addBranch());
  }, factory.channelTokenHandler, kj::mv(privileges));
  state.client = *client;
  return client;
}

class HostContainerStartedEvent final: public WorkerInterface::CustomEvent {
 public:
  explicit HostContainerStartedEvent(kj::Function<void()> validate): validate(kj::mv(validate)) {}

  kj::Promise<Result> run(kj::Own<IoContext_IncomingRequest> incoming,
      kj::Maybe<kj::StringPtr>,
      kj::Maybe<Worker_VersionInfo>,
      Frankenvalue,
      kj::TaskSet& tasks,
      bool) override {
    incoming->delivered();
    KJ_DEFER(incoming->drain(tasks, kj::mv(incoming)));
    validate();
    auto& context = incoming->getContext();
    auto& actor = JSG_REQUIRE_NONNULL(
        context.getActor(), Error, "Native Container attachment is unavailable.");
    actor.ensureConstructed(context);
    validate();
    co_await actor.hostContainerStarted();
    validate();
    co_return Result{.outcome = EventOutcome::OK};
  }
  kj::Promise<Result> sendRpc(capnp::HttpOverCapnpFactory&,
      capnp::ByteStreamFactory&,
      FrankenvalueHandler&,
      rpc::EventDispatcher::Client) override {
    JSG_FAIL_REQUIRE(Error, "Native Container attachment is local only.");
  }
  kj::Promise<Result> notSupported() override {
    JSG_FAIL_REQUIRE(Error, "Native Container attachment is unavailable.");
  }
  uint16_t getType() override {
    return 0;
  }
  tracing::EventInfo getEventInfo() const override {
    return tracing::CustomEventInfo();
  }

 private:
  kj::Function<void()> validate;
};

class HostContainerControlEvent final: public WorkerInterface::CustomEvent {
 public:
  explicit HostContainerControlEvent(kj::Function<kj::Promise<void>()> operation)
      : operation(kj::mv(operation)) {}
  kj::Promise<Result> run(kj::Own<IoContext_IncomingRequest> incoming,
      kj::Maybe<kj::StringPtr>,
      kj::Maybe<Worker_VersionInfo>,
      Frankenvalue,
      kj::TaskSet& tasks,
      bool) override {
    incoming->delivered();
    KJ_DEFER(incoming->drain(tasks, kj::mv(incoming)));
    co_await operation();
    co_return Result{.outcome = EventOutcome::OK};
  }
  kj::Promise<Result> sendRpc(capnp::HttpOverCapnpFactory&,
      capnp::ByteStreamFactory&,
      FrankenvalueHandler&,
      rpc::EventDispatcher::Client) override {
    JSG_FAIL_REQUIRE(Error, "Native Container control is local only.");
  }
  kj::Promise<Result> notSupported() override {
    JSG_FAIL_REQUIRE(Error, "Native Container control is unavailable.");
  }
  uint16_t getType() override {
    return 0;
  }
  tracing::EventInfo getEventInfo() const override {
    return tracing::CustomEventInfo();
  }

 private:
  kj::Function<kj::Promise<void>()> operation;
};

// Ordinary actors retain the upstream namespace/actor ID and optional session prefix.
kj::Own<ContainerClient> getContainerClient(WorkerFactory::Impl& factory,
    kj::StringPtr actorKey,
    config::Worker::ContainerEngine::Reader engine,
    config::Worker::DurableObjectNamespace::ContainerOptions::Reader options) {
  kj::StringPtr session;
  if (engine.isLocalDocker()) session = engine.getLocalDocker().getSessionId();
  auto id = session.size() > 0 ? kj::str("workerd-", session, "-", actorKey)
                               : kj::str("workerd-", actorKey);
  kj::Maybe<kj::String> imageName;
  if (options.getImageName().size() > 0) imageName = kj::str(options.getImageName());
  auto privilegeConf = options.getPrivileges();
  ContainerPrivileges privileges{
    .capabilities = KJ_MAP(c, privilegeConf.getCapabilities()) { return kj::str(c); },
    .devices =
        KJ_MAP(device, privilegeConf.getDevices()) {
    return ContainerPrivileges::Device{
      .pathOnHost = kj::str(device.getPathOnHost()),
      .pathInContainer = kj::str(device.getPathInContainer()),
      .cgroupPermissions = kj::str(device.getCgroupPermissions()),
    };
  },
    .securityOpt = KJ_MAP(o, privilegeConf.getSecurityOpt()) { return kj::str(o); },
  };

  return acquireContainerClient(
      factory, engine, id, kj::mv(imageName), kj::mv(privileges), kj::none);
}

}  // namespace

kj::Own<ContainerClient> acquireHostContainerClient(WorkerFactory::Impl& factory,
    config::Worker::ContainerEngine::Reader engine,
    const HostContainerLease& lease,
    ContainerPrivileges privileges,
    kj::Rc<IoChannelFactory::SubrequestChannel> outbound) {
  auto client = acquireContainerClient(factory, engine, lease.leaseKey, kj::str(lease.imageRef),
      kj::mv(privileges), kj::mv(outbound));
  client->setHostCredentials(kj::str(lease.controlToken), kj::str(lease.callbackToken));
  return client;
}

kj::Promise<void> runHostContainerControl(
    const ActorHooks& owner, kj::Function<kj::Promise<void>()> operation) {
  auto request = owner.start_request(kj::heap<RequestMetadata>());
  co_await request->customEvent(kj::heap<HostContainerControlEvent>(kj::mv(operation)));
}

kj::Promise<void> notifyHostContainerStarted(
    const ActorHooks& tenant, kj::Function<void()> validate) {
  auto request = tenant.start_request(kj::heap<RequestMetadata>());
  co_await request->customEvent(kj::heap<HostContainerStartedEvent>(kj::mv(validate)));
}

void host_container_state_active(const HostContainerState& state) {
  const_cast<HostContainerState&>(state).active();
}
void host_container_state_inactive(const HostContainerState& state) {
  const_cast<HostContainerState&>(state).inactive();
}
void host_container_state_revoke(const HostContainerState& state) {
  const_cast<HostContainerState&>(state).revoke();
}
bool host_container_state_retains_owner(const HostContainerState& state) {
  return state.retainsOwner();
}

namespace {

class HostContainerStateImpl final: public HostContainerState {
 public:
  HostContainerStateImpl(WorkerFactory::Impl& factory,
      config::Worker::ContainerEngine::Reader engine,
      ::rust::Box<ActorHooks> owner,
      ::rust::Box<ActorHooks> tenant,
      kj::Own<RequestTracker> tracker,
      kj::Own<IoChannelFactory::HostContainerChannel> grant,
      ResolveHostContainerLease resolve,
      CaptureHostContainerSnapshot capture,
      kj::Rc<IoChannelFactory::SubrequestChannel> outbound)
      : factory(factory),
        engine(engine),
        owner(kj::mv(owner)),
        tenant(kj::mv(tenant)),
        tracker(kj::mv(tracker)),
        grant(kj::mv(grant)),
        resolve(kj::mv(resolve)),
        capture(kj::mv(capture)),
        outbound(kj::mv(outbound)),
        inactivity(factory.timer, true, [this] { return stopIdle(); }) {}

  ~HostContainerStateImpl() noexcept(false) override {
    weak->invalidate();
  }

  void requireCurrent() const {
    JSG_REQUIRE(!revoked, Error, "Container execution authority changed.");
    tenant->require_host_container_tenant(*owner);
  }

  void requireLease(kj::StringPtr key) const {
    requireCurrent();
    JSG_REQUIRE(lease != kj::none && KJ_ASSERT_NONNULL(lease).leaseKey == key, Error,
        "Container execution authority changed.");
  }

  void active() override {
    if (!revoked) inactivity.active();
  }
  void inactive() override {
    if (!revoked) inactivity.inactive();
  }
  bool retainsOwner() const override {
    return !revoked && inactivity.retainsOwner();
  }

  void revoke() override {
    if (revoked) return;
    revoked = true;
    pendingControl.cancel("Container execution authority changed.");
    pendingEgress.cancel("Container execution authority changed.");
    waitUntilActivity.cancel("Container execution authority changed.");
    inactivity.reset();
    egress->revoke();
    clearLease();
    KJ_IF_SOME(channel, grant) {
      channel->revoke();
    }
    grant = kj::none;
    outbound = kj::none;
  }

  bool ownedBy(RequestTracker* ownerTracker) const {
    return tracker.get() == ownerTracker;
  }

  bool isGrant(const IoChannelFactory::HostContainerChannel& candidate) const {
    return grant.map([&](auto& channel) { return channel.get() == &candidate; }).orDefault(false);
  }

  class HostWaitUntilTracker final: public Worker::Actor::WaitUntilTaskTracker {
   public:
    explicit HostWaitUntilTracker(kj::Own<WeakRef<HostContainerStateImpl>> state)
        : state(kj::mv(state)) {}

    kj::Own<Worker::Actor::WaitUntilTaskHandle> registerTask() override {
      KJ_IF_SOME(current, state->tryGet()) {
        if (!current.revoked) {
          current.requireCurrent();
          auto held = current.waitUntilActivity
                          .wrap(kj::Promise<void>(kj::NEVER_DONE).attach(current.activity()))
                          .eagerlyEvaluate([](kj::Exception&&) {});
          return kj::heap<Handle>(kj::mv(held));
        }
      }
      return {};
    }

   private:
    class Handle final: public Worker::Actor::WaitUntilTaskHandle {
     public:
      explicit Handle(kj::Promise<void> held): held(kj::mv(held)) {}
      ~Handle() noexcept override {}

     private:
      kj::Promise<void> held;
    };
    kj::Own<WeakRef<HostContainerStateImpl>> state;
  };

  kj::Own<Worker::Actor::WaitUntilTaskTracker> makeWaitUntilTracker() {
    return kj::heap<HostWaitUntilTracker>(weak->addRef());
  }

  bool matches(const ActorHooks& candidate, IoChannelFactory::HostContainerChannel& channel) {
    if (revoked || !isGrant(channel)) return false;
    requireCurrent();
    candidate.require_host_container_tenant(*owner);
    return true;
  }

  IoChannelFactory::HostContainerAttachment attachment() {
    if (rpcServer == kj::none) {
      rpcServer = kj::refcounted<HostContainerRpc>(
          [weak = weak->addRef()](bool start, bool stop, bool completed, kj::String startup,
              kj::String key, bool monitor) {
        auto& self = fromWeak(*weak);
        return self.admit(start, stop, completed, kj::mv(startup), kj::mv(key), monitor)
            .attach(kj::addRef(self));
      },
          kj::addRef(*mutations),
          [weak = weak->addRef()](uint16_t method, capnp::AnyPointer::Reader params) {
        fromWeak(*weak).stage(method, params);
      },
          [weak = weak->addRef()](bool admitted, uint16_t method, kj::String hostPort,
              kj::Rc<IoChannelFactory::SubrequestChannel> channel) -> kj::Promise<void> {
        auto& self = fromWeak(*weak);
        auto keep = kj::addRef(self);
        auto protocol = getProtocol(method);
        if (admitted) {
          auto key = kj::str(KJ_ASSERT_NONNULL(self.lease).leaseKey);
          auto client = KJ_ASSERT_NONNULL(self.client)->addRef();
          co_await self.pendingEgress.wrap(
              client->registerHostEgress(protocol, hostPort, kj::mv(channel)));
          self.requireLease(key);
        } else {
          self.egress->registerMapping(protocol, hostPort, kj::mv(channel));
        }
      },
          [weak = weak->addRef()](
              kj::String key, kj::Maybe<kj::String> name, kj::Maybe<kj::String> directory) {
        auto& self = fromWeak(*weak);
        return self.snapshot(kj::mv(key), kj::mv(name), kj::mv(directory)).attach(kj::addRef(self));
      },
          [weak = weak->addRef()](
              int64_t durationMs) { fromWeak(*weak).inactivity.configure(durationMs); });
      if (!owner->host_container_active()) inactivity.inactive();
      inactivity.configure(10000);
    }
    auto& server = *KJ_ASSERT_NONNULL(rpcServer);
    capnp::Capability::Client capability(kj::addRef(server));
    return {capability.castAs<rpc::Container>(), kj::addRef(server)};
  }

 private:
  static HostContainerStateImpl& fromWeak(const WeakRef<HostContainerStateImpl>& weak) {
    auto& state = JSG_REQUIRE_NONNULL(weak.tryGet(), Error, "The Container owner has ended.");
    state.requireCurrent();
    return state;
  }

  static EgressProtocol getProtocol(uint16_t method) {
    KJ_REQUIRE(method == 8 || method == 9 || method == 13);
    return method == 8 ? EgressProtocol::HTTP
        : method == 9  ? EgressProtocol::HTTPS
                       : EgressProtocol::TCP;
  }

  void stage(uint16_t method, capnp::AnyPointer::Reader params) {
    auto registerArgs = [&](auto args) {
      egress->registerMapping(factory.channelTokenHandler, getProtocol(method), args.getHostPort(),
          args.getChannelToken());
    };
    if (method == 8) {
      registerArgs(params.getAs<rpc::Container::SetEgressHttpParams>());
    } else if (method == 9) {
      registerArgs(params.getAs<rpc::Container::SetEgressHttpsParams>());
    } else {
      registerArgs(params.getAs<rpc::Container::SetEgressTcpParams>());
    }
  }

  void clearLease() {
    completedStopKey = kj::none;
    KJ_IF_SOME(previous, client) {
      previous->shutdown();
    }
    client = kj::none;
    lease = kj::none;
  }

  kj::Own<void> activity() {
    return kj::refcounted<HostContainerActivity>(*tracker, factory.timer);
  }

  bool isCompletedStop(kj::StringPtr key) const {
    KJ_IF_SOME(stopped, completedStopKey) {
      if (stopped == key) {
        requireCurrent();
        return true;
      }
    }
    return false;
  }

  kj::Promise<kj::Maybe<HostContainerRpc::Resolved>> admit(
      bool start, bool stop, bool completed, kj::String startup, kj::String key, bool monitor) {
    if (stop && isCompletedStop(key)) co_return kj::none;
    if (key.size() > 0) requireLease(key);
    auto hold = activity();
    kj::Maybe<HostContainerLease> result;
    co_await control([&]() -> kj::Promise<void> {
      requireCurrent();
      if (stop && isCompletedStop(key)) co_return;
      if (stop && key.size() > 0) requireLease(key);
      result = co_await resolve(start, stop, completed, kj::mv(startup), kj::str(key), monitor);
    });
    requireCurrent();
    if (key.size() > 0) {
      KJ_IF_SOME(resolved, result) {
        JSG_REQUIRE(resolved.leaseKey == key, Error, "Container execution authority changed.");
      }
      if (stop && isCompletedStop(key)) co_return kj::none;
      requireLease(key);
    }
    if (monitor) hold = {};
    if (stop && completed) {
      requireLease(key);
      inactivity.reset();
      clearLease();
      completedStopKey = kj::str(key);
    }
    if (result == kj::none) co_return kj::none;
    auto& identity = KJ_ASSERT_NONNULL(result);
    if (lease != kj::none && KJ_ASSERT_NONNULL(lease).leaseKey == identity.leaseKey) {
      const auto& current = KJ_ASSERT_NONNULL(lease);
      JSG_REQUIRE(current.imageRef == identity.imageRef &&
              current.providerContractSha256 == identity.providerContractSha256,
          Error, "Container execution authority changed.");
      KJ_ASSERT_NONNULL(client)->setHostCredentials(
          kj::str(identity.controlToken), kj::str(identity.callbackToken));
    } else {
      clearLease();
      auto next = acquireHostContainerClient(
          factory, engine, identity, ContainerPrivileges{}, KJ_ASSERT_NONNULL(outbound).addRef());
      next->setHostEgressState(kj::addRef(*egress));
      next->setHostActivityFactory(
          [weak = weak->addRef(), key = kj::str(identity.leaseKey)]() -> kj::Own<void> {
        auto& state = fromWeak(*weak);
        state.requireLease(key);
        return state.activity();
      });
      client = kj::mv(next);
      lease = kj::mv(identity);
    }
    if (start && !inactivity.retainsOwner()) inactivity.configure(10000);
    const auto& current = KJ_ASSERT_NONNULL(lease);
    co_return HostContainerRpc::Resolved{
      rpc::Container::Client(KJ_ASSERT_NONNULL(client)->addRef()), kj::str(current.leaseKey),
      kj::mv(hold), current.inspection.clone()};
  }

  kj::Promise<HostContainerSnapshot> snapshot(
      kj::String key, kj::Maybe<kj::String> name, kj::Maybe<kj::String> directory) {
    requireLease(key);
    kj::Maybe<HostContainerSnapshot> result;
    co_await control([&]() -> kj::Promise<void> {
      requireLease(key);
      result = co_await capture(kj::str(key), kj::mv(name), kj::mv(directory));
    });
    requireLease(key);
    co_return kj::mv(KJ_ASSERT_NONNULL(result));
  }

  kj::Promise<void> control(kj::Function<kj::Promise<void>()> operation) {
    return pendingControl.wrap(runHostContainerControl(*owner, kj::mv(operation)));
  }

  kj::Promise<void> stopIdle() {
    requireCurrent();
    KJ_DEFER(if (!revoked) { owner->host_container_idle_finished(); });
    auto turn = mutations->take();
    KJ_DEFER(turn.fulfiller->fulfill());
    co_await turn.promise;
    requireCurrent();
    if (lease == kj::none) co_return;
    auto key = kj::str(KJ_ASSERT_NONNULL(lease).leaseKey);
    auto hold = activity();
    co_await control([&]() -> kj::Promise<void> {
      if (isCompletedStop(key)) co_return;
      requireLease(key);
      co_await resolve(false, true, false, kj::str(""), kj::str(key), false);
      if (isCompletedStop(key)) co_return;
      requireLease(key);
      co_await resolve(false, true, true, kj::str(""), kj::str(key), false);
    });
    if (isCompletedStop(key)) co_return;
    requireLease(key);
    clearLease();
    completedStopKey = kj::mv(key);
  }

  WorkerFactory::Impl& factory;
  config::Worker::ContainerEngine::Reader engine;
  ::rust::Box<ActorHooks> owner;
  ::rust::Box<ActorHooks> tenant;
  kj::Own<RequestTracker> tracker;
  kj::Maybe<kj::Own<IoChannelFactory::HostContainerChannel>> grant;
  ResolveHostContainerLease resolve;
  CaptureHostContainerSnapshot capture;
  kj::Maybe<kj::Rc<IoChannelFactory::SubrequestChannel>> outbound;
  kj::Own<WeakRef<HostContainerStateImpl>> weak =
      kj::refcounted<WeakRef<HostContainerStateImpl>>(kj::Badge<HostContainerStateImpl>(), *this);
  kj::Own<ContainerClient::EgressState> egress = kj::refcounted<ContainerClient::EgressState>();
  kj::Own<HostContainerRpc::MutationQueue> mutations =
      kj::refcounted<HostContainerRpc::MutationQueue>();
  kj::Maybe<kj::Own<HostContainerRpc>> rpcServer;
  kj::Maybe<HostContainerLease> lease;
  // The monitor and destroy RPCs can both finish the same lease.
  kj::Maybe<kj::String> completedStopKey;
  kj::Maybe<kj::Own<ContainerClient>> client;
  bool revoked = false;
  kj::Canceler pendingControl;
  kj::Canceler pendingEgress;
  kj::Canceler waitUntilActivity;
  HostContainerInactivity inactivity;
};

kj::Own<Worker::Actor::WaitUntilTaskTracker> ActorHooksImpl::bindContainer(
    IoChannelFactory::HostContainerChannel& grant,
    kj::Rc<IoChannelFactory::SubrequestChannel> outbound,
    kj::Maybe<rpc::Container::Client>& client) {
  attachingGrant = &grant;
  KJ_DEFER({
    attachingGrant = nullptr;
    attachingTracker = kj::none;
  });
  auto attachment = grant.attach(*this, kj::mv(outbound));
  client = kj::mv(attachment.client);
  registrar = kj::mv(attachment.egress);
  return kj::mv(KJ_ASSERT_NONNULL(attachingTracker));
}

IoChannelFactory::HostContainerAttachment ActorHooksImpl::attachHostContainer(
    HostContainerOwner& owner,
    ResolveHostContainerLease resolve,
    CaptureHostContainerSnapshot capture,
    kj::Rc<IoChannelFactory::SubrequestChannel> outbound) {
  auto& root = JSG_REQUIRE_NONNULL(kj::dynamicDowncastIfAvailable<ActorHooksImpl>(owner), Error,
      "Native Container attachment is unavailable.");
  hooks->require_host_container_tenant(*root.hooks);
  KJ_REQUIRE(root.compiledWorker != nullptr && root.tracker != nullptr);
  auto& compiled = *root.compiledWorker;
  auto& factory = compiled.factory.getImpl();
  JSG_REQUIRE(!compiled.isDynamic, Error, "Native Container attachment is unavailable.");
  KJ_REQUIRE(attachingGrant != nullptr);
  auto& grant = *attachingGrant;
  KJ_IF_SOME(previous, root.hooks->host_container_state()) {
    auto& state = kj::downcast<HostContainerStateImpl>(*previous);
    if (state.ownedBy(root.tracker) && state.matches(*hooks, grant)) {
      attachingTracker = state.makeWaitUntilTracker();
      return state.attachment();
    }
  }
  for (auto service: factory.config.getServices()) {
    if (service.getName() != compiled.name || !service.isWorker()) continue;
    auto engine = service.getWorker().getContainerEngine();
    KJ_REQUIRE(engine.isLocalDocker(),
        "dockerPath must be defined to enable containers on this Durable Object.");
    auto state =
        kj::rc<HostContainerStateImpl>(factory, engine, root.hooks->clone_host_container_hooks(),
            hooks->clone_host_container_hooks(), root.tracker->addRef(), kj::addRef(grant),
            kj::mv(resolve), kj::mv(capture), kj::mv(outbound));
    root.hooks->set_host_container_state(state.addRef());
    attachingTracker = state->makeWaitUntilTracker();
    return state->attachment();
  }
  JSG_FAIL_REQUIRE(Error, "Native Container attachment is unavailable.");
}

kj::Rc<HostContainerState> ActorHooksImpl::requireHostContainerState(
    const IoChannelFactory::HostContainerChannel& grant) {
  auto state = JSG_REQUIRE_NONNULL(
      hooks->host_container_state(), Error, "Native Container attachment is unavailable.");
  auto& current = kj::downcast<HostContainerStateImpl>(*state);
  JSG_REQUIRE(current.ownedBy(tracker) && current.isGrant(grant), Error,
      "Container execution authority changed.");
  current.requireCurrent();
  return state;
}

void ActorHooksImpl::requireHostContainerGrant(
    const IoChannelFactory::HostContainerChannel& grant) {
  requireHostContainerState(grant);
}

kj::Promise<void> ActorHooksImpl::ensureHostContainerAttached(
    const IoChannelFactory::HostContainerChannel& grant) {
  co_await result_task_run(hooks->prepare_host_container_tenant());
  requireHostContainerGrant(grant);
}

kj::Promise<void> ActorHooksImpl::hostContainerStarted(
    const IoChannelFactory::HostContainerChannel& grant, kj::Maybe<kj::StringPtr> newLeaseKey) {
  auto state = requireHostContainerState(grant);
  auto tenant = hooks->host_container_tenant();
  auto expected = newLeaseKey.map([](kj::StringPtr key) { return kj::str(key); });
  auto validate = [state = kj::mv(state), expected = kj::mv(expected)] {
    const auto& current = kj::downcast<const HostContainerStateImpl>(*state);
    KJ_IF_SOME(key, expected) {
      current.requireLease(key);
    } else {
      current.requireCurrent();
    }
  };
  validate();
  if (newLeaseKey != kj::none) tenant->reset_host_container_tenant(*hooks);
  co_await notifyHostContainerStarted(*tenant, kj::mv(validate));
}

void ActorHooksImpl::revokeHostContainerCallbacks(
    kj::Maybe<const IoChannelFactory::HostContainerChannel&> grant) {
  KJ_IF_SOME(state, hooks->host_container_state()) {
    auto& current = kj::downcast<HostContainerStateImpl>(*state);
    if (current.ownedBy(tracker) &&
        grant.map([&](auto& value) { return current.isGrant(value); }).orDefault(true)) {
      current.revoke();
    }
  }
}

}  // namespace

void stamp_current_actor_cause(RequestMetadata& metadata) {
  if (!IoContext::hasCurrent()) return;
  KJ_IF_SOME(actor, IoContext::current().getActor()) {
    auto loopback = actor.getLoopback();
    KJ_IF_SOME(hooks, kj::dynamicDowncastIfAvailable<ActorHooksImpl>(*loopback)) {
      hooks.getHooks().stamp_cause(metadata);
    }
  }
}

ActorHandle::ActorHandle(kj::Own<Worker::Actor::FacetManager> hooks,
    kj::Own<RequestTracker> tracker,
    kj::Own<Worker::Actor> actor)
    : hooks(kj::mv(hooks)),
      tracker(kj::mv(tracker)),
      actor(kj::mv(actor)) {}
ActorHandle::~ActorHandle() noexcept(false) {
  tracker->shutdown();
}
Worker::Actor& ActorHandle::getActor() const {
  return *actor;
}
kj::Own<Worker::Actor> ActorHandle::addRef() const {
  return actor->addRef();
}

kj::Own<ActorHandle> worker_new_actor(const CompiledWorker& worker,
    ::rust::Str className,
    kj::Maybe<kj::Own<Frankenvalue>> props,
    kj::Own<ActorIdHandle> id,
    const ActorStorage& storage,
    const ActorStorageSpec& spec,
    ::rust::Box<ActorHooks> hooks,
    kj::Maybe<kj::Rc<HibernationManager>> hibernationManager,
    kj::Maybe<const ContainerRef&> container) {
  auto& impl = worker.getImpl();
  auto actorId = Worker::Actor::cloneId(*id);

  // The name the actor was created with (`idFromName()`), for the alarm scheduler to persist so
  // that `ctx.id.name` is restored when the alarm fires after an eviction.
  kj::Maybe<kj::String> actorName;
  KJ_IF_SOME(doId, actorId.tryGet<kj::Own<ActorIdFactory::ActorId>>()) {
    actorName = doId->getName().map([](kj::StringPtr n) { return kj::str(n); });
  }
  kj::Maybe<::rust::Box<Committer>> committer;
  if (spec.replicated) committer = hooks->committer();
  auto makeActorCache = makeActorCacheFunc(kj::addRef(storage.getImpl()), spec,
      kj::str(spec.root_key), kj::mv(actorName), kj::mv(committer));

  auto makeStorage = [enableSql = spec.enable_sql](jsg::Lock& js, const Worker::Api& api,
                         ActorCacheInterface& actorCache) -> jsg::Ref<api::DurableObjectStorage> {
    return js.alloc<api::DurableObjectStorage>(
        js, IoContext::current().addObject(actorCache), enableSql);
  };

  Frankenvalue propsValue;
  KJ_IF_SOME(p, props) propsValue = kj::mv(*p);

  jsg::Dict<kj::String> images;
  kj::Maybe<rpc::Container::Client> containerClient;
  KJ_IF_SOME(ref, container) {
    auto& factory = impl.factory.getImpl();
    auto workerConf = factory.config.getServices()[ref.service_index].getWorker();
    auto options = workerConf.getDurableObjectNamespaces()[ref.namespace_index].getContainer();
    images.fields = KJ_MAP(image, options.getImages()) {
      return jsg::Dict<kj::String>::Field{
        .name = kj::str(image.getName()), .value = kj::str(image.getImage())};
    };
    auto actorKey = kj::str(storage.getImpl().uniqueKey, "-", actor_id_key(*id));
    containerClient = rpc::Container::Client(
        getContainerClient(factory, actorKey, workerConf.getContainerEngine(), options));
  }

  auto actorHooks = kj::refcounted<ActorHooksImpl>(kj::mv(hooks));
  auto requestTracker = kj::refcounted<RequestTracker>(*actorHooks);
  actorHooks->configureContainerOwner(impl, *requestTracker);
  kj::Maybe<kj::Own<Worker::Actor::WaitUntilTaskTracker>> waitUntilTracker;
  KJ_IF_SOME(source, impl.dynamicSource) {
    KJ_IF_SOME(grant, source.hostContainer) {
      if (kj::str(className) == grant->getClassName()) {
        JSG_REQUIRE(
            containerClient == kj::none, Error, "Container attachment is already configured.");
        images = grant->getImages();
        waitUntilTracker =
            actorHooks->bindContainer(*grant, impl.subrequestChannels[0].addRef(), containerClient);
      }
    }
  }
  auto classNameStr = kj::str(className);
  // The hibernation event type id is defined outside workerd; WebSocket hibernation needs one.
  static constexpr uint16_t hibernationEventTypeId = 8;
  auto actor = kj::refcounted<Worker::Actor>(impl.getWorker(), *requestTracker, kj::mv(actorId),
      true, kj::mv(makeActorCache), classNameStr.asPtr(), kj::mv(propsValue), kj::mv(makeStorage),
      kj::addRef(*actorHooks), impl.timerChannel, kj::refcounted<ActorObserver>(),
      kj::mv(hibernationManager), hibernationEventTypeId, kj::mv(containerClient), kj::mv(images),
      *actorHooks, kj::none, kj::none, kj::mv(waitUntilTracker));
  return kj::heap<ActorHandle>(kj::mv(actorHooks), kj::mv(requestTracker), kj::mv(actor));
}

kj::Own<ActorBroken> actor_on_broken(const ActorHandle& actor) {
  return kj::heap(actor.getActor().onBroken());
}

kj::Promise<void> actor_broken(kj::Own<ActorBroken> broken) {
  return kj::mv(*broken);
}

void actor_abort(const ActorHandle& actor, kj::Exception reason) {
  auto loopback = actor.getActor().getLoopback();
  KJ_IF_SOME(hooks, kj::dynamicDowncastIfAvailable<ActorHooksImpl>(*loopback)) {
    hooks.revokeHostContainerCallbacks();
  }
  actor.getActor().abort(reason);
}

void actor_stop(const ActorHandle& actor) {
  auto loopback = actor.getActor().getLoopback();
  KJ_IF_SOME(hooks, kj::dynamicDowncastIfAvailable<ActorHooksImpl>(*loopback)) {
    hooks.revokeHostContainerCallbacks();
  }
  actor.getActor().shutdown(0, kj::none);
}

bool actor_has_on_hibernate_handler(const ActorHandle& actor) {
  return actor.getActor().hasOnHibernateHandler();
}

bool actor_is_shared(const ActorHandle& actor) {
  return actor.getActor().isShared();
}

kj::Promise<kj::Own<ActorLock>> actor_lock(const ActorHandle& actor) {
  co_return kj::heap<ActorLock>(
      co_await actor.getActor().getWorker().takeAsyncLockWithoutRequest(nullptr));
}

bool actor_shutdown(
    const ActorHandle& handle, ::rust::Str reason, kj::Maybe<kj::Own<ActorLock>> lock) {
  auto& actor = handle.getActor();
  if (actor.isShared()) return false;
  KJ_IF_SOME(asyncLock, lock) {
    KJ_IF_SOME(manager, actor.getHibernationManager()) {
      actor.getWorker().runInLockScope(
          *asyncLock, [&](Worker::Lock& lock) { manager->hibernateWebSockets(lock); });
    }
  }
  actor.shutdown(0, KJ_EXCEPTION(DISCONNECTED, kj::str(reason)));
  return true;
}

void actor_reset_storage(const ActorHandle& actor) {
  KJ_IF_SOME(cache, actor.getActor().getPersistent()) {
    KJ_IF_SOME(db, cache.getSqliteDatabase()) {
      kj::runCatchingExceptions([&]() { db.reset(); });
    }
  }
}

void actor_close_storage(const ActorHandle& actor) {
  KJ_IF_SOME(cache, actor.getActor().getPersistent()) {
    KJ_IF_SOME(db, cache.getSqliteDatabase()) {
      db.close();
    }
  }
}

kj::Maybe<kj::Rc<HibernationManager>> actor_hibernation_manager(const ActorHandle& actor) {
  return actor.getActor().getHibernationManager();
}

kj::Promise<FacetStartInfo> facet_start_resolve(kj::Own<FacetStart> start) {
  auto info = co_await (*start)();
  co_await info.ensureAllResolved();
  co_return FacetStartInfo{
    .id = kj::heap<ActorIdHandle>(kj::mv(info.id)),
    .actor_class = KJ_REQUIRE_NONNULL(ActorClassChannelHandle::tryUnwrap(*info.actorClass),
        "a facet's class must be one the server made"),
    .logical_depth = info.logicalDepth,
  };
}

// =======================================================================================
// Containers

kj::Promise<void> factory_shutdown_containers(const WorkerFactory& factory) {
  auto& impl = factory.getImpl();
  impl.containerShutdownStarted = true;
  kj::Vector<kj::Promise<void>> cleanups(impl.containers.size());
  for (auto& entry: impl.containers) {
    // A client's shutdown replaces its entry's `cleanup`.
    KJ_IF_SOME(client, entry.value->client) client.shutdown();
    cleanups.add(entry.value->cleanup.addBranch());
  }
  return kj::joinPromises(cleanups.releaseAsArray());
}

kj::Promise<void> factory_stop_container(
    const WorkerFactory& factory, ::rust::Str uniqueKey, ::rust::Str actor) {
  auto& impl = factory.getImpl();
  // Container ids end in `<uniqueKey>-<actorId>` (getContainerClient).
  auto suffix = kj::str("-", uniqueKey, "-", actor);
  kj::Vector<kj::Promise<void>> cleanups;
  for (auto& entry: impl.containers) {
    if (!entry.key.endsWith(suffix)) continue;
    KJ_IF_SOME(client, entry.value->client) client.shutdown();
    cleanups.add(entry.value->cleanup.addBranch());
  }
  return kj::joinPromises(cleanups.releaseAsArray());
}

}  // namespace workerd::server
