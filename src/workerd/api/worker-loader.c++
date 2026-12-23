#include "worker-loader.h"

#include <workerd/api/actor-state.h>
#include <workerd/api/actor.h>
#include <workerd/api/http.h>
#include <workerd/api/streams/common.h>
#include <workerd/io/compatibility-date.h>
#include <workerd/io/features.h>
#include <workerd/io/io-context.h>
#include <workerd/util/completion-membrane.h>
#include <workerd/util/weak-refs.h>

#include <capnp/compat/json.h>
#include <capnp/message.h>
#include <kj/vector.h>

namespace workerd::api {

namespace {

class HostExtensionStreamSource final: public ReadableStreamSource {
 public:
  explicit HostExtensionStreamSource(
      kj::Promise<kj::Own<IoChannelFactory::HostExtensionChannel::Stream>> stream,
      IoContext& ioContext)
      : pending(kj::mv(stream)),
        ioContext(ioContext) {}

  kj::Promise<size_t> tryRead(void* buffer, size_t minBytes, size_t maxBytes) override {
    return tryReadImpl(buffer, minBytes, maxBytes).attach(ioContext.registerPendingEvent());
  }

 private:
  kj::Promise<size_t> tryReadImpl(void* buffer, size_t minBytes, size_t maxBytes) {
    if (eof) co_return 0;
    if (stream == kj::none) {
      stream = co_await kj::mv(KJ_ASSERT_NONNULL(pending));
      pending = kj::none;
    }
    size_t written = 0;
    size_t required = kj::max<size_t>(1, minBytes);
    auto output = kj::arrayPtr(static_cast<byte*>(buffer), maxBytes);
    while (written < required && written < maxBytes) {
      if (remaining == 0) {
        auto result = co_await KJ_ASSERT_NONNULL(stream)->read(1);
        KJ_REQUIRE(result.eof && result.payload.size() == 0,
            "host extension stream exceeded its byte limit");
        eof = true;
        break;
      }
      uint32_t requested =
          static_cast<uint32_t>(kj::min<size_t>(64 * 1024, kj::min(maxBytes - written, remaining)));
      auto result = co_await KJ_ASSERT_NONNULL(stream)->read(requested);
      KJ_REQUIRE(
          result.payload.size() <= requested, "host extension stream returned an oversized chunk");
      KJ_REQUIRE(result.eof || result.payload.size() != 0,
          "host extension stream returned an empty non-final chunk");
      output.slice(written, written + result.payload.size()).copyFrom(result.payload);
      written += result.payload.size();
      remaining -= result.payload.size();
      if (result.eof) {
        eof = true;
        break;
      }
    }
    co_return written;
  }

  void cancel(kj::Exception reason) override {
    KJ_IF_SOME(active, stream) {
      active->cancel();
    }
    pending = kj::none;
  }

  kj::Maybe<kj::Promise<kj::Own<IoChannelFactory::HostExtensionChannel::Stream>>> pending;
  kj::Maybe<kj::Own<IoChannelFactory::HostExtensionChannel::Stream>> stream;
  IoContext& ioContext;
  size_t remaining = 64 * 1024 * 1024;
  bool eof = false;
};

// Maximum total (uncompressed) size of all module bodies in a dynamically-loaded Worker. This
// mirrors the documented paid Worker uncompressed size limit (64 MB)
constexpr size_t MAX_DYNAMIC_WORKER_CODE_SIZE = 64 * 1024 * 1024;

// Maximum serialized size of the `env` object passed to a dynamically-loaded Worker. This is
// roughly the paid Worker analog of 128 environment variables at 5 KB each
constexpr size_t MAX_DYNAMIC_WORKER_ENV_SIZE = 1 * 1024 * 1024;

}  // namespace

namespace {

class HostFacetChannelImpl final: public IoChannelFactory::HostFacetChannel {
 public:
  explicit HostFacetChannelImpl(Worker::Actor::FacetManager& manager)
      : origin(IoContext::current().getWeakRef()),
        manager(manager) {}

  kj::Rc<IoChannelFactory::ActorChannel> getFacet(kj::String name,
      uint depth,
      kj::String id,
      kj::Rc<IoChannelFactory::ActorClassChannel> actorClass) override {
    requireActive();
    JSG_REQUIRE(depth > 0 && depth < DurableObjectFacets::MAX_FACET_TREE_DEPTH, Error,
        "Invalid host facet depth.");
    return manager.getFacet(name,
        [self = kj::addRef(*this), depth, id = kj::mv(id),
            actorClass = kj::mv(
                actorClass)]() mutable -> kj::Promise<Worker::Actor::FacetManager::StartInfo> {
      self->requireActive();
      return Worker::Actor::FacetManager::StartInfo{
        .actorClass = kj::mv(actorClass), .id = kj::mv(id), .logicalDepth = depth};
    });
  }

  void revoke() override {
    revoked = true;
  }

 private:
  void requireActive() {
    JSG_REQUIRE(!revoked && origin->tryGet() != kj::none, Error,
        "The host facet grant has ended or been revoked.");
  }
  // A strong parent reference would form a cycle through the hosted child's env. The facet
  // manager is valid for the originating host context's lifetime, just like its original IoPtr.
  kj::Own<IoContext::WeakRef> origin;
  Worker::Actor::FacetManager& manager;
  bool revoked = false;
};

class RevocableContainerEgress final: public IoChannelFactory::HostContainerEgressRegistrar {
 public:
  RevocableContainerEgress(
      kj::Own<HostContainerEgressRegistrar> inner, kj::Own<RevokerMembrane> membrane)
      : inner(kj::mv(inner)),
        membrane(kj::mv(membrane)) {}
  kj::Promise<void> registerEgress(uint16_t methodId,
      kj::String hostPort,
      kj::Rc<IoChannelFactory::SubrequestChannel> channel) override {
    return inner->registerEgress(methodId, kj::mv(hostPort), kj::mv(channel))
        .exclusiveJoin(KJ_ASSERT_NONNULL(membrane->onRevoked()))
        .catch_([](kj::Exception&&) {
      JSG_FAIL_REQUIRE(Error, "Container operation failed.");
    }).attach(kj::addRef(*this));
  }

 private:
  kj::Own<HostContainerEgressRegistrar> inner;
  kj::Own<RevokerMembrane> membrane;
};

class HostContainerChannelImpl final: public IoChannelFactory::HostContainerChannel {
 public:
  HostContainerChannelImpl(Worker::Actor::FacetManager& owner,
      kj::String className,
      ResolveHostContainerLease resolve,
      CaptureHostContainerSnapshot capture,
      jsg::Dict<kj::String> images)
      : origin(IoContext::current().getWeakRef()),
        owner(owner),
        className(kj::mv(className)),
        images(kj::mv(images)),
        resolve(kj::mv(resolve)),
        capture(kj::mv(capture)),
        revocation(kj::newPromiseAndFulfiller<void>()),
        membrane(kj::refcounted<RevokerMembrane>(
            kj::mv(revocation.promise).exclusiveJoin(IoContext::current().onAbort()))) {}

  ~HostContainerChannelImpl() noexcept(false) {
    weakSelf->invalidate();
  }

  IoChannelFactory::HostContainerAttachment attach(
      HostContainerOwner& child, kj::Rc<IoChannelFactory::SubrequestChannel> outbound) override {
    JSG_REQUIRE(!revoked && origin->tryGet() != kj::none, Error,
        "The Container attachment grant has been revoked.");
    auto attachment = child.attachHostContainer(owner,
        [weak = weakSelf->addRef()](bool start, bool stop, bool completed, kj::String startup,
            kj::String expectedLeaseKey, bool monitor) mutable {
      auto& self =
          JSG_REQUIRE_NONNULL(weak->tryGet(), Error, "The Container attachment grant has ended.");
      JSG_REQUIRE(!self.revoked && self.origin->tryGet() != kj::none, Error,
          "The Container attachment grant has been revoked.");
      return self
          .resolve(start, stop, completed, kj::mv(startup), kj::mv(expectedLeaseKey), monitor)
          .attach(kj::addRef(self));
    },
        [weak = weakSelf->addRef()](kj::String expectedLeaseKey, kj::Maybe<kj::String> name,
            kj::Maybe<kj::String> directory) mutable -> kj::Promise<HostContainerSnapshot> {
      auto& self =
          JSG_REQUIRE_NONNULL(weak->tryGet(), Error, "The Container attachment grant has ended.");
      auto keepAlive = kj::addRef(self);
      JSG_REQUIRE(!self.revoked && self.origin->tryGet() != kj::none, Error,
          "The Container attachment grant has been revoked.");
      auto result =
          co_await self.capture(kj::mv(expectedLeaseKey), kj::mv(name), kj::mv(directory));
      JSG_REQUIRE(!self.revoked && self.origin->tryGet() != kj::none, Error,
          "The Container attachment grant has been revoked.");
      co_return kj::mv(result);
    },
        kj::mv(outbound));
    attached = capnp::membrane(kj::mv(attachment.client), kj::addRef(*membrane));
    return {KJ_ASSERT_NONNULL(attached),
      kj::refcounted<RevocableContainerEgress>(kj::mv(attachment.egress), kj::addRef(*membrane))};
  }
  kj::Promise<void> start() override {
    JSG_REQUIRE(!revoked && origin->tryGet() != kj::none, Error,
        "The Container attachment grant has been revoked.");
    co_await owner.ensureHostContainerAttached(*this);
    auto& capability = JSG_REQUIRE_NONNULL(attached, Error, "Container attachment is unavailable.");
    if ((co_await capability.statusRequest().send()).getRunning()) {
      co_await owner.hostContainerStarted(*this, kj::none);
      co_return;
    }
    owner.requireHostContainerGrant(*this);
    auto lease = co_await resolve(true, false, false, kj::str(""), kj::str(""), false);
    owner.requireHostContainerGrant(*this);
    auto& execution = JSG_REQUIRE_NONNULL(lease, Error, "Container execution is unavailable.");
    JSG_REQUIRE(!revoked, Error, "The Container attachment grant has been revoked.");
    auto request =
        JSG_REQUIRE_NONNULL(attached, Error, "Container attachment is unavailable.").startRequest();
    capnp::JsonCodec codec;
    codec.decode(execution.nativeStartupJson, request);
    co_await request.send();
    co_await owner.hostContainerStarted(*this, execution.leaseKey.asPtr());
  }
  kj::StringPtr getClassName() const override {
    return className;
  }
  jsg::Dict<kj::String> getImages() const override {
    return jsg::Dict<kj::String>{
      .fields =
          KJ_MAP(field, images.fields) {
      return jsg::Dict<kj::String>::Field{
        .name = kj::str(field.name),
        .value = kj::str(field.value),
      };
    },
    };
  }
  void revoke() override {
    if (!revoked) {
      revoked = true;
      attached = kj::none;
      if (origin->tryGet() != kj::none) owner.revokeHostContainerCallbacks(*this);
      revocation.fulfiller->reject(KJ_EXCEPTION(DISCONNECTED, "Container attachment revoked."));
    }
  }

 private:
  kj::Own<WeakRef<HostContainerChannelImpl>> weakSelf =
      kj::refcounted<WeakRef<HostContainerChannelImpl>>(
          kj::Badge<HostContainerChannelImpl>(), *this);
  kj::Own<IoContext::WeakRef> origin;
  Worker::Actor::FacetManager& owner;
  kj::String className;
  const jsg::Dict<kj::String> images;
  ResolveHostContainerLease resolve;
  CaptureHostContainerSnapshot capture;
  kj::PromiseFulfillerPair<void> revocation;
  kj::Own<RevokerMembrane> membrane;
  bool revoked = false;
  kj::Maybe<rpc::Container::Client> attached;
};

}  // namespace

jsg::Promise<void> HostContainer::start(jsg::Lock& js) {
  return IoContext::current().awaitIo(
      js, channel->start().attach(kj::addRef(*channel)).catch_([](kj::Exception&&) {
    JSG_FAIL_REQUIRE(Error, "Container operation failed.");
  }));
}

jsg::Ref<HostFacets> WorkerLoaderFactory::getFacets(
    jsg::Lock& js, jsg::Ref<DurableObjectFacets> facets) {
  kj::Own<IoChannelFactory::HostFacetChannel> channel =
      kj::refcounted<HostFacetChannelImpl>(facets->getFacetManager());
  return js.alloc<HostFacets>(IoContext::current().addObject(kj::mv(channel)));
}

jsg::Ref<HostContainer> WorkerLoaderFactory::getContainer(jsg::Lock& js,
    jsg::Ref<DurableObjectFacets> facets,
    kj::String className,
    jsg::Function<jsg::Promise<jsg::Optional<HostContainerLease>>(
        bool, bool, bool, kj::String, kj::String, bool)> resolve,
    jsg::Function<jsg::Promise<HostContainerSnapshot>(
        kj::String, jsg::Optional<kj::String>, jsg::Optional<kj::String>)> capture,
    jsg::Dict<kj::String> images) {
  JSG_REQUIRE(
      className.size() > 0 && className.size() <= 256, TypeError, "Invalid Container class name.");
  auto& ioctx = IoContext::current();
  auto callback = ioctx.makeReentryCallbackWeak(
      [resolve = kj::mv(resolve)](jsg::Lock& js, IoContext& ioctx, bool start, bool stop,
          bool completed, kj::String startup, kj::String expectedLeaseKey, bool monitor) mutable {
    return resolve(js, start, stop, completed, kj::mv(startup), kj::mv(expectedLeaseKey), monitor)
        .then(js,
            ioctx.addFunctor(
                [](jsg::Lock& js, IoContext& ioctx,
                    jsg::Optional<HostContainerLease> lease) -> kj::Maybe<HostContainerLease> {
      KJ_IF_SOME(value, lease) {
        auto validDigest = [](kj::StringPtr text) {
          if (text.size() != 64) return false;
          for (auto c: text)
            if (!(c >= '0' && c <= '9') && !(c >= 'a' && c <= 'f')) return false;
          return true;
        };
        JSG_REQUIRE(validDigest(value.leaseKey) && validDigest(value.providerContractSha256) &&
                validDigest(value.controlToken) && validDigest(value.callbackToken) &&
                value.controlToken != value.callbackToken && value.imageRef.startsWith("sha256:") &&
                validDigest(value.imageRef.slice(7)),
            Error, "Invalid Container execution authority.");
        auto& inspection = value.inspection;
        JSG_REQUIRE(inspection.image.size() <= 584 && inspection.labels.size() <= 10, Error,
            "Invalid Container inspection authority.");
        for (auto c: inspection.image) {
          JSG_REQUIRE(c >= 0x21 && c <= 0x7e, Error, "Invalid Container inspection authority.");
        }
        for (auto i: kj::indices(inspection.labels)) {
          auto& label = inspection.labels[i];
          JSG_REQUIRE(label.name.size() > 0 && label.name.size() <= 16 && label.value.size() <= 64,
              Error, "Invalid Container inspection authority.");
          for (auto c: label.name) {
            JSG_REQUIRE(
                static_cast<kj::byte>(c) >= 0x20, Error, "Invalid Container inspection authority.");
          }
          for (auto c: label.value) {
            JSG_REQUIRE(
                static_cast<kj::byte>(c) >= 0x20, Error, "Invalid Container inspection authority.");
          }
          for (auto j: kj::zeroTo(i)) {
            JSG_REQUIRE(inspection.labels[j].name != label.name, Error,
                "Invalid Container inspection authority.");
          }
        }
        return kj::mv(value);
      }
      return kj::none;
    }));
  });
  auto captureCallback = ioctx.makeReentryCallbackWeak(
      [capture = kj::mv(capture)](jsg::Lock& js, IoContext& ioctx, kj::String expectedLeaseKey,
          kj::Maybe<kj::String> name, kj::Maybe<kj::String> directory) mutable {
    return capture(js, kj::mv(expectedLeaseKey), jsg::Optional<kj::String>(kj::mv(name)),
        jsg::Optional<kj::String>(kj::mv(directory)));
  });
  kj::Own<IoChannelFactory::HostContainerChannel> channel =
      kj::refcounted<HostContainerChannelImpl>(facets->getFacetManager(), kj::mv(className),
          kj::mv(callback), kj::mv(captureCallback), kj::mv(images));
  return js.alloc<HostContainer>(ioctx.addObject(kj::mv(channel)));
}

void HostFacets::create(jsg::Lock& js,
    kj::String name,
    uint depth,
    kj::String id,
    jsg::Ref<DurableObjectClass> actorClass) {
  DurableObjectFacets::requireValidFacetName(name);
  JSG_REQUIRE(depth > 0 && depth < DurableObjectFacets::MAX_FACET_TREE_DEPTH, Error,
      "Invalid host facet depth.");
  auto& ioctx = IoContext::current();
  kj::Own<IoChannelFactory::HostFacetChannel> capability;
  KJ_SWITCH_ONEOF(channel) {
    KJ_CASE_ONEOF(number, uint) {
      capability = ioctx.getIoChannelFactory().getHostFacetChannel(number);
    }
    KJ_CASE_ONEOF(local, IoOwn<IoChannelFactory::HostFacetChannel>) {
      capability = kj::addRef(*local);
    }
  }
  // Resolve the local class capability before returning; no JavaScript callback or raw class
  // needs to survive this request or cross the host manager's RPC boundary.
  auto actor = capability->getFacet(kj::mv(name), depth, kj::mv(id), actorClass->getChannel(ioctx));
}

void HostFacets::revoke(jsg::Lock& js) {
  KJ_IF_SOME(local, channel.tryGet<IoOwn<IoChannelFactory::HostFacetChannel>>()) {
    local->revoke();
    return;
  }
  JSG_FAIL_REQUIRE(Error, "Only the originating host can revoke a facet grant.");
}

jsg::Ref<Fetcher> WorkerStub::getEntrypoint(jsg::Lock& js,
    jsg::Optional<kj::Maybe<kj::String>> name,
    jsg::Optional<EntrypointOptions> options) {
  Frankenvalue props;
  kj::Maybe<ResourceLimits> limits;
  KJ_IF_SOME(o, options) {
    KJ_IF_SOME(p, o.props) {
      props = Frankenvalue::fromJs(js, p.getHandle(js));
    }
    limits = o.limits;
  }

  kj::Maybe<kj::String> entrypointName;
  KJ_IF_SOME(n, name) {
    KJ_IF_SOME(n2, n) {
      if (n2 != "default"_kj) {
        entrypointName = kj::mv(n2);
      }
    }
  }

  auto subreqChannel = channel->getEntrypoint(kj::mv(entrypointName), kj::mv(props), limits);
  return js.alloc<Fetcher>(IoContext::current().addObject(kj::mv(subreqChannel)));
}

jsg::Ref<DurableObjectClass> WorkerStub::getDurableObjectClass(jsg::Lock& js,
    jsg::Optional<kj::Maybe<kj::String>> name,
    jsg::Optional<EntrypointOptions> options) {
  Frankenvalue props;
  kj::Maybe<ResourceLimits> limits;
  KJ_IF_SOME(o, options) {
    KJ_IF_SOME(p, o.props) {
      props = Frankenvalue::fromJs(js, p.getHandle(js));
    }
    limits = o.limits;
  }

  kj::Maybe<kj::String> entrypointName;
  KJ_IF_SOME(n, name) {
    KJ_IF_SOME(n2, n) {
      if (n2 != "default"_kj) {
        entrypointName = kj::mv(n2);
      }
    }
  }

  return js.alloc<DurableObjectClass>(IoContext::current().addObject(
      channel->getActorClass(kj::mv(entrypointName), kj::mv(props), limits)));
}

jsg::Ref<WorkerStub> WorkerLoader::get(
    jsg::Lock& js, kj::Maybe<kj::String> name, jsg::Function<jsg::Promise<WorkerCode>()> getCode) {
  auto& ioctx = IoContext::current();

  // It's important that we use a *weak* reentry callback because this callback will held by the
  // WorkerStub and any entrypoint stubs in vends until they are GC'd. We don't want to create
  // a cycle where a request context holds itself open (which would block DO hibernation).
  auto reenterAndGetCode = ioctx.makeReentryCallbackWeak(
      [getCode = kj::mv(getCode), compatDateValidation = compatDateValidation,
          allowOpenComputePrivateEnv = allowOpenComputePrivateEnv](
          jsg::Lock& js, IoContext& ioctx) mutable {
    // getCode() is application-provided and may resolve its promise from a different context.
    // awaitJs() runs the conversion only in this context, and in the same continuation that hands
    // the resulting DynamicWorkerSource, which owns KJ objects, to the returned KJ promise.
    return ioctx.awaitJs(js, getCode(js),
        [compatDateValidation, allowOpenComputePrivateEnv](
            jsg::Lock& js, WorkerCode code) -> DynamicWorkerSource {
      return toDynamicWorkerSource(
          js, IoContext::current(), compatDateValidation, allowOpenComputePrivateEnv, kj::mv(code));
    });
  });

  auto isolateChannel = loadIsolate(ioctx, kj::mv(name), kj::mv(reenterAndGetCode));

  return js.alloc<WorkerStub>(ioctx.addObject(kj::mv(isolateChannel)));
}

jsg::Ref<WorkerStub> WorkerLoader::load(jsg::Lock& js, WorkerCode code) {
  auto& ioctx = IoContext::current();

  auto source = toDynamicWorkerSource(
      js, ioctx, compatDateValidation, allowOpenComputePrivateEnv, kj::mv(code));

  // Annoyingly, the callback we pass to `loadIsolate()` technically may be called any number of
  // times. Yes, even though we aren't providing an ID. The runtime can actually evict the isolate
  // while a stub still exists, as long as there is no active request on the stub, and then
  // recreate the isolate on the next request. Moreover, it may ultimately destroy the `ownContent`
  // in another thread, so we need to use atomic refcounting on it. Ugh!
  struct OwnContentWrapper: public kj::AtomicRefcounted {
    kj::Own<void> content;
    OwnContentWrapper(kj::Own<void> content): content(kj::mv(content)) {}
  };
  auto ownContentWrapper = kj::atomicRefcounted<OwnContentWrapper>(kj::mv(source.ownContent));

  auto isolateChannel = loadIsolate(ioctx, kj::none,
      [source = kj::mv(source), ownContentWrapper = kj::mv(ownContentWrapper)]() mutable {
    return source.clone(kj::atomicAddRef(*ownContentWrapper));
  });

  return js.alloc<WorkerStub>(ioctx.addObject(kj::mv(isolateChannel)));
}

jsg::Promise<jsg::JsRef<jsg::JsUint8Array>> WorkerLoader::preparePython(
    jsg::Lock& js, WorkerCode code) {
  JSG_REQUIRE(allowOpenComputePrivateEnv, TypeError,
      "Python preparation requires a host-issued WorkerLoader grant.");
  JSG_REQUIRE(code.mainModule.endsWith(".py"_kj), TypeError,
      "Python preparation requires a Python main module.");
  JSG_REQUIRE(code.openComputePythonSnapshot == kj::none, TypeError,
      "Python preparation does not accept an existing snapshot.");
  auto& ioctx = IoContext::current();
  auto source = toDynamicWorkerSource(js, ioctx, compatDateValidation, true, kj::mv(code));
  JSG_REQUIRE(source.compatibilityFlags.getPythonDedicatedSnapshot(), TypeError,
      "Python preparation requires dedicated snapshots to be enabled.");
  source.preparePython = true;
  // Preparation is a single-use operation: its stub is retained only until the result settles.
  auto isolate = loadIsolate(
      ioctx, kj::none, [source = kj::mv(source)]() mutable -> kj::Promise<DynamicWorkerSource> {
    return kj::mv(source);
  });
  auto result = isolate->takePythonSnapshot();
  return ioctx.awaitIo(js, kj::mv(result),
      [isolate = kj::mv(isolate)](jsg::Lock& js, kj::Array<byte> snapshot) mutable {
    JSG_REQUIRE(snapshot.size() >= 16 && snapshot.size() <= 128 * 1024 * 1024, RangeError,
        "Prepared Python snapshot size is invalid.");
    return jsg::JsUint8Array::create(js, snapshot.asPtr()).addRef(js);
  });
}

kj::Own<WorkerStubChannel> WorkerLoader::loadIsolate(IoContext& ioctx,
    kj::Maybe<kj::String> name,
    kj::Function<kj::Promise<DynamicWorkerSource>()> fetchSource) {
  KJ_SWITCH_ONEOF(channel) {
    KJ_CASE_ONEOF(number, uint) {
      return ioctx.getIoChannelFactory().loadIsolate(number, kj::mv(name), kj::mv(fetchSource));
    }
    KJ_CASE_ONEOF(capability, IoOwn<IoChannelFactory::WorkerLoaderChannel>) {
      return capability->loadIsolate(kj::mv(name), kj::mv(fetchSource));
    }
  }
  KJ_UNREACHABLE;
}

void WorkerLoader::serialize(jsg::Lock& js, jsg::Serializer& serializer) {
  KJ_IF_SOME(handler, serializer.getExternalHandler()) {
    KJ_IF_SOME(table, kj::tryDowncast<Frankenvalue::CapTableBuilder>(handler)) {
      KJ_SWITCH_ONEOF(channel) {
        KJ_CASE_ONEOF(number, uint) {
          auto capability =
              IoContext::current().getIoChannelFactory().getWorkerLoaderChannel(number);
          serializer.writeRawUint32(table.add(capability->forTransfer()));
          serializer.writeRawUint32(allowOpenComputePrivateEnv ? 1 : 0);
          return;
        }
        KJ_CASE_ONEOF(capability, IoOwn<IoChannelFactory::WorkerLoaderChannel>) {
          serializer.writeRawUint32(table.add(capability->forTransfer()));
          serializer.writeRawUint32(allowOpenComputePrivateEnv ? 1 : 0);
          return;
        }
      }
    }
  }
  JSG_FAIL_REQUIRE(DOMDataCloneError, "WorkerLoader can only be transferred into a dynamic env.");
}

jsg::Ref<WorkerLoader> WorkerLoader::deserialize(
    jsg::Lock& js, rpc::SerializationTag tag, jsg::Deserializer& deserializer) {
  KJ_IF_SOME(handler, deserializer.getExternalHandler()) {
    KJ_IF_SOME(table, kj::tryDowncast<Frankenvalue::CapTableReader>(handler)) {
      auto& cap = KJ_REQUIRE_NONNULL(table.get(deserializer.readRawUint32()),
          "serialized WorkerLoader had invalid cap table index");
      auto privateFlag = deserializer.readRawUint32();
      JSG_REQUIRE(privateFlag <= 1, DOMDataCloneError, "invalid WorkerLoader grant");
      KJ_IF_SOME(channel, kj::tryDowncast<IoChannelCapTableEntry>(cap)) {
        return js.alloc<WorkerLoader>(
            channel.getChannelNumber(IoChannelCapTableEntry::WORKER_LOADER),
            CompatibilityDateValidation::CODE_VERSION, privateFlag == 1);
      }
    }
  }
  JSG_FAIL_REQUIRE(DOMDataCloneError, "WorkerLoader can only be transferred into a dynamic env.");
}

void HostFacets::serialize(jsg::Lock& js, jsg::Serializer& serializer) {
  KJ_IF_SOME(handler, serializer.getExternalHandler()) {
    KJ_IF_SOME(table, kj::tryDowncast<Frankenvalue::CapTableBuilder>(handler)) {
      KJ_IF_SOME(local, channel.tryGet<IoOwn<IoChannelFactory::HostFacetChannel>>()) {
        serializer.writeRawUint32(table.add(kj::addRef(*local)));
        return;
      }
    }
  }
  JSG_FAIL_REQUIRE(
      DOMDataCloneError, "Host facet grants cannot be transferred again or persisted.");
}

jsg::Ref<HostFacets> HostFacets::deserialize(
    jsg::Lock& js, rpc::SerializationTag tag, jsg::Deserializer& deserializer) {
  KJ_IF_SOME(handler, deserializer.getExternalHandler()) {
    KJ_IF_SOME(table, kj::tryDowncast<Frankenvalue::CapTableReader>(handler)) {
      auto& cap = KJ_REQUIRE_NONNULL(table.get(deserializer.readRawUint32()),
          "serialized host facets had invalid cap table index");
      KJ_IF_SOME(channel, kj::tryDowncast<IoChannelCapTableEntry>(cap)) {
        return js.alloc<HostFacets>(channel.getChannelNumber(IoChannelCapTableEntry::HOST_FACETS));
      }
    }
  }
  JSG_FAIL_REQUIRE(
      DOMDataCloneError, "Host facet grants can only be transferred into a dynamic env.");
}

jsg::Ref<WorkerLoader> WorkerLoaderFactory::get(jsg::Lock& js, kj::String name) {
  auto& ioctx = IoContext::current();
  return js.alloc<WorkerLoader>(
      ioctx.addObject(
          ioctx.getIoChannelFactory().createWorkerLoaderNamespace(channel, kj::mv(name))),
      CompatibilityDateValidation::CODE_VERSION);
}

jsg::Ref<WorkerLoader> WorkerLoaderFactory::getPrivate(jsg::Lock& js, kj::String name) {
  auto& ioctx = IoContext::current();
  return js.alloc<WorkerLoader>(
      ioctx.addObject(
          ioctx.getIoChannelFactory().createWorkerLoaderNamespace(channel, kj::mv(name))),
      CompatibilityDateValidation::CODE_VERSION, true);
}

jsg::Promise<jsg::JsRef<jsg::JsUint8Array>> HostExtensionPort::call(
    jsg::Lock& js, uint32_t method, jsg::JsBufferSource payload) {
  static constexpr size_t MAX_PAYLOAD = 8 * 1024 * 1024;
  JSG_REQUIRE(payload.size() <= MAX_PAYLOAD, RangeError, "Host extension payload is too large.");

  auto& ioctx = IoContext::current();
  kj::Own<IoChannelFactory::HostExtensionChannel> capability;
  KJ_SWITCH_ONEOF(channel) {
    KJ_CASE_ONEOF(number, uint) {
      capability = ioctx.getIoChannelFactory().getHostExtensionChannel(number);
    }
    KJ_CASE_ONEOF(local, IoOwn<IoChannelFactory::HostExtensionChannel>) {
      capability = kj::addRef(*local);
    }
  }

  auto bytes = kj::heapArray<byte>(payload.asArrayPtr());
  auto promise = capability->call(method, kj::mv(bytes));
  return ioctx.awaitIo(js, kj::mv(promise),
      [capability = kj::mv(capability)](jsg::Lock& js, kj::Array<byte> response) mutable {
    JSG_REQUIRE(
        response.size() <= MAX_PAYLOAD, RangeError, "Host extension response is too large.");
    return jsg::JsUint8Array::create(js, response.asPtr()).addRef(js);
  });
}

JsReadableStream HostExtensionPort::stream(
    jsg::Lock& js, uint32_t method, jsg::JsBufferSource payload) {
  static constexpr size_t MAX_PAYLOAD = 8 * 1024 * 1024;
  JSG_REQUIRE(payload.size() <= MAX_PAYLOAD, RangeError, "Host extension payload is too large.");
  auto& ioctx = IoContext::current();
  kj::Own<IoChannelFactory::HostExtensionChannel> capability;
  KJ_SWITCH_ONEOF(channel) {
    KJ_CASE_ONEOF(number, uint) {
      capability = ioctx.getIoChannelFactory().getHostExtensionChannel(number);
    }
    KJ_CASE_ONEOF(local, IoOwn<IoChannelFactory::HostExtensionChannel>) {
      capability = kj::addRef(*local);
    }
  }
  auto bytes = kj::heapArray<byte>(payload.asArrayPtr());
  auto opened = capability->openStream(method, kj::mv(bytes)).attach(kj::mv(capability));
  return JsReadableStream::create(
      js, ioctx, kj::heap<HostExtensionStreamSource>(kj::mv(opened), ioctx));
}

void HostExtensionPort::serialize(jsg::Lock& js, jsg::Serializer& serializer) {
  KJ_IF_SOME(handler, serializer.getExternalHandler()) {
    KJ_IF_SOME(table, kj::tryDowncast<Frankenvalue::CapTableBuilder>(handler)) {
      KJ_IF_SOME(local, channel.tryGet<IoOwn<IoChannelFactory::HostExtensionChannel>>()) {
        serializer.writeRawUint32(table.add(kj::addRef(*local)));
        return;
      }
    }
  }
  JSG_FAIL_REQUIRE(
      DOMDataCloneError, "Host extension ports cannot be transferred again or persisted.");
}

jsg::Ref<HostExtensionPort> HostExtensionPort::deserialize(
    jsg::Lock& js, rpc::SerializationTag tag, jsg::Deserializer& deserializer) {
  KJ_IF_SOME(handler, deserializer.getExternalHandler()) {
    KJ_IF_SOME(table, kj::tryDowncast<Frankenvalue::CapTableReader>(handler)) {
      auto& cap = KJ_REQUIRE_NONNULL(table.get(deserializer.readRawUint32()),
          "serialized host extension port had invalid cap table index");
      KJ_IF_SOME(channel, kj::tryDowncast<IoChannelCapTableEntry>(cap)) {
        return js.alloc<HostExtensionPort>(
            channel.getChannelNumber(IoChannelCapTableEntry::HOST_EXTENSION));
      }
    }
  }
  JSG_FAIL_REQUIRE(
      DOMDataCloneError, "Host extension ports can only be transferred into a dynamic env.");
}

jsg::Ref<HostExtensionPort> HostExtensionFactory::get(jsg::Lock& js, kj::String identity) {
  JSG_REQUIRE(identity.size() > 0 && identity.size() <= 128, TypeError,
      "Host extension session identity is invalid.");
  auto& ioctx = IoContext::current();
  return js.alloc<HostExtensionPort>(ioctx.addObject(
      ioctx.getIoChannelFactory().createHostExtensionSession(channel, kj::mv(identity))));
}

void WorkerLoaderFactory::revoke(jsg::Lock& js, kj::String name) {
  IoContext::current().getIoChannelFactory().revokeWorkerLoaderNamespace(channel, kj::mv(name));
}

void WorkerLoaderFactory::revokePrefix(jsg::Lock& js, kj::String prefix) {
  IoContext::current().getIoChannelFactory().revokeWorkerLoaderNamespacePrefix(
      channel, kj::mv(prefix));
}

jsg::Ref<Fetcher> WorkerLoaderFactory::getEntrypoint(jsg::Lock& js,
    jsg::Ref<WorkerStub> stub,
    kj::Array<jsg::Ref<Fetcher>> tails,
    jsg::Optional<kj::Maybe<kj::String>> name,
    jsg::Optional<WorkerStub::EntrypointOptions> options) {
  auto& ioctx = IoContext::current();
  JSG_REQUIRE(tails.size() <= 16, TypeError, "Too many host Dynamic Worker collectors.");
  auto entrypoint = stub->getEntrypoint(js, kj::mv(name), kj::mv(options));
  auto channels = KJ_MAP(tail, tails) {
    auto channel = tail->getSubrequestChannel(ioctx);
    channel->requireAllowsTransfer();
    return kj::mv(channel);
  };
  return js.alloc<Fetcher>(ioctx.addObject(ioctx.getIoChannelFactory().wrapWorkerLoaderEntrypoint(
      channel, entrypoint->getSubrequestChannel(ioctx), kj::mv(channels))));
}

DynamicWorkerSource WorkerLoader::toDynamicWorkerSource(jsg::Lock& js,
    IoContext& ioctx,
    CompatibilityDateValidation compatDateValidation,
    bool allowOpenComputePrivateEnv,
    WorkerCode code) {
  // Object-form load() calls this before creating a stub. Keep the optional default in a value:
  // KJ_REQUIRE can capture a reference to its condition beyond the default temporary's lifetime.
  const bool hostPolicy = code.openComputeHostPolicy.orDefault(false);
  KJ_IF_SOME(policy, code.openComputeHostPolicy) {
    JSG_REQUIRE(allowOpenComputePrivateEnv, TypeError,
        "Host policy requires a host-issued WorkerLoader grant.");
    JSG_REQUIRE(policy, TypeError, "Host policy must be enabled when specified.");
  }
  if (code.openComputePrivateEnv != kj::none) {
    JSG_REQUIRE(allowOpenComputePrivateEnv, TypeError,
        "Private WorkerCode bindings require a host-issued WorkerLoader grant.");
    JSG_REQUIRE(
        hostPolicy, TypeError, "Private WorkerCode bindings require the configured host policy.");
  }

  auto extractedSource = extractSource(js, code);

  // Set up compat flags for Python Workers so that the caller doesn't have to specify them
  // manually.
  if (code.mainModule.endsWith(".py"_kj)) {
    bool hasPythonWorkers = false;
    bool userExplicitlyEnabledExternalSdk = false;
    bool hasExternalSdkDisabled = false;

    KJ_IF_SOME(f, code.compatibilityFlags) {
      for (auto& flag: f) {
        if (flag == "python_workers"_kj) {
          hasPythonWorkers = true;
        } else if (flag == "enable_python_external_sdk"_kj) {
          userExplicitlyEnabledExternalSdk = true;
        } else if (flag == "disable_python_external_sdk"_kj) {
          hasExternalSdkDisabled = true;
        }
      }
    }

    // TODO: We currently need to disable the external SDK because we have no way to include the
    // SDK in dynamic workers. Once RM-28738 is implemented we may be able to get rid of this.
    bool addExternalSdkDisable = !userExplicitlyEnabledExternalSdk && !hasExternalSdkDisabled;

    if (!hasPythonWorkers || addExternalSdkDisable) {
      kj::Vector<kj::String> flags;
      KJ_IF_SOME(f, code.compatibilityFlags) {
        flags.reserve(f.size() + 2);
        for (auto& flag: f) {
          flags.add(kj::mv(flag));
        }
      }
      if (!hasPythonWorkers) {
        flags.add(kj::str("python_workers"_kj));
      }
      if (addExternalSdkDisable) {
        flags.add(kj::str("disable_python_external_sdk"_kj));
      }
      code.compatibilityFlags = flags.releaseAsArray();
    }
  }

  auto ownCompatFlags = extractCompatFlags(js, code, compatDateValidation);
  CompatibilityFlags::Reader compatFlags = *ownCompatFlags;

  KJ_IF_SOME(snapshot, code.openComputePythonSnapshot) {
    JSG_REQUIRE(allowOpenComputePrivateEnv, TypeError,
        "Prepared Python snapshots require a host-issued WorkerLoader grant.");
    JSG_REQUIRE(code.mainModule.endsWith(".py"_kj), TypeError,
        "Prepared Python snapshots require a Python main module.");
    JSG_REQUIRE(compatFlags.getPythonDedicatedSnapshot(), TypeError,
        "Prepared Python snapshots require dedicated snapshots to be enabled.");
    JSG_REQUIRE(snapshot.size() >= 16 && snapshot.size() <= 128 * 1024 * 1024, RangeError,
        "Prepared Python snapshot size is invalid.");
  }

  Frankenvalue env;
  KJ_IF_SOME(codeEnv, code.env) {
    env = Frankenvalue::fromJs(js, codeEnv.getHandle(js));
  }
  KJ_IF_SOME(bindings, code.openComputeBindings) {
    JSG_REQUIRE(allowOpenComputePrivateEnv, TypeError,
        "Typed WorkerCode bindings require a host-issued WorkerLoader grant.");
    JSG_REQUIRE(bindings.fields.size() <= 128, RangeError, "Too many typed WorkerCode bindings.");
    if (code.env == kj::none) env = Frankenvalue::fromJs(js, js.obj());
    for (auto& binding: bindings.fields) {
      JSG_REQUIRE(binding.name.size() > 0 && binding.name.size() <= 64 &&
              binding.name != "__proto__"_kj && binding.name != "constructor"_kj &&
              binding.name != "prototype"_kj,
          TypeError, "Invalid typed WorkerCode binding name.");
      KJ_IF_SOME(codeEnv, code.env) {
        JSG_REQUIRE(!codeEnv.getHandle(js).has(js, binding.name, jsg::JsObject::HasOption::OWN),
            TypeError, "Typed WorkerCode binding conflicts with env.");
      }
      auto& value = binding.value;
      uint16_t tag;
      if (value.kind == "kvNamespace"_kj) {
        tag = static_cast<uint16_t>(rpc::SerializationTag::KV_NAMESPACE);
      } else if (value.kind == "r2Bucket"_kj) {
        tag = static_cast<uint16_t>(rpc::SerializationTag::R2_BUCKET);
      } else if (value.kind == "queue"_kj) {
        tag = static_cast<uint16_t>(rpc::SerializationTag::WORKER_QUEUE);
      } else if (value.kind == "service"_kj) {
        tag = static_cast<uint16_t>(rpc::SerializationTag::OPEN_COMPUTE_SERVICE_FETCHER);
      } else if (value.kind == "wrapped"_kj) {
        tag = static_cast<uint16_t>(rpc::SerializationTag::SERVICE_STUB);
      } else {
        JSG_FAIL_REQUIRE(TypeError, "Unsupported typed WorkerCode binding kind.");
      }
      JSG_REQUIRE((value.kind == "wrapped"_kj) == (value.wrapperModule != kj::none), TypeError,
          "Only wrapped WorkerCode bindings require an internal wrapper module.");
      KJ_IF_SOME(wrapper, value.wrapperModule) {
        JSG_REQUIRE(wrapper.size() <= 128 && wrapper.startsWith("cloudflare-internal:"_kj),
            TypeError, "Typed WorkerCode wrappers must be internal modules.");
      }
      auto transport = value.fetcher->getSubrequestChannel(ioctx);
      transport->requireAllowsTransfer();
      auto capability = [&]() {
        KJ_IF_SOME(wrapper, value.wrapperModule) {
          return Frankenvalue::fromWrappedCapability(tag, transport.toOwn(), kj::mv(wrapper));
        }
        return Frankenvalue::fromCapability(tag, transport.toOwn());
      }();
      env.setProperty(kj::mv(binding.name), kj::mv(capability));
    }
  }
  Frankenvalue privateEnv;
  KJ_IF_SOME(codePrivateEnv, code.openComputePrivateEnv) {
    privateEnv = Frankenvalue::fromJs(js, codePrivateEnv.getHandle(js));
  }
  auto publicEstimate = env.estimateSize();
  auto privateEstimate = privateEnv.estimateSize();
  JSG_REQUIRE(publicEstimate <= MAX_DYNAMIC_WORKER_ENV_SIZE &&
          privateEstimate <= MAX_DYNAMIC_WORKER_ENV_SIZE - publicEstimate,
      Error, "Dynamic Worker env size (", publicEstimate + privateEstimate,
      " bytes) exceeds the maximum allowed size of ", MAX_DYNAMIC_WORKER_ENV_SIZE, " bytes.");

  kj::Maybe<kj::Rc<IoChannelFactory::SubrequestChannel>> globalOutbound;
  KJ_IF_SOME(maybeOut, code.globalOutbound) {
    KJ_IF_SOME(out, maybeOut) {
      auto channel = out->getSubrequestChannel(ioctx);
      channel->requireAllowsTransfer();
      globalOutbound = kj::mv(channel);
    } else {
      // Application passed `null` to disable internet access. Leave `globalOutbound` as
      // `kj::none`.
    }
  } else {
    // Inherit the calling worker's global outbound channel.
    //
    // Note we don't need to enforce transferrability in this case because if it was the global
    // outbound of the parent, it must be OK to be the global outbound of the child.
    globalOutbound =
        ioctx.getIoChannelFactory().getSubrequestChannel(IoContext::NULL_CLIENT_CHANNEL);
  }

  kj::Maybe<kj::Rc<IoChannelFactory::SubrequestChannel>> cacheApiOutbound;
  KJ_IF_SOME(cache, code.openComputeCache) {
    JSG_REQUIRE(allowOpenComputePrivateEnv, TypeError,
        "Cache backend requires a host-issued WorkerLoader grant.");
    auto channel = cache->getSubrequestChannel(ioctx);
    channel->requireAllowsTransfer();
    cacheApiOutbound = kj::mv(channel);
  }

  kj::Array<kj::Rc<IoChannelFactory::SubrequestChannel>> tailChannels;
  KJ_IF_SOME(tails, code.tails) {
    tailChannels = KJ_MAP(tail, tails) {
      auto channel = tail->getSubrequestChannel(ioctx);
      channel->requireAllowsTransfer();
      return kj::mv(channel);
    };
  }

  kj::Array<kj::Rc<IoChannelFactory::SubrequestChannel>> streamingTailChannels;
  KJ_IF_SOME(streamingTails, code.streamingTails) {
    JSG_REQUIRE(code.allowExperimental.orDefault(false), Error,
        "Streaming tail workers are experimental. You must pass the option "
        "'allowExperimental: true' to the worker loader to use them");

    streamingTailChannels = KJ_MAP(tail, streamingTails) {
      auto channel = tail->getSubrequestChannel(ioctx);
      channel->requireAllowsTransfer();
      return kj::mv(channel);
    };
  }

  kj::Maybe<kj::Own<IoChannelFactory::HostContainerChannel>> hostContainer;
  KJ_IF_SOME(container, code.openComputeContainer) {
    JSG_REQUIRE(allowOpenComputePrivateEnv && hostPolicy, TypeError,
        "Container attachment requires the configured host policy.");
    hostContainer = container->getChannel();
  }

  return {.source = kj::mv(extractedSource),
    .compatibilityFlags = compatFlags,
    .limits = code.limits,
    .env = kj::mv(env),
    .privateEnv = kj::mv(privateEnv),
    .hostPolicy = hostPolicy,
    .hostContainer = kj::mv(hostContainer),
    .pythonSnapshot = kj::mv(code.openComputePythonSnapshot),
    .globalOutbound = kj::mv(globalOutbound),
    .cacheApiOutbound = kj::mv(cacheApiOutbound),
    .tails = kj::mv(tailChannels),
    .streamingTails = kj::mv(streamingTailChannels),
    .ownContent = ownCompatFlags.attach(kj::mv(code.modules), kj::mv(code.mainModule)),
    .ownContentIsRpcResponse = false};
}

// Builds WASM module content from an already-compiled `WebAssembly.Module`, sharing the compiled
// code with the loaded worker rather than recompiling. `body` points at the module's wire bytes,
// which are owned by the compiled module itself.
static Worker::Script::ModuleContent extractWasmModuleContent(
    jsg::Lock& js, jsg::V8Ref<v8::WasmModuleObject>& wasmModule) {
  auto compiled = wasmModule.getHandle(js)->GetCompiledModule();
  auto wireBytes = compiled.GetWireBytesRef();
  return Worker::Script::WasmModule{
    .body = kj::arrayPtr(wireBytes.data(), wireBytes.size()),
    .compiledModule = kj::mv(compiled),
    .compiledWithEsmIntegrationBuiltins = js.isWasmEsmIntegrationBuiltinsEnabled(),
    .compiledWithWasmSourceUrlSupport = js.isWasmSourceUrlSupportEnabled(),
  };
}

Worker::Script::Source WorkerLoader::extractSource(jsg::Lock& js, WorkerCode& code) {
  JSG_REQUIRE(code.modules.fields.size() > 0, TypeError,
      "Dynamic Worker code must contain at least one module.");

  auto modules = KJ_MAP(entry, code.modules.fields) -> Worker::Script::Module {
    KJ_SWITCH_ONEOF(entry.value) {
      KJ_CASE_ONEOF(text, kj::String) {
        if (entry.name.endsWith(".py"_kj)) {
          return {
            .name = entry.name,
            .content = Worker::Script::PythonModule{.body = text},
          };
        }

        if (entry.name.endsWith(".js"_kj)) {
          return {
            .name = entry.name,
            .content = Worker::Script::EsModule{.body = text},
          };
        }

        // Python packages bundled in Workers can have non-code files (METADATA, RECORD, etc),
        // so we don't limit file extensions for Python workers.
        if (code.mainModule.endsWith(".py"_kj) && entry.name.startsWith("python_modules/"_kj)) {
          return {
            .name = entry.name,
            .content = Worker::Script::TextModule{.body = text},
          };
        }

        if (entry.name.endsWith(".ts"_kj) || entry.name.endsWith(".tsx"_kj) ||
            entry.name.endsWith(".jsx"_kj)) {
          JSG_FAIL_REQUIRE(TypeError,
              "Module name must end with '.js' or '.py' (or the content must be an object ",
              "indicating the type explicitly). Got: ", entry.name,
              ". If you're trying to load TypeScript, bundle it first with ",
              "'@cloudflare/worker-bundler' and pass the generated JavaScript modules.");
        }

        JSG_FAIL_REQUIRE(TypeError,
            "Module name must end with '.js' or '.py' (or the content must be an object ",
            "indicating the type explicitly). Got: ", entry.name);
      }
      KJ_CASE_ONEOF(wasmModule, jsg::V8Ref<v8::WasmModuleObject>) {
        // An already-compiled `WebAssembly.Module` (e.g. from a source phase import).
        return {
          .name = entry.name,
          .content = extractWasmModuleContent(js, wasmModule),
        };
      }
      KJ_CASE_ONEOF(module, Module) {
        uint fieldCount = (module.js != kj::none) + (module.cjs != kj::none) +
            (module.text != kj::none) + (module.data != kj::none) + (module.json != kj::none) +
            (module.py != kj::none) + (module.wasm != kj::none);
        JSG_REQUIRE(fieldCount == 1, TypeError,
            "Each module must contain exactly one of 'js', 'cjs', 'text', 'data', 'json', 'py', or 'wasm'. "
            "Module '",
            entry.name, "' contained ", fieldCount, " properties.");

        return {.name = entry.name, .content = [&]() -> Worker::Script::ModuleContent {
          KJ_IF_SOME(js, module.js) {
            // TODO: this might need typescript transpilation too.
            return Worker::Script::EsModule{.body = js};
          } else KJ_IF_SOME(cjs, module.cjs) {
            return Worker::Script::CommonJsModule{.body = cjs};
          } else KJ_IF_SOME(text, module.text) {
            return Worker::Script::TextModule{.body = text};
          } else KJ_IF_SOME(data, module.data) {
            // The kj::Array<const byte> produced by jsg::asBytes() points into a V8
            // BackingStore. If the user passed a *resizable* ArrayBuffer they can call
            // resize(0) (or transfer/detach) after load() returns but before the child
            // isolate is compiled asynchronously, leaving us with a (ptr,len) into
            // PROT_NONE pages. Copy now so the bytes survive until compileDataGlobal().
            data = kj::heapArray<const kj::byte>(data.asPtr());
            return Worker::Script::DataModule{.body = data};
          } else KJ_IF_SOME(json, module.json) {
            kj::StringPtr serialized =
                module.serializedJson.emplace(js.serializeJson(kj::mv(json)));
            // We moved out of `json`, making it an empty V8Ref, explicitly
            // clear out the field as we don't intend to re-use this
            module.json = kj::none;
            return Worker::Script::JsonModule{.body = serialized};
          } else KJ_IF_SOME(py, module.py) {
            return Worker::Script::PythonModule{.body = py};
          } else KJ_IF_SOME(wasm, module.wasm) {
            KJ_SWITCH_ONEOF(wasm) {
              KJ_CASE_ONEOF(bytes, kj::Array<const byte>) {
                // Same as `data` above: copy out of the V8 BackingStore before going async.
                bytes = kj::heapArray<const kj::byte>(bytes.asPtr());
                return Worker::Script::WasmModule{.body = bytes};
              }
              KJ_CASE_ONEOF(wasmModule, jsg::V8Ref<v8::WasmModuleObject>) {
                // No copy needed here: the wire bytes are owned by the compiled module itself,
                // not the V8 heap.
                return extractWasmModuleContent(js, wasmModule);
              }
            }
            KJ_UNREACHABLE;
          } else {
            KJ_UNREACHABLE;
          }
        }()};
      }
    }
    KJ_UNREACHABLE;
  };

  bool isPython = code.mainModule.endsWith(".py"_kj);
  // Disallow Python modules when the main module is a JS module. Also tally up the
  // total size of all module bodies so we can enforce the worker code size limit.
  // This behavior is deliberately not replicated for Python main modules since Python packages
  // can contain arbitrary .js files.
  size_t totalCodeSize = 0;
  for (auto& module: modules) {
    auto isPythonModule = module.content.is<Worker::Script::PythonModule>();
    if (!isPython && isPythonModule) {
      JSG_FAIL_REQUIRE(TypeError, "Module \"", module.name,
          "\" is a Python module, but the main module isn't a Python module.");
    }

    KJ_SWITCH_ONEOF(module.content) {
      KJ_CASE_ONEOF(m, Worker::Script::EsModule) {
        totalCodeSize += m.body.size();
      }
      KJ_CASE_ONEOF(m, Worker::Script::CommonJsModule) {
        totalCodeSize += m.body.size();
      }
      KJ_CASE_ONEOF(m, Worker::Script::TextModule) {
        totalCodeSize += m.body.size();
      }
      KJ_CASE_ONEOF(m, Worker::Script::DataModule) {
        totalCodeSize += m.body.size();
      }
      KJ_CASE_ONEOF(m, Worker::Script::WasmModule) {
        totalCodeSize += m.body.size();
      }
      KJ_CASE_ONEOF(m, Worker::Script::JsonModule) {
        totalCodeSize += m.body.size();
      }
      KJ_CASE_ONEOF(m, Worker::Script::PythonModule) {
        totalCodeSize += m.body.size();
      }
      KJ_CASE_ONEOF(m, Worker::Script::ObsoletePythonRequirement) {}
      KJ_CASE_ONEOF(m, Worker::Script::CapnpModule) {}
    }
  }

  JSG_REQUIRE(totalCodeSize <= MAX_DYNAMIC_WORKER_CODE_SIZE, Error, "Dynamic Worker code size (",
      totalCodeSize, " bytes) exceeds the maximum allowed size of ", MAX_DYNAMIC_WORKER_CODE_SIZE,
      " bytes.");

  return Worker::Script::ModulesSource{
    .mainModule = code.mainModule,
    .modules = kj::mv(modules),
    .isPython = isPython,
  };
}

kj::Own<CompatibilityFlags::Reader> WorkerLoader::extractCompatFlags(
    jsg::Lock& js, WorkerCode& code, CompatibilityDateValidation compatDateValidation) {
  bool allowExperimental = code.allowExperimental.orDefault(false);
  if (!FeatureFlags::get(js).getWorkerdExperimental()) {
    JSG_REQUIRE(!allowExperimental, Error,
        "'allowExperimental' is only allowed when the calling worker has the 'experimental' "
        "compat flag set.");
  }

  kj::ArrayPtr<const kj::String> compatFlags;
  KJ_IF_SOME(f, code.compatibilityFlags) {
    compatFlags = f;
  }

  capnp::word scratch[capnp::sizeInWords<CompatibilityFlags>() + 4]{};
  capnp::MallocMessageBuilder compatFlagsMessage(scratch);
  auto compatFlagsBuilder = compatFlagsMessage.getRoot<CompatibilityFlags>();

  SimpleWorkerErrorReporter errorReporter;

  // allowedExperimentalFlags is nullptr on purpose, a worker loader being trusted with specific
  // experimental flags should not imply that it can delegate that trust to its dynamic workers.
  compileCompatibilityFlags(code.compatibilityDate, compatFlags, compatFlagsBuilder, errorReporter,
      allowExperimental, compatDateValidation, nullptr);

  if (!errorReporter.errors.empty()) {
    JSG_FAIL_REQUIRE(Error, errorReporter.errors.front());
  }

  return capnp::clone(compatFlagsBuilder.asReader());
}

kj::Maybe<kj::Own<jsg::Wrappable>> WorkerLoader::snapshotClone() const {
  if (allowOpenComputePrivateEnv) return kj::none;
  KJ_IF_SOME(number, channel.tryGet<uint>()) {
    return ownAsWrappable(kj::refcounted<WorkerLoader>(number, compatDateValidation));
  }
  return kj::none;
}

}  // namespace workerd::api
