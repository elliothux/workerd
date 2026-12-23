// Copyright (c) 2026 Cloudflare, Inc.
// Licensed under the Apache 2.0 license found in the LICENSE file or at:
//     https://opensource.org/licenses/Apache-2.0

#include "host-extension.h"

#include <workerd/io/host-extension.capnp.h>

#include <capnp/rpc-twoparty.h>

#if _WIN32
#include <kj-rs-io/async-io.h>

#include <cstdint>
#include <limits>
#endif

namespace workerd::server {

kj::Promise<kj::Own<kj::AsyncIoStream>> HostExtensionBroker::acquire(kj::String identity) {
  KJ_REQUIRE(
      identity.size() > 0 && identity.size() <= 128, "invalid host extension session identity");
  auto previous = queue.addBranch();
  auto turn = kj::newPromiseAndFulfiller<void>();
  queue = turn.promise.fork();
  auto result = kj::newPromiseAndFulfiller<kj::Own<kj::AsyncIoStream>>();
  // The broker stream is ordered. Keep reading this response even if the caller is canceled, or
  // the next acquire could consume the abandoned FD and attach it to the wrong identity.
  tasks.add(previous.then([this, identity = kj::mv(identity), done = kj::mv(turn.fulfiller),
                              result = kj::mv(result.fulfiller)]() mutable {
    auto frame = kj::heapArray<byte>(6 + identity.size());
    frame[0] = 'O';
    frame[1] = 'C';
    frame[2] = 'H';
    frame[3] = '1';
    frame[4] = static_cast<byte>(identity.size() >> 8);
    frame[5] = static_cast<byte>(identity.size());
    frame.slice(6).copyFrom(identity.asBytes());
    return acquireForCaller(kj::mv(frame), kj::mv(result), kj::mv(done));
  }));
  return kj::mv(result.promise);
}

kj::Promise<void> HostExtensionBroker::acquireForCaller(kj::Array<byte> frame,
    kj::Own<kj::PromiseFulfiller<kj::Own<kj::AsyncIoStream>>> result,
    kj::Own<kj::PromiseFulfiller<void>> done) {
  KJ_DEFER(done->fulfill());
  try {
    auto acquired = co_await acquireOne(kj::mv(frame));
    if (result->isWaiting()) result->fulfill(kj::mv(acquired));
  } catch (kj::Exception& exception) {
    if (result->isWaiting()) result->reject(kj::mv(exception));
  }
}

kj::Promise<kj::Own<kj::AsyncIoStream>> HostExtensionBroker::acquireOne(kj::Array<byte> frame) {
  co_await stream->write(frame.asPtr());
#if _WIN32
  byte response[14];
  // Reads exact 14 bytes (handling partial reads) and throws on premature EOF.
  co_await stream->read(kj::arrayPtr(response));
  KJ_REQUIRE(response[0] == 'O' && response[1] == 'C' && response[2] == 'H' && response[3] == 'W',
      "invalid host extension broker response magic");
  KJ_REQUIRE(response[4] == 1, "unsupported host extension broker response version");
  byte status = response[5];
  uint64_t handle = 0;
  for (size_t i = 6; i < sizeof(response); ++i) {
    handle = (handle << 8) | static_cast<uint64_t>(response[i]);
  }
  if (status != 0) {
    KJ_REQUIRE(handle == 0, "invalid host extension broker error response");
    switch (status) {
      case 1:
        KJ_FAIL_REQUIRE("host extension session unauthorized");
      case 2:
        KJ_FAIL_REQUIRE("host extension session unavailable");
      default:
        KJ_FAIL_REQUIRE("invalid host extension broker response status");
    }
  }
  KJ_REQUIRE(handle != 0 && handle != std::numeric_limits<uint64_t>::max(),
      "invalid host extension broker handle");
  co_return kj_rs_io::wrapPipeHandle(handle);
#else
  byte status;
  kj::OwnFd fd;
  auto result = co_await stream->tryReadWithFds(&status, 1, 1, &fd, 1);
  KJ_REQUIRE(result.byteCount == 1 && result.capCount == 1 && status == 0,
      "invalid host extension broker response");
  co_return lowLevelProvider.wrapSocketFd(kj::mv(fd));
#endif
}

kj::Promise<void> HostExtensionBroker::watchDisconnect() {
  return stream->whenWriteDisconnected().then(
      []() -> kj::Promise<void> { KJ_FAIL_REQUIRE("host extension broker disconnected"); });
}

class HostExtensionSession final: public IoChannelFactory::HostExtensionChannel {
 public:
  HostExtensionSession(HostExtensionBroker& broker, kj::String identity)
      : broker(broker),
        identity(kj::mv(identity)) {}

  kj::Promise<kj::Array<byte>> call(uint32_t method, kj::Array<byte> payload) override {
    // ponytail: serialize calls per port; split acquisition from RPC concurrency if extension
    // throughput becomes material for the single-machine deployment profile.
    auto turn = getTurn();
    co_await turn.ready;
    KJ_DEFER(turn.done->fulfill());
    try {
      if (connection == kj::none) {
        auto stream = co_await broker.acquire(kj::str(identity));
        connection = kj::refcounted<Connection>(kj::mv(stream));
      }
      auto& active = KJ_ASSERT_NONNULL(connection);
      auto request = active->client.callRequest();
      request.setMethod(method);
      request.setPayload(payload);
      auto response = co_await request.send();
      auto result = response.getPayload();
      KJ_REQUIRE(result.size() <= 8 * 1024 * 1024, "host extension response is too large");
      co_return kj::heapArray<byte>(result.asBytes());
    } catch (...) {
      connection = kj::none;
      throw;
    }
  }

  kj::Promise<kj::Own<Stream>> openStream(uint32_t method, kj::Array<byte> payload) override {
    auto turn = getTurn();
    co_await turn.ready;
    KJ_DEFER(turn.done->fulfill());
    try {
      if (connection == kj::none) {
        auto stream = co_await broker.acquire(kj::str(identity));
        connection = kj::refcounted<Connection>(kj::mv(stream));
      }
      auto active = kj::addRef(*KJ_ASSERT_NONNULL(connection));
      auto request = active->client.openStreamRequest();
      request.setMethod(method);
      request.setPayload(payload);
      auto remote = request.send().getStream();
      co_return kj::refcounted<RemoteStream>(kj::addRef(*this), kj::mv(active), kj::mv(remote));
    } catch (...) {
      connection = kj::none;
      throw;
    }
  }

 private:
  struct Connection: public kj::Refcounted {
    explicit Connection(kj::Own<kj::AsyncIoStream> stream)
        : stream(kj::mv(stream)),
          rpcSystem(*this->stream),
          client(rpcSystem.bootstrap().castAs<rpc::HostExtension>()) {}

    kj::Own<kj::AsyncIoStream> stream;
    capnp::TwoPartyClient rpcSystem;
    rpc::HostExtension::Client client;
  };

  class RemoteStream final: public Stream {
   public:
    RemoteStream(kj::Own<HostExtensionSession> owner,
        kj::Own<Connection> connection,
        rpc::HostExtensionStream::Client client)
        : owner(kj::mv(owner)),
          connection(kj::mv(connection)),
          client(kj::mv(client)) {}

    kj::Promise<ReadResult> read(uint32_t maxBytes) override {
      KJ_REQUIRE(maxBytes > 0 && maxBytes <= 64 * 1024, "invalid host extension stream read size");
      try {
        auto request = client.readRequest();
        request.setMaxBytes(maxBytes);
        auto response = co_await request.send();
        auto payload = response.getPayload();
        KJ_REQUIRE(payload.size() <= maxBytes, "host extension stream returned an oversized chunk");
        co_return ReadResult{
          .payload = kj::heapArray<byte>(payload.asBytes()),
          .eof = response.getEof(),
        };
      } catch (...) {
        owner->invalidate(*connection);
        throw;
      }
    }

    void cancel() override {
      client.cancelRequest().sendIgnoringResult().detach([](kj::Exception&&) {});
    }

   private:
    kj::Own<HostExtensionSession> owner;
    kj::Own<Connection> connection;
    rpc::HostExtensionStream::Client client;
  };

  struct Turn {
    kj::Promise<void> ready;
    kj::Own<kj::PromiseFulfiller<void>> done;
  };

  Turn getTurn() {
    auto next = kj::newPromiseAndFulfiller<void>();
    auto ready = calls.addBranch();
    calls = next.promise.fork();
    return {kj::mv(ready), kj::mv(next.fulfiller)};
  }

  void invalidate(Connection& failed) {
    KJ_IF_SOME(active, connection) {
      if (active.get() == &failed) connection = kj::none;
    }
  }

  HostExtensionBroker& broker;
  kj::String identity;
  kj::Maybe<kj::Own<Connection>> connection;
  kj::ForkedPromise<void> calls = kj::Promise<void>(kj::READY_NOW).fork();
};

kj::Own<IoChannelFactory::HostExtensionChannel> HostExtensionBroker::createSession(
    kj::String identity) {
  return kj::refcounted<HostExtensionSession>(*this, kj::mv(identity));
}

}  // namespace workerd::server
