// Copyright (c) 2026 Cloudflare, Inc.
// Licensed under the Apache 2.0 license found in the LICENSE file or at:
//     https://opensource.org/licenses/Apache-2.0

#pragma once

#include <workerd/io/io-channels.h>

#include <kj/async-io.h>

#if !_WIN32
namespace workerd::server {

class HostExtensionBroker final {
 public:
  HostExtensionBroker(kj::Own<kj::AsyncCapabilityStream> stream,
      kj::LowLevelAsyncIoProvider& lowLevelProvider,
      kj::TaskSet& tasks)
      : stream(kj::mv(stream)),
        lowLevelProvider(lowLevelProvider),
        tasks(tasks) {}

  kj::Promise<kj::Own<kj::AsyncIoStream>> acquire(kj::String identity);
  kj::Promise<void> watchDisconnect();
  kj::Own<IoChannelFactory::HostExtensionChannel> createSession(kj::String identity);

 private:
  kj::Promise<void> acquireForCaller(kj::Array<byte> frame,
      kj::Own<kj::PromiseFulfiller<kj::Own<kj::AsyncIoStream>>> result,
      kj::Own<kj::PromiseFulfiller<void>> done);
  kj::Promise<kj::Own<kj::AsyncIoStream>> acquireOne(kj::Array<byte> frame);

  kj::Own<kj::AsyncCapabilityStream> stream;
  kj::LowLevelAsyncIoProvider& lowLevelProvider;
  kj::TaskSet& tasks;
  kj::ForkedPromise<void> queue = kj::Promise<void>(kj::READY_NOW).fork();
};

}  // namespace workerd::server
#endif
