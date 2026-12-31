// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

#include "tests/broker_transfer_fixture.hpp"

#include "gpu/storage_manifest.hpp"

#include <fcntl.h>
#include <sys/syscall.h>
#include <unistd.h>

#include <exception>
#include <functional>

namespace snapshot::pagebroker {
namespace {
// Inject GPU execution failures at the broker boundary without requiring CUDA.
thread_local std::function<void(Cancellation&)> gpu_failure;
struct ScopedGpuFailure {
  explicit ScopedGpuFailure(std::function<void(Cancellation&)> failure) { gpu_failure = std::move(failure); }
  ~ScopedGpuFailure() { gpu_failure = {}; }
};
}

bool RealAvailable(const gpu::GpuEngine*) asm("__real__ZNK8snapshot10pagebroker3gpu9GpuEngine9AvailableEv");
bool WrappedAvailable(const gpu::GpuEngine*) asm("__wrap__ZNK8snapshot10pagebroker3gpu9GpuEngine9AvailableEv");
bool WrappedAvailable(const gpu::GpuEngine* engine)
{
  return gpu_failure || RealAvailable(engine);
}

using GpuResults = std::vector<gpu::ParticipantResult>;
GpuResults RealCheckpoint(gpu::GpuEngine*, gpu::Artifact&, const std::vector<gpu::Participant>&, Cancellation&)
    asm("__real__ZN8snapshot10pagebroker3gpu9GpuEngine10CheckpointERNS1_8ArtifactERKSt6vectorINS1_11ParticipantESaIS6_EERNS0_12CancellationE");
GpuResults WrappedCheckpoint(gpu::GpuEngine*, gpu::Artifact&, const std::vector<gpu::Participant>&, Cancellation&)
    asm("__wrap__ZN8snapshot10pagebroker3gpu9GpuEngine10CheckpointERNS1_8ArtifactERKSt6vectorINS1_11ParticipantESaIS6_EERNS0_12CancellationE");
GpuResults RealRestore(gpu::GpuEngine*, gpu::Artifact&, const std::vector<gpu::Participant>&, Cancellation&)
    asm("__real__ZN8snapshot10pagebroker3gpu9GpuEngine7RestoreERNS1_8ArtifactERKSt6vectorINS1_11ParticipantESaIS6_EERNS0_12CancellationE");
GpuResults WrappedRestore(gpu::GpuEngine*, gpu::Artifact&, const std::vector<gpu::Participant>&, Cancellation&)
    asm("__wrap__ZN8snapshot10pagebroker3gpu9GpuEngine7RestoreERNS1_8ArtifactERKSt6vectorINS1_11ParticipantESaIS6_EERNS0_12CancellationE");

GpuResults WrappedCheckpoint(gpu::GpuEngine* engine, gpu::Artifact& artifact,
    const std::vector<gpu::Participant>& targets, Cancellation& cancellation)
{
  if (gpu_failure)
    gpu_failure(cancellation);
  return RealCheckpoint(engine, artifact, targets, cancellation);
}

GpuResults WrappedRestore(gpu::GpuEngine* engine, gpu::Artifact& artifact,
    const std::vector<gpu::Participant>& targets, Cancellation& cancellation)
{
  if (gpu_failure)
    gpu_failure(cancellation);
  return RealRestore(engine, artifact, targets, cancellation);
}

TEST_F(BrokerTransferTest, ExpiredCacheRestoreKeepsItsReaderUntilGpuDrain)
{
  const auto cache = root_.path() / "cache";
  const auto container = cache / "artifacts/uid/containers/main";
  const auto participant = container / "gpu/1";
  fs::create_directories(participant);
  const auto filename = gpu::storage::DeviceFilename(0);
  std::ofstream(participant / filename) << std::string(4096, 'x');
  const std::string uuid = "GPU-00112233-4455-6677-8899-aabbccddeeff";
  std::string error;
  ASSERT_TRUE(gpu::storage::WriteManifest(participant, {{uuid, 4096, filename}}, &error)) << error;
  Broker broker(staging_, storage_, std::make_shared<gpu::GpuEngine>(), std::nullopt,
      kDefaultTransactionLifetime, {}, cache);
  auto request = RequestFor("reader");
  auto* restore = request.mutable_direct_restore();
  test::Configure(restore->mutable_source(), restore->mutable_io_engine(), container);
  ASSERT_TRUE(broker.HandleRequest(request).has_direct_restore_ready());
  auto* gpu = request.mutable_restore_gpu();
  gpu->mutable_context()->add_captured_pids(1);
  gpu->mutable_context()->add_visible_devices(uuid);
  auto* target = gpu->add_targets();
  target->set_captured_pid(1);
  const auto pid = getppid();
  target->set_target_pid(pid);
  std::vector<FileDescriptor> descriptors;
  descriptors.emplace_back(syscall(SYS_pidfd_open, pid, 0));
  ASSERT_GE(descriptors.front().get(), 0);
  auto remove = RequestFor("delete");
  remove.clear_transaction_id();
  remove.mutable_delete_node_cache_copy()->set_artifact_uid("uid");
  auto commit = RequestFor("reader");
  commit.mutable_commit();
  const auto expiry = Cancellation::Clock::now() + kDefaultTransactionLifetime;
  bool ran = false;
  ScopedGpuFailure inject([&](Cancellation&) {
    ran = true;
    EXPECT_EQ(broker.HandleRequest(commit).failure().code(), Failure::TRANSACTION_CONFLICT);
    broker.ReapExpiredTransactions(expiry);
    EXPECT_EQ(broker.HandleRequest(remove).failure().code(), Failure::NODE_CACHE_COPY_IN_USE);
    throw std::runtime_error("stop simulated GPU work");
  });
  const auto reply = broker.HandleGpuRequest(request, std::make_shared<Cancellation>(), std::move(descriptors));
  ASSERT_TRUE(ran) << reply.DebugString();
  EXPECT_TRUE(reply.has_failure());
  broker.ReapExpiredTransactions(expiry);
  EXPECT_TRUE(broker.HandleRequest(remove).has_delete_node_cache_copy_complete());
}

TEST_F(BrokerTransferTest, GpuExecutionPreservesCancellationAndOtherFailureCodes)
{
  const struct {
    std::exception_ptr error;
    Failure::Code code;
  } failures[] = {
      {nullptr, Failure::TRANSACTION_EXPIRED},
      {nullptr, Failure::INTERNAL_ERROR},
      {std::make_exception_ptr(std::runtime_error("GPU failure")), Failure::INTERNAL_ERROR},
      {std::make_exception_ptr(gpu::TargetConflict("target busy")), Failure::TRANSACTION_CONFLICT},
  };
  for (auto direction : {gpu::Direction::Checkpoint, gpu::Direction::Restore}) {
    for (const auto& failure : failures) {
      SCOPED_TRACE(static_cast<int>(direction));
      SCOPED_TRACE(Failure::Code_Name(failure.code));
      Broker broker(staging_, storage_, std::make_shared<gpu::GpuEngine>());
      auto operation = std::make_shared<Transaction::GpuOperation>();
      operation->request.direction = direction;
      // The wrapper fails before accessing artifact contents in either direction.
      test::TemporaryDirectory capture;
      FileDescriptor directory(open(capture.path().c_str(), O_DIRECTORY | O_RDONLY | O_CLOEXEC));
      ASSERT_GE(directory.get(), 0);
      operation->artifact = std::make_unique<gpu::Artifact>(directory.get(), gpu::Direction::Checkpoint,
          std::vector<uint32_t>{1}, std::vector<std::string>{"GPU-00112233-4455-6677-8899-aabbccddeeff"});
      Cancellation request, transaction;
      if (!failure.error) {
        if (failure.code == Failure::TRANSACTION_EXPIRED)
          transaction = transaction.WithDeadline(Cancellation::Clock::now() - std::chrono::seconds(1));
        else
          transaction.Cancel();
      }
      operation->cancellation = std::make_shared<Cancellation>(Cancellation::Join(request, transaction));
      unsigned calls = 0;
      ScopedGpuFailure inject([&](Cancellation& cancellation) {
        ++calls;
        if (failure.error)
          std::rethrow_exception(failure.error);
        cancellation.ThrowIfCancelled();
      });
      const auto response = ExecuteGpu(broker, operation);
      ASSERT_TRUE(response.has_failure());
      EXPECT_EQ(response.failure().code(), failure.code);
      EXPECT_EQ(calls, 1u);
      EXPECT_FALSE(request.IsCancelled());
      EXPECT_EQ(operation->state, failure.code == Failure::TRANSACTION_CONFLICT
          ? Transaction::GpuOperation::State::Ready : Transaction::GpuOperation::State::Finished);
      EXPECT_EQ(operation->result.SerializeAsString(), response.SerializeAsString());
    }
  }
}
}  // namespace snapshot::pagebroker
