// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

#include "broker.hpp"

#include <unistd.h>

#include <algorithm>
#include <filesystem>
#include <memory>
#include <stdexcept>
#include <string>
#include <vector>
#include <system_error>
#include <utility>

#include "gpu/storage_manifest.hpp"
#include "gpu/checkpoint.hpp"
#include "transfer/engine/model_streamer/model_streamer_transfer_engine.hpp"
#include "transfer/engine/posix/posix_copy_engine.hpp"
#include "transfer/filesystem/filesystem_storage.hpp"
#include "transfer/checkpoint_inventory.hpp"

namespace snapshot::pagebroker {
namespace fs = std::filesystem;
namespace {

constexpr char kRestoreStagingDirectory[] = "restore";
constexpr char kCheckpointStagingDirectory[] = "checkpoint";

constexpr auto kGpuAbortTimeout = std::chrono::seconds{30};
constexpr auto kTerminalTransactionRetention = std::chrono::hours(1);
constexpr size_t kMaxRetainedTerminalTransactions = 1024;
// Account for a checkpoint at admission before its size is known; publication
// grows this reservation to the inspected size.
constexpr uintmax_t kCheckpointAdmissionBytes = 1;

Response
Reply(const Request& request)
{
  Response response;
  response.set_request_id(request.request_id());
  if (request.has_transaction_id())
    response.set_transaction_id(request.transaction_id());
  return response;
}

Response
Fail(const Request& request, Failure::Code code, const std::string& message)
{
  auto response = Reply(request);
  response.mutable_failure()->set_code(code);
  response.mutable_failure()->set_message(message);
  return response;
}

// A cache fill reports a full cache disk as INSUFFICIENT_STORAGE, so that
// the agent can tell it from a storage failure. Restores keep STORAGE_ERROR.
Failure::Code
NodeCacheFillFailureCode(const std::exception& error)
{
  const auto* system_error = dynamic_cast<const std::system_error*>(&error);
  if (system_error && system_error->code() == std::errc::no_space_on_device)
    return Failure::INSUFFICIENT_STORAGE;
  // A cleanup, an Abort or a shutdown stopped the fill. The caller can retry it.
  const auto* stopped = dynamic_cast<const CancellationError*>(&error);
  if (stopped && stopped->reason != CancellationError::Reason::DEADLINE_EXCEEDED)
    return Failure::UNAVAILABLE;
  return TransferFailureCode(error);
}

// Builds the descriptor of a reply, without the S3 store and its credentials.
PublishedArtifact
ReplyDescriptor(const PublishedArtifact& artifact)
{
  PublishedArtifact descriptor;
  descriptor.set_store_id(artifact.store_id());
  descriptor.set_artifact_handle(artifact.artifact_handle());
  if (artifact.storage().has_filesystem())
    *descriptor.mutable_storage()->mutable_filesystem() = artifact.storage().filesystem();
  return descriptor;
}

Response
CommitSucceeded(const Request& request, const CheckpointPublication* publication = nullptr)
{
  auto response = Reply(request);
  auto* complete = response.mutable_commit_complete();
  if (publication && publication->published)
    *complete->mutable_published_artifact() = ReplyDescriptor(publication->artifact);
  return response;
}

Response
AbortSucceeded(const Request& request)
{
  auto response = Reply(request);
  response.mutable_abort_complete();
  return response;
}

// A request that names its storage directly, with no artifact, is served only
// from a filesystem. An S3 store is reached through an artifact.
const StorageBackend&
RequireFilesystemStorage(const StorageBackend& storage, const char* missing, const char* unsupported)
{
  if (storage.kind_case() == StorageBackend::KIND_NOT_SET)
    throw std::invalid_argument(missing);
  if (!storage.has_filesystem())
    throw std::invalid_argument(unsupported);
  return storage;
}

const StorageBackend&
RequireFilesystemSource(const StorageBackend& source)
{
  return RequireFilesystemStorage(source, "restore source is required", "restore source must be filesystem storage");
}

const StorageBackend&
RequireFilesystemDestination(const StorageBackend& destination)
{
  return RequireFilesystemStorage(
      destination, "checkpoint destination is required", "checkpoint destination must be filesystem storage");
}

void
ValidateArtifactMetadata(const GetArtifactMetadataRequest& request)
{
  if (request.selector_case() == GetArtifactMetadataRequest::SELECTOR_NOT_SET)
    throw std::invalid_argument("metadata subject is required");
}

bool
HasAvailableSpace(const Path& filesystem, uintmax_t required_bytes)
{
  try {
    return filesystem_storage::AvailableBytes(filesystem) >= required_bytes;
  }
  catch (const std::system_error&) {
    return false;
  }
}

Path
TransactionDirectory(const Path& transaction_root, const std::string& transaction_id)
{
  if (!IsSafePathComponent(transaction_id))
    throw std::runtime_error("invalid transaction path component");
  return transaction_root / transaction_id;
}

using GpuRequest = Transaction::GpuRequest;
using GpuOperation = Transaction::GpuOperation;
using GpuState = GpuOperation::State;

enum class AbortWait { NoWait, WaitForGpu };

// Caller owns lock on transaction.mutex(). False with no error means GPU work
// is still running; false with an error means staging cleanup needs a retry.
bool
TryAbortTransactionLocked(Transaction& transaction, std::unique_lock<std::mutex>& lock,
    AbortWait wait, std::error_code& cleanup_error)
{
  cleanup_error.clear();
  transaction.set_state(Transaction::State::ABORTING);
  transaction.CancelWork();
  if (const auto operation = transaction.gpu_operation) {
    if (wait == AbortWait::NoWait) {
      // The accept loop must not wait for GPU I/O. A later sweep finishes cleanup.
      if (operation->state == GpuState::Running)
        return false;
    } else if (!operation->completed.wait_for(lock, kGpuAbortTimeout,
                   [&] { return operation->state != GpuState::Running; })) {
      return false;
    }
    operation->artifact.reset();
  }
  transaction.ReleaseRestoreReader();
  transaction.CleanupTransfer(cleanup_error);
  if (cleanup_error)
    return false;
  transaction.TryClearDescriptor();
  transaction.set_state(Transaction::State::ABORTED);
  return true;
}

std::string
CanonicalUuid(const std::string& input)
{
  std::string uuid;
  if (!gpu::storage::CanonicalizeGPUUUID(input, &uuid)) {
    throw std::invalid_argument("invalid GPU UUID");
  }
  return uuid;
}

GpuRequest
DecodeGpuRequest(const Request& request, std::span<const FileDescriptor> descriptors)
{
  GpuRequest decoded;
  const v1::GpuContext* context;
  const google::protobuf::RepeatedPtrField<v1::GpuTarget>* targets;
  switch (request.command_case()) {
    case Request::kCheckpointGpu:
      decoded.direction = gpu::Direction::Checkpoint;
      context = &request.checkpoint_gpu().context();
      targets = &request.checkpoint_gpu().targets();
      break;
    case Request::kRestoreGpu:
      decoded.direction = gpu::Direction::Restore;
      context = &request.restore_gpu().context();
      targets = &request.restore_gpu().targets();
      break;
    default:
      throw std::invalid_argument("expected GPU checkpoint or restore request");
  }
  decoded.captured_pids.assign(context->captured_pids().begin(), context->captured_pids().end());
  if (descriptors.size() != static_cast<size_t>(targets->size())) {
    throw std::invalid_argument("GPU request requires one pidfd per target");
  }
  for (int index = 0; index < targets->size(); ++index) {
    const auto& target = targets->Get(index);
    const int pidfd = descriptors[index].get();
    decoded.targets.push_back({target.captured_pid(), target.target_pid(), pidfd});
  }
  gpu::ValidateParticipants(decoded.captured_pids, decoded.targets);
  for (const auto& target : decoded.targets) {
    gpu::driver::ValidateTargetDescriptor(static_cast<int>(target.target_pid), target.pidfd);
  }
  for (const auto& device : context->visible_devices()) {
    decoded.visible_devices.push_back(CanonicalUuid(device));
  }
  if (decoded.visible_devices.empty()) {
    throw std::invalid_argument("GPU request requires visible devices");
  }
  for (const auto& mapping : context->device_map()) {
    decoded.device_map.push_back({CanonicalUuid(mapping.source_uuid()), CanonicalUuid(mapping.target_uuid())});
  }
  // These fields describe sets. Their wire order does not change the operation.
  std::sort(decoded.captured_pids.begin(), decoded.captured_pids.end());
  std::sort(decoded.visible_devices.begin(), decoded.visible_devices.end());
  std::ranges::sort(decoded.targets, {}, &gpu::Participant::captured_pid);
  std::ranges::sort(decoded.device_map, {}, &gpu::DeviceMapping::source_uuid);
  return decoded;
}

gpu::ArtifactPtr
CreateGpuArtifact(const Transaction& transaction, const GpuRequest& request)
{
  if (request.direction == gpu::Direction::Restore) {
    const auto* restore = std::get_if<RestoreTransactionDescriptor>(&transaction.descriptor());
    if (!restore) {
      throw std::invalid_argument("GPU restore requires a restore transaction");
    }
    return std::make_unique<gpu::Artifact>(restore->source_fd(), request.direction,
        request.captured_pids, request.visible_devices, request.device_map);
  }
  const auto* checkpoint = std::get_if<CheckpointTransactionDescriptor>(&transaction.descriptor());
  if (!checkpoint) {
    throw std::invalid_argument("GPU checkpoint requires a checkpoint transaction");
  }
  auto directory = filesystem_storage::OpenDirectory(checkpoint->staging_directory());
  return std::make_unique<gpu::Artifact>(directory.get(), request.direction,
      request.captured_pids, request.visible_devices, request.device_map);
}

Response
GpuSucceeded(const Request& request, gpu::Direction direction, const std::vector<gpu::ParticipantResult>& results)
{
  auto response = Reply(request);
  auto* complete = direction == gpu::Direction::Checkpoint
      ? response.mutable_gpu_checkpoint_complete() : response.mutable_gpu_restore_complete();
  for (const auto& participant : results) {
    auto* result = complete->add_participants();
    result->set_captured_pid(participant.captured_pid);
    result->set_bytes(participant.bytes);
  }
  return response;
}

// The engine returns only after its work is drained. Fatal cleanup exits in the
// engine, so this owner never needs to expose CUDA resource state to the broker.
class GpuCompletion {
 public:
  GpuCompletion(std::unique_lock<std::mutex>& lock, GpuOperation& operation)
      : lock_(lock), operation_(operation)
  {
    operation_.state = GpuState::Running;
    lock_.unlock();
  }

  ~GpuCompletion()
  {
    if (!lock_.owns_lock()) {
      lock_.lock();
    }
    operation_.state = outcome_;
    operation_.completed.notify_all();
  }

  void MarkRetryable()
  {
    outcome_ = GpuState::Ready;
  }

 private:
  std::unique_lock<std::mutex>& lock_;
  GpuOperation& operation_;
  GpuState outcome_ = GpuState::Finished;
};

}  // namespace

Broker::Broker(Path staging_root, Path storage_root, gpu::GpuEnginePtr gpu_engine,
    std::optional<S3Config> config, std::chrono::seconds lifetime, model_streamer::settings::Options model_streamer,
    Path node_cache_root, Path filesystem_store_root, unsigned request_store_transactions)
    : staging_root_(fs::weakly_canonical(std::move(staging_root))),
      startup_store_(config && !config->store_id.empty()),
      node_cache_(node_cache_root, startup_store_ ? filesystem_store_root : storage_root, staging_root_),
      gpu_engine_(std::move(gpu_engine))
{
  lifetime_ = startup_store_ ? config->transaction_lifetime : lifetime;
  if (startup_store_) {
    resources_ = std::make_shared<TransactionResources>(config->staging_bytes, config->active_transactions);
    io_engines_.push_back(std::make_unique<ModelStreamerTransferEngine>(std::move(*config), std::move(model_streamer)));
    // An object store has no filesystem root of its own. The POSIX engine
    // serves the filesystem stores below filesystem_store_root and the
    // checkpoint copies in the node cache.
    if (!filesystem_store_root.empty() || node_cache_.enabled())
      io_engines_.push_back(std::make_unique<PosixCopyEngine>(filesystem_store_root, node_cache_.root()));
  } else {
    io_engines_.push_back(std::make_unique<PosixCopyEngine>(storage_root, node_cache_.root()));
    // Requests that name their S3 storage share one admission limit. A limit of zero refuses them.
    const S3Config limits = config.value_or(S3Config{});
    request_store_resources_ = std::make_shared<TransactionResources>(limits.staging_bytes, request_store_transactions);
    io_engines_.push_back(std::make_unique<ModelStreamerTransferEngine>(limits.transfer, std::move(model_streamer)));
  }
  // A new daemon starts with no transactions; discard staging from the previous
  // instance without changing published artifacts.
  filesystem_storage::RemoveStaging(staging_root_ / kRestoreStagingDirectory);
  filesystem_storage::RemoveStaging(staging_root_ / kCheckpointStagingDirectory);
  fs::create_directories(staging_root_ / kRestoreStagingDirectory);
  fs::create_directories(staging_root_ / kCheckpointStagingDirectory);
  node_cache_.CleanupOnStartup();
}

Broker::~Broker()
{
  Shutdown();
}

std::vector<std::pair<std::string, Broker::TransactionHandle>>
Broker::TransactionSnapshot()
{
  std::lock_guard lock(transactions_mutex_);
  return {transactions_.begin(), transactions_.end()};
}

void
Broker::Shutdown()
{
  std::lock_guard lock(transactions_mutex_);
  stopping_ = true;
  for (const auto& [id, transaction] : transactions_)
    transaction->CancelWork();
}

void
Broker::SetClock(Clock clock)
{
  now_ = std::move(clock);
}

void
Broker::ReapExpiredTransactions(std::chrono::steady_clock::time_point now)
{
  for (const auto& [id, transaction] : TransactionSnapshot()) {
    std::unique_lock transaction_lock(transaction->mutex(), std::try_to_lock);
    if (!transaction_lock.owns_lock())
      continue;
    if (transaction->IsTerminal()) {
      // Retry missed retention and failed cleanup even without new requests.
      std::error_code error;
      transaction->CleanupTransfer(error);
      if (!error)
        RetainTerminalTransactionLocked(id, transaction);
      continue;
    }

    if (!transaction->expired(now)) {
      continue;
    }
    transaction->ExpireTransfer(now);
    std::error_code cleanup_error;
    if (!TryAbortTransactionLocked(*transaction, transaction_lock, AbortWait::NoWait, cleanup_error)) {
      continue;
    }
    EraseTransaction(id, transaction);
  }
  ReapTerminalTransactions(now);
}

Broker::TransactionHandle
Broker::CreateOrGetTransaction(const std::string& transaction_id, Transaction::Kind kind)
{
  std::lock_guard lock(transactions_mutex_);
  if (stopping_)
    throw TransferError(Failure::UNAVAILABLE, "PageBroker is shutting down");
  const auto existing = transactions_.find(transaction_id);
  if (existing != transactions_.end())
    return existing->second;
  auto transaction = std::make_shared<Transaction>(kind);
  transactions_.emplace(transaction_id, transaction);
  return transaction;
}

Broker::TransactionHandle
Broker::FindTransaction(const std::string& transaction_id)
{
  std::lock_guard lock(transactions_mutex_);
  const auto iterator = transactions_.find(transaction_id);
  return iterator == transactions_.end() ? nullptr : iterator->second;
}

void
Broker::EraseTransaction(const std::string& id, const TransactionHandle& transaction)
{
  std::lock_guard lock(transactions_mutex_);
  const auto current = transactions_.find(id);
  if (current != transactions_.end() && current->second == transaction)
    transactions_.erase(current);
}

void
Broker::RetainTerminalTransaction(const std::string& transaction_id)
{
  auto transaction = FindTransaction(transaction_id);
  if (!transaction)
    return;
  std::unique_lock transaction_lock(transaction->mutex(), std::try_to_lock);
  if (transaction_lock.owns_lock())
    RetainTerminalTransactionLocked(transaction_id, transaction);
}

void
Broker::RetainTerminalTransactionLocked(const std::string& id, const TransactionHandle& transaction)
{
  if (!transaction->retain_terminal())
    return;
  std::lock_guard terminal_lock(terminal_transactions_mutex_);
  terminal_transactions_.push_back({id, transaction, std::chrono::steady_clock::now()});
}

void
Broker::ReapTerminalTransactions(std::chrono::steady_clock::time_point now)
{
  std::vector<TerminalTransaction> expired;
  {
    std::lock_guard lock(terminal_transactions_mutex_);
    while (!terminal_transactions_.empty() &&
           (now - terminal_transactions_.front().completed >= kTerminalTransactionRetention ||
            terminal_transactions_.size() > kMaxRetainedTerminalTransactions)) {
      expired.push_back(std::move(terminal_transactions_.front()));
      terminal_transactions_.pop_front();
    }
  }

  for (const auto& item : expired)
    EraseTransaction(item.id, item.transaction);
}

bool
Broker::ReserveStaging(uintmax_t bytes)
{
  std::lock_guard lock(transactions_mutex_);
  if (!HasAvailableSpace(staging_root_, bytes + reserved_staging_bytes_))
    return false;
  reserved_staging_bytes_ += bytes;
  return true;
}

void
Broker::ReleaseStaging(uintmax_t bytes)
{
  std::lock_guard lock(transactions_mutex_);
  reserved_staging_bytes_ -= bytes;
}

Response
Broker::RejectBeforeOwnership(const Request& request, const TransactionHandle& transaction,
    Failure::Code code, const std::string& message)
{
  // Existing holders must see ABORTED before the ID can be reused. Keep the
  // registry entry if cleanup fails so the reaper can retry it.
  transaction->set_state(Transaction::State::ABORTED);
  std::error_code cleanup_error;
  transaction->CleanupTransfer(cleanup_error);
  if (cleanup_error)
    return Fail(request, code, message + "; cleanup: " + cleanup_error.message());
  EraseTransaction(request.transaction_id(), transaction);
  return Fail(request, code, message);
}

Response
Broker::AbortStaging(
    const Request& request, Transaction& transaction, const Path& staging_directory, const std::exception& error)
{
  // Pending cleanup retains the descriptor until RemoveStaging succeeds.
  (void)transaction.TryClearDescriptor();
  transaction.set_state(Transaction::State::ABORTED);
  std::error_code cleanup_error;
  transaction.RemoveStaging(staging_directory, cleanup_error);
  if (cleanup_error)
    return Fail(request, TransferFailureCode(error), std::string(error.what()) + "; cleanup: " + cleanup_error.message());
  return Fail(request, TransferFailureCode(error), error.what());
}

const TransferEngine&
Broker::Engine(IoEngine engine_type) const
{
  for (const auto& candidate : io_engines_) {
    if (candidate->type() == engine_type)
      return *candidate;
  }
  throw std::invalid_argument("configured I/O engine not found");
}

const TransferEngine&
Broker::Engine(const IOEngine& engine) const
{
  if (engine.has_posix_copy())
    return Engine(IoEngine::POSIX_COPY);
  // A request without an artifact names no S3 storage and so needs the startup store.
  if (engine.has_model_streamer() && startup_store_)
    return Engine(IoEngine::MODEL_STREAMER);
  if (engine.has_model_streamer())
    throw std::invalid_argument("configured I/O engine not found");
  throw std::invalid_argument("unsupported I/O engine");
}

Response
Broker::HandleRequest(const Request& request, const std::function<void()>& check_cancelled)
{
  if (request.request_id().empty())
    return Fail(request, Failure::INVALID_REQUEST, "request ID is required");
  if (request.has_capabilities()) {
    auto response = Reply(request);
    response.mutable_capabilities()->set_custom_storage_available(gpu_engine_ && gpu_engine_->Available());
    return response;
  }
  const bool request_only = request.has_probe_node_cache_copy() || request.has_inspect_node_cache_copy() ||
      request.has_delete_node_cache_copy() || request.has_abort_tracked_node_cache_fills() ||
      request.has_reset_node_cache();
  if (request_only && request.request_broker_pidfd())
    return Fail(request, Failure::INVALID_REQUEST, "cache request does not return a broker pidfd");
  if (!request_only && !IsSafePathComponent(request.transaction_id()))
    return Fail(request, Failure::INVALID_REQUEST, "transaction ID is required");

  Response response;
  try {
    switch (request.command_case()) {
      case Request::kDirectRestore:
        response = DirectRestore(request);
        break;
      case Request::kPrepareDirectCheckpoint:
        response = PrepareDirectCheckpoint(request);
        break;
      case Request::kStagedRestore:
        response = Restore(request);
        break;
      case Request::kGetArtifactMetadata:
        ValidateArtifactMetadata(request.get_artifact_metadata());
        response = Metadata(request);
        break;
      case Request::kFillNodeCache:
        response = FillNodeCache(request, check_cancelled);
        break;
      case Request::kProbeNodeCacheCopy: {
        const auto& probe = request.probe_node_cache_copy();
        auto reader = cache_access_.AcquireRead(probe.artifact_uid());
        response = Reply(request);
        response.mutable_probe_node_cache_copy_complete()->set_state(
            node_cache_.ProbeCopy(probe.artifact_uid(), probe.container_name()));
        break;
      }
      case Request::kInspectNodeCacheCopy: {
        const auto& uid = request.inspect_node_cache_copy().artifact_uid();
        auto reader = cache_access_.AcquireRead(uid);
        response = Reply(request);
        *response.mutable_inspect_node_cache_copy_complete() = node_cache_.InspectCopy(uid, check_cancelled);
        break;
      }
      case Request::kResetNodeCache: {
        if (request.has_transaction_id())
          throw std::invalid_argument("reset does not accept a transaction ID");
        auto reset = cache_access_.AcquireReset();
        check_cancelled();
        node_cache_.Reset();
        response = Reply(request);
        response.mutable_reset_node_cache_complete();
        break;
      }
      case Request::kDeleteNodeCacheCopy:
        response = DeleteNodeCacheCopy(request, check_cancelled);
        break;
      case Request::kAbortTrackedNodeCacheFills:
        response = AbortTrackedNodeCacheFills(request);
        break;
      case Request::kPrepareStagedCheckpoint:
        response = PrepareCheckpoint(request);
        break;
      case Request::kCommit:
        response = Commit(request);
        break;
      case Request::kAbort:
        response = Abort(request);
        break;
      default:
        response = Fail(request, Failure::INVALID_REQUEST, "unsupported operation");
        break;
    }
  }
  catch (const std::invalid_argument& error) {
    response = Fail(request, Failure::INVALID_REQUEST, error.what());
  }
  catch (const std::exception& error) {
    response = Fail(request, TransferFailureCode(error), error.what());
  }
  if (!request_only) {
    RetainTerminalTransaction(request.transaction_id());
    ReapTerminalTransactions(std::chrono::steady_clock::now());
  }
  return response;
}

const TransferEngine&
Broker::FilesystemArtifactEngine(const IOEngine* selection) const
{
  if (selection && !selection->has_posix_copy())
    throw std::invalid_argument("a filesystem store requires the POSIX copy engine");
  return Engine(IoEngine::POSIX_COPY);
}

const TransferEngine&
Broker::ArtifactEngine(const IOEngine* selection) const
{
  if (selection && !selection->has_model_streamer())
    throw std::invalid_argument("S3 artifacts require the Model Streamer engine");
  return Engine(IoEngine::MODEL_STREAMER);
}

Response
Broker::Metadata(const Request& request)
{
  const auto& operation = request.get_artifact_metadata();
  const auto& storage = operation.has_target() ? operation.target().storage() : operation.artifact().storage();
  if (storage.has_filesystem()) {
    const auto& engine = FilesystemArtifactEngine();
    const auto artifact = operation.has_target() ? engine.ResolveArtifactTarget(operation.target()) : operation.artifact();
    return StageRestore(request, filesystem_storage::ArtifactDirectory(artifact), engine, &artifact);
  }
  const auto& engine = ArtifactEngine();
  const auto artifact = operation.has_target() ? engine.ResolveArtifactTarget(operation.target()) : operation.artifact();
  return StageRestore(request, storage, engine, &artifact);
}

Response
Broker::DirectRestore(const Request& request)
{
  const auto& input = request.direct_restore();
  if (input.has_artifact()) {
    if (!input.artifact().storage().has_filesystem())
      throw std::invalid_argument("direct restore requires a publication in a filesystem store");
    const auto& engine = FilesystemArtifactEngine(input.has_io_engine() ? &input.io_engine() : nullptr);
    return StageRestore(request, filesystem_storage::ArtifactDirectory(input.artifact()), engine, &input.artifact());
  }
  const auto& source = RequireFilesystemSource(input.source());
  const auto& engine = Engine(input.io_engine());
  return StageRestore(request, source, engine);
}

std::shared_ptr<TransactionResources>
Broker::ResourcesFor(const StorageBackend& storage, bool direct) const
{
  if (direct)
    return nullptr;
  if (resources_)
    return resources_;
  return storage.has_s3() ? request_store_resources_ : nullptr;
}

Response
Broker::Restore(const Request& request)
{
  const auto& operation = request.staged_restore();
  if (operation.has_artifact() && operation.artifact().storage().has_filesystem()) {
    const auto& engine = FilesystemArtifactEngine(operation.has_io_engine() ? &operation.io_engine() : nullptr);
    return StageRestore(request, filesystem_storage::ArtifactDirectory(operation.artifact()), engine, &operation.artifact());
  }
  if (operation.has_artifact()) {
    const auto& engine = ArtifactEngine(operation.has_io_engine() ? &operation.io_engine() : nullptr);
    return StageRestore(request, operation.artifact().storage(), engine, &operation.artifact());
  }
  const auto& source = RequireFilesystemSource(operation.source());
  const auto& engine = Engine(operation.io_engine());
  return StageRestore(request, source, engine);
}

std::unique_ptr<NodeCacheCopyAccess>
Broker::AcquireCacheReader(const StorageBackend& source) const
{
  const auto uid = node_cache_.CopyUidOf(source);
  if (uid.empty())
    return {};
  auto reader = cache_access_.AcquireRead(uid);
  node_cache_.CheckNoDetachedCopy(uid);
  return reader;
}

// Prepares every source and returns their total size. Fails with the size
// limit when the total exceeds the room that the request allows.
PreparedFill
Broker::PrepareNodeCacheSources(const v1::FillNodeCacheRequest& fill, const TransferEngine& engine,
    const Cancellation& cancellation) const
{
  PreparedFill result;
  result.sources.reserve(fill.sources_size());
  for (const auto& source : fill.sources()) {
    cancellation.ThrowIfCancelled();
    const auto& artifact = source.artifact();
    const auto& storage = artifact.storage();
    const auto location = storage.has_s3() ? storage : filesystem_storage::ArtifactDirectory(artifact);
    // Hold an overlapping cache copy before validation checks its manifest.
    auto reader = AcquireCacheReader(location);
    cancellation.ThrowIfCancelled();
    engine.ValidateArtifact(artifact, storage);
    cancellation.ThrowIfCancelled();
    auto prepared = engine.PrepareRestore(location, cancellation, &artifact, InventoryScope::FullPublication);
    cancellation.ThrowIfCancelled();
    const auto publication_bytes = prepared.inventory.size_bytes();
    if (publication_bytes > fill.free_bytes() - result.size_bytes)
      throw TransferError(Failure::NODE_CACHE_SIZE_LIMIT, "node cache size limit exceeded");
    result.size_bytes += publication_bytes;
    result.sources.push_back({source.container_name(), std::move(reader), std::move(prepared)});
  }
  return result;
}

Response
Broker::FillNodeCache(const Request& request, const std::function<void()>& check_cancelled)
{
  const auto& fill = request.fill_node_cache();
  if (!node_cache_.enabled())
    throw std::invalid_argument("node cache root is required");
  const bool is_s3 = NodeCache::ValidateFill(fill) == StorageBackend::kS3;

  auto access = cache_access_.AcquireFill();
  check_cancelled();
  const Path fill_directory = node_cache_.FillDirectory(fill.artifact_uid(), request.transaction_id());
  auto transaction = CreateOrGetTransaction(request.transaction_id(), Transaction::Kind::NodeCacheFill);
  // Hold the transaction lock throughout staging to prevent concurrent
  // commit or cleanup. Abort signals cancellation before acquiring this lock.
  std::lock_guard lock(transaction->mutex());
  if (transaction->state() != Transaction::State::NEW)
    return Fail(request, Failure::TRANSACTION_CONFLICT, "node cache fill transaction conflicts");

  try {
    {
      auto reader = cache_access_.AcquireRead(fill.artifact_uid());
      node_cache_.CheckFillAvailable(fill.artifact_uid());
    }

    const auto timeout = fill.transaction_timeout_seconds();
    transaction->PrepareNodeCacheFill(is_s3 ? ResourcesFor(fill.sources(0).artifact().storage(), false) : nullptr,
        timeout == 0 ? lifetime_ : std::chrono::seconds(timeout));
    transaction->set_state(Transaction::State::PREPARING);
    const auto& engine = is_s3 ? ArtifactEngine() : FilesystemArtifactEngine();
    auto prepared = PrepareNodeCacheSources(fill, engine, transaction->cancellation());
    const auto size_bytes = prepared.size_bytes;
    transaction->set_descriptor(NodeCacheFillDescriptor{fill_directory, fill.artifact_uid(), std::move(access)});
    node_cache_.StageFill(std::move(prepared), engine, *transaction, fill_directory);

    auto response = Reply(request);
    response.mutable_node_cache_fill_staged()->set_size_bytes(size_bytes);
    transaction->set_state(Transaction::State::STAGED);
    return response;
  }
  catch (const std::exception& error) {
    const auto code = NodeCacheFillFailureCode(error);
    // Map invalid arguments to INVALID_REQUEST until the transaction owns
    // the fill directory. After that, report STORAGE_ERROR and abort staging.
    if (!transaction->OwnsDirectory(fill_directory)) {
      const auto failure = dynamic_cast<const std::invalid_argument*>(&error) ? Failure::INVALID_REQUEST : code;
      return RejectBeforeOwnership(request, transaction, failure, error.what());
    }
    return AbortStaging(request, *transaction, fill_directory, TransferError(code, error.what()));
  }
}

Response
Broker::DeleteNodeCacheCopy(const Request& request, const std::function<void()>& check_cancelled)
{
  const auto& uid = request.delete_node_cache_copy().artifact_uid();
  if (!node_cache_.enabled())
    throw std::invalid_argument("node cache root is required");

  auto response = Reply(request);
  response.mutable_delete_node_cache_copy_complete();
  auto removal = cache_access_.AcquireRemove(uid);
  check_cancelled();
  node_cache_.DeleteCopy(uid);
  return response;
}

Response
Broker::AbortTrackedNodeCacheFills(const Request& request)
{
  auto response = Reply(request);
  response.mutable_abort_tracked_node_cache_fills_complete();
  if (!node_cache_.enabled())
    return response;

  auto fills = TransactionSnapshot();
  std::erase_if(fills, [](const auto& entry) { return !entry.second->IsNodeCacheFill(); });

  // Signal every fill before waiting on any transaction lock.
  for (const auto& [id, transaction] : fills)
    transaction->CancelWork();
  std::error_code first_error;
  bool pending = false;
  for (const auto& [id, transaction] : fills) {
    std::unique_lock lock(transaction->mutex());
    if (transaction->state() == Transaction::State::COMMITTED)
      continue;
    std::error_code error;
    if (transaction->IsTerminal())
      transaction->CleanupTransfer(error);
    else if (!TryAbortTransactionLocked(*transaction, lock, AbortWait::NoWait, error) && !error) {
      pending = true;
      continue;
    }
    if (error) {
      if (!first_error)
        first_error = error;
      continue;
    }
    EraseTransaction(id, transaction);
  }
  if (first_error)
    return Fail(request, Failure::STORAGE_ERROR, "remove node cache fill: " + first_error.message());
  if (pending)
    return Fail(request, Failure::UNAVAILABLE, "node cache fill cancellation pending");
  return response;
}

Response
Broker::StageRestore(const Request& request, const StorageBackend& source, const TransferEngine& engine,
      const PublishedArtifact* artifact)
{
  // Validation can open the manifest, so it needs the same protection as staging.
  auto node_cache_reader = AcquireCacheReader(source);
  if (artifact)
    engine.ValidateArtifact(*artifact, artifact->storage());
  const Path restore_root = staging_root_ / kRestoreStagingDirectory;
  const bool direct = request.has_direct_restore();
  const auto mode = direct ? TransferMode::Direct : TransferMode::Staged;
  const Path staging_directory = direct ? Path{} : TransactionDirectory(restore_root, request.transaction_id());
  auto transaction = CreateOrGetTransaction(request.transaction_id());
  std::lock_guard lock(transaction->mutex());
  if (transaction->state() != Transaction::State::NEW)
    return Fail(request, Failure::TRANSACTION_CONFLICT, "restore transaction conflicts");
  bool staging_reserved = false;
  bool source_prepared = false;
  uintmax_t bytes = 0;
  bool owned = false;
  RestoreAccess access;
  try {
    if (fs::exists(staging_directory) || (artifact && fs::is_symlink(staging_directory)))
      throw TransferError(Failure::TRANSACTION_CONFLICT, "restore transaction conflicts");
    const auto scope = request.has_get_artifact_metadata() ? InventoryScope::Manifest : InventoryScope::Restore;
    transaction->PrepareTransfer(ResourcesFor(source, direct), 0, nullptr, lifetime_);
    transaction->set_state(Transaction::State::PREPARING);
    // Preparation can scan storage; it shares the transfer's deadline and cancellation.
    auto prepared = engine.PrepareRestore(source, transaction->cancellation(), artifact, scope, mode);
    transaction->cancellation().ThrowIfCancelled();
    source_prepared = true;
    bytes = prepared.inventory.size_bytes();
    // The configured budget remains reserved until staging cleanup. The separate
    // filesystem reservation covers concurrent copies and ends after copying,
    // when the staged files themselves consume the space reported by statvfs.
    transaction->Reserve(bytes);
    if (!direct && !ReserveStaging(bytes))
      return RejectBeforeOwnership(request, transaction, Failure::INSUFFICIENT_STORAGE, "insufficient tmpfs capacity");
    staging_reserved = !direct;
    if (!direct) {
      transaction->cancellation().ThrowIfCancelled();
      filesystem_storage::CreateDirectoryExclusive(staging_directory, fs::perms::all);
      owned = true;
      transaction->OwnDirectory(staging_directory);
      transaction->cancellation().ThrowIfCancelled();
    }
    access = engine.StageRestore(std::move(prepared), staging_directory, transaction->cancellation());
    // A final blocking copy may return after expiry or cancellation.
    transaction->cancellation().ThrowIfCancelled();
    if (staging_reserved)
      ReleaseStaging(bytes);
    staging_reserved = false;
    transaction->set_descriptor(RestoreTransactionDescriptor(access.staging_directory, std::move(access.source),
        std::move(node_cache_reader)));
    transaction->set_state(Transaction::State::STAGED);
  }
  catch (const std::exception& error) {
    if (staging_reserved)
      ReleaseStaging(bytes);
    const auto* failure = dynamic_cast<const TransferError*>(&error);
    if (!owned && failure && failure->code == Failure::INSUFFICIENT_STORAGE)
      return RejectBeforeOwnership(request, transaction, failure->code, error.what());
    const bool staging_conflict = transaction->state() == Transaction::State::NEW &&
        failure && failure->code == Failure::TRANSACTION_CONFLICT;
    if (staging_conflict || (!artifact && !source_prepared && dynamic_cast<const std::invalid_argument*>(&error))) {
      const auto code = staging_conflict ? Failure::TRANSACTION_CONFLICT : Failure::INVALID_REQUEST;
      // Rejected staging paths and invalid sources must allow a fresh retry.
      return RejectBeforeOwnership(request, transaction, code, error.what());
    }
    return AbortStaging(request, *transaction, owned ? staging_directory : Path{}, error);
  }
  auto response = Reply(request);
  if (direct)
    response.mutable_direct_restore_ready();
  else if (request.has_get_artifact_metadata()) {
    auto* complete = response.mutable_get_artifact_metadata_complete();
    complete->set_manifest_directory(access.image_directory.string());
    *complete->mutable_artifact() = ReplyDescriptor(*artifact);
  } else
    response.mutable_staged_restore_directory()->set_image_directory(access.image_directory.string());
  return response;
}

Response
Broker::PrepareCheckpoint(const Request& request)
{
  const auto& operation = request.prepare_staged_checkpoint();
  if (operation.target().origin().size() > kMaxOriginBytes)
    throw std::invalid_argument("origin record is too large");
  if (operation.has_target() && operation.target().storage().has_filesystem()) {
    const auto& engine = FilesystemArtifactEngine(operation.has_io_engine() ? &operation.io_engine() : nullptr);
    const auto artifact = engine.ResolveArtifactTarget(operation.target());
    return StageCheckpoint(request, filesystem_storage::ArtifactDirectory(artifact), engine, &artifact, operation.target().origin());
  }
  if (operation.has_target()) {
    const auto& engine = ArtifactEngine(operation.has_io_engine() ? &operation.io_engine() : nullptr);
    const auto artifact = engine.ResolveArtifactTarget(operation.target());
    return StageCheckpoint(request, operation.target().storage(), engine, &artifact, operation.target().origin());
  }
  const auto& destination = RequireFilesystemDestination(operation.destination());
  const auto& engine = Engine(operation.io_engine());
  return StageCheckpoint(request, destination, engine);
}

Response
Broker::StageCheckpoint(const Request& request, const StorageBackend& destination, const TransferEngine& engine,
      const PublishedArtifact* artifact, std::string origin)
{
  const bool direct = request.has_prepare_direct_checkpoint();
  const auto mode = direct ? TransferMode::Direct : TransferMode::Staged;
  const Path staging_directory = TransactionDirectory(staging_root_ / kCheckpointStagingDirectory, request.transaction_id());
  Path output = staging_directory;
  auto transaction = CreateOrGetTransaction(request.transaction_id());
  std::lock_guard lock(transaction->mutex());
  if (transaction->state() != Transaction::State::NEW) {
    const auto* prepared = std::get_if<CheckpointTransactionDescriptor>(&transaction->descriptor());
    if (!direct || transaction->state() != Transaction::State::STAGED || !prepared ||
        prepared->mode() != mode || prepared->engine_type() != engine.type())
      return Fail(request, Failure::TRANSACTION_CONFLICT, "checkpoint transaction conflicts");
    // Retries use the original cancellation and never clean up an existing capture.
    transaction->cancellation().ThrowIfCancelled();
    output = engine.PrepareCheckpoint(destination, staging_directory, request.transaction_id(), mode,
        artifact, transaction->cancellation());
    transaction->cancellation().ThrowIfCancelled();
    if (prepared->staging_directory() != output)
      return Fail(request, Failure::TRANSACTION_CONFLICT, "checkpoint transaction conflicts");
  } else {
    bool owned = false;
    try {
      // Admission precedes backend I/O; cleanup ownership starts only after mkdir succeeds.
      transaction->PrepareTransfer(
          ResourcesFor(destination, direct), kCheckpointAdmissionBytes, artifact, lifetime_, std::move(origin));
      transaction->set_state(Transaction::State::PREPARING);
      transaction->cancellation().ThrowIfCancelled();
      output = engine.PrepareCheckpoint(destination, staging_directory, request.transaction_id(), mode,
          artifact, transaction->cancellation());
      transaction->cancellation().ThrowIfCancelled();
      if (fs::exists(fs::symlink_status(output)))
        throw TransferError(Failure::TRANSACTION_CONFLICT, "checkpoint output directory already exists");
      transaction->cancellation().ThrowIfCancelled();
      fs::create_directories(output.parent_path());
      transaction->cancellation().ThrowIfCancelled();
      // Publication preserves this mode: staged captures use normal directory
      // permissions filtered by umask, while direct captures remain private.
      const auto permissions = direct ? fs::perms::owner_all : fs::perms::all;
      filesystem_storage::CreateDirectoryExclusive(output, permissions);
      owned = true;
      transaction->OwnDirectory(output);
      // mkdir may have completed after the deadline or a concurrent Abort.
      transaction->cancellation().ThrowIfCancelled();
      transaction->set_descriptor(CheckpointTransactionDescriptor(output, destination, engine.type(), mode));
      transaction->set_state(Transaction::State::STAGED);
    }
    catch (const std::exception& error) {
      const bool invalid = dynamic_cast<const std::invalid_argument*>(&error) != nullptr;
      const auto* failure = dynamic_cast<const TransferError*>(&error);
      if (!owned && failure && failure->code == Failure::INSUFFICIENT_STORAGE)
        return RejectBeforeOwnership(request, transaction, failure->code, error.what());
      if (!artifact && !owned && (invalid || (failure && failure->code == Failure::TRANSACTION_CONFLICT))) {
        // Allow corrected filesystem-path requests without claiming another writer's output.
        return RejectBeforeOwnership(request, transaction,
            invalid ? Failure::INVALID_REQUEST : failure->code, error.what());
      }
      return AbortStaging(request, *transaction, owned ? output : Path{}, error);
    }
  }
  auto response = Reply(request);
  if (direct)
    response.mutable_direct_checkpoint_directory()->set_image_directory(output.string());
  else
    response.mutable_staged_checkpoint_directory()->set_image_directory(output.string());
  return response;
}

Response
Broker::Commit(const Request& request)
{
  auto transaction = FindTransaction(request.transaction_id());
  if (!transaction) {
    return Fail(request, Failure::TRANSACTION_NOT_FOUND, "transaction not found");
  }
  std::lock_guard lock(transaction->mutex());
  if (transaction->state() == Transaction::State::NEW || transaction->state() == Transaction::State::ABORTED) {
    return Fail(request, Failure::TRANSACTION_NOT_FOUND, "transaction not found");
  }
  if (transaction->expired(now_())) {
    return Fail(request, Failure::TRANSACTION_EXPIRED, "transaction expired");
  }
  if (transaction->state() == Transaction::State::PREPARING) {
    return Fail(request, Failure::TRANSACTION_CONFLICT, "transaction is preparing");
  }
  if (transaction->state() == Transaction::State::ABORTING) {
    return Fail(request, Failure::TRANSACTION_CONFLICT, "transaction is aborting");
  }
  if (transaction->state() == Transaction::State::COMMITTED) {
    std::error_code cleanup_error;
    transaction->CleanupTransfer(cleanup_error);
    return CommitSucceeded(request, transaction->publication());
  }
  if (const auto& operation = transaction->gpu_operation) {
    if (operation->state != GpuState::Finished || operation->result.has_failure()) {
      return Fail(request, Failure::TRANSACTION_CONFLICT, "GPU operation has not succeeded");
    }
    operation->artifact.reset();
  }

  if (const auto* restore = std::get_if<RestoreTransactionDescriptor>(&transaction->descriptor())) {
    transaction->ReleaseRestoreReader();
    return CleanupRestore(request, *transaction, *restore);
  }

  if (const auto* fill = std::get_if<NodeCacheFillDescriptor>(&transaction->descriptor())) {
    // A process crash leaves the complete copy staged or published.
    try {
      auto publication = cache_access_.AcquirePublish(fill->artifact_uid);
      node_cache_.PublishFill(*transaction, *fill);
    }
    catch (const std::exception& error) {
      return Fail(request, NodeCacheFillFailureCode(error), error.what());
    }
    // After the rename, cleanup only releases the S3 slot, if any.
    std::error_code cleanup_error;
    transaction->CleanupTransfer(cleanup_error);
    (void)transaction->TryClearDescriptor();
    transaction->set_state(Transaction::State::COMMITTED);
    return CommitSucceeded(request);
  }

  const auto* checkpoint = std::get_if<CheckpointTransactionDescriptor>(&transaction->descriptor());
  if (checkpoint == nullptr) {
    return Fail(request, Failure::INTERNAL_ERROR, "live transaction has no descriptor");
  }
  return PublishCheckpoint(request, *transaction, *checkpoint);
}

Response
Broker::CleanupRestore(const Request& request, Transaction& transaction, const RestoreTransactionDescriptor& descriptor)
{
  if (!descriptor.staging_directory().empty()) {
    // Restore succeeded; the reaper retries failed staging cleanup without failing Commit.
    std::error_code cleanup_error;
    transaction.RemoveStaging(descriptor.staging_directory(), cleanup_error);
  }
  // Any remaining reservation defers clearing until the reaper finishes cleanup.
  (void)transaction.TryClearDescriptor();
  transaction.set_state(Transaction::State::COMMITTED);
  return CommitSucceeded(request);
}

Response
Broker::PublishCheckpoint(
    const Request& request, Transaction& transaction, const CheckpointTransactionDescriptor& descriptor)
{
  const Path staging_directory = descriptor.staging_directory();
  if (!fs::is_directory(staging_directory))
    return Fail(request, Failure::TRANSACTION_NOT_FOUND, "checkpoint staging directory not found");
  const auto& engine = Engine(descriptor.engine_type());
  try {
    auto* publication = transaction.publication();
    CheckpointInventory inventory;
    if (!publication || publication->pending_index.empty()) {
      inventory = engine.InspectCheckpoint(staging_directory, descriptor.destination_storage(),
          publication ? &publication->artifact : nullptr, transaction.cancellation());
      transaction.Reserve(inventory.size_bytes());
    }
    engine.PublishCheckpoint(staging_directory, descriptor.destination_storage(), std::move(inventory), publication,
        transaction.cancellation(), descriptor.mode());
    // Publication succeeded; retaining the descriptor for cleanup does not fail the commit.
    (void)transaction.TryClearDescriptor();
    transaction.set_state(Transaction::State::COMMITTED);
    std::error_code cleanup_error;
    transaction.RemoveStaging(staging_directory, cleanup_error);
  }
  catch (const std::exception& error) {
    return Fail(request, TransferFailureCode(error), error.what());
  }
  return CommitSucceeded(request, transaction.publication());
}

Response
Broker::Abort(const Request& request)
{
  auto transaction = FindTransaction(request.transaction_id());
  if (!transaction) {
    return Fail(request, Failure::TRANSACTION_NOT_FOUND, "transaction not found");
  }
  transaction->CancelWork(); // Interrupt transfer work before waiting for its lock.
  std::unique_lock lock(transaction->mutex());
  if (transaction->state() == Transaction::State::COMMITTED) {
    return Fail(request, Failure::TRANSACTION_NOT_FOUND, "transaction not found");
  }
  if (transaction->state() == Transaction::State::ABORTED) {
    std::error_code error;
    transaction->CleanupTransfer(error);
    if (error)
      return Fail(request, Failure::STORAGE_ERROR, "remove transaction directory: " + error.message());
    return AbortSucceeded(request);
  }
  if (transaction->expired(now_())) {
    return Fail(request, Failure::TRANSACTION_EXPIRED, "transaction expired");
  }
  std::error_code error;
  if (!TryAbortTransactionLocked(*transaction, lock, AbortWait::WaitForGpu, error)) {
    if (error)
      return Fail(request, Failure::STORAGE_ERROR, "remove transaction directory: " + error.message());
    return Fail(request, Failure::INTERNAL_ERROR, "GPU cleanup is still running");
  }
  return AbortSucceeded(request);
}

Response
Broker::PrepareDirectCheckpoint(const Request& request)
{
  const auto& input = request.prepare_direct_checkpoint();
  if (input.has_target()) {
    if (input.target().origin().size() > kMaxOriginBytes)
      throw std::invalid_argument("origin record is too large");
    // Only a filesystem store has a directory beside the publication to capture into.
    if (!input.target().storage().has_filesystem())
      throw std::invalid_argument("direct checkpoint requires a target in a filesystem store");
    const auto& engine = FilesystemArtifactEngine(input.has_io_engine() ? &input.io_engine() : nullptr);
    const auto artifact = engine.ResolveArtifactTarget(input.target());
    return StageCheckpoint(request, filesystem_storage::ArtifactDirectory(artifact), engine, &artifact, input.target().origin());
  }
  const auto& destination = RequireFilesystemDestination(input.destination());
  const auto& engine = Engine(input.io_engine());
  return StageCheckpoint(request, destination, engine);
}

Response
Broker::HandleGpuRequest(const Request& request, CancellationPtr cancellation,
                         std::vector<FileDescriptor> target_descriptors)
{
  if (request.request_id().empty() || !IsSafePathComponent(request.transaction_id()) || !cancellation) {
    return Fail(request, Failure::INVALID_REQUEST, "GPU request requires IDs and cancellation token");
  }
  try {
    auto decoded = DecodeGpuRequest(request, target_descriptors);
    if (!gpu_engine_ || !gpu_engine_->Available()) {
      return Fail(request, Failure::INVALID_REQUEST, "CustomStorage is unavailable");
    }
    auto transaction = FindTransaction(request.transaction_id());
    if (!transaction) {
      return Fail(request, Failure::TRANSACTION_NOT_FOUND, "transaction not found");
    }
    std::unique_lock lock(transaction->mutex());
    if (transaction->ExpireTransfer(now_())) {
      return Fail(request, Failure::TRANSACTION_EXPIRED, "transaction expired");
    }
    if (transaction->state() != Transaction::State::STAGED) {
      return Fail(request, Failure::TRANSACTION_CONFLICT, "storage transaction is not ready");
    }
    if (const auto& previous = transaction->gpu_operation) {
      if (previous->state == GpuState::Running) {
        return Fail(request, Failure::TRANSACTION_CONFLICT, "GPU operation is running");
      }
      // A live original pidfd and equal host PID identify the same process.
      // Once it exits, do not replay a result for a reused numeric PID.
      for (const auto& target : previous->request.targets) {
        gpu::driver::ValidateTargetDescriptor(static_cast<int>(target.target_pid), target.pidfd);
      }
      if (previous->request != decoded) {
        return Fail(request, Failure::TRANSACTION_CONFLICT, "GPU operation already submitted with different inputs");
      }
      if (previous->state == GpuState::Finished) {
        auto response = previous->result;
        response.set_request_id(request.request_id());
        return response;
      }
      previous->cancellation = std::make_shared<Cancellation>(
          Cancellation::Join(transaction->cancellation(), *cancellation));
      return ExecuteGpu(request, previous, std::move(lock));
    }
    auto operation = std::make_shared<GpuOperation>();
    operation->artifact = CreateGpuArtifact(*transaction, decoded);
    operation->request = std::move(decoded);
    operation->target_descriptors = std::move(target_descriptors);
    operation->cancellation = std::make_shared<Cancellation>(
        Cancellation::Join(transaction->cancellation(), *cancellation));
    transaction->gpu_operation = operation;
    return ExecuteGpu(request, operation, std::move(lock));
  } catch (const std::invalid_argument& error) {
    return Fail(request, Failure::INVALID_REQUEST, error.what());
  } catch (const std::exception& error) {
    return Fail(request, Failure::INTERNAL_ERROR, error.what());
  }
}

Response
Broker::ExecuteGpu(const Request& request, const Transaction::GpuOperationPtr& operation,
                   std::unique_lock<std::mutex> lock)
{
  operation->result = Fail(request, Failure::INTERNAL_ERROR, "GPU operation did not return a result");
  GpuCompletion completion(lock, *operation);
  Response response;
  const auto& input = operation->request;
  try {
    std::vector<gpu::ParticipantResult> results;
    switch (input.direction) {
      case gpu::Direction::Checkpoint:
        results = gpu_engine_->Checkpoint(*operation->artifact, input.targets, *operation->cancellation);
        break;
      case gpu::Direction::Restore:
        results = gpu_engine_->Restore(*operation->artifact, input.targets, *operation->cancellation);
        break;
    }
    response = GpuSucceeded(request, input.direction, results);
  } catch (const gpu::TargetConflict& error) {
    // No CUDA work started. Keep the artifact available for this request's retry.
    completion.MarkRetryable();
    response = Fail(request, Failure::TRANSACTION_CONFLICT, error.what());
  } catch (const CancellationError& error) {
    response = Fail(request, TransferFailureCode(error), error.what());
  } catch (const std::exception& error) {
    response = Fail(request, Failure::INTERNAL_ERROR, error.what());
  }
  lock.lock();
  operation->result.Swap(&response);
  return operation->result;
}

}  // namespace snapshot::pagebroker
