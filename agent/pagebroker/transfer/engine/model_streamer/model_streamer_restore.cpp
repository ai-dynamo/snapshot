// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

#include "model_streamer_restore.hpp"

#include <fcntl.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <unistd.h>

#include <algorithm>
#include <cerrno>
#include <chrono>
#include <deque>
#include <exception>
#include <filesystem>
#include <future>
#include <limits>
#include <stdexcept>
#include <string>
#include <system_error>
#include <unordered_map>
#include <utility>
#include <vector>

#include "file_descriptor.hpp"
#include <streamer/streamer.h>

namespace snapshot::pagebroker {
namespace fs = std::filesystem;
namespace {
// Credential keys documented by Model Streamer's public C API.
constexpr char kRegionKey[] = "region";
constexpr char kEndpointKey[] = "endpoint";
constexpr char kAccessKeyIdKey[] = "access_key_id";
constexpr char kSecretAccessKeyKey[] = "secret_access_key";
constexpr char kSessionTokenKey[] = "session_token";
constexpr char kUseVirtualAddressingKey[] = "use_virtual_addressing";
constexpr char kNativeTrue[] = "1";
constexpr char kNativeFalse[] = "0";

constexpr unsigned kResponsePollTimeoutMs = 25;
constexpr auto kCancellationPollInterval = std::chrono::milliseconds(25);
// Bound outstanding submissions while reusing the native session across restores.
// Failed submissions retain their mappings until the session drains.
constexpr std::size_t kActiveSubmissionLimit = 8;

bool
IsRecoverableRangeStatus(int status)
{
  switch (status) {
    case RUNAI_FILE_STREAMER_RESPONSE_SUCCESS:
    case RUNAI_FILE_STREAMER_RESPONSE_FILE_ACCESS_ERROR:
    case RUNAI_FILE_STREAMER_RESPONSE_EOF_ERROR:
    case RUNAI_FILE_STREAMER_RESPONSE_FILE_TRUNCATED_ERROR:
      return true;
    default:
      return false;
  }
}


bool
HasCompleteCredentials(const ModelStreamerSessionOptions& options)
{
  if (options.access_key_id.empty() != options.secret_access_key.empty())
    return false;
  return options.session_token.empty() || !options.access_key_id.empty();
}

std::system_error
SystemError(const char* operation)
{
  return std::system_error(errno, std::generic_category(), operation);
}

std::string
StreamerError(int response)
{
  const char* description = runai_file_streamer_response_str(response);
  return description == nullptr ? "unknown Model Streamer error" : description;
}

void
ApplyPermissions(const Path& path, fs::perms permissions, Cancellation cancellation)
{
  cancellation.ThrowIfCancelled();
  if (permissions != fs::perms::unknown)
    fs::permissions(path, permissions, fs::perm_options::replace);
}

size_t
CheckedRestoreFileSize(uintmax_t bytes)
{
  if (bytes == 0 || bytes > std::numeric_limits<size_t>::max() ||
      bytes > static_cast<uintmax_t>(std::numeric_limits<off_t>::max()))
    throw std::runtime_error("invalid restore file size");
  return static_cast<size_t>(bytes);
}

void
CreateDirectoryTree(const CheckpointInventory& inventory, const Path& destination, Cancellation cancellation)
{
  fs::create_directory(destination);
  cancellation.ThrowIfCancelled();
  for (const auto& directory : inventory.directories) {
    fs::create_directory(destination / directory.relative_path);
    cancellation.ThrowIfCancelled();
  }
}

void
CreateEmptyFile(const CheckpointFile& file, const Path& destination, Cancellation cancellation)
{
  FileDescriptor descriptor(open(destination.c_str(), O_CREAT | O_EXCL | O_WRONLY | O_CLOEXEC, 0600));
  if (descriptor.get() < 0)
    throw SystemError("create empty restore staging file");
  // The index defines empty files; they need no remote read or native submission.
  ApplyPermissions(destination, file.permissions, cancellation);
}

void
ApplyTreePermissions(const CheckpointInventory& inventory, const Path& destination, Cancellation cancellation)
{
  for (auto directory = inventory.directories.rbegin(); directory != inventory.directories.rend(); ++directory) {
    ApplyPermissions(destination / directory->relative_path, directory->permissions, cancellation);
  }
  ApplyPermissions(destination, inventory.root_permissions, cancellation);
  cancellation.ThrowIfCancelled();
}
}  // namespace

ModelStreamerRestore::StreamerEntry::~StreamerEntry() noexcept
{
  ReleaseMappings();
}

void
ModelStreamerRestore::StreamerEntry::AddRange(const char* path, size_t offset, size_t size, void* destination)
{
  request.paths.push_back(path);
  request.range_counts.push_back(1);
  request.offsets.push_back(offset);
  request.sizes.push_back(size);
  request.destinations.push_back(destination);
  completed.push_back(false);
  bytes += size;
}

bool
ModelStreamerRestore::StreamerEntry::TryAddFile(const CheckpointFile& file, const Path& destination, uintmax_t batch_bytes,
                                                bool preallocate)
{
  if (!request.paths.empty() &&
      (bytes >= batch_bytes || file.size_bytes > batch_bytes - bytes))
    return false;
  if (request.paths.size() == std::numeric_limits<unsigned>::max())
    throw std::runtime_error("too many files in one Model Streamer submission");

  const size_t file_bytes = CheckedRestoreFileSize(file.size_bytes);

  FileDescriptor descriptor(open(destination.c_str(), O_CREAT | O_EXCL | O_RDWR | O_CLOEXEC, 0600));
  if (descriptor.get() < 0)
    throw SystemError("create restore staging file");
  if (preallocate) {
    // Reserve backing storage before native writes; sparse mappings can SIGBUS on ENOSPC.
    const int allocation_error = posix_fallocate(descriptor.get(), 0, static_cast<off_t>(file_bytes));
    if (allocation_error != 0)
      throw std::system_error(allocation_error, std::generic_category(), "allocate restore staging file");
  }
  // Without the reservation, native reader threads allocate pages as they write, and a
  // write past the volume's capacity raises SIGBUS instead of ENOSPC. MODEL_STREAMER.md
  // lists the headroom the staging volume needs.
  else if (ftruncate(descriptor.get(), static_cast<off_t>(file_bytes)) != 0) {
    throw SystemError("size restore staging file");
  }
  cancellation.ThrowIfCancelled();
  // Allocate the record first so no allocation can lose a successful mapping.
  auto& mapping = owned_mappings.emplace_back(MAP_FAILED, file_bytes);
  mapping.address = mmap(nullptr, file_bytes, PROT_READ | PROT_WRITE, MAP_SHARED, descriptor.get(), 0);
  if (mapping.address == MAP_FAILED)
    throw SystemError("map restore staging file");
  AddRange(file.source_locator.c_str(), 0, file_bytes, mapping.address);
  // Native reads write through this mapping, so final file permissions can be
  // applied before submission. Record the mapping first for failure cleanup.
  ApplyPermissions(destination, file.permissions, cancellation);
  cancellation.ThrowIfCancelled();
  return true;
}

void
ModelStreamerRestore::StreamerEntry::ReleaseMappings() noexcept
{
  for (const auto& mapping : owned_mappings) {
    if (mapping.address != MAP_FAILED)
      munmap(mapping.address, mapping.size);
  }
  owned_mappings.clear();
  if (batch_slots != nullptr) {
    batch_slots->Release();
    batch_slots = nullptr;
  }
}

ModelStreamerRestore::ModelStreamerRestore(std::chrono::milliseconds submission_timeout)
    : ModelStreamerRestore(ModelStreamerSessionOptions{}, submission_timeout)
{
}

void
ModelStreamerSessionGate::Enter()
{
  std::unique_lock lock(mutex_);
  changed_.wait(lock, [this] { return pending_ends_ == 0; });
  ++inside_;
}

void
ModelStreamerSessionGate::Leave() noexcept
{
  {
    std::lock_guard lock(mutex_);
    --inside_;
  }
  changed_.notify_all();
}

bool
ModelStreamerSessionGate::HasPendingEnds() const noexcept
{
  std::lock_guard lock(mutex_);
  return pending_ends_ != 0;
}

void
ModelStreamerSessionGate::Add(void** streamer_handle)
{
  std::lock_guard lock(mutex_);
  streamer_handles_.push_back(streamer_handle);
}

void
ModelStreamerSessionGate::Remove(void** streamer_handle) noexcept
{
  std::lock_guard lock(mutex_);
  std::erase(streamer_handles_, streamer_handle);
}

void
ModelStreamerSessionGate::EndSessions(void* const* streamer_handle) noexcept
{
  {
    std::unique_lock lock(mutex_);
    if (*streamer_handle == nullptr)
      return;
    ++pending_ends_;
    changed_.wait(lock, [this] { return inside_ == 0; });
    for (void** handle : streamer_handles_) {
      if (*handle != nullptr) {
        runai_file_streamer_end(*handle);
        *handle = nullptr;
      }
    }
    --pending_ends_;
  }
  changed_.notify_all();
}

RestoreBatchSlots::RestoreBatchSlots(std::size_t limit)
    : limit_(limit)
{
  if (limit_ == 0)
    throw std::invalid_argument("restore batch slots must be positive");
}

bool
RestoreBatchSlots::MayTake(const void* restore) const
{
  return used_ != limit_ && (line_.empty() || line_.front() == restore);
}

bool
RestoreBatchSlots::TryAcquire(const void* restore, bool wait_in_line)
{
  {
    std::lock_guard lock(mutex_);
    if (!MayTake(restore)) {
      if (wait_in_line && std::find(line_.begin(), line_.end(), restore) == line_.end())
        line_.push_back(restore);
      return false;
    }
    if (!line_.empty())
      line_.pop_front();
    ++used_;
  }
  // The next restore in line may take a slot that is still free.
  changed_.notify_all();
  return true;
}

void
RestoreBatchSlots::WaitUntilAvailable(const void* restore, Clock::time_point until)
{
  std::unique_lock lock(mutex_);
  changed_.wait_until(lock, until, [&] { return MayTake(restore); });
}

std::size_t
RestoreBatchSlots::Waiting()
{
  std::lock_guard lock(mutex_);
  return line_.size();
}

void
RestoreBatchSlots::LeaveLine(const void* restore) noexcept
{
  {
    std::lock_guard lock(mutex_);
    std::erase(line_, restore);
  }
  changed_.notify_all();
}

void
RestoreBatchSlots::Release() noexcept
{
  {
    std::lock_guard lock(mutex_);
    --used_;
  }
  changed_.notify_all();
}

// An invalid zero is reported by the coordinator; keep the slots valid here.
ModelStreamerRestoreResources::ModelStreamerRestoreResources(const model_streamer::settings::Options& settings)
    : ModelStreamerRestoreResources(
          std::max<std::size_t>(1, settings.restore_preparation_slots.value_or(kDefaultRestorePreparationSlots)))
{
}

ModelStreamerRestore::ModelStreamerRestore(
    ModelStreamerSessionOptions options,
    std::chrono::milliseconds submission_timeout,
    const model_streamer::settings::Options& settings,
    std::shared_ptr<ModelStreamerRestoreResources> resources)
    : resources_(resources ? std::move(resources)
                           : std::make_shared<ModelStreamerRestoreResources>(std::numeric_limits<std::size_t>::max())),
      submission_timeout_(submission_timeout),
      restore_batch_bytes_(settings.restore_batch_bytes.value_or(kDefaultRestoreBatchBytes)),
      restore_preallocate_(settings.restore_preallocate.value_or(true)),
      restore_preparation_slots_(settings.restore_preparation_slots.value_or(kDefaultRestorePreparationSlots)),
      options_(std::move(options)),
      stopped_error_(std::make_exception_ptr(std::runtime_error("Model Streamer restore stopped")))
{
  if (restore_batch_bytes_ == 0)
    throw std::invalid_argument("restore batch bytes must be positive");
  if (restore_preparation_slots_ == 0 || restore_preparation_slots_ > kMaxRestorePreparationSlots)
    throw std::invalid_argument("restore preparation slots must be between 1 and " +
                                std::to_string(kMaxRestorePreparationSlots));
  if (submission_timeout_ <= std::chrono::milliseconds::zero())
    throw std::invalid_argument("Model Streamer submission timeout must be positive");
  if (!HasCompleteCredentials(options_))
    throw std::invalid_argument("Model Streamer explicit credentials require both access and secret keys");
  for (const auto* value : {&options_.region, &options_.endpoint, &options_.access_key_id,
                            &options_.secret_access_key, &options_.session_token}) {
    if (value->find('\0') != std::string::npos)
      throw std::invalid_argument("Model Streamer session options must not contain NUL bytes");
  }
  resources_->gate.Add(&streamer_handle_);
}

ModelStreamerRestore::~ModelStreamerRestore() noexcept
{
  RequestStop();
  if (worker_.joinable())
    worker_.join();
  resources_->gate.Remove(&streamer_handle_);
}

bool
ModelStreamerRestore::Failed() const noexcept
{
  return failed_.load(std::memory_order_acquire);
}

void
ModelStreamerRestore::RequestStop() noexcept
{
  CloseAdmission(stopped_error_);
}

std::exception_ptr
ModelStreamerRestore::CloseAdmission(std::exception_ptr error) noexcept
{
  {
    std::lock_guard lock(pending_mutex_);
    if (!terminal_error_)
      terminal_error_ = std::move(error);
    error = terminal_error_;
  }
  work_ready_.notify_one();
  return error;
}

std::exception_ptr
ModelStreamerRestore::WaitForWork()
{
  std::unique_lock lock(pending_mutex_);
  work_ready_.wait(lock, [this] { return terminal_error_ || !pending_.empty() || !active_.empty(); });
  return terminal_error_;
}

void
ModelStreamerRestore::Run() noexcept
{
  std::exception_ptr error;
  bool failed = false;
  try {
    while (true) {
      error = WaitForWork();
      if (error)
        break;
      // Request and response calls must be serialized, so only this worker
      // makes them. Another coordinator's teardown can end this session's idle
      // handle from its own thread, while this worker is outside the gate.
      ProcessWork();
      // Stay inside the gate only while submissions are active.
      if (active_.empty())
        gate_guard_.reset();
    }
  }
  catch (...) {
    failed = true;
    error = CloseAdmission(std::current_exception());
  }

  // Close admission before teardown, but allow engine replacement only after
  // native access ends. Waiters may release mappings as soon as we complete them.
  StopStreamer();
  if (failed)
    failed_.store(true, std::memory_order_release);
  FailAll(std::move(error));
}

void
ModelStreamerRestore::Start()
{
  const int response = runai_file_streamer_start(&streamer_handle_);
  if (response != 0)
    throw std::runtime_error("start Model Streamer: " + StreamerError(response));
  if (streamer_handle_ == nullptr)
    throw std::runtime_error("Model Streamer started without returning a handle");

  // The worker owns teardown, including partial startup.
  std::vector<const char*> keys;
  std::vector<const char*> values;
  const auto append = [&](const char* key, const std::string& value) {
    if (!value.empty()) {
      keys.push_back(key);
      values.push_back(value.c_str());
    }
  };
  append(kRegionKey, options_.region);
  append(kEndpointKey, options_.endpoint);
  append(kAccessKeyIdKey, options_.access_key_id);
  append(kSecretAccessKeyKey, options_.secret_access_key);
  append(kSessionTokenKey, options_.session_token);
  if (options_.use_virtual_addressing) {
    keys.push_back(kUseVirtualAddressingKey);
    values.push_back(*options_.use_virtual_addressing ? kNativeTrue : kNativeFalse);
  }
  if (!keys.empty()) {
    const int status = runai_file_streamer_set_credentials(
        streamer_handle_, keys.data(), values.data(), static_cast<unsigned>(keys.size()));
    if (status != 0)
      throw std::runtime_error("configure Model Streamer session: " + StreamerError(status));
  }
}

void
ModelStreamerRestore::QueueSubmission(const std::shared_ptr<StreamerEntry>& entry) noexcept
{
  std::exception_ptr error;
  try {
    std::lock_guard lock(pending_mutex_);
    error = terminal_error_;
    if (!error)
      pending_.push_back(entry);
  }
  catch (...) {
    // A failed deque insertion has no effect. Complete the unpublished entry
    // rather than leaving its caller waiting on a promise nobody will fulfill.
    error = std::current_exception();
  }
  if (error)
    FailEntry(*entry, std::move(error));
  else
    work_ready_.notify_one();
}

std::shared_ptr<ModelStreamerRestore::StreamerEntry>
ModelStreamerRestore::SelectPendingSubmission(bool& stopped)
{
  std::lock_guard lock(pending_mutex_);
  stopped = terminal_error_ != nullptr;
  if (stopped || pending_.empty() || !CanAdmit(*pending_.front()))
    return {};
  return pending_.front();
}

void
ModelStreamerRestore::RemoveHandledSubmission()
{
  std::lock_guard lock(pending_mutex_);
  pending_.pop_front();
}

std::shared_ptr<ModelStreamerRestore::StreamerEntry>
ModelStreamerRestore::TakeInterruptedSubmission(std::exception_ptr& error)
{
  std::lock_guard lock(pending_mutex_);
  for (auto entry = pending_.begin(); entry != pending_.end(); ++entry) {
    if (const auto reason = (*entry)->cancellation.Reason())
      error = std::make_exception_ptr(CancellationError(*reason));
    else
      error = (*entry)->restore_state ? (*entry)->restore_state->error : nullptr;
    if (error) {
      auto interrupted = std::move(*entry);
      pending_.erase(entry);
      return interrupted;
    }
  }
  error = nullptr;
  return {};
}

std::shared_ptr<ModelStreamerRestore::StreamerEntry>
ModelStreamerRestore::TakePendingSubmission()
{
  std::lock_guard lock(pending_mutex_);
  if (pending_.empty())
    return {};
  auto entry = std::move(pending_.front());
  pending_.pop_front();
  return entry;
}

bool
ModelStreamerRestore::TryClaimSubmission(StreamerEntry& entry, bool& stopped)
{
  std::lock_guard lock(pending_mutex_);
  stopped = terminal_error_ != nullptr;
  if (stopped)
    return false;
  auto expected = Admission::Pending;
  return entry.admission.compare_exchange_strong(expected, Admission::Claimed);
}

bool
ModelStreamerRestore::CanAdmit(const StreamerEntry& entry) const
{
  // Stop admission on the first storage error so existing work can drain and
  // failed mappings can be released after native teardown.
  if (active_.size() >= kActiveSubmissionLimit ||
      std::any_of(active_.begin(), active_.end(), [](const auto& item) { return !item.second->first_error.empty(); }))
    return false;
  // An oversized file may run by itself.
  if (active_.empty())
    return true;
  if (active_bytes_ >= restore_batch_bytes_)
    return false;
  return entry.bytes <= restore_batch_bytes_ - active_bytes_;
}

void
ModelStreamerRestore::SubmitPending()
{
  while (true) {
    // A rejection in the previous iteration may have failed a queued sibling.
    DiscardInterruptedPending();
    bool stopped = false;
    const auto entry = SelectPendingSubmission(stopped);
    if (stopped)
      return;
    if (!entry)
      break;
    // Passing this check admits the batch. A drain requested after it waits
    // for the batch, which can still reach the native library.
    if (gate_guard_ && resources_->gate.HasPendingEnds())
      break;
    if (!gate_guard_)
      gate_guard_.emplace(resources_->gate);
    if (streamer_handle_ == nullptr)
      Start();
    // Retain the queued reference until submission and registration finish.
    // On exception, Run stops native access before completing even an entry
    // that the library accepted but we could not register in active_.
    if (!AdmitAndSubmit(entry))
      return;
    RemoveHandledSubmission();
  }
}

void
ModelStreamerRestore::DiscardInterruptedPending()
{
  while (true) {
    std::exception_ptr error;
    auto entry = TakeInterruptedSubmission(error);
    if (!entry)
      return;
    FailEntry(*entry, std::move(error));
  }
}

bool
ModelStreamerRestore::AdmitAndSubmit(const std::shared_ptr<StreamerEntry>& entry)
{
  if (const auto reason = entry->cancellation.Reason()) {
    // Cancellation can race with session startup or admission. No native
    // request owns this entry yet, so it must not fail other submissions.
    FailEntry(*entry, std::make_exception_ptr(CancellationError(*reason)));
    return true;  // The entry was handled; remove it and continue with queued work.
  }
  bool stopped = false;
  if (!TryClaimSubmission(*entry, stopped)) {
    if (stopped)
      return false;
    return true;  // The caller cancelled and may already have released its buffers.
  }

  const auto submission_id = SubmitToStreamer(*entry);
  if (submission_id == 0)
    return true;

  entry->deadline = std::min(entry->cancellation.Deadline(), std::chrono::steady_clock::now() + submission_timeout_);
  const auto [active, inserted] = active_.try_emplace(submission_id);
  if (!inserted)
    throw std::runtime_error("Model Streamer returned a duplicate submission ID");
  active_bytes_ += entry->bytes;
  ++unfinished_;
  active->second = entry;
  return true;
}

std::uint64_t
ModelStreamerRestore::SubmitToStreamer(StreamerEntry& entry)
{
  auto& request = entry.request;
  RunaiFileStreamerSubmissionId submission_id = 0;
  const int response = runai_file_streamer_request(
      streamer_handle_, &submission_id, static_cast<unsigned>(request.paths.size()), request.paths.data(),
      request.range_counts.data(), request.offsets.data(), request.sizes.data(), request.destinations.data(),
      RunaiFileStreamerDevice{RUNAI_FILE_STREAMER_DEVICE_CPU, 0});
  if (response != 0) {
    const std::runtime_error error("submit Model Streamer restore: " + StreamerError(response));
    if (response == RUNAI_FILE_STREAMER_RESPONSE_UNKNOWN_ERROR || submission_id != 0)
      throw error;
    auto& restore_error = entry.restore_state->error;
    if (!restore_error)
      restore_error = std::make_exception_ptr(error);
    FailEntry(entry, restore_error);
    return 0;
  }
  if (submission_id == 0)
    throw std::runtime_error("Model Streamer accepted a submission without assigning an ID");

  return submission_id;
}

bool
ModelStreamerRestore::AcceptEntry(StreamerEntry& entry, const StreamerResponse& response)
{
  if (entry.responses_received >= entry.completed.size())
    throw std::runtime_error("Model Streamer returned too many responses for a submission");

  if (response.status != 0 && entry.first_error.empty())
    entry.first_error = "Model Streamer restore range: " + StreamerError(response.status);

  if (response.file_index >= entry.completed.size())
    throw std::runtime_error("Model Streamer returned an invalid file index");
  if (response.range_index != 0 || entry.completed[response.file_index])
    throw std::runtime_error("Model Streamer returned an invalid or duplicate range response");
  entry.completed[response.file_index] = true;

  ++entry.responses_received;
  const int expected_done = entry.responses_received == entry.completed.size() ? 1 : 0;
  if (response.submission_done != expected_done)
    throw std::runtime_error("Model Streamer reported inconsistent submission completion");
  return expected_done != 0;
}

void
ModelStreamerRestore::FailEntry(StreamerEntry& entry, std::exception_ptr error) noexcept
{
  // A shared session can fail because a different request was cancelled.
  // Only this entry's cancellation can establish its own cancellation reason.
  try {
    if (const auto reason = entry.cancellation.Reason()) {
      error = std::make_exception_ptr(CancellationError(*reason));
    }
    else {
      try {
        std::rethrow_exception(error);
      }
      catch (const CancellationError&) {
        error = std::make_exception_ptr(
            std::runtime_error("Model Streamer session interrupted by another submission's cancellation"));
      }
    }
  }
  catch (...) {
    error = std::current_exception();
  }
  try {
    entry.completion.set_exception(std::move(error));
  }
  catch (...) {
  }
}

void
ModelStreamerRestore::ProcessWork()
{
  SubmitPending();
  if (active_.empty())
    return;

  StreamerResponse response;
  std::shared_ptr<StreamerEntry> completed;
  response.status = runai_file_streamer_response(
      streamer_handle_, &response.submission_id, &response.file_index, &response.range_index, &response.submission_done,
      kResponsePollTimeoutMs);
  if (response.status != RUNAI_FILE_STREAMER_RESPONSE_TIMED_OUT) {
    if (!IsRecoverableRangeStatus(response.status))
      throw std::runtime_error("Model Streamer session failed: " + StreamerError(response.status));
    const auto entry = active_.find(response.submission_id);
    if (entry == active_.end())
      throw std::runtime_error("Model Streamer returned a response for an unknown submission");
    if (AcceptEntry(*entry->second, response)) {
      --unfinished_;
      if (entry->second->first_error.empty())
        completed = entry->second;
    }
  }

  const auto now = std::chrono::steady_clock::now();
  for (const auto& [submission_id, entry] : active_) {
    // The native API cannot cancel one submission. Failing the worker stops
    // the shared streamer before waking every Stage call in Run.
    entry->cancellation.ThrowIfCancelled();
    if (now >= entry->deadline)
      throw std::runtime_error("Model Streamer submission " + std::to_string(submission_id) + " timed out");
  }

  if (completed) {
    // Every CPU/S3 range succeeded: native access to this entry has ended,
    // independently of other submissions. Remove it before waking its caller,
    // which may immediately release the mappings and the inventory's source strings.
    active_bytes_ -= completed->bytes;
    active_.erase(response.submission_id);
    completed->completion.set_value();
  }

  // Healthy idle sessions stay open; only failed entries need a native drain.
  if (unfinished_ == 0 && !active_.empty())
    FinishFailedSession();
}

void
ModelStreamerRestore::FinishFailedSession()
{
  StopStreamer();
  for (auto& [id, entry] : active_) {
    // Fence queued siblings only after native access ends, before waking callers.
    auto& restore_error = entry->restore_state->error;
    if (!restore_error)
      restore_error = std::make_exception_ptr(std::runtime_error(entry->first_error));
    FailEntry(*entry, restore_error);
  }
  active_.clear();
  active_bytes_ = 0;
}

void
ModelStreamerRestore::StopStreamer() noexcept
{
  // The drain waits for every coordinator to leave the gate, so leave first.
  gate_guard_.reset();
  resources_->gate.EndSessions(&streamer_handle_);
}

void
ModelStreamerRestore::FailAll(std::exception_ptr error) noexcept
{
  for (auto& [id, entry] : active_)
    FailEntry(*entry, error);
  active_.clear();
  while (auto entry = TakePendingSubmission())
    FailEntry(*entry, error);
  unfinished_ = 0;
  active_bytes_ = 0;
}

void
ModelStreamerRestore::StreamerEntry::Withdraw() noexcept
{
  if (completion_state == CompletionState::Published) {
    auto expected = Admission::Pending;
    if (admission.compare_exchange_strong(expected, Admission::Cancelled))
      completion_state = CompletionState::Withdrawn;
  }
}

void
ModelStreamerRestore::StreamerEntry::Wait() noexcept
{
  if (completion_state != CompletionState::Published)
    return;
  try {
    completion_future.get();
  }
  catch (...) {
    completion_error = std::current_exception();
  }
  completion_state = CompletionState::Settled;
}

// Readers borrow the coordinator; each handle retains its own ABI arrays and
// locator until native access ends. No ownership cycle reaches the worker.
class ModelStreamerRestore::RangeReader final : public ChunkReader {
 public:
  RangeReader(ModelStreamerRestore& owner, std::string locator, std::size_t bytes)
      : owner_(owner), locator_(std::move(locator)), bytes_(bytes),
        state_(std::make_shared<RestoreState>()) {}

  class ReadHandle final : public ChunkRead {
   public:
    explicit ReadHandle(std::shared_ptr<StreamerEntry> entry) : entry_(std::move(entry)) {}
    ~ReadHandle() override
    {
      entry_->Withdraw();
      entry_->Wait();
    }
    void Withdraw() noexcept override { entry_->Withdraw(); }
    void Wait() override
    {
      while (entry_->completion_state == StreamerEntry::CompletionState::Published &&
             entry_->completion_future.wait_for(std::chrono::milliseconds::zero()) != std::future_status::ready) {
        if (entry_->cancellation.IsCancelled()) {
          // Withdrawal fences a queued destination even while the worker drains
          // another request. A claimed read must still drain unconditionally.
          entry_->Withdraw();
          break;
        }
        if (entry_->admission.load() != Admission::Pending)
          break;
        entry_->completion_future.wait_until(std::min(
            entry_->cancellation.Deadline(), Cancellation::Clock::now() + kCancellationPollInterval));
      }
      entry_->Wait();
      if (entry_->completion_error) std::rethrow_exception(entry_->completion_error);
      entry_->cancellation.ThrowIfCancelled();
      if (entry_->completion_state == StreamerEntry::CompletionState::Withdrawn)
        throw CancellationError(CancellationError::Reason::CANCELLED);
    }
   private:
    std::shared_ptr<StreamerEntry> entry_;
  };

  std::unique_ptr<ChunkRead> Read(void* destination, std::size_t offset, std::size_t size,
                                 const Cancellation& cancellation) override
  {
    cancellation.ThrowIfCancelled();
    if (!destination || !size || offset > bytes_ || size > bytes_ - offset)
      throw std::invalid_argument("invalid Model Streamer object range");
    auto entry = std::make_shared<StreamerEntry>();
    entry->source_locator = locator_;
    entry->restore_state = state_;
    entry->cancellation = cancellation;
    entry->AddRange(entry->source_locator.c_str(), offset, size, destination);
    entry->completion_future = entry->completion.get_future();
    auto handle = std::make_unique<ReadHandle>(entry);
    owner_.StartWorker();
    // All potentially throwing ownership and array allocations precede this
    // no-throw queue boundary. The handle already owns the drain obligation.
    entry->completion_state = StreamerEntry::CompletionState::Published;
    owner_.QueueSubmission(entry);
    return handle;
  }
 private:
  ModelStreamerRestore& owner_;
  const std::string locator_;
  const std::size_t bytes_;
  const std::shared_ptr<RestoreState> state_;
};

std::unique_ptr<ChunkReader>
ModelStreamerRestore::OpenRanges(std::string source_locator, std::size_t object_bytes)
{
  if (source_locator.empty() || source_locator.find('\0') != std::string::npos)
    throw std::invalid_argument("invalid Model Streamer source locator");
  return std::make_unique<RangeReader>(*this, std::move(source_locator), object_bytes);
}

// Per-call ownership stays on the caller; only published entries cross threads.
struct ModelStreamerRestore::RestoreProgress {
  const CheckpointInventory& inventory;
  const Path& destination;
  std::vector<CheckpointFile>::const_iterator next_file;
  Cancellation stage_stop;
  std::shared_ptr<RestoreState> restore_state;
  std::deque<std::shared_ptr<StreamerEntry>> submissions;
};

void
ModelStreamerRestore::CheckRestoreProgress(RestoreProgress& progress)
{
  for (auto& entry : progress.submissions) {
    if (entry->completion_state == StreamerEntry::CompletionState::Published &&
        entry->completion_future.wait_for(std::chrono::milliseconds::zero()) == std::future_status::ready)
      entry->Wait();
    if (entry->completion_error)
      std::rethrow_exception(entry->completion_error);
  }
  progress.stage_stop.ThrowIfCancelled();
}

bool
ModelStreamerRestore::PrepareNextBatch(RestoreProgress& progress)
{
  CheckRestoreProgress(progress);
  auto& file = progress.next_file;
  if (file == progress.inventory.files.end())
    return false;
  auto batch = std::make_shared<StreamerEntry>();
  batch->restore_state = progress.restore_state;
  batch->cancellation = progress.stage_stop;
  // Every restore in PageBroker shares the batch slots. Take one before any
  // file is allocated; ReleaseMappings returns it.
  AcquireBatchSlot(progress);
  batch->batch_slots = &resources_->batch_slots;
  // Own the entry before filesystem work. A failed insertion destroys it, which
  // returns the slot; outer cleanup drains the published batches.
  auto& entry = *progress.submissions.emplace_back(std::move(batch));
  while (file != progress.inventory.files.end()) {
    const Path staged = progress.destination / file->relative_path;
    if (file->size_bytes == 0) {
      CreateEmptyFile(*file, staged, entry.cancellation);
    }
    else if (!entry.TryAddFile(*file, staged, restore_batch_bytes_, restore_preallocate_)) {
      break;
    }
    CheckRestoreProgress(progress);
    ++file;
  }
  // Check outstanding failures and cancellation after the final operation,
  // before publishing the prepared entry.
  CheckRestoreProgress(progress);
  if (entry.request.paths.empty()) {
    entry.ReleaseMappings();
    progress.submissions.pop_back();
    return false;
  }
  return true;
}

void
ModelStreamerRestore::WaitAndRetireFrontBatch(RestoreProgress& progress)
{
  CheckRestoreProgress(progress);
  auto& front = progress.submissions.front();
  while (front->completion_state == StreamerEntry::CompletionState::Published) {
    front->completion_future.wait_until(std::min(
        progress.stage_stop.Deadline(), Cancellation::Clock::now() + kCancellationPollInterval));
    CheckRestoreProgress(progress);
  }
  front->ReleaseMappings();
  progress.submissions.pop_front();
}

void
ModelStreamerRestore::AcquireBatchSlot(RestoreProgress& progress)
{
  auto& slots = resources_->batch_slots;
  // A restore with published batches retires one instead of waiting in line.
  while (!slots.TryAcquire(&progress, progress.submissions.empty())) {
    if (!progress.submissions.empty()) {
      WaitAndRetireFrontBatch(progress);
      continue;
    }
    slots.WaitUntilAvailable(&progress, std::min(
        progress.stage_stop.Deadline(), Cancellation::Clock::now() + kCancellationPollInterval));
    CheckRestoreProgress(progress);
  }
}

void
ModelStreamerRestore::CancelAndDrain(RestoreProgress& progress) noexcept
{
  progress.stage_stop.Cancel();
  // Fence all pending siblings before any potentially blocking native drain.
  for (auto& entry : progress.submissions)
    entry->Withdraw();
  while (!progress.submissions.empty()) {
    progress.submissions.front()->Wait();
    progress.submissions.front()->ReleaseMappings();
    progress.submissions.pop_front();
  }
}

void
ModelStreamerRestore::RestoreFiles(const CheckpointInventory& inventory, const Path& destination, Cancellation cancellation)
{
  RestoreProgress progress{inventory, destination, inventory.files.begin(), Cancellation::ChildOf(cancellation),
                           std::make_shared<RestoreState>(), {}};
  try {
    while (progress.next_file != inventory.files.end()) {
      if (progress.submissions.size() == restore_preparation_slots_)
        WaitAndRetireFrontBatch(progress);
      if (PrepareNextBatch(progress)) {
        CheckRestoreProgress(progress);
        auto& entry = progress.submissions.back();
        entry->completion_future = entry->completion.get_future();
        entry->completion_state = StreamerEntry::CompletionState::Published;
        QueueSubmission(entry);
      }
    }
    while (!progress.submissions.empty())
      WaitAndRetireFrontBatch(progress);
  }
  catch (...) {
    const auto primary = std::current_exception();
    resources_->batch_slots.LeaveLine(&progress);
    CancelAndDrain(progress);
    std::rethrow_exception(primary);
  }
}

void
ModelStreamerRestore::StartWorker()
{
  std::call_once(start_once_, [this] { worker_ = std::thread([this] { Run(); }); });
}

void
ModelStreamerRestore::Stage(const CheckpointInventory& inventory, const Path& destination, Cancellation cancellation)
{
  cancellation.ThrowIfCancelled();
  CreateDirectoryTree(inventory, destination, cancellation);
  StartWorker();
  RestoreFiles(inventory, destination, cancellation);
  ApplyTreePermissions(inventory, destination, cancellation);
}
}  // namespace snapshot::pagebroker
