// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <exception>
#include <future>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <thread>
#include <unordered_map>
#include <vector>

#include "transfer/checkpoint_inventory.hpp"
#include "cancellation.hpp"
#include "transfer/chunk_reader.hpp"
#include "model_streamer_config.hpp"

namespace snapshot::pagebroker {
// Explicit values are fixed for one native session. Empty credentials select
// the native AWS provider chain. TLS/CA and worker configuration use the pinned
// library's process environment, set before constructing sessions.
struct ModelStreamerSessionOptions {
  std::string region;
  std::string endpoint;
  std::string access_key_id;
  std::string secret_access_key;
  std::string session_token;
  // Passed to the session when set; otherwise the library uses its default.
  std::optional<bool> use_virtual_addressing;
};

// Lets the coordinators of one process end their native sessions together.
// Ending one session stops the S3 clients of all, so sessions end only while
// no coordinator is inside the native library. See S3.md.
class ModelStreamerSessionGate {
 public:
  // Blocks while a drain is pending; the caller may then use the native
  // library until Leave. A cancelled restore does not wait here: its caller
  // withdraws the entries that are still pending.
  void Enter();
  void Leave() noexcept;
  // True while a drain waits; a coordinator inside the gate then admits no
  // more work. A batch that passed this check is admitted: it can still reach
  // the native library, and the drain waits for it.
  bool HasPendingEnds() const noexcept;
  // A coordinator keeps its handle in the gate for its own lifetime, and
  // writes it only while inside the gate.
  void Add(void** streamer_handle);
  void Remove(void** streamer_handle) noexcept;
  // Ends every running native session once no coordinator is inside the
  // gate. Does nothing when the session of streamer_handle is not running.
  // The caller must be outside the gate.
  void EndSessions(void* const* streamer_handle) noexcept;

 private:
  mutable std::mutex mutex_;
  std::condition_variable changed_;
  std::size_t inside_ = 0;
  std::size_t pending_ends_ = 0;
  std::vector<void**> streamer_handles_;
};

// Keeps a coordinator inside the gate for the lifetime of the guard.
class SessionGateGuard {
 public:
  explicit SessionGateGuard(ModelStreamerSessionGate& gate) : gate_(gate) { gate_.Enter(); }
  ~SessionGateGuard() { gate_.Leave(); }
  SessionGateGuard(const SessionGateGuard&) = delete;
  SessionGateGuard& operator=(const SessionGateGuard&) = delete;

 private:
  ModelStreamerSessionGate& gate_;
};

// The batch slots that every restore of the process shares. A batch holds one
// from before its staging files are allocated until its mappings are released.
// Restores that hold no slot wait in line.
class RestoreBatchSlots {
 public:
  using Clock = std::chrono::steady_clock;

  // Throws std::invalid_argument for a limit of zero.
  explicit RestoreBatchSlots(std::size_t limit);
  // Takes a slot if one is free and no other restore is first in line. A
  // restore that gets none joins the line when wait_in_line is set.
  bool TryAcquire(const void* restore, bool wait_in_line);
  // Waits until the restore may take a slot or the time passes. Takes nothing.
  void WaitUntilAvailable(const void* restore, Clock::time_point until);
  // The number of restores that wait in line.
  std::size_t Waiting();
  // Removes the restore from the line, if it is there.
  void LeaveLine(const void* restore) noexcept;
  void Release() noexcept;

 private:
  bool MayTake(const void* restore) const;

  const std::size_t limit_;
  std::mutex mutex_;
  std::condition_variable changed_;
  std::size_t used_ = 0;
  std::deque<const void*> line_;
};

// What the restore coordinators of one process must share.
struct ModelStreamerRestoreResources {
  // Takes restorePreparationSlots from the settings.
  explicit ModelStreamerRestoreResources(const model_streamer::settings::Options& settings);
  explicit ModelStreamerRestoreResources(std::size_t batch_slots) : batch_slots(batch_slots) {}

  ModelStreamerSessionGate gate;
  RestoreBatchSlots batch_slots;
};

// Materializes restore inventories through Model Streamer while one worker
// coordinates multiple in-flight submissions and their responses. Concurrent
// Stage calls must use separate destinations. Healthy native sessions stay open
// between restores. Coordinators of one process must share one
// ModelStreamerRestoreResources, or one ending its session breaks the others.
// A failed coordinator may be replaced after its native session has stopped.
class ModelStreamerRestore {
 public:
  // Creates an inactive restore coordinator that starts on its first Stage call.
  // Without resources it makes its own, which do not limit the batches of
  // different restores together.
  explicit ModelStreamerRestore(std::chrono::milliseconds submission_timeout = kDefaultModelStreamerSubmissionTimeout);
  explicit ModelStreamerRestore(
      ModelStreamerSessionOptions options,
      std::chrono::milliseconds submission_timeout = kDefaultModelStreamerSubmissionTimeout,
      const model_streamer::settings::Options& settings = {},
      std::shared_ptr<ModelStreamerRestoreResources> resources = nullptr);
  // Stops and joins the worker. Callers must finish using this object first.
  ~ModelStreamerRestore() noexcept;
  // Prevents copying ownership of the worker and native streamer handle.
  ModelStreamerRestore(const ModelStreamerRestore&) = delete;
  // Prevents replacing an instance that owns active restore state.
  ModelStreamerRestore& operator=(const ModelStreamerRestore&) = delete;
  // Reports a terminal worker failure once native access has stopped.
  bool Failed() const noexcept;
  // Creates the destination tree and blocks until all planned data is restored.
  // Requires validated, unique relative paths, parent-first directories and S3 sources.
  // Production inventories come from S3StorageBackend::PrepareRestore().
  void Stage(const CheckpointInventory& inventory, const Path& destination, Cancellation cancellation = {});

  // Binds one immutable indexed S3 object. The caller must retain this
  // coordinator until the reader and all its handles have drained. Different
  // offsets may be submitted concurrently; they share staged-work admission.
  std::unique_ptr<ChunkReader> OpenRanges(std::string source_locator, std::size_t object_bytes);

 private:
  class RangeReader;
  friend class ModelStreamerRestoreTestPeer;
  enum class Admission { Pending, Claimed, Cancelled };

  // Shared by batches from one Stage; only the worker accesses error after
  // publication. Reject later batches without cancelling the shared session.
  struct RestoreState {
    std::exception_ptr error;
  };

  // Owns one submission's mappings, ABI arrays, response progress, and completion
  // signal. Paths borrow the calling Stage operation's inventory; only a successful
  // admission claim permits native access before that caller returns.
  struct StreamerEntry {
    StreamerEntry() = default;
    ~StreamerEntry() noexcept;
    StreamerEntry(const StreamerEntry&) = delete;
    StreamerEntry& operator=(const StreamerEntry&) = delete;
    // Called by the restore caller before admission or after native access ends.
    // Also returns the batch slot of the entry. Repeated calls are harmless;
    // destruction also releases remaining mappings.
    void ReleaseMappings() noexcept;
    // Discard the entry on exception. The SDK arrays may be partially populated.
    void AddRange(const char* path, std::size_t offset, std::size_t size, void* destination);
    // Adds a nonempty file, or returns false when it belongs in the next batch.
    bool TryAddFile(const CheckpointFile& file, const Path& destination, uintmax_t batch_bytes, bool preallocate);

    // Caller-only: fence pending native admission before releasing mappings.
    void Withdraw() noexcept;
    // Caller-only: wait for published, non-withdrawn work before release.
    void Wait() noexcept;

    // Collects the parallel argument arrays passed to the Model Streamer API.
    struct Request {
      std::vector<const char*> paths;
      std::vector<unsigned> range_counts;
      std::vector<std::size_t> offsets;
      std::vector<std::size_t> sizes;
      std::vector<void*> destinations;
    } request;

    // The SDK borrows every destination. Only staging files have mappings to release.
    struct OwnedMapping {
      void* address;
      std::size_t size;
    };
    std::vector<OwnedMapping> owned_mappings;
    std::string source_locator;
    std::shared_ptr<RestoreState> restore_state;
    uintmax_t bytes = 0;
    // Set while the entry holds a batch slot. The slots outlive the entry: the
    // coordinator that owns both holds them.
    RestoreBatchSlots* batch_slots = nullptr;
    std::vector<bool> completed;
    std::size_t responses_received = 0;
    std::string first_error;
    std::promise<void> completion;
    // The caller and worker race to cancel or claim this entry before submission.
    std::atomic<Admission> admission{Admission::Pending};
    std::chrono::steady_clock::time_point deadline;
    Cancellation cancellation;

    // Only the caller accesses this bookkeeping. The worker signals completion
    // through the promise above; admission separately arbitrates native access.
    enum class CompletionState { Local, Published, Settled, Withdrawn };
    std::future<void> completion_future;
    std::exception_ptr completion_error;
    CompletionState completion_state = CompletionState::Local;
  };

  // Holds one response returned by the Model Streamer API for dispatch by ID.
  struct StreamerResponse {
    int status = 0;
    std::uint64_t submission_id = 0;
    unsigned file_index = 0;
    unsigned range_index = 0;
    int submission_done = 0;
  };

  struct RestoreProgress;

  // Starts the worker once, before any submission can be published.
  void StartWorker();
  // Processes work until shutdown or failure, then drains native access before
  // completing retained entries. Owns all native API calls and active state.
  void Run() noexcept;
  // Closes admission under pending_mutex_ and wakes an idle worker.
  void RequestStop() noexcept;
  // Acquires pending_mutex_, retains the first terminal reason, and wakes the
  // worker. Returns the recorded reason after releasing the mutex.
  std::exception_ptr CloseAdmission(std::exception_ptr error) noexcept;
  // Worker-only: waits under pending_mutex_ for work or closure. Returns the
  // terminal reason when closed, or null when work can be processed.
  std::exception_ptr WaitForWork();
  // Starts a native session on the worker thread.
  void Start();
  // Restores files in batches using a byte budget; an oversized file forms its
  // own batch. Retains the configured number of batches, preparing ahead here.
  // Drains all native access before returning or unwinding to the inventory owner.
  void RestoreFiles(const CheckpointInventory& inventory, const Path& destination, Cancellation cancellation);
  // Observe retained outcomes in FIFO order before checking child cancellation.
  static void CheckRestoreProgress(RestoreProgress& progress);
  // Own and prepare one batch. Report whether a nonempty back record was added.
  bool PrepareNextBatch(RestoreProgress& progress);
  // Wait for success before releasing mappings and removing the front.
  static void WaitAndRetireFrontBatch(RestoreProgress& progress);
  // Takes the slot of the batch being prepared. While it gets none, a restore
  // that holds other batches retires its front one, and a restore that holds
  // none waits in line.
  void AcquireBatchSlot(RestoreProgress& progress);
  // Withdraw every pending record before draining/releasing any claimed work.
  // Local records never wait on promises. Stop only this restore's child scope.
  static void CancelAndDrain(RestoreProgress& progress) noexcept;
  // Enqueues or completes the promise with rejection/allocation failure.
  // Caller ownership must be recorded before this no-throw publication boundary.
  void QueueSubmission(const std::shared_ptr<StreamerEntry>& entry) noexcept;
  // Worker-only: selects under pending_mutex_ without removing the entry, so
  // failure cleanup retains ownership through native submission and registration.
  // Sets stopped when admission is closed; otherwise null means no entry fits.
  std::shared_ptr<StreamerEntry> SelectPendingSubmission(bool& stopped);
  // Worker-only: removes the selected front entry under pending_mutex_ after
  // submission handling finishes, including a handled rejection or cancellation.
  void RemoveHandledSubmission();
  // Worker-only: removes one cancelled or failed-restore entry and sets error under pending_mutex_.
  // Returns null and clears error if none; complete its promise after unlocking.
  std::shared_ptr<StreamerEntry> TakeInterruptedSubmission(std::exception_ptr& error);
  // Worker-only, after admission closes: removes an entry under pending_mutex_
  // without allocating during failure cleanup. Complete it after releasing the lock.
  std::shared_ptr<StreamerEntry> TakePendingSubmission();
  // Admits queued submissions within the outstanding count and byte limits.
  void SubmitPending();
  // Queued entries have no native readers and can be cancelled independently.
  void DiscardInterruptedPending();
  bool CanAdmit(const StreamerEntry& entry) const;
  // Worker-only: acquires pending_mutex_ to order the claim against shutdown
  // and caller cancellation. Returns whether claimed and sets stopped when
  // admission is closed. Releases the mutex before any native request.
  bool TryClaimSubmission(StreamerEntry& entry, bool& stopped);
  // Claims under pending_mutex_, then submits and registers without the lock.
  // Returns false if shutdown closed admission; pending_ retains the entry.
  bool AdmitAndSubmit(const std::shared_ptr<StreamerEntry>& entry);
  // Returns the native ID, or zero after failing a rejected entry.
  // Throws when the error requires ending the native session.
  std::uint64_t SubmitToStreamer(StreamerEntry& entry);
  // Ends a drained session before releasing failed submissions' destinations.
  void FinishFailedSession();
  // Applies one response to an entry and reports whether the submission finished.
  bool AcceptEntry(StreamerEntry& entry, const StreamerResponse& response);
  // Completes a failed entry using its own cancellation reason, if interrupted.
  void FailEntry(StreamerEntry& entry, std::exception_ptr error) noexcept;
  // Admits pending entries, polls one response, and drains failed submissions.
  void ProcessWork();
  // Ends the native Model Streamer session if it is running, together with
  // the sessions of the other coordinators that share the gate.
  void StopStreamer() noexcept;
  // Fails active and pending entries through FailEntry, then clears state.
  void FailAll(std::exception_ptr error) noexcept;

  std::once_flag start_once_;
  const std::shared_ptr<ModelStreamerRestoreResources> resources_;
  // Worker-owned. Held while submissions are active, and released before the
  // sessions end.
  std::optional<SessionGateGuard> gate_guard_;
  // Used by the worker inside the gate; cleared when the sessions end.
  void* streamer_handle_ = nullptr;
  const std::chrono::milliseconds submission_timeout_;
  const uintmax_t restore_batch_bytes_;
  const bool restore_preallocate_;
  const std::size_t restore_preparation_slots_;
  const ModelStreamerSessionOptions options_;
  const std::exception_ptr stopped_error_;
  std::thread worker_;
  std::mutex pending_mutex_;
  std::condition_variable work_ready_;
  // Protected by pending_mutex_. A non-null error closes admission immediately;
  // failed_ is published separately, only after native teardown completes.
  std::exception_ptr terminal_error_;
  std::deque<std::shared_ptr<StreamerEntry>> pending_;
  // Worker-owned state. No pending_mutex_ is held during native calls.
  std::unordered_map<std::uint64_t, std::shared_ptr<StreamerEntry>> active_;
  uintmax_t active_bytes_ = 0;
  std::size_t unfinished_ = 0;
  std::atomic<bool> failed_ = false;
};
}  // namespace snapshot::pagebroker
