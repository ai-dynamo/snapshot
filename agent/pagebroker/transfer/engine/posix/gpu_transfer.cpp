// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES.
// SPDX-License-Identifier: Apache-2.0

#include "gpu_transfer.hpp"
#include "gpu/errors.hpp"
#include "errors.hpp"
#include "io_engine.hpp"
#include "fatal_cleanup.hpp"
#include "file_descriptor.hpp"
#include <cerrno>
#include <chrono>
#include <cstdint>
#include <cstring>
#include <stdexcept>
#include <system_error>
#include <string>
#include <nvtx3/nvtx3.hpp>

#include <unistd.h>
#include <fcntl.h>
#include <algorithm>
#include <iterator>
#include <limits>
#include <utility>
#include <vector>
#include <condition_variable>
#include <deque>
#include <map>
#include <mutex>
#include <optional>
#include <thread>
#include <pthread.h>

namespace snapshot::pagebroker::posix {
namespace {
// GPU O_DIRECT transfers use 4 KiB-aligned chunk sizes and file offsets.
// This I/O alignment is independent of the host page size.
constexpr size_t kDirectIOAlignment = 4096;
constexpr size_t kSlotsPerLane = 16;
constexpr size_t kMaxLanes = 16;
// Cancellation cannot notify the pool's condition variable, so a waiting
// caller rechecks its token this often.
constexpr auto kCancellationPoll = std::chrono::milliseconds{10};

CUresult HostAllocationProperties(CUdevice* device, CUmemAllocationProp* properties,
                                  size_t* granularity)
{
  // Pin host memory on the NUMA node of the current context's GPU.
  auto status = cuCtxGetDevice(device);
  if (status != CUDA_SUCCESS) {
    return status;
  }
  int node = -1;
  status = cuDeviceGetAttribute(&node, CU_DEVICE_ATTRIBUTE_HOST_NUMA_ID, *device);
  if (status != CUDA_SUCCESS) {
    return status;
  }
  *properties = {};
  properties->type = CU_MEM_ALLOCATION_TYPE_PINNED;
  properties->location.type = CU_MEM_LOCATION_TYPE_HOST_NUMA;
  // Without NUMA, CUDA reports -1 and host allocations require node 0.
  properties->location.id = node == -1 ? 0 : node;
  return cuMemGetAllocationGranularity(granularity, properties, CU_MEM_ALLOC_GRANULARITY_MINIMUM);
}

void CheckCleanup(CUresult result, const char* operation)
{
  if (result != CUDA_SUCCESS) {
    ReportFatalCleanup(gpu::CudaErrorMessage(result, operation).c_str());
  }
}

// Stop cleanup on the first failure, retaining the remaining owners until exit.
struct CudaAllocation {
  CUmemGenericAllocationHandle handle = 0;
  CudaAllocation() = default;
  CudaAllocation(const CudaAllocation&) = delete;
  CudaAllocation& operator=(const CudaAllocation&) = delete;
  ~CudaAllocation()
  {
    if (handle) {
      CheckCleanup(cuMemRelease(handle), "release CUDA allocation");
    }
  }
};

struct CudaMapping {
  CUdeviceptr address = 0;
  size_t size = 0;
  bool mapped = false;
  CudaMapping() = default;
  CudaMapping(const CudaMapping&) = delete;
  CudaMapping& operator=(const CudaMapping&) = delete;
  ~CudaMapping()
  {
    if (mapped) {
      CheckCleanup(cuMemUnmap(address, size), "unmap CUDA transfer buffer");
    }
    if (address) {
      CheckCleanup(cuMemAddressFree(address, size), "free CUDA transfer address");
    }
  }
};

struct CudaEvent {
  CUevent handle = nullptr;
  CudaEvent() = default;
  CudaEvent(const CudaEvent&) = delete;
  CudaEvent& operator=(const CudaEvent&) = delete;
  ~CudaEvent()
  {
    if (handle) {
      CheckCleanup(cuEventDestroy(handle), "destroy CUDA transfer event");
    }
  }
};

struct CudaStream {
  CUstream handle = nullptr;
  CudaStream() = default;
  CudaStream(const CudaStream&) = delete;
  CudaStream& operator=(const CudaStream&) = delete;
  ~CudaStream()
  {
    if (handle) {
      CheckCleanup(cuStreamDestroy(handle), "destroy pooled transfer stream");
    }
  }
};

class TransferBuffer {
 public:
  CUresult Allocate(size_t size)
  {
    CUdevice device;
    CUmemAllocationProp properties{};
    size_t granularity;
    auto status = HostAllocationProperties(&device, &properties, &granularity);
    if (status != CUDA_SUCCESS) {
      return status;
    }
    if (!granularity || size > std::numeric_limits<size_t>::max() - (granularity - 1)) {
      return CUDA_ERROR_INVALID_VALUE;
    }
    mapping_.size = ((size + granularity - 1) / granularity) * granularity;
    status = cuMemCreate(&allocation_.handle, mapping_.size, &properties, 0);
    if (status != CUDA_SUCCESS) {
      return status;
    }
    status = cuMemAddressReserve(&mapping_.address, mapping_.size, granularity, 0, 0);
    if (status != CUDA_SUCCESS) {
      return status;
    }
    status = cuMemMap(mapping_.address, mapping_.size, 0, allocation_.handle, 0);
    if (status != CUDA_SUCCESS) {
      return status;
    }
    mapping_.mapped = true;
    CUmemAccessDesc access[2]{};
    access[0].location = properties.location;
    access[1].location.type = CU_MEM_LOCATION_TYPE_DEVICE;
    access[1].location.id = device;
    for (auto& descriptor : access) {
      descriptor.flags = CU_MEM_ACCESS_FLAGS_PROT_READWRITE;
    }
    status = cuMemSetAccess(mapping_.address, mapping_.size, access, std::size(access));
    if (status != CUDA_SUCCESS) {
      return status;
    }
    return CUDA_SUCCESS;
  }

  void AllowDevice(CUdevice device)
  {
    CUmemAccessDesc access{};
    access.location.type = CU_MEM_LOCATION_TYPE_DEVICE;
    access.location.id = device;
    access.flags = CU_MEM_ACCESS_FLAGS_PROT_READWRITE;
    gpu::CheckCuda(cuMemSetAccess(mapping_.address, mapping_.size, &access, 1),
                   "allow pooled staging access");
  }

  void* data() const { return reinterpret_cast<void*>(mapping_.address); }

 private:
  CudaAllocation allocation_;
  CudaMapping mapping_;
};

// Whether a staged chunk holds only zeros. Nonzero data usually shows within its
// first block, so the scan costs little for chunks that are written anyway.
bool IsZero(const void* data, size_t size)
{
  const auto* bytes = static_cast<const unsigned char*>(data);
  constexpr size_t kBlock = 256;
  size_t offset = 0;
  for (; offset + kBlock <= size; offset += kBlock) {
    uint64_t any = 0;
    for (size_t word = 0; word < kBlock; word += sizeof(uint64_t)) {
      uint64_t value;
      std::memcpy(&value, bytes + offset + word, sizeof(value));
      any |= value;
    }
    if (any) {
      return false;
    }
  }
  for (; offset < size; ++offset) {
    if (bytes[offset]) {
      return false;
    }
  }
  return true;
}

// Whether [offset, offset + size) of the file is a hole: no data starts before its end.
bool IsHole(int fd, size_t offset, size_t size)
{
  const off_t data = lseek(fd, static_cast<off_t>(offset), SEEK_DATA);
  if (data < 0) {
    if (errno == ENXIO) {
      return true;
    }
    throw std::system_error(errno, std::generic_category(), "find GPU extent data");
  }
  return static_cast<size_t>(data) >= offset + size;
}

void RecordCopy(CUresult status, CUevent event, CUstream stream)
{
  if (status == CUDA_SUCCESS) status = cuEventRecord(event, stream);
  gpu::CheckCuda(status, "CUDA asynchronous copy");
}

void WaitForCopy(CUevent event)
{
  const nvtx3::scoped_range range{"PageBroker CUDA wait"};
  gpu::CheckCuda(cuEventSynchronize(event), "CUDA event synchronization");
}

}  // namespace

size_t TransferMemoryBytes(const TransferOptions& options, size_t device_count)
{
  Validate(options.buffer_count && options.chunk_bytes && options.chunk_bytes % kDirectIOAlignment == 0,
           "transfer staging requires buffers with 4 KiB-aligned capacity");
  Validate(options.buffer_count <= std::numeric_limits<size_t>::max() / options.chunk_bytes,
           "transfer staging memory size overflows");
  const size_t per_device = options.buffer_count * options.chunk_bytes;
  Validate(device_count <= std::numeric_limits<size_t>::max() / per_device,
           "total transfer staging memory size overflows");
  return per_device * device_count;
}

size_t PoolLanes(size_t slots)
{
  return std::clamp(slots / kSlotsPerLane, size_t{1}, kMaxLanes);
}

struct TransferPoolDevice::Impl {
  CUcontext context;
  CUdevice device;
  int numa_node = -1;
  TransferOptions options;
  std::vector<std::unique_ptr<TransferBuffer>> slots;
  std::vector<std::unique_ptr<CudaEvent>> events;
  std::vector<std::unique_ptr<CudaStream>> streams;

  Impl(CUcontext context, TransferOptions options) : context(context), options(options)
  {
    TransferMemoryBytes(options, 1);
    gpu::CheckCuda(cuCtxSetCurrent(context), "select pooled transfer context");
    gpu::CheckCuda(cuCtxGetDevice(&device), "get pooled transfer device");
    gpu::CheckCuda(cuDeviceGetAttribute(&numa_node, CU_DEVICE_ATTRIBUTE_HOST_NUMA_ID, device),
                   "get pooled allocation NUMA node");
    // The worker count depends on which GPUs survive setup, so reserve a
    // stream and event for the most lanes any pool can run.
    for (size_t index = 0; index < kMaxLanes; ++index) {
      auto event = std::make_unique<CudaEvent>();
      gpu::CheckCuda(cuEventCreate(&event->handle, CU_EVENT_DISABLE_TIMING | CU_EVENT_BLOCKING_SYNC),
                     "create pooled event");
      events.push_back(std::move(event));
      auto stream = std::make_unique<CudaStream>();
      gpu::CheckCuda(cuStreamCreate(&stream->handle, CU_STREAM_NON_BLOCKING), "create pooled stream");
      streams.push_back(std::move(stream));
    }
    for (size_t index = 0; index < options.buffer_count; ++index) {
      auto slot = std::make_unique<TransferBuffer>();
      gpu::CheckCuda(slot->Allocate(options.chunk_bytes), "allocate pooled staging");
      slots.push_back(std::move(slot));
    }
  }
};

TransferPoolDevice::TransferPoolDevice(CUcontext context, TransferOptions options)
    : impl_(std::make_unique<Impl>(context, options)) {}
TransferPoolDevice::~TransferPoolDevice() = default;

void TransferPoolDevice::AllowAccess(std::span<TransferPoolDevice* const> devices)
{
  gpu::CheckCuda(cuCtxSetCurrent(impl_->context), "select pooled access context");
  for (const auto* device : devices) {
    for (const auto& slot : device->impl_->slots) slot->AllowDevice(impl_->device);
  }
}

namespace {
// Owns the POSIX/NIXL lifetime for one worker. Each active file has an
// independent open description, avoiding NFS contention between workers.
// Registration and descriptors live only as long as this lane's requests.
class LaneStorage {
 public:
  LaneStorage(std::span<void* const> addresses, size_t capacity, size_t depth)
      : storage_(addresses, capacity, {}, depth), requests_(addresses.size()) {}

  void Submit(size_t slot, int source, size_t extent_size, io::Operation operation,
              size_t offset, size_t size)
  {
    const Key key{source, extent_size};
    auto found = files_.find(key);
    if (found == files_.end()) {
      const int flags = fcntl(source, F_GETFL);
      if (flags < 0) throw std::system_error(errno, std::generic_category(), "get pooled file flags");
      const auto path = "/proc/self/fd/" + std::to_string(source);
      FileDescriptor descriptor(open(path.c_str(), O_CLOEXEC | (flags & (O_ACCMODE | O_DIRECT))));
      if (descriptor.get() < 0) throw std::system_error(errno, std::generic_category(), "open pooled file");
      found = files_.emplace(key, File{std::move(descriptor), 0}).first;
      try {
        storage_.RegisterFile(found->second.descriptor.get(), extent_size);
      } catch (...) {
        files_.erase(found);
        throw;
      }
    }
    ++found->second.active;
    requests_.at(slot) = key;
    // Wait also cleans up a request when Submit throws after creating it.
    storage_.Submit(slot, found->second.descriptor.get(), operation, offset, size);
  }

  void Wait(size_t slot)
  {
    std::exception_ptr failure;
    try { storage_.Wait(slot); } catch (...) { failure = std::current_exception(); }
    const auto key = std::exchange(requests_.at(slot), std::nullopt);
    if (key) {
      auto found = files_.find(*key);
      if (!--found->second.active) {
        storage_.UnregisterFile(found->second.descriptor.get());
        files_.erase(found);
      }
    }
    if (failure) std::rethrow_exception(failure);
  }

 private:
  using Key = std::pair<int, size_t>;
  struct File { FileDescriptor descriptor; size_t active; };
  // Destroy the NIXL engine before descriptors if exceptional cleanup is needed.
  std::map<Key, File> files_;
  NixlTransferEngine storage_;
  std::vector<std::optional<Key>> requests_;
};
}  // namespace

struct TransferPool::Impl {
  struct Job {
    FileDescriptor file;
    CUcontext context;
    CUdeviceptr device;
    size_t size;
    io::Operation operation;
    const Cancellation& cancellation;
    size_t next = 0;
    size_t active = 0;
    std::exception_ptr failure;
    bool Finished() const { return (failure || next == size) && !active; }
  };
  struct Work {
    std::shared_ptr<Job> job;
    size_t slot;
    size_t offset;
    size_t size;
  };
  struct Lane {
    size_t index;
    size_t depth;
    std::unique_ptr<LaneStorage> storage;
    std::thread worker;
  };
  struct Slot { TransferBuffer* buffer; int numa_node; };

  TransferOptions options;
  std::vector<std::unique_ptr<TransferPoolDevice>> devices;
  std::map<CUcontext, TransferPoolDevice::Impl*> contexts;
  std::vector<Slot> slots;
  std::map<int, std::deque<size_t>> free;
  std::vector<std::unique_ptr<Lane>> lanes;
  std::mutex mutex;
  std::condition_variable changed;
  std::deque<std::shared_ptr<Job>> jobs;
  bool stopping = false;
  uint64_t generation = 0;

  explicit Impl(std::vector<std::unique_ptr<TransferPoolDevice>> prepared) : devices(std::move(prepared))
  {
    Validate(!devices.empty(), "transfer pool requires a device");
    options = devices.front()->impl_->options;
    std::vector<void*> addresses;
    for (const auto& device : devices) {
      auto& state = *device->impl_;
      contexts.emplace(state.context, &state);
      for (const auto& slot : state.slots) {
        free[state.numa_node].push_back(slots.size());
        slots.push_back({slot.get(), state.numa_node});
        addresses.push_back(slot->data());
      }
    }
    // Size the workers by the slots that survived setup. A skipped GPU reduces
    // the slot budget.
    const size_t count = PoolLanes(slots.size());
    for (size_t index = 0; index < count; ++index) {
      auto lane = std::make_unique<Lane>();
      lane->index = index;
      lane->depth = (slots.size() + count - 1) / count;
      lane->storage = std::make_unique<LaneStorage>(addresses, options.chunk_bytes, lane->depth);
      lanes.push_back(std::move(lane));
    }
    try {
      for (auto& lane : lanes) {
        lane->worker = std::thread([this, p = lane.get()] {
          try {
            pthread_setname_np(pthread_self(), ("pb-lane" + std::to_string(p->index)).c_str());
            Run(*p);
          } catch (...) {
            LogException("pooled transfer worker failed", std::current_exception());
            ReportFatalCleanup("pooled transfer worker could not drain");
          }
        });
      }
    } catch (...) {
      Stop();
      throw;
    }
  }

  ~Impl() { Stop(); }

  void Stop()
  {
    {
      std::lock_guard lock(mutex);
      stopping = true;
      ++generation;
    }
    changed.notify_all();
    for (auto& lane : lanes) {
      if (lane->worker.joinable()) {
        lane->worker.join();
      }
    }
  }

  std::optional<Work> Take()
  {
    std::lock_guard lock(mutex);
    // Assign the oldest unassigned bytes, without waiting for that extent's
    // last copies to drain. Idle lanes can immediately serve the next extent.
    for (const auto& job : jobs) {
      if (job->failure || job->next == job->size) {
        continue;
      }
      try {
        job->cancellation.ThrowIfCancelled();
      } catch (...) {
        job->failure = std::current_exception();
        ++generation;
        changed.notify_all();
        continue;
      }
      auto available = free.find(contexts.at(job->context)->numa_node);
      if (available == free.end() || available->second.empty()) {
        available = std::find_if(free.begin(), free.end(), [](const auto& item) { return !item.second.empty(); });
      }
      if (available == free.end()) return std::nullopt;
      const auto slot = available->second.front();
      available->second.pop_front();
      const size_t offset = job->next;
      const size_t size = std::min(options.chunk_bytes, job->size - offset);
      job->next += size;
      ++job->active;
      return Work{job, slot, offset, size};
    }
    return std::nullopt;
  }

  void Complete(const Work& work, std::exception_ptr failure = {})
  {
    std::lock_guard lock(mutex);
    auto& job = *work.job;
    if (failure && !job.failure) {
      job.failure = failure;
    }
    --job.active;
    free.at(slots[work.slot].numa_node).push_back(work.slot);
    ++generation;
    changed.notify_all();
  }

  void Copy(Lane& lane, const Work& work)
  {
    const auto& job = *work.job;
    gpu::CheckCuda(cuCtxSetCurrent(job.context), "select pooled copy context");
    const auto& device = *contexts.at(job.context);
    const auto event = device.events[lane.index]->handle;
    const auto stream = device.streams[lane.index]->handle;
    const auto host = slots[work.slot].buffer->data();
    try {
      RecordCopy(job.operation == io::Operation::Read
          ? cuMemcpyHtoDAsync(job.device + work.offset, host, work.size, stream)
          : cuMemcpyDtoHAsync(host, job.device + work.offset, work.size, stream), event, stream);
      // This wait has no deadline. A copy that never completes holds this
      // lane, and FIFO assignment can then hold every lane behind it.
      WaitForCopy(event);
    } catch (...) {
      CheckCleanup(cuStreamSynchronize(stream), "drain pooled CUDA stream");
      throw;
    }
  }

  // A hole holds zeros: clear the device range instead of reading and copying it.
  void Clear(Lane& lane, const Work& work)
  {
    const auto& job = *work.job;
    gpu::CheckCuda(cuCtxSetCurrent(job.context), "select pooled copy context");
    const auto& device = *contexts.at(job.context);
    const auto event = device.events[lane.index]->handle;
    const auto stream = device.streams[lane.index]->handle;
    try {
      RecordCopy(cuMemsetD8Async(job.device + work.offset, 0, work.size, stream), event, stream);
      WaitForCopy(event);
    } catch (...) {
      CheckCleanup(cuStreamSynchronize(stream), "drain pooled CUDA stream");
      throw;
    }
  }

  void Run(Lane& lane)
  {
    std::deque<Work> pending;
    for (;;) {
      uint64_t observed;
      {
        std::lock_guard lock(mutex);
        observed = generation;
      }
      while (pending.size() < lane.depth) {
        auto work = Take();
        if (!work) {
          break;
        }
        try {
          const auto& job = *work->job;
          if (job.operation == io::Operation::Write) {
            Copy(lane, *work);
            // Checkpoint files are created empty and sized with ftruncate, so a
            // chunk left unwritten stays a hole that reads back as zeros. Empty
            // KV and state pools then cost neither the checkpoint's writes nor
            // the restore's reads.
            if (IsZero(slots[work->slot].buffer->data(), work->size)) {
              Complete(*work);
              continue;
            }
          } else if (IsHole(job.file.get(), work->offset, work->size)) {
            Clear(lane, *work);
            Complete(*work);
            continue;
          }
          lane.storage->Submit(work->slot, job.file.get(), job.size, job.operation, work->offset, work->size);
          pending.push_back(*work);
        } catch (...) {
          const auto failure = std::current_exception();
          // Submit can leave a request behind. Drain it before reusing the
          // slot or unregistering the file.
          try { lane.storage->Wait(work->slot); } catch (...) {}
          Complete(*work, failure);
        }
      }
      if (pending.empty()) {
        std::unique_lock lock(mutex);
        if (stopping) {
          break;
        }
        // Observe changes before checking work so a completion or
        // newly queued job cannot be lost between Take and this wait.
        changed.wait(lock, [&] { return stopping || generation != observed; });
        continue;
      }
      auto work = pending.front();
      pending.pop_front();
      std::exception_ptr failure;
      try {
        lane.storage->Wait(work.slot);
        work.job->cancellation.ThrowIfCancelled();
        {
          std::lock_guard lock(mutex);
          failure = work.job->failure;
        }
        if (!failure && work.job->operation == io::Operation::Read) {
          Copy(lane, work);
        }
      } catch (...) {
        failure = std::current_exception();
      }
      Complete(work, failure);
    }
  }

  void Transfer(FileDescriptor file, CUcontext context, CUdeviceptr device, size_t size,
                CUstream stream, io::Operation operation, const Cancellation& cancellation)
  {
    cancellation.ThrowIfCancelled();
    Validate(!options.direct_io || size % kDirectIOAlignment == 0,
             "direct I/O requires a 4 KiB-aligned extent");
    Validate(contexts.contains(context), "unknown pooled transfer context");
    if (!size) {
      return;
    }
    // Establish any dependencies on the driver's stream before independent
    // lanes use their own streams. Each lane drains its copies before the job
    // returns, so the driver's later completion call cannot outlive our DMA.
    gpu::CheckCuda(cuCtxSetCurrent(context), "select pooled extent context");
    gpu::CheckCuda(cuStreamSynchronize(stream), "wait caller transfer stream");
    auto job = std::make_shared<Job>(Job{std::move(file), context, device, size, operation, cancellation, 0, 0, {}});
    std::unique_lock lock(mutex);
    jobs.push_back(job);
    ++generation;
    changed.notify_all();
    while (!job->Finished()) {
      changed.wait_for(lock, kCancellationPoll);
      if (!job->failure) {
        try {
          cancellation.ThrowIfCancelled();
        } catch (...) {
          job->failure = std::current_exception();
          ++generation;
          changed.notify_all();
        }
      }
    }
    std::erase(jobs, job);
    ++generation;
    changed.notify_all();
    if (job->failure) {
      std::rethrow_exception(job->failure);
    }
    cancellation.ThrowIfCancelled();
  }
};

TransferPool::TransferPool(std::vector<std::unique_ptr<TransferPoolDevice>> devices)
    : impl_(std::make_unique<Impl>(std::move(devices))) {}
TransferPool::~TransferPool() = default;

void TransferPool::Restore(int fd, CUcontext context, CUdeviceptr device, size_t size,
                           CUstream stream, const Cancellation& cancellation)
{
  const nvtx3::scoped_range range{"PageBroker pooled extent transfer"};
  impl_->Transfer(FileDescriptor::Duplicate(fd), context, device, size, stream, io::Operation::Read, cancellation);
}

void TransferPool::Checkpoint(int fd, CUcontext context, CUdeviceptr device, size_t size,
                              CUstream stream, const Cancellation& cancellation)
{
  const nvtx3::scoped_range range{"PageBroker pooled extent transfer"};
  impl_->Transfer(FileDescriptor::Duplicate(fd), context, device, size, stream,
                  io::Operation::Write, cancellation);
  const nvtx3::scoped_range sync{"PageBroker file sync"};
  if (fsync(fd)) {
    throw std::system_error(errno, std::generic_category(), "sync pooled GPU extent");
  }
  cancellation.ThrowIfCancelled();
}

}  // namespace snapshot::pagebroker::posix
