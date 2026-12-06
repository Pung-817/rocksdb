//  Copyright (c) Meta Platforms, Inc. and affiliates.
//  This source code is licensed under both the GPLv2 (found in the
//  COPYING file in the root directory) and Apache 2.0 License
//  (found in the LICENSE.Apache file in the root directory).

#pragma once

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <mutex>

#ifdef OS_LINUX
#include <pthread.h>
#endif

#include "rocksdb/rocksdb_namespace.h"

namespace ROCKSDB_NAMESPACE {

// Process-local controls for the read-only concurrency study. Configure before
// opening the DB, then leave the controls immutable until all readers drain.
class BlobScanStudy {
 public:
  enum Stage : size_t {
    kCoordinatorQueue,
    kCoordinatorSubmit,
    kCoordinatorRun,
    kWorkerQueue,
    kWorkerSubmit,
    kWorkerRun,
    kCallerRun,
    kPoolSubmitLock,
    kBlobRead,
    kSstRead,
    kIoBudgetWait,
    kStages
  };

  struct Timing {
    std::atomic<uint64_t> count{0};
    std::atomic<uint64_t> ns{0};
    std::atomic<uint64_t> maximum{0};
  };

  static BlobScanStudy& Get() {
    static BlobScanStudy study;
    return study;
  }

  static uint64_t Now() {
    return std::chrono::duration_cast<std::chrono::nanoseconds>(
               std::chrono::steady_clock::now().time_since_epoch())
        .count();
  }

  static void NameThread(const char* name) {
#ifdef OS_LINUX
    thread_local const int named = pthread_setname_np(pthread_self(), name);
    (void)named;
#else
    (void)name;
#endif
  }

  uint64_t Sample(Stage stage) const {
    if (!profile) {
      return 0;
    }
    thread_local std::array<uint64_t, kStages> samples{};
    // Use the same sample for the queue and the service time of a job.
    const uint64_t mask = stage <= kCoordinatorRun ? 7 : 63;
    return (++samples[stage] & mask) == 1 ? Now() : 0;
  }

  void Record(Stage stage, uint64_t start) {
    if (start != 0) {
      const uint64_t elapsed = Now() - start;
      auto& timing = timings[stage];
      timing.count.fetch_add(1, std::memory_order_relaxed);
      timing.ns.fetch_add(elapsed, std::memory_order_relaxed);
      Raise(timing.maximum, elapsed);
    }
  }

  bool Reserve(size_t bytes) {
    if (!profile && buffer_limit == 0) {
      return true;
    }
    size_t before = buffers.load(std::memory_order_relaxed);
    do {
      if (buffer_limit != 0 && bytes > buffer_limit - before) {
        blocked_buffers.fetch_add(1, std::memory_order_relaxed);
        return false;
      }
    } while (!buffers.compare_exchange_weak(before, before + bytes,
                                            std::memory_order_relaxed));
    Raise(peak_buffers, before + bytes);
    return true;
  }

  void Release(size_t bytes) {
    if (profile || buffer_limit != 0) {
      buffers.fetch_sub(bytes, std::memory_order_relaxed);
    }
  }

  void EnterRead() {
    if (!track_reads) {
      return;
    }
    size_t count;
    if (io_limit == 0) {
      count = inflight.fetch_add(1, std::memory_order_relaxed) + 1;
    } else if (!TryEnterRead(&count)) {
      const auto start = Sample(kIoBudgetWait);
      std::unique_lock<std::mutex> lock(io_mutex);
      ++io_waiters;
      io_ready.wait(lock, [&] { return TryEnterRead(&count); });
      --io_waiters;
      Record(kIoBudgetWait, start);
    }
    Raise(peak_inflight, count);
  }

  void LeaveRead() {
    if (track_reads) {
      inflight.fetch_sub(1);
      if (io_limit != 0 && io_waiters.load() != 0) {
        // Each completion makes one permit available. Wake just one waiter
        // even if the previous woken thread has not consumed its permit yet.
        std::lock_guard<std::mutex> lock(io_mutex);
        io_ready.notify_one();
      }
    }
  }

  bool profile = false;
  bool track_reads = false;
  bool progressive_window = true;
  bool scan_coalesce = true;
  size_t io_limit = 0;
  size_t buffer_limit = 0;
  int coordinators = 2;
  int workers = 4;

  std::array<Timing, kStages> timings{};
  std::atomic<size_t> buffers{0};
  std::atomic<size_t> peak_buffers{0};
  std::atomic<size_t> blocked_buffers{0};
  std::atomic<size_t> inflight{0};
  std::atomic<size_t> peak_inflight{0};

 private:
  template <typename T>
  static void Raise(std::atomic<T>& maximum, T value) {
    auto old = maximum.load(std::memory_order_relaxed);
    while (old < value && !maximum.compare_exchange_weak(
                              old, value, std::memory_order_relaxed)) {
    }
  }

  bool TryEnterRead(size_t* count) {
    size_t before = inflight.load();
    do {
      if (before == io_limit) {
        return false;
      }
    } while (!inflight.compare_exchange_weak(before, before + 1));
    *count = before + 1;
    return true;
  }

  std::mutex io_mutex;
  std::condition_variable io_ready;
  std::atomic<size_t> io_waiters{0};
};

class BlobScanStudyRead {
 public:
  explicit BlobScanStudyRead(bool blob)
      : stage_(blob ? BlobScanStudy::kBlobRead : BlobScanStudy::kSstRead) {
    auto& study = BlobScanStudy::Get();
    study.EnterRead();
    start_ = study.Sample(stage_);
  }

  ~BlobScanStudyRead() {
    auto& study = BlobScanStudy::Get();
    study.LeaveRead();
    study.Record(stage_, start_);
  }

 private:
  BlobScanStudy::Stage stage_;
  uint64_t start_;
};

}  // namespace ROCKSDB_NAMESPACE
