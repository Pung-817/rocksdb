// Copyright (c) Meta Platforms, Inc. and affiliates.
// This source code is licensed under both the GPLv2 (found in the
// COPYING file in the root directory) and Apache 2.0 License
// (found in the LICENSE.Apache file in the root directory).

#pragma once

#include <atomic>
#include <condition_variable>
#include <limits>
#include <memory>
#include <mutex>
#include <unordered_map>
#include <vector>

#include "db/blob/blob_read_batch.h"
#include "db/blob/blob_scan_study.h"
#include "db/blob/prefetch_buffer_collection.h"
#include "db/version_set.h"
#include "monitoring/iostats_context_imp.h"
#include "monitoring/perf_context_imp.h"
#include "rocksdb/perf_context.h"
#include "rocksdb/threadpool.h"

namespace ROCKSDB_NAMESPACE {

// The owner pins Version and keeps requests and key slices alive until Wait or
// Cancel. BlobSource owns grouping, caching, validation and physical reads.
class BatchBlobReader {
 public:
  static constexpr size_t kMaxEntries = 256;
  static constexpr size_t kMaxScanEntries = 4096;
  static constexpr size_t kChunkBytes = 4 * 1024 * 1024;
  static constexpr size_t kAdmissionBytes =
      kChunkBytes - kBlobReadBatchCacheBytes;
  // Two alignment edges, request bookkeeping, and the key/container storage.
  static constexpr size_t kEntryOverhead = 2 * 4096 + 512;

  BatchBlobReader(const Version* version, const ReadOptions& options,
                  PrefetchBufferCollection* prefetch = nullptr)
      : version_(version), options_(options), prefetch_(prefetch) {}
  BatchBlobReader(const BatchBlobReader&) = delete;
  BatchBlobReader& operator=(const BatchBlobReader&) = delete;
  ~BatchBlobReader() { Cancel(); }

  // Returns a saturating reservation for the speculative buffers. The native
  // demand path handles a record that cannot fit, including its
  // materialization.
  static size_t Charge(Slice key, uint64_t bytes) {
    if (bytes > kAdmissionBytes / 2 || key.size() > kAdmissionBytes / 2) {
      return std::numeric_limits<size_t>::max();
    }
    return kEntryOverhead + 2 * static_cast<size_t>(bytes) + 2 * key.size();
  }

  void Read(std::vector<BlobBatchRead*> requests) {
    if (!requests.empty()) {
      // v9.1.1 POSIX MultiRead and SST ReadAsync share the calling thread's
      // ring. Even a blocking Blob batch needs its own coordinator so that
      // MultiRead cannot consume completions owned by a live SST prefetch.
      Submit(std::move(requests));
      Wait();
    }
  }

  void Submit(std::vector<BlobBatchRead*> requests) {
    assert(!requests.empty());
    {
      std::lock_guard<std::mutex> lock(mutex_);
      assert(!pending_);
      cancelled_.store(false, std::memory_order_relaxed);
      pending_ = true;
    }
    const auto level = GetPerfLevel();
    Coordinators()->SubmitJob([this, requests = std::move(requests), level] {
      Run(requests, level);
    });
  }

  void Wait() {
    std::unique_lock<std::mutex> lock(mutex_);
    ready_.wait(lock, [this] { return !pending_; });
    IOSTATS_ADD(bytes_read, completed_bytes_);
    PERF_COUNTER_ADD(blob_read_count, completed_reads_);
    PERF_COUNTER_ADD(blob_read_byte, completed_blob_bytes_);
    PERF_COUNTER_ADD(blob_cache_hit_count, completed_cache_hits_);
    completed_bytes_ = 0;
    completed_reads_ = 0;
    completed_blob_bytes_ = 0;
    completed_cache_hits_ = 0;
  }

  void Cancel() {
    cancelled_.store(true, std::memory_order_relaxed);
    Wait();
  }

  Status Finish(BlobBatchRead* request, PinnableSlice* value) const {
    return version_->FinishBlobRead(options_, request, value);
  }

  static ThreadPool* Coordinators() {
    // Separate from the workers in RunBlobReads, which a coordinator may wait
    // on. Reuse threads across iterators, including their FS thread-locals.
    static const auto join = [](ThreadPool* pool) {
      pool->WaitForJobsAndJoinAllThreads();
      delete pool;
    };
    static const std::unique_ptr<ThreadPool, decltype(join)> pool(
        NewThreadPool(BlobScanStudy::Get().coordinators), join);
    return pool.get();
  }

 private:
  void ReadPrefetched(const std::vector<BlobBatchRead*>& requests) {
    struct FileReads {
      FilePrefetchBuffer* buffer;
      std::vector<BlobBatchRead*> reads;
    };
    std::vector<FileReads> groups;
    std::unordered_map<uint64_t, size_t> files;
    for (auto* request : requests) {
      const uint64_t number = request->index.file_number();
      const auto [where, inserted] = files.emplace(number, groups.size());
      if (inserted) {
        groups.push_back({prefetch_->GetOrCreatePrefetchBuffer(number), {}});
      }
      groups[where->second].reads.push_back(request);
    }
    // One owner per file per submission. The next submission cannot start
    // until Wait() completes, so these buffers can outlive every logical batch.
    RunBlobReads(
        groups.size(),
        [&](size_t i) {
          auto& group = groups[i];
          for (auto* request : group.reads) {
            if (cancelled_.load(std::memory_order_relaxed)) {
              return;
            }
            request->status = version_->GetBlob(
                options_, request->key, request->index, group.buffer,
                &request->cached, &request->bytes_read);
          }
        },
        /*first_in_order=*/true, /*worker_loop=*/true);
  }

  void Run(const std::vector<BlobBatchRead*>& requests, PerfLevel level) {
    const auto previous = GetPerfLevel();
    SetPerfLevel(level);
    auto* perf = get_perf_context();
    const auto bytes_before = IOSTATS(bytes_read);
    const auto reads_before = perf->blob_read_count;
    const auto blob_bytes_before = perf->blob_read_byte;
    const auto hits_before = perf->blob_cache_hit_count;
    if (!cancelled_.load(std::memory_order_relaxed)) {
      if (prefetch_) {
        ReadPrefetched(requests);
      } else {
        version_->ReadBlobBatch(options_, requests, &cancelled_);
      }
    }
    SetPerfLevel(previous);
    std::lock_guard<std::mutex> lock(mutex_);
    completed_bytes_ = IOSTATS(bytes_read) - bytes_before;
    completed_reads_ = perf->blob_read_count - reads_before;
    completed_blob_bytes_ = perf->blob_read_byte - blob_bytes_before;
    completed_cache_hits_ = perf->blob_cache_hit_count - hits_before;
    pending_ = false;
    ready_.notify_all();
  }

  const Version* const version_;
  const ReadOptions options_;
  PrefetchBufferCollection* const prefetch_;
  std::mutex mutex_;
  std::condition_variable ready_;
  std::atomic<bool> cancelled_{false};
  uint64_t completed_bytes_ = 0;
  uint64_t completed_reads_ = 0;
  uint64_t completed_blob_bytes_ = 0;
  uint64_t completed_cache_hits_ = 0;
  bool pending_ = false;
};

}  // namespace ROCKSDB_NAMESPACE
