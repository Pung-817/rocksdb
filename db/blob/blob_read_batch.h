//  Copyright (c) Meta Platforms, Inc. and affiliates.
//  This source code is licensed under both the GPLv2 (found in the
//  COPYING file in the root directory) and Apache 2.0 License
//  (found in the LICENSE.Apache file in the root directory).

#pragma once

#include <functional>
#include <memory>

#include "db/blob/blob_index.h"
#include "db/blob/blob_log_format.h"

namespace ROCKSDB_NAMESPACE {

inline constexpr size_t kBlobReadBatchSize = 32;
inline constexpr size_t kBlobReadBatchBytes = 1024 * 1024;
inline constexpr size_t kBlobReadBatchCacheBytes = 2 * kBlobReadBatchBytes;

struct BlobBatchRead {
  BlobBatchRead() = default;
  BlobBatchRead(BlobBatchRead&&) = default;
  BlobBatchRead& operator=(BlobBatchRead&&) = default;
  ~BlobBatchRead() { status.PermitUncheckedError(); }

  // The caller owns the key until all reads have completed.
  Slice key;
  BlobIndex index;
  Status status;
  PinnableSlice cached;
  // Keep the read window alive until the caller needs to decode this Value.
  std::shared_ptr<void> storage;
  Slice payload;
  uint64_t bytes_read = 0;
  bool read_on_demand = false;

  uint64_t RecordSize() const {
    return index.size() +
           BlobLogRecord::CalculateAdjustmentForRecordHeader(key.size());
  }
};

// Shares a small pool across scan and compaction. Callers also execute work
// inline when the pool has no available worker.
void RunBlobReads(size_t count, const std::function<void(size_t)>& read);

}  // namespace ROCKSDB_NAMESPACE
