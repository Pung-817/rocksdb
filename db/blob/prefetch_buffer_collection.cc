//  Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.
//  This source code is licensed under both the GPLv2 (found in the
//  COPYING file in the root directory) and Apache 2.0 License
//  (found in the LICENSE.Apache file in the root directory).

#include "db/blob/prefetch_buffer_collection.h"

namespace ROCKSDB_NAMESPACE {

FilePrefetchBuffer* PrefetchBufferCollection::GetOrCreatePrefetchBuffer(
    uint64_t file_number) {
  auto it = prefetch_buffers_.find(file_number);
  if (it != prefetch_buffers_.end()) {
    return it->second.get();
  }
  if (prefetch_buffers_.size() >= max_files_) {
    return nullptr;
  }
  ReadaheadParams params;
  params.initial_readahead_size = readahead_size_;
  params.max_readahead_size = readahead_size_;
  auto buffer = std::make_unique<FilePrefetchBuffer>(params);
  if (bounded_) {
    buffer->SetBoundedCompactionBuffer();
  }
  auto* result = buffer.get();
  prefetch_buffers_.emplace(file_number, std::move(buffer));
  return result;
}

uint64_t PrefetchBufferCollection::AllocatedBytes() const {
  uint64_t bytes = 0;
  for (const auto& item : prefetch_buffers_) {
    bytes += item.second->CompactionBufferCapacity();
  }
  return bytes;
}

}  // namespace ROCKSDB_NAMESPACE
