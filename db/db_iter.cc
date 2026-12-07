//  Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.
//  This source code is licensed under both the GPLv2 (found in the
//  COPYING file in the root directory) and Apache 2.0 License
//  (found in the LICENSE.Apache file in the root directory).
//
// Copyright (c) 2011 The LevelDB Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license that can be
// found in the LICENSE file. See the AUTHORS file for names of contributors.

#include "db/db_iter.h"

#include <deque>
#include <iostream>
#include <limits>
#include <string>

#include "db/blob/batch_blob_reader.h"
#include "db/blob/blob_file_reader.h"
#include "db/dbformat.h"
#include "db/merge_context.h"
#include "db/merge_helper.h"
#include "db/pinned_iterators_manager.h"
#include "db/wide/wide_column_serialization.h"
#include "db/wide/wide_columns_helper.h"
#include "file/filename.h"
#include "logging/logging.h"
#include "memory/arena.h"
#include "monitoring/perf_context_imp.h"
#include "rocksdb/env.h"
#include "rocksdb/iterator.h"
#include "rocksdb/merge_operator.h"
#include "rocksdb/options.h"
#include "rocksdb/system_clock.h"
#include "table/internal_iterator.h"
#include "table/iterator_wrapper.h"
#include "trace_replay/trace_replay.h"
#include "util/compression.h"
#include "util/mutexlock.h"
#include "util/string_util.h"
#include "util/user_comparator_wrapper.h"

namespace ROCKSDB_NAMESPACE {

struct DBIter::BlobScanBatch {
  struct Entry {
    std::string key;
    std::string inline_value;
    BlobBatchRead blob;
    uint64_t write_time = 0;
    bool is_blob = false;
  };

  struct Slot : Entry {
    BlobScanBatch* owner = nullptr;
    std::atomic<bool> ready{false};
  };

  struct Submission {
    explicit Submission(BlobScanBatch* batch) : owner(batch) {}
    ~Submission() {
      // Release buffers before returning their reservation to the producer.
      slots.clear();
      owner->reserved.fetch_sub(charge, std::memory_order_relaxed);
      BlobScanStudy::Get().Release(charge);
    }
    BlobScanBatch* const owner;
    size_t charge = 0;
    std::deque<Slot> slots;
  };

  enum class Resume { kAdvance, kCurrent, kBudget, kEnd };

  BlobScanBatch(const Version* input_version, const ReadOptions& read_options)
      : reader(input_version, read_options),
        version(input_version),
        options(read_options),
        mode(read_options.blob_scan_batch_mode),
        capacity(std::clamp<size_t>(read_options.blob_scan_batch_entries, 1,
                                    BatchBlobReader::kMaxScanEntries)),
        budget(read_options.blob_scan_buffer_bytes),
        use_decode_buffers(mode == ReadOptions::BlobScanBatchMode::kSliding &&
                           !input_version->HasBlobCache() &&
                           read_options.blob_scan_decode !=
                               ReadOptions::BlobScanDecode::kAllocate),
        decode_limit(use_decode_buffers
                         ? std::min<size_t>(budget / 16, 256 * 1024)
                         : 0) {
    ResetWindow();
  }

  ~BlobScanBatch() {
    BlobScanStudy::Get().Release(decode_capacity);
  }

  void ResetWindow() {
    delivered = 0;
    window = mode == ReadOptions::BlobScanBatchMode::kFixed ||
                     !BlobScanStudy::Get().progressive_window
                 ? window_limit
                 : std::min<size_t>(4, window_limit);
  }

  bool IsShortUnboundedScan() const {
    return !options.iterate_upper_bound && delivered < 128 &&
           BlobScanStudy::Get().progressive_window;
  }

  void SelectPath() {
    if (!options.blob_scan_hybrid ||
        mode != ReadOptions::BlobScanBatchMode::kSliding || participating) {
      return;
    }
    const size_t active_scans = version->EnterBlobScan();
    participating = true;
    use_batch = active_scans <= 8;
    window_limit =
        active_scans <= 4 ? capacity : std::min<size_t>(capacity, 192);
    ResetWindow();
  }

  void LeaveScan() {
    if (participating) {
      version->LeaveBlobScan();
      participating = false;
    }
  }

  void GrowSlidingWindow() {
    // Require actual consumption before advancing past the short-scan window.
    const size_t limit = IsShortUnboundedScan()
                             ? std::min<size_t>(32, window_limit)
                             : window_limit;
    window = std::min(limit, 2 * window);
  }

  static void Complete(void* arg) {
    auto& slot = *static_cast<Slot*>(arg);
    if (slot.ready.load(std::memory_order_relaxed)) {
      return;
    }
    auto& batch = *slot.owner;
    if (batch.use_decode_buffers && batch.options.blob_scan_decode ==
                                        ReadOptions::BlobScanDecode::kWorker) {
      batch.Decode(slot.blob, true);
    }
    slot.ready.store(true);
    // The consumer publishes its wait target before rechecking readiness.
    if (batch.waiting.load() == &slot) {
      std::lock_guard<std::mutex> lock(batch.mutex);
      batch.ready.notify_one();
    }
  }

  Slice Decode(BlobBatchRead& blob, bool worker) {
    if (!blob.status.ok() || !blob.storage) {
      return {};
    }
    if (blob.index.compression() == kNoCompression) {
      return blob.payload;
    }
#ifdef SNAPPY
    if (blob.index.compression() == kSnappyCompression) {
      size_t len = 0;
      const Slice encoded = blob.payload;
      if (!snappy::GetUncompressedLength(encoded.data(), encoded.size(),
                                         &len)) {
        blob.status = Status::Corruption("Unable to uncompress blob");
        return {};
      }
      const size_t limit =
          worker ? std::min(decode_limit, 4 * encoded.size()) : decode_limit;
      if (len <= limit && len > 0) {
        char* dest;
        if (worker) {
          blob.decoded.reset(new char[len]);
          dest = blob.decoded.get();
        } else {
          if (decode_capacity < len) {
            const size_t new_capacity =
                std::min(decode_limit, std::max(len, 2 * decode_capacity));
            auto& study = BlobScanStudy::Get();
            if (!study.Reserve(new_capacity)) {
              return {};
            }
            decode_buffer.reset(new char[new_capacity]);
            study.Release(decode_capacity);
            decode_capacity = new_capacity;
          }
          dest = decode_buffer.get();
        }
        if (!snappy::RawUncompress(encoded.data(), encoded.size(), dest)) {
          blob.status = Status::Corruption("Unable to uncompress blob");
          return {};
        }
        if (worker) {
          blob.decoded_size = len;
        }
        return Slice(dest, len);
      }
    }
#else
    (void)worker;
#endif
    return {};
  }

  void Submit(std::shared_ptr<Submission> submission,
              std::vector<BlobBatchRead*> reads) {
    const auto level = GetPerfLevel();
    {
      std::lock_guard<std::mutex> lock(mutex);
      ++active;
    }
    auto& study = BlobScanStudy::Get();
    const auto queued_at = study.Sample(BlobScanStudy::kCoordinatorQueue);
    BatchBlobReader::Coordinators()->SubmitJob(
        [this, submission = std::move(submission), reads = std::move(reads),
         level, queued_at]() mutable {
          auto& telemetry = BlobScanStudy::Get();
          if (telemetry.profile) {
            BlobScanStudy::NameThread("blob-coord");
          }
          telemetry.Record(BlobScanStudy::kCoordinatorQueue, queued_at);
          const auto running_at = queued_at ? BlobScanStudy::Now() : 0;
          const auto previous = GetPerfLevel();
          SetPerfLevel(level);
          version->ReadBlobBatch(options, reads, &cancelled);
          SetPerfLevel(previous);
          telemetry.Record(BlobScanStudy::kCoordinatorRun, running_at);
          submission.reset();
          std::lock_guard<std::mutex> lock(mutex);
          if (--active == 0) {
            drained.notify_one();
          }
        });
    study.Record(BlobScanStudy::kCoordinatorSubmit, queued_at);
  }

  void Wait(Slot& slot, SystemClock* clock) {
    if (slot.ready.load(std::memory_order_acquire)) {
      return;
    }
    const uint64_t start =
        options.measure_blob_scan_wait ? clock->NowNanos() : 0;
    std::unique_lock<std::mutex> lock(mutex);
    waiting.store(&slot);
    ready.wait(lock, [&] { return slot.ready.load(); });
    waiting.store(nullptr);
    if (options.measure_blob_scan_wait) {
      ++value_waits;
      value_wait_ns += clock->NowNanos() - start;
    }
  }

  void Drain() {
    std::unique_lock<std::mutex> lock(mutex);
    cancelled.store(true, std::memory_order_relaxed);
    drained.wait(lock, [this] { return active == 0; });
    cancelled.store(false, std::memory_order_relaxed);
  }

  void RecordBoundaryWait(uint64_t elapsed) {
    ++boundary_waits;
    boundary_wait_ns += elapsed;
    boundary_wait_max_ns = std::max(boundary_wait_max_ns, elapsed);
  }

  BatchBlobReader reader;
  const Version* const version;
  const ReadOptions options;
  const ReadOptions::BlobScanBatchMode mode;
  const size_t capacity;
  size_t window_limit = capacity;
  size_t delivered = 0;
  bool participating = false;
  bool use_batch = true;
  const size_t budget;
  const bool use_decode_buffers;
  const size_t decode_limit;
  std::unique_ptr<char[]> decode_buffer;
  size_t decode_capacity = 0;
  size_t window = 0;
  std::deque<Entry> entries;
  std::deque<Entry> pending;
  Resume resume = Resume::kAdvance;
  Status end_status;
  std::mutex mutex;
  std::condition_variable ready;
  std::condition_variable drained;
  std::atomic<bool> cancelled{false};
  std::atomic<size_t> reserved{0};
  std::atomic<Slot*> waiting{nullptr};
  size_t active = 0;
  std::deque<std::shared_ptr<Submission>> submissions;
  size_t head = 0;
  size_t queued = 0;
  size_t peak_queued = 0;
  size_t peak_reserved = 0;
  size_t resume_charge = 0;
  uint64_t boundary_waits = 0;
  uint64_t boundary_wait_ns = 0;
  uint64_t boundary_wait_max_ns = 0;
  uint64_t value_waits = 0;
  uint64_t value_wait_ns = 0;
};

DBIter::DBIter(Env* _env, const ReadOptions& read_options,
               const ImmutableOptions& ioptions,
               const MutableCFOptions& mutable_cf_options,
               const Comparator* cmp, InternalIterator* iter,
               const Version* version, SequenceNumber s, bool arena_mode,
               uint64_t max_sequential_skip_in_iterations,
               ReadCallback* read_callback, ColumnFamilyHandleImpl* cfh,
               bool expose_blob_index)
    : prefix_extractor_(mutable_cf_options.prefix_extractor.get()),
      env_(_env),
      clock_(ioptions.clock),
      logger_(ioptions.logger),
      user_comparator_(cmp),
      merge_operator_(ioptions.merge_operator.get()),
      iter_(iter),
      version_(version),
      read_callback_(read_callback),
      sequence_(s),
      statistics_(ioptions.stats),
      max_skip_(max_sequential_skip_in_iterations),
      max_skippable_internal_keys_(read_options.max_skippable_internal_keys),
      num_internal_keys_skipped_(0),
      iterate_lower_bound_(read_options.iterate_lower_bound),
      iterate_upper_bound_(read_options.iterate_upper_bound),
      direction_(kForward),
      valid_(false),
      current_entry_is_merged_(false),
      is_key_seqnum_zero_(false),
      prefix_same_as_start_(mutable_cf_options.prefix_extractor
                                ? read_options.prefix_same_as_start
                                : false),
      pin_thru_lifetime_(read_options.pin_data),
      expect_total_order_inner_iter_(prefix_extractor_ == nullptr ||
                                     read_options.total_order_seek ||
                                     read_options.auto_prefix_mode),
      read_tier_(read_options.read_tier),
      fill_cache_(read_options.fill_cache),
      verify_checksums_(read_options.verify_checksums),
      expose_blob_index_(expose_blob_index),
      is_blob_(false),
      arena_mode_(arena_mode),
      io_activity_(read_options.io_activity),
      cfh_(cfh),
      timestamp_ub_(read_options.timestamp),
      timestamp_lb_(read_options.iter_start_ts),
      timestamp_size_(timestamp_ub_ ? timestamp_ub_->size() : 0) {
  if (read_options.adaptive_blob_scan && version_ &&
      !version_->storage_info()->GetBlobFiles().empty() && !expose_blob_index &&
      !read_options.tailing && !read_options.pin_data &&
      read_options.read_tier == kReadAllTier && !merge_operator_ &&
      read_options.deadline.count() == 0 && read_options.io_timeout.count() == 0 &&
      !read_options.timestamp && !read_options.iter_start_ts &&
      !read_callback && !read_options.table_filter &&
      read_options.max_skippable_internal_keys == 0) {
    blob_scan_ = std::make_unique<BlobScanBatch>(version, read_options);
  }
  RecordTick(statistics_, NO_ITERATOR_CREATED);
  if (pin_thru_lifetime_) {
    pinned_iters_mgr_.StartPinning();
  }
  if (iter_.iter()) {
    iter_.iter()->SetPinnedItersMgr(&pinned_iters_mgr_);
  }
  status_.PermitUncheckedError();
  assert(timestamp_size_ ==
         user_comparator_.user_comparator()->timestamp_size());
}

DBIter::~DBIter() {
  ResetBlobScan();
  ThreadStatus::OperationType cur_op_type =
      ThreadStatusUtil::GetThreadOperation();
  ThreadStatusUtil::SetThreadOperation(ThreadStatus::OperationType::OP_UNKNOWN);
  // Release pinned data if any
  if (pinned_iters_mgr_.PinningEnabled()) {
    pinned_iters_mgr_.ReleasePinnedData();
  }
  RecordTick(statistics_, NO_ITERATOR_DELETED);
  ResetInternalKeysSkippedCounter();
  local_stats_.BumpGlobalStatistics(statistics_);
  iter_.DeleteIter(arena_mode_);
  ThreadStatusUtil::SetThreadOperation(cur_op_type);
}

Status DBIter::GetProperty(std::string prop_name, std::string* prop) {
  if (prop == nullptr) {
    return Status::InvalidArgument("prop is nullptr");
  }
  if (prop_name == "rocksdb.iterator.super-version-number") {
    // First try to pass the value returned from inner iterator.
    return iter_.iter()->GetProperty(prop_name, prop);
  } else if (prop_name == "rocksdb.iterator.is-key-pinned") {
    if (valid_) {
      *prop = (pin_thru_lifetime_ && saved_key_.IsKeyPinned()) ? "1" : "0";
    } else {
      *prop = "Iterator is not valid.";
    }
    return Status::OK();
  } else if (prop_name == "rocksdb.iterator.internal-key") {
    *prop = (blob_scan_key_.data() ? blob_scan_key_ : saved_key_.GetUserKey())
                .ToString();
    return Status::OK();
  } else if (prop_name == "rocksdb.iterator.write-time") {
    PutFixed64(prop, saved_write_unix_time_);
    return Status::OK();
  } else if (prop_name == "rocksdb.iterator.blob-scan-path") {
    *prop = blob_scan_ && blob_scan_->use_batch && blob_scan_->peak_queued > 0
                ? "sliding"
                : "native";
    return Status::OK();
  } else if (prop_name == "rocksdb.iterator.blob-scan-stats" && blob_scan_) {
    const auto& batch = *blob_scan_;
    prop->clear();
    for (uint64_t n :
         {batch.boundary_waits, batch.boundary_wait_ns,
          batch.boundary_wait_max_ns, batch.value_waits, batch.value_wait_ns,
          uint64_t{batch.peak_queued}, uint64_t{batch.peak_reserved}}) {
      PutFixed64(prop, n);
    }
    return Status::OK();
  }
  return Status::InvalidArgument("Unidentified property.");
}

bool DBIter::ParseKey(ParsedInternalKey* ikey) {
  Status s = ParseInternalKey(iter_.key(), ikey, false /* log_err_key */);
  if (!s.ok()) {
    status_ = Status::Corruption("In DBIter: ", s.getState());
    valid_ = false;
    ROCKS_LOG_ERROR(logger_, "In DBIter: %s", status_.getState());
    return false;
  } else {
    return true;
  }
}

void DBIter::Next() {
  assert(valid_);
  assert(status_.ok());

  PERF_COUNTER_ADD(iter_next_count, 1);
  PERF_CPU_TIMER_GUARD(iter_next_cpu_nanos, clock_);
  const bool batch_candidate =
      blob_scan_ &&
      (has_blob_scan_output_ ||
       (is_blob_ && direction_ == kForward && !current_entry_is_merged_));
  if (batch_candidate) {
    blob_scan_->SelectPath();
  }
  ReleaseTempPinnedData();
  ResetBlobValue();
  ResetValueAndColumns();
  local_stats_.skip_count_ += num_internal_keys_skipped_;
  local_stats_.skip_count_--;
  num_internal_keys_skipped_ = 0;

  if (batch_candidate && blob_scan_->use_batch) {
    if (blob_scan_->mode == ReadOptions::BlobScanBatchMode::kSliding) {
      NextSlidingBlobScan();
    } else {
      NextBlobScan();
    }
  } else {
    AdvanceToNextEntry();
  }
  if (!valid_ && blob_scan_) {
    blob_scan_->LeaveScan();
  }

  local_stats_.next_count_++;
  if (statistics_ != nullptr && valid_) {
    local_stats_.next_found_count_++;
    local_stats_.bytes_read_ += key().size() + value().size();
  }
}

bool DBIter::FindNextEntryForPrefix(bool skip_current) {
  ClearSavedValue();
  if (prefix_same_as_start_) {
    const Slice prefix = prefix_.GetUserKey();
    return FindNextUserEntry(skip_current, &prefix);
  }
  return FindNextUserEntry(skip_current, nullptr);
}

void DBIter::AdvanceToNextEntry() {
  bool ok = true;
  if (direction_ == kReverse) {
    is_key_seqnum_zero_ = false;
    ok = ReverseToForward();
  } else if (!current_entry_is_merged_) {
    assert(iter_.Valid());
    iter_.Next();
    PERF_COUNTER_ADD(internal_key_skipped_count, 1);
  }
  if (ok && iter_.Valid()) {
    FindNextEntryForPrefix(/*skip_current=*/true);
  } else {
    is_key_seqnum_zero_ = false;
    valid_ = false;
  }
}

void DBIter::ResetBlobScan() {
  if (blob_scan_) {
    auto& batch = *blob_scan_;
    batch.reader.Cancel();
    batch.Drain();
    uint64_t abandoned = 0;
    auto count = [&abandoned](const auto& entries, bool skip_first) {
      for (const auto& entry : entries) {
        if (!skip_first && entry.is_blob && entry.blob.storage) {
          abandoned += entry.blob.bytes_read;
        }
        skip_first = false;
      }
    };
    count(batch.entries, has_blob_scan_output_);
    count(batch.pending, false);
    size_t first = batch.head + (has_blob_scan_output_ ? 1 : 0);
    for (const auto& submission : batch.submissions) {
      for (size_t i = first; i < submission->slots.size(); ++i) {
        const auto& slot = submission->slots[i];
        if (slot.blob.storage) {
          abandoned += slot.blob.bytes_read;
        }
      }
      first = 0;
    }
    RecordTick(statistics_, BLOB_DB_BATCH_ABANDONED_BYTES, abandoned);
    batch.entries.clear();
    batch.pending.clear();
    batch.submissions.clear();
    batch.head = batch.queued = 0;
    batch.end_status.PermitUncheckedError();
    batch.end_status = Status::OK();
    batch.resume = BlobScanBatch::Resume::kAdvance;
    blob_scan_key_ = Slice(nullptr, 0);
    batch.LeaveScan();
    batch.window_limit = batch.capacity;
    batch.use_batch = true;
    batch.peak_queued = 0;
    batch.ResetWindow();
    has_blob_scan_output_ = false;
  }
}

void DBIter::FillBlobScanBatch(bool background) {
  auto& batch = *blob_scan_;
  auto& entries = background ? batch.pending : batch.entries;
  assert(entries.empty());
  batch.resume = BlobScanBatch::Resume::kAdvance;
  collecting_blob_scan_ = true;
  std::vector<BlobBatchRead*> reads;
  reads.reserve(batch.window);
  const size_t per_batch_budget = batch.budget / 2;
  const size_t admission = per_batch_budget > kBlobReadBatchCacheBytes
                               ? per_batch_budget - kBlobReadBatchCacheBytes
                               : 0;
  size_t remaining = admission;
  while (entries.size() < batch.window) {
    ResetBlobValue();
    ResetValueAndColumns();
    AdvanceToNextEntry();
    if (!valid_) {
      if (batch.resume != BlobScanBatch::Resume::kCurrent) {
        batch.resume = BlobScanBatch::Resume::kEnd;
        batch.end_status = status();
      }
      break;
    }

    const Slice user_key = saved_key_.GetUserKey();
    BlobBatchRead blob;
    if (is_blob_) {
      blob.status = blob.index.DecodeFrom(value_);
    }
    const uint64_t payload = is_blob_ && blob.status.ok() &&
                                     !blob.index.IsInlined() && !blob.index.HasTTL()
                                 ? blob.index.size()
                                 : value_.size();
    const size_t charge = BatchBlobReader::Charge(user_key, payload);
    if (charge > remaining) {
      batch.resume = BlobScanBatch::Resume::kCurrent;
      break;
    }

    auto& entry = entries.emplace_back();
    entry.key = user_key.ToString();
    entry.is_blob = is_blob_;
    entry.write_time = saved_write_unix_time_;
    if (is_blob_) {
      entry.blob = std::move(blob);
      entry.blob.key = entry.key;
      reads.push_back(&entry.blob);
    } else {
      entry.inline_value = value_.ToString();
    }
    remaining -= charge;
  }
  collecting_blob_scan_ = false;
  ResetBlobValue();
  ResetValueAndColumns();
  status_ = Status::OK();
  batch.peak_queued = std::max(
      batch.peak_queued, entries.size() + (background ? batch.entries.size()
                                                      : batch.pending.size()));
  if (!entries.empty()) {
    batch.peak_reserved =
        std::max(batch.peak_reserved, (background ? 2 : 1) * per_batch_budget);
  }
  batch.window = std::min(batch.capacity, 2 * batch.window);
  if (background && !reads.empty()) {
    batch.reader.Submit(std::move(reads));
  } else {
    const auto start = batch.options.measure_blob_scan_wait && !reads.empty()
                           ? clock_->NowNanos()
                           : 0;
    batch.reader.Read(std::move(reads));
    if (start) {
      batch.RecordBoundaryWait(clock_->NowNanos() - start);
    }
  }
}

void DBIter::NextBlobScan() {
  auto& batch = *blob_scan_;
  if (has_blob_scan_output_) {
    batch.entries.pop_front();
    has_blob_scan_output_ = false;
  } else {
    batch.resume = BlobScanBatch::Resume::kAdvance;
  }

  if (batch.entries.empty()) {
    if (!batch.pending.empty()) {
      const auto start =
          batch.options.measure_blob_scan_wait ? clock_->NowNanos() : 0;
      batch.reader.Wait();
      if (start) {
        batch.RecordBoundaryWait(clock_->NowNanos() - start);
      }
      batch.entries.swap(batch.pending);
      // The active DBIter key still names the last delivered result. Advance
      // the real index cursor using the last admitted key of the new batch.
      saved_key_.SetUserKey(batch.entries.back().key);
    } else if (batch.resume == BlobScanBatch::Resume::kAdvance) {
      FillBlobScanBatch(/*background=*/false);
    }
    if (!batch.entries.empty() &&
        batch.mode == ReadOptions::BlobScanBatchMode::kRolling &&
        batch.resume == BlobScanBatch::Resume::kAdvance) {
      FillBlobScanBatch(/*background=*/true);
    }
  }
  if (batch.entries.empty()) {
    if (batch.resume == BlobScanBatch::Resume::kCurrent) {
      FindNextEntryForPrefix(/*skip_current=*/false);
    } else {
      status_ = std::move(batch.end_status);
      valid_ = false;
    }
    return;
  }

  auto& entry = batch.entries.front();
  DeliverBlobScanEntry(entry.key, entry.write_time,
                       entry.is_blob ? &entry.blob : nullptr,
                       entry.inline_value);
}

void DBIter::RefillSlidingBlobScan() {
  auto& batch = *blob_scan_;
  bool resume_current = batch.resume == BlobScanBatch::Resume::kBudget;
  batch.resume = BlobScanBatch::Resume::kAdvance;
  if (!resume_current && !batch.submissions.empty()) {
    // Advance from the look-ahead cursor, independently of the public key.
    saved_key_.SetUserKey(batch.submissions.back()->slots.back().key);
  }
  auto submission = std::make_shared<BlobScanBatch::Submission>(&batch);
  std::vector<BlobBatchRead*> reads;
  const bool defer_short_checksum =
      batch.IsShortUnboundedScan() &&
      batch.options.blob_scan_decode != ReadOptions::BlobScanDecode::kWorker;
  const size_t target = batch.window - batch.queued;
  const size_t budget = batch.budget - 2 * batch.decode_limit;
  reads.reserve(std::min(
      target, (budget - batch.reserved.load(std::memory_order_relaxed)) /
                  BatchBlobReader::kEntryOverhead));
  collecting_blob_scan_ = true;
  while (submission->slots.size() < target) {
    ResetBlobValue();
    ResetValueAndColumns();
    if (resume_current) {
      FindNextEntryForPrefix(/*skip_current=*/false);
      resume_current = false;
    } else {
      AdvanceToNextEntry();
    }
    if (!valid_) {
      if (batch.resume != BlobScanBatch::Resume::kCurrent) {
        batch.resume = BlobScanBatch::Resume::kEnd;
        batch.end_status = status();
      }
      break;
    }
    const Slice key = saved_key_.GetUserKey();
    BlobBatchRead blob;
    if (is_blob_) {
      blob.status = blob.index.DecodeFrom(value_);
    }
    const auto bytes = is_blob_ && blob.status.ok() &&
                               !blob.index.IsInlined() && !blob.index.HasTTL()
                           ? blob.index.size()
                           : value_.size();
    size_t charge = BatchBlobReader::Charge(key, bytes);
    if (charge != std::numeric_limits<size_t>::max() && is_blob_ &&
        batch.use_decode_buffers &&
        (batch.options.blob_scan_decode ==
             ReadOptions::BlobScanDecode::kWorker ||
         batch.options.blob_scan_decode ==
             ReadOptions::BlobScanDecode::kOwned)) {
      charge += std::min<size_t>(batch.decode_limit, 4 * bytes);
    }
    if (charge > budget - batch.reserved.load(std::memory_order_relaxed) ||
        !BlobScanStudy::Get().Reserve(charge)) {
      batch.resume_charge = charge;
      batch.resume = charge <= budget ? BlobScanBatch::Resume::kBudget
                                      : BlobScanBatch::Resume::kCurrent;
      break;
    }
    batch.reserved.fetch_add(charge, std::memory_order_relaxed);
    submission->charge += charge;
    auto& slot = submission->slots.emplace_back();
    slot.key.assign(key.data(), key.size());
    slot.write_time = saved_write_unix_time_;
    slot.is_blob = is_blob_;
    if (slot.is_blob) {
      slot.owner = &batch;
      slot.blob = std::move(blob);
      slot.blob.key = slot.key;
      slot.blob.defer_checksum = defer_short_checksum;
      slot.blob.on_ready = &BlobScanBatch::Complete;
      slot.blob.ready_arg = &slot;
      reads.push_back(&slot.blob);
    } else {
      slot.inline_value.assign(value_.data(), value_.size());
      slot.ready.store(true, std::memory_order_relaxed);
    }
  }
  collecting_blob_scan_ = false;
  ResetBlobValue();
  ResetValueAndColumns();
  status_ = Status::OK();
  if (submission->slots.empty()) {
    return;
  }
  batch.queued += submission->slots.size();
  batch.peak_queued = std::max(batch.peak_queued, batch.queued);
  batch.peak_reserved = std::max(
      batch.peak_reserved,
      batch.reserved.load(std::memory_order_relaxed) + 2 * batch.decode_limit);
  batch.submissions.push_back(submission);
  if (!reads.empty()) {
    batch.Submit(std::move(submission), std::move(reads));
  }
}

void DBIter::NextSlidingBlobScan() {
  auto& batch = *blob_scan_;
  if (has_blob_scan_output_) {
    ++batch.delivered;
    auto& submission = *batch.submissions.front();
    --batch.queued;
    if (batch.queued == 0 && blob_scan_key_.data() &&
        batch.resume == BlobScanBatch::Resume::kAdvance) {
      saved_key_.SetUserKey(blob_scan_key_);
    }
    blob_scan_key_ = Slice(nullptr, 0);
    if (++batch.head == submission.slots.size()) {
      batch.submissions.pop_front();
      batch.head = 0;
    }
    has_blob_scan_output_ = false;
  } else {
    batch.resume = BlobScanBatch::Resume::kAdvance;
  }

  const size_t refill = std::clamp<size_t>(batch.window / 2, 1, 1024);
  const auto budget_available = batch.budget - 2 * batch.decode_limit -
                                batch.reserved.load(std::memory_order_relaxed);
  if ((batch.resume == BlobScanBatch::Resume::kAdvance ||
       (batch.resume == BlobScanBatch::Resume::kBudget &&
        batch.resume_charge <= budget_available)) &&
      batch.queued <= batch.window - refill) {
    RefillSlidingBlobScan();
    if (BlobScanStudy::Get().progressive_window) {
      batch.GrowSlidingWindow();
    }
  }
  if (batch.submissions.empty()) {
    if (batch.resume == BlobScanBatch::Resume::kCurrent ||
        batch.resume == BlobScanBatch::Resume::kBudget) {
      FindNextEntryForPrefix(/*skip_current=*/false);
    } else {
      status_ = std::move(batch.end_status);
      valid_ = false;
    }
    return;
  }

  auto& slot = batch.submissions.front()->slots[batch.head];
  batch.Wait(slot, clock_);
  DeliverBlobScanEntry(slot.key, slot.write_time,
                       slot.is_blob ? &slot.blob : nullptr, slot.inline_value);
}

void DBIter::DeliverBlobScanEntry(Slice key, uint64_t write_time,
                                  BlobBatchRead* blob, Slice inline_value) {
  auto& batch = *blob_scan_;
  if (batch.mode == ReadOptions::BlobScanBatchMode::kSliding &&
      batch.options.blob_scan_pin_key) {
    blob_scan_key_ = key;
  } else {
    saved_key_.SetUserKey(key);
  }
  saved_write_unix_time_ = write_time;
  if (blob) {
    if (!blob->unverified_record.empty()) {
      blob->status = BlobFileReader::VerifyBlob(
          blob->unverified_record, key, blob->index.size());
    }
    Slice decoded;
    if (batch.use_decode_buffers) {
      if (blob->decoded) {
        decoded = Slice(blob->decoded.get(), blob->decoded_size);
      } else if (batch.options.blob_scan_decode ==
                 ReadOptions::BlobScanDecode::kOwned) {
        decoded = batch.Decode(*blob, true);
      }
      if (decoded.empty()) {
        decoded = batch.Decode(*blob, false);
      }
    }
    status_ = decoded.empty() ? batch.reader.Finish(blob, &blob_value_)
                              : Status::OK();
    if (!status_.ok()) {
      ResetBlobScan();
      valid_ = false;
      return;
    }
    is_blob_ = true;
    SetValueAndColumnsFromPlain(decoded.empty() ? Slice(blob_value_) : decoded);
  } else {
    SetValueAndColumnsFromPlain(inline_value);
  }
  valid_ = true;
  has_blob_scan_output_ = true;
}

bool DBIter::SetBlobValueIfNeeded(const Slice& user_key,
                                  const Slice& blob_index) {
  assert(!is_blob_);
  assert(blob_value_.empty());

  if (expose_blob_index_) {  // Stacked BlobDB implementation
    is_blob_ = true;
    return true;
  }

  if (!version_) {
    status_ = Status::Corruption("Encountered unexpected blob index.");
    valid_ = false;
    return false;
  }

  // TODO: consider moving ReadOptions from ArenaWrappedDBIter to DBIter to
  // avoid having to copy options back and forth.
  // TODO: plumb Env::IOActivity, Env::IOPriority
  ReadOptions read_options;
  read_options.read_tier = read_tier_;
  read_options.fill_cache = fill_cache_;
  read_options.verify_checksums = verify_checksums_;
  read_options.io_activity = io_activity_;
  constexpr FilePrefetchBuffer* prefetch_buffer = nullptr;
  constexpr uint64_t* bytes_read = nullptr;

  const Status s = version_->GetBlob(read_options, user_key, blob_index,
                                     prefetch_buffer, &blob_value_, bytes_read);

  if (!s.ok()) {
    status_ = s;
    valid_ = false;
    return false;
  }

  is_blob_ = true;
  return true;
}

bool DBIter::SetValueAndColumnsFromEntity(Slice slice) {
  assert(value_.empty());
  assert(wide_columns_.empty());

  const Status s = WideColumnSerialization::Deserialize(slice, wide_columns_);

  if (!s.ok()) {
    status_ = s;
    valid_ = false;
    return false;
  }

  if (WideColumnsHelper::HasDefaultColumn(wide_columns_)) {
    value_ = WideColumnsHelper::GetDefaultColumn(wide_columns_);
  }

  return true;
}

bool DBIter::SetValueAndColumnsFromMergeResult(const Status& merge_status,
                                               ValueType result_type) {
  if (!merge_status.ok()) {
    valid_ = false;
    status_ = merge_status;
    return false;
  }

  if (result_type == kTypeWideColumnEntity) {
    if (!SetValueAndColumnsFromEntity(saved_value_)) {
      assert(!valid_);
      return false;
    }

    valid_ = true;
    return true;
  }

  assert(result_type == kTypeValue);
  SetValueAndColumnsFromPlain(pinned_value_.data() ? pinned_value_
                                                   : saved_value_);
  valid_ = true;
  return true;
}

// PRE: saved_key_ has the current user key if skipping_saved_key
// POST: saved_key_ should have the next user key if valid_,
//       if the current entry is a result of merge
//           current_entry_is_merged_ => true
//           saved_value_             => the merged value
//
// NOTE: In between, saved_key_ can point to a user key that has
//       a delete marker or a sequence number higher than sequence_
//       saved_key_ MUST have a proper user_key before calling this function
//
// The prefix parameter, if not null, indicates that we need to iterate
// within the prefix, and the iterator needs to be made invalid, if no
// more entry for the prefix can be found.
bool DBIter::FindNextUserEntry(bool skipping_saved_key, const Slice* prefix) {
  PERF_TIMER_GUARD(find_next_user_entry_time);
  return FindNextUserEntryInternal(skipping_saved_key, prefix);
}

// Actual implementation of DBIter::FindNextUserEntry()
bool DBIter::FindNextUserEntryInternal(bool skipping_saved_key,
                                       const Slice* prefix) {
  // Loop until we hit an acceptable entry to yield
  assert(iter_.Valid());
  assert(status_.ok());
  assert(direction_ == kForward);
  current_entry_is_merged_ = false;

  // How many times in a row we have skipped an entry with user key less than
  // or equal to saved_key_. We could skip these entries either because
  // sequence numbers were too high or because skipping_saved_key = true.
  // What saved_key_ contains throughout this method:
  //  - if skipping_saved_key : saved_key_ contains the key that we need
  //                            to skip, and we haven't seen any keys greater
  //                            than that,
  //  - if num_skipped > 0    : saved_key_ contains the key that we have skipped
  //                            num_skipped times, and we haven't seen any keys
  //                            greater than that,
  //  - none of the above     : saved_key_ can contain anything, it doesn't
  //                            matter.
  uint64_t num_skipped = 0;
  // For write unprepared, the target sequence number in reseek could be larger
  // than the snapshot, and thus needs to be skipped again. This could result in
  // an infinite loop of reseeks. To avoid that, we limit the number of reseeks
  // to one.
  bool reseek_done = false;

  do {
    // Will update is_key_seqnum_zero_ as soon as we parsed the current key
    // but we need to save the previous value to be used in the loop.
    bool is_prev_key_seqnum_zero = is_key_seqnum_zero_;
    if (!ParseKey(&ikey_)) {
      is_key_seqnum_zero_ = false;
      return false;
    }
    Slice user_key_without_ts =
        StripTimestampFromUserKey(ikey_.user_key, timestamp_size_);

    is_key_seqnum_zero_ = (ikey_.sequence == 0);

    assert(iterate_upper_bound_ == nullptr ||
           iter_.UpperBoundCheckResult() != IterBoundCheck::kInbound ||
           user_comparator_.CompareWithoutTimestamp(
               user_key_without_ts, /*a_has_ts=*/false, *iterate_upper_bound_,
               /*b_has_ts=*/false) < 0);
    if (iterate_upper_bound_ != nullptr &&
        iter_.UpperBoundCheckResult() != IterBoundCheck::kInbound &&
        user_comparator_.CompareWithoutTimestamp(
            user_key_without_ts, /*a_has_ts=*/false, *iterate_upper_bound_,
            /*b_has_ts=*/false) >= 0) {
      break;
    }

    assert(prefix == nullptr || prefix_extractor_ != nullptr);
    if (prefix != nullptr &&
        prefix_extractor_->Transform(user_key_without_ts).compare(*prefix) !=
            0) {
      assert(prefix_same_as_start_);
      break;
    }

    if (TooManyInternalKeysSkipped()) {
      return false;
    }

    assert(ikey_.user_key.size() >= timestamp_size_);
    Slice ts = timestamp_size_ > 0 ? ExtractTimestampFromUserKey(
                                         ikey_.user_key, timestamp_size_)
                                   : Slice();
    bool more_recent = false;
    if (IsVisible(ikey_.sequence, ts, &more_recent)) {
      // If the previous entry is of seqnum 0, the current entry will not
      // possibly be skipped. This condition can potentially be relaxed to
      // prev_key.seq <= ikey_.sequence. We are cautious because it will be more
      // prone to bugs causing the same user key with the same sequence number.
      // Note that with current timestamp implementation, the same user key can
      // have different timestamps and zero sequence number on the bottommost
      // level. This may change in the future.
      if ((!is_prev_key_seqnum_zero || timestamp_size_ > 0) &&
          skipping_saved_key &&
          CompareKeyForSkip(ikey_.user_key, saved_key_.GetUserKey()) <= 0) {
        num_skipped++;  // skip this entry
        PERF_COUNTER_ADD(internal_key_skipped_count, 1);
      } else {
        assert(!skipping_saved_key ||
               CompareKeyForSkip(ikey_.user_key, saved_key_.GetUserKey()) > 0);
        num_skipped = 0;
        reseek_done = false;
        if (collecting_blob_scan_ &&
            (ikey_.type == kTypeMerge || ikey_.type == kTypeWideColumnEntity)) {
          blob_scan_->resume = BlobScanBatch::Resume::kCurrent;
          valid_ = false;
          return false;
        }
        switch (ikey_.type) {
          case kTypeDeletion:
          case kTypeDeletionWithTimestamp:
          case kTypeSingleDeletion:
            // Arrange to skip all upcoming entries for this key since
            // they are hidden by this deletion.
            if (timestamp_lb_) {
              saved_key_.SetInternalKey(ikey_);
              valid_ = true;
              return true;
            } else {
              saved_key_.SetUserKey(
                  ikey_.user_key, !pin_thru_lifetime_ ||
                                      !iter_.iter()->IsKeyPinned() /* copy */);
              skipping_saved_key = true;
              PERF_COUNTER_ADD(internal_delete_skipped_count, 1);
            }
            break;
          case kTypeValue:
          case kTypeValuePreferredSeqno:
          case kTypeBlobIndex:
          case kTypeWideColumnEntity:
            if (!PrepareValue()) {
              return false;
            }
            if (timestamp_lb_) {
              saved_key_.SetInternalKey(ikey_);
            } else {
              saved_key_.SetUserKey(
                  ikey_.user_key, !pin_thru_lifetime_ ||
                                      !iter_.iter()->IsKeyPinned() /* copy */);
            }

            if (ikey_.type == kTypeBlobIndex) {
              if (collecting_blob_scan_) {
                is_blob_ = true;
                saved_write_unix_time_ = iter_.write_unix_time();
                SetValueAndColumnsFromPlain(iter_.value());
                valid_ = true;
                return true;
              }
              if (!SetBlobValueIfNeeded(ikey_.user_key, iter_.value())) {
                return false;
              }

              SetValueAndColumnsFromPlain(expose_blob_index_ ? iter_.value()
                                                             : blob_value_);
            } else if (ikey_.type == kTypeWideColumnEntity) {
              if (!SetValueAndColumnsFromEntity(iter_.value())) {
                return false;
              }
            } else {
              assert(ikey_.type == kTypeValue ||
                     ikey_.type == kTypeValuePreferredSeqno);
              Slice value = iter_.value();
              saved_write_unix_time_ = iter_.write_unix_time();
              if (ikey_.type == kTypeValuePreferredSeqno) {
                value = ParsePackedValueForValue(value);
              }
              SetValueAndColumnsFromPlain(value);
            }

            valid_ = true;
            return true;
            break;
          case kTypeMerge:
            if (!PrepareValue()) {
              return false;
            }
            saved_key_.SetUserKey(
                ikey_.user_key,
                !pin_thru_lifetime_ || !iter_.iter()->IsKeyPinned() /* copy */);
            // By now, we are sure the current ikey is going to yield a value
            current_entry_is_merged_ = true;
            valid_ = true;
            return MergeValuesNewToOld();  // Go to a different state machine
            break;
          default:
            valid_ = false;
            status_ = Status::Corruption(
                "Unknown value type: " +
                std::to_string(static_cast<unsigned int>(ikey_.type)));
            return false;
        }
      }
    } else {
      if (more_recent) {
        PERF_COUNTER_ADD(internal_recent_skipped_count, 1);
      }

      // This key was inserted after our snapshot was taken or skipped by
      // timestamp range. If this happens too many times in a row for the same
      // user key, we want to seek to the target sequence number.
      int cmp = user_comparator_.CompareWithoutTimestamp(
          ikey_.user_key, saved_key_.GetUserKey());
      if (cmp == 0 || (skipping_saved_key && cmp < 0)) {
        num_skipped++;
      } else {
        saved_key_.SetUserKey(
            ikey_.user_key,
            !iter_.iter()->IsKeyPinned() || !pin_thru_lifetime_ /* copy */);
        skipping_saved_key = false;
        num_skipped = 0;
        reseek_done = false;
      }
    }

    // If we have sequentially iterated via numerous equal keys, then it's
    // better to seek so that we can avoid too many key comparisons.
    //
    // To avoid infinite loops, do not reseek if we have already attempted to
    // reseek previously.
    //
    // TODO(lth): If we reseek to sequence number greater than ikey_.sequence,
    // then it does not make sense to reseek as we would actually land further
    // away from the desired key. There is opportunity for optimization here.
    if (num_skipped > max_skip_ && !reseek_done) {
      is_key_seqnum_zero_ = false;
      num_skipped = 0;
      reseek_done = true;
      std::string last_key;
      if (skipping_saved_key) {
        // We're looking for the next user-key but all we see are the same
        // user-key with decreasing sequence numbers. Fast forward to
        // sequence number 0 and type deletion (the smallest type).
        if (timestamp_size_ == 0) {
          AppendInternalKey(
              &last_key,
              ParsedInternalKey(saved_key_.GetUserKey(), 0, kTypeDeletion));
        } else {
          const std::string kTsMin(timestamp_size_, '\0');
          AppendInternalKeyWithDifferentTimestamp(
              &last_key,
              ParsedInternalKey(saved_key_.GetUserKey(), 0, kTypeDeletion),
              kTsMin);
        }
        // Don't set skipping_saved_key = false because we may still see more
        // user-keys equal to saved_key_.
      } else {
        // We saw multiple entries with this user key and sequence numbers
        // higher than sequence_. Fast forward to sequence_.
        // Note that this only covers a case when a higher key was overwritten
        // many times since our snapshot was taken, not the case when a lot of
        // different keys were inserted after our snapshot was taken.
        if (timestamp_size_ == 0) {
          AppendInternalKey(
              &last_key, ParsedInternalKey(saved_key_.GetUserKey(), sequence_,
                                           kValueTypeForSeek));
        } else {
          AppendInternalKeyWithDifferentTimestamp(
              &last_key,
              ParsedInternalKey(saved_key_.GetUserKey(), sequence_,
                                kValueTypeForSeek),
              *timestamp_ub_);
        }
      }
      iter_.Seek(last_key);
      RecordTick(statistics_, NUMBER_OF_RESEEKS_IN_ITERATION);
    } else {
      iter_.Next();
    }
  } while (iter_.Valid());

  valid_ = false;
  return iter_.status().ok();
}

// Merge values of the same user key starting from the current iter_ position
// Scan from the newer entries to older entries.
// PRE: iter_.key() points to the first merge type entry
//      saved_key_ stores the user key
//      iter_.PrepareValue() has been called
// POST: saved_value_ has the merged value for the user key
//       iter_ points to the next entry (or invalid)
bool DBIter::MergeValuesNewToOld() {
  if (!merge_operator_) {
    ROCKS_LOG_ERROR(logger_, "Options::merge_operator is null.");
    status_ = Status::InvalidArgument("merge_operator_ must be set.");
    valid_ = false;
    return false;
  }

  // Temporarily pin the blocks that hold merge operands
  TempPinData();
  merge_context_.Clear();
  // Start the merge process by pushing the first operand
  merge_context_.PushOperand(
      iter_.value(), iter_.iter()->IsValuePinned() /* operand_pinned */);
  PERF_COUNTER_ADD(internal_merge_count, 1);

  TEST_SYNC_POINT("DBIter::MergeValuesNewToOld:PushedFirstOperand");

  ParsedInternalKey ikey;
  for (iter_.Next(); iter_.Valid(); iter_.Next()) {
    TEST_SYNC_POINT("DBIter::MergeValuesNewToOld:SteppedToNextOperand");
    if (!ParseKey(&ikey)) {
      return false;
    }

    if (!user_comparator_.EqualWithoutTimestamp(ikey.user_key,
                                                saved_key_.GetUserKey())) {
      // hit the next user key, stop right here
      break;
    }
    if (kTypeDeletion == ikey.type || kTypeSingleDeletion == ikey.type ||
        kTypeDeletionWithTimestamp == ikey.type) {
      // hit a delete with the same user key, stop right here
      // iter_ is positioned after delete
      iter_.Next();
      break;
    }
    if (!PrepareValue()) {
      return false;
    }

    if (kTypeValue == ikey.type || kTypeValuePreferredSeqno == ikey.type) {
      Slice value = iter_.value();
      saved_write_unix_time_ = iter_.write_unix_time();
      if (kTypeValuePreferredSeqno == ikey.type) {
        value = ParsePackedValueForValue(value);
      }
      // hit a put or put equivalent, merge the put value with operands and
      // store the final result in saved_value_. We are done!
      if (!MergeWithPlainBaseValue(value, ikey.user_key)) {
        return false;
      }
      // iter_ is positioned after put
      iter_.Next();
      if (!iter_.status().ok()) {
        valid_ = false;
        return false;
      }
      return true;
    } else if (kTypeMerge == ikey.type) {
      // hit a merge, add the value as an operand and run associative merge.
      // when complete, add result to operands and continue.
      merge_context_.PushOperand(
          iter_.value(), iter_.iter()->IsValuePinned() /* operand_pinned */);
      PERF_COUNTER_ADD(internal_merge_count, 1);
    } else if (kTypeBlobIndex == ikey.type) {
      if (expose_blob_index_) {
        status_ =
            Status::NotSupported("BlobDB does not support merge operator.");
        valid_ = false;
        return false;
      }
      // hit a put, merge the put value with operands and store the
      // final result in saved_value_. We are done!
      if (!SetBlobValueIfNeeded(ikey.user_key, iter_.value())) {
        return false;
      }
      valid_ = true;
      if (!MergeWithPlainBaseValue(blob_value_, ikey.user_key)) {
        return false;
      }

      ResetBlobValue();

      // iter_ is positioned after put
      iter_.Next();
      if (!iter_.status().ok()) {
        valid_ = false;
        return false;
      }
      return true;
    } else if (kTypeWideColumnEntity == ikey.type) {
      if (!MergeWithWideColumnBaseValue(iter_.value(), ikey.user_key)) {
        return false;
      }

      // iter_ is positioned after put
      iter_.Next();
      if (!iter_.status().ok()) {
        valid_ = false;
        return false;
      }

      return true;
    } else {
      valid_ = false;
      status_ = Status::Corruption(
          "Unrecognized value type: " +
          std::to_string(static_cast<unsigned int>(ikey.type)));
      return false;
    }
  }

  if (!iter_.status().ok()) {
    valid_ = false;
    return false;
  }

  // we either exhausted all internal keys under this user key, or hit
  // a deletion marker.
  // feed null as the existing value to the merge operator, such that
  // client can differentiate this scenario and do things accordingly.
  if (!MergeWithNoBaseValue(saved_key_.GetUserKey())) {
    return false;
  }
  assert(status_.ok());
  return true;
}

void DBIter::Prev() {
  assert(valid_);
  assert(status_.ok());

  PERF_COUNTER_ADD(iter_prev_count, 1);
  PERF_CPU_TIMER_GUARD(iter_prev_cpu_nanos, clock_);
  ReleaseTempPinnedData();
  ResetBlobValue();
  ResetValueAndColumns();
  ResetInternalKeysSkippedCounter();
  if (has_blob_scan_output_) {
    const std::string anchor = key().ToString();
    ResetBlobScan();
    SetSavedKeyToSeekTarget(anchor);
    iter_.Seek(saved_key_.GetInternalKey());
    if (!iter_.status().ok()) {
      valid_ = false;
      return;
    }
  } else if (blob_scan_) {
    blob_scan_->LeaveScan();
  }
  bool ok = true;
  if (direction_ == kForward) {
    if (!ReverseToBackward()) {
      ok = false;
    }
  }
  if (ok) {
    ClearSavedValue();

    Slice prefix;
    if (prefix_same_as_start_) {
      assert(prefix_extractor_ != nullptr);
      prefix = prefix_.GetUserKey();
    }
    PrevInternal(prefix_same_as_start_ ? &prefix : nullptr);
  }

  if (statistics_ != nullptr) {
    local_stats_.prev_count_++;
    if (valid_) {
      local_stats_.prev_found_count_++;
      local_stats_.bytes_read_ += (key().size() + value().size());
    }
  }
}

bool DBIter::ReverseToForward() {
  assert(iter_.status().ok());

  // When moving backwards, iter_ is positioned on _previous_ key, which may
  // not exist or may have different prefix than the current key().
  // If that's the case, seek iter_ to current key.
  if (!expect_total_order_inner_iter() || !iter_.Valid()) {
    std::string last_key;
    if (timestamp_size_ == 0) {
      AppendInternalKey(
          &last_key, ParsedInternalKey(saved_key_.GetUserKey(),
                                       kMaxSequenceNumber, kValueTypeForSeek));
    } else {
      // TODO: pre-create kTsMax.
      const std::string kTsMax(timestamp_size_, '\xff');
      AppendInternalKeyWithDifferentTimestamp(
          &last_key,
          ParsedInternalKey(saved_key_.GetUserKey(), kMaxSequenceNumber,
                            kValueTypeForSeek),
          kTsMax);
    }
    iter_.Seek(last_key);
    RecordTick(statistics_, NUMBER_OF_RESEEKS_IN_ITERATION);
  }

  direction_ = kForward;
  // Skip keys less than the current key() (a.k.a. saved_key_).
  while (iter_.Valid()) {
    ParsedInternalKey ikey;
    if (!ParseKey(&ikey)) {
      return false;
    }
    if (user_comparator_.Compare(ikey.user_key, saved_key_.GetUserKey()) >= 0) {
      return true;
    }
    iter_.Next();
  }

  if (!iter_.status().ok()) {
    valid_ = false;
    return false;
  }

  return true;
}

// Move iter_ to the key before saved_key_.
bool DBIter::ReverseToBackward() {
  assert(iter_.status().ok());

  // When current_entry_is_merged_ is true, iter_ may be positioned on the next
  // key, which may not exist or may have prefix different from current.
  // If that's the case, seek to saved_key_.
  if (current_entry_is_merged_ &&
      (!expect_total_order_inner_iter() || !iter_.Valid())) {
    IterKey last_key;
    // Using kMaxSequenceNumber and kValueTypeForSeek
    // (not kValueTypeForSeekForPrev) to seek to a key strictly smaller
    // than saved_key_.
    last_key.SetInternalKey(ParsedInternalKey(
        saved_key_.GetUserKey(), kMaxSequenceNumber, kValueTypeForSeek));
    if (!expect_total_order_inner_iter()) {
      iter_.SeekForPrev(last_key.GetInternalKey());
    } else {
      // Some iterators may not support SeekForPrev(), so we avoid using it
      // when prefix seek mode is disabled. This is somewhat expensive
      // (an extra Prev(), as well as an extra change of direction of iter_),
      // so we may need to reconsider it later.
      iter_.Seek(last_key.GetInternalKey());
      if (!iter_.Valid() && iter_.status().ok()) {
        iter_.SeekToLast();
      }
    }
    RecordTick(statistics_, NUMBER_OF_RESEEKS_IN_ITERATION);
  }

  direction_ = kReverse;
  return FindUserKeyBeforeSavedKey();
}

void DBIter::PrevInternal(const Slice* prefix) {
  while (iter_.Valid()) {
    saved_key_.SetUserKey(
        ExtractUserKey(iter_.key()),
        !iter_.iter()->IsKeyPinned() || !pin_thru_lifetime_ /* copy */);

    assert(prefix == nullptr || prefix_extractor_ != nullptr);
    if (prefix != nullptr &&
        prefix_extractor_
                ->Transform(StripTimestampFromUserKey(saved_key_.GetUserKey(),
                                                      timestamp_size_))
                .compare(*prefix) != 0) {
      assert(prefix_same_as_start_);
      // Current key does not have the same prefix as start
      valid_ = false;
      return;
    }

    assert(iterate_lower_bound_ == nullptr || iter_.MayBeOutOfLowerBound() ||
           user_comparator_.CompareWithoutTimestamp(
               saved_key_.GetUserKey(), /*a_has_ts=*/true,
               *iterate_lower_bound_, /*b_has_ts=*/false) >= 0);
    if (iterate_lower_bound_ != nullptr && iter_.MayBeOutOfLowerBound() &&
        user_comparator_.CompareWithoutTimestamp(
            saved_key_.GetUserKey(), /*a_has_ts=*/true, *iterate_lower_bound_,
            /*b_has_ts=*/false) < 0) {
      // We've iterated earlier than the user-specified lower bound.
      valid_ = false;
      return;
    }

    if (!FindValueForCurrentKey()) {  // assigns valid_
      return;
    }

    // Whether or not we found a value for current key, we need iter_ to end up
    // on a smaller key.
    if (!FindUserKeyBeforeSavedKey()) {
      return;
    }

    if (valid_) {
      // Found the value.
      return;
    }

    if (TooManyInternalKeysSkipped(false)) {
      return;
    }
  }

  // We haven't found any key - iterator is not valid
  valid_ = false;
}

// Used for backwards iteration.
// Looks at the entries with user key saved_key_ and finds the most up-to-date
// value for it, or executes a merge, or determines that the value was deleted.
// Sets valid_ to true if the value is found and is ready to be presented to
// the user through value().
// Sets valid_ to false if the value was deleted, and we should try another key.
// Returns false if an error occurred, and !status().ok() and !valid_.
//
// PRE: iter_ is positioned on the last entry with user key equal to saved_key_.
// POST: iter_ is positioned on one of the entries equal to saved_key_, or on
//       the entry just before them, or on the entry just after them.
bool DBIter::FindValueForCurrentKey() {
  assert(iter_.Valid());
  merge_context_.Clear();
  current_entry_is_merged_ = false;
  // last entry before merge (could be kTypeDeletion,
  // kTypeDeletionWithTimestamp, kTypeSingleDeletion, kTypeValue
  // kTypeBlobIndex, kTypeWideColumnEntity or kTypeValuePreferredSeqno)
  ValueType last_not_merge_type = kTypeDeletion;
  ValueType last_key_entry_type = kTypeDeletion;

  // If false, it indicates that we have not seen any valid entry, even though
  // last_key_entry_type is initialized to kTypeDeletion.
  bool valid_entry_seen = false;

  // Temporarily pin blocks that hold (merge operands / the value)
  ReleaseTempPinnedData();
  TempPinData();
  size_t num_skipped = 0;
  while (iter_.Valid()) {
    ParsedInternalKey ikey;
    if (!ParseKey(&ikey)) {
      return false;
    }

    if (!user_comparator_.EqualWithoutTimestamp(ikey.user_key,
                                                saved_key_.GetUserKey())) {
      // Found a smaller user key, thus we are done with current user key.
      break;
    }

    assert(ikey.user_key.size() >= timestamp_size_);
    Slice ts;
    if (timestamp_size_ > 0) {
      ts = Slice(ikey.user_key.data() + ikey.user_key.size() - timestamp_size_,
                 timestamp_size_);
    }

    bool visible = IsVisible(ikey.sequence, ts);
    if (!visible &&
        (timestamp_lb_ == nullptr ||
         user_comparator_.CompareTimestamp(ts, *timestamp_ub_) > 0)) {
      // Found an invisible version of the current user key, and it must have
      // a higher sequence number or timestamp. Therefore, we are done with the
      // current user key.
      break;
    }

    if (!ts.empty()) {
      saved_timestamp_.assign(ts.data(), ts.size());
    }

    if (TooManyInternalKeysSkipped()) {
      return false;
    }

    // This user key has lots of entries.
    // We're going from old to new, and it's taking too long. Let's do a Seek()
    // and go from new to old. This helps when a key was overwritten many times.
    if (num_skipped >= max_skip_) {
      return FindValueForCurrentKeyUsingSeek();
    }

    if (!PrepareValue()) {
      return false;
    }

    if (timestamp_lb_ != nullptr) {
      // Only needed when timestamp_lb_ is not null
      [[maybe_unused]] const bool ret = ParseKey(&ikey_);
      // Since the preceding ParseKey(&ikey) succeeds, so must this.
      assert(ret);
      saved_key_.SetInternalKey(ikey);
    } else if (user_comparator_.Compare(ikey.user_key,
                                        saved_key_.GetUserKey()) < 0) {
      saved_key_.SetUserKey(
          ikey.user_key,
          !pin_thru_lifetime_ || !iter_.iter()->IsKeyPinned() /* copy */);
    }

    valid_entry_seen = true;
    last_key_entry_type = ikey.type;
    switch (last_key_entry_type) {
      case kTypeValue:
      case kTypeValuePreferredSeqno:
      case kTypeBlobIndex:
      case kTypeWideColumnEntity:
        if (iter_.iter()->IsValuePinned()) {
          saved_write_unix_time_ = iter_.write_unix_time();
          if (last_key_entry_type == kTypeValuePreferredSeqno) {
            pinned_value_ = ParsePackedValueForValue(iter_.value());
          } else {
            pinned_value_ = iter_.value();
          }
        } else {
          valid_ = false;
          status_ = Status::NotSupported(
              "Backward iteration not supported if underlying iterator's value "
              "cannot be pinned.");
        }
        merge_context_.Clear();
        last_not_merge_type = last_key_entry_type;
        if (!status_.ok()) {
          return false;
        }
        break;
      case kTypeDeletion:
      case kTypeDeletionWithTimestamp:
      case kTypeSingleDeletion:
        merge_context_.Clear();
        last_not_merge_type = last_key_entry_type;
        PERF_COUNTER_ADD(internal_delete_skipped_count, 1);
        break;
      case kTypeMerge: {
        assert(merge_operator_ != nullptr);
        merge_context_.PushOperandBack(
            iter_.value(), iter_.iter()->IsValuePinned() /* operand_pinned */);
        PERF_COUNTER_ADD(internal_merge_count, 1);
      } break;
      default:
        valid_ = false;
        status_ = Status::Corruption(
            "Unknown value type: " +
            std::to_string(static_cast<unsigned int>(last_key_entry_type)));
        return false;
    }

    PERF_COUNTER_ADD(internal_key_skipped_count, 1);
    iter_.Prev();
    ++num_skipped;

    if (visible && timestamp_lb_ != nullptr) {
      // If timestamp_lb_ is not nullptr, we do not have to look further for
      // another internal key. We can return this current internal key. Yet we
      // still keep the invariant that iter_ is positioned before the returned
      // key.
      break;
    }
  }

  if (!iter_.status().ok()) {
    valid_ = false;
    return false;
  }

  if (!valid_entry_seen) {
    // Since we haven't seen any valid entry, last_key_entry_type remains
    // unchanged and the same as its initial value.
    assert(last_key_entry_type == kTypeDeletion);
    assert(last_not_merge_type == kTypeDeletion);
    valid_ = false;
    return true;
  }

  if (timestamp_lb_ != nullptr) {
    assert(last_key_entry_type == ikey_.type);
  }

  switch (last_key_entry_type) {
    case kTypeDeletion:
    case kTypeDeletionWithTimestamp:
    case kTypeSingleDeletion:
      if (timestamp_lb_ == nullptr) {
        valid_ = false;
      } else {
        valid_ = true;
      }
      return true;
    case kTypeMerge:
      current_entry_is_merged_ = true;
      if (last_not_merge_type == kTypeDeletion ||
          last_not_merge_type == kTypeSingleDeletion ||
          last_not_merge_type == kTypeDeletionWithTimestamp) {
        if (!MergeWithNoBaseValue(saved_key_.GetUserKey())) {
          return false;
        }
        return true;
      } else if (last_not_merge_type == kTypeBlobIndex) {
        if (expose_blob_index_) {
          status_ =
              Status::NotSupported("BlobDB does not support merge operator.");
          valid_ = false;
          return false;
        }
        if (!SetBlobValueIfNeeded(saved_key_.GetUserKey(), pinned_value_)) {
          return false;
        }
        valid_ = true;
        if (!MergeWithPlainBaseValue(blob_value_, saved_key_.GetUserKey())) {
          return false;
        }

        ResetBlobValue();

        return true;
      } else if (last_not_merge_type == kTypeWideColumnEntity) {
        if (!MergeWithWideColumnBaseValue(pinned_value_,
                                          saved_key_.GetUserKey())) {
          return false;
        }

        return true;
      } else {
        assert(last_not_merge_type == kTypeValue ||
               last_not_merge_type == kTypeValuePreferredSeqno);
        if (!MergeWithPlainBaseValue(pinned_value_, saved_key_.GetUserKey())) {
          return false;
        }
        return true;
      }
      break;
    case kTypeValue:
    case kTypeValuePreferredSeqno:
      SetValueAndColumnsFromPlain(pinned_value_);

      break;
    case kTypeBlobIndex:
      if (!SetBlobValueIfNeeded(saved_key_.GetUserKey(), pinned_value_)) {
        return false;
      }

      SetValueAndColumnsFromPlain(expose_blob_index_ ? pinned_value_
                                                     : blob_value_);

      break;
    case kTypeWideColumnEntity:
      if (!SetValueAndColumnsFromEntity(pinned_value_)) {
        return false;
      }
      break;
    default:
      valid_ = false;
      status_ = Status::Corruption(
          "Unknown value type: " +
          std::to_string(static_cast<unsigned int>(last_key_entry_type)));
      return false;
  }
  valid_ = true;
  return true;
}

// This function is used in FindValueForCurrentKey.
// We use Seek() function instead of Prev() to find necessary value
// TODO: This is very similar to FindNextUserEntry() and MergeValuesNewToOld().
//       Would be nice to reuse some code.
bool DBIter::FindValueForCurrentKeyUsingSeek() {
  // FindValueForCurrentKey will enable pinning before calling
  // FindValueForCurrentKeyUsingSeek()
  assert(pinned_iters_mgr_.PinningEnabled());
  std::string last_key;
  if (0 == timestamp_size_) {
    AppendInternalKey(&last_key,
                      ParsedInternalKey(saved_key_.GetUserKey(), sequence_,
                                        kValueTypeForSeek));
  } else {
    AppendInternalKeyWithDifferentTimestamp(
        &last_key,
        ParsedInternalKey(saved_key_.GetUserKey(), sequence_,
                          kValueTypeForSeek),
        timestamp_lb_ == nullptr ? *timestamp_ub_ : *timestamp_lb_);
  }
  iter_.Seek(last_key);
  RecordTick(statistics_, NUMBER_OF_RESEEKS_IN_ITERATION);

  // In case read_callback presents, the value we seek to may not be visible.
  // Find the next value that's visible.
  ParsedInternalKey ikey;

  while (true) {
    if (!iter_.Valid()) {
      valid_ = false;
      return iter_.status().ok();
    }

    if (!ParseKey(&ikey)) {
      return false;
    }
    assert(ikey.user_key.size() >= timestamp_size_);
    Slice ts;
    if (timestamp_size_ > 0) {
      ts = Slice(ikey.user_key.data() + ikey.user_key.size() - timestamp_size_,
                 timestamp_size_);
    }

    if (!user_comparator_.EqualWithoutTimestamp(ikey.user_key,
                                                saved_key_.GetUserKey())) {
      // No visible values for this key, even though FindValueForCurrentKey()
      // has seen some. This is possible if we're using a tailing iterator, and
      // the entries were discarded in a compaction.
      valid_ = false;
      return true;
    }

    if (IsVisible(ikey.sequence, ts)) {
      break;
    }

    iter_.Next();
  }

  if (ikey.type == kTypeDeletion || ikey.type == kTypeSingleDeletion ||
      kTypeDeletionWithTimestamp == ikey.type) {
    if (timestamp_lb_ == nullptr) {
      valid_ = false;
    } else {
      valid_ = true;
      saved_key_.SetInternalKey(ikey);
    }
    return true;
  }
  if (!PrepareValue()) {
    return false;
  }
  if (timestamp_size_ > 0) {
    Slice ts = ExtractTimestampFromUserKey(ikey.user_key, timestamp_size_);
    saved_timestamp_.assign(ts.data(), ts.size());
  }
  if (ikey.type == kTypeValue || ikey.type == kTypeValuePreferredSeqno ||
      ikey.type == kTypeBlobIndex || ikey.type == kTypeWideColumnEntity) {
    assert(iter_.iter()->IsValuePinned());
    saved_write_unix_time_ = iter_.write_unix_time();
    if (ikey.type == kTypeValuePreferredSeqno) {
      pinned_value_ = ParsePackedValueForValue(iter_.value());
    } else {
      pinned_value_ = iter_.value();
    }
    if (ikey.type == kTypeBlobIndex) {
      if (!SetBlobValueIfNeeded(ikey.user_key, pinned_value_)) {
        return false;
      }

      SetValueAndColumnsFromPlain(expose_blob_index_ ? pinned_value_
                                                     : blob_value_);
    } else if (ikey.type == kTypeWideColumnEntity) {
      if (!SetValueAndColumnsFromEntity(pinned_value_)) {
        return false;
      }
    } else {
      assert(ikey.type == kTypeValue || ikey.type == kTypeValuePreferredSeqno);
      SetValueAndColumnsFromPlain(pinned_value_);
    }

    if (timestamp_lb_ != nullptr) {
      saved_key_.SetInternalKey(ikey);
    }

    valid_ = true;
    return true;
  }

  // kTypeMerge. We need to collect all kTypeMerge values and save them
  // in operands
  assert(ikey.type == kTypeMerge);
  current_entry_is_merged_ = true;
  merge_context_.Clear();
  merge_context_.PushOperand(
      iter_.value(), iter_.iter()->IsValuePinned() /* operand_pinned */);
  PERF_COUNTER_ADD(internal_merge_count, 1);

  while (true) {
    iter_.Next();

    if (!iter_.Valid()) {
      if (!iter_.status().ok()) {
        valid_ = false;
        return false;
      }
      break;
    }
    if (!ParseKey(&ikey)) {
      return false;
    }
    if (!user_comparator_.EqualWithoutTimestamp(ikey.user_key,
                                                saved_key_.GetUserKey())) {
      break;
    }
    if (ikey.type == kTypeDeletion || ikey.type == kTypeSingleDeletion ||
        ikey.type == kTypeDeletionWithTimestamp) {
      break;
    }
    if (!PrepareValue()) {
      return false;
    }

    if (ikey.type == kTypeValue || ikey.type == kTypeValuePreferredSeqno) {
      Slice value = iter_.value();
      if (ikey.type == kTypeValuePreferredSeqno) {
        value = ParsePackedValueForValue(value);
      }
      if (!MergeWithPlainBaseValue(value, saved_key_.GetUserKey())) {
        return false;
      }
      return true;
    } else if (ikey.type == kTypeMerge) {
      merge_context_.PushOperand(
          iter_.value(), iter_.iter()->IsValuePinned() /* operand_pinned */);
      PERF_COUNTER_ADD(internal_merge_count, 1);
    } else if (ikey.type == kTypeBlobIndex) {
      if (expose_blob_index_) {
        status_ =
            Status::NotSupported("BlobDB does not support merge operator.");
        valid_ = false;
        return false;
      }
      if (!SetBlobValueIfNeeded(ikey.user_key, iter_.value())) {
        return false;
      }
      valid_ = true;
      if (!MergeWithPlainBaseValue(blob_value_, saved_key_.GetUserKey())) {
        return false;
      }

      ResetBlobValue();

      return true;
    } else if (ikey.type == kTypeWideColumnEntity) {
      if (!MergeWithWideColumnBaseValue(iter_.value(),
                                        saved_key_.GetUserKey())) {
        return false;
      }

      return true;
    } else {
      valid_ = false;
      status_ = Status::Corruption(
          "Unknown value type: " +
          std::to_string(static_cast<unsigned int>(ikey.type)));
      return false;
    }
  }

  if (!MergeWithNoBaseValue(saved_key_.GetUserKey())) {
    return false;
  }

  // Make sure we leave iter_ in a good state. If it's valid and we don't care
  // about prefixes, that's already good enough. Otherwise it needs to be
  // seeked to the current key.
  if (!expect_total_order_inner_iter() || !iter_.Valid()) {
    if (!expect_total_order_inner_iter()) {
      iter_.SeekForPrev(last_key);
    } else {
      iter_.Seek(last_key);
      if (!iter_.Valid() && iter_.status().ok()) {
        iter_.SeekToLast();
      }
    }
    RecordTick(statistics_, NUMBER_OF_RESEEKS_IN_ITERATION);
  }

  valid_ = true;
  return true;
}

bool DBIter::MergeWithNoBaseValue(const Slice& user_key) {
  // `op_failure_scope` (an output parameter) is not provided (set to nullptr)
  // since a failure must be propagated regardless of its value.
  ValueType result_type;
  const Status s = MergeHelper::TimedFullMerge(
      merge_operator_, user_key, MergeHelper::kNoBaseValue,
      merge_context_.GetOperands(), logger_, statistics_, clock_,
      /* update_num_ops_stats */ true, /* op_failure_scope */ nullptr,
      &saved_value_, &pinned_value_, &result_type);
  return SetValueAndColumnsFromMergeResult(s, result_type);
}

bool DBIter::MergeWithPlainBaseValue(const Slice& value,
                                     const Slice& user_key) {
  // `op_failure_scope` (an output parameter) is not provided (set to nullptr)
  // since a failure must be propagated regardless of its value.
  ValueType result_type;
  const Status s = MergeHelper::TimedFullMerge(
      merge_operator_, user_key, MergeHelper::kPlainBaseValue, value,
      merge_context_.GetOperands(), logger_, statistics_, clock_,
      /* update_num_ops_stats */ true, /* op_failure_scope */ nullptr,
      &saved_value_, &pinned_value_, &result_type);
  return SetValueAndColumnsFromMergeResult(s, result_type);
}

bool DBIter::MergeWithWideColumnBaseValue(const Slice& entity,
                                          const Slice& user_key) {
  // `op_failure_scope` (an output parameter) is not provided (set to nullptr)
  // since a failure must be propagated regardless of its value.
  ValueType result_type;
  const Status s = MergeHelper::TimedFullMerge(
      merge_operator_, user_key, MergeHelper::kWideBaseValue, entity,
      merge_context_.GetOperands(), logger_, statistics_, clock_,
      /* update_num_ops_stats */ true, /* op_failure_scope */ nullptr,
      &saved_value_, &pinned_value_, &result_type);
  return SetValueAndColumnsFromMergeResult(s, result_type);
}

// Move backwards until the key smaller than saved_key_.
// Changes valid_ only if return value is false.
bool DBIter::FindUserKeyBeforeSavedKey() {
  assert(status_.ok());
  size_t num_skipped = 0;
  while (iter_.Valid()) {
    ParsedInternalKey ikey;
    if (!ParseKey(&ikey)) {
      return false;
    }

    if (CompareKeyForSkip(ikey.user_key, saved_key_.GetUserKey()) < 0) {
      return true;
    }

    if (TooManyInternalKeysSkipped()) {
      return false;
    }

    assert(ikey.sequence != kMaxSequenceNumber);
    assert(ikey.user_key.size() >= timestamp_size_);
    Slice ts;
    if (timestamp_size_ > 0) {
      ts = Slice(ikey.user_key.data() + ikey.user_key.size() - timestamp_size_,
                 timestamp_size_);
    }
    if (!IsVisible(ikey.sequence, ts)) {
      PERF_COUNTER_ADD(internal_recent_skipped_count, 1);
    } else {
      PERF_COUNTER_ADD(internal_key_skipped_count, 1);
    }

    if (num_skipped >= max_skip_) {
      num_skipped = 0;
      std::string last_key;
      if (timestamp_size_ == 0) {
        AppendInternalKey(&last_key, ParsedInternalKey(saved_key_.GetUserKey(),
                                                       kMaxSequenceNumber,
                                                       kValueTypeForSeek));
      } else {
        // TODO: pre-create kTsMax.
        const std::string kTsMax(timestamp_size_, '\xff');
        AppendInternalKeyWithDifferentTimestamp(
            &last_key,
            ParsedInternalKey(saved_key_.GetUserKey(), kMaxSequenceNumber,
                              kValueTypeForSeek),
            kTsMax);
      }
      // It would be more efficient to use SeekForPrev() here, but some
      // iterators may not support it.
      iter_.Seek(last_key);
      RecordTick(statistics_, NUMBER_OF_RESEEKS_IN_ITERATION);
      if (!iter_.Valid()) {
        break;
      }
    } else {
      ++num_skipped;
    }

    iter_.Prev();
  }

  if (!iter_.status().ok()) {
    valid_ = false;
    return false;
  }

  return true;
}

bool DBIter::TooManyInternalKeysSkipped(bool increment) {
  if ((max_skippable_internal_keys_ > 0) &&
      (num_internal_keys_skipped_ > max_skippable_internal_keys_)) {
    valid_ = false;
    status_ = Status::Incomplete("Too many internal keys skipped.");
    return true;
  } else if (increment) {
    num_internal_keys_skipped_++;
  }
  return false;
}

bool DBIter::IsVisible(SequenceNumber sequence, const Slice& ts,
                       bool* more_recent) {
  // Remember that comparator orders preceding timestamp as larger.
  // TODO(yanqin): support timestamp in read_callback_.
  bool visible_by_seq = (read_callback_ == nullptr)
                            ? sequence <= sequence_
                            : read_callback_->IsVisible(sequence);

  bool visible_by_ts =
      (timestamp_ub_ == nullptr ||
       user_comparator_.CompareTimestamp(ts, *timestamp_ub_) <= 0) &&
      (timestamp_lb_ == nullptr ||
       user_comparator_.CompareTimestamp(ts, *timestamp_lb_) >= 0);

  if (more_recent) {
    *more_recent = !visible_by_seq;
  }
  return visible_by_seq && visible_by_ts;
}

void DBIter::SetSavedKeyToSeekTarget(const Slice& target) {
  is_key_seqnum_zero_ = false;
  SequenceNumber seq = sequence_;
  saved_key_.Clear();
  saved_key_.SetInternalKey(target, seq, kValueTypeForSeek, timestamp_ub_);

  if (iterate_lower_bound_ != nullptr &&
      user_comparator_.CompareWithoutTimestamp(
          saved_key_.GetUserKey(), /*a_has_ts=*/true, *iterate_lower_bound_,
          /*b_has_ts=*/false) < 0) {
    // Seek key is smaller than the lower bound.
    saved_key_.Clear();
    saved_key_.SetInternalKey(*iterate_lower_bound_, seq, kValueTypeForSeek,
                              timestamp_ub_);
  }
}

void DBIter::SetSavedKeyToSeekForPrevTarget(const Slice& target) {
  is_key_seqnum_zero_ = false;
  saved_key_.Clear();
  // now saved_key is used to store internal key.
  saved_key_.SetInternalKey(target, 0 /* sequence_number */,
                            kValueTypeForSeekForPrev, timestamp_ub_);

  if (timestamp_size_ > 0) {
    const std::string kTsMin(timestamp_size_, '\0');
    Slice ts = kTsMin;
    saved_key_.UpdateInternalKey(
        /*seq=*/0, kValueTypeForSeekForPrev,
        timestamp_lb_ == nullptr ? &ts : timestamp_lb_);
  }

  if (iterate_upper_bound_ != nullptr &&
      user_comparator_.CompareWithoutTimestamp(
          saved_key_.GetUserKey(), /*a_has_ts=*/true, *iterate_upper_bound_,
          /*b_has_ts=*/false) >= 0) {
    saved_key_.Clear();
    saved_key_.SetInternalKey(*iterate_upper_bound_, kMaxSequenceNumber,
                              kValueTypeForSeekForPrev, timestamp_ub_);
    if (timestamp_size_ > 0) {
      const std::string kTsMax(timestamp_size_, '\xff');
      Slice ts = kTsMax;
      saved_key_.UpdateInternalKey(kMaxSequenceNumber, kValueTypeForSeekForPrev,
                                   &ts);
    }
  }
}

void DBIter::Seek(const Slice& target) {
  PERF_COUNTER_ADD(iter_seek_count, 1);
  PERF_CPU_TIMER_GUARD(iter_seek_cpu_nanos, clock_);
  StopWatch sw(clock_, statistics_, DB_SEEK);

  if (cfh_ != nullptr) {
    // TODO: What do we do if this returns an error?
    Slice lower_bound, upper_bound;
    if (iterate_lower_bound_ != nullptr) {
      lower_bound = *iterate_lower_bound_;
    } else {
      lower_bound = Slice("");
    }
    if (iterate_upper_bound_ != nullptr) {
      upper_bound = *iterate_upper_bound_;
    } else {
      upper_bound = Slice("");
    }
    cfh_->db()
        ->TraceIteratorSeek(cfh_->cfd()->GetID(), target, lower_bound,
                            upper_bound)
        .PermitUncheckedError();
  }

  ResetBlobScan();
  status_ = Status::OK();
  ReleaseTempPinnedData();
  ResetBlobValue();
  ResetValueAndColumns();
  ResetInternalKeysSkippedCounter();

  // Seek the inner iterator based on the target key.
  {
    PERF_TIMER_GUARD(seek_internal_seek_time);

    SetSavedKeyToSeekTarget(target);
    iter_.Seek(saved_key_.GetInternalKey());

    RecordTick(statistics_, NUMBER_DB_SEEK);
  }
  if (!iter_.Valid()) {
    valid_ = false;
    return;
  }
  direction_ = kForward;

  // Now the inner iterator is placed to the target position. From there,
  // we need to find out the next key that is visible to the user.
  ClearSavedValue();
  if (prefix_same_as_start_) {
    // The case where the iterator needs to be invalidated if it has exhausted
    // keys within the same prefix of the seek key.
    assert(prefix_extractor_ != nullptr);
    Slice target_prefix = prefix_extractor_->Transform(target);
    FindNextUserEntry(false /* not skipping saved_key */,
                      &target_prefix /* prefix */);
    if (valid_) {
      // Remember the prefix of the seek key for the future Next() call to
      // check.
      prefix_.SetUserKey(target_prefix);
    }
  } else {
    FindNextUserEntry(false /* not skipping saved_key */, nullptr);
  }
  if (!valid_) {
    return;
  }

  // Updating stats and perf context counters.
  if (statistics_ != nullptr) {
    // Decrement since we don't want to count this key as skipped
    RecordTick(statistics_, NUMBER_DB_SEEK_FOUND);
    RecordTick(statistics_, ITER_BYTES_READ, key().size() + value().size());
  }
  PERF_COUNTER_ADD(iter_read_bytes, key().size() + value().size());
}

void DBIter::SeekForPrev(const Slice& target) {
  PERF_COUNTER_ADD(iter_seek_count, 1);
  PERF_CPU_TIMER_GUARD(iter_seek_cpu_nanos, clock_);
  StopWatch sw(clock_, statistics_, DB_SEEK);

  if (cfh_ != nullptr) {
    // TODO: What do we do if this returns an error?
    Slice lower_bound, upper_bound;
    if (iterate_lower_bound_ != nullptr) {
      lower_bound = *iterate_lower_bound_;
    } else {
      lower_bound = Slice("");
    }
    if (iterate_upper_bound_ != nullptr) {
      upper_bound = *iterate_upper_bound_;
    } else {
      upper_bound = Slice("");
    }
    cfh_->db()
        ->TraceIteratorSeekForPrev(cfh_->cfd()->GetID(), target, lower_bound,
                                   upper_bound)
        .PermitUncheckedError();
  }

  ResetBlobScan();
  status_ = Status::OK();
  ReleaseTempPinnedData();
  ResetBlobValue();
  ResetValueAndColumns();
  ResetInternalKeysSkippedCounter();

  // Seek the inner iterator based on the target key.
  {
    PERF_TIMER_GUARD(seek_internal_seek_time);
    SetSavedKeyToSeekForPrevTarget(target);
    iter_.SeekForPrev(saved_key_.GetInternalKey());
    RecordTick(statistics_, NUMBER_DB_SEEK);
  }
  if (!iter_.Valid()) {
    valid_ = false;
    return;
  }
  direction_ = kReverse;

  // Now the inner iterator is placed to the target position. From there,
  // we need to find out the first key that is visible to the user in the
  // backward direction.
  ClearSavedValue();
  if (prefix_same_as_start_) {
    // The case where the iterator needs to be invalidated if it has exhausted
    // keys within the same prefix of the seek key.
    assert(prefix_extractor_ != nullptr);
    Slice target_prefix = prefix_extractor_->Transform(target);
    PrevInternal(&target_prefix);
    if (valid_) {
      // Remember the prefix of the seek key for the future Prev() call to
      // check.
      prefix_.SetUserKey(target_prefix);
    }
  } else {
    PrevInternal(nullptr);
  }

  // Report stats and perf context.
  if (statistics_ != nullptr && valid_) {
    RecordTick(statistics_, NUMBER_DB_SEEK_FOUND);
    RecordTick(statistics_, ITER_BYTES_READ, key().size() + value().size());
    PERF_COUNTER_ADD(iter_read_bytes, key().size() + value().size());
  }
}

void DBIter::SeekToFirst() {
  if (iterate_lower_bound_ != nullptr) {
    Seek(*iterate_lower_bound_);
    return;
  }
  PERF_COUNTER_ADD(iter_seek_count, 1);
  PERF_CPU_TIMER_GUARD(iter_seek_cpu_nanos, clock_);
  // Don't use iter_::Seek() if we set a prefix extractor
  // because prefix seek will be used.
  if (!expect_total_order_inner_iter()) {
    max_skip_ = std::numeric_limits<uint64_t>::max();
  }
  ResetBlobScan();
  status_ = Status::OK();
  // if iterator is empty, this status_ could be unchecked.
  status_.PermitUncheckedError();
  direction_ = kForward;
  ReleaseTempPinnedData();
  ResetBlobValue();
  ResetValueAndColumns();
  ResetInternalKeysSkippedCounter();
  ClearSavedValue();
  is_key_seqnum_zero_ = false;

  {
    PERF_TIMER_GUARD(seek_internal_seek_time);
    iter_.SeekToFirst();
  }

  RecordTick(statistics_, NUMBER_DB_SEEK);
  if (iter_.Valid()) {
    saved_key_.SetUserKey(
        ExtractUserKey(iter_.key()),
        !iter_.iter()->IsKeyPinned() || !pin_thru_lifetime_ /* copy */);
    FindNextUserEntry(false /* not skipping saved_key */,
                      nullptr /* no prefix check */);
    if (statistics_ != nullptr) {
      if (valid_) {
        RecordTick(statistics_, NUMBER_DB_SEEK_FOUND);
        RecordTick(statistics_, ITER_BYTES_READ, key().size() + value().size());
        PERF_COUNTER_ADD(iter_read_bytes, key().size() + value().size());
      }
    }
  } else {
    valid_ = false;
  }
  if (valid_ && prefix_same_as_start_) {
    assert(prefix_extractor_ != nullptr);
    prefix_.SetUserKey(prefix_extractor_->Transform(
        StripTimestampFromUserKey(saved_key_.GetUserKey(), timestamp_size_)));
  }
}

void DBIter::SeekToLast() {
  if (iterate_upper_bound_ != nullptr) {
    // Seek to last key strictly less than ReadOptions.iterate_upper_bound.
    SeekForPrev(*iterate_upper_bound_);
#ifndef NDEBUG
    Slice k = Valid() ? key() : Slice();
    if (Valid() && timestamp_size_ > 0 && timestamp_lb_) {
      k.remove_suffix(kNumInternalBytes + timestamp_size_);
    }
    assert(!Valid() || user_comparator_.CompareWithoutTimestamp(
                           k, /*a_has_ts=*/false, *iterate_upper_bound_,
                           /*b_has_ts=*/false) < 0);
#endif
    return;
  }

  PERF_COUNTER_ADD(iter_seek_count, 1);
  PERF_CPU_TIMER_GUARD(iter_seek_cpu_nanos, clock_);
  // Don't use iter_::Seek() if we set a prefix extractor
  // because prefix seek will be used.
  if (!expect_total_order_inner_iter()) {
    max_skip_ = std::numeric_limits<uint64_t>::max();
  }
  ResetBlobScan();
  status_ = Status::OK();
  // if iterator is empty, this status_ could be unchecked.
  status_.PermitUncheckedError();
  direction_ = kReverse;
  ReleaseTempPinnedData();
  ResetBlobValue();
  ResetValueAndColumns();
  ResetInternalKeysSkippedCounter();
  ClearSavedValue();
  is_key_seqnum_zero_ = false;

  {
    PERF_TIMER_GUARD(seek_internal_seek_time);
    iter_.SeekToLast();
  }
  PrevInternal(nullptr);
  if (statistics_ != nullptr) {
    RecordTick(statistics_, NUMBER_DB_SEEK);
    if (valid_) {
      RecordTick(statistics_, NUMBER_DB_SEEK_FOUND);
      RecordTick(statistics_, ITER_BYTES_READ, key().size() + value().size());
      PERF_COUNTER_ADD(iter_read_bytes, key().size() + value().size());
    }
  }
  if (valid_ && prefix_same_as_start_) {
    assert(prefix_extractor_ != nullptr);
    prefix_.SetUserKey(prefix_extractor_->Transform(
        StripTimestampFromUserKey(saved_key_.GetUserKey(), timestamp_size_)));
  }
}

Iterator* NewDBIterator(Env* env, const ReadOptions& read_options,
                        const ImmutableOptions& ioptions,
                        const MutableCFOptions& mutable_cf_options,
                        const Comparator* user_key_comparator,
                        InternalIterator* internal_iter, const Version* version,
                        const SequenceNumber& sequence,
                        uint64_t max_sequential_skip_in_iterations,
                        ReadCallback* read_callback,
                        ColumnFamilyHandleImpl* cfh, bool expose_blob_index) {
  DBIter* db_iter = new DBIter(
      env, read_options, ioptions, mutable_cf_options, user_key_comparator,
      internal_iter, version, sequence, false,
      max_sequential_skip_in_iterations, read_callback, cfh, expose_blob_index);
  return db_iter;
}

}  // namespace ROCKSDB_NAMESPACE
