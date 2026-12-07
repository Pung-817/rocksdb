//  Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.
//  This source code is licensed under both the GPLv2 (found in the
//  COPYING file in the root directory) and Apache 2.0 License
//  (found in the LICENSE.Apache file in the root directory).

#include "db/blob/blob_file_reader.h"

#include <atomic>
#include <cassert>
#include <condition_variable>
#include <cstring>
#include <future>
#include <mutex>
#include <string>

#include "db/blob/blob_contents.h"
#include "db/blob/blob_log_format.h"
#include "db/blob/blob_read_batch.h"
#include "db/blob/blob_scan_study.h"
#include "file/file_prefetch_buffer.h"
#include "file/filename.h"
#include "monitoring/iostats_context_imp.h"
#include "monitoring/statistics_impl.h"
#include "options/cf_options.h"
#include "rocksdb/file_system.h"
#include "rocksdb/perf_context.h"
#include "rocksdb/slice.h"
#include "rocksdb/status.h"
#include "rocksdb/threadpool.h"
#include "table/multiget_context.h"
#include "test_util/sync_point.h"
#include "util/compression.h"
#include "util/crc32c.h"
#include "util/stop_watch.h"

namespace ROCKSDB_NAMESPACE {

void RunBlobReads(size_t count, const std::function<void(size_t)>& read,
                  bool first_in_order, bool worker_loop) {
  auto& study = BlobScanStudy::Get();
  const auto caller_read = [&](size_t i) {
    const auto start = study.Sample(BlobScanStudy::kCallerRun);
    read(i);
    study.Record(BlobScanStudy::kCallerRun, start);
  };
  if (count == 1 || study.workers == 0) {
    for (size_t i = 0; i < count; ++i) {
      caller_read(i);
    }
    return;
  }

  const int kWorkers = study.workers;
  static const auto stop_workers = [](ThreadPool* pool) {
    pool->WaitForJobsAndJoinAllThreads();
    delete pool;
  };
  static const std::unique_ptr<ThreadPool, decltype(stop_workers)> workers(
      NewThreadPool(kWorkers), stop_workers);
  static std::atomic<int> available{kWorkers};
  struct ReadStats {
    uint64_t bytes_read;
    uint64_t blob_read_count;
    uint64_t blob_read_byte;
    uint64_t blob_cache_hit_count;
  };

  const auto submit = [&](auto job) {
    const auto queued = study.Sample(BlobScanStudy::kWorkerQueue);
    workers->SubmitJob([job = std::move(job), queued, &study]() mutable {
      if (study.profile) {
        BlobScanStudy::NameThread("blob-worker");
      }
      study.Record(BlobScanStudy::kWorkerQueue, queued);
      const auto start = queued ? BlobScanStudy::Now() : 0;
      job();
      study.Record(BlobScanStudy::kWorkerRun, start);
    });
    study.Record(BlobScanStudy::kWorkerSubmit, queued);
  };

  const PerfLevel caller_perf_level = GetPerfLevel();
  if (worker_loop) {
    // Submit once per worker and claim tasks in order. Nested calls fall back
    // to the caller when all workers are reserved.
    int slots = available.load(std::memory_order_relaxed);
    int launch = 0;
    do {
      launch = static_cast<int>(std::min<size_t>(slots, count - 1));
    } while (!available.compare_exchange_weak(slots, slots - launch,
                                              std::memory_order_relaxed));
    if (launch == 0) {
      for (size_t i = 0; i < count; ++i) {
        caller_read(i);
      }
      return;
    }

    std::atomic<size_t> next{0};
    const auto consume = [&] {
      for (size_t i = next.fetch_add(1, std::memory_order_relaxed); i < count;
           i = next.fetch_add(1, std::memory_order_relaxed)) {
        read(i);
      }
    };
    std::mutex mutex;
    std::condition_variable finished;
    int remaining = launch;
    ReadStats totals{};
    for (int i = 0; i < launch; ++i) {
      submit([&] {
        const PerfLevel previous = GetPerfLevel();
        SetPerfLevel(caller_perf_level);
        const auto* perf = get_perf_context();
        const ReadStats before{IOSTATS(bytes_read), perf->blob_read_count,
                               perf->blob_read_byte,
                               perf->blob_cache_hit_count};
        consume();
        SetPerfLevel(previous);
        available.fetch_add(1, std::memory_order_relaxed);
        std::lock_guard<std::mutex> lock(mutex);
        totals.bytes_read += IOSTATS(bytes_read) - before.bytes_read;
        totals.blob_read_count +=
            perf->blob_read_count - before.blob_read_count;
        totals.blob_read_byte += perf->blob_read_byte - before.blob_read_byte;
        totals.blob_cache_hit_count +=
            perf->blob_cache_hit_count - before.blob_cache_hit_count;
        if (--remaining == 0) {
          finished.notify_one();
        }
      });
    }
    consume();
    std::unique_lock<std::mutex> lock(mutex);
    finished.wait(lock, [&] { return remaining == 0; });
    IOSTATS_ADD(bytes_read, totals.bytes_read);
    PERF_COUNTER_ADD(blob_read_count, totals.blob_read_count);
    PERF_COUNTER_ADD(blob_read_byte, totals.blob_read_byte);
    PERF_COUNTER_ADD(blob_cache_hit_count, totals.blob_cache_hit_count);
    return;
  }

  std::vector<std::future<ReadStats>> pending;
  for (size_t i = first_in_order ? 0 : 1; i < count; ++i) {
    int slots = available.load(std::memory_order_relaxed);
    while (slots > 0 && !available.compare_exchange_weak(
                            slots, slots - 1, std::memory_order_relaxed)) {
    }
    if (slots == 0) {
      caller_read(i);
    } else {
      auto done = std::make_shared<std::promise<ReadStats>>();
      pending.push_back(done->get_future());
      submit([i, &read, done, caller_perf_level] {
        const PerfLevel previous = GetPerfLevel();
        SetPerfLevel(caller_perf_level);
        auto* perf = get_perf_context();
        const ReadStats before{IOSTATS(bytes_read), perf->blob_read_count,
                               perf->blob_read_byte,
                               perf->blob_cache_hit_count};
        read(i);
        SetPerfLevel(previous);
        available.fetch_add(1, std::memory_order_relaxed);
        done->set_value(
            {IOSTATS(bytes_read) - before.bytes_read,
             perf->blob_read_count - before.blob_read_count,
             perf->blob_read_byte - before.blob_read_byte,
             perf->blob_cache_hit_count - before.blob_cache_hit_count});
      });
    }
  }
  if (!first_in_order) {
    caller_read(0);
  }
  for (auto& done : pending) {
    const ReadStats stats = done.get();
    IOSTATS_ADD(bytes_read, stats.bytes_read);
    PERF_COUNTER_ADD(blob_read_count, stats.blob_read_count);
    PERF_COUNTER_ADD(blob_read_byte, stats.blob_read_byte);
    PERF_COUNTER_ADD(blob_cache_hit_count, stats.blob_cache_hit_count);
    (void)stats;
  }
}

namespace {

struct BlobRecordRead {
  BlobReadRequest* request;
  std::unique_ptr<BlobContents>* contents;
  uint64_t offset;
  size_t length;
  size_t adjustment;
  size_t window = 0;
};

struct BlobReadStorage {
  std::unique_ptr<char[]> scratch;
  AlignedBuf aligned;
  std::vector<AlignedBuf> individually_aligned;
};

// Use the file's alignment when estimating the additional read cost. A local
// gap of at most one 4 KiB page can be cheaper than a separate SSD request.
void PlanBlobReads(std::vector<BlobRecordRead>* records, bool adaptive,
                   size_t alignment, std::vector<FSReadRequest>* windows) {
  constexpr size_t kLocalGap = 4096;
  constexpr size_t kLocalWindow = 64 * 1024;
  constexpr size_t kDenseMinimum = 64 * 1024;
  const auto aligned_size = [alignment](uint64_t start, uint64_t end) {
    return ((end + alignment - 1) / alignment - start / alignment) * alignment;
  };
  for (size_t i = 0; i < records->size();) {
    const uint64_t start = (*records)[i].offset;
    uint64_t end = start + (*records)[i].length;
    size_t next = i + 1;
    if (adaptive) {
      uint64_t covered = end - start;
      uint64_t dense_end = end;
      for (size_t j = i + 1; j < records->size(); ++j) {
        const auto& record = (*records)[j];
        const uint64_t record_end = record.offset + record.length;
        if (record_end - start > kBlobReadBatchBytes) {
          break;
        }
        if (record_end > dense_end) {
          covered += record_end - std::max(dense_end, record.offset);
          dense_end = record_end;
        }
        const uint64_t span = dense_end - start;
        if (span >= kDenseMinimum && covered * 5 >= span * 4) {
          next = j + 1;
          end = dense_end;
        }
      }
    }

    while (next < records->size()) {
      const auto& record = (*records)[next];
      const uint64_t record_end = record.offset + record.length;
      if (record.offset < end) {
        end = std::max(end, record_end);
      } else if (adaptive && record.offset - end <= kLocalGap &&
                 record_end - start <= kLocalWindow &&
                 aligned_size(start, record_end) <=
                     aligned_size(start, end) +
                         aligned_size(record.offset, record_end) + kLocalGap &&
                 record_end - end <= 2 * record.length) {
        end = record_end;
      } else {
        break;
      }
      ++next;
    }

    FSReadRequest read;
    read.offset = start;
    read.len = static_cast<size_t>(end - start);
    for (; i < next; ++i) {
      (*records)[i].window = windows->size();
    }
    windows->push_back(std::move(read));
  }
}

}  // namespace

Status BlobFileReader::Create(
    const ImmutableOptions& immutable_options, const ReadOptions& read_options,
    const FileOptions& file_options, uint32_t column_family_id,
    HistogramImpl* blob_file_read_hist, uint64_t blob_file_number,
    const std::shared_ptr<IOTracer>& io_tracer,
    std::unique_ptr<BlobFileReader>* blob_file_reader) {
  assert(blob_file_reader);
  assert(!*blob_file_reader);

  uint64_t file_size = 0;
  std::unique_ptr<RandomAccessFileReader> file_reader;

  {
    const Status s =
        OpenFile(immutable_options, file_options, blob_file_read_hist,
                 blob_file_number, io_tracer, &file_size, &file_reader);
    if (!s.ok()) {
      return s;
    }
  }

  assert(file_reader);

  Statistics* const statistics = immutable_options.stats;

  CompressionType compression_type = kNoCompression;

  {
    const Status s =
        ReadHeader(file_reader.get(), read_options, column_family_id,
                   statistics, &compression_type);
    if (!s.ok()) {
      return s;
    }
  }

  {
    const Status s =
        ReadFooter(file_reader.get(), read_options, file_size, statistics);
    if (!s.ok()) {
      return s;
    }
  }

  blob_file_reader->reset(
      new BlobFileReader(std::move(file_reader), file_size, compression_type,
                         immutable_options.clock, statistics));

  return Status::OK();
}

Status BlobFileReader::OpenFile(
    const ImmutableOptions& immutable_options, const FileOptions& file_opts,
    HistogramImpl* blob_file_read_hist, uint64_t blob_file_number,
    const std::shared_ptr<IOTracer>& io_tracer, uint64_t* file_size,
    std::unique_ptr<RandomAccessFileReader>* file_reader) {
  assert(file_size);
  assert(file_reader);

  const auto& cf_paths = immutable_options.cf_paths;
  assert(!cf_paths.empty());

  const std::string blob_file_path =
      BlobFileName(cf_paths.front().path, blob_file_number);

  FileSystem* const fs = immutable_options.fs.get();
  assert(fs);

  constexpr IODebugContext* dbg = nullptr;

  {
    TEST_SYNC_POINT("BlobFileReader::OpenFile:GetFileSize");

    const Status s =
        fs->GetFileSize(blob_file_path, IOOptions(), file_size, dbg);
    if (!s.ok()) {
      return s;
    }
  }

  if (*file_size < BlobLogHeader::kSize + BlobLogFooter::kSize) {
    return Status::Corruption("Malformed blob file");
  }

  std::unique_ptr<FSRandomAccessFile> file;

  {
    TEST_SYNC_POINT("BlobFileReader::OpenFile:NewRandomAccessFile");

    const Status s =
        fs->NewRandomAccessFile(blob_file_path, file_opts, &file, dbg);
    if (!s.ok()) {
      return s;
    }
  }

  assert(file);

  if (immutable_options.advise_random_on_open) {
    file->Hint(FSRandomAccessFile::kRandom);
  }

  file_reader->reset(new RandomAccessFileReader(
      std::move(file), blob_file_path, immutable_options.clock, io_tracer,
      immutable_options.stats, BLOB_DB_BLOB_FILE_READ_MICROS,
      blob_file_read_hist, immutable_options.rate_limiter.get(),
      immutable_options.listeners));

  return Status::OK();
}

Status BlobFileReader::ReadHeader(const RandomAccessFileReader* file_reader,
                                  const ReadOptions& read_options,
                                  uint32_t column_family_id,
                                  Statistics* statistics,
                                  CompressionType* compression_type) {
  assert(file_reader);
  assert(compression_type);

  Slice header_slice;
  Buffer buf;
  AlignedBuf aligned_buf;

  {
    TEST_SYNC_POINT("BlobFileReader::ReadHeader:ReadFromFile");

    constexpr uint64_t read_offset = 0;
    constexpr size_t read_size = BlobLogHeader::kSize;

    const Status s =
        ReadFromFile(file_reader, read_options, read_offset, read_size,
                     statistics, &header_slice, &buf, &aligned_buf);
    if (!s.ok()) {
      return s;
    }

    TEST_SYNC_POINT_CALLBACK("BlobFileReader::ReadHeader:TamperWithResult",
                             &header_slice);
  }

  BlobLogHeader header;

  {
    const Status s = header.DecodeFrom(header_slice);
    if (!s.ok()) {
      return s;
    }
  }

  constexpr ExpirationRange no_expiration_range;

  if (header.has_ttl || header.expiration_range != no_expiration_range) {
    return Status::Corruption("Unexpected TTL blob file");
  }

  if (header.column_family_id != column_family_id) {
    return Status::Corruption("Column family ID mismatch");
  }

  *compression_type = header.compression;

  return Status::OK();
}

Status BlobFileReader::ReadFooter(const RandomAccessFileReader* file_reader,
                                  const ReadOptions& read_options,
                                  uint64_t file_size, Statistics* statistics) {
  assert(file_size >= BlobLogHeader::kSize + BlobLogFooter::kSize);
  assert(file_reader);

  Slice footer_slice;
  Buffer buf;
  AlignedBuf aligned_buf;

  {
    TEST_SYNC_POINT("BlobFileReader::ReadFooter:ReadFromFile");

    const uint64_t read_offset = file_size - BlobLogFooter::kSize;
    constexpr size_t read_size = BlobLogFooter::kSize;

    const Status s =
        ReadFromFile(file_reader, read_options, read_offset, read_size,
                     statistics, &footer_slice, &buf, &aligned_buf);
    if (!s.ok()) {
      return s;
    }

    TEST_SYNC_POINT_CALLBACK("BlobFileReader::ReadFooter:TamperWithResult",
                             &footer_slice);
  }

  BlobLogFooter footer;

  {
    const Status s = footer.DecodeFrom(footer_slice);
    if (!s.ok()) {
      return s;
    }
  }

  constexpr ExpirationRange no_expiration_range;

  if (footer.expiration_range != no_expiration_range) {
    return Status::Corruption("Unexpected TTL blob file");
  }

  return Status::OK();
}

Status BlobFileReader::ReadFromFile(const RandomAccessFileReader* file_reader,
                                    const ReadOptions& read_options,
                                    uint64_t read_offset, size_t read_size,
                                    Statistics* statistics, Slice* slice,
                                    Buffer* buf, AlignedBuf* aligned_buf) {
  assert(slice);
  assert(buf);
  assert(aligned_buf);

  assert(file_reader);

  RecordTick(statistics, BLOB_DB_BLOB_FILE_BYTES_READ, read_size);

  Status s;

  IOOptions io_options;
  s = file_reader->PrepareIOOptions(read_options, io_options);
  if (!s.ok()) {
    return s;
  }

  if (file_reader->use_direct_io()) {
    constexpr char* scratch = nullptr;

    s = file_reader->Read(io_options, read_offset, read_size, slice, scratch,
                          aligned_buf);
  } else {
    buf->reset(new char[read_size]);
    constexpr AlignedBuf* aligned_scratch = nullptr;

    s = file_reader->Read(io_options, read_offset, read_size, slice, buf->get(),
                          aligned_scratch);
  }

  if (!s.ok()) {
    return s;
  }

  if (slice->size() != read_size) {
    return Status::Corruption("Failed to read data from blob file");
  }

  return Status::OK();
}

BlobFileReader::BlobFileReader(
    std::unique_ptr<RandomAccessFileReader>&& file_reader, uint64_t file_size,
    CompressionType compression_type, SystemClock* clock,
    Statistics* statistics)
    : file_reader_(std::move(file_reader)),
      file_size_(file_size),
      compression_type_(compression_type),
      clock_(clock),
      statistics_(statistics) {
  assert(file_reader_);
}

BlobFileReader::~BlobFileReader() = default;

Status BlobFileReader::GetBlob(
    const ReadOptions& read_options, const Slice& user_key, uint64_t offset,
    uint64_t value_size, CompressionType compression_type,
    FilePrefetchBuffer* prefetch_buffer, MemoryAllocator* allocator,
    std::unique_ptr<BlobContents>* result, uint64_t* bytes_read) const {
  assert(result);

  const uint64_t key_size = user_key.size();

  if (!IsValidBlobOffset(offset, key_size, value_size, file_size_)) {
    return Status::Corruption("Invalid blob offset");
  }

  if (compression_type != compression_type_) {
    return Status::Corruption("Compression type mismatch when reading blob");
  }

  // Note: if verify_checksum is set, we read the entire blob record to be able
  // to perform the verification; otherwise, we just read the blob itself. Since
  // the offset in BlobIndex actually points to the blob value, we need to make
  // an adjustment in the former case.
  const uint64_t adjustment =
      read_options.verify_checksums
          ? BlobLogRecord::CalculateAdjustmentForRecordHeader(key_size)
          : 0;
  assert(offset >= adjustment);

  const uint64_t record_offset = offset - adjustment;
  const uint64_t record_size = value_size + adjustment;

  Slice record_slice;
  Buffer buf;
  AlignedBuf aligned_buf;

  bool prefetched = false;

  if (prefetch_buffer &&
      prefetch_buffer->CompactionReadFits(
          file_reader_->file()->GetRequiredBufferAlignment(), record_size)) {
    Status s;
    constexpr bool for_compaction = true;

    IOOptions io_options;
    s = file_reader_->PrepareIOOptions(read_options, io_options);
    if (!s.ok()) {
      return s;
    }
    if (statistics_ && prefetch_buffer->IsCompactionRangeResident(
                           record_offset, record_size)) {
      RecordTick(statistics_, BLOB_DB_GC_PREFETCH_RESIDENT_HITS);
    }
    prefetched = prefetch_buffer->TryReadFromCache(
        io_options, file_reader_.get(), record_offset,
        static_cast<size_t>(record_size), &record_slice, &s, for_compaction);
    if (!s.ok()) {
      return s;
    }
  }

  if (!prefetched) {
    TEST_SYNC_POINT("BlobFileReader::GetBlob:ReadFromFile");
    PERF_COUNTER_ADD(blob_read_count, 1);
    PERF_COUNTER_ADD(blob_read_byte, record_size);
    PERF_TIMER_GUARD(blob_read_time);
    const Status s =
        ReadFromFile(file_reader_.get(), read_options, record_offset,
                     static_cast<size_t>(record_size), statistics_,
                     &record_slice, &buf, &aligned_buf);
    if (!s.ok()) {
      return s;
    }
  }

  TEST_SYNC_POINT_CALLBACK("BlobFileReader::GetBlob:TamperWithResult",
                           &record_slice);

  if (read_options.verify_checksums) {
    const Status s = VerifyBlob(record_slice, user_key, value_size);
    if (!s.ok()) {
      return s;
    }
  }

  const Slice value_slice(record_slice.data() + adjustment, value_size);

  {
    const Status s = UncompressBlobIfNeeded(
        value_slice, compression_type, allocator, clock_, statistics_, result);
    if (!s.ok()) {
      return s;
    }
  }

  if (bytes_read) {
    *bytes_read = record_size;
  }

  return Status::OK();
}

void BlobFileReader::MultiGetBlob(
    const ReadOptions& read_options, MemoryAllocator* allocator,
    autovector<std::pair<BlobReadRequest*, std::unique_ptr<BlobContents>>>&
        blob_reqs,
    uint64_t* bytes_read, bool adaptive, bool parallel_multi_read) const {
  assert(!blob_reqs.empty());
  assert(blob_reqs.size() <= MultiGetContext::MAX_BATCH_SIZE);

  std::vector<BlobRecordRead> records;
  records.reserve(blob_reqs.size());
  for (auto& [req, contents] : blob_reqs) {
    const size_t key_size = req->user_key->size();
    if (!IsValidBlobOffset(req->offset, key_size, req->len, file_size_)) {
      *req->status = Status::Corruption("Invalid blob offset");
      continue;
    }
    if (req->compression != compression_type_) {
      *req->status =
          Status::Corruption("Compression type mismatch when reading a blob");
      continue;
    }
    const size_t adjustment =
        read_options.verify_checksums
            ? BlobLogRecord::CalculateAdjustmentForRecordHeader(key_size)
            : 0;
    records.push_back({req, &contents, req->offset - adjustment,
                       req->len + adjustment, adjustment});
  }
  if (records.empty()) {
    return;
  }
  std::stable_sort(records.begin(), records.end(),
                   [](const BlobRecordRead& lhs, const BlobRecordRead& rhs) {
                     return lhs.offset < rhs.offset;
                   });

  std::vector<FSReadRequest> windows;
  windows.reserve(records.size());
  const bool direct_io = file_reader_->use_direct_io();
  const size_t alignment =
      direct_io ? file_reader_->file()->GetRequiredBufferAlignment() : 1;
  // Keep the speculative reservation valid on filesystems with unusual
  // direct-I/O alignment. The demand path still supports the file.
  if (adaptive && alignment > 4096) {
    for (auto& record : records) {
      record.request->batch_read->read_on_demand = true;
    }
    return;
  }
  const bool coalesce =
      adaptive && (!read_options.adaptive_blob_scan ||
                   BlobScanStudy::Get().scan_coalesce);
  PlanBlobReads(&records, coalesce, alignment, &windows);
  if (adaptive) {
    TEST_SYNC_POINT_CALLBACK("BlobFileReader::AdaptiveRead:Windows", &windows);
  }

  size_t total_len = 0;
  for (const auto& window : windows) {
    total_len += window.len;
  }
  RecordTick(statistics_, BLOB_DB_BLOB_FILE_BYTES_READ, total_len);
  PERF_COUNTER_ADD(blob_read_count, windows.size());
  PERF_COUNTER_ADD(blob_read_byte, total_len);

  auto storage = std::make_shared<BlobReadStorage>();
  if (!direct_io) {
    storage->scratch.reset(new char[total_len]);
    size_t pos = 0;
    for (auto& window : windows) {
      window.scratch = storage->scratch.get() + pos;
      pos += window.len;
    }
  } else {
    for (auto& window : windows) {
      window.scratch = nullptr;
    }
  }

  const bool publish =
      adaptive && records.front().request->batch_read->on_ready;
  const auto fix_mapped_buffer = [adaptive, direct_io](FSReadRequest& window) {
    if (adaptive && !direct_io && window.status.ok() &&
        !window.result.empty() && window.result.data() != window.scratch) {
      // A memory-mapped reader can return a slice owned by the file.
      std::memcpy(window.scratch, window.result.data(), window.result.size());
      window.result = Slice(window.scratch, window.result.size());
    }
  };
  const auto finish_record = [&](const BlobRecordRead& record) -> size_t {
    const auto& window = windows[record.window];
    BlobReadRequest& req = *record.request;
    *req.status = window.status;
    if (!req.status->ok()) {
      return 0;
    }
    const size_t pos = static_cast<size_t>(record.offset - window.offset);
    if (pos > window.result.size() ||
        record.length > window.result.size() - pos) {
      *req.status = Status::Corruption("Failed to read data from blob file");
      return 0;
    }
    Slice record_slice(window.result.data() + pos, record.length);
    const bool defer_checksum =
        req.batch_read != nullptr && req.batch_read->defer_checksum;
    if (read_options.verify_checksums && !defer_checksum) {
      *req.status = VerifyBlob(record_slice, *req.user_key, req.len);
      if (!req.status->ok()) {
        return 0;
      }
    }

    Slice value_slice(record_slice.data() + record.adjustment, req.len);
    if (req.batch_read != nullptr) {
      req.batch_read->storage = storage;
      req.batch_read->payload = value_slice;
      req.batch_read->bytes_read = record.length;
      if (read_options.verify_checksums && defer_checksum) {
        req.batch_read->unverified_record = record_slice;
      }
    } else {
      *req.status =
          UncompressBlobIfNeeded(value_slice, compression_type_, allocator,
                                 clock_, statistics_, record.contents);
    }
    return req.status->ok() ? record.length : 0;
  };

  TEST_SYNC_POINT("BlobFileReader::MultiGetBlob:ReadFromFile");
  IOOptions opts;
  Status status = file_reader_->PrepareIOOptions(read_options, opts);
  if (status.ok() && publish) {
    // The v9.1.1 MultiRead interface returns only after all requests finish.
    // Use per-span tasks to make the results of each physical read visible.
    if (direct_io) {
      storage->individually_aligned.resize(windows.size());
    }
    std::vector<size_t> begin(windows.size() + 1, records.size());
    for (size_t i = records.size(); i != 0; --i) {
      begin[records[i - 1].window] = i - 1;
    }
    std::vector<size_t> finished(windows.size());
    RunBlobReads(
        windows.size(),
        [&](size_t i) {
          auto& window = windows[i];
          window.status = file_reader_->Read(
              opts, window.offset, window.len, &window.result, window.scratch,
              direct_io ? &storage->individually_aligned[i] : nullptr);
          fix_mapped_buffer(window);
          for (size_t j = begin[i]; j < begin[i + 1]; ++j) {
            finished[i] += finish_record(records[j]);
            records[j].request->batch_read->Publish();
          }
        },
        /*first_in_order=*/true, read_options.blob_scan_worker_loop);
    if (bytes_read) {
      *bytes_read = 0;
      for (size_t n : finished) {
        *bytes_read += n;
      }
    }
    return;
  }

  if (status.ok()) {
    if (adaptive && (!parallel_multi_read || windows.size() == 1)) {
      if (direct_io) {
        storage->individually_aligned.resize(windows.size());
      }
      RunBlobReads(windows.size(), [&](size_t i) {
        auto& window = windows[i];
        window.status = file_reader_->Read(
            opts, window.offset, window.len, &window.result, window.scratch,
            direct_io ? &storage->individually_aligned[i] : nullptr);
      });
    } else {
      status = file_reader_->MultiRead(opts, windows.data(), windows.size(),
                                       direct_io ? &storage->aligned : nullptr);
    }
  }
  if (!status.ok()) {
    for (auto& window : windows) {
      window.status.PermitUncheckedError();
    }
    for (auto& record : records) {
      *record.request->status = status;
    }
    return;
  }

  for (auto& window : windows) {
    fix_mapped_buffer(window);
  }
  uint64_t total_bytes = 0;
  for (const auto& record : records) {
    total_bytes += finish_record(record);
  }
  if (bytes_read) {
    *bytes_read = total_bytes;
  }
}

Status BlobFileReader::VerifyBlob(const Slice& record_slice,
                                  const Slice& user_key, uint64_t value_size) {
  PERF_TIMER_GUARD(blob_checksum_time);

  BlobLogRecord record;

  const Slice header_slice(record_slice.data(), BlobLogRecord::kHeaderSize);

  {
    const Status s = record.DecodeHeaderFrom(header_slice);
    if (!s.ok()) {
      return s;
    }
  }

  if (record.key_size != user_key.size()) {
    return Status::Corruption("Key size mismatch when reading blob");
  }

  if (record.value_size != value_size) {
    return Status::Corruption("Value size mismatch when reading blob");
  }

  record.key =
      Slice(record_slice.data() + BlobLogRecord::kHeaderSize, record.key_size);
  if (record.key != user_key) {
    return Status::Corruption("Key mismatch when reading blob");
  }

  record.value = Slice(record.key.data() + record.key_size, value_size);

  {
    TEST_SYNC_POINT_CALLBACK("BlobFileReader::VerifyBlob:CheckBlobCRC",
                             &record);

    const Status s = record.CheckBlobCRC();
    if (!s.ok()) {
      return s;
    }
  }

  return Status::OK();
}

Status BlobFileReader::UncompressBlobIfNeeded(
    const Slice& value_slice, CompressionType compression_type,
    MemoryAllocator* allocator, SystemClock* clock, Statistics* statistics,
    std::unique_ptr<BlobContents>* result) {
  assert(result);

  if (compression_type == kNoCompression) {
    BlobContentsCreator::Create(result, nullptr, value_slice, kNoCompression,
                                allocator);
    return Status::OK();
  }

  UncompressionContext context(compression_type);
  UncompressionInfo info(context, UncompressionDict::GetEmptyDict(),
                         compression_type);

  size_t uncompressed_size = 0;
  constexpr uint32_t compression_format_version = 2;

  CacheAllocationPtr output;

  {
    PERF_TIMER_GUARD(blob_decompress_time);
    StopWatch stop_watch(clock, statistics, BLOB_DB_DECOMPRESSION_MICROS);
    output = UncompressData(info, value_slice.data(), value_slice.size(),
                            &uncompressed_size, compression_format_version,
                            allocator);
  }

  TEST_SYNC_POINT_CALLBACK(
      "BlobFileReader::UncompressBlobIfNeeded:TamperWithResult", &output);

  if (!output) {
    return Status::Corruption("Unable to uncompress blob");
  }

  result->reset(new BlobContents(std::move(output), uncompressed_size));

  return Status::OK();
}

}  // namespace ROCKSDB_NAMESPACE
