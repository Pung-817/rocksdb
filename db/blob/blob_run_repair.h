#pragma once

#include <algorithm>
#include <array>
#include <cstdint>

#include "db/blob/blob_index.h"

namespace ROCKSDB_NAMESPACE {

class BlobRunRepair {
 public:
  enum class Mode { kSequential, kCoalesce };

  explicit BlobRunRepair(Mode m) : mode_(m) {}

  uint64_t hidden = 0;
  uint64_t selected = 0;
  uint64_t native = 0;
  uint64_t batches = 0;

  void ObserveHidden(const BlobIndex& x) {
    if (Eligible(x)) ++hidden;
  }

  void ResetHistory() {
    pos_ = size_ = left_ = horizon_ = 0;
  }

  bool Select(const BlobIndex& x, bool mandatory_gc) {
    if (mandatory_gc) ++native;

    if (mandatory_gc || !Eligible(x)) {
      ResetHistory();
      return false;
    }

    files_[pos_] = x.file_number();
    pos_ = (pos_ + 1) % 32;

    if (size_ < 32) ++size_;

    if (left_ == 0) {
      if (size_ < 32 || hidden / 4 - selected < 128) {
        return false;
      }

      int votes = 0;
      for (auto f : files_) {
        if (votes == 0) anchor_ = f;
        votes += f == anchor_ ? 1 : -1;
      }

      int n = CountAnchor();
      if (n < 17 || n > 28) return false;

      left_ = 128;
      horizon_ = 1024;
      ++batches;

    } else if (horizon_ % 32 == 0 &&
               CountAnchor() <= 16) {
      left_ = 0;
      return false;
    }

    bool take = mode_ == Mode::kSequential ||
                x.file_number() != anchor_;

    if (take) {
      ++selected;
      --left_;
    }

    if (--horizon_ == 0) left_ = 0;

    return take;
  }

 private:
  static bool Eligible(const BlobIndex& x) {
    return !x.HasTTL() &&
           !x.IsInlined() &&
           x.file_number() != 0 &&
           x.size() == 1024 &&
           x.compression() == kNoCompression;
  }

  int CountAnchor() const {
    return static_cast<int>(
        std::count(files_.begin(), files_.end(), anchor_));
  }

  const Mode mode_;
  std::array<uint64_t, 32> files_{};
  uint64_t anchor_ = 0;
  int pos_ = 0;
  int size_ = 0;
  int left_ = 0;
  int horizon_ = 0;
};

}  // namespace ROCKSDB_NAMESPACE
