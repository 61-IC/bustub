//===----------------------------------------------------------------------===//
//
//                         BusTub
//
// page_guard.cpp
//
// Identification: src/storage/page/page_guard.cpp
//
// Copyright (c) 2015-2025, Carnegie Mellon University Database Group
//
//===----------------------------------------------------------------------===//
#include "storage/page/page_guard.h"
#include "buffer/buffer_pool_manager.h"
#include "common/macros.h"

namespace bustub {

// ==================== ReadPageGuard ====================

ReadPageGuard::ReadPageGuard(page_id_t page_id, std::shared_ptr<FrameHeader> frame,
                             std::shared_ptr<ArcReplacer> replacer, std::shared_ptr<std::mutex> bpm_latch,
                             std::shared_ptr<DiskScheduler> disk_scheduler)
    : page_id_(page_id),
      frame_(std::move(frame)),
      replacer_(std::move(replacer)),
      bpm_latch_(std::move(bpm_latch)),
      disk_scheduler_(std::move(disk_scheduler)),
      is_valid_(true) {}

ReadPageGuard::ReadPageGuard(ReadPageGuard &&that) noexcept
    : page_id_(that.page_id_),
      frame_(std::move(that.frame_)),
      replacer_(std::move(that.replacer_)),
      bpm_latch_(std::move(that.bpm_latch_)),
      disk_scheduler_(std::move(that.disk_scheduler_)),
      is_valid_(that.is_valid_) {
  that.is_valid_ = false;
}

auto ReadPageGuard::operator=(ReadPageGuard &&that) noexcept -> ReadPageGuard & {
  if (this != &that) {
    Drop();
    page_id_ = that.page_id_;
    frame_ = std::move(that.frame_);
    replacer_ = std::move(that.replacer_);
    bpm_latch_ = std::move(that.bpm_latch_);
    disk_scheduler_ = std::move(that.disk_scheduler_);
    is_valid_ = that.is_valid_;
    that.is_valid_ = false;
  }
  return *this;
}

auto ReadPageGuard::GetPageId() const -> page_id_t { return page_id_; }

auto ReadPageGuard::GetData() const -> const char * {
  if (!is_valid_ || !frame_) return nullptr;
  return frame_->GetData();
}

auto ReadPageGuard::IsDirty() const -> bool {
  if (!is_valid_ || !frame_) return false;
  return frame_->is_dirty_;
}

void ReadPageGuard::Flush() {
  if (!is_valid_ || !frame_) return;
  if (frame_->is_dirty_) {
    std::vector<DiskRequest> requests;
    DiskRequest req;
    req.is_write_ = true;
    req.data_ = frame_->GetDataMut();
    req.page_id_ = page_id_;
    auto promise = disk_scheduler_->CreatePromise();
    req.callback_ = std::move(promise);
    requests.push_back(std::move(req));
    disk_scheduler_->Schedule(requests);
    frame_->is_dirty_ = false;
  }
}

void ReadPageGuard::Drop() {
  if (!is_valid_) return;
  if (frame_) {
    frame_->pin_count_.fetch_sub(1);
    {
      std::lock_guard<std::mutex> lock(*bpm_latch_);
      if (frame_->pin_count_.load() == 0) {
        replacer_->SetEvictable(frame_->frame_id_, true);
      }
    }
  }
  is_valid_ = false;
}

ReadPageGuard::~ReadPageGuard() { Drop(); }

// ==================== WritePageGuard ====================

WritePageGuard::WritePageGuard(page_id_t page_id, std::shared_ptr<FrameHeader> frame,
                               std::shared_ptr<ArcReplacer> replacer, std::shared_ptr<std::mutex> bpm_latch,
                               std::shared_ptr<DiskScheduler> disk_scheduler)
    : page_id_(page_id),
      frame_(std::move(frame)),
      replacer_(std::move(replacer)),
      bpm_latch_(std::move(bpm_latch)),
      disk_scheduler_(std::move(disk_scheduler)),
      is_valid_(true) {}

WritePageGuard::WritePageGuard(WritePageGuard &&that) noexcept
    : page_id_(that.page_id_),
      frame_(std::move(that.frame_)),
      replacer_(std::move(that.replacer_)),
      bpm_latch_(std::move(that.bpm_latch_)),
      disk_scheduler_(std::move(that.disk_scheduler_)),
      is_valid_(that.is_valid_) {
  that.is_valid_ = false;
}

auto WritePageGuard::operator=(WritePageGuard &&that) noexcept -> WritePageGuard & {
  if (this != &that) {
    Drop();
    page_id_ = that.page_id_;
    frame_ = std::move(that.frame_);
    replacer_ = std::move(that.replacer_);
    bpm_latch_ = std::move(that.bpm_latch_);
    disk_scheduler_ = std::move(that.disk_scheduler_);
    is_valid_ = that.is_valid_;
    that.is_valid_ = false;
  }
  return *this;
}

auto WritePageGuard::GetPageId() const -> page_id_t { return page_id_; }

auto WritePageGuard::GetData() const -> const char * {
  if (!is_valid_ || !frame_) return nullptr;
  return frame_->GetData();
}

auto WritePageGuard::GetDataMut() -> char * {
  if (!is_valid_ || !frame_) return nullptr;
  frame_->is_dirty_ = true;
  return frame_->GetDataMut();
}

auto WritePageGuard::IsDirty() const -> bool {
  if (!is_valid_ || !frame_) return false;
  return frame_->is_dirty_;
}

void WritePageGuard::Flush() {
  if (!is_valid_ || !frame_) return;
  if (frame_->is_dirty_) {
    std::vector<DiskRequest> requests;
    DiskRequest req;
    req.is_write_ = true;
    req.data_ = frame_->GetDataMut();
    req.page_id_ = page_id_;
    auto promise = disk_scheduler_->CreatePromise();
    req.callback_ = std::move(promise);
    requests.push_back(std::move(req));
    disk_scheduler_->Schedule(requests);
    frame_->is_dirty_ = false;
  }
}

void WritePageGuard::Drop() {
  if (!is_valid_) return;
  if (frame_) {
    frame_->pin_count_.fetch_sub(1);
    {
      std::lock_guard<std::mutex> lock(*bpm_latch_);
      if (frame_->pin_count_.load() == 0) {
        replacer_->SetEvictable(frame_->frame_id_, true);
      }
    }
  }
  is_valid_ = false;
}

WritePageGuard::~WritePageGuard() { Drop(); }

}  // namespace bustub
