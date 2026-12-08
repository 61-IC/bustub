// :bustub-keep-private:
//===----------------------------------------------------------------------===//
//
//                         BusTub
//
// arc_replacer.cpp
//
// Identification: src/buffer/arc_replacer.cpp
//
// Copyright (c) 2015-2025, Carnegie Mellon University Database Group
//
//===----------------------------------------------------------------------===//
#include "buffer/arc_replacer.h"
#include <optional>
#include "common/config.h"
#include "common/exception.h"

namespace bustub {

ArcReplacer::ArcReplacer(size_t num_frames) : replacer_size_(num_frames) {}

auto ArcReplacer::Evict() -> std::optional<frame_id_t> {
  std::lock_guard<std::mutex> lock(latch_);
  
  bool try_mru = (mru_.size() >= mru_target_size_);
  
  auto evict_from_list = [&](std::list<frame_id_t>& lst, std::list<page_id_t>& ghost) -> std::optional<frame_id_t> {
    for (auto it = lst.rbegin(); it != lst.rend(); ++it) {
      frame_id_t fid = *it;
      auto& entry = alive_map_[fid];
      if (entry->evictable_) {
        page_id_t pid = entry->page_id_;
        entry->arc_status_ = (&lst == &mru_) ? ArcStatus::MRU_GHOST : ArcStatus::MFU_GHOST;
        ghost.push_front(pid);
        ghost_map_[pid] = entry;
        alive_map_.erase(fid);
        lst.erase(std::next(it).base());
        curr_size_--;
        return fid;
      }
    }
    return std::nullopt;
  };
  
  std::optional<frame_id_t> result;
  if (try_mru) {
    result = evict_from_list(mru_, mru_ghost_);
    if (!result) result = evict_from_list(mfu_, mfu_ghost_);
  } else {
    result = evict_from_list(mfu_, mfu_ghost_);
    if (!result) result = evict_from_list(mru_, mru_ghost_);
  }
  
  return result;
}

void ArcReplacer::RecordAccess(frame_id_t frame_id, page_id_t page_id, [[maybe_unused]] AccessType access_type) {
  std::lock_guard<std::mutex> lock(latch_);
  
  // Case 1: Hit in MRU or MFU
  if (alive_map_.count(frame_id)) {
    auto& entry = alive_map_[frame_id];
    entry->page_id_ = page_id; // ensure sync
    if (entry->arc_status_ == ArcStatus::MRU) {
      mru_.remove(frame_id);
    } else if (entry->arc_status_ == ArcStatus::MFU) {
      mfu_.remove(frame_id);
    }
    entry->arc_status_ = ArcStatus::MFU;
    mfu_.push_front(frame_id);
    return;
  }
  
  // Case 2: Hit in MRU ghost
  if (ghost_map_.count(page_id) && ghost_map_[page_id]->arc_status_ == ArcStatus::MRU_GHOST) {
    size_t delta = (mru_ghost_.size() >= mfu_ghost_.size()) ? 1 : (mfu_ghost_.size() / mru_ghost_.size());
    mru_target_size_ = std::min(mru_target_size_ + delta, replacer_size_);
    
    auto entry = ghost_map_[page_id];
    mru_ghost_.remove(page_id);
    ghost_map_.erase(page_id);
    entry->arc_status_ = ArcStatus::MFU;
    entry->frame_id_ = frame_id;
    alive_map_[frame_id] = entry;
    mfu_.push_front(frame_id);
    return;
  }
  
  // Case 3: Hit in MFU ghost
  if (ghost_map_.count(page_id) && ghost_map_[page_id]->arc_status_ == ArcStatus::MFU_GHOST) {
    size_t delta = (mfu_ghost_.size() >= mru_ghost_.size()) ? 1 : (mru_ghost_.size() / mfu_ghost_.size());
    if (mru_target_size_ >= delta) mru_target_size_ -= delta;
    else mru_target_size_ = 0;
    
    auto entry = ghost_map_[page_id];
    mfu_ghost_.remove(page_id);
    ghost_map_.erase(page_id);
    entry->arc_status_ = ArcStatus::MFU;
    entry->frame_id_ = frame_id;
    alive_map_[frame_id] = entry;
    mfu_.push_front(frame_id);
    return;
  }
  
  // Case 4: Complete miss
  if (mru_.size() + mru_ghost_.size() == replacer_size_) {
    if (!mru_ghost_.empty()) {
      page_id_t old = mru_ghost_.back();
      ghost_map_.erase(old);
      mru_ghost_.pop_back();
    }
  } else if (mru_.size() + mru_ghost_.size() + mfu_.size() + mfu_ghost_.size() == 2 * replacer_size_) {
    if (!mfu_ghost_.empty()) {
      page_id_t old = mfu_ghost_.back();
      ghost_map_.erase(old);
      mfu_ghost_.pop_back();
    }
  }
  
  auto entry = std::make_shared<FrameStatus>(page_id, frame_id, false, ArcStatus::MRU);
  alive_map_[frame_id] = entry;
  mru_.push_front(frame_id);
}

void ArcReplacer::SetEvictable(frame_id_t frame_id, bool set_evictable) {
  std::lock_guard<std::mutex> lock(latch_);
  if (alive_map_.count(frame_id) == 0) return;
  auto& entry = alive_map_[frame_id];
  if (entry->evictable_ != set_evictable) {
    entry->evictable_ = set_evictable;
    if (set_evictable) curr_size_++;
    else curr_size_--;
  }
}

void ArcReplacer::Remove(frame_id_t frame_id) {
  std::lock_guard<std::mutex> lock(latch_);
  if (alive_map_.count(frame_id) == 0) return;
  auto& entry = alive_map_[frame_id];
  if (!entry->evictable_) {
    throw Exception("Cannot remove non-evictable frame");
  }
  if (entry->arc_status_ == ArcStatus::MRU) mru_.remove(frame_id);
  else if (entry->arc_status_ == ArcStatus::MFU) mfu_.remove(frame_id);
  alive_map_.erase(frame_id);
  curr_size_--;
}

auto ArcReplacer::Size() -> size_t {
  std::lock_guard<std::mutex> lock(latch_);
  return curr_size_;
}

}  // namespace bustub
