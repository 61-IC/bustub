#include "buffer/arc_replacer.h"

namespace bustub {

ArcReplacer::ArcReplacer(size_t num_frames) : replacer_size_(num_frames) {}

auto ArcReplacer::Size() -> size_t {
  std::lock_guard<std::mutex> guard(latch_);
  return curr_size_;
}

void ArcReplacer::SetEvictable(frame_id_t frame_id, bool set_evictable) {
  std::lock_guard<std::mutex> guard(latch_);
  auto it = alive_map_.find(frame_id);
  if (it == alive_map_.end()) {
    return;
  }
  auto &node = it->second;
  bool old = node->evictable_;
  node->evictable_ = set_evictable;
  if (!old && set_evictable) {
    curr_size_++;
  } else if (old && !set_evictable) {
    curr_size_--;
  }
}

void ArcReplacer::RemoveAliveEntry(frame_id_t frame_id) {
  auto it = alive_map_.find(frame_id);
  if (it == alive_map_.end()) {
    return;
  }
  auto node = it->second;
  if (node->evictable_) {
    curr_size_--;
  }
  // 从 mru_ / mfu_ 链表删掉
  if (node->arc_status_ == ArcStatus::MRU) {
    mru_.erase(node->alive_iter_);
  } else if (node->arc_status_ == ArcStatus::MFU) {
    mfu_.erase(node->alive_iter_);
  }
  alive_map_.erase(it);
}

void ArcReplacer::Remove(frame_id_t frame_id) {
  std::lock_guard<std::mutex> guard(latch_);
  RemoveAliveEntry(frame_id);
}

void ArcReplacer::MoveToGhost(frame_id_t frame_id) {
  auto it = alive_map_.find(frame_id);
  if (it == alive_map_.end()) {
    return;
  }
  auto node = it->second;
  if (node->evictable_) {
    curr_size_--;
  }
  page_id_t page_id = node->page_id_;

  // 从 alive 链表摘除
  if (node->arc_status_ == ArcStatus::MRU) {
    mru_.erase(node->alive_iter_);
    // 转入 MRU_GHOST
    node->arc_status_ = ArcStatus::MRU_GHOST;
    node->frame_id_ = INVALID_FRAME_ID;
    mru_ghost_.push_back(page_id);
    node->ghost_iter_ = std::prev(mru_ghost_.end());
  } else if (node->arc_status_ == ArcStatus::MFU) {
    mfu_.erase(node->alive_iter_);
    // 转入 MFU_GHOST
    node->arc_status_ = ArcStatus::MFU_GHOST;
    node->frame_id_ = INVALID_FRAME_ID;
    mfu_ghost_.push_back(page_id);
    node->ghost_iter_ = std::prev(mfu_ghost_.end());
  }
  alive_map_.erase(it);
  ghost_map_[page_id] = node;
}

void ArcReplacer::AdjustPOnMruGhostHit() {
  size_t mg = mru_ghost_.size();
  size_t fg = mfu_ghost_.size();
  if (mg >= fg) {
    mru_target_size_++;
  } else {
    mru_target_size_ += fg / mg;
  }
  if (mru_target_size_ > replacer_size_) {
    mru_target_size_ = replacer_size_;
  }
}

void ArcReplacer::AdjustPOnMfuGhostHit() {
  size_t mg = mru_ghost_.size();
  size_t fg = mfu_ghost_.size();
  if (fg >= mg) {
    if (mru_target_size_ > 0) mru_target_size_--;
  } else {
    mru_target_size_ -= mg / fg;
  }
  if (mru_target_size_ < 0) {
    mru_target_size_ = 0;
  }
}

void ArcReplacer::RecordAccess(frame_id_t frame_id, page_id_t page_id, AccessType access_type) {
  std::lock_guard<std::mutex> guard(latch_);
  (void)access_type;

  // Case 1: 页面在 alive（MRU / MFU），缓存命中
  auto alive_it = alive_map_.find(frame_id);
  if (alive_it != alive_map_.end()) {
    auto node = alive_it->second;
    // 统一挪到 MFU 头部
    if (node->arc_status_ == ArcStatus::MRU) {
      mru_.erase(node->alive_iter_);
    } else {
      mfu_.erase(node->alive_iter_);
    }
    node->arc_status_ = ArcStatus::MFU;
    mfu_.push_front(frame_id);
    node->alive_iter_ = mfu_.begin();
    return;
  }

  // Case 2: 在 MRU_GHOST 中（伪命中）
  auto ghost_it = ghost_map_.find(page_id);
  if (ghost_it != ghost_map_.end()) {
    auto node = ghost_it->second;
    if (node->arc_status_ == ArcStatus::MRU_GHOST) {
      AdjustPOnMruGhostHit();
      // 从 ghost 移除，转为 alive MFU
      mru_ghost_.erase(node->ghost_iter_);
      ghost_map_.erase(page_id);
      node->arc_status_ = ArcStatus::MFU;
      node->frame_id_ = frame_id;
      mfu_.push_front(frame_id);
      node->alive_iter_ = mfu_.begin();
      alive_map_[frame_id] = node;
      return;
    }
    // Case 3: 在 MFU_GHOST 中（伪命中）
    if (node->arc_status_ == ArcStatus::MFU_GHOST) {
      AdjustPOnMfuGhostHit();
      mfu_ghost_.erase(node->ghost_iter_);
      ghost_map_.erase(page_id);
      node->arc_status_ = ArcStatus::MFU;
      node->frame_id_ = frame_id;
      mfu_.push_front(frame_id);
      node->alive_iter_ = mfu_.begin();
      alive_map_[frame_id] = node;
      return;
    }
  }

  // Case 4: 完全未命中，加入 MRU 头部
  // 4a
  if (mru_.size() + mru_ghost_.size() == replacer_size_) {
    page_id_t evicted_page = mru_ghost_.back();
    mru_ghost_.pop_back();
    ghost_map_.erase(evicted_page);
  }
  // 4b
  else if (mru_.size() + mru_ghost_.size() + mfu_ghost_.size() == 2 * replacer_size_) {
    page_id_t evicted_page = mfu_ghost_.back();
    mfu_ghost_.pop_back();
    ghost_map_.erase(evicted_page);
  }
  // 新建 alive 节点，进入 MRU 前端
  auto new_node = std::make_shared<FrameStatus>(page_id, frame_id, false, ArcStatus::MRU);
  mru_.push_front(frame_id);
  new_node->alive_iter_ = mru_.begin();
  alive_map_[frame_id] = new_node;
}

auto ArcReplacer::Evict() -> std::optional<frame_id_t> {
  std::lock_guard<std::mutex> guard(latch_);
  if (curr_size_ == 0) {
    return std::nullopt;
  }

  bool try_mru_first = (mru_.size() >= mru_target_size_);
  std::optional<frame_id_t> victim = std::nullopt;

  // 第一候选列表
  if (try_mru_first) {
    if (!mru_.empty()) {
      frame_id_t cand = mru_.back();
      if (alive_map_[cand]->evictable_) {
        victim = cand;
      }
    }
  } else {
    if (!mfu_.empty()) {
      frame_id_t cand = mfu_.back();
      if (alive_map_[cand]->evictable_) {
        victim = cand;
      }
    }
  }

  // 第一候选列表没有可驱逐，尝试另一侧
  if (!victim.has_value()) {
    if (try_mru_first) {
      if (!mfu_.empty()) {
        frame_id_t cand = mfu_.back();
        if (alive_map_[cand]->evictable_) {
          victim = cand;
        }
      }
    } else {
      if (!mru_.empty()) {
        frame_id_t cand = mru_.back();
        if (alive_map_[cand]->evictable_) {
          victim = cand;
        }
      }
    }
  }

  if (!victim.has_value()) {
    return std::nullopt;
  }
  frame_id_t fid = victim.value();
  MoveToGhost(fid);
  return fid;
}

}  // namespace bustub
