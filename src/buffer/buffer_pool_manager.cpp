//===----------------------------------------------------------------------===//
//
//                         BusTub
//
// buffer_pool_manager.cpp
//
// Identification: src/buffer/buffer_pool_manager.cpp
//
// Copyright (c) 2015-2025, Carnegie Mellon University Database Group
//
//===----------------------------------------------------------------------===//
auto BufferPoolManager::NewPage() -> page_id_t {
  std::lock_guard<std::mutex> lock(*bpm_latch_);
  
  frame_id_t frame_id;
  if (!free_frames_.empty()) {
    frame_id = free_frames_.front();
    free_frames_.pop_front();
  } else {
    auto evicted = replacer_->Evict();
    if (!evicted.has_value()) return INVALID_PAGE_ID;
    frame_id = evicted.value();
    auto &old_frame = frames_[frame_id];
    if (old_frame->is_dirty_) {
      std::vector<DiskRequest> reqs;
      DiskRequest req{true, old_frame->GetDataMut(), old_frame->page_id_, {}};
      req.callback_ = disk_scheduler_->CreatePromise();
      reqs.push_back(std::move(req));
      disk_scheduler_->Schedule(reqs);
    }
    page_table_.erase(old_frame->page_id_);
    old_frame->Reset();
  }
  
  page_id_t page_id = next_page_id_.fetch_add(1);
  auto &frame = frames_[frame_id];
  frame->page_id_ = page_id;
  frame->pin_count_.store(1);
  page_table_[page_id] = frame_id;
  replacer_->RecordAccess(frame_id, page_id);
  replacer_->SetEvictable(frame_id, false);
  
  return page_id;
}

auto BufferPoolManager::CheckedReadPage(page_id_t page_id, AccessType access_type) 
    -> std::optional<ReadPageGuard> {
  std::lock_guard<std::mutex> lock(*bpm_latch_);
  
  if (page_table_.count(page_id)) {
    frame_id_t fid = page_table_[page_id];
    auto &frame = frames_[fid];
    frame->pin_count_.fetch_add(1);
    replacer_->RecordAccess(fid, page_id, access_type);
    replacer_->SetEvictable(fid, false);
    return ReadPageGuard(page_id, frame, replacer_, bpm_latch_, disk_scheduler_);
  }
  
  frame_id_t frame_id;
  if (!free_frames_.empty()) {
    frame_id = free_frames_.front();
    free_frames_.pop_front();
  } else {
    auto evicted = replacer_->Evict();
    if (!evicted.has_value()) return std::nullopt;
    frame_id = evicted.value();
    auto &old = frames_[frame_id];
    if (old->is_dirty_) {
      std::vector<DiskRequest> reqs;
      DiskRequest r{true, old->GetDataMut(), old->page_id_, {}};
      r.callback_ = disk_scheduler_->CreatePromise();
      reqs.push_back(std::move(r));
      disk_scheduler_->Schedule(reqs);
    }
    page_table_.erase(old->page_id_);
    old->Reset();
  }
  
  auto &frame = frames_[frame_id];
  frame->page_id_ = page_id;
  frame->pin_count_.store(1);
  page_table_[page_id] = frame_id;
  replacer_->RecordAccess(frame_id, page_id, access_type);
  replacer_->SetEvictable(frame_id, false);
  
  std::vector<DiskRequest> reqs;
  DiskRequest req{false, frame->GetDataMut(), page_id, {}};
  req.callback_ = disk_scheduler_->CreatePromise();
  reqs.push_back(std::move(req));
  disk_scheduler_->Schedule(reqs);
  
  return ReadPageGuard(page_id, frame, replacer_, bpm_latch_, disk_scheduler_);
}

auto BufferPoolManager::CheckedWritePage(page_id_t page_id, AccessType access_type)
    -> std::optional<WritePageGuard> {
  auto read_guard = CheckedReadPage(page_id, access_type);
  if (!read_guard.has_value()) return std::nullopt;
  auto &frame = read_guard->frame_;
  frame->is_dirty_ = true;
  return WritePageGuard(page_id, frame, replacer_, bpm_latch_, disk_scheduler_);
}

// Similar implementations for DeletePage, Flush*, GetPinCount...
