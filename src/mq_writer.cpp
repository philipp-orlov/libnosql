// Copyright (c) 2026 Philipp Orlov
// SPDX-License-Identifier: Apache-2.0

#include "nosql/internal/mq_writer.hpp"

#include <algorithm>

namespace nosql::internal {

MqWriter::MqWriter(CommitFn commit, std::size_t maxBatch, std::chrono::microseconds linger,
                   std::size_t byteLimit)
    : commit_(std::move(commit)), maxBatch_(maxBatch ? maxBatch : 1), linger_(linger), byteLimit_(byteLimit)
{
    thread_ = std::thread([this] { run(); });
}

MqWriter::~MqWriter()
{
    {
        std::lock_guard<std::mutex> lk(mtx_);
        stop_ = true;
    }
    work_.notify_all();
    if (thread_.joinable())
        thread_.join();
}

std::uint64_t MqWriter::submit(Slice body, std::string_view correlationId, bool external)
{
    Item item;
    item.body = body;
    item.correlationId = correlationId;
    item.external = external;

    {
        std::unique_lock<std::mutex> lk(mtx_);
        if (stop_)
            throw Error(ErrorCode::BadTransaction, "queue writer is shutting down");
        const auto bytes = item.body.size() + item.correlationId.size();
        if (bytes > byteLimit_ || pendingBytes_ > byteLimit_ - bytes)
            throw Error(ErrorCode::Busy, "queue intake byte limit exceeded");
        if (tail_)
            tail_->next = &item;
        else
            head_ = &item;
        tail_ = &item;
        ++intakeCount_;
        pendingBytes_ += bytes;
        work_.notify_one();
        item.cv.wait(lk, [&] { return item.done; });
    }
    if (item.err)
        std::rethrow_exception(item.err);
    return item.sequence;
}

void MqWriter::run()
{
    std::vector<Item*> batch;
    batch.reserve(maxBatch_);
    for (;;) {
        {
            std::unique_lock<std::mutex> lk(mtx_);
            work_.wait(lk, [&] { return stop_ || head_ != nullptr; });
            if (!head_) {
                if (stop_)
                    return;
                continue;
            }
            // Linger only while the batch is still small and more may be
            // coming; a full batch or a shutdown goes straight out.
            if (intakeCount_ < maxBatch_ && !stop_ && linger_.count() > 0)
                work_.wait_for(lk, linger_, [&] { return stop_ || intakeCount_ >= maxBatch_; });

            const std::size_t take = std::min(maxBatch_, intakeCount_);
            batch.clear();
            for (std::size_t i = 0; i < take; ++i) {
                Item* cur = head_;
                head_ = cur->next;
                cur->next = nullptr;
                batch.push_back(cur);
            }
            if (!head_)
                tail_ = nullptr;
            intakeCount_ -= take;
        }

        std::exception_ptr err;
        try {
            commit_(batch.data(), batch.size());
        } catch (...) {
            err = std::current_exception();
        }

        {
            std::lock_guard<std::mutex> lk(mtx_);
            for (Item* item : batch) {
                pendingBytes_ -= item->body.size() + item->correlationId.size();
                item->err = err;
                item->done = true;
                item->cv.notify_one();
            }
        }
        batch.clear();
    }
}

}  // namespace nosql::internal
