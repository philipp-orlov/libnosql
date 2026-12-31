// Copyright (c) 2026 Philipp Orlov
// SPDX-License-Identifier: Apache-2.0

// Group commit for the message queue: many sends, one transaction, one fsync.
#pragma once

#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <exception>
#include <functional>
#include <mutex>
#include <string_view>
#include <thread>
#include <vector>

#include "nosql/error.hpp"
#include "nosql/slice.hpp"

namespace nosql::internal {

/// One dedicated writer thread drains an intrusive FIFO queue and commits
/// everything it finds in a single transaction, then wakes only the producers
/// whose items were in that batch. Producers wait on a stack-allocated Item so
/// group commit copies neither the body nor the correlation id.
class MqWriter
{
public:
    struct Item
    {
        Slice body;
        std::string_view correlationId;
        bool external = false;
        std::uint64_t sequence = 0;  ///< filled in by the commit callback
        std::exception_ptr err;
        std::condition_variable cv;
        Item* next = nullptr;
        bool done = false;
    };
    /// Writes the batch inside one transaction and commits it. Setting each
    /// item's `sequence` is the callback's job; throwing fails the whole batch.
    using CommitFn = std::function<void(Item* const*, std::size_t)>;

    MqWriter(CommitFn commit, std::size_t maxBatch, std::chrono::microseconds linger,
             std::size_t byteLimit);
    ~MqWriter();

    MqWriter(const MqWriter&) = delete;
    MqWriter& operator=(const MqWriter&) = delete;

    /// Blocks until the batch containing this message is durable. Rethrows
    /// whatever the batch's commit threw.
    std::uint64_t submit(Slice body, std::string_view correlationId, bool external);

private:
    void run();

    CommitFn commit_;
    std::size_t maxBatch_;
    std::chrono::microseconds linger_;
    std::size_t byteLimit_, pendingBytes_ = 0;

    std::mutex mtx_;
    std::condition_variable work_;  ///< the writer waits here
    Item* head_ = nullptr;
    Item* tail_ = nullptr;
    std::size_t intakeCount_ = 0;
    bool stop_ = false;
    std::thread thread_;
};

}  // namespace nosql::internal
