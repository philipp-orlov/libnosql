// Copyright (c) 2026 Philipp Orlov
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <vector>

#include "nosql/internal/format.hpp"

namespace nosql::internal {

struct PageRun
{
    PageNo first = 0;
    std::uint64_t count = 0;  ///< always >= 1 for live runs
};

/// Sorted, disjoint, maximally coalesced list of free page runs [first, first + count).
/// Keeps single-page pops O(1) via `head_` without shifting elements, and cuts
/// in-memory free-list footprint by orders of magnitude on large stores.
class PageRunList
{
public:
    bool empty() const noexcept { return pageCount_ == 0; }
    std::size_t pageCount() const noexcept { return pageCount_; }
    std::size_t runCount() const noexcept { return runs_.size() - head_; }
    const PageRun* runsData() const noexcept { return runs_.data() + head_; }
    std::size_t capacityBytes() const noexcept { return runs_.capacity() * sizeof(PageRun); }

    void clear() noexcept
    {
        runs_.clear();
        head_ = 0;
        pageCount_ = 0;
    }

    void release() noexcept
    {
        std::vector<PageRun>().swap(runs_);
        head_ = 0;
        pageCount_ = 0;
    }

    void reserveRuns(std::size_t n)
    {
        if (n <= runs_.capacity())
            return;
        const std::size_t floor = n <= 16 ? std::size_t(16) : std::size_t(512);
        runs_.reserve(std::max(n, std::max(floor, runs_.capacity() * 2)));
    }

    void swap(PageRunList& other) noexcept
    {
        runs_.swap(other.runs_);
        std::swap(head_, other.head_);
        std::swap(pageCount_, other.pageCount_);
    }

    /// Append a run; coalesces with the tail when strictly contiguous.
    void pushRaw(PageNo first, std::uint64_t count = 1)
    {
        if (!count)
            return;
        if (runs_.size() > head_ && runs_.back().first + runs_.back().count == first) {
            runs_.back().count += count;
        } else {
            if (runs_.size() == runs_.capacity())
                reserveRuns(runs_.size() + 1);
            runs_.push_back(PageRun{first, count});
        }
        pageCount_ += std::size_t(count);
    }

    /// Append a run keeping the list normalized when the new run is sorted after tail.
    void pushCoalescing(PageNo first, std::uint64_t count = 1)
    {
        if (!count)
            return;
        if (runs_.size() > head_) {
            PageRun& back = runs_.back();
            const PageNo be = back.first + back.count;
            if (first <= be) {
                const PageNo ne = first + count;
                if (ne > be) {
                    const std::uint64_t add = ne - be;
                    back.count += add;
                    pageCount_ += std::size_t(add);
                }
                return;
            }
        }
        if (runs_.size() == runs_.capacity())
            reserveRuns(runs_.size() + 1);
        runs_.push_back(PageRun{first, count});
        pageCount_ += std::size_t(count);
    }

    /// Copy all live runs from `other` into `this`, growing geometrically.
    void assignGrowing(const PageRunList& other)
    {
        const std::size_t n = other.runCount();
        reserveRuns(n);
        runs_.assign(other.runsData(), other.runsData() + n);
        head_ = 0;
        pageCount_ = other.pageCount_;
    }

    /// Sort, deduplicate, and coalesce all runs in [head_..end), resetting head_ to 0.
    void normalize() noexcept
    {
        if (head_ > 0) {
            runs_.erase(runs_.begin(), runs_.begin() + std::ptrdiff_t(head_));
            head_ = 0;
        }
        if (runs_.empty()) {
            pageCount_ = 0;
            return;
        }
        std::sort(runs_.begin(), runs_.end(), [](const PageRun& a, const PageRun& b) {
            return a.first < b.first || (a.first == b.first && a.count > b.count);
        });
        std::size_t out = 0;
        std::size_t total = 0;
        for (std::size_t i = 0; i < runs_.size(); ++i) {
            const PageNo s = runs_[i].first;
            const PageNo e = s + runs_[i].count;
            if (out == 0) {
                runs_[out++] = runs_[i];
                total += std::size_t(runs_[i].count);
                continue;
            }
            PageRun& prev = runs_[out - 1];
            const PageNo pe = prev.first + prev.count;
            if (s <= pe) {
                if (e > pe) {
                    const std::uint64_t add = e - pe;
                    prev.count += add;
                    total += std::size_t(add);
                }
            } else {
                runs_[out++] = runs_[i];
                total += std::size_t(runs_[i].count);
            }
        }
        runs_.resize(out);
        pageCount_ = total;
    }

    /// Merge normalized `other` into normalized `this` via `scratch` (swaps into `this`).
    void mergeWith(const PageRunList& other, PageRunList& scratch)
    {
        if (other.empty())
            return;
        if (empty()) {
            assignGrowing(other);
            return;
        }
        scratch.clear();
        scratch.reserveRuns(runCount() + other.runCount());
        const PageRun* a = runsData();
        const PageRun* ae = a + runCount();
        const PageRun* b = other.runsData();
        const PageRun* be = b + other.runCount();
        while (a < ae || b < be) {
            const PageRun next = (b >= be || (a < ae && a->first <= b->first)) ? *a++ : *b++;
            scratch.pushCoalescing(next.first, next.count);
        }
        swap(scratch);
    }

    /// Build sorted, deduplicated, coalesced union of normalized `a` and `b` into `this`.
    void unionOf(const PageRunList& a, const PageRunList& b)
    {
        clear();
        reserveRuns(a.runCount() + b.runCount());
        const PageRun* pa = a.runsData();
        const PageRun* ae = pa + a.runCount();
        const PageRun* pb = b.runsData();
        const PageRun* be = pb + b.runCount();
        while (pa < ae || pb < be) {
            const PageRun next = (pb >= be || (pa < ae && pa->first <= pb->first)) ? *pa++ : *pb++;
            pushCoalescing(next.first, next.count);
        }
    }

    /// Populate from an unsorted vector of PageNo (sorted/uniqued in place first by caller,
    /// or normalized here).
    void assignPages(const std::vector<PageNo>& sortedUniquePages)
    {
        clear();
        for (const PageNo p : sortedUniquePages)
            pushRaw(p, 1);
    }

    /// O(1) single-page pop from the lowest available run. Caller checks !empty().
    PageNo popOne() noexcept
    {
        PageRun& r = runs_[head_];
        const PageNo p = r.first++;
        --r.count;
        --pageCount_;
        if (r.count == 0)
            ++head_;
        return p;
    }

    /// Carve `want` contiguous pages strictly below `limit` (if limit != kInvalidPage).
    /// When `bestFit` is true, picks the shortest run with count >= want.
    /// Returns kInvalidPage when no suitable run exists.
    PageNo takeContiguous(unsigned want, PageNo limit = kInvalidPage, bool bestFit = false) noexcept
    {
        std::size_t chosen = runs_.size();
        std::uint64_t chosenLen = ~std::uint64_t(0);
        for (std::size_t i = head_; i < runs_.size(); ++i) {
            const PageRun& r = runs_[i];
            if (limit != kInvalidPage && (r.first >= limit || want > limit - r.first))
                break;
            if (r.count < want)
                continue;
            if (!bestFit || r.count == want) {
                chosen = i;
                break;
            }
            if (r.count < chosenLen) {
                chosen = i;
                chosenLen = r.count;
            }
        }
        if (chosen == runs_.size())
            return kInvalidPage;
        PageRun& r = runs_[chosen];
        const PageNo p = r.first;
        r.first += want;
        r.count -= want;
        pageCount_ -= want;
        if (r.count == 0) {
            if (chosen == head_)
                ++head_;
            else
                runs_.erase(runs_.begin() + std::ptrdiff_t(chosen));
        }
        return p;
    }

    /// Count pages strictly below `limit`.
    std::size_t freeBelow(PageNo limit) const noexcept
    {
        std::size_t total = 0;
        for (std::size_t i = head_; i < runs_.size(); ++i) {
            const PageRun& r = runs_[i];
            if (r.first >= limit)
                break;
            const std::uint64_t end = r.first + r.count;
            total += std::size_t((end < limit ? end : limit) - r.first);
        }
        return total;
    }

    /// Trim contiguous free pages ending at `lastPgno` (keeping page >= 2).
    std::uint64_t cutTail(PageNo& lastPgno) noexcept
    {
        std::uint64_t cut = 0;
        while (runs_.size() > head_ && lastPgno > 1) {
            PageRun& r = runs_.back();
            const PageNo end = r.first + r.count - 1;
            if (end != lastPgno)
                break;
            const PageNo floor = r.first > 1 ? r.first : PageNo(2);
            if (floor > lastPgno)
                break;
            const std::uint64_t take = lastPgno - floor + 1;
            r.count -= take;
            pageCount_ -= std::size_t(take);
            lastPgno -= take;
            cut += take;
            if (r.count == 0)
                runs_.pop_back();
            else
                break;
        }
        return cut;
    }

    /// Call fn(pageNo) for each individual page in order.
    template <class Fn>
    void forEachPage(Fn&& fn) const
    {
        for (std::size_t i = head_; i < runs_.size(); ++i) {
            const PageRun& r = runs_[i];
            for (std::uint64_t k = 0; k < r.count; ++k)
                fn(r.first + k);
        }
    }

    /// Check predicate on every individual page in order.
    template <class Pred>
    bool allPages(Pred&& pred) const
    {
        for (std::size_t i = head_; i < runs_.size(); ++i) {
            const PageRun& r = runs_[i];
            for (std::uint64_t k = 0; k < r.count; ++k)
                if (!pred(r.first + k))
                    return false;
        }
        return true;
    }

    /// Cursor yielding chunks of up to `chunkPages` pages across run boundaries.
    struct ChunkCursor
    {
        const PageRun* runs = nullptr;
        std::size_t count = 0;
        std::size_t idx = 0;
        std::uint64_t off = 0;

        std::size_t nextChunk(std::size_t maxPages, PageRun* outRuns, std::size_t& outPages) noexcept
        {
            std::size_t outCount = 0;
            outPages = 0;
            while (idx < count && outPages < maxPages) {
                const PageRun& r = runs[idx];
                const std::uint64_t avail = r.count - off;
                const std::uint64_t take =
                    std::min<std::uint64_t>(avail, std::uint64_t(maxPages - outPages));
                outRuns[outCount++] = PageRun{r.first + off, take};
                outPages += std::size_t(take);
                off += take;
                if (off == r.count) {
                    ++idx;
                    off = 0;
                }
            }
            return outCount;
        }
    };

    ChunkCursor chunkCursor() const noexcept { return ChunkCursor{runsData(), runCount(), 0, 0}; }

private:
    std::vector<PageRun> runs_;
    std::size_t head_ = 0;
    std::size_t pageCount_ = 0;
};

}  // namespace nosql::internal
