// Copyright (c) 2026 Philipp Orlov
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <cstddef>
#include <cstdint>
#include <limits>
#include <stdexcept>

#include "base/hash.hpp"
#include "nosql/internal/format.hpp"
#include "nosql/internal/os.hpp"

namespace nosql::internal {

/// Open-addressed page-number -> dirty-buffer map.
///
/// A write transaction inserts one entry per page it copies and looks one up
/// on every single Page access, so this is both the hottest map in the
/// library and the one that would otherwise hand the allocator a node per
/// dirty page -- exactly the small, short-lived, interleaved allocation
/// pattern that fragments a long-running process's heap.
///
/// Backed by a single anonymous VM mapping (slots, occupancy bitmap, and
/// summary bitmap contiguous in one region). Keys are stored as key + 1 so
/// zero-filled OS pages represent empty slots without faulting untouched
/// pages into RSS, and large transactions never touch malloc.
///
/// Linear probing with backward-shift deletion (no tombstones) keeps probe
/// runs short even under heavy insert/erase churn. An occupancy bitmap and
/// summary word ride alongside the slots so visiting or clearing costs the
/// entries held, not the capacity it once grew to.
class PageTable
{
public:
    PageTable() = default;
    PageTable(const PageTable&) = delete;
    PageTable& operator=(const PageTable&) = delete;
    ~PageTable() { release(); }

    bool empty() const noexcept { return size_ == 0; }
    std::size_t size() const noexcept { return size_; }
    std::size_t capacity() const noexcept { return cap_; }
    std::size_t retainedBytes() const noexcept { return mapBytes_; }

    Page* find(PageNo key) const noexcept
    {
        if (size_ == 0 || key == kEmpty)
            return nullptr;
        const PageNo target = key + 1;
        std::size_t i = home(key);
        for (;;) {
            const Slot& s = slots_[i];
            if (s.biasedKey == target)
                return s.val;
            if (s.biasedKey == 0)
                return nullptr;
            i = (i + 1) & mask_;
        }
    }

    /// Counts the changes of what the table holds: equal counts mean the same pages at the same addresses (what a
    /// cached page pointer needs to stay good). Never reset.
    std::uint64_t epoch() const noexcept { return epoch_; }

    void set(PageNo key, Page* val)
    {
        if (key == kEmpty)
            throw std::invalid_argument("invalid page key");
        ++epoch_;
        if (!cap_)
            grow(kInitial);
        const PageNo target = key + 1;
        std::size_t i = home(key);
        for (;;) {
            Slot& s = slots_[i];
            if (s.biasedKey == target) {
                s.val = val;
                return;
            }
            if (s.biasedKey == 0)
                break;
            i = (i + 1) & mask_;
        }
        // Only a new key can exceed the 3/4 load limit.
        if (size_ >= cap_ - cap_ / 4) {
            reserve(size_ + 1);
            i = home(key);
            while (slots_[i].biasedKey != 0)
                i = (i + 1) & mask_;
        }
        slots_[i] = Slot{target, val};
        used_[i >> 6] |= std::uint64_t(1) << (i & 63);
        summary_[i >> 12] |= std::uint64_t(1) << ((i >> 6) & 63);
        ++size_;
    }

    bool erase(PageNo key) noexcept
    {
        if (size_ == 0 || key == kEmpty)
            return false;
        const PageNo target = key + 1;
        std::size_t i = home(key);
        for (;;) {
            if (slots_[i].biasedKey == target)
                break;
            if (slots_[i].biasedKey == 0)
                return false;
            i = (i + 1) & mask_;
        }
        ++epoch_;
        // Backward shift: pull up any later entry whose ideal slot is at or
        // before the hole, so no probe run is ever broken by the removal. Every
        // slot an entry is pulled into stays occupied; only the final hole
        // empties, so only its bit changes.
        std::size_t j = i;
        for (;;) {
            j = (j + 1) & mask_;
            if (slots_[j].biasedKey == 0)
                break;
            const std::size_t k = home(slots_[j].biasedKey - 1);
            const bool stays = (i <= j) ? (i < k && k <= j) : (i < k || k <= j);
            if (stays)
                continue;
            slots_[i] = slots_[j];
            i = j;
        }
        slots_[i] = Slot{};
        const std::size_t w = i >> 6;
        used_[w] &= ~(std::uint64_t(1) << (i & 63));
        if (used_[w] == 0)
            summary_[w >> 6] &= ~(std::uint64_t(1) << (w & 63));
        --size_;
        return true;
    }

    /// Visit every live entry as f(pgno, Page*). Order is unspecified.
    template <class F>
    void forEach(F&& f) const
    {
        if (size_ == 0)
            return;
        for (std::size_t sw = 0; sw < summaryWords_; ++sw) {
            std::uint64_t words = summary_[sw];
            while (words) {
                const std::size_t w = (sw << 6) | lowestBit(words);
                words &= words - 1;
                std::uint64_t bits = used_[w];
                while (bits) {
                    const unsigned b = lowestBit(bits);
                    bits &= bits - 1;
                    const Slot& s = slots_[(w << 6) | b];
                    f(s.biasedKey - 1, s.val);
                }
            }
        }
    }

    /// Size the table up front for `n` entries, so a transaction that knows
    /// roughly how many pages it will dirty never rehashes mid-flight.
    void reserve(std::size_t n)
    {
        if (!n)
            return;
        std::size_t want = cap_ ? cap_ : kInitial;
        constexpr std::size_t kMaxCap = std::numeric_limits<std::size_t>::max() / (sizeof(Slot) + 1);
        while (n > want - want / 4) {
            if (want > kMaxCap / 2)
                throw std::length_error("page table capacity exceeded");
            want *= 2;
        }
        if (want > cap_)
            grow(want);
    }

    /// Empty the table but keep the mapping, so the next transaction reusing
    /// this object allocates nothing.
    void clear() noexcept
    {
        if (size_ == 0)
            return;
        ++epoch_;
        for (std::size_t sw = 0; sw < summaryWords_; ++sw) {
            std::uint64_t words = summary_[sw];
            while (words) {
                const std::size_t w = (sw << 6) | lowestBit(words);
                words &= words - 1;
                std::uint64_t bits = used_[w];
                while (bits) {
                    const unsigned b = lowestBit(bits);
                    bits &= bits - 1;
                    slots_[(w << 6) | b] = Slot{};
                }
                used_[w] = 0;
            }
            summary_[sw] = 0;
        }
        size_ = 0;
    }

    /// Unmap the backing region.
    void release() noexcept
    {
        if (mem_)
            os::unmapMemory(mem_, mapBytes_);
        mem_ = nullptr;
        slots_ = nullptr;
        used_ = nullptr;
        summary_ = nullptr;
        mapBytes_ = 0;
        cap_ = 0;
        summaryWords_ = 0;
        mask_ = 0;
        shift_ = 64;
        size_ = 0;
        ++epoch_;
    }

private:
    static constexpr PageNo kEmpty = kInvalidPage;
    static constexpr std::size_t kInitial = 64;

    struct Slot
    {
        PageNo biasedKey = 0;  ///< 0 = empty; otherwise key + 1
        Page* val = nullptr;
    };

    static unsigned lowestBit(std::uint64_t bits) noexcept
    {
#if defined(__GNUC__) || defined(__clang__)
        return unsigned(__builtin_ctzll(bits));
#else
        unsigned n = 0;
        while (!(bits & 1)) {
            bits >>= 1;
            ++n;
        }
        return n;
#endif
    }

    /// Fibonacci hashing, taking the *high* bits of the product: page numbers
    /// arrive in dense runs, and the low bits of a multiply would preserve
    /// exactly the clustering we are trying to break up.
    std::size_t home(PageNo key) const noexcept
    {
        return std::size_t((key * base::kGoldenRatio64) >> shift_);
    }

    void grow(std::size_t want)
    {
        constexpr std::size_t kMaxSlots = std::numeric_limits<std::size_t>::max() / (sizeof(Slot) + 1);
        if (want > kMaxSlots)
            throw std::length_error("page table capacity exceeded");
        const std::size_t slotsBytes = want * sizeof(Slot);
        const std::size_t usedWords = want / 64;
        const std::size_t usedBytes = usedWords * sizeof(std::uint64_t);
        const std::size_t newSummaryWords = (usedWords + 63) / 64;
        const std::size_t summaryBytes = newSummaryWords * sizeof(std::uint64_t);
        const std::size_t totalBytes = slotsBytes + usedBytes + summaryBytes;

        auto* fresh = static_cast<std::byte*>(os::mapMemory(totalBytes));
        std::byte* oldMem = mem_;
        const std::size_t oldBytes = mapBytes_;
        const Slot* oldSlots = slots_;
        const std::uint64_t* oldUsed = used_;
        const std::size_t oldUsedWords = cap_ / 64;

        mem_ = fresh;
        mapBytes_ = totalBytes;
        slots_ = reinterpret_cast<Slot*>(fresh);
        used_ = reinterpret_cast<std::uint64_t*>(fresh + slotsBytes);
        summary_ = reinterpret_cast<std::uint64_t*>(fresh + slotsBytes + usedBytes);
        cap_ = want;
        summaryWords_ = newSummaryWords;
        mask_ = want - 1;
        unsigned bits = 0;
        while ((std::size_t(1) << bits) < want)
            ++bits;
        shift_ = 64 - bits;
        size_ = 0;

        for (std::size_t w = 0; w < oldUsedWords; ++w) {
            std::uint64_t live = oldUsed[w];
            while (live) {
                const unsigned b = lowestBit(live);
                live &= live - 1;
                const Slot& s = oldSlots[(w << 6) | b];
                std::size_t i = home(s.biasedKey - 1);
                while (slots_[i].biasedKey != 0)
                    i = (i + 1) & mask_;
                slots_[i] = s;
                used_[i >> 6] |= std::uint64_t(1) << (i & 63);
                summary_[i >> 12] |= std::uint64_t(1) << ((i >> 6) & 63);
                ++size_;
            }
        }
        if (oldMem)
            os::unmapMemory(oldMem, oldBytes);
    }

    std::byte* mem_ = nullptr;
    Slot* slots_ = nullptr;
    std::uint64_t* used_ = nullptr;     ///< one bit per slot: occupied
    std::uint64_t* summary_ = nullptr;  ///< one bit per word of used_: that word may be non-zero
    std::size_t mapBytes_ = 0;
    std::size_t cap_ = 0;
    std::size_t summaryWords_ = 0;
    std::size_t mask_ = 0;
    unsigned shift_ = 64;
    std::uint64_t epoch_ = 0;
    std::size_t size_ = 0;
};

}  // namespace nosql::internal
