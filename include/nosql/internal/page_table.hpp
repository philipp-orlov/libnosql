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
    std::size_t retainedBytes() const noexcept { return layoutBytes(cap_); }

    Page* find(PageNo key) const noexcept
    {
        if (size_ == 0 || key == kEmpty)
            return nullptr;
        const PageNo target = key + 1;
        const Slot* s = slots();
        const std::size_t m = mask();
        std::size_t i = home(key);
        for (;;) {
            if (s[i].biasedKey == target)
                return s[i].val;
            if (s[i].biasedKey == 0)
                return nullptr;
            i = (i + 1) & m;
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
        Slot* s = slots();
        std::size_t m = mask();
        std::size_t i = home(key);
        for (;;) {
            if (s[i].biasedKey == target) {
                s[i].val = val;
                return;
            }
            if (s[i].biasedKey == 0)
                break;
            i = (i + 1) & m;
        }
        // Only a new key can exceed the 3/4 load limit.
        if (size_ >= cap_ - cap_ / 4) {
            reserve(size_ + 1);
            s = slots();
            m = mask();
            i = home(key);
            while (s[i].biasedKey != 0)
                i = (i + 1) & m;
        }
        s[i] = Slot{target, val};
        used()[i >> 6] |= std::uint64_t(1) << (i & 63);
        summary()[i >> 12] |= std::uint64_t(1) << ((i >> 6) & 63);
        ++size_;
    }

    bool erase(PageNo key) noexcept
    {
        if (size_ == 0 || key == kEmpty)
            return false;
        const PageNo target = key + 1;
        Slot* s = slots();
        const std::size_t m = mask();
        std::size_t i = home(key);
        for (;;) {
            if (s[i].biasedKey == target)
                break;
            if (s[i].biasedKey == 0)
                return false;
            i = (i + 1) & m;
        }
        ++epoch_;
        // Backward shift: pull up any later entry whose ideal slot is at or
        // before the hole, so no probe run is ever broken by the removal. Every
        // slot an entry is pulled into stays occupied; only the final hole
        // empties, so only its bit changes.
        std::size_t j = i;
        for (;;) {
            j = (j + 1) & m;
            if (s[j].biasedKey == 0)
                break;
            const std::size_t k = home(s[j].biasedKey - 1);
            const bool stays = (i <= j) ? (i < k && k <= j) : (i < k || k <= j);
            if (stays)
                continue;
            s[i] = s[j];
            i = j;
        }
        s[i] = Slot{};
        std::uint64_t* u = used();
        const std::size_t w = i >> 6;
        u[w] &= ~(std::uint64_t(1) << (i & 63));
        if (u[w] == 0)
            summary()[w >> 6] &= ~(std::uint64_t(1) << (w & 63));
        --size_;
        return true;
    }

    /// Visit every live entry as f(pgno, Page*). Order is unspecified.
    template <class F>
    void forEach(F&& f) const
    {
        if (size_ == 0)
            return;
        const Slot* s = slots();
        const std::uint64_t* u = used();
        const std::uint64_t* sum = summary();
        const std::size_t swCount = summaryWords(cap_);
        for (std::size_t sw = 0; sw < swCount; ++sw) {
            std::uint64_t words = sum[sw];
            while (words) {
                const std::size_t w = (sw << 6) | lowestBit(words);
                words &= words - 1;
                std::uint64_t bits = u[w];
                while (bits) {
                    const unsigned b = lowestBit(bits);
                    bits &= bits - 1;
                    const Slot& slot = s[(w << 6) | b];
                    f(slot.biasedKey - 1, slot.val);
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
        Slot* s = slots();
        std::uint64_t* u = used();
        std::uint64_t* sum = summary();
        const std::size_t swCount = summaryWords(cap_);
        for (std::size_t sw = 0; sw < swCount; ++sw) {
            std::uint64_t words = sum[sw];
            while (words) {
                const std::size_t w = (sw << 6) | lowestBit(words);
                words &= words - 1;
                std::uint64_t bits = u[w];
                while (bits) {
                    const unsigned b = lowestBit(bits);
                    bits &= bits - 1;
                    s[(w << 6) | b] = Slot{};
                }
                u[w] = 0;
            }
            sum[sw] = 0;
        }
        size_ = 0;
    }

    /// Unmap the backing region.
    void release() noexcept
    {
        if (mem_)
            os::unmapMemory(mem_, layoutBytes(cap_));
        mem_ = nullptr;
        cap_ = 0;
        size_ = 0;
        shift_ = 64;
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

    static constexpr std::size_t usedWords(std::size_t cap) noexcept { return cap / 64; }
    static constexpr std::size_t summaryWords(std::size_t cap) noexcept
    {
        return (usedWords(cap) + 63) / 64;
    }
    static constexpr std::size_t slotsBytes(std::size_t cap) noexcept { return cap * sizeof(Slot); }
    static constexpr std::size_t usedBytes(std::size_t cap) noexcept
    {
        return usedWords(cap) * sizeof(std::uint64_t);
    }
    static constexpr std::size_t layoutBytes(std::size_t cap) noexcept
    {
        return cap ? slotsBytes(cap) + usedBytes(cap) + summaryWords(cap) * sizeof(std::uint64_t)
                   : 0;
    }

    std::size_t mask() const noexcept { return cap_ - 1; }
    Slot* slots() noexcept { return reinterpret_cast<Slot*>(mem_); }
    const Slot* slots() const noexcept { return reinterpret_cast<const Slot*>(mem_); }
    std::uint64_t* used() noexcept
    {
        return reinterpret_cast<std::uint64_t*>(mem_ + slotsBytes(cap_));
    }
    const std::uint64_t* used() const noexcept
    {
        return reinterpret_cast<const std::uint64_t*>(mem_ + slotsBytes(cap_));
    }
    std::uint64_t* summary() noexcept
    {
        return reinterpret_cast<std::uint64_t*>(mem_ + slotsBytes(cap_) + usedBytes(cap_));
    }
    const std::uint64_t* summary() const noexcept
    {
        return reinterpret_cast<const std::uint64_t*>(mem_ + slotsBytes(cap_) + usedBytes(cap_));
    }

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
        const std::size_t totalBytes = layoutBytes(want);

        auto* fresh = static_cast<std::byte*>(os::mapMemory(totalBytes));
        std::byte* oldMem = mem_;
        const std::size_t oldCap = cap_;
        const Slot* oldSlots = oldMem ? slots() : nullptr;
        const std::uint64_t* oldUsed = oldMem ? used() : nullptr;
        const std::size_t oldUsedWords = usedWords(oldCap);

        mem_ = fresh;
        cap_ = want;
        unsigned bits = 0;
        while ((std::size_t(1) << bits) < want)
            ++bits;
        shift_ = 64 - bits;
        size_ = 0;

        Slot* newSlots = slots();
        std::uint64_t* newUsed = used();
        std::uint64_t* newSummary = summary();
        const std::size_t m = mask();

        for (std::size_t w = 0; w < oldUsedWords; ++w) {
            std::uint64_t live = oldUsed[w];
            while (live) {
                const unsigned b = lowestBit(live);
                live &= live - 1;
                const Slot& s = oldSlots[(w << 6) | b];
                std::size_t i = home(s.biasedKey - 1);
                while (newSlots[i].biasedKey != 0)
                    i = (i + 1) & m;
                newSlots[i] = s;
                newUsed[i >> 6] |= std::uint64_t(1) << (i & 63);
                newSummary[i >> 12] |= std::uint64_t(1) << ((i >> 6) & 63);
                ++size_;
            }
        }
        if (oldMem)
            os::unmapMemory(oldMem, layoutBytes(oldCap));
    }

    std::byte* mem_ = nullptr;
    std::size_t cap_ = 0;
    std::size_t size_ = 0;
    std::uint64_t epoch_ = 0;
    unsigned shift_ = 64;
};

}  // namespace nosql::internal
