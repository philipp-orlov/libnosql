// Copyright (c) 2026 Philipp Orlov
// SPDX-License-Identifier: Apache-2.0

// Transactions: Page allocation, the reclaim (GC) list, and commit.
//
// Commit is shadow paging, not logging. Dirty pages are copied into the map at
// page numbers nothing older references, flushed, and only then does a new
// meta page point at them. A torn meta write leaves the previous one intact,
// which is why the reclaim rule never touches pages the previous snapshot
// still needs.

#include <algorithm>
#include <chrono>
#include <cstring>

#ifndef NOSQL_NO_REPLICATION
#include "nosql/internal/ship_log.hpp"
#endif
#include "nosql/internal/io_observer.hpp"
#include "nosql/internal/core.hpp"
#include "nosql/internal/free_list.hpp"

namespace nosql::internal {

TxnImpl::~TxnImpl()
{
    releaseResources();
}

void WriterState::releaseScratch(std::size_t budget) noexcept
{
    seen.clear();
    spilledBytes = 0;
    if (!spilled.empty())
        spilled.release();
    spillPool.clear();
    pool.clear();
    runPool.clear();
    dirty.clear();
    loose.clear();
    retiredLocal.clear();
    pending.clear();
    flushRuns.clear();
    manifest.clear();
    gcKeys.clear();
    gcAdd.clear();
    gcAcc.clear();
    gcPinned.clear();
    gcExempt.clear();
    carryNext.clear();
    reclaim.clear();
    consumed.clear();
    inlinePages.clear();
    occWritten.clear();
    clearEdges();

    std::size_t remaining = budget;
    if (dirty.retainedBytes() > remaining)
        dirty.release();
    else
        remaining -= dirty.retainedBytes();
    const auto trim = [&remaining](auto& values) {
        const std::size_t bytes = values.capacity() *
            sizeof(typename std::decay_t<decltype(values)>::value_type);
        if (bytes > remaining)
            std::decay_t<decltype(values)>().swap(values);
        else
            remaining -= bytes;
    };
    trim(owned);
    trim(pool);
    trim(runPool);
    trim(loose);
    trim(pending);
    trim(retiredLocal);
    trim(flushRuns);
    trim(manifest);
    trim(gcKeys);
    trim(gcAdd);
    trim(gcAcc);
    trim(gcPinned);
    trim(gcExempt);
    trim(reclaim);
    trim(consumed);
    trim(carryNext);
    trim(inlinePages);
    trim(occWritten);
    trim(spillPool);
}

void WriterState::reset() noexcept
{
    savedRoots = {};
    manifestFits = false;
    holdsBuffers = false;
    freeTreeDelta = 0;
    reclaimPos = 0;
    reclaimNext = 0;
    reclaimNextChunk = 0;
    reclaimSkip = {0, 0};
    oldest = 0;
    readersOldest = 0;
    exemptEpoch = 0;
    reclaimDrained = false;
    inlineAbsorbed = false;
    inlineOurs = false;
    inlineExempt = false;
    inlineOursExempt = false;
    noAbsorb = false;
    noSpend = false;
    occTrack = false;
    occUnknown = false;
    occLastDbi = ~0u;
    prefixFormat = false;
    maintenance = false;
    std::fill(std::begin(checkedHere), std::end(checkedHere), PageNo(0));
    checkedAt = 0;
    clearEdges();
}

/// Give back everything heavy once the transaction is over, so a handle that
/// outlives it keeps only enough state to report ErrorCode::BadTransaction.
void TxnImpl::releaseResources()
{
    if (!w) {
        region.reset();
        parent = nullptr;
        child = nullptr;
        return;
    }
    WriterState& ws = *w;
    if (!ws.owned.empty() && env) {
        std::uint64_t bytes = 0;
        for (const auto& [buf, npages] : ws.owned)
            bytes += env->buffers.allocationSize(npages);
        env->buffers.release(ws.owned.data(), ws.owned.size());
        env->dirtyBytes.fetch_sub(bytes - ws.spilledBytes, std::memory_order_relaxed);
    }
    ws.owned.clear();
    if (ws.holdsBuffers && env) {
        ws.holdsBuffers = false;
        env->buffers.unhold();
    }
    const bool isNested = parent != nullptr;
    if (env)
        env->releaseWriterState(std::move(w), isNested);
    else
        ws.releaseScratch(WriterState::kRetainedScratchBytes);
    region.reset();
    parent = nullptr;
    child = nullptr;
}

/// Hand a recycled object back in the state a fresh one would be in. Every
/// container keeps the capacity it earned, which is the whole point.
void TxnImpl::reset()
{
    releaseResources();
    resizeDbs(0);
    meta = Meta{};
    snapshotWord = 0;
    env = nullptr;
    readOnly = false;
    finished = false;
    readerSlot = -1;
    broken = false;
    txnid = 0;
    lastPgno = 0;
    namedDbs = 0;
    seq = 1;
}

void TxnImpl::resetReader()
{
    finished = false;
    broken = false;
}

void TxnImpl::loadSnapshot(const Meta& snapshot, std::shared_ptr<MappedRegion> mapping, std::uint64_t word)
{
    // A reader slot's object that last read this very publication holds its meta record already.
    if (!word || word != snapshotWord)
        meta = snapshot;
    snapshotWord = word;
    region = std::move(mapping);
    lastPgno = meta.lastPgno;
    namedDbs = meta.namedDbs;
    // Resize in place rather than assign from a temporary: a recycled object
    // already holds three empty slots, and this touches only the trees.
    resizeDbs(kCatalogDbi + 1);
    for (DbSlot& slot : dbs) {
        slot.name.clear();
        slot.dirty = 0;
    }
    dbs[kFreeDbi].tree = meta.freeTree;
    dbs[kMainDbi].tree = meta.mainTree;
    dbs[kCatalogDbi].tree = meta.catalogTree;
    dbs[kFreeDbi].loaded = dbs[kMainDbi].loaded = dbs[kCatalogDbi].loaded = 1;
}

namespace {

/// Refuses `bytes` more of dirty buffers past the budget. A budget, not a
/// synchronization point: relaxed is enough.
void chargeDirty(const EnvImpl* env, std::uint64_t bytes)
{
    const auto current = env->dirtyBytes.load(std::memory_order_relaxed);
    if (env->dirtyLimit && !env->commitOverBudget &&
        (bytes > env->dirtyLimit || current > env->dirtyLimit - bytes))
        throw Error(ErrorCode::OutOfMemory,
                    "dirty page budget exceeded; reduce the batch or raise dirtyLimit");
}

}  // namespace

Page* TxnImpl::reuseRun(unsigned npages)
{
    const std::size_t size = env->buffers.allocationSize(npages);
    auto& runPool = w->runPool;
    for (std::size_t i = 0; i < runPool.size(); ++i) {
        if (env->buffers.allocationSize(runPool[i].second) == size) {
            Page* buf = runPool[i].first;
            runPool[i] = runPool.back();
            runPool.pop_back();
            return buf;
        }
    }
    return nullptr;
}

Page* TxnImpl::allocBuffer(PageNo p, std::uint16_t flags, unsigned npages)
{
    // The page numbers are already taken. If no buffer can be had for them, hand them back
    // through `loose` (room is made first, so the handing back cannot itself fail).
    auto& loose = w->loose;
    const std::size_t need = loose.size() + npages;
    if (loose.capacity() < need)
        loose.reserve(std::max(need, loose.capacity() * 2));
    try {
        return allocBufferRaw(p, flags, npages);
    } catch (...) {
        for (unsigned i = 0; i < npages; ++i)
            loose.push_back(p + i);
        throw;
    }
}

Page* TxnImpl::allocBufferRaw(PageNo p, std::uint16_t flags, unsigned npages)
{
    WriterState& ws = *w;
    Page* buf = nullptr;
    if (npages == 1 && !ws.pool.empty()) {
        // Freed earlier in this same transaction, so it is already in `owned`.
        buf = ws.pool.back();
        ws.pool.pop_back();
    } else if (Page* run = npages > 1 ? reuseRun(npages) : nullptr) {
        buf = run;  // in `owned` and counted already, like `pool`'s
    } else if (npages == 1 && !ws.spillPool.empty()) {
        // Also in `owned`, but its memory went back to the OS: counted again.
        const auto bytes = env->buffers.allocationSize(1);
        chargeDirty(env, bytes);
        buf = ws.spillPool.back();
        ws.spillPool.pop_back();
        ws.spilledBytes -= bytes;
        env->dirtyBytes.fetch_add(bytes, std::memory_order_relaxed);
    } else {
        const auto bytes = env->buffers.allocationSize(npages);
        chargeDirty(env, bytes);
        buf = env->buffers.acquire(npages);
        try {
            ws.owned.emplace_back(buf, npages);
        } catch (...) {
            env->buffers.release(buf, npages);
            throw;
        }
        env->dirtyBytes.fetch_add(bytes, std::memory_order_relaxed);
    }
    buf->pgno = p;
    buf->flags = flags;
    ws.dirty.set(p, buf);
    if (!(flags & P_BRANCH))
        env->spillExhausted = false;  // something a spill could write again
    return buf;
}

namespace {

/// Merges the sorted tail reclaim[joined..] into the sorted unspent part
/// reclaim[reclaimPos..joined), dropping the spent prefix. Through the
/// retained gcAcc rather than std::inplace_merge, which takes a temporary
/// buffer from the heap whenever both parts are non-empty.
void mergeReclaimed(TxnImpl* t, std::size_t joined)
{
    WriterState& ws = *t->w;
    std::vector<PageNo>& rc = ws.reclaim;
    std::vector<PageNo>& out = ws.gcAcc;
    out.resize(rc.size() - ws.reclaimPos);
    std::merge(rc.begin() + std::ptrdiff_t(ws.reclaimPos), rc.begin() + std::ptrdiff_t(joined),
               rc.begin() + std::ptrdiff_t(joined), rc.end(), out.begin());
    rc.swap(out);
    ws.reclaimPos = 0;
}

/// Whether this writer may recycle the GC entry (key, chunk). Beyond
/// `oldest` (Lazy and None, pinned by the last sync) only exempt chunks
/// written under the current durable commit qualify.
bool reclaimable(const TxnImpl* t, TxnId key, std::uint64_t chunk) noexcept
{
    const WriterState& ws = *t->w;
    if (key <= ws.oldest)
        return true;
    return key <= ws.readersOldest && isExemptChunk(chunk) &&
           exemptEpochOf(chunk) == ws.exemptEpoch;
}

/// `p`, read from the free list, checked before the allocator may hand it out:
/// a writer that took a damaged number would write outside the file it maps.
PageNo freePageNumber(const TxnImpl* t, PageNo p)
{
    if (p < 2 || p > t->lastPgno)
        throw Error(ErrorCode::Corrupted, "free list names a page outside the store");
    return p;
}

/// Absorbs the snapshot's inline entry into the reclaim list if this writer
/// may: it was retired at or before `oldest`, or it lists only pages no
/// durable snapshot names (WriterState::inlineExempt) and readers allow it, the
/// rule for an exempt chunk. Costs no tree access.
bool absorbInline(TxnImpl* t)
{
    WriterState& ws = *t->w;
    if (ws.inlineAbsorbed || !t->meta.inlineCount)
        return false;
    if (t->meta.inlineTxn > ws.oldest && !(ws.inlineExempt && t->meta.inlineTxn <= ws.readersOldest))
        return false;
    const std::size_t d = t->meta.deferredCount, n = t->meta.inlineCount;
    if (d + n > t->meta.deferredPages.size())
        throw Error(ErrorCode::Corrupted, "invalid inline free-list count");
    const std::size_t joined = ws.reclaim.size();
    ws.reclaim.resize(joined + n);
    for (std::size_t i = 0; i < n; ++i)
        ws.reclaim[joined + i] = freePageNumber(t, t->meta.deferredPages[d + i]);
    std::sort(ws.reclaim.begin() + std::ptrdiff_t(joined), ws.reclaim.end());
    mergeReclaimed(t, joined);
    ws.inlineAbsorbed = true;
    return true;
}

/// Absorb the next GC entry into the reclaim list. Only entries retired by a
/// transaction no live snapshot can still see are eligible.
bool reclaimMore(TxnImpl* t)
{
    WriterState& ws = *t->w;
    if (ws.noAbsorb)
        return false;
    // The snapshot's inline entry first.
    if (absorbInline(t))
        return true;
    if (ws.reclaimDrained)
        return false;
    CursorImpl c;
    c.txn = t;
    c.dbi = kFreeDbi;
    const FreeKey from = freeKey(ws.reclaimNext, ws.reclaimNextChunk);
    if (!cursorSeek(c, from.slice())) {
        ws.reclaimDrained = true;
        return false;
    }
    TxnId key;
    std::uint64_t chunk;
    // The entry after (k, ch) in key order.
    const auto after = [](TxnId k, std::uint64_t ch) {
        return ch == ~std::uint64_t(0) ? TxnImpl::GcKey(k + 1, 0) : TxnImpl::GcKey(k, ch + 1);
    };
    // Everything the scan passes over is above `oldest` and waits for a sync or
    // for another durable commit's epoch; the next scan under the same bounds
    // starts where this one stops (EnvImpl::reclaimSkip).
    const auto passedTo = [&ws](TxnImpl::GcKey to) { ws.reclaimSkip = std::max(ws.reclaimSkip, to); };
    bool jumped = false;
    for (;;) {
        const Slice k = cursorKey(c);
        if (k.size() != kFreeKeyBytes)
            throw Error(ErrorCode::Corrupted, "invalid free-list key length");
        key = freeKeyTxn(k);
        chunk = freeKeyChunk(k);
        if (key > ws.readersOldest) {
            passedTo({key, chunk});
            ws.reclaimDrained = true;
            return false;
        }
        if (reclaimable(t, key, chunk))
            break;
        // Waits for the next sync; this transaction passes over it.
        if (!jumped && TxnImpl::GcKey(key, chunk) < ws.reclaimSkip) {
            jumped = true;
            if (!cursorSeek(c, freeKey(ws.reclaimSkip.first, ws.reclaimSkip.second).slice())) {
                ws.reclaimDrained = true;
                return false;
            }
            continue;
        }
        if (!cursorNext(c)) {
            passedTo(after(key, chunk));
            ws.reclaimDrained = true;
            return false;
        }
    }
    if (key > ws.oldest)
        passedTo(after(key, chunk));
    const Slice v = cursorValue(c);
    std::size_t n = 0;
    const std::size_t joined = ws.reclaim.size();
    if (!forEachFreePage(v, freeChunkLimit(t->pageSize()), n, [](PageNo) {}))
        throw Error(ErrorCode::Corrupted, "invalid free-list value");
    ws.reclaim.resize(joined + n);
    std::size_t index = joined;
    forEachFreePage(v, n, n, [&](PageNo p) { ws.reclaim[index++] = freePageNumber(t, p); });
    // Keep the unspent part fully ordered, not just the new tail: allocating a
    // multi-page overflow run scans it for a contiguous stretch.
    std::sort(ws.reclaim.begin() + std::ptrdiff_t(joined), ws.reclaim.end());
    mergeReclaimed(t, joined);
    ws.consumed.emplace_back(key, chunk);
    ws.freeTreeDelta -= std::int64_t(n);
    // Resume after this chunk; past the last chunk number, at the next id.
    ws.reclaimNext = chunk == kInlineChunk ? key + 1 : key;
    ws.reclaimNextChunk = chunk == kInlineChunk ? 0 : chunk + 1;
    return n > 0;
}

/// Moves the transaction and its ancestors onto the mapping a growth just
/// published (only where the mapping cannot grow in place). The root keeps
/// every mapping the tree has used until it ends: slices handed to the caller
/// and pointers the writer still holds address them.
void refreshRegion(TxnImpl* t, const std::shared_ptr<MappedRegion>& r)
{
    TxnImpl* root = t->root();
    for (TxnImpl* x = t; x; x = x->parent) {
        if (x->region == r)
            continue;
        root->w->seen.push_back(std::move(x->region));
        x->region = r;
    }
}

}  // namespace

PageNo TxnImpl::allocPages(unsigned count)
{
    if (count == 1 && !w->loose.empty()) {
        const PageNo p = w->loose.back();
        w->loose.pop_back();
        return p;
    }

    TxnImpl* r = root();
    WriterState& rw = *r->w;
    // Scanning for a contiguous run is linear in the reclaim list, so cap how
    // much a single multi-page request may absorb-and-rescan. Falling
    // through to the end of the file is always correct, and those pages come
    // back through the free list like any others.
    constexpr int kRunScanBudget = 4;
    for (int attempt = 0;; ++attempt) {
        auto& rc = rw.reclaim;
        std::size_t& pos = rw.reclaimPos;
        if (!rw.noSpend && pos < rc.size()) {
            if (count == 1) {
                const PageNo p = rc[pos++];
                if (env->deferredMeta())
                    env->noteBorn(p, 1);
                return p;
            }
            // The list is sorted, so a contiguous stretch of `count` pages shows
            // up as a matching first and last page number.
            for (std::size_t i = pos; i + count <= rc.size(); ++i) {
                if (rc[i] + count - 1 == rc[i + count - 1]) {
                    const PageNo p = rc[i];
                    rc.erase(rc.begin() + std::ptrdiff_t(i),
                             rc.begin() + std::ptrdiff_t(i + count));
                    if (env->deferredMeta())
                        env->noteBorn(p, count);
                    return p;
                }
            }
        }
        // Counted in chunks' worth of pages scanned, so a free list of many
        // small entries gets the same search as one of a few full ones.
        if (count > 1 && attempt >= kRunScanBudget &&
            (rc.size() - pos >= kRunScanBudget * freeChunkPages(pageSize()) ||
             attempt >= kRunScanBudget * 16))
            break;
        if (!reclaimMore(r))
            break;
    }

    const PageNo p = lastPgno + 1;
    if (p + count - 1 > kMaxPgno)
        throw Error(ErrorCode::MapFull, "page number space exhausted");
    const std::uint64_t need = (p + count) * std::uint64_t(pageSize());
    if (need > region->m.size) {
        std::lock_guard<std::mutex> lk(env->mtx);
        env->growLocked(need);
        if (env->region != region)
            refreshRegion(this, env->region);
    }
    if (env->deferredMeta())
        env->noteBorn(p, count);
    lastPgno = p + count - 1;
    return p;
}

void TxnImpl::freePage(PageNo p, unsigned count)
{
    WriterState& ws = *w;
    if (Page* buf = ws.dirty.find(p)) {
        // Ours: nothing committed points at it, so it is reusable right away.
        ws.dirty.erase(p);
        recycle(buf, count);
        for (unsigned k = 0; k < count; ++k)
            ws.loose.push_back(p + k);
        return;
    }
    if (Page* buf = ws.spilled.find(p)) {
        // Ours as well; only the bytes went to the file early.
        ws.spilled.erase(p);
        if (count == 1 && buf != releasedBuffer())
            ws.spillPool.push_back(buf);
        for (unsigned k = 0; k < count; ++k)
            ws.loose.push_back(p + k);
        return;
    }
    for (TxnImpl* a = parent; a; a = a->parent) {
        if (a->w->dirty.find(p) || a->w->spilled.find(p)) {
            // An ancestor's private page: only reusable once we commit into it.
            for (unsigned k = 0; k < count; ++k)
                ws.retiredLocal.push_back(p + k);
            return;
        }
    }
    // Part of a committed snapshot: has to go through the GC tree.
    for (unsigned k = 0; k < count; ++k)
        ws.pending.push_back(p + k);
}

// ---------------------------------------------------------------- commit ---

namespace {

/// vector::assign that grows the capacity geometrically. assign() allocates
/// exactly what it is given, so a list whose high-water mark creeps up, as
/// the free-list remainder does with the timing of Lazy syncs, would
/// allocate again at every new mark.
template <class V, class It>
void assignGrowing(V& v, It first, It last)
{
    const auto n = std::size_t(last - first);
    if (n > v.capacity())
        v.reserve(std::max(n, 2 * v.capacity()));
    v.assign(first, last);
}

void flushNamedTrees(TxnImpl* t)
{
    for (unsigned i = kCatalogDbi + 1; i < t->dbs.size(); ++i) {
        if (!t->dbs[i].dirty)
            continue;
        const DbSlot& slot = t->dbs[i];
        if (!slot.loaded)
            continue;
        treeFlushSubdb(t, Slice(slot.name), slot.tree);
        t->dbs[i].dirty = 0;
    }
}

/// Records sorted, distinct `pages` under free-list key `key`: as runs where
/// `runs` allows them (the store is at format 8) and they take less room
/// (free_list.hpp), else as an array.
void putFreeChunk(CursorImpl& c, Slice key, const PageNo* pages, std::size_t n, bool runs)
{
    const std::size_t packed = runs ? freeRunsBytes(pages, n) : 0;
    WritableSlice w;
    if (packed) {
        treePut(c, key, Slice(nullptr, packed), PutMode::Upsert, &w);
        writeFreeRuns(w.data(), packed, pages, n);
        return;
    }
    treePut(c, key, Slice(nullptr, n * sizeof(PageNo)), PutMode::Upsert, &w);
    for (std::size_t index = 0; index < n; ++index)
        writeLittle(w.data() + index * sizeof(PageNo), pages[index]);
}

/// Fold this transaction's retired pages into the GC tree and drop the
/// entries it consumed. Reclamation is switched off for the duration so the
/// procedure cannot feed on its own output.
void updateFreelist(TxnImpl* t)
{
    WriterState& ws = *t->w;
    constexpr std::size_t kInlineMax = 16;
    const bool keepReusable = t->env->deferredMeta() && t->txnid < kRemainderTxnLimit;

    bool offTree = false;
    if (keepReusable && ws.consumed.empty()) {
        absorbInline(t);
        if (ws.inlineAbsorbed || !t->meta.inlineCount) {
            const std::vector<PageNo>& carried = t->env->carryOver;
            const std::size_t unspent = ws.reclaim.size() - ws.reclaimPos;
            offTree = ws.pending.size() + ws.loose.size() + carried.size() + unspent <= kInlineMax;
            const auto born = [t](PageNo p) { return t->env->isBorn(p); };
            offTree = offTree && std::all_of(ws.pending.begin(), ws.pending.end(), born) &&
                      std::all_of(ws.loose.begin(), ws.loose.end(), born) &&
                      std::all_of(carried.begin(), carried.end(), born);
        }
    }

    if (!offTree && t->treeAt(kFreeDbi).root != kInvalidPage) {
        const std::size_t chunkPages = freeChunkPages(t->pageSize());
        const std::size_t retired = ws.pending.size() + ws.loose.size();
        const std::size_t chunkReserve =
            retired > 16 ? (retired + chunkPages - 1) / chunkPages / 2 + 1 : 0;
        const std::size_t reserve = 2 * (std::size_t(t->treeAt(kFreeDbi).depth) + 1) + chunkReserve;
        while (ws.reclaim.size() - ws.reclaimPos + ws.loose.size() < reserve)
            if (!reclaimMore(t))
                break;
    }

    ws.noAbsorb = true;
    ws.pending.insert(ws.pending.end(), t->env->carryOver.begin(), t->env->carryOver.end());

    CursorImpl c;
    c.txn = t;
    c.dbi = kFreeDbi;

    ws.gcKeys.clear();
    ws.gcKeys.swap(ws.consumed);
    for (const TxnImpl::GcKey& key : ws.gcKeys)
        treeDel(c, freeKey(key.first, key.second).slice());

    if (!ws.inlineAbsorbed && t->meta.inlineCount) {
        const std::size_t d = t->meta.deferredCount, n = t->meta.inlineCount;
        if (d + n > t->meta.deferredPages.size())
            throw Error(ErrorCode::Corrupted, "invalid inline free-list count");
        WritableSlice w;
        const std::uint64_t chunk = ws.inlineExempt ? exemptChunk(ws.exemptEpoch, 0) : kInlineChunk;
        if (!treePut(c, freeKey(t->meta.inlineTxn, chunk).slice(), Slice(nullptr, n * sizeof(PageNo)),
                     PutMode::InsertUnique, &w))
            throw Error(ErrorCode::Corrupted, "inline free-list entry is already in the tree");
        for (std::size_t i = 0; i < n; ++i)
            writeLittle(w.data() + i * sizeof(PageNo), PageNo(t->meta.deferredPages[d + i]));
        ws.inlineAbsorbed = true;
        ws.freeTreeDelta += std::int64_t(n);
    }
    ws.inlineOurs = false;
    ws.inlinePages.clear();

    std::vector<PageNo>& freed = ws.gcAdd;
    std::vector<PageNo>& acc = ws.gcAcc;
    freed.clear();
    const std::size_t chunkPages = freeChunkPages(t->pageSize());
    const bool runs = metaVersion(t->meta) >= kFormatPrefix || ws.prefixFormat;
    std::size_t written = 0;
    constexpr int kMaxRounds = 8;
    bool inlineFreed = false;
    bool inlineExempt = false;
    std::vector<PageNo>& remainder = ws.gcRemainder;
    std::size_t writtenOld = 0;
    std::size_t writtenExempt = 0;
    std::size_t listed = 0;
    static const std::vector<PageNo> kNone;
    std::vector<PageNo>& pinned = ws.gcPinned;
    std::vector<PageNo>& exempt = ws.gcExempt;
    const std::vector<PageNo>* retired = &freed;
    for (int round = 0;; ++round) {
        freed.insert(freed.end(), ws.pending.begin(), ws.pending.end());
        ws.pending.clear();
        freed.insert(freed.end(), ws.loose.begin(), ws.loose.end());
        ws.loose.clear();

        const std::size_t spent = ws.reclaimPos;
        const std::size_t left = ws.reclaim.size();

        std::sort(freed.begin(), freed.end());
        freed.erase(std::unique(freed.begin(), freed.end()), freed.end());
        const auto remainderBegin = ws.reclaim.begin() + std::ptrdiff_t(ws.reclaimPos);
        acc.resize(freed.size() + std::size_t(ws.reclaim.end() - remainderBegin));
        const auto accEnd = std::set_union(freed.begin(), freed.end(), remainderBegin,
                                           ws.reclaim.end(), acc.begin());
        acc.resize(std::size_t(accEnd - acc.begin()));

        if (round + 1 >= kMaxRounds)
            ws.noSpend = true;

        assignGrowing(remainder, remainderBegin, ws.reclaim.end());
        const std::size_t oldChunks = (remainder.size() + chunkPages - 1) / chunkPages;
        const bool useOldKeys = keepReusable && oldChunks <= kRemainderChunks;
        pinned.clear();
        exempt.clear();
        if (useOldKeys) {
            for (const PageNo p : freed)
                (t->env->isBorn(p) ? exempt : pinned).push_back(p);
        } else {
            assignGrowing(pinned, freed.begin(), freed.end());
        }
        if (offTree && round == 0 && useOldKeys && pinned.empty() && acc.size() <= kInlineMax) {
            assignGrowing(pinned, acc.begin(), acc.end());
            retired = &pinned;
            inlineFreed = !pinned.empty();
            inlineExempt = true;
            break;
        }
        inlineExempt = useOldKeys && pinned.empty() && !exempt.empty() && exempt.size() <= kInlineMax;
        if (inlineExempt) {
            pinned.swap(exempt);
            exempt.clear();
        }
        retired = useOldKeys ? &pinned : &freed;
        inlineFreed = !retired->empty() && retired->size() <= kInlineMax;
        const std::vector<PageNo>& record = useOldKeys    ? (inlineFreed ? kNone : pinned)
                                            : inlineFreed ? remainder
                                                          : acc;
        const std::size_t exemptChunks =
            useOldKeys ? (exempt.size() + chunkPages - 1) / chunkPages : 0;
        for (std::size_t i = 0; i < exemptChunks; ++i) {
            const std::size_t first = i * chunkPages;
            const std::size_t n = std::min(chunkPages, exempt.size() - first);
            putFreeChunk(c, freeKey(t->txnid, exemptChunk(ws.exemptEpoch, i)).slice(),
                         exempt.data() + first, n, runs);
        }
        for (std::size_t i = exemptChunks; i < writtenExempt; ++i)
            treeDel(c, freeKey(t->txnid, exemptChunk(ws.exemptEpoch, i)).slice());
        writtenExempt = exemptChunks;
        const std::size_t keptOld = useOldKeys ? oldChunks : 0;
        for (std::size_t i = 0; i < keptOld; ++i) {
            const std::size_t first = i * chunkPages;
            const std::size_t n = std::min(chunkPages, remainder.size() - first);
            putFreeChunk(c, freeKey(ws.oldest, remainderChunk(t->txnid, i)).slice(),
                         remainder.data() + first, n, runs);
        }
        for (std::size_t i = keptOld; i < writtenOld; ++i)
            treeDel(c, freeKey(ws.oldest, remainderChunk(t->txnid, i)).slice());
        writtenOld = keptOld;

        const std::size_t chunks = (record.size() + chunkPages - 1) / chunkPages;
        for (std::size_t i = 0; i < chunks; ++i) {
            const std::size_t first = i * chunkPages;
            const std::size_t n = std::min(chunkPages, record.size() - first);
            putFreeChunk(c, freeKey(t->txnid, i).slice(), record.data() + first, n, runs);
        }
        for (std::size_t i = chunks; i < written; ++i)
            treeDel(c, freeKey(t->txnid, i).slice());
        written = chunks;
        listed = record.size() + (useOldKeys ? remainder.size() + exempt.size() : 0);
        if (acc.empty())
            break;

        const bool settled = ws.pending.empty() && ws.loose.empty() && ws.reclaimPos == spent &&
                             ws.reclaim.size() == left;
        if (settled || round + 1 >= kMaxRounds)
            break;
    }
    ws.freeTreeDelta += std::int64_t(listed);
    if (inlineFreed) {
        assignGrowing(ws.inlinePages, retired->begin(), retired->end());
        ws.inlineOurs = true;
        ws.inlineOursExempt = inlineExempt;
    }

    auto& carry = ws.carryNext;
    carry.clear();
    carry.insert(carry.end(), ws.pending.begin(), ws.pending.end());
    carry.insert(carry.end(), ws.loose.begin(), ws.loose.end());
    if (ws.inlineOurs && carry.size() + ws.inlinePages.size() > t->meta.deferredPages.size()) {
        carry.insert(carry.end(), ws.inlinePages.begin(), ws.inlinePages.end());
        ws.inlinePages.clear();
        ws.inlineOurs = false;
        ws.inlineOursExempt = false;
    }
    ws.pending.clear();
    ws.loose.clear();
    ws.reclaim.clear();
    ws.reclaimPos = 0;
    ws.noAbsorb = false;
    ws.noSpend = false;
}

/// How committed pages reach the file. Through the mapping, a page the kernel
/// has already cleaned -- every page, once a commit has been fsynced -- costs a
/// write-protect fault that on a journaling filesystem runs into the
/// microseconds, and a page evicted from the cache is read back before it can
/// be overwritten. A positional write of whole pages needs neither; it costs a
/// system call per contiguous run instead.
#ifndef NOSQL_WRITE_THROUGH_MAPPING
#define NOSQL_WRITE_THROUGH_MAPPING 1
#endif
constexpr bool kWriteThroughMapping = NOSQL_WRITE_THROUGH_MAPPING != 0;

/// Readies a dirty buffer's bytes for the file; returns its length in pages.
unsigned sealForFile(Page* buf, std::size_t ps)
{
    const bool big = isOverflow(buf);
    const unsigned n = big ? ovPages(buf) : 1u;
    if (!big) {
        // Only a slotted page has a gap; an overflow page reuses those header
        // words for its run length, and its tail was zeroed when it was made.
        // Buffers are recycled, and node deletion compacts by moving bytes
        // down and leaving the originals behind, so without this one page's
        // leftovers would travel inside another page's free space and the same
        // logical content would not produce the same bytes on disk.
        std::memset(reinterpret_cast<std::byte*>(buf) + buf->lower, 0, pageUpper(buf) - buf->lower);
    }
    sealPage(buf, std::size_t(n) * ps);
    return n;
}

/// Write dirty pages into the file and record the runs they occupy. Nothing
/// is flushed here: writeMeta() decides, by durability mode, whether this
/// commit flushes the data before its meta page.
void writePages(TxnImpl* t)
{
    EnvImpl* e = t->env;
    WriterState& ws = *t->w;
    const std::size_t ps = e->pageSize;

    {
        std::lock_guard<std::mutex> lk(e->mtx);
        e->growLocked((t->lastPgno + 1) * std::uint64_t(ps));
        if (e->region != t->region)
            refreshRegion(t, e->region);
    }
    std::byte* base = t->region->m.base;

    // Collect (Page number, buffer) in arena scratch and sort by page number.
    Arena::Scope scratchScope(e->writeScratch);
    const std::size_t totalDirty = ws.dirty.size() + ws.spilled.size();
    auto* ids = e->writeScratch.allocArray<std::pair<PageNo, Page*>>(totalDirty ? totalDirty : 1);
    std::size_t idCount = 0;
    ws.dirty.forEach([&](PageNo pn, Page* buf) { ids[idCount++] = {pn, buf}; });
    ws.spilled.forEach([&](PageNo pn, Page*) { ids[idCount++] = {pn, nullptr}; });
    std::sort(ids, ids + idCount,
              [](const auto& a, const auto& b) { return a.first < b.first; });

    std::vector<std::pair<PageNo, PageNo>>& runs = ws.flushRuns;  // inclusive
    runs.clear();
    auto* spans = kWriteThroughMapping
                      ? nullptr
                      : e->writeScratch.allocArray<os::Span>(idCount ? idCount : 1);
    std::size_t spanCount = 0;
    const auto writeSpans = [&] {
        if (!spanCount)
            return;
        os::writeAtV(e->fd, runs.back().first * std::uint64_t(ps), spans, unsigned(spanCount));
        spanCount = 0;
    };
    bool runSpilled = false;
    std::vector<ManifestEntry>& manifest = ws.manifest;
    manifest.clear();
    ws.manifestFits = e->sealed;
    const auto list = [&](PageNo p, unsigned n, const std::byte* bytes) {
        if (!ws.manifestFits)
            return;
        if (n > kManifestRunMax || manifest.size() >= manifestCapacity(ps)) {
            ws.manifestFits = false;  // this commit flushes twice
            return;
        }
        ManifestEntry entry;
        entry.run = p | (std::uint64_t(n) << 48);
        entry.checksum =
            readLittle<std::uint64_t>(bytes + std::size_t(n) * ps - kPageChecksumBytes);
        manifest.push_back(entry);
    };
    if (e->sealed && manifest.capacity() < manifestCapacity(ps))
        manifest.reserve(manifestCapacity(ps));
    for (std::size_t idx = 0; idx < idCount; ++idx) {
        const PageNo p = ids[idx].first;
        Page* buf = ids[idx].second;
        if (!buf) {
            const Page* written = e->mapPage(*t->region, p);
            const unsigned n = isOverflow(written) ? ovPages(written) : 1u;
            list(p, n, reinterpret_cast<const std::byte*>(written));
            e->validation.invalidate(p, n);
            if (!runs.empty() && runs.back().second + 1 == p &&
                (kWriteThroughMapping || runSpilled)) {
                runs.back().second = p + n - 1;
            } else {
                if (!kWriteThroughMapping)
                    writeSpans();
                runs.emplace_back(p, p + n - 1);
                runSpilled = true;
            }
            continue;
        }
        const unsigned n = sealForFile(buf, ps);
        list(p, n, reinterpret_cast<const std::byte*>(buf));
        e->validation.invalidate(p, n);
        e->validation.markValidated(p);
        if (!runs.empty() && runs.back().second + 1 == p && (kWriteThroughMapping || !runSpilled)) {
            runs.back().second = p + n - 1;
        } else {
            if (!kWriteThroughMapping)
                writeSpans();
            runs.emplace_back(p, p + n - 1);
            runSpilled = false;
        }
        if (kWriteThroughMapping) {
            os::observeIo(os::IoEvent::Write, std::size_t(n) * ps);
            std::memcpy(base + p * ps, buf, std::size_t(n) * ps);
            os::recordMappedWrite(e->fd, p * std::uint64_t(ps), base + p * ps, std::size_t(n) * ps);
            os::observeIo(os::IoEvent::WriteProgress, std::size_t(n) * ps);
        } else {
            spans[spanCount++] = os::Span{buf, std::size_t(n) * ps};
        }
    }
    if (!kWriteThroughMapping)
        writeSpans();
}

std::int64_t steadyNs() noexcept { return steadyNowNs(); }

/// Writes `m` into the meta slot that does not hold the newest durable meta,
/// so a torn write leaves that one in charge. Caller holds syncMtx.
unsigned storeMeta(EnvImpl& e, const os::Mapping& view, const Meta& m,
                   const std::vector<ManifestEntry>* manifest = nullptr)
{
    const unsigned slot = 1u - e.durableSlot;
    Page* mp = reinterpret_cast<Page*>(view.base + slot * e.pageSize);
    mp->pgno = slot;
    mp->flags = P_META;
    mp->nkeys = 0;
    if (manifest) {
        // A sealed meta: the list of what the commit wrote goes in after the record.
        // Whatever part of the page reaches the device, the record counts only with
        // a manifest that carries its checksum (sealedMetaLanded).
        std::byte* at = reinterpret_cast<std::byte*>(mp) + kManifestOffset;
        ManifestHeader h;
        sealManifest(h, m, manifest->data(), manifest->size());
        if (!manifest->empty())
            std::memcpy(at + sizeof h, manifest->data(), manifest->size() * sizeof(ManifestEntry));
        std::memcpy(at, &h, sizeof h);
    }
    *metaOf(mp) = m;
    os::recordMappedWrite(e.fd, std::uint64_t(slot) * e.pageSize, mp, e.pageSize);
    return slot;
}

void markDurable(EnvImpl& e, TxnId id, unsigned slot)
{
    {
        std::lock_guard<std::mutex> lk(e.mtx);
        e.durableTxn = id;
    }
    e.durableSlot = slot;
}

/// The deferred-meta sync: every data page of every commit up to `m`, then
/// its meta page, each flushed before the next step. Caller holds syncMtx.
void syncTo(EnvImpl& e, const os::Mapping& view, const Meta& m)
{
    e.syncRuns.assign(1, {0, m.lastPgno});
    os::flushData(e.fd, view, e.syncRuns, e.pageSize);
    const unsigned slot = storeMeta(e, view, m);
    os::flushRange(e.fd, view, std::size_t(slot) * e.pageSize, e.pageSize);
    markDurable(e, m.txnid, slot);
    e.lastSyncNs.store(steadyNs(), std::memory_order_relaxed);
}

/// Makes a commit visible to new readers and to commit waiters. Caller holds mtx.
void publishToReadersLocked(EnvImpl& e, const Meta& m)
{
    e.meta = m;
    e.publishSnapshotLocked();
    e.commitGen.store(m.txnid, std::memory_order_release);
}

/// Makes a commit the one the next writer builds on. Caller holds mtx.
void publishToWritersLocked(EnvImpl& e, TxnImpl* t, const Meta& m)
{
    WriterState& ws = *t->w;
    e.writerMeta = m;
    e.reclaimSkip.commit = m.commitId;
    e.reclaimSkip.oldest = ws.oldest;
    e.reclaimSkip.epoch = ws.exemptEpoch;
    e.reclaimSkip.from = ws.reclaimSkip;
    e.reclaimSkip.valid = true;
    e.carryOver.swap(ws.carryNext);
    // The inline entry is ours, gone, or the snapshot's carried forward as it was.
    if (ws.inlineOurs || !m.inlineCount) {
        e.inlineExemptTxn = ws.inlineOurs && ws.inlineOursExempt ? TxnId(m.inlineTxn) : 0;
        e.inlineExemptEpoch = ws.exemptEpoch;
    }
    e.freeTreePages = std::uint64_t(std::int64_t(e.freeTreePages) + ws.freeTreeDelta);
    e.occLog.record(m.txnid, ws.occTrack && !ws.occUnknown ? &ws.occWritten : nullptr);
    // Every snapshot still validated against, a reader's or an optimistic
    // commit's, is at or after the oldest one held, and a new one starts at
    // the newest readers may see; entries at or before that can no longer
    // conflict with anything.
    const EnvImpl::LiveReaders live = e.liveReaders();
    TxnId oldest = live.count ? live.oldest : TxnId(e.meta.txnid);
    if (!e.occPins.empty())
        oldest = std::min(oldest, TxnId(e.occPins.front().first));
    e.occLog.trim(oldest);
}

/// Makes the commit visible to everyone at once: every mode but pipelined Safe.
void publish(EnvImpl& e, TxnImpl* t, const Meta& m)
{
    std::lock_guard<std::mutex> lk(e.mtx);
    publishToReadersLocked(e, m);
    publishToWritersLocked(e, t, m);
}

/// A pipelined commit's meta has reached the device, by a later commit's data
/// flush or by its own: readers may see it now, and its committer may return.
/// Caller holds syncMtx.
void landPipelined(EnvImpl& e, bool carried)
{
    e.lastMetaCarried.store(carried, std::memory_order_relaxed);
    {
        std::lock_guard<std::mutex> lk(e.mtx);
        e.durableTxn = e.unflushedTxn;
        publishToReadersLocked(e, e.unflushedMeta);
    }
    e.durableSlot = e.unflushedSlot;
    e.unflushedTxn = 0;
    e.commitCv.notify_all();
}

/// Flushes pipelined commit `id`'s meta page itself, unless a later commit's
/// data flush carried it already.
void flushOwnMeta(EnvImpl& e, TxnId id)
{
    std::lock_guard<std::mutex> sl(e.syncMtx);
    if (e.unflushedTxn != id || e.failed.load())
        return;
    // The mapping by value, under mtx: a writer growing the file updates the
    // region's mapping in place, under mtx, while this runs without it.
    std::shared_ptr<MappedRegion> keep;  // where the mapping can move, this one stays mapped
    os::Mapping view;
    {
        std::lock_guard<std::mutex> lk(e.mtx);
        keep = e.region;
        view = e.region->m;
    }
    try {
        os::flushRange(e.fd, view, std::size_t(e.unflushedSlot) * e.pageSize, e.pageSize, e.commitFlush());
    } catch (...) {
        // The kernel may drop the page after a failed flush; see Failure.
        e.failed.store(true);
        e.commitCv.notify_all();
        throw;
    }
    landPipelined(e, false);
}

/// Builds the new meta and publishes it. What reaches the file, and when,
/// depends on the durability mode; in every mode a meta page is written only
/// after the data it names has been flushed, so it can never reach stable
/// storage before those pages. Torn writes of the meta page itself are
/// handled by the two-slot checksum scheme in loadMeta() (env.cpp), not by
/// write ordering.
TxnId writeMeta(TxnImpl* t)
{
    EnvImpl* e = t->env;
    WriterState& ws = *t->w;
    Meta m = t->meta;
    std::memcpy(m.magic, kMagic, sizeof m.magic);
    const bool seal = e->sealed && ws.manifestFits && !e->pipelined && e->dura == Durability::Safe;
    std::uint32_t version = std::max<std::uint32_t>(
        metaVersion(m), ws.prefixFormat ? kFormatPrefix : kOldestFormatVersion);
    if (seal)
        version = kFormatSealed | kMetaSealed;
    m.version = version;
    m.pageSize = std::uint32_t(e->pageSize);
    m.txnid = t->txnid;
    m.lastPgno = t->lastPgno;
    m.namedDbs = t->namedDbs;
    m.fileSize = t->region->m.size;
    m.freeTree = t->dbs[kFreeDbi].tree;
    m.mainTree = t->dbs[kMainDbi].tree;
    m.catalogTree = t->dbs[kCatalogDbi].tree;
    m.parentId = t->meta.commitId;
    m.parentChecksum = t->meta.checksum;
    m.commitId = newIdentity();
    const std::vector<PageNo>& carry = ws.carryNext;
    const std::size_t d = t->meta.deferredCount;
    const std::size_t inlineCount = ws.inlineOurs         ? ws.inlinePages.size()
                                    : !ws.inlineAbsorbed  ? std::size_t(t->meta.inlineCount)
                                                          : 0;
    if (carry.size() + inlineCount > m.deferredPages.size())
        throw Error(ErrorCode::MapFull,
                    "deferred free-page budget exceeded; reduce transaction size");
    m.deferredPages = {};
    std::copy(carry.begin(), carry.end(), m.deferredPages.begin());
    TxnId inlineTxn = 0;
    if (ws.inlineOurs) {
        std::copy(ws.inlinePages.begin(), ws.inlinePages.end(),
                  m.deferredPages.begin() + std::ptrdiff_t(carry.size()));
        inlineTxn = t->txnid;
    } else if (inlineCount) {
        for (std::size_t i = 0; i < inlineCount; ++i)
            m.deferredPages[carry.size() + i] = t->meta.deferredPages[d + i];
        inlineTxn = t->meta.inlineTxn;
    }
    m.deferredCount = std::uint32_t(carry.size());
    m.inlineCount = std::uint32_t(inlineCount);
    m.inlineTxn = inlineTxn;
    m.checksum = metaChecksum(m);

    if (e->pipelined) {
        std::lock_guard<std::mutex> sl(e->syncMtx);
        if (e->failed.load())
            throw Error(ErrorCode::BadTransaction,
                        "commit failed; close and reopen the environment");
        assignGrowing(e->syncRuns, ws.flushRuns.begin(), ws.flushRuns.end());
        if (e->unflushedTxn)
            e->syncRuns.insert(e->syncRuns.begin(), {e->unflushedSlot, e->unflushedSlot});
        const std::int64_t began = steadyNs();
        os::flushData(e->fd, t->region->m, e->syncRuns, e->pageSize, e->commitFlush());
        e->dataFlushNs.store(steadyNs() - began, std::memory_order_relaxed);
        if (e->unflushedTxn)
            landPipelined(*e, true);
        const unsigned slot = storeMeta(*e, t->region->m, m);
        e->unflushedTxn = m.txnid;
        e->unflushedSlot = slot;
        e->unflushedMeta = m;
        std::lock_guard<std::mutex> lk(e->mtx);
        publishToWritersLocked(*e, t, m);
        return m.txnid;
    }

    const bool lazyDue =
        e->dura == Durability::Lazy &&
        steadyNs() - e->lastSyncNs.load(std::memory_order_relaxed) >= e->syncIntervalNs;
    if (e->dura == Durability::Safe || e->dura == Durability::NoMetaSync) {
        std::lock_guard<std::mutex> sl(e->syncMtx);
        if (e->failed.load())
            throw Error(ErrorCode::BadTransaction,
                        "commit failed; close and reopen the environment");
        if (seal) {
            const unsigned slot = 1u - e->durableSlot;
            std::byte* page = t->region->m.base + std::size_t(slot) * e->pageSize;
            std::memcpy(e->metaUndo.data(), page, e->pageSize);
            assignGrowing(e->syncRuns, ws.flushRuns.begin(), ws.flushRuns.end());
            e->syncRuns.insert(e->syncRuns.begin(), {slot, slot});
            storeMeta(*e, t->region->m, m, &ws.manifest);
            try {
                os::flushData(e->fd, t->region->m, e->syncRuns, e->pageSize, e->commitFlush());
            } catch (...) {
                std::memcpy(page, e->metaUndo.data(), e->pageSize);
                os::recordMappedWrite(e->fd, std::uint64_t(slot) * e->pageSize, page, e->pageSize);
                throw;
            }
            markDurable(*e, m.txnid, slot);
            publish(*e, t, m);
            e->commitCv.notify_all();
            return 0;
        }
        os::flushData(e->fd, t->region->m, ws.flushRuns, e->pageSize, e->commitFlush());
        // The same barrier carried the previous NoMetaSync meta to the device.
        if (e->unflushedTxn) {
            markDurable(*e, e->unflushedTxn, e->unflushedSlot);
            e->unflushedTxn = 0;
        }
        const unsigned slot = storeMeta(*e, t->region->m, m);
        if (e->dura == Durability::Safe) {
            os::flushRange(e->fd, t->region->m, std::size_t(slot) * e->pageSize, e->pageSize, e->commitFlush());
            markDurable(*e, m.txnid, slot);
        } else {
            e->unflushedTxn = m.txnid;
            e->unflushedSlot = slot;
        }
        publish(*e, t, m);
    } else if (lazyDue) {
        std::lock_guard<std::mutex> sl(e->syncMtx);
        if (e->failed.load())
            throw Error(ErrorCode::BadTransaction,
                        "commit failed; close and reopen the environment");
        try {
            syncTo(*e, t->region->m, m);
        } catch (...) {
            e->failed.store(true);
            throw;
        }
        publish(*e, t, m);
    } else {
        // Lazy before its interval, and None: the meta lives in memory only.
        // Readers take their snapshot from e->meta, never from the file.
        publish(*e, t, m);
    }
    // After the flush, so a woken waiter's snapshot always contains the commit.
    e->commitCv.notify_all();
    return 0;
}

void commitNested(TxnImpl* t)
{
    TxnImpl* p = t->parent;
    WriterState& tw = *t->w;
    WriterState& pw = *p->w;

    tw.dirty.forEach([&](PageNo pgno, Page* buf) { pw.dirty.set(pgno, buf); });
    tw.spilled.forEach([&](PageNo pgno, Page* buf) { pw.spilled.set(pgno, buf); });
    pw.owned.insert(pw.owned.end(), tw.owned.begin(), tw.owned.end());
    tw.owned.clear();
    pw.pool.insert(pw.pool.end(), tw.pool.begin(), tw.pool.end());
    pw.runPool.insert(pw.runPool.end(), tw.runPool.begin(), tw.runPool.end());
    pw.spillPool.insert(pw.spillPool.end(), tw.spillPool.begin(), tw.spillPool.end());
    pw.spilledBytes += tw.spilledBytes;
    tw.spilledBytes = 0;

    const std::vector<PageNo>& retired = tw.retiredLocal;
    for (std::size_t i = 0; i < retired.size(); ++i) {
        const PageNo pgno = retired[i];
        if (Page* buf = pw.dirty.find(pgno)) {
            const unsigned n = isOverflow(buf) ? ovPages(buf) : 1u;
            p->recycle(buf, n);
            pw.dirty.erase(pgno);
            for (unsigned k = 0; k < n; ++k)
                pw.loose.push_back(pgno + k);
            while (i + 1 < retired.size() && retired[i + 1] > pgno && retired[i + 1] < pgno + n)
                ++i;
        } else if (Page* gone = pw.spilled.find(pgno)) {
            const Page* written = p->env->mapPage(*p->region, pgno);
            const unsigned n = isOverflow(written) ? ovPages(written) : 1u;
            if (n == 1 && gone != TxnImpl::releasedBuffer())
                pw.spillPool.push_back(gone);
            pw.spilled.erase(pgno);
            for (unsigned k = 0; k < n; ++k)
                pw.loose.push_back(pgno + k);
            while (i + 1 < retired.size() && retired[i + 1] > pgno && retired[i + 1] < pgno + n)
                ++i;
        } else {
            pw.retiredLocal.push_back(pgno);
        }
    }
    pw.loose.insert(pw.loose.end(), tw.loose.begin(), tw.loose.end());
    pw.pending.insert(pw.pending.end(), tw.pending.begin(), tw.pending.end());
    pw.prefixFormat = pw.prefixFormat || tw.prefixFormat;
    if (pw.occTrack) {
        pw.occUnknown = pw.occUnknown || tw.occUnknown;
        if (!pw.occUnknown)
            pw.occWritten.insert(pw.occWritten.end(), tw.occWritten.begin(), tw.occWritten.end());
    }

    p->lastPgno = t->lastPgno;
    p->namedDbs = t->namedDbs;
    p->resizeDbs(t->dbs.size());
    for (std::size_t i = 0; i < t->dbs.size(); ++i) {
        const std::uint8_t wasDirty = p->dbs[i].dirty;
        p->dbs[i] = t->dbs[i];
        p->dbs[i].dirty |= wasDirty;
    }
    pw.clearEdges();
    ++p->root()->seq;
}

/// The last step of every transaction: mark it done and hand its memory back.
void finish(TxnImpl* t)
{
    t->finished = true;
    t->releaseResources();
}

/// Ends a read transaction (nested or not): unpins its snapshot so pages it
/// protected can be reclaimed and stale mappings released.
void finishReader(TxnImpl* t)
{
    EnvImpl* e = t->env;
    t->region.reset();
    if (t->readerSlot >= 0) {
        // Registered without the lock, and gone without it: the slot is free once
        // nothing of the snapshot is read any more. A mapping a growth replaced waits
        // for the next transaction that ends under the lock.
        EnvImpl::ReaderSlot& slot = e->readerSlots[t->readerSlot];
        t->readerSlot = -1;
        finish(t);
        slot.pin.store(0, std::memory_order_seq_cst);
        // The last handle went while this ran, and passed over the slot.
        if (e->handles.load(std::memory_order_seq_cst) == 0)
            e->dropIdleReaderObjects();
        return;
    }
    std::lock_guard<std::mutex> lk(e->mtx);
    e->readerRelease(t->txnid);
    e->releaseStaleRegions();
    if (t->parent)
        t->parent->child = nullptr;
    finish(t);
}

/// Ends the root write transaction, handing the writer slot back.
void finishWriter(TxnImpl* t)
{
    EnvImpl* e = t->env;
    finish(t);
    {
        std::lock_guard<std::mutex> lk(e->mtx);
        e->releaseStaleRegions();
    }
    e->writersPending.fetch_sub(1, std::memory_order_relaxed);
    e->writeMtx.unlock();
}

void abortNested(TxnImpl* t)
{
    TxnImpl* p = t->parent;
    WriterState& tw = *t->w;
    WriterState& pw = *p->w;
    p->root()->meta.roots = tw.savedRoots;

    pw.owned.insert(pw.owned.end(), tw.owned.begin(), tw.owned.end());
    tw.owned.clear();
    tw.dirty.forEach([&](PageNo pgno, Page* buf) {
        const unsigned n = isOverflow(buf) ? ovPages(buf) : 1u;
        p->recycle(buf, n);
        for (unsigned k = 0; k < n; ++k)
            pw.loose.push_back(pgno + k);
    });
    pw.pool.insert(pw.pool.end(), tw.pool.begin(), tw.pool.end());
    pw.runPool.insert(pw.runPool.end(), tw.runPool.begin(), tw.runPool.end());
    pw.spillPool.insert(pw.spillPool.end(), tw.spillPool.begin(), tw.spillPool.end());
    tw.spilled.forEach([&](PageNo pgno, Page*) {
        const Page* written = t->env->mapPage(*t->region, pgno);
        const unsigned n = isOverflow(written) ? ovPages(written) : 1u;
        for (unsigned k = 0; k < n; ++k)
            pw.loose.push_back(pgno + k);
    });
    pw.spilledBytes += tw.spilledBytes;
    tw.spilledBytes = 0;
    pw.loose.insert(pw.loose.end(), tw.loose.begin(), tw.loose.end());
    p->lastPgno = std::max(p->lastPgno, t->lastPgno);

    ++p->root()->seq;
}

}  // namespace

void txnCommit(TxnImpl* t, TxnId* awaitLater)
{
    if (awaitLater)
        *awaitLater = 0;
    EnvImpl* e = t->env;
    if (t->child)
        throw Error(ErrorCode::BadTransaction, "commit the nested transaction first");
    if (t->readOnly) {
        finishReader(t);
        return;
    }
    if (t->parent) {
        commitNested(t);
        t->parent->child = nullptr;
        finish(t);
        return;
    }
    if (e->failed.load()) {
        finishWriter(t);
        throw Error(ErrorCode::BadTransaction, "commit failed; close and reopen the environment");
    }

    WriterState& ws = *t->w;
    bool untouched = true;
    TxnId pending = 0;
    if (ws.occTrack && !ws.occUnknown) {
        std::sort(ws.occWritten.begin(), ws.occWritten.end());
        ws.occWritten.erase(std::unique(ws.occWritten.begin(), ws.occWritten.end()),
                            ws.occWritten.end());
    }
    try {
        e->commitOverBudget = e->spill || ws.maintenance;
        flushNamedTrees(t);
        updateFreelist(t);
        e->commitOverBudget = false;
        {
            std::lock_guard<std::mutex> lk(e->mtx);
            e->growLocked((t->lastPgno + 1) * std::uint64_t(e->pageSize));
        }
        untouched = false;
        writePages(t);
        pending = writeMeta(t);
        if (e->ship)
            e->ship->capture(e->writerMeta, ws.flushRuns, t->region->m.base);
    } catch (...) {
        e->commitOverBudget = false;
        if (!untouched)
            e->failed.store(true);
        finishWriter(t);
        throw;
    }
    finishWriter(t);  // the next writer may start while this one's meta waits
    if (e->lagAgeNs > 0 && e->lagCallback)
        reportReaderLag(*e);
    if (pending) {
        if (awaitLater)
            *awaitLater = pending;
        else
            awaitDurable(*e, pending);
    }
}

/// Calls Options::onReaderLag() when the oldest reader is older than its limit, at most once per interval.
void reportReaderLag(EnvImpl& e)
{
    const std::int64_t now = steadyNs();
    ReaderLag lag;
    {
        std::lock_guard<std::mutex> lk(e.mtx);
        const EnvImpl::LiveReaders live = e.liveReaders();
        if (!live.count || live.oldest >= e.meta.txnid)
            return;
        if (now - live.since < e.lagAgeNs)
            return;
        if (now - e.lagLastNs.load(std::memory_order_relaxed) < e.lagIntervalNs)
            return;
        lag.snapshot = live.oldest;
        lag.ageMs = std::uint64_t((now - live.since) / 1000000);
        lag.pinnedPages = e.carryOver.size() + e.writerMeta.inlineCount + e.freeTreePages;
        lag.fileSize = e.region->m.size;
        e.lagLastNs.store(now, std::memory_order_relaxed);
    }
    try {
        e.lagCallback(lag);
    } catch (...) {
    }
}

void awaitDurable(EnvImpl& e, TxnId id)
{
    // Only a pipelined commit waits for its own meta. Under Lazy and None the
    // durable commit lags on purpose, and no flush here would move it.
    if (!e.pipelined)
        return;
    // Worth waiting for a successor to carry the meta when one is visible, or
    // when the last meta was carried and so commits are arriving as a stream;
    // for about two data flushes at most, about what flushing it here costs.
    // A lone writer flushes at once and pays no wait.
    constexpr std::int64_t kMinPatienceNs = 50'000;
    const std::int64_t patience =
        std::max(kMinPatienceNs, 2 * e.dataFlushNs.load(std::memory_order_relaxed));
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::nanoseconds(patience);
    std::unique_lock<std::mutex> lk(e.mtx);
    while (e.durableTxn < id) {
        if (e.failed.load())
            throw Error(ErrorCode::IoError,
                        "a flush failed before this commit's meta reached the device; close and "
                        "reopen the environment");
        const bool successor = e.writersPending.load(std::memory_order_relaxed) != 0 ||
                               e.occWaiting.load(std::memory_order_relaxed) != 0 ||
                               e.lastMetaCarried.load(std::memory_order_relaxed);
        if (!successor || std::chrono::steady_clock::now() >= deadline) {
            lk.unlock();
            flushOwnMeta(e, id);
            lk.lock();
            continue;
        }
        e.commitCv.wait_until(lk, deadline);
    }
}

void syncEnv(EnvImpl& e, bool force)
{
    Meta m;
    os::Mapping view;
    std::shared_ptr<MappedRegion> keep;
    TxnId durable;
    {
        std::lock_guard<std::mutex> lk(e.mtx);
        m = e.meta;
        keep = e.region;  // where the mapping can move, this one stays mapped
        view = e.region->m;
        durable = e.durableTxn;
        if (e.deferredMeta() && m.txnid > durable)
            e.syncTarget = m.txnid;
    }
    if (e.deferredMeta()) {
        // A failed flush may have lost pages the in-memory meta names; it
        // must never be written. The store reopens on its last durable meta.
        if (e.failed.load())
            throw Error(ErrorCode::BadTransaction,
                        "commit failed; close and reopen the environment");
        if (m.txnid > durable)
            syncTo(e, view, m);
        else if (force)
            os::syncFile(e.fd, true);
        return;
    }
    if (!force && e.dura == Durability::Safe)
        return;
    os::flushRange(e.fd, view, 0, view.size);
    os::syncFile(e.fd, true);
    if (e.unflushedTxn) {
        if (e.pipelined) {
            landPipelined(e, false);
        } else {
            markDurable(e, e.unflushedTxn, e.unflushedSlot);
            e.unflushedTxn = 0;
        }
    }
}

void txnAbort(TxnImpl* t)
{
    while (t->child)
        txnAbort(t->child);
    if (t->readOnly) {
        finishReader(t);
        return;
    }
    if (t->parent) {
        abortNested(t);
        t->parent->child = nullptr;
        finish(t);
        return;
    }
    finishWriter(t);
}

// ---------------------------------------------------------------- shrink ---

void absorbFreeList(TxnImpl* t)
{
    while (reclaimMore(t)) {}
}

PageNo shrinkLimit(const TxnImpl* t, std::uint64_t slack)
{
    const WriterState& ws = *t->w;
    const std::uint64_t free = ws.reclaim.size() - ws.reclaimPos;
    const std::uint64_t end = std::uint64_t(t->lastPgno) + 1 + slack;
    return end > free + 2 ? PageNo(end - free) : PageNo(2);
}

std::size_t freeBelow(const TxnImpl* t, PageNo limit)
{
    const WriterState& ws = *t->w;
    const auto begin = ws.reclaim.begin() + std::ptrdiff_t(ws.reclaimPos);
    return std::size_t(std::lower_bound(begin, ws.reclaim.end(), limit) - begin);
}

PageNo allocBelow(TxnImpl* t, unsigned count, PageNo limit)
{
    WriterState& ws = *t->w;
    auto& rc = ws.reclaim;
    if (ws.noSpend)
        return kInvalidPage;
    for (std::size_t i = ws.reclaimPos; i + count <= rc.size() && rc[i] + count - 1 < limit; ++i) {
        if (rc[i] + count - 1 == rc[i + count - 1]) {
            const PageNo p = rc[i];
            if (i == ws.reclaimPos && count == 1)
                ++ws.reclaimPos;
            else
                rc.erase(rc.begin() + std::ptrdiff_t(i), rc.begin() + std::ptrdiff_t(i + count));
            if (t->env->deferredMeta())
                t->env->noteBorn(p, count);
            return p;
        }
    }
    return kInvalidPage;
}

std::uint64_t cutFreeTail(TxnImpl* t)
{
    WriterState& ws = *t->w;
    auto& rc = ws.reclaim;
    std::size_t k = 0;
    while (k < rc.size() - ws.reclaimPos && rc[rc.size() - 1 - k] == t->lastPgno - k &&
           t->lastPgno - k > 1)
        ++k;
    if (!k)
        return 0;
    rc.resize(rc.size() - k);
    t->lastPgno -= k;
    t->env->validation.invalidate(t->lastPgno + 1, unsigned(k));
    return k;
}

// ----------------------------------------------------------------- spill ---

void TxnImpl::spill(std::uint64_t room)
{
    const std::uint64_t limit = env->dirtyLimit;
    const std::uint64_t target = room < limit ? std::min(limit / 2, limit - room) : 0;
    const std::size_t ps = env->pageSize;
    const bool release = env->spillReleases;
    Arena::Scope scratchScope(env->writeScratch);
    std::size_t maxGone = 0;
    std::size_t dirtyCount = 0;
    if (release && !root()->w->holdsBuffers) {
        env->buffers.hold();
        root()->w->holdsBuffers = true;
    }
    for (TxnImpl* a = this; a; a = a->parent) {
        maxGone += a->w->pool.size() + a->w->runPool.size();
        dirtyCount += a->w->dirty.size();
    }
    if (release)
        maxGone += dirtyCount;
    using GoneItem = std::pair<Page*, unsigned>;
    GoneItem* goneBuf = release && maxGone ? env->writeScratch.allocArray<GoneItem>(maxGone) : nullptr;
    std::size_t goneCount = 0;
    struct HandBack
    {
        TxnImpl* t;
        GoneItem* gone;
        std::size_t* count;
        ~HandBack()
        {
            if (!gone || !*count)
                return;
            std::sort(gone, gone + *count);
            const auto byBuffer = [](const auto& x, const auto& y) { return x.first < y.first; };
            for (TxnImpl* a = t; a; a = a->parent)
                a->w->owned.erase(
                    std::remove_if(a->w->owned.begin(), a->w->owned.end(),
                                   [&](const GoneItem& o) {
                                       return std::binary_search(gone, gone + *count, o, byBuffer);
                                   }),
                    a->w->owned.end());
            t->env->buffers.release(gone, *count);
            *count = 0;
        }
    } handBack{this, goneBuf, &goneCount};
    std::uint64_t idle = 0;
    for (TxnImpl* a = this; a; a = a->parent) {
        WriterState& aw = *a->w;
        const std::size_t one = env->buffers.allocationSize(1);
        for (Page* buf : aw.pool) {
            if (release) {
                goneBuf[goneCount++] = {buf, 1u};
                continue;
            }
            os::discardMemory(buf, one);
            aw.spillPool.push_back(buf);
        }
        idle += aw.pool.size() * one;
        if (!release)
            aw.spilledBytes += aw.pool.size() * one;
        aw.pool.clear();
        for (const auto& [buf, n] : aw.runPool) {
            const std::size_t held = env->buffers.allocationSize(n);
            if (release) {
                goneBuf[goneCount++] = {buf, n};
            } else {
                os::discardMemory(buf, held);
                aw.spilledBytes += held;
            }
            idle += held;
        }
        aw.runPool.clear();
    }
    env->dirtyBytes.fetch_sub(idle, std::memory_order_relaxed);
    SpillCandidate* list =
        dirtyCount ? env->writeScratch.allocArray<SpillCandidate>(dirtyCount) : nullptr;
    std::size_t candidates = 0;
    const std::uint32_t now = env->touchClock;
    for (TxnImpl* a = this; a; a = a->parent)
        a->w->dirty.forEach([&](PageNo pn, Page* buf) {
            if (isBranch(buf))
                return;
            const unsigned n = isOverflow(buf) ? ovPages(buf) : 1u;
            const auto stamp = readLittle<std::uint32_t>(reinterpret_cast<std::byte*>(buf) +
                                                         std::size_t(n) * ps - kPageChecksumBytes);
            list[candidates++] = {now - stamp, pn, buf, a};
        });
    std::uint64_t over = env->dirtyBytes.load(std::memory_order_relaxed);
    over = over > target ? over - target : 0;
    if (candidates)
        std::sort(list, list + candidates, [](const SpillCandidate& x, const SpillCandidate& y) {
            return x.age > y.age || (x.age == y.age && x.pgno < y.pgno);
        });
    std::size_t take = 0;
    for (std::uint64_t freed = 0; take < candidates && freed < over; ++take)
        freed +=
            env->buffers.allocationSize(isOverflow(list[take].buf) ? ovPages(list[take].buf) : 1u);
    if (take)
        std::sort(list, list + take,
                  [](const SpillCandidate& x, const SpillCandidate& y) { return x.pgno < y.pgno; });
    std::uint64_t pages = 0;
    for (std::size_t idx = 0; idx < take; ++idx) {
        const SpillCandidate& s = list[idx];
        TxnImpl* a = s.owner;
        WriterState& aw = *a->w;
        Page* buf = s.buf;
        const PageNo p = s.pgno;
        std::byte* base = a->region->m.base;
        const unsigned n = sealForFile(buf, ps);
        const std::size_t bytes = std::size_t(n) * ps;
        env->validation.invalidate(p, n);
        if (kWriteThroughMapping) {
            std::memcpy(base + p * ps, buf, bytes);
            os::recordMappedWrite(env->fd, p * std::uint64_t(ps), base + p * ps, bytes);
        } else {
            os::writeAt(env->fd, p * std::uint64_t(ps), buf, bytes);
        }
        const std::size_t held = env->buffers.allocationSize(n);
        aw.dirty.erase(p);
        if (release) {
            aw.spilled.set(p, releasedBuffer());
            goneBuf[goneCount++] = {buf, n};
        } else {
            os::discardMemory(buf, held);
            aw.spilled.set(p, buf);
            aw.spilledBytes += held;
        }
        env->dirtyBytes.fetch_sub(held, std::memory_order_relaxed);
        pages += n;
    }
    env->spilledPages.fetch_add(pages, std::memory_order_relaxed);
    env->spillExhausted =
        take == candidates && env->dirtyBytes.load(std::memory_order_relaxed) > target;
    ++root()->seq;
}

Page* TxnImpl::unspill(PageNo p)
{
    WriterState& ws = *w;
    Page* buf = ws.spilled.find(p);
    if (!buf)
        return nullptr;
    const Page* written = getPage(p, true, PageKind::Either);
    const unsigned n = isOverflow(written) ? ovPages(written) : 1u;
    const std::size_t held = env->buffers.allocationSize(n);
    chargeDirty(env, held);
    const bool released = buf == releasedBuffer();
    if (released) {
        buf = env->buffers.acquire(n);
        try {
            ws.owned.emplace_back(buf, n);
        } catch (...) {
            env->buffers.release(buf, n);
            throw;
        }
        env->dirtyBytes.fetch_add(held, std::memory_order_relaxed);
    }
    std::memcpy(buf, written, std::size_t(n) * env->pageSize);
    ws.spilled.erase(p);
    ws.dirty.set(p, buf);
    if (!released) {
        ws.spilledBytes -= held;
        env->dirtyBytes.fetch_add(held, std::memory_order_relaxed);
    }
    env->unspilledPages.fetch_add(n, std::memory_order_relaxed);
    env->spillExhausted = false;
    touch(buf, n);
    return buf;
}

}  // namespace nosql::internal
