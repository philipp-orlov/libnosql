// Copyright (c) 2026 Philipp Orlov
// SPDX-License-Identifier: Apache-2.0

// libnosql -- a minimalistic, single-file, ACID key/value store.
//
//   * copy-on-write B+tree (shadow paging) -- no write-ahead log
//   * single writer / many concurrent readers, MVCC snapshot isolation
//   * named sub-databases, arbitrarily nested write transactions
//   * one file, no side-car lock files, Linux + Windows
//
#pragma once

#include <cstddef>
#include <cstdint>
#include <chrono>
#include <filesystem>
#include <functional>
#include <iterator>
#include <memory>
#include <optional>
#include <string>
#include <type_traits>
#include <utility>
#include <vector>

#include "nosql/error.hpp"
#include "nosql/slice.hpp"

/// The default of Env::Options::pipelineCommits(). A build can turn it on for
/// every store (CMake option NOSQL_PIPELINE_COMMITS_DEFAULT), which is how the
/// whole test suite runs pipelined.
/// The default of Env::Options::writerUsesReadCache(): on. It takes effect on stores
/// opened with cacheReadChecksums(). A build can turn it off (CMake option
/// NOSQL_WRITER_CACHE_DEFAULT=OFF), for running the suite the other way.
#ifndef NOSQL_WRITER_CACHE_DEFAULT
#define NOSQL_WRITER_CACHE_DEFAULT 1
#endif
/// The default of Env::Options::sealedCommits(): on. A build can turn it off (CMake
/// option NOSQL_SEALED_COMMITS_DEFAULT=OFF), for running the suite the other way.
#ifndef NOSQL_SEALED_COMMITS_DEFAULT
#define NOSQL_SEALED_COMMITS_DEFAULT 1
#endif
#ifndef NOSQL_PIPELINE_COMMITS_DEFAULT
#define NOSQL_PIPELINE_COMMITS_DEFAULT 0
#endif

/// A build can give every new byte- or reverse-ordered tree, the main one
/// included, DbFlags::PrefixKeys (CMake option NOSQL_PREFIX_KEYS_DEFAULT),
/// which is how the whole test suite runs on compressed pages.
#ifndef NOSQL_PREFIX_KEYS_DEFAULT
#define NOSQL_PREFIX_KEYS_DEFAULT 0
#endif

namespace nosql {

namespace internal {
struct EnvImpl;
struct TxnImpl;
struct CursorImpl;
}  // namespace internal

class Env;
class Txn;
namespace inspect {
struct Access;
}
class Db;
class Cursor;
class OptimisticTxn;

// ---------------------------------------------------------------- enums ---

/// Sub-database creation / ordering flags.
enum class DbFlags : std::uint32_t
{
    None = 0,
    Create = 1u << 0,      ///< Create the sub-database if it does not exist
    IntegerKey = 1u << 1,  ///< fixed-width little-endian uint32_t or uint64_t keys
    ReverseKey = 1u << 2,  ///< compare keys back-to-front (good for suffixes)
    /// Store the bytes a page's keys share once per page, leaves and branch
    /// pages alike, so keys with long common parts take fewer pages: their
    /// prefix in byte order, their suffix with ReverseKey. Not with
    /// IntegerKey; set when the sub-database is created, and a reopen need
    /// not repeat it. A key a cursor returns from such a database is
    /// assembled in the cursor and valid until it moves.
    PrefixKeys = 1u << 3,
};
constexpr DbFlags operator|(DbFlags a, DbFlags b) noexcept
{
    return DbFlags(std::uint32_t(a) | std::uint32_t(b));
}
constexpr bool operator&(DbFlags a, DbFlags b) noexcept
{
    return (std::uint32_t(a) & std::uint32_t(b)) != 0;
}

/// How `Db::put` treats a key that is already present.
enum class PutMode
{
    Upsert = 0,    ///< insert or overwrite (default)
    InsertUnique,  ///< fail with ErrorCode::KeyExists if present
    UpdateOnly,    ///< fail with ErrorCode::NotFound if absent
    Append,        ///< bulk-load fast path; key must be > every existing key
};

/// How much the store fsyncs on commit. Every mode is copy-on-write without a
/// log; they differ only in when the meta page that publishes a commit is
/// written and flushed. Each one opens on a consistent snapshot after a
/// process crash or a power loss; what differs is how many of the newest
/// commits that snapshot may be missing.
///
/// Under Lazy and None the newest meta lives in memory only. A sync -- a Lazy
/// commit that finds Options::syncInterval() elapsed, Env::sync(), or the
/// store closing -- flushes the data, writes that meta and flushes its page.
/// Until then a crash of either kind reopens the store on the last sync, so a
/// page that snapshot names is not reused before the next sync even once a
/// later commit has replaced it. Pages written since the sync are reused as
/// under Safe. Each page of the synced snapshot waits at most once, so the
/// file stays within about twice the data the last sync held.
enum class Durability
{
    Safe = 0,    ///< every commit is on stable storage when it returns:
                 ///< nothing committed is ever lost. One flush of data and
                 ///< meta together with Options::sealedCommits() (the
                 ///< default), else data, then the meta page
    NoMetaSync,  ///< flush data on every commit, the meta page with the next
                 ///< one: a crash may lose the last commit
    None,        ///< flush only on Env::sync() and when the store closes; a
                 ///< crash loses everything since the last of these. For bulk
                 ///< import and scratch stores.
    Lazy,        ///< flush when a commit finds Options::syncInterval() elapsed
                 ///< since the last sync, on Env::sync() and when the store
                 ///< closes; a crash loses at most the commits since then
                 ///< (group commit: two device flushes per interval).
};

// ---------------------------------------------------------------- stats ---

struct TreeStats
{
    std::uint32_t pageSize = 0;
    std::uint32_t depth = 0;
    std::uint64_t branchPages = 0;
    std::uint64_t leafPages = 0;
    std::uint64_t overflowPages = 0;
    std::uint64_t entries = 0;
};

struct EnvStats
{
    std::uint32_t pageSize = 0;
    std::uint64_t fileSize = 0;      ///< bytes currently allocated to the file
    std::uint64_t mapSize = 0;       ///< bytes currently mapped
    std::uint64_t usedPages = 0;     ///< highest page in use + 1
    std::uint64_t freePages = 0;     ///< pages parked in the reclaim list
    std::uint64_t lastTxn = 0;       ///< id of the newest committed transaction
    std::uint64_t oldestReader = 0;  ///< snapshot pinning reclamation, if any
    std::uint32_t readers = 0;       ///< live read transactions
    std::uint64_t bufferBytes = 0;   ///< Page buffers held for reuse
    std::uint64_t captureFailures = 0;
    std::uint64_t capturedTxnid = 0;
    std::uint64_t dirtyBytes = 0;
    std::uint64_t durableTxn = 0;  ///< newest commit known to be on stable storage
    /// Sealed commits: the id of a commit newer than the one the store opened on, whose
    /// meta page was in the file but not all of its pages, so that it was passed over.
    /// After a power cut that is a commit that never finished, and never returned. With
    /// no power cut in between it means a page of the newest commit was damaged since:
    /// that commit is lost, and this is the only report of it. Zero otherwise.
    std::uint64_t rolledBackTxn = 0;
    /// OptimisticTxn::commit() calls in progress, and how many of them wait
    /// in the queue behind the group being applied.
    std::uint32_t optimisticCommits = 0;
    std::uint32_t optimisticQueued = 0;
    /// Pages written early by spilling (Env::Options::dirtyLimit) since the
    /// environment opened, and how many of them a write read back.
    std::uint64_t spilledPages = 0;
    std::uint64_t unspilledPages = 0;
    /// How long the oldest live read snapshot has been open, in milliseconds (0 without readers).
    std::uint64_t oldestReaderAgeMs = 0;
    /// Free pages while a reader older than the newest commit is open: an upper bound of what
    /// readers hold back from reuse (0 without such a reader).
    std::uint64_t pinnedPages = 0;
};

/// What Env::Options::onReaderLag() reports.
struct ReaderLag
{
    std::uint64_t snapshot = 0;     ///< transaction id of the oldest live snapshot
    std::uint64_t ageMs = 0;        ///< how long it has been open
    std::uint64_t pinnedPages = 0;  ///< see EnvStats::pinnedPages
    std::uint64_t fileSize = 0;
};

// ------------------------------------------------------------------ db ----

/// A handle to one sub-database (B+tree), scoped to the transaction that
/// produced it. Copyable, and it keeps its transaction's bookkeeping alive:
/// using a handle after its transaction has finished raises
/// ErrorCode::BadTransaction instead of touching released memory.
class Db
{
public:
    Db() = default;

    bool valid() const noexcept { return txn_ != nullptr; }
    explicit operator bool() const noexcept { return valid(); }
    unsigned handle() const noexcept { return dbi_; }
    const std::string& name() const;
    DbFlags flags() const;

    // --- reads ---
    std::optional<Slice> get(Slice key) const;
    Slice at(Slice key) const;  ///< throws ErrorCode::NotFound
    bool contains(Slice key) const;
    std::uint64_t count() const;  ///< number of entries
    /// Entries with keys in [lo, hi); an empty `lo` counts from the first
    /// entry and an empty `hi` to the last. O(log n): every branch slot
    /// carries the entry count of its subtree.
    std::uint64_t countRange(Slice lo, Slice hi) const;
    bool empty() const { return count() == 0; }
    TreeStats stats() const;

    // --- writes ---
    /// Returns false only for the non-throwing "expected" misses:
    /// insertUnique on an existing key, updateOnly on a missing key.
    bool put(Slice key, Slice value, PutMode mode = PutMode::Upsert) const;
    /// Allocate `size` bytes of value space in-place and return a writable view.
    WritableSlice reserve(Slice key, std::size_t size, PutMode mode = PutMode::Upsert) const;
    bool erase(Slice key) const;  ///< false if the key was absent
    void clear() const;           ///< drop every entry, keep the sub-database
    void drop() const;            ///< drop entries and the sub-database itself

    // --- iteration ---
    class Cursor cursor() const;

    /// A borrowed, forward-iterable window over the sub-database.
    /// `for (auto [k, v] : d.all())`
    class Range;
    Range all() const;
    Range from(Slice lo) const;               ///< [lo, end)
    Range upto(Slice hi) const;               ///< [begin, hi)
    Range between(Slice lo, Slice hi) const;  ///< [lo, hi)
    /// Every key that starts with p in the sub-database's order: with
    /// ReverseKey, which reads keys back to front, every key ending with p.
    Range prefix(Slice p) const;

private:
    friend class Txn;
    friend class Cursor;
    Db(std::shared_ptr<internal::EnvImpl> e, std::shared_ptr<internal::TxnImpl> t, unsigned dbi)
        : env_(std::move(e)), txn_(std::move(t)), dbi_(dbi)
    {}
    /// Holding the store as well as the transaction is what lets a handle
    /// outlive both and still report cleanly instead of reading freed memory.
    std::shared_ptr<internal::EnvImpl> env_;
    std::shared_ptr<internal::TxnImpl> txn_;
    unsigned dbi_ = 0;
};

// -------------------------------------------------------------- cursor ----

/// A positioned iterator over one sub-database.
///
/// Cursors survive mutations made through the same transaction: they
/// re-anchor themselves on the recorded key when the tree shape changes.
class Cursor
{
public:
    Cursor() noexcept = default;
    Cursor(Cursor&&) noexcept;
    Cursor& operator=(Cursor&&) noexcept;
    Cursor(const Cursor&) = delete;
    Cursor& operator=(const Cursor&) = delete;
    ~Cursor();

    /// True while the cursor sits on a live entry.
    bool valid() const;
    explicit operator bool() const { return valid(); }

    Slice key() const;
    Slice value() const;
    std::pair<Slice, Slice> item() const { return {key(), value()}; }

    bool first();
    bool last();
    bool next();
    bool prev();
    /// Position on the first key >= `k`. False if no such key exists.
    bool seek(Slice k);
    /// Position on `k` exactly. False (and unpositioned) if absent.
    bool seekExact(Slice k);

    // Move and read in one call: on success `key` and `value` hold the entry
    // the cursor landed on, valid as key() and value() would be. Cheaper than
    // moving and then asking, which a scan does once per entry.
    bool first(Slice& key, Slice& value);
    bool next(Slice& key, Slice& value);
    bool seek(Slice k, Slice& key, Slice& value);
    /// Position on `k` exactly and hand back its value; false (and
    /// unpositioned) if absent.
    bool seekExact(Slice k, Slice& value);

    bool put(Slice key, Slice value, PutMode mode = PutMode::Upsert);
    /// Erase the current entry and advance to the next one. False at the end.
    bool erase();

    class Db db() const;

    /// Moves `n` entries forward without visiting them, in O(log n). False
    /// (and unpositioned) when that runs past the last entry.
    bool skip(std::uint64_t n);

    /// True while this cursor reads `db` in its still-open transaction.
    /// Keeping such a cursor instead of asking `db` for a new one keeps its
    /// position: a seek near it then stays within the current leaf rather
    /// than descending from the root.
    bool boundTo(const class Db& db) const noexcept;

private:
    friend class Db;
    friend class Db::Range;
    explicit Cursor(internal::CursorImpl* c) noexcept : impl_(c) {}
    internal::CursorImpl* impl_ = nullptr;
};

/// Half-open key window, produced by `Db::all()` and friends.
class Db::Range
{
public:
    struct Entry
    {
        Slice key;
        Slice value;
    };

    class Iterator
    {
    public:
        using value_type = Entry;
        using difference_type = std::ptrdiff_t;
        using iterator_category = std::input_iterator_tag;

        Entry operator*() const { return owner_->current(); }
        Iterator& operator++()
        {
            atEnd_ = !owner_->step();
            return *this;
        }
        bool operator==(const Iterator& o) const noexcept { return atEnd_ == o.atEnd_; }
        bool operator!=(const Iterator& o) const noexcept { return !(*this == o); }

    private:
        friend class Range;
        Iterator() = default;
        Iterator(Range* r, bool atEnd) : owner_(r), atEnd_(atEnd) {}
        Range* owner_ = nullptr;
        bool atEnd_ = true;
    };

    Iterator begin() { return Iterator(this, !rewind()); }
    Iterator end() { return Iterator(this, true); }

private:
    friend class Db;
    Range(class Cursor c, std::optional<std::string> lo, std::optional<std::string> hi,
          std::optional<std::string> pfx)
        : cur_(std::move(c)), lo_(std::move(lo)), hi_(std::move(hi)), prefix_(std::move(pfx))
    {}

    bool rewind();  ///< position on the first entry of the window
    bool step();    ///< advance, staying inside the window
    Entry current() const;

    class Cursor cur_;
    std::optional<std::string> lo_, hi_, prefix_;
};

// ----------------------------------------------------------------- txn ----

/// A transaction. Move-only; aborts on destruction unless committed.
class Txn
{
public:
    bool belongsTo(const Env& env) const noexcept;
    Txn() noexcept = default;
    Txn(Txn&&) noexcept;
    Txn& operator=(Txn&&) noexcept;
    Txn(const Txn&) = delete;
    Txn& operator=(const Txn&) = delete;
    ~Txn();

    bool valid() const noexcept { return impl_ != nullptr; }
    explicit operator bool() const noexcept { return valid(); }
    bool isReadOnly() const;
    std::uint64_t id() const;
    /// For a read transaction: true while its snapshot is the newest one this environment has published, that is,
    /// while a read transaction begun now would see the same data. Costs two atomic loads. A caller that runs many
    /// short reads keeps one transaction and begins another only when this turns false. False when it cannot tell
    /// (a reader the environment had no free slot for); always true for a write transaction.
    bool isLatest() const;

    /// Open (and optionally create) a named sub-database. `name` empty or
    /// omitted selects the unnamed main tree.
    class Db db(Slice name = Slice(), DbFlags flags = DbFlags::None);
    class Db mainDb() { return db(); }

    bool hasDb(Slice name) const;
    std::vector<std::string> listDbs() const;
    void dropDb(Slice name);

    /// Begin a child transaction on top of this one. The parent is frozen
    /// until the child commits (changes fold in) or aborts (changes vanish).
    Txn nested();
    /// Run `fn(child)` in a nested transaction: commit on return, abort on throw.
    template <class F>
    decltype(auto) nested(F&& fn)
    {
        Txn child = nested();
        if constexpr (std::is_void_v<decltype(fn(child))>) {
            fn(child);
            child.commit();
        } else {
            decltype(auto) r = fn(child);
            child.commit();
            return r;
        }
    }

    void commit();
    void abort();

private:
    friend class Env;
    friend class OptimisticTxn;  // commits a group without waiting for its flush
    friend void checkIntegrity(Txn&);
    friend struct inspect::Access;
    friend void copySnapshot(Txn&, const std::filesystem::path&);
    /// commit(), except that a pipelined commit's wait for durability is left
    /// to the caller: its id goes to `*awaitLater` (zero when there is none).
    void commit(std::uint64_t* awaitLater);
    Txn(std::shared_ptr<internal::EnvImpl> e, std::shared_ptr<internal::TxnImpl> t) noexcept
        : env_(std::move(e)), impl_(std::move(t))
    {}
    std::shared_ptr<internal::EnvImpl> env_;
    std::shared_ptr<internal::TxnImpl> impl_;
};

// ----------------------------------------------------------------- env ----

/// The store itself: one file, one memory map, one writer lock.
class Env
{
public:
    /// Fluent open builder: `Env::Options().pageSize(8192).open("data.db")`.
    class Options
    {
    public:
        /// Page size for a store being created. Opening an existing store adopts
        /// whatever it was created with; pinning a different value here is an
        /// error rather than a silent mismatch.
        Options& pageSize(std::size_t bytes)
        {
            pageSize_ = bytes;
            return *this;
        }
        /// Hard upper bound on the file. The file grows on demand and the map
        /// follows. On POSIX a writable store reserves this much address space
        /// at open (address space only: no memory, no swap), so growing never
        /// moves the mapping. The default is 64 GiB,
        /// a ceiling for a database that owns its disk, not a budget: a consumer
        /// that shares a volume should set a bound from its own capacity so a
        /// runaway writer fails with MapFull instead of filling the volume.
        Options& maxSize(std::uint64_t bytes)
        {
            maxSize_ = bytes;
            return *this;
        }
        Options& initialSize(std::uint64_t bytes)
        {
            initialSize_ = bytes;
            return *this;
        }
        Options& growthStep(std::uint64_t bytes)
        {
            growth_ = bytes;
            return *this;
        }
        Options& maxDbs(unsigned n)
        {
            maxDbs_ = n;
            return *this;
        }
        Options& readOnly(bool on = true)
        {
            readOnly_ = on;
            return *this;
        }
        Options& createIfMissing(bool on = true)
        {
            create_ = on;
            return *this;
        }
        Options& errorIfExists(bool on = true)
        {
            exclusive_ = on;
            return *this;
        }
        /// Permission bits of a store file this open creates (POSIX; applied
        /// exactly, whatever the umask). Default 0600: the file holds
        /// application data. An existing file keeps the mode it has.
        Options& fileMode(unsigned mode)
        {
            fileMode_ = mode;
            return *this;
        }
        /// Reserve disk blocks when the file grows (fallocate), so a full disk
        /// is reported as ErrorCode::IoError at the growth instead of later, when
        /// a hole in the sparse file is touched. On by default. The file then
        /// occupies its whole size on disk; turn it off for a sparse one.
        Options& preallocate(bool on = true)
        {
            preallocate_ = on;
            return *this;
        }
        /// The store is memory mapped and protected by flock. On a network or
        /// user-space filesystem (NFS, SMB, FUSE, ...) flock is not dependable
        /// across hosts and a remote truncation or I/O error kills the process
        /// with SIGBUS, so opening one is refused (ErrorCode::Unsupported)
        /// unless this is set. Supported: local filesystems (ext4, xfs, btrfs,
        /// tmpfs, ...).
        Options& allowNetworkFilesystem(bool on = true)
        {
            allowNetworkFilesystem_ = on;
            return *this;
        }
        Options& sync(Durability d)
        {
            durability_ = d;
            return *this;
        }
        /// Under Durability::Safe, let a commit's meta page reach the device
        /// with the next commit's data instead of with a flush of its own. A
        /// commit still returns only once it is durable, and readers still see
        /// only durable commits; what changes is that the writer slot is handed
        /// on before the meta is flushed, so the next writer builds on the
        /// commit meanwhile, and a stream of commits costs one device flush
        /// each instead of two. A commit that no other writer follows soon
        /// flushes its own meta. Ignored under the other durability modes.
        /// How many times an optimistic commit waiting for its group yields
        /// the processor before it sleeps. Without device flushes a group
        /// takes microseconds, about what a sleep and a wake cost, so a few
        /// hundred yields usually see the commit done; zero sleeps at once,
        /// which suits a host with fewer cores than committing threads. On a
        /// 4-core host 256 beat 16 and 64, and beat a budget adapted to how
        /// long waits turned out. Default 256.
        Options& commitSpins(unsigned yields)
        {
            commitSpins_ = yields;
            return *this;
        }
        Options& pipelineCommits(bool on = true)
        {
            pipelineCommits_ = on;
            return *this;
        }
        /// Under Durability::Safe, make a commit durable with one device flush
        /// instead of two. A commit otherwise flushes its pages and then, separately,
        /// the meta page that names them, so that the meta can never reach the device
        /// before the pages. A sealed commit writes both and flushes once; its meta
        /// page lists every page the commit wrote with that page's checksum, and a
        /// store being opened takes such a meta only if every listed page is there,
        /// falling back to the commit before it otherwise, as it does for a torn meta
        /// page. The guarantee is unchanged: a commit that has returned is durable,
        /// and the store always opens on a whole commit. Still no log, and nothing to
        /// replay: opening checks the newest commit's pages, a few hundred at most.
        ///
        /// A commit that wrote more pages or runs than its meta page can list (192 at
        /// 4 KiB pages; none at 1 KiB) flushes twice as before. Without effect under
        /// the other durability modes and with pipelineCommits(). The first sealed
        /// commit raises the store to format 9, which older builds refuse.
        ///
        /// One difference to know: a store being opened cannot tell a sealed commit
        /// that never reached the device from one that did and has a damaged page
        /// since. Either way it opens on the commit before and says so in
        /// EnvStats::rolledBackTxn, where without this option the damaged page would
        /// be reported as ErrorCode::Corrupted when it is read. Only the newest commit
        /// is ever in question. On by default; sealedCommits(false) keeps the two
        /// flushes and the store at the format it has.
        Options& sealedCommits(bool on = true)
        {
            sealedCommits_ = on;
            return *this;
        }
        /// Whether a commit's flush empties the drive's own cache. On macOS that is a
        /// system call of its own (F_FULLFSYNC, about 4 ms). Off, a commit ends with a
        /// write barrier (F_BARRIERFSYNC, under 1 ms): a crash of the process or of the
        /// system loses nothing, a power loss can lose the newest commits, and the store
        /// still opens on a whole commit. Env::sync() goes to the media either way. Other
        /// systems have one kind of flush, and this changes nothing there. On by default.
        Options& flushDriveCache(bool on = true)
        {
            flushDriveCache_ = on;
            return *this;
        }
        /// Under Durability::Lazy, the first commit at least this long after
        /// the last sync runs the next one. Only commits (and Env::sync())
        /// sync unless backgroundSync() is on, so a store that stops
        /// committing keeps its newest commits in memory until Env::sync() or
        /// close. Zero syncs every commit. Default one second.
        Options& syncInterval(std::chrono::milliseconds interval)
        {
            syncInterval_ = interval;
            return *this;
        }
        /// Called by a committing writer, at most once per `interval`, while the oldest reader has
        /// been open longer than `age`: a forgotten read transaction keeps every page retired after
        /// it, and the file grows by about a commit's worth of pages per commit until it ends. Runs
        /// on the writer's thread after the commit is published and outside every lock; it must not
        /// start a transaction on this Env.
        Options& onReaderLag(std::chrono::milliseconds age, std::chrono::milliseconds interval,
                             std::function<void(const ReaderLag&)> callback)
        {
            lagAge_ = age;
            lagInterval_ = interval;
            lagCallback_ = std::move(callback);
            return *this;
        }
        /// Under Durability::Lazy, also sync from a thread of the store's own:
        /// once each syncInterval, if commits are waiting and none has synced
        /// within the interval. An idle store's newest commits then reach the
        /// device within about two intervals, as a busy one's do within one.
        /// A failed sync poisons the store, as a failed Env::sync() does; the
        /// next transaction reports it. Off by default, when the store starts
        /// no threads; ignored under the other modes and with a zero interval.
        Options& backgroundSync(bool on = true)
        {
            backgroundSync_ = on;
            return *this;
        }
        /// Let read transactions trust a page checksum this process has
        /// already verified. Copy-on-write makes a committed page immutable
        /// until a later commit recycles its number, and the writer replaces the
        /// cached check for exactly the pages it rewrites (the bytes it sealed
        /// itself count as checked), so the cache is
        /// exact with respect to this process's own writes and is shared by
        /// every reader for the life of the environment. What it cannot see is
        /// the file changing underneath the process -- media or memory faults
        /// -- so every remembered check is dropped after `revalidateAfter()`.
        /// Off by default: then every access verifies. With it on, a write
        /// transaction's reads use the cache too unless writerUsesReadCache(false).
        Options& cacheReadChecksums(bool on = true)
        {
            cacheReadChecksums_ = on;
            return *this;
        }
        /// Let a write transaction trust a page check remembered by cacheReadChecksums()
        /// when it only reads the page: its gets, seeks and scans then cost what a
        /// reader's do instead of a checksum per page per access. Whatever a writer
        /// carries into the next snapshot is still verified when it does so: a page is
        /// checked at the moment it is copied forward, and an overflow run when it is
        /// moved or released, so damage is never sealed under a new checksum. What the
        /// option gives up is the check on bytes the writer hands to the caller, exactly
        /// as cacheReadChecksums() does for readers. On by default, and without effect
        /// unless cacheReadChecksums() is on.
        Options& writerUsesReadCache(bool on = true)
        {
            writerUsesReadCache_ = on;
            return *this;
        }
        /// How long a cached page check may be trusted before the next access
        /// verifies again; zero means for ever. Only meaningful with
        /// cacheReadChecksums(). Default one minute.
        Options& revalidateAfter(std::chrono::milliseconds interval)
        {
            revalidateAfter_ = interval;
            return *this;
        }
        /// Payload bytes of page buffers to keep recycled between transactions.
        /// Includes overflow runs whose rounded size fits the budget; zero
        /// disables retention. Raise it for the steady dirty working set.
        /// Allocation metadata and OS mapping granularity are additional costs.
        Options& bufferCache(std::size_t bytes)
        {
            bufferCache_ = bytes;
            return *this;
        }
        Options& dirtyLimit(std::uint64_t bytes)
        {
            dirtyLimit_ = bytes;
            return *this;
        }
        /// On by default: a write transaction that reaches dirtyLimit writes
        /// some of its pages to the file early, at the page numbers they will
        /// commit at, and gives their memory back, instead of failing with
        /// ErrorCode::OutOfMemory. A page it touches again is read back. In such
        /// a transaction a slice it returned may then read different bytes,
        /// though never unmapped memory; copy what you need across writes.
        Options& spillDirtyPages(bool on = true)
        {
            spillDirtyPages_ = on;
            return *this;
        }
        /// Off by default: a value that needs several contiguous pages looks
        /// through a part of the free list, then takes new pages at the end of
        /// the file. On: it looks through all of the list and takes the shortest
        /// run that is long enough, so a store that rewrites large values of
        /// changing size keeps its size. Such an allocation, and its commit,
        /// then take time in proportion to the free list.
        Options& bestFit(bool on = true)
        {
            bestFit_ = on;
            return *this;
        }
        /// Capture every commit's changed pages into `dir` so a replica can be
        /// advanced from them. Off by default; roughly doubles the bytes a
        /// commit writes. See nosql/replication.hpp and docs/replication.md.
        Options& shipTo(std::filesystem::path dir)
        {
            ship_ = std::move(dir);
            return *this;
        }
        /// How many segment files to keep. A replica whose checkpoint has
        /// aged out of them needs a fresh base image instead of a delta, so
        /// this is really "how far behind a replica may fall".
        Options& shipRetain(unsigned segments)
        {
            shipRetain_ = segments;
            return *this;
        }
        /// Roll to a new segment once the current one passes this size.
        Options& shipSegmentSize(std::uint64_t bytes)
        {
            shipSegment_ = bytes;
            return *this;
        }

        Env open(const std::filesystem::path& path) const;

    private:
        friend class Env;
        std::size_t pageSize_ = 0;  // 0 = 4096 for a new store, adopt for an old one
        std::uint64_t maxSize_ = 64ull << 30;
        std::uint64_t initialSize_ = 0;
        std::uint64_t growth_ = 0;
        unsigned maxDbs_ = 128;
        bool readOnly_ = false;
        bool create_ = true;
        bool exclusive_ = false;
        unsigned fileMode_ = 0600;
        bool preallocate_ = true;
        bool allowNetworkFilesystem_ = false;
        Durability durability_ = Durability::Safe;
        bool pipelineCommits_ = NOSQL_PIPELINE_COMMITS_DEFAULT;
        bool sealedCommits_ = NOSQL_SEALED_COMMITS_DEFAULT;
        bool flushDriveCache_ = true;
        unsigned commitSpins_ = 256;
        std::chrono::milliseconds syncInterval_{1000};
        std::chrono::milliseconds lagAge_{0}, lagInterval_{0};
        std::function<void(const ReaderLag&)> lagCallback_;
        bool backgroundSync_ = false;
        bool cacheReadChecksums_ = false;
        bool writerUsesReadCache_ = NOSQL_WRITER_CACHE_DEFAULT;
        std::chrono::milliseconds revalidateAfter_{60000};
        std::size_t bufferCache_ = 32u << 20;
        std::uint64_t dirtyLimit_ = 256ull << 20;
        bool spillDirtyPages_ = true;
        bool bestFit_ = false;
        std::filesystem::path ship_;
        std::uint64_t shipSegment_ = 64ull << 20;
        unsigned shipRetain_ = 16;
    };

    static Options configure() { return Options(); }

    Env() noexcept = default;
    Env(Env&&) noexcept = default;
    Env& operator=(Env&& other) noexcept;
    Env(const Env&) = delete;
    Env& operator=(const Env&) = delete;
    ~Env();

    /// Convenience: open with all defaults.
    explicit Env(const std::filesystem::path& path) { *this = configure().open(path); }

    bool valid() const noexcept { return impl_ != nullptr; }
    explicit operator bool() const noexcept { return valid(); }

    const std::filesystem::path& path() const;
    EnvStats stats() const;
    std::size_t pageSize() const;
    std::size_t maxKeySize() const;

    /// Begin an explicit transaction. Only one write transaction may be live
    /// at a time; `writeTxn()` blocks until the current one finishes.
    Txn writeTxn();
    /// The same, but gives up with ErrorCode::Busy if the writer slot is still
    /// taken after `timeout`.
    Txn writeTxn(std::chrono::milliseconds timeout);
    Txn readTxn();

    /// Scoped form: commits when `fn` returns, aborts if it throws.
    template <class F>
    decltype(auto) write(F&& fn)
    {
        Txn t = writeTxn();
        if constexpr (std::is_void_v<decltype(fn(t))>) {
            fn(t);
            t.commit();
        } else {
            decltype(auto) r = fn(t);
            t.commit();
            return r;
        }
    }

    template <class F>
    decltype(auto) read(F&& fn) const
    {
        Txn t = const_cast<Env*>(this)->readTxn();
        if constexpr (std::is_void_v<decltype(fn(t))>) {
            fn(t);
            t.abort();
        } else {
            decltype(auto) r = fn(t);
            t.abort();
            return r;
        }
    }

    /// Give the file's free tail back to the filesystem: moves the pages that
    /// lie near the end of the file, tree pages and overflow runs, down into
    /// free pages below, then cuts the run of free pages that ends the file
    /// and truncates it, each step made durable before the next. Returns the
    /// bytes the file lost. Pages an open read transaction may still see are
    /// neither moved from nor cut, so call it with none open to get them all;
    /// it takes the write slot like any writer. On Windows, where a mapped
    /// file cannot be cut, the store stops using the tail but the file keeps
    /// its size, and it returns 0.
    std::uint64_t shrink();
    /// As shrink(), but gives up with ErrorCode::Busy when the write slot (or another shrink) is not
    /// free within `timeout` in total, however many steps it takes.
    std::uint64_t shrink(std::chrono::milliseconds timeout);

    /// Make every commit so far durable now. Under Lazy and None this is the
    /// sync described at Durability: flush the data, write the newest meta,
    /// flush its page. Under NoMetaSync it flushes the pending meta page.
    /// Under Safe it does nothing unless `force`, which flushes the file and
    /// its metadata. Blocks neither readers nor the writer, only another sync.
    /// A failure poisons the environment (see Env::writeTxn).
    void sync(bool force = true);

    /// The durability mode now: the one the store was opened with, or the last one set.
    Durability durability() const;
    /// Change the durability mode of the open store, for every handle on it. It waits for the
    /// write slot, makes every commit so far durable (as sync()), and the commits that follow
    /// use `mode`. With `backgroundSync`, a store set to Lazy also syncs from a thread of its
    /// own, as with Options::backgroundSync(). Throws ErrorCode::InvalidArgument for a read-only
    /// store and for one opened with pipelineCommits(), and ErrorCode::Busy when the write slot
    /// is not free within `timeout`. Do not call it from a thread that holds a write transaction.
    void setDurability(Durability mode, bool backgroundSync = false,
                       std::chrono::milliseconds timeout = std::chrono::milliseconds::max());

    /// Options::flushDriveCache() of the open store, for every handle on it: read, and set for the commits that follow.
    bool flushDriveCache() const;
    void setFlushDriveCache(bool on);

    /// Forget every cached page check (see Options::cacheReadChecksums), so
    /// the next access to each page verifies it again. A no-op without the
    /// cache.
    void invalidateReadCache();

    /// Id of the newest committed write transaction, which increases by one
    /// per commit. Zero for a store that has never been written to.
    std::uint64_t commitGeneration() const noexcept;

    /// Blocks until commitGeneration() differs from `seen`, or the timeout
    /// elapses, and returns the generation observed. Spurious wakeups are
    /// absorbed; a commit that lands between a caller's read of
    /// commitGeneration() and its call here returns immediately rather than
    /// being slept through.
    ///
    /// Waiting does not hold the writer slot, so a waiter never blocks the
    /// commit it is waiting for.
    std::uint64_t waitForCommit(std::uint64_t seen, std::chrono::milliseconds timeout) const;

    /// Release this handle. The store closes once the last transaction that
    /// referenced it has finished; under Lazy and None closing syncs first.
    /// That sync cannot report a failure, so call sync() before closing to
    /// see one.
    void close();

    /// Another handle on the same open store: no second open, descriptor or
    /// lock. Every handle may begin transactions from its own thread (readers
    /// run concurrently, one writer at a time); the store closes when the last
    /// handle and transaction are gone.
    Env share() const;

private:
    Txn beginWriter();  // the writer slot is held
    std::uint64_t shrinkWith(const std::chrono::milliseconds* timeout);
    friend class Options;
    friend class Txn;
    friend class OptimisticTxn;  // commit publishes the keys it wrote
    explicit Env(std::shared_ptr<internal::EnvImpl> e) noexcept;
    void release() noexcept;  // gives this handle's share of the store back
    /// Shared so that a transaction (and any handle it produced) keeps the file
    /// and its mapping alive even if the `Env` object is destroyed first.
    std::shared_ptr<internal::EnvImpl> impl_;
};

/// Walk every tree reachable from `t` and validate it: Page headers, key
/// ordering inside and across pages, branch separators, Page accounting, and
/// that no page is reachable twice. Throws ErrorCode::Corrupted describing the
/// first problem found. Intended for tests and for triaging a suspect store.
void checkIntegrity(Txn& t);

/// Rebuild `src` into a fresh, densely packed store at `dst`.
/// Reclaims space that the in-place free list cannot return to the file.
void compact(const std::filesystem::path& src, const std::filesystem::path& dst);

/// Library version, e.g. "1.0.26.1205".
const char* version() noexcept;

}  // namespace nosql
