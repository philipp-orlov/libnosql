# libnosql

A single-file, embedded, ACID key/value store in C++17.

**Format 7:** little-endian metadata, in-tree XXH3-64 page/run checksums, a separate database catalog,
persistent identities, deferred free-page state, a free list kept in leaf-sized chunks, entry counts
in every branch slot, and a meta page that carries a small free-list entry and the roots of recently
written sub-databases. Pages are 1 KiB to 64 KiB. Formats 7 to 9 are supported (a store moves to format 8 when it first uses `PrefixKeys`, to 9 with its first sealed commit); any other file is rejected
as incompatible rather than misread (replication bundles and segments moved to version 6 with it).
`nosql compact source.db compacted.db` builds a separate compacted store;
archives must be handled separately and physical replication restarts from a new base.
`Blob::storedChecksum()` returns the 64-bit digest; use
`hasChecksum()` to distinguish a header-only rebuild from a known checksum.

* **Copy-on-write B+tree, no write-ahead log.** A commit writes new pages
  where nothing old points, flushes them, then flips a meta page. There is no
  log to replay, no recovery pass on open, and no torn state to clean up.
* **One writer, many readers, MVCC (Multi-Version Concurrency Control).**
  Readers take a snapshot and never block or get blocked; the writer never
  waits for a reader.
* **Named sub-databases** and **arbitrarily nested transactions**.
* **One file.** No `.lck` side files, no journals, no directories.
* **Optional blob storage** in a side-car tar archive, indexed by the store
  and readable by `tar(1)`. Reads are zero-copy.
* **Optional durable message queues** with leases, redelivery and
  dead-lettering, transactional end to end.
* **Optional replication**: ship a commit's changed pages to a replica, which
  applies them with no tree work at all.
* **Linux and Windows**, 64-bit.

```cpp
#include "nosql/nosql.hpp"

auto store = nosql::Env::configure()
                 .pageSize(4096)
                 .maxSize(8ull << 30)
                 .open("app.db");

store.write([](nosql::Txn& t) {
    auto users = t.db("users", nosql::DbFlags::Create);
    users.put("alice", "admin");
    t.nested([](nosql::Txn& savepoint) {       // rolls back on throw
        savepoint.db("users").put("bob", "editor");
    });
});

store.read([](nosql::Txn& t) {
    auto users = t.db("users");
    if (auto role = users.get("alice")) std::puts(role->chars());
    for (auto [name, role] : users.prefix("a")) { /* ordered */ }
});
```

## Building

libcore is a git submodule in `deps/`. Run `git submodule update --init` after the clone. An installed libcore wins
over it. To build against another checkout, set `NOSQL_LIBCORE_DIR`.

```sh
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build --parallel 4
cmake -E chdir build ctest --output-on-failure
```

Options: `NOSQL_BUILD_TESTS`, `NOSQL_BUILD_EXAMPLES`, `NOSQL_BUILD_TOOLS`,
`NOSQL_BUILD_BENCHMARKS` (off by default), `NOSQL_ENABLE_ASAN`, and the subsystem
switches `NOSQL_WITH_BLOB`, `NOSQL_WITH_MQ` (needs blob storage) and
`NOSQL_WITH_REPLICATION`, all on by default. A consumer that only needs the
key/value layer switches the rest off; examples and the command-line tool are then
skipped, and `shipTo()` fails with `ErrorCode::Unsupported` without replication.
The library needs a 64-bit target and CMake refuses to configure otherwise.
**No third-party libraries or vendored code.** The published XXH3-64 algorithm is
independently implemented in standard C++17, with allocation-free one-shot and
streaming paths. The long-input loop has a NEON kernel on ARM64 and SSE2 plus
run-time-selected AVX2 kernels on Intel/AMD x86-64, with portable scalar code as
the fallback; all produce identical digests and none needs compiler flags.
Builds need no downloads; only the standard library and OS threading/I/O
facilities are required.
All maintained `.hpp` files live under `include`: public headers in `include/nosql`,
private headers in `include/nosql/internal`, and helpers in `include/tests` and
`include/examples`. Internal code uses `nosql::internal`; OS and checksum sources
live in `src/internal`. Only public API headers are installed.
The Release suite passes 20/20 tests, and so does an ASan/UBSan build (both run
natively on aarch64 Ubuntu 20.04 with GCC 9.4 on 2026-09-29). `mqsteady` had failed an
acknowledgement-count assertion in an earlier sanitizer run; the test counted a delivery
before its ack, and a consumer delayed past its lease counted one that another had
settled. It now counts only acks that settle. See [docs/design.md](docs/design.md).
CI runs the suite in Release, under ASan/UBSan, and under Clang's ThreadSanitizer
(`.github/workflows/ci.yml`), and on Windows with MSVC, where the `hardening`
(POSIX file modes, symlinks, close-on-exec) and `allocbudget` (glibc heap
statistics) suites do not apply. Big-endian runtime validation remains a separate
gate. A MinGW build, run under Wine, passes all but four suites: three crash as a
thread that used cursors exits, in the per-thread cursor pool's destructor under
MinGW's thread-local runtime, and one trips over libstdc++'s `copy_file`. MSVC is
the Windows compiler to use.
Consume it from another project with `find_package(nosql)` and link
`nosql::nosql`, or just `add_subdirectory`.

### ARM64 (aarch64) Linux

C++17 and CMake 3.16 are sufficient. Ubuntu 20.04's default GCC 9 toolchain can
build the library, tests and examples; no compiler PPA and no source changes
are needed. Run on the target from the project root:

```sh
sudo apt update
sudo apt install build-essential cmake
cmake -S . -B build-arm64 -DCMAKE_BUILD_TYPE=Release
cmake --build build-arm64 --parallel 4
cmake -E chdir build-arm64 ctest --output-on-failure -j2
```

For a build tuned to one machine, optionally add `-DCMAKE_CXX_FLAGS=-mcpu=native`
when configuring. Use a fresh build directory rather than a cache from another
machine. All 20 suites pass natively on ARM64 Ubuntu 20.04 with GCC 9.4; this
checks the compiler and standard library, not any
particular board or its vendor kernel. `tests/Ubuntu2004.Dockerfile` builds with
`-pedantic-errors` on stock Ubuntu 20.04 (CMake 3.16), runs the suite, installs the
package and builds and runs `tests/InstalledConsumer` against it; that container
check has not been re-run for this revision. To run it:

```sh
tar -cf - CMakeLists.txt cmake include src tests examples tools | \
  docker build --platform linux/arm64 -f tests/Ubuntu2004.Dockerfile \
    -t libnosql-cpp17-ubuntu2004 -
```

`MessageQueue::sendBatch` accepts a `const Slice*` and count, or a contiguous
container such as `std::vector<Slice>`, `std::array<Slice, N>` or a C array.
Container forwarding does not allocate or copy the input. A null pointer is
valid only with a zero count. Rebuild consumers after this API change; persisted
format-7 bytes and checksum values are unchanged.

## Testing in CI/CD

The suite is plain CTest: no external test framework, no fixtures to install,
no network, and every case cleans up its own scratch directory under the
system temp path. `ctest` exits non-zero if anything fails, so a pipeline
needs nothing more than the three commands above.

Twenty-eight test binaries are registered in a full build, each with a 900-second timeout
(the `mq`, `mqsteady`, replication and `tar` entries exist only when their subsystem
is built):

| test | what it covers |
|---|---|
| `basic` | open/put/get/erase, page-size handling, `Append` bulk loads |
| `env` | option validation, growth, reopening, compaction, sync modes |
| `cursor` | positioning, ranges, erase-while-iterating, re-anchoring |
| `named` | sub-databases, flags, directory hiding, drop |
| `nested` | savepoints, deep nesting, abort semantics |
| `overflow` | large values, overflow runs, reclaim of runs |
| `reclaim` | free list, GC rules, drop returning pages, free-list runs, `shrink()` with and without a reader open |
| `steady` | long-run plateau: page count and file size stop moving |
| `memory` | allocation-free warm reuse, slab page buffers, bounded scratch, mapping ownership and allocation failures |
| `allocbudget` | zero heap allocations per warm transaction, a flat heap across churn rounds, slices that survive a growth |
| `mvcc` | snapshot isolation, readers versus writer, reader pinning, waiting writers served within a bounded number of commits |
| `torture` | randomized operation mixes checked against a `std::map` oracle (open-ended: `fuzz/fuzz_ops.cpp`, every tree flavour, nested and optimistic transactions, spills, shrinks, reopens and compactions) |
| `stress` | everything at once, for the thread sanitizer: a spilling writer, optimistic group commits and `shrink()` while readers check every snapshot and hold slices into it |
| `optimistic` | `OptimisticTxn`: conflict detection, retries, group commit, escalation |
| `separators` | shortest branch separators at splits, rebalances and bulk loads |
| `pipeline` | pipelined `Safe` commits: visibility only once durable, failure handling |
| `spill` | transactions many times `dirtyLimit`: same pages as unbounded, nested commit and abort, cursors and arguments across a spill, coldest pages first, trees of mostly branch pages, values of half the budget, commits whose free list passes it, `shrink()` under a budget |
| `corrupt` | pages that pass their checksum but lie about their layout: opening, reading and writing must end in an `Error`, never a stray read or write (fuzzing: `NOSQL_BUILD_FUZZERS`, `fuzz/fuzz_pages.cpp`) |
| `prefix` | `DbFlags::PrefixKeys`: the same contents as a plain tree in fewer leaves and branch pages, shared suffixes in reverse order, seeks and scans, nesting, compaction, the format version |
| `power` | every write and flush recorded and replayed: at each point, images that keep any subset of the unflushed sectors must open whole on a committed snapshot no older than the last one reported durable, in every durability mode, spilling and shrinking commits included (open-ended: `fuzz/fuzz_power.cpp`, workloads the fuzzer picks) |
| `mq` | queue semantics: FIFO, leases, redelivery, dead-lettering |
| `mqsteady` | queues under sustained send/receive: no unbounded growth |
| `replication` | checkpoints, base images, bundle format, apply, divergence |
| `replicationtorture` | randomized workloads: a replica must match the primary exactly (open-ended: `fuzz/fuzz_replication.cpp`, segments and bundles damaged, swapped and applied out of order) |
| `fault` | deterministic I/O and partial-write failures around commit/apply/compaction; power cuts at each step of a `NoMetaSync` commit and of a `Lazy`/`None` sync |
| `format` | little-endian bytes, 64-bit page/run hashes, catalog separation, compaction and unsupported-format rejection |
| `checksum` | golden digests, independent reference equality, streaming splits, alignment and concurrency |
| `tar` | the `BlobStorage` side-car archive and its index |
| `hardening` | owner-only file creation, symlink refusal, close-on-exec, network-filesystem detection, preallocation and disk-full at growth, truncation behind the process, handles poisoned by a failed sync or commit barrier, `MapFull` not poisoning, shared handles |

### Useful invocations

The `--test-dir` examples below require CMake 3.20 or newer. With CMake 3.16,
use `cmake -E chdir build ctest ...` as above.

```sh
ctest --test-dir build --output-on-failure          # the default gate
ctest --test-dir build -j8                          # tests are independent
ctest --test-dir build -R 'basic|cursor|named'      # fast subset for PRs
ctest --test-dir build -E 'torture|steady'          # skip the long ones
ctest --test-dir build -R torture --repeat until-fail:50   # flake hunting
ctest --test-dir build --output-junit results.xml   # CMake 3.21+, for reports
```

`steady` and `torture` are the long-running ones (a few seconds in Release,
considerably more under sanitizers); the rest finish in well under a second.

### Sanitizers

`NOSQL_ENABLE_ASAN=ON` puts `-fsanitize=address,undefined` on the library's
`PUBLIC` interface, so everything linking it is instrumented too. Thread
sanitizer has no dedicated option because it must not be combined with ASan;
pass the flags directly (`-DCMAKE_CXX_FLAGS=-fsanitize=thread
-DCMAKE_EXE_LINKER_FLAGS=-fsanitize=thread`). Under sanitizers set
`ASAN_OPTIONS=detect_leaks=1` and `UBSAN_OPTIONS=halt_on_error=1:print_stacktrace=1`.

### Notes for pipeline authors

* Tests write to the system temp directory, so a container needs a writable
  `TMPDIR` — the default is fine, a read-only root filesystem is not.
* Nothing binds a port and nothing shares state between cases, so `ctest -j`
  is safe up to the parallelism the disk can take.
* `steady` asserts on page counts and file sizes; it is the test to watch for
  a regression in allocation or reclamation, and it is deterministic.
* `torture` is randomized but seeded, so a failure reproduces exactly.
* Under sanitizers, raise `--timeout` (the per-test default here is 900s) and
  expect the suite to take an order of magnitude longer.
* To smoke-test the examples in the same pipeline, run
  `./build/examples/example_quickstart` in a scratch directory; each example
  is self-contained, and a library error propagates out of `main` as an
  uncaught exception, so a broken build fails the step.

## The API in one page

### Opening

`Env::configure()` returns a fluent builder. Everything has a sensible
default, so `nosql::Env store("app.db")` works too.

| setting | default | meaning |
|---|---|---|
| `pageSize(n)` | 4096 (new store) | power of two in [1024, 65536]. An existing store's page size is adopted automatically; pinning a different one is an error. |
| `maxSize(n)` | 64 GiB | hard ceiling; exceeding it raises `MapFull`. On POSIX a writable store reserves this much address space at open (no memory or swap), so growth never moves the mapping. A ceiling for a database that owns its disk, not a budget: set it from your own capacity if the volume is shared. |
| `initialSize(n)` | 16 pages | pre-size the file to avoid early growth. |
| `growthStep(n)` | max(1 MiB, 64 pages) | minimum growth increment; growth is also geometric. |
| `maxDbs(n)` | 128 | how many named sub-databases can be open at once. |
| `readOnly()` | off | map read-only, take a shared file lock. |
| `createIfMissing(b)` | on | |
| `errorIfExists(b)` | off | fail if the file is already there. |
| `fileMode(mode)` | 0600 | permission bits of a store file this open creates (POSIX, applied exactly whatever the umask); an existing file keeps its mode. |
| `preallocate(b)` | on | `fallocate` when the file grows, so a full disk is an `IoError` at growth instead of a fault later; the file then occupies its whole size on disk. |
| `allowNetworkFilesystem(b)` | off | NFS, SMB, FUSE and similar are refused with `ErrorCode::Unsupported` (Linux): `flock` is not dependable there and remote truncation arrives as SIGBUS. |
| `sync(Durability)` | `Durability::Safe` | see below. |
| `sealedCommits(b)` | on | under `Safe`, one device flush per commit instead of two: the meta page lists the pages the commit wrote, and a store being opened takes it only if they are all there. About half the commit latency; raises the store to format 9. Off: two flushes, as before. See `docs/design.md`, "Sealed commits". |
| `syncInterval(d)` | 1 second | under `Durability::Lazy`, the first commit this long after the last sync runs the next one; zero syncs every commit. |
| `cacheReadChecksums(b)` | off | let readers trust a page check this process already made; see the integrity tradeoff below. |
| `writerUsesReadCache(b)` | on | with `cacheReadChecksums()`, a write transaction's reads trust those checks too; what it copies forward is still verified. Off: a write transaction verifies every page it reads. |
| `revalidateAfter(d)` | 1 minute | how long a cached page check may be trusted; zero means for ever. |
| `bufferCache(n)` | 32 MiB | page buffers kept recycled between transactions. |
| `dirtyLimit(n)` | 256 MiB | active dirty page buffers; a transaction past it spills pages to the file early; zero disables. |
| `spillDirtyPages(on)` | on | off: a write past `dirtyLimit` fails with `ErrorCode::OutOfMemory` instead. |
| `shipTo(dir)`, `shipRetain(n)`, `shipSegmentSize(n)` | off, 16, 64 MiB | change shipping; see Replication. |

Store files are also opened close-on-exec, never through a symbolic link, and are
refused if the effective user does not own them (root excepted). `Env` is a shared
handle: `Env::share()` returns another handle on the same open store, with no second
open or lock, so each thread can hold its own.

`cacheReadChecksums()` is an opt-in read optimization. Copy-on-write makes a
committed page immutable until a later commit recycles its number, and the
writer replaces the remembered check for exactly the pages it rewrites before it
publishes them (the bytes it sealed itself count as checked), so a check made by
any read transaction stays good for every later one, on every thread, until the
page really changes. What the cache cannot
see is the file changing underneath the process -- a media or memory fault --
so every remembered check is dropped after `revalidateAfter()` (default one
minute), and `Env::invalidateReadCache()` drops them on demand.
`checkIntegrity(txn)` always verifies. With `writerUsesReadCache()`, which is on
unless turned off, a write transaction's gets, seeks and scans trust the remembered checks
like a reader's (200,000 random gets over 500,000 entries: 865 ns each in a
write transaction without it, 430 ns with it, the same as in a read
transaction), and it verifies instead at the points where bytes would enter the
next snapshot: a page when it is copied forward, an overflow run when it is
replaced, moved or released. Damage is therefore still never sealed under a new
checksum; what is given up is the check on bytes handed to the caller, as for
readers. The bitmap costs one bit
per page number of `maxSize` (2 MiB for the 64 GiB default at 4 KiB pages,
capped at 4 MiB); pages beyond the cap verify on every access. The default keeps
every-read verification. This option does not change format-7 files, checksum
values, durability, or replication.

### Transactions

`Env::write(fn)` and `Env::read(fn)` run `fn` in a transaction that commits on
return and rolls back on exception. `Env::writeTxn()` / `Env::readTxn()`
hand you a move-only `Txn` that aborts in its destructor unless you
`commit()`.

Only one write transaction exists at a time; `writeTxn()` blocks until the
current one finishes, and `writeTxn(timeout)` gives up with `ErrorCode::Busy`
if the writer slot is still taken when the timeout runs out. A waiting writer
gets the slot within a few commits of those queued ahead of it, so a thread
committing in a loop cannot keep the others out. `Txn::nested()` opens a child transaction — a savepoint.
The parent is frozen until the child commits (changes fold in) or aborts
(changes vanish). Nesting is unlimited in depth.

### Sub-databases

`Txn::db(name, flags)` opens a named B+tree; `Txn::db()` with no name is the
main tree. `DbFlags::Create` creates on demand; `DbFlags::IntegerKey` compares
keys as fixed-width little-endian `uint32_t`/`uint64_t` (the width is fixed by the
first insertion); `DbFlags::ReverseKey` compares back to
front. `DbFlags::PrefixKeys` stores the bytes a page's keys share once per page,
leaves and branch pages alike: the prefix in a byte-ordered sub-database, so keys
like `tenant/0042/orders/...` take fewer pages and levels, and the suffix in a
reverse-ordered one, for keys like `host-17.eu-central.example.org`; a key a cursor returns from such a database is assembled in the cursor and
is valid until the cursor moves. Creating one raises the store's format version
from 7 to 8, which older builds refuse to open; a store without one stays at 7.

Sub-database descriptors live in a separate catalog tree, not in the main tree, so
they never show up as rows in it and a user key and a sub-database may share a name.
On a read transaction, `Txn::db(name)` is answered from a small per-snapshot
cache of descriptors once any reader of that snapshot has looked the name up, so
reopening the same sub-database in every short read transaction costs no catalog
walk.

The descriptors of up to six recently written sub-databases (names up to 23
bytes) are kept in the meta page instead, which every commit writes anyway, so
a commit to one of them rewrites no catalog page; the catalog keeps the name,
and a descriptor goes back to it when a busier sub-database takes its slot.

### Reading and writing

```cpp
std::optional<Slice> get(key);   Slice at(key);        bool contains(key);
bool put(key, value, mode);      WritableSlice reserve(key, n, mode);
bool erase(key);                 void clear();         void drop();
std::uint64_t count();           TreeStats stats();
```

`PutMode` is `Upsert` (default), `InsertUnique`, `UpdateOnly`, or `Append`
(bulk-load fast path for ascending keys — it fills pages almost completely).
`put` returns `false`, rather than throwing, for the two expected misses:
`InsertUnique` on an existing key and `UpdateOnly` on a missing one.

`reserve` gives you the value bytes to fill in place, avoiding a copy.

Slices returned by the library point straight into the memory map. **They are
valid until the owning transaction ends** — copy anything you need to keep.

`Db` and `Cursor` handles are safe to outlive their transaction: they keep it
alive as a husk and report `ErrorCode::BadTransaction` rather than reading
released memory. The same goes for a `Txn` outliving its `Env`, which keeps
working on its snapshot until it finishes.

### Cursors and ranges

```cpp
auto c = d.cursor();
for (bool ok = c.last(); ok; ok = c.prev()) use(c.key(), c.value());

for (auto [k, v] : d.all())               { }
for (auto [k, v] : d.between("a", "m"))   { }   // half-open
for (auto [k, v] : d.prefix("user:"))     { }
```

`first(k, v)`, `next(k, v)`, `seek(key, k, v)` and `seekExact(key, v)` move and
hand back the entry in one call, which is what a tight scan wants: stepping to
the next entry of the same leaf in a read transaction then costs a few
nanoseconds. A seek that lands in the leaf the cursor is already on is
answered there, without descending from the root -- keep the cursor
(`Cursor::boundTo(db)` says whether it still reads `db` in a live transaction)
and a run of nearby lookups gets cheaper; a cursor whose seeks keep missing
stops trying for a while. In a read transaction a seek that misses the leaf
but lands under a branch page of the cursor's path starts from that page
instead of the root, so lookups in key order that are a few leaves apart skip
the levels above it. When the key is past the cursor's leaf, the parent's
separators are tried outwards from the slot the cursor took (the next leaf, two
on, four on) before the page is searched whole, which is what stepping from one
distinct index value to the next amounts to. The first probe of a page is
interpolated from the keys either side of it. A tree whose keys do not spread
evenly, so that those guesses keep landing far off, searches by halves instead,
and tries one guess in 64 descents to find when the keys changed. The store
keeps this score for each tree, so a new cursor or `Db::get` starts with it.

Every branch slot records how many entries lie under it, so
`Db::countRange(lo, hi)` counts a key range and `Cursor::skip(n)` moves `n`
entries forward in O(log n) instead of visiting them.

`Cursor::erase()` removes the current entry and advances, so deleting while
iterating is a normal thing to do. Cursors also survive writes made through
*other* cursors in the same transaction: they re-anchor on their recorded key
when the tree shape changes underneath them.

### Durability

| mode | on commit | after a process crash | after power loss |
|---|---|---|---|
| `Durability::Safe` (default) | write data and meta, flush once (`sealedCommits()`, the default); with `sealedCommits(false)`, or for a commit too wide to seal: flush data, write meta, flush meta | last commit intact | last commit intact |
| `Durability::NoMetaSync` | flush data, write meta | last commit intact | consistent, may lose recent commits |
| `Durability::Lazy` | nothing, but a commit at least `syncInterval` after the last sync syncs | opens on the last sync | opens on the last sync |
| `Durability::None` | nothing; only `Env::sync()` and closing sync | opens on the last sync | opens on the last sync |

Every mode is *consistent* — the store always opens on some committed
snapshot, never on a half-written one, after a process crash and after a power
loss alike. The modes differ only in how many recent commits a crash can take
with it. A sealed `Safe` commit's meta page lists the pages the commit wrote,
and a store being opened takes that meta only if they are all in the file, so
one flush is as safe against a power cut as two (`docs/design.md`, "Sealed
commits"; what it means for a page damaged later is in `docs/limitations.md`).
Under `Lazy` and `None` the newest meta lives in memory until a sync:
flush the data, write the meta, flush its page. `Lazy` is group commit: two
device flushes per interval however many commits land in it. Nothing syncs on a
timer, so call `Env::sync()` on an idle `Lazy` store to bound what a crash can
lose; closing the store syncs too. `Env::sync()` blocks neither readers nor the
writer, and is how you make a `Durability::None`-mode bulk load durable.

`Env::setDurability(mode)` changes the mode of an open store, for every handle
on it. It waits for the write slot, makes every commit so far durable, and the
commits that follow use `mode`. `setDurability(Durability::Lazy, true)` also
starts the store's sync thread, as `backgroundSync()` does at open. A third
argument is a timeout for the write slot. A read-only store and a store opened
with `pipelineCommits()` refuse the change. `Env::durability()` reads the mode.
`EnvStats::durableTxn` is the newest commit on stable storage.

### Maintenance

`Env::commitGeneration()` returns the id of the newest committed write
transaction, and `Env::waitForCommit(seen, timeout)` blocks until it moves.
Together they let one thread wait on another's commit without polling the
file; waiting takes only the metadata lock, never the writer slot, so a waiter
can never block the commit it is waiting for. `MessageQueue` is built on this.

`checkIntegrity(Txn&)` walks every tree and validates structure, ordering,
separators, page accounting, and that no page is reachable twice. It is used
throughout the test suite and is the right first thing to run against a
suspect store.

`compact(src, dst)` rewrites a store into a fresh, densely packed file.
Deleted pages are recycled in place by the free list, but a store that once
grew large stays large on disk until you give the space back: `env.shrink()`
does it in place, moving the pages near the end of the file down into free ones
and truncating the free tail (not on Windows, where a mapped file cannot be cut),
and `compact()` does it into a new file, packed densely.

## Blob storage

Large immutable payloads — images, models, documents — do not belong in a
copy-on-write B+tree. Every touched page is copied on the way to the root, so
a multi-megabyte value makes commits expensive and the free list churn. The
`nosql/blob_storage.hpp` layer puts those bytes in a plain **tar archive beside
the store** and keeps only a small index entry in a sub-database.

The archive is the source of truth; the index is derived. Every member can be
recovered by walking tar headers, so a stale, missing or damaged index is
repaired by rescanning rather than by a two-file commit protocol. That is what
lets the append path skip an fsync per blob, and it is why the file stays a
normal tar — `tar tvf`, `tar xf` and `tar --append` all work on it.

```cpp
#include "nosql/blob_storage.hpp"

Env env = Env::configure().open("catalog.db");
BlobStorage blobs = BlobStorage::open(env, Slice("images"));   // -> images.tar

// One blob, one commit.
blobs.put(Slice("sku-1001"), "sku-1001.jpg", Slice(jpeg.data(), jpeg.size()));

// Many blobs, one commit.
{
    auto w = blobs.beginWrite();
    for (const auto& [key, name, bytes] : batch)
        w.add(Slice(key), name, Slice(bytes.data(), bytes.size()));
    w.commit();
}

// Zero-copy read: `b.data()` points into a mapping of the archive.
if (Blob b = blobs.find(Slice("sku-1001"))) {
    send(b.data().data(), b.size());
    // or hand the byte range to sendfile()/io_uring:
    // pread(fd, buf, b.size(), b.offset());
}
```

### Reading

`find(key)` opens its own read snapshot and returns a `Blob`; `find(txn, key)`
uses a snapshot you already hold, which is the form for a serving loop where a
transaction per request would dominate. `at(key)` throws
`ErrorCode::NotFound` instead of returning an invalid `Blob`, and
`contains(key)` checks the index without mapping the payload.

`findMany(txn, keys)` looks a whole batch up against one snapshot and returns
the Blobs in input order, invalid where a key is absent. It probes in key
order, so a shuffled batch touches each index leaf once instead of hopping
around the tree — the shape of a training step that draws N samples. Only
the index is consulted; the payload pages are not touched until you read them.

`prefetch(blobs)` asks the OS to start reading those payloads now and returns
without waiting, so the *next* batch's I/O overlaps the current batch's
compute. On a corpus larger than RAM it replaces a blocking page fault per
sample with read-ahead you scheduled. `prefetch(txn, keys)` does the lookup
and the request in one call; `warm()` requests the whole archive, so a corpus
that fits in RAM streams in sequentially on its first pass. Adjacent members
are merged into one request. Pair these with
`Options().accessPattern(Access::Random)`, which turns kernel read-ahead off
so a 4 KiB blob costs 4 KiB of I/O rather than the 128 KiB window around it.

`forEachKey(txn, prefix, fn)` walks the index in key order.

A `Blob` is a borrowed view that keeps its mapping alive, so the bytes stay
addressable after the transaction ends and across appends that grow the
archive — growth remaps, it never resizes in place. `name()` is owned and
does not dangle. `offset()` is the 512-aligned payload offset inside the file,
which is what you need to hand the range to `sendfile()`, `io_uring`, or
another process. `storedChecksum()` returns the XXH3-64 digest recorded at append time,
`hasChecksum()` reports whether it is known, and `verify()` recomputes it.
Header-only rebuilt entries have no known checksum; `verify()` still returns
true for those entries, so check `hasChecksum()` when verified content is required.

### Writing

`put()` is one archive append plus one index transaction. `beginWrite()`
returns a `Writer` that queues members in a buffer (`Options::writeBuffer`,
4 MiB by default) and writes it out in one go when it fills, so a million
4 KiB appends cost a thousand writes rather than a million; a member too big
to be worth copying goes straight down as one gathered write of header,
payload and block padding. The index is committed once, at the end, and its
entries are written in place rather than through a temporary per member. A
`Writer` holds the store's single write transaction for its whole lifetime,
so keep batches bounded if other work needs to commit.

`beginWrite(txn)` instead records the index in a write transaction you
already hold, so blob appends and whatever else that transaction does —
inserting the row that describes the sample, say — land under one commit.
Call `Writer::commit()` before committing `txn`; aborting `txn` leaves the
bytes in the archive for the next `catchUp()`, like an abandoned `Writer`.

Abandoning a `Writer` without committing leaves those bytes in the archive but
absent from the index. Nothing is half-visible, and the next `catchUp()`
adopts them — which is exactly the state a crash mid-batch produces, and why
there is no rollback to perform.

Member names must be 1..100 bytes, the ustar limit. Staying inside it is what
keeps tar from emitting PAX extension members and preserves the
one-header-per-member layout. Encode the key into the name if you want a
rebuild to restore the original keyspace.

### Index maintenance

| call | what it does |
|---|---|
| `catchUp()` | indexes members past the index's high-water mark, keyed by member name. Cost is proportional to the un-indexed tail. Runs on open by default. |
| `rebuildIndex(keyOf)` | discards the index and rebuilds it from the whole archive, reading only headers. `keyOf` maps a member name back to a key. Checksums are not recoverable this way. |
| `list()` | walks the headers and reports what is physically present, ignoring the index — the ground truth when diagnosing a suspect index. |
| `finalize()` | writes the end-of-archive marker, pads to tar's 10 KiB record size and fsyncs. Call it before handing the file to another tool; appending afterwards still works, it overwrites the marker. |

`catchUp()` is what makes `tar --append` from a shell script a supported way
to load data.

`erase(key)` drops the index entry only. The member stays in the archive, so
it reclaims no space and a full `rebuildIndex()` would bring the key back.
Real deletion means repacking the archive and rebuilding.

### Options

| option | default | notes |
|---|---|---|
| `directory(path)` | the store's own directory | point it at another mount to split the two: the index is small and random-access, the archive is bulk and mostly sequential |
| `fileName(name)` | `<sub-database>.tar`, or `<store stem>.tar` for the main tree | |
| `readOnly(bool)` | off | appends and index maintenance then throw `ErrorCode::ReadOnly` |
| `syncOnAppend(bool)` | off | fsync the archive before each batch's index commit. Turn it on when the archive is the only copy and you cannot re-ingest |
| `catchUpOnOpen(bool)` | on | adopt anything the archive gained since the index last looked |
| `accessPattern(Access)` | `Normal` | paging hint for the mapping: `Random` disables kernel read-ahead for shuffled access, `Sequential` widens it |
| `writeBuffer(bytes)` | 4 MiB | how much a `Writer` queues before writing; members of at least 1/32 of it (128 KiB by default) bypass the buffer; 0 writes through |

`archivePath()`, `archiveSize()` (the append point, excluding the
end-of-archive marker), `indexedUpTo()` and `count()` report where things
stand. `indexedUpTo() < archiveSize()` means there are members the index has
not adopted yet.

## Message queues

`nosql/message_queue.hpp` is a durable, MSMQ-shaped work queue built on the
same file: FIFO by sequence number, peek-lock delivery with leases, automatic
redelivery, dead-lettering, and blocking receive without polling.

```cpp
nosql::MessageQueue jobs = nosql::MessageQueue::open(
    store, "jobs",
    nosql::MessageQueue::Options()
        .leaseDuration(30s)       // how long a worker has before redelivery
        .maxDeliveries(5)         // then it is dead-lettered
        .groupCommit(256, 500us)  // amortize fsync across producers
);

jobs.send("render page 7");

nosql::Receipt r = jobs.receive(1s);   // blocks; woken by the producer's commit
if (r) {
    // Do the work and acknowledge it in one transaction. Either both happened
    // or neither did -- no outbox table, no two-phase commit.
    jobs.env().write([&](nosql::Txn& t) {
        t.db("results", nosql::DbFlags::Create).put(r.message().body, "ok");
        jobs.ack(t, std::move(r));
    });
}
```

A receipt that is dropped without `ack()` or `nack()` is not a loss: its lease
lapses and `sweep()` puts the message back. Delivery is therefore **at least
once**, and exactly-once *effects* come from doing the work and the ack in the
caller's transaction, as above.

| option | default | notes |
|---|---|---|
| `leaseDuration(ms)` | 30 s | how long a delivery is exclusive before `sweep()` may reclaim it |
| `maxDeliveries(n)` | 10 | attempts before the message is dead-lettered |
| `messageTtl(ms)` | none | messages older than this are dead-lettered instead of delivered |
| `externalBodyThreshold(n)` | 0 (never) | bodies at least this large go to a side-car `BlobStorage` archive; retrieve with `fetchBody()` |
| `groupCommit(maxBatch, linger)` | off | a writer thread merges concurrent sends into one commit, trading a little latency for far higher throughput than one fsync per message allows |

Each queue costs four sub-databases (`ready`, `lease`, `dead`, `meta`), so
raise `Env::Options::maxDbs` if you want many of them. `sweep()` is the only
thing that needs scheduling; call it periodically from anywhere. It scans
under a read snapshot and revalidates at most 256 due leases per call.
Queue counts use tree metadata, not separately cached counters. Grouped-send
intake is capped at 16 MiB by default with `intakeLimit(bytes)`; overflow returns
`Busy`. Stale transactional acknowledgements abort the caller's transaction.
External queue bodies are fsynced before publishing their references, but their
archive bytes must still be replicated separately.

`examples/mq.cpp` is a worked producer/consumer example, and `docs/mq.md` describes
what is implemented: data model, delivery semantics, the commit-generation wait, group
commit, and what is not built.

## Replication

`nosql/replication.hpp` ships incremental changes from a primary to a copy of
the store. Copy-on-write makes this cheap: a commit's changed page set is
exactly what it wrote, so a replica applies pre-formed pages and flips a meta
page, doing no tree work at all.

A snapshot is named by a `Checkpoint`: transaction ID, meta checksum, store ID,
and commit ID. The identities distinguish unrelated stores and divergent clones;
the meta checksum alone does not identify database contents.

```cpp
// On the primary: capture every commit's pages into a segment directory.
nosql::Env primary = nosql::Env::configure()
                         .shipTo("catalog.db.ship")
                         .shipRetain(16)          // how far behind a replica may fall
                         .open("catalog.db");

// Bootstrap a replica from a live snapshot.
{
    nosql::Txn rt = primary.readTxn();
    nosql::copySnapshot(rt, "replica.db");
    rt.abort();
}

// Then, whenever: build the delta that advances the replica and apply it.
nosql::ShipLog log("catalog.db.ship");
switch (log.extract(nosql::checkpointOf("replica.db"), "delta.bundle")) {
    case nosql::ShipStatus::Ok:       nosql::applyBundle("replica.db", "delta.bundle"); break;
    case nosql::ShipStatus::UpToDate: break;
    case nosql::ShipStatus::NeedBase: /* too far behind; take a fresh copySnapshot */ break;
}
```

A bundle is one self-contained file, so the transport can be anything that
moves bytes. The command line tool covers the file-drop case:

```console
$ nosql checkpoint replica.db
txnid    3
checksum 14541052056481583877
$ nosql ship catalog.db.ship replica.db delta.bundle
delta.bundle: txn 3 -> 6, 14 pages (56.0 KiB)
$ nosql apply replica.db delta.bundle
replica.db: txn 3 -> 6
```

`ship` exits 0 for a written bundle, 3 for "already up to date" and 4 for
"take a base image", so a scheduled job can tell them apart without parsing
messages.

Things worth knowing before relying on it:

* Capture is **off by default** and roughly doubles the bytes a commit writes.
* Bundle metadata is little-endian and page-size specific. User payload bytes
  are not schema-converted. The store must be format 7; bundles and segments carry
  their own version (6), independent of the store format.
* `applyBundle` needs the replica **closed** — it takes the same exclusive
  lock opening the store does — and validates the whole bundle before writing
  a temporary replacement. It copies the entire replica, applies pages to the
  copy, flushes, and atomically replaces the original. Linux attempts reflink
  first with a byte-copy fallback. Allow full-copy temporary space. Replay is idempotent.
* Segments are a shipping artifact, not a recovery one. Losing them costs a
  resync, never a commit, which is why they are not fsynced and why
  `NeedBase` is a return value rather than an error.
* Writing to a replica breaks the chain, and `extract` says so instead of
  producing a delta that would corrupt it.
* Database snapshots and deltas do not include tar archives. External queue
  bodies require separately coordinated archive transfer before using a replica.
* Capture staging is capped at 64 KiB. Monitor `EnvStats::captureFailures` and
  `capturedTxnid`; capture is not an archive durability acknowledgement.
* Checked `.seg.idx` files accelerate transaction discovery. Coalescing uses a
  temporary disk index; `extract(base, bundle, through, memoryBytes)` defaults
  to an 8 MiB dirty-buffer budget, not a total-process memory cap.

[examples/replication.cpp](examples/replication.cpp) runs a self-cleaning
bootstrap, delta apply, retention gap, and fresh-base recovery walkthrough.

`docs/replication.md` describes the implementation: bundle and segment formats,
coalescing, base-image options, divergence handling, and what was deliberately
left unbuilt.

## C# and other languages

`-DNOSQL_BUILD_C_API=ON` builds `libnosql_c`, a C interface ([include/nosql/nosql_c.h](include/nosql/nosql_c.h)): opaque
handles, a status for every call (`< 0` is `-ErrorCode`, text from `nosql_last_error()`), and reads that hand back pointers into
the store with no copy. [bindings/csharp](bindings/csharp) wraps it for .NET (net10.0): `Env`, `Txn`, `Database`, `Cursor`,
with `ReadOnlySpan<byte>` views of keys and values valid until the transaction ends (the cursor moves).

```csharp
using System.Text;
using Nosql;

using var env = Env.Open("data.nosql", new EnvOptions { Sync = Durability.Lazy });
env.Write(t => { using var db = t.Db("users", DbFlags.Create); db.Put("ann", "31"); });
using var read = env.ReadTxn();                       // a snapshot
using var users = read.Db("users");
if (users.TryGet("ann"u8, out var age)) Console.WriteLine(Encoding.UTF8.GetString(age));   // no copy
using var cursor = users.Cursor();
for (bool ok = cursor.First(); ok; ok = cursor.Next()) Console.WriteLine(Encoding.UTF8.GetString(cursor.Key));
```

Disposing a write transaction without `Commit()` aborts it; `Nested()` gives a child transaction. The loader finds
`libnosql_c` next to the application or on the library path; `NOSQL_LIBRARY` names it explicitly. Tests:
`dotnet run --project bindings/csharp/Nosql.Tests`, or `ctest -R csharp_binding` (built with the C API option and `dotnet` found).

## Design

Shadow paging, as in LMDB. `docs/design.md` has the full write-up; the short
version:

* Pages 0 and 1 are meta pages, each checksummed; a meta is always written into
  the one not holding the newest durable meta. Open picks the newest one that
  validates, so a torn meta write costs you the last commit and nothing else.
* A write transaction copies every page it touches to a new page number and
  rewrites the parent pointer, all the way up to the root. Nothing an older
  snapshot can reach is ever overwritten.
* Freed pages are recorded in a hidden B+tree keyed by the transaction that
  freed them, in chunks small enough to sit inline in a leaf (250 pages at
  4 KiB), so a commit that draws a few pages from the list rewrites one chunk
  rather than the whole entry. A page becomes reusable once no live snapshot
  predates the transaction that freed it — which is also exactly the rule that
  keeps the *previous* meta page valid, so a torn write always has something
  good to fall back on. A commit that freed only a few pages (up to 16) lists
  them in the meta page instead; the next commit takes them from there first,
  so a run of small commits writes no free-list page at all. If a reader still
  pins that entry, the next commit moves it into the tree. Under `Lazy` and
  `None` the newest durable snapshot pins reclamation like a reader does, except
  for pages written since it, which it never named.
* The file is mapped read/write and, by default, written by `memcpy` into the map,
  then flushed with a data barrier before meta publication (compile with
  `-DNOSQL_WRITE_THROUGH_MAPPING=0` to write runs with `pwritev` instead). On
  POSIX the mapping sits in an address range reserved for `maxSize` and grows in
  place; on Windows growing the file publishes a new mapping and keeps the old
  ones alive until the transactions that saw them are gone.

`docs/design.md` also ends with a short reconstruction order: the primitives to
implement and test, in dependency order, and the fault-injection hooks the tests use.

## Numbers

The benchmarks are off by default; configure with `-DNOSQL_BUILD_BENCHMARKS=ON`.

`benchmarks/bench_kv` runs a fixed set of workloads and reports, per workload,
the median ns/op over several repetitions together with the heap allocations,
the allocator footprint change and the page faults the last repetition made.
`benchmarks/bench_checksum` measures page verification per page size. Both
write JSON or CSV with `--json` / `--csv`, take `--only name,name` to pick
workloads, and are meant to be run pinned to a core in Release:

```sh
taskset -c 2 ./build/benchmarks/bench_kv --entries 500000
taskset -c 2 ./build/benchmarks/bench_kv --entries 500000 --cache
taskset -c 2 ./build/benchmarks/bench_kv --sync safe --only commit
./build/benchmarks/bench_kv --threads 8 --only readers      # readers need their own cores
```

The tables below are from other machines and were not reproduced on the current
development host; `docs/design.md`, "Measurements", has fresh figures from a Jetson
AGX Xavier with the same tools.

On a 2.1 GHz Xeon Gold 6252 (AVX2, GCC 13.3, Release, one pinned core; 500,000
entries, 100-byte values, 4 KiB pages; `--sync none`), before and after the
work described below:

| workload | before | after | after, `--cache` |
|---|---:|---:|---:|
| random get, one transaction per lookup | 2,259 ns | 2,131 ns | 1,511 ns |
| random get, one transaction | 2,239 ns | 1,801 ns | 1,064 ns |
| 64 KiB overflow get | 12.4 µs | 11.7 µs | 0.19 µs |
| commit of 1 put, fresh store, no fsync | 7.65 µs | 4.49 µs | 4.53 µs |
| commit of 10 puts, fresh store, no fsync | 11.7 µs | 8.1 µs | 9.8 µs |
| commit of 1 put on the loaded store (500k entries, churned free list) | 141 µs | 12.7 µs | 6.2 µs |
| random get, 8 reader threads beside a committing writer, 12 cores | 411 ns | 433 ns | 243 ns |
| 100-entry range, one transaction each, heap allocations | 3 | 2 | 2 |

The commit figures come from three changes: commit identities are drawn from a
seeded generator rather than `std::random_device` (which cost about 2.5 µs per
commit), the dirty-page table walks only its occupied slots rather than the
capacity a pooled transaction inherited from an earlier bulk load, and the
free list is chunked so a small commit rewrites one leaf node instead of the
whole retired-page array. Page verification is the other half of a point
lookup's cost; the read cache removes it for pages the process has already
checked. `baseline 10000 100 3` still emits a seeded CSV baseline for
safe batched writes. Benchmark the intended workload before drawing speed
conclusions.

The opt-in read cache reduced CPU-0 random gets from 714 ms to 291 ms (about 2.5x)
for 500,000 entries with 100-byte values and 4 KiB pages; CPU 0 is a Cortex-A725.
On Cortex-X925 CPU 5, strict reads
took 367 ms and cached reads 201 ms. Scans and writes gain little because they
do not repeatedly verify the same committed pages in a read-only transaction.
These are representative individual runs, not cross-machine comparisons.
Switching the digest from XXH64 to XXH3-64 with a six-NEON-plus-two-scalar kernel
cut strict X925 reads from 464 ms to 367 ms; the A725, whose scalar multiplier
already ran XXH64 at 15 GB/s, is unchanged within noise. Compare policies on the
same core (the example targets are named `example_<name>`, the binaries are
`bench`, `baseline`, `mq` and so on):

```sh
taskset -c 0 ./build/examples/bench 500000 100 4096 every-read
taskset -c 0 ./build/examples/bench 500000 100 4096 transaction
```

## Running for a long time

Page buffers never touch the heap: they are carved from 1 MiB slabs the pool maps
from the OS, one size class of pages per slab (1 to 4 pages, then four steps
to each doubling, so a buffer is never a quarter larger than its run), with the slab's
bookkeeping in its own first page. Idle buffers within `bufferCache` stay
resident and hold their own free-list links, so returning one never allocates;
past the budget a buffer's memory goes back to the OS and an empty slab is
unmapped. One large transaction therefore leaves `bufferCache` behind, not a
heap full of freed page-sized blocks.

Transaction scratch retains up to 2 MiB of container capacity per transaction,
including its dirty-page table, whose occupancy bitmap keeps visiting and
clearing it proportional to the pages a transaction actually dirtied rather than
to the capacity an earlier bulk load grew it to. Capacity exceeding that budget
is released. Public cursors are recycled through a small per-thread pool, so a
range scan or a join's inner probe allocates no cursor object. The pool holds at most 8 transactions; active or
externally retained transaction handles can add further objects. Named-database
slots, arena chunks, public cursors and queue objects are separate allocations.

Updating an existing dirty-page entry never grows its table, even at the load
limit. Reserving a large table allocates its final slot array and bitmap once,
rather than repeatedly allocating and rehashing intermediate sizes. Both arrays
must allocate successfully before replacing the old table; allocation failure
leaves existing entries intact. These changes affect in-memory bookkeeping only:
the copy-on-write commit protocol and file format are unchanged, with no WAL.

The Linux static-build allocation probes measure zero `new`, page-backing
allocation and direct free/unmap calls over 1,000 warmed 256 KiB overwrite/read
transactions, and over 12 warmed batches of 8,192 records (`tests/test_memory.cpp`
prints `new=0 backing=0 frees=0` for both), and `tests/test_alloc_budget.cpp`
asserts zero heap allocations per warm write and read transaction under `None`,
`Lazy` and `Safe`. These are specific steady-state regressions, not a promise
that every workload or the whole process is allocation-free.

`Env::Options::dirtyLimit(bytes)` defaults to 256 MiB of active dirty buffers
(zero disables the limit); `bufferCache(bytes)` separately limits idle buffer
payload bytes, excluding slab headers and the rounding of each buffer up to its size class.
Compaction uses a streaming page builder, retaining one page per active level
and chunking large values instead of buffering a destination transaction.
Source snapshot state, catalog names, and the integrity bitmap remain additional
costs. Neither option caps OS cache or total process RSS.

The store itself also has to plateau, and that is a tested property rather
than an aspiration: `tests/test_steady.cpp` runs tens of thousands of commits
against a fixed working set and asserts the page count and file size stop
moving. Twenty thousand rounds of rewrites against a 20 000-key store leave it
at exactly the 640 pages it warmed up to.

Mixed inline/overflow rewrites also reserve reusable pages for free-list
bookkeeping before commit stops absorbing free chunks. Without that reserve,
commits could keep extending the file for bookkeeping despite ample free pages.
The steady-state regression rotates four value sizes over 256 keys for 100,000
commits at both 1 KiB and 4 KiB page sizes and checks file size, page growth,
readback and integrity.
This reserve can require extra free-list work on small commits against an
already-populated free tree; benchmark that workload separately from bulk
inserts. It favors bounded long-run storage over skipping that bookkeeping.

### Settings for a small device

These values are starting points for a small device. They were not tuned on real hardware, so adjust them to the device; the defaults suit a large machine.

```cpp
auto store = nosql::Env::configure()
    .maxSize(1ull << 30)                        // default 64 GiB
    .bufferCache(4u << 20)                      // default 32 MiB
    .dirtyLimit(32u << 20)                      // default 256 MiB
    .open(path);
```

## Scope

Deliberately **not** implemented: multi-process writers, duplicate keys
(`DUPSORT`), custom comparator callbacks, encryption and value compression
(keys can share their page's prefix with `DbFlags::PrefixKeys`).
`docs/limitations.md` records every simplification and its reasoning, so none
of them get mistaken for oversights.

The message queue and replication layers began as specifications and were then
built; `docs/mq.md` and `docs/replication.md` describe what was built, including what
from the original designs was not. Both needed the storage engine only to expose a
commit-generation wait (queues) and a capture hook in the commit path (replication),
not restructuring.

## License

Apache License 2.0; see [LICENSE](LICENSE) and [NOTICE](NOTICE).
