// Copyright (c) 2026 Philipp Orlov
// SPDX-License-Identifier: Apache-2.0

// Power cuts replayed from a record of every write.
//
// The fault suite cuts power by copying the file at a chosen moment, which
// assumes every write issued so far has landed. A device promises less: until
// a flush returns, any part of what was written since the last one may be on
// it or not, in any order, a sector at a time. Here an os::WriteRecorder logs
// every write (system calls and stores into the mapping alike), resize and
// flush in program order, and the log is replayed against a model of the
// device: what was flushed is kept, and at every point in the log several
// images are built from it plus different subsets of what was not. Each image
// must open, pass checkIntegrity, and hold exactly a snapshot that was
// committed, no older than the one the store had reported durable.

#include <cstring>
#include <map>
#include <mutex>
#include <random>
#include <set>

#include "nosql/nosql.hpp"
#ifdef NOSQL_HAS_REPLICATION
#include "nosql/replication.hpp"
#endif
#include "nosql/internal/core.hpp"
#include "nosql/internal/os.hpp"
#include "tests/power_model.hpp"
#include "tests/test_util.hpp"

using namespace nosql;
namespace os = internal::os;

namespace {

using State = std::map<std::string, std::string>;
using tst::power::Device;
using tst::power::kPage;
using tst::power::kSector;
using tst::power::Op;
using tst::power::Recorder;

std::string readFile(const std::filesystem::path& file)
{
    const auto fd = os::openFile(file, true, false, false, false);
    std::string bytes(std::size_t(os::fileSize(fd)), '\0');
    os::readAt(fd, 0, bytes.data(), bytes.size());
    os::closeFile(fd);
    return bytes;
}

void writeFile(const std::filesystem::path& file, const std::string& bytes)
{
    const auto fd = os::openFile(file, false, true, false, false);
    os::resizeFile(fd, 0);
    os::writeAt(fd, 0, bytes.data(), bytes.size());
    os::closeFile(fd);
}

/// The store at `file` as it opens: its newest snapshot, checked.
State contentsOf(const std::filesystem::path& file, std::uint64_t& txnid)
{
    Env env = Env::configure().readOnly().open(file);
    State state;
    env.read([&](Txn& txn) {
        checkIntegrity(txn);
        txnid = txn.id();
        for (auto [key, value] : txn.mainDb().all())
            state[key.string()] = value.string();
        for (const std::string& name : txn.listDbs())
            for (auto [key, value] : txn.db(name).all())
                state[name + "/" + key.string()] = value.string();
    });
    return state;
}

struct Replay
{
    unsigned images = 0;
    unsigned failures = 0;
    std::string first;  // what the first failure was
};

/// Replays `log` from `base` and checks images at every step against the
/// snapshots in `committed`. With `honourDurable` off, an image may open on
/// any committed snapshot, as long as it opens on one.
Replay replay(const tst::Scratch& scratch, const std::string& base, const std::vector<Op>& log,
              const std::map<std::uint64_t, State>& committed, bool honourDurable,
              unsigned thorough = 1)
{
    Replay r;
    Device device(base);
    std::uint64_t durable = 0;
    std::mt19937_64 rng(42);
    const auto cut = scratch.file("cut.db");
    using Lose = Device::Lose;
    for (std::size_t at = 0; at <= log.size(); ++at) {
        if (at) {
            CHECK(device.apply(log[at - 1]));  // the record missed a write if not
            if (log[at - 1].kind == Op::Durable && honourDurable)
                durable = log[at - 1].offset;
        }
        // Writes come in runs; between two of them nothing new can be lost.
        if (at && at < log.size() && log[at].kind == Op::Write && log[at - 1].kind == Op::Write)
            continue;
        std::vector<Lose> ways = {Lose::All, Lose::None};
        if (!device.settled()) {
            ways.insert(ways.end(), 8 * thorough, Lose::AnySector);
            ways.insert(ways.end(), 4 * thorough, Lose::WholePages);
        }
        for (const Lose lose : ways) {
            ++r.images;
            writeFile(cut, device.image(lose, rng));
            std::string why;
            try {
                std::uint64_t txnid = 0;
                const State state = contentsOf(cut, txnid);
                const auto it = committed.find(txnid);
                if (it == committed.end())
                    why = "opened on txn " + std::to_string(txnid) + ", never committed";
                else if (txnid < durable)
                    why = "opened on txn " + std::to_string(txnid) + ", but " +
                          std::to_string(durable) + " was durable";
                else if (state != it->second)
                    why = "txn " + std::to_string(txnid) + " has the wrong contents";
            } catch (const std::exception& ex) {
                why = std::string("open failed: ") + ex.what();
            }
            if (!why.empty() && !r.failures++)
                r.first = "after op " + std::to_string(at) + " of " + std::to_string(log.size()) +
                          ", losing way " + std::to_string(int(lose)) + ": " + why;
        }
    }
    return r;
}

struct Workload
{
    Durability mode;
    bool pipelined;
    std::string name;
    std::uint64_t dirtyLimit = 0;  // small enough to spill, or none
    bool shrinks = false;          // Env::shrink() every few rounds
    bool sealed = false;           // Options::sealedCommits(): meta and data under one flush
};

/// Commits that grow, rewrite and shrink the tree, with values from a few
/// bytes to several pages, so pages split, merge, overflow and get reused.
void step(Env& env, int round, State& expect, bool wide = false)
{
    std::mt19937_64 rng(std::uint64_t(round) * 7919u + 1);
    env.write([&](Txn& txn) {
        Db db = txn.mainDb();
        const int puts = round % 5 == 4 ? 8 : 40;
        for (int i = 0; i < puts; ++i) {
            const std::string key = tst::keyOf(rng() % 300);
            const std::size_t size = rng() % 16 == 0 ? 3 * kPage + rng() % kPage : 8 + rng() % 400;
            const std::string value = tst::blob(size, rng());
            db.put(key, value);
            expect[key] = value;
        }
        const int dels = round % 5 == 4 ? 60 : 6;
        for (int i = 0; i < dels; ++i) {
            const std::string key = tst::keyOf(rng() % 300);
            if (expect.erase(key))
                db.erase(key);
        }
        // Now and then more pages than a sealed commit's meta page can list, so that
        // a store with sealed commits also makes one the two-flush way.
        if (wide && round % 6 == 5) {
            Db d = txn.db("wide", DbFlags::Create);
            for (int i = 0; i < 2600; ++i) {
                const std::string key = tst::keyOf(std::uint64_t(i));
                const std::string value = tst::blob(280, rng());
                d.put(key, value);
                expect["wide/" + key] = value;
            }
        }
        // A named tree and a prefix-compressed one, their catalog entries and
        // P_PREFIX leaves under the same cuts.
        for (const auto& [name, flags] : {std::pair<const char*, DbFlags>{"named", DbFlags::None},
                                          {"prefixed", DbFlags::PrefixKeys}}) {
            Db d = txn.db(name, flags | DbFlags::Create);
            for (int i = 0; i < 25; ++i) {
                const std::string key = "tenant/0042/orders/" + tst::keyOf(rng() % 400, "");
                const std::string value = tst::blob(16 + rng() % 200, rng());
                d.put(key, value);
                expect[std::string(name) + "/" + key] = value;
            }
            for (int i = 0; i < 5; ++i) {
                const std::string key = "tenant/0042/orders/" + tst::keyOf(rng() % 400, "");
                if (expect.erase(std::string(name) + "/" + key))
                    d.erase(key);
            }
        }
    });
}

struct Recorded
{
    std::string base;
    std::vector<Op> log;
    std::map<std::uint64_t, State> committed;
};

Recorded record(const tst::Scratch& scratch, const Workload& w)
{
    const auto file = scratch.file();
    auto options = [&] {
        return Env::configure()
            .pageSize(kPage)
            .sync(w.mode)
            .pipelineCommits(w.pipelined)
            .sealedCommits(w.sealed)
            .dirtyLimit(w.dirtyLimit)
            .syncInterval(std::chrono::hours(1));
    };
    Recorded out;
    State expect;
    {
        Env env = options().open(file);
        for (int round = 0; round < 4; ++round)
            step(env, round, expect, w.sealed);
        env.sync();
    }
    out.base = readFile(file);
    Recorder recorder;
    {
        Env env = options().open(file);
        out.committed[env.commitGeneration()] = expect;
        recorder.durable(env.stats().durableTxn);
        for (int round = 4; round < 40; ++round) {
            step(env, round, expect, w.sealed);
            out.committed[env.commitGeneration()] = expect;
            if (w.shrinks && round % 9 == 8) {
                // Its commits move pages and cut the file, the contents stay.
                const std::uint64_t from = env.commitGeneration();
                (void)env.shrink();
                for (std::uint64_t g = from + 1; g <= env.commitGeneration(); ++g)
                    out.committed[g] = expect;
            }
            if (round % 7 == 6)
                env.sync();
            recorder.durable(env.stats().durableTxn);
        }
    }
    CHECK(!recorder.foreign());
    out.log = recorder.take();
    return out;
}

const Workload kWorkloads[] = {
    {Durability::Safe, false, "Safe"},
    {Durability::Safe, true, "Safe, pipelined"},
    {Durability::NoMetaSync, false, "NoMetaSync"},
    {Durability::Lazy, false, "Lazy"},
    {Durability::None, false, "None"},
    // Pages written to the file before their commit: as safe as at commit.
    {Durability::Safe, false, "Safe, spilling", 48u << 10},
    {Durability::NoMetaSync, false, "NoMetaSync, spilling", 48u << 10},
    // Pages moved down and the file cut short under the same cuts.
    {Durability::Safe, false, "Safe, shrinking", 0, true},
    {Durability::Lazy, false, "Lazy, shrinking", 0, true},
    {Durability::None, false, "None, shrinking", 0, true},
    // One flush per commit: the meta page may land without some of the pages it names.
    {Durability::Safe, false, "Safe, sealed", 0, false, true},
    {Durability::Safe, false, "Safe, sealed, spilling", 48u << 10, false, true},
    {Durability::Safe, false, "Safe, sealed, shrinking", 0, true, true},
};
constexpr std::size_t kSealedWorkload = 10;

/// Watches every file written while a replacement is built: at the rename
/// that publishes it, nothing written to any file may still be waiting for a
/// flush, or a power cut after the rename could find the new name on a file
/// whose bytes never landed.
class ReplaceWatcher final : public os::WriteRecorder
{
public:
    ReplaceWatcher() { os::writeRecorder.store(this); }
    ~ReplaceWatcher() override { os::writeRecorder.store(nullptr); }
    ReplaceWatcher(const ReplaceWatcher&) = delete;
    ReplaceWatcher& operator=(const ReplaceWatcher&) = delete;

    void written(os::FileHandle fd, std::uint64_t offset, const void*, std::size_t length) override
    {
        std::lock_guard<std::mutex> lk(mtx_);
        auto& waiting = pending_[fd];
        for (std::uint64_t s = offset / kSector; s * kSector < offset + length; ++s)
            waiting.insert(s);
    }
    void resized(os::FileHandle fd, std::uint64_t) override
    {
        std::lock_guard<std::mutex> lk(mtx_);
        sized_.insert(fd);
    }
    void flushed(os::FileHandle fd, std::uint64_t offset, std::uint64_t length) override
    {
        std::lock_guard<std::mutex> lk(mtx_);
        auto& waiting = pending_[fd];
        if (!length) {
            waiting.clear();
            sized_.erase(fd);
            return;
        }
        waiting.erase(waiting.lower_bound(offset / kSector),
                      waiting.lower_bound((offset + length + kSector - 1) / kSector));
    }
    void replacing(const std::filesystem::path&, const std::filesystem::path&) override
    {
        std::lock_guard<std::mutex> lk(mtx_);
        ++renames_;
        for (const auto& [fd, waiting] : pending_)
            unflushed_ += waiting.size();
        unflushed_ += sized_.size();
    }
    unsigned renames() const { return renames_; }
    std::size_t unflushed() const { return unflushed_; }

private:
    std::mutex mtx_;
    std::map<os::FileHandle, std::set<std::uint64_t>> pending_;
    std::set<os::FileHandle> sized_;
    unsigned renames_ = 0;
    std::size_t unflushed_ = 0;
};

}  // namespace

/// Every durability mode, cut at every point with what was not flushed lost
/// in several ways: each image opens whole on a committed snapshot no older
/// than the newest one reported durable.
TEST(everyPowerCutOpensOnADurableSnapshot)
{
    for (const Workload& w : kWorkloads) {
        tst::Scratch scratch("power-replay");
        const Recorded rec = record(scratch, w);
        CHECK(rec.log.size() > 100);
        // A sealed commit is one run of writes and one flush: fewer places to cut, and
        // at each of them the meta page and the data are lost in more ways.
        const Replay r = replay(scratch, rec.base, rec.log, rec.committed, true, w.sealed ? 6 : 1);
        if (r.failures)
            std::fprintf(stderr, "%s: %u of %u images failed; first %s\n", w.name.c_str(),
                         r.failures, r.images, r.first.c_str());
        CHECK_EQ(r.failures, 0u);
        std::printf("    %-26s %u images, %zu flushes\n", w.name.c_str(), r.images,
                    std::size_t(std::count_if(rec.log.begin(), rec.log.end(),
                                              [](const Op& op) { return op.kind == Op::Flush; })));
        CHECK(r.images > 1000);
    }
}

/// The replay can tell: with the flushes taken out of the same record, so the
/// device may keep any subset of every write, some image opens on a meta page
/// whose pages never landed.
TEST(replayWithoutFlushesFindsTornSnapshots)
{
    tst::Scratch scratch("power-unordered");
    Recorded rec = record(scratch, kWorkloads[0]);
    std::vector<Op> unordered;
    for (Op& op : rec.log)
        if (op.kind != Op::Flush)
            unordered.push_back(std::move(op));
    const Replay r = replay(scratch, rec.base, unordered, rec.committed, false);
    CHECK(r.failures > 0);
}

/// A sealed commit's meta page reaches the device under the same flush as its pages, so
/// some cuts leave a meta whose pages are not all there. The manifest check at open is
/// what turns those away: with it switched off, the same record must show images that
/// open on a commit with pages missing. If none did, the test above would prove nothing
/// about sealed commits.
TEST(sealedMetasAreOnlyAsGoodAsTheirManifestCheck)
{
    const Workload& w = kWorkloads[kSealedWorkload];
    CHECK(w.sealed);
    tst::Scratch scratch("power-sealed");
    const Recorded rec = record(scratch, w);
    // The workload did seal: far fewer flushes than commits would need at two each.
    std::size_t flushes = 0, durables = 0;
    for (const Op& op : rec.log) {
        flushes += op.kind == Op::Flush;
        durables += op.kind == Op::Durable;
    }
    CHECK(flushes < durables * 3 / 2);
    internal::sealedMetaChecked.store(false);
    const Replay unchecked = replay(scratch, rec.base, rec.log, rec.committed, true);
    internal::sealedMetaChecked.store(true);
    CHECK(unchecked.failures > 0);
    const Replay checked = replay(scratch, rec.base, rec.log, rec.committed, true);
    if (checked.failures)
        std::fprintf(stderr, "%s: %u of %u images failed; first %s\n", w.name.c_str(),
                     checked.failures, checked.images, checked.first.c_str());
    CHECK_EQ(checked.failures, 0u);
}

/// Compaction and a replica's apply build a new file and rename it over the
/// old: the old stays whole until the rename, and every byte of the new must
/// be on the device before it, since the rename may land first.
TEST(replacementsAreFlushedBeforeTheirRename)
{
    tst::Scratch scratch("power-replace");
    const auto store = scratch.file();
    State expect;
    std::uint64_t txnid = 0;
#ifdef NOSQL_HAS_REPLICATION
    const auto ship = scratch.file("ship");
    const auto replica = scratch.file("replica.db"), bundle = scratch.file("delta.bundle");
    Checkpoint primary{};
    {
        Env env =
            Env::configure().pageSize(kPage).sync(Durability::NoMetaSync).shipTo(ship).open(store);
        for (int round = 0; round < 6; ++round)
            step(env, round, expect);
        {
            Txn rt = env.readTxn();
            copySnapshot(rt, replica);
            rt.abort();
        }
        const Checkpoint base = checkpointOf(replica);
        for (int round = 6; round < 12; ++round)
            step(env, round, expect);
        env.sync();
        CHECK(ShipLog(ship).extract(base, bundle) == ShipStatus::Ok);
        primary = checkpointOf(store);
    }

    {
        ReplaceWatcher watch;
        const Checkpoint at = applyBundle(replica, bundle);
        CHECK_EQ(watch.renames(), 1u);
        CHECK_EQ(watch.unflushed(), std::size_t(0));
        CHECK_EQ(at, primary);
    }
    CHECK(contentsOf(replica, txnid) == expect);
#else
    {
        Env env = Env::configure().pageSize(kPage).sync(Durability::NoMetaSync).open(store);
        for (int round = 0; round < 12; ++round)
            step(env, round, expect);
        env.sync();
    }
#endif

    {
        ReplaceWatcher watch;
        compact(store, scratch.file("compact.db"));
        CHECK_EQ(watch.renames(), 1u);
        CHECK_EQ(watch.unflushed(), std::size_t(0));
    }
    CHECK(contentsOf(scratch.file("compact.db"), txnid) == expect);
}

int main()
{
    return tst::runAll("power");
}

#include <condition_variable>
#include <mutex>
#include <thread>
#include "nosql/internal/io_observer.hpp"

/// A sync that has captured commit N and waits in its data flush must keep the pages N names:
/// later commits retire them, and the next writer may not write new bytes into them.
TEST(syncInFlightPinsThePagesItIsMakingDurable)
{
    using internal::os::IoEvent;
    using internal::os::ScopedIoObserver;
    for (Durability mode : {Durability::None, Durability::Lazy}) {
        tst::Scratch scratch("sync-race");
        Env env = Env::configure().sync(mode).syncInterval(std::chrono::hours(1)).open(scratch.file());
        auto fill = [&](int round) {
            env.write([&](Txn& txn) {
                Db d = txn.mainDb();
                for (int i = 0; i < 50; ++i)
                    d.put("k" + std::to_string(i), "round" + std::to_string(round));
            });
        };
        for (int r = 0; r < 4; ++r)
            fill(r);
        const std::string expected = "round3";

        std::mutex mu;
        std::condition_variable cv;
        bool atBarrier = false, release = false;
        std::thread syncer([&] {
            // Observers are per thread: this one holds the sync in its data flush.
            ScopedIoObserver hold([&](IoEvent event, std::size_t) {
                if (event != IoEvent::DataBarrier)
                    return;
                std::unique_lock<std::mutex> lk(mu);
                atBarrier = true;
                cv.notify_all();
                cv.wait(lk, [&] { return release; });
            });
            env.sync(true);
        });
        {
            std::unique_lock<std::mutex> lk(mu);
            CHECK(cv.wait_for(lk, std::chrono::seconds(5), [&] { return atBarrier; }));
        }
        for (int r = 10; r < 14; ++r)
            fill(r);
        {
            std::lock_guard<std::mutex> lk(mu);
            release = true;
        }
        cv.notify_all();
        syncer.join();
        const auto copy = scratch.file("copy.db");
        std::filesystem::copy_file(scratch.file(), copy);
        Env crashed = Env::configure().readOnly().open(copy);
        crashed.read([&](Txn& txn) {
            checkIntegrity(txn);
            CHECK_EQ(txn.mainDb().at("k7").string(), expected);
        });
    }
}
