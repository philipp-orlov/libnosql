// Copyright (c) 2026 Philipp Orlov
// SPDX-License-Identifier: Apache-2.0

#include <map>
#include <string>
#include <vector>

#include "nosql/nosql.hpp"
#include "tests/test_util.hpp"

using namespace nosql;

TEST(nestedCommitFoldsIntoParent)
{
    tst::Scratch s("nested");
    Env e = Env::configure().open(s.file());
    e.write([](Txn& t) {
        t.mainDb().put("outer", "1");
        t.nested([](Txn& n) { n.mainDb().put("inner", "2"); });
        CHECK(t.mainDb().contains("inner"));
        checkIntegrity(t);
    });
    e.read([](Txn& t) {
        CHECK(t.mainDb().contains("outer"));
        CHECK(t.mainDb().contains("inner"));
    });
}

TEST(nestedAbortDiscardsOnlyTheChild)
{
    tst::Scratch s("nested");
    Env e = Env::configure().open(s.file());
    e.write([](Txn& t) {
        auto d = t.mainDb();
        d.put("keep", "1");
        {
            Txn n = t.nested();
            n.mainDb().put("gone", "2");
            n.mainDb().erase("keep");
            n.abort();
        }
        CHECK(d.contains("keep"));
        CHECK(!d.contains("gone"));
        checkIntegrity(t);
    });
    e.read([](Txn& t) {
        CHECK(t.mainDb().contains("keep"));
        CHECK(!t.mainDb().contains("gone"));
    });
}

TEST(nestedExceptionRollsTheChildBack)
{
    tst::Scratch s("nested");
    Env e = Env::configure().open(s.file());
    e.write([](Txn& t) {
        t.mainDb().put("a", "1");
        try {
            t.nested([](Txn& n) {
                n.mainDb().put("b", "2");
                throw std::runtime_error("nope");
            });
        } catch (const std::runtime_error&) {}
        CHECK(t.mainDb().contains("a"));
        CHECK(!t.mainDb().contains("b"));
        checkIntegrity(t);
    });
}

TEST(deeplyNestedTransactions)
{
    tst::Scratch s("nested");
    Env e = Env::configure().pageSize(1024).open(s.file());
    e.write([](Txn& t) {
        t.mainDb().put("d0", "v");
        t.nested([](Txn& n1) {
            n1.mainDb().put("d1", "v");
            n1.nested([](Txn& n2) {
                n2.mainDb().put("d2", "v");
                n2.nested([](Txn& n3) {
                    n3.mainDb().put("d3", "v");
                    n3.nested([](Txn& n4) {
                        for (int i = 0; i < 500; ++i)
                            n4.mainDb().put(tst::keyOf(i), tst::blob(60, i));
                        n4.mainDb().put("d4", "v");
                    });
                });
                // Abort at this level: d3, d4 and the bulk rows all vanish.
                Txn doomed = n2.nested();
                doomed.mainDb().put("doomed", "v");
                doomed.abort();
            });
        });
        auto d = t.mainDb();
        for (const char* k : {"d0", "d1", "d2", "d3", "d4"})
            CHECK(d.contains(k));
        CHECK(!d.contains("doomed"));
        CHECK_EQ(d.count(), std::uint64_t(505));
        checkIntegrity(t);
    });
}

TEST(nestedCanCreateAndDropSubDatabases)
{
    tst::Scratch s("nested");
    Env e = Env::configure().open(s.file());
    e.write([](Txn& t) {
        t.nested([](Txn& n) { n.db("made-inside", DbFlags::Create).put("k", "v"); });
        CHECK(t.hasDb("made-inside"));
        CHECK_EQ(t.db("made-inside").at("k").string(), std::string("v"));
        checkIntegrity(t);
    });
    e.write([](Txn& t) {
        Txn n = t.nested();
        n.db("made-inside").put("k2", "v2");
        n.abort();
        CHECK(!t.db("made-inside").contains("k2"));
        checkIntegrity(t);
    });
    e.read([](Txn& t) {
        CHECK(t.hasDb("made-inside"));
        CHECK(!t.db("made-inside").contains("k2"));
    });
}

TEST(parentIsFrozenWhileAChildIsOpen)
{
    tst::Scratch s("nested");
    Env e = Env::configure().open(s.file());
    Txn t = e.writeTxn();
    Txn n = t.nested();
    CHECK_THROWS(t.mainDb(), ErrorCode::BadTransaction);
    CHECK_THROWS(t.commit(), ErrorCode::BadTransaction);
    n.abort();
    t.mainDb().put("ok", "1");
    t.commit();
}

TEST(abortedChildPagesAreReusable)
{
    tst::Scratch s("nested");
    Env e = Env::configure().pageSize(1024).open(s.file());
    e.write([](Txn& t) {
        for (int i = 0; i < 200; ++i)
            t.mainDb().put(tst::keyOf(i), tst::blob(80, i));
    });
    const std::uint64_t before = e.stats().usedPages;
    for (int round = 0; round < 30; ++round) {
        e.write([&](Txn& t) {
            Txn n = t.nested();
            for (int i = 0; i < 200; ++i)
                n.mainDb().put(tst::keyOf(i), tst::blob(80, i + round));
            n.abort();
            t.mainDb().put("tick", std::to_string(round));
        });
    }
    const std::uint64_t after = e.stats().usedPages;
    // Repeatedly throwing away the same work must not grow the file without
    // bound; a little slack covers the free-list bookkeeping itself.
    CHECK(after < before + 220);
}

/// Puts at the right end keep the path of the edge between them (DbSlot::edgePath). A nested transaction that
/// commits or aborts, erases at the edge and a second tree in between must each leave the next put where a full
/// search puts it.
TEST(ascendingPutsAroundNestedTransactions)
{
    tst::Scratch s("nested-edge");
    Env e = Env::configure().pageSize(1024).open(s.file());
    std::map<std::string, std::string> model;
    unsigned next = 0;
    auto key = [](unsigned i) { return tst::keyOf(i); };
    e.write([&](Txn& t) {
        Db d = t.mainDb();
        Db other = t.db("other", DbFlags::Create);
        auto run = [&](Db db, unsigned n) {
            for (unsigned i = 0; i < n; ++i, ++next) {
                db.put(key(next), "v" + std::to_string(next));
                model[key(next)] = "v" + std::to_string(next);
            }
        };
        for (int round = 0; round < 40; ++round) {
            run(d, 37);
            {
                // A child that commits: its pages replace the parent's.
                Txn n = t.nested();
                run(n.mainDb(), 23);
                n.commit();
            }
            run(d, 5);
            {
                // A child that aborts: its puts are gone, the parent's edge is as before.
                Txn n = t.nested();
                Db nd = n.mainDb();
                for (unsigned i = 0; i < 29; ++i)
                    nd.put(key(next + i), "gone");
                n.abort();
            }
            run(d, 11);
            // The last keys go, then come back; a key below the edge; puts to another tree.
            for (unsigned i = 1; i <= 3; ++i) {
                d.erase(key(next - i));
                model.erase(key(next - i));
            }
            next -= 3;
            run(d, 4);
            d.put(key(next / 2), "mid");
            model[key(next / 2)] = "mid";
            for (unsigned i = 0; i < 9; ++i)
                other.put(key(round * 100 + i), "o");
            if (round % 8 == 7)
                checkIntegrity(t);
        }
        checkIntegrity(t);
    });
    e.read([&](Txn& t) {
        Db d = t.mainDb();
        CHECK_EQ(d.count(), std::uint64_t(model.size()));
        auto it = model.begin();
        for (auto [k, v] : d.all()) {
            CHECK(it != model.end());
            CHECK_EQ(k.string(), it->first);
            CHECK_EQ(v.string(), it->second);
            ++it;
        }
        CHECK(it == model.end());
        CHECK_EQ(t.db("other").count(), std::uint64_t(40 * 9));
        checkIntegrity(t);
    });
}

int main()
{
    return tst::runAll("nested");
}

// A grandchild that copies away from a page the root dirtied, committed into
// its parent, which then aborts: the root's page must survive untouched. (It
// used to be released into the parent's reuse list at the grandchild's
// commit, so the abort left the root pointing at a recycled page.)
TEST(grandchildCommitThenParentAbortKeepsRootPages)
{
    tst::Scratch s("nested");
    Env e = Env::configure().open(s.file());
    e.write([](Txn& t) { t.db("a", DbFlags::Create).put("x", "10"); });
    e.write([](Txn& t) {
        t.nested([](Txn& n) { n.db("a").put("q", "1"); });
        for (int round = 0; round < 3; ++round) {
            Txn savepoint = t.nested();
            {
                Txn statement = savepoint.nested();
                statement.db("a").put("r", "2");
                statement.db("a").erase("x");
                statement.commit();
            }
            CHECK(savepoint.db("a").contains("r"));
            savepoint.abort();
            CHECK(t.db("a").contains("q"));
            CHECK(t.db("a").contains("x"));
            CHECK(!t.db("a").contains("r"));
            checkIntegrity(t);
        }
    });
    e.read([](Txn& t) {
        CHECK(t.db("a").contains("q"));
        CHECK(t.db("a").contains("x"));
        CHECK(!t.db("a").contains("r"));
        checkIntegrity(t);
    });
}

// Three levels committing upwards still free each level's own copies.
/// A child that replaces or erases an overflow value its parent wrote frees
/// the parent's whole run, however many levels down it is, not just the
/// run's first page.
TEST(childFreesAWholeOverflowRunOfAnAncestor)
{
    for (int depth = 1; depth <= 3; ++depth) {
        for (int change = 0; change < 3; ++change) {
            tst::Scratch s("nested-overflow");
            Env e = Env::configure().pageSize(4096).open(s.file());
            e.write([&](Txn& t) {
                t.mainDb().put("a", std::string(10000, 'x'));
                std::vector<Txn> chain;
                chain.push_back(t.nested());
                while (int(chain.size()) < depth)
                    chain.push_back(chain.back().nested());
                Db d = chain.back().mainDb();
                if (change == 0)
                    d.put("a", std::string(20000, 'y'));
                else if (change == 1)
                    d.erase("a");
                else
                    d.put("a", std::string(200, 'y'));
                while (!chain.empty()) {
                    chain.back().commit();
                    chain.pop_back();
                }
                checkIntegrity(t);
            });
            e.read([&](Txn& t) { checkIntegrity(t); });
        }
    }
}

TEST(deepNestedCommitsReleaseCopiedPages)
{
    tst::Scratch s("nested");
    Env e = Env::configure().open(s.file());
    e.write([](Txn& t) {
        auto d = t.db("a", DbFlags::Create);
        for (int i = 0; i < 200; ++i)
            d.put("k" + std::to_string(i), std::string(100, 'v'));
    });
    e.write([](Txn& t) {
        for (int round = 0; round < 50; ++round) {
            Txn a = t.nested();
            Txn b = a.nested();
            Txn c = b.nested();
            c.db("a").put("k" + std::to_string(round), std::string(100, char('a' + round % 26)));
            c.commit();
            b.commit();
            a.commit();
        }
        checkIntegrity(t);
    });
    e.read([](Txn& t) { checkIntegrity(t); });
}

TEST(abortedNestedDropLeavesTheSubDatabase)
{
    tst::Scratch s("nested");
    Env e = Env::configure().open(s.file());
    e.write([](Txn& t) {
        Db u = t.db("users", DbFlags::Create);
        u.put("k0", "v");
    });
    for (int i = 1; i <= 200; ++i)
        e.write([&](Txn& t) { t.db("users", DbFlags::Create).put("k" + std::to_string(i), "v"); });
    e.write([](Txn& t) {
        {
            Txn n = t.nested();
            n.dropDb("users");
            n.abort();
        }
        checkIntegrity(t);
    });
    e.read([](Txn& t) {
        CHECK(t.db("users").count() == 201);
        checkIntegrity(t);
    });
}

TEST(abortedNestedDropInGrandchildLeavesTheSubDatabase)
{
    tst::Scratch s("nested");
    Env e = Env::configure().open(s.file());
    for (int i = 0; i < 50; ++i)
        e.write([&](Txn& t) { t.db("users", DbFlags::Create).put("k" + std::to_string(i), "v"); });
    e.write([](Txn& t) {
        {
            Txn c = t.nested();
            {
                Txn g = c.nested();
                g.dropDb("users");
                g.commit();
            }
            c.mainDb().put("x", "y");
            c.abort();
        }
    });
    e.read([](Txn& t) {
        CHECK(t.db("users").count() == 50);
        checkIntegrity(t);
    });
}

TEST(failedBufferAllocationReturnsThePageNumbers)
{
    tst::Scratch s("nested");
    Env e = Env::configure().dirtyLimit(1 << 20).open(s.file());
    e.write([](Txn& t) { t.mainDb().put("a", "1"); });
    const auto before = e.stats();
    const std::string big(2 << 20, 'x');
    e.write([&](Txn& t) {
        for (int i = 0; i < 3; ++i) {
            Txn n = t.nested();
            bool threw = false;
            try {
                n.mainDb().put("big", big);
            } catch (const Error&) {
                threw = true;
            }
            CHECK(threw);
            n.abort();
        }
        checkIntegrity(t);
    });
    const auto after = e.stats();
    // A leak costs a value's worth of pages (512 here) per failure; the free list itself needs a few.
    CHECK(after.usedPages - after.freePages < before.usedPages - before.freePages + 32);
    e.read([](Txn& t) { checkIntegrity(t); });
}

TEST(integrityCheckWorksInANestedTransaction)
{
    tst::Scratch s("nested-verify");
    Env e = Env::configure().open(s.file());
    for (int i = 0; i < 5; ++i)
        e.write([&](Txn& t) {
            for (int k = 0; k < 300; ++k)
                t.mainDb().put(tst::keyOf(k, "a"), tst::blob(200, i));
        });
    e.write([](Txn& t) {
        Txn n = t.nested();
        n.mainDb().put("x", "y");
        checkIntegrity(n);
        n.commit();
    });
}
