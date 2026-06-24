// Test suite for the LSM storage engine.
// Covers: basic ops, overwrite, tombstones across flushes, multi-SSTable reads,
// WAL crash recovery, compaction correctness, and a randomized property test
// that cross-checks the engine against a std::map reference model.
#include <cassert>
#include <cstdio>
#include <filesystem>
#include <iostream>
#include <map>
#include <random>
#include <string>
#include "lsm/lsm_tree.h"

namespace fs = std::filesystem;
using namespace lsm;

static int g_pass = 0, g_fail = 0;
#define CHECK(cond, name) do {                                  \
    if (cond) { ++g_pass; }                                     \
    else { ++g_fail; std::cout << "  FAIL: " << name << "\n"; } \
} while (0)

static void fresh(const std::string& dir) {
    std::error_code ec;
    fs::remove_all(dir, ec);
}

static Options small() { // tiny thresholds so tests exercise flush + compaction
    Options o;
    o.memtable_max_bytes = 512;
    o.compaction_trigger = 3;
    return o;
}

static void test_basic() {
    std::string dir = "/tmp/lsm_basic"; fresh(dir);
    LSMTree db(dir, small());
    db.put("a", "1");
    db.put("b", "2");
    CHECK(db.get("a") == std::optional<std::string>("1"), "basic get a");
    CHECK(db.get("b") == std::optional<std::string>("2"), "basic get b");
    CHECK(db.get("missing") == std::nullopt, "basic absent key");
    db.put("a", "10"); // overwrite
    CHECK(db.get("a") == std::optional<std::string>("10"), "overwrite newest wins");
    db.remove("a");
    CHECK(db.get("a") == std::nullopt, "delete hides value");
    std::cout << "test_basic ok\n";
}

static void test_tombstone_across_flush() {
    std::string dir = "/tmp/lsm_tomb"; fresh(dir);
    LSMTree db(dir, small());
    db.put("k", "v");
    db.flush();                  // value now in an SSTable
    db.remove("k");              // tombstone in the MemTable
    db.flush();                  // tombstone now in a newer SSTable
    CHECK(db.get("k") == std::nullopt, "tombstone in newer SSTable hides older value");
    db.put("k", "v2");
    db.flush();
    CHECK(db.get("k") == std::optional<std::string>("v2"), "resurrect after tombstone");
    std::cout << "test_tombstone_across_flush ok\n";
}

static void test_multi_sstable() {
    std::string dir = "/tmp/lsm_multi"; fresh(dir);
    Options o; o.memtable_max_bytes = 256; o.compaction_trigger = 1000; // many SSTables
    LSMTree db(dir, o);
    for (int i = 0; i < 500; ++i)
        db.put("key" + std::to_string(i), "val" + std::to_string(i));
    bool all = true;
    for (int i = 0; i < 500; ++i)
        if (db.get("key" + std::to_string(i)) != std::optional<std::string>("val" + std::to_string(i)))
            all = false;
    CHECK(all, "read 500 keys across many SSTables");
    CHECK(db.sstable_count() > 1, "actually produced multiple SSTables");
    std::cout << "test_multi_sstable ok (" << db.sstable_count() << " SSTables)\n";
}

static void test_crash_recovery() {
    std::string dir = "/tmp/lsm_crash"; fresh(dir);
    {
        LSMTree db(dir, small());
        db.put("durable1", "x");
        db.put("durable2", "y");
        // Destruct WITHOUT flushing: simulates a crash. Data lives only in WAL.
    }
    {
        LSMTree db(dir, small()); // recover() replays the WAL
        CHECK(db.get("durable1") == std::optional<std::string>("x"), "WAL recovered key 1");
        CHECK(db.get("durable2") == std::optional<std::string>("y"), "WAL recovered key 2");
    }
    std::cout << "test_crash_recovery ok\n";
}

static void test_compaction() {
    std::string dir = "/tmp/lsm_compact"; fresh(dir);
    Options o; o.memtable_max_bytes = 200; o.compaction_trigger = 3;
    LSMTree db(dir, o);
    // Overwrite the same small key set many times to create lots of dead data.
    for (int round = 0; round < 50; ++round)
        for (int k = 0; k < 10; ++k)
            db.put("k" + std::to_string(k), "round" + std::to_string(round));
    db.flush();
    db.compact();
    CHECK(db.sstable_count() <= 1, "compaction collapses SSTables");
    bool ok = true;
    for (int k = 0; k < 10; ++k)
        if (db.get("k" + std::to_string(k)) != std::optional<std::string>("round49"))
            ok = false;
    CHECK(ok, "compaction keeps newest value for every key");

    db.remove("k0");
    db.flush();
    db.compact();
    CHECK(db.get("k0") == std::nullopt, "compaction drops deleted key");
    std::cout << "test_compaction ok\n";
}

static void test_property_random() {
    std::string dir = "/tmp/lsm_prop"; fresh(dir);
    Options o; o.memtable_max_bytes = 1024; o.compaction_trigger = 4;
    LSMTree db(dir, o);
    std::map<std::string, std::string> ref; // ground-truth model

    std::mt19937 rng(12345);
    std::uniform_int_distribution<int> keyd(0, 199);
    std::uniform_int_distribution<int> opd(0, 9);

    const int N = 40000;
    bool agree = true;
    for (int i = 0; i < N; ++i) {
        std::string key = "k" + std::to_string(keyd(rng));
        int op = opd(rng);
        if (op < 6) {                       // 60% put
            std::string val = "v" + std::to_string(i);
            db.put(key, val); ref[key] = val;
        } else if (op < 8) {                // 20% delete
            db.remove(key); ref.erase(key);
        } else {                            // 20% get (verify)
            auto got = db.get(key);
            auto rit = ref.find(key);
            bool match = (rit == ref.end()) ? !got.has_value()
                                            : (got.has_value() && *got == rit->second);
            if (!match) { agree = false; break; }
        }
    }
    CHECK(agree, "randomized ops agree with std::map model");

    // Final full sweep over the whole key space.
    bool sweep = true;
    for (int k = 0; k < 200; ++k) {
        std::string key = "k" + std::to_string(k);
        auto got = db.get(key);
        auto rit = ref.find(key);
        bool match = (rit == ref.end()) ? !got.has_value()
                                        : (got.has_value() && *got == rit->second);
        if (!match) { sweep = false; break; }
    }
    CHECK(sweep, "final sweep agrees with model");
    std::cout << "test_property_random ok (" << N << " ops)\n";
}

int main() {
    std::cout << "=== LSM engine test suite ===\n";
    test_basic();
    test_tombstone_across_flush();
    test_multi_sstable();
    test_crash_recovery();
    test_compaction();
    test_property_random();
    std::cout << "=============================\n";
    std::cout << "PASS: " << g_pass << "  FAIL: " << g_fail << "\n";
    return g_fail == 0 ? 0 : 1;
}
