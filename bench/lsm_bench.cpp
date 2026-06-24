// Benchmark harness for the LSM engine. Produces the real numbers to quote on
// a resume: write throughput, read latency (avg + P99), read amplification with
// and without bloom filters, and space reclaimed by compaction.
#include <algorithm>
#include <chrono>
#include <cstdint>
#include <filesystem>
#include <iomanip>
#include <iostream>
#include <random>
#include <string>
#include <vector>
#include "lsm/lsm_tree.h"

namespace fs = std::filesystem;
using namespace lsm;
using Clock = std::chrono::steady_clock;

static double ms_since(Clock::time_point t0) {
    return std::chrono::duration<double, std::milli>(Clock::now() - t0).count();
}

static uint64_t dir_bytes(const std::string& dir) {
    uint64_t total = 0;
    for (auto& e : fs::recursive_directory_iterator(dir))
        if (e.is_regular_file()) total += e.file_size();
    return total;
}

int main() {
    const std::string dir = "/tmp/lsm_bench";
    std::error_code ec; fs::remove_all(dir, ec);

    Options o;
    o.memtable_max_bytes = 1 * 1024 * 1024; // 1 MB memtable
    o.compaction_trigger = 8;
    LSMTree db(dir, o);

    const int N = 1'000'000;
    std::cout << "=== LSM benchmark (N = " << N << ") ===\n";

    // ---- write throughput ----
    auto t0 = Clock::now();
    for (int i = 0; i < N; ++i) {
        std::string k = "key" + std::to_string(i);
        std::string v = "value_payload_" + std::to_string(i);
        db.put(k, v);
    }
    db.flush();
    double write_ms = ms_since(t0);
    std::cout << std::fixed << std::setprecision(0);
    std::cout << "write throughput : " << (N / (write_ms / 1000.0)) << " ops/sec"
              << "  (" << std::setprecision(2) << write_ms / 1000.0 << " s)\n";

    // ---- read latency: present keys ----
    std::mt19937 rng(99);
    std::uniform_int_distribution<int> kd(0, N - 1);
    const int R = 100'000;
    std::vector<double> lat; lat.reserve(R);
    auto t1 = Clock::now();
    for (int i = 0; i < R; ++i) {
        std::string k = "key" + std::to_string(kd(rng));
        auto s = Clock::now();
        auto v = db.get(k);
        lat.push_back(std::chrono::duration<double, std::micro>(Clock::now() - s).count());
        (void)v;
    }
    double read_total_ms = ms_since(t1);
    std::sort(lat.begin(), lat.end());
    double avg = 0; for (double x : lat) avg += x; avg /= lat.size();
    double p50 = lat[size_t(0.50 * lat.size())];
    double p99 = lat[size_t(0.99 * lat.size())];
    std::cout << std::setprecision(0);
    std::cout << "read throughput  : " << (R / (read_total_ms / 1000.0)) << " ops/sec\n";
    std::cout << std::setprecision(2);
    std::cout << "GET latency      : avg " << avg << " us | p50 " << p50
              << " us | p99 " << p99 << " us  (present keys)\n";

    // ---- read amplification: absent keys, bloom ON vs OFF ----
    const int A = 50'000;
    SSTableStats::bloom_enabled = true;
    SSTableStats::probes = 0;
    for (int i = 0; i < A; ++i) db.get("absent_" + std::to_string(i));
    double probes_on = double(SSTableStats::probes.load()) / A;

    SSTableStats::bloom_enabled = false;
    SSTableStats::probes = 0;
    for (int i = 0; i < A; ++i) db.get("absent_" + std::to_string(i));
    double probes_off = double(SSTableStats::probes.load()) / A;
    SSTableStats::bloom_enabled = true;

    std::cout << "read amplification: " << probes_off << " SSTables/lookup without bloom -> "
              << probes_on << " with bloom (absent keys)\n";

    // ---- space reclaimed by compaction ----
    // Use a dedicated instance with auto-compaction effectively disabled so dead
    // (overwritten) versions accumulate across many SSTables, then compact once.
    const std::string cdir = "/tmp/lsm_bench_compact";
    fs::remove_all(cdir, ec);
    {
        Options co;
        co.memtable_max_bytes = 64 * 1024;   // small memtable -> many SSTables
        co.compaction_trigger = 1'000'000;   // never auto-compact
        LSMTree cdb(cdir, co);
        for (int round = 0; round < 300; ++round) {      // 300 overwrites...
            for (int k = 0; k < 1000; ++k)               // ...of 1000 keys
                cdb.put("hot" + std::to_string(k), "round" + std::to_string(round));
            cdb.flush();                                 // each round -> its own SSTable
        }
        uint64_t before = dir_bytes(cdir);
        cdb.compact();
        uint64_t after = dir_bytes(cdir);
        double reclaimed = before ? 100.0 * (before - after) / before : 0.0;
        std::cout << "compaction       : " << before / 1024 << " KB -> " << after / 1024
                  << " KB  (" << std::setprecision(1) << reclaimed << "% reclaimed)\n";
    }

    std::cout << "============================\n";
    return 0;
}
