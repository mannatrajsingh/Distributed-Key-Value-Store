#pragma once
// SSTable (Sorted String Table): an immutable, sorted, self-describing on-disk
// file produced when a MemTable is flushed. Layout:
//
//   [DATA BLOCK ]  sorted records: [type][klen][key][vlen][value] ...
//   [INDEX BLOCK]  sparse, every Nth key: [klen][key][offset:8] ...
//   [BLOOM BLOCK]  serialized bloom filter
//   [FOOTER     ]  [index_off:8][index_size:8][bloom_off:8][bloom_size:8][magic:8]
//
#include <atomic>
#include <cstdint>
#include <optional>
#include <string>
#include <utility>
#include <vector>
#include "bloom.h"
#include "common.h"

namespace lsm {

// Diagnostics for the benchmark: counts how many SSTables a lookup actually
// inspects, and lets the bloom-filter skip be disabled to measure its effect.
struct SSTableStats {
    static std::atomic<uint64_t> probes;       // SSTable bodies scanned
    static bool                  bloom_enabled; // toggle for benchmarking
};

class SSTable {
public:
    // Write `records` (which MUST be sorted by key) to `path`, building the
    // sparse index and bloom filter. Returns true on success.
    static bool write(const std::string& path,
                      const std::vector<Record>& records,
                      int sparse_every = 16,
                      double bloom_fp = 0.01);

    // Open an existing SSTable: loads the whole file into memory plus the
    // parsed index and bloom filter. (Production would mmap or use a block
    // cache; loading the file keeps reads simple and correct here.)
    static std::optional<SSTable> open(const std::string& path, uint64_t id);

    // Look up a key. Returns the record (VALUE or TOMBSTONE) if this table
    // contains it, or nullopt if absent from this table.
    std::optional<Record> get(const std::string& key) const;

    // Stream every record in sorted order (used by compaction).
    std::vector<Record> scan_all() const;

    uint64_t           id()   const { return id_; }
    const std::string& path() const { return path_; }

private:
    std::string                                  path_;
    uint64_t                                     id_ = 0;
    std::string                                  file_;        // full file bytes
    uint64_t                                     data_end_ = 0; // = index_offset
    std::vector<std::pair<std::string, uint64_t>> index_;       // sparse, sorted
    BloomFilter                                  bloom_;
};

} // namespace lsm
