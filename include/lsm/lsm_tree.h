#pragma once
// LSMTree: the storage engine. Ties together the in-memory MemTable, the WAL,
// the set of on-disk SSTables, flushing, compaction, and crash recovery.
//
// Thread-safety: all public operations are guarded by a single mutex, which is
// sufficient because Raft delivers committed commands from a single apply
// thread while reads may arrive concurrently. (A production engine would move
// flush/compaction onto background threads — noted in the spec.)
#include <cstdint>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <utility>
#include <vector>
#include "common.h"
#include "sstable.h"
#include "wal.h"

namespace lsm {

struct Options {
    size_t memtable_max_bytes = 4 * 1024 * 1024; // flush threshold
    size_t compaction_trigger = 4;               // compact when SSTable count exceeds this
    int    sparse_every       = 16;              // index density in SSTables
    double bloom_fp           = 0.01;            // bloom false-positive target
};

class LSMTree {
public:
    explicit LSMTree(const std::string& data_dir, Options opts = {});
    ~LSMTree();

    LSMTree(const LSMTree&)            = delete;
    LSMTree& operator=(const LSMTree&) = delete;

    void put   (const std::string& key, const std::string& value);
    void remove(const std::string& key);                  // writes a tombstone
    std::optional<std::string> get(const std::string& key);

    void flush();    // force active MemTable -> SSTable
    void compact();  // force a compaction pass

    size_t sstable_count();

private:
    using MemTable = std::map<std::string, Record>; // sorted by key

    std::string                            dir_;
    Options                                opts_;
    std::mutex                             mu_;

    MemTable                               mem_;
    size_t                                 mem_bytes_ = 0;
    std::unique_ptr<WAL>                   wal_;

    std::vector<std::unique_ptr<SSTable>>  ssts_;   // newest at front
    uint64_t                               next_id_ = 1;

    // Internal, assume mu_ held.
    void   flush_locked();
    void   compact_locked();
    void   write_manifest_locked();
    void   recover();                                // called from constructor
    std::string sst_path(uint64_t id) const;
    std::string wal_path() const;
    std::string manifest_path() const;
};

} // namespace lsm
