#include "lsm/lsm_tree.h"
#include <algorithm>
#include <cstdio>
#include <filesystem>
#include <fstream>
#include <sstream>

namespace fs = std::filesystem;

namespace lsm {

static std::string pad_id(uint64_t id) {
    std::ostringstream os;
    os.width(6); os.fill('0'); os << id;
    return os.str();
}

LSMTree::LSMTree(const std::string& data_dir, Options opts)
    : dir_(data_dir), opts_(opts) {
    fs::create_directories(dir_);
    recover();
    wal_ = std::make_unique<WAL>(wal_path());
}

LSMTree::~LSMTree() = default; // no auto-flush: unflushed writes are safe in the WAL

std::string LSMTree::sst_path(uint64_t id) const {
    return dir_ + "/sst_" + pad_id(id) + ".sst";
}
std::string LSMTree::wal_path()      const { return dir_ + "/wal.log"; }
std::string LSMTree::manifest_path() const { return dir_ + "/MANIFEST"; }

// ---- recovery: load SSTables listed in MANIFEST, then replay the WAL ----
void LSMTree::recover() {
    std::ifstream man(manifest_path());
    std::vector<uint64_t> ids; // manifest stores newest-first
    if (man) {
        std::string line;
        while (std::getline(man, line)) {
            if (line.empty()) continue;
            ids.push_back(std::stoull(line));
        }
    }
    for (uint64_t id : ids) {
        auto t = SSTable::open(sst_path(id), id);
        if (t) {
            ssts_.push_back(std::make_unique<SSTable>(std::move(*t)));
            next_id_ = std::max(next_id_, id + 1);
        }
    }
    // Replay WAL into the active MemTable (these writes are newer than any SSTable).
    for (const auto& r : WAL::replay(wal_path())) {
        mem_bytes_ += r.key.size() + r.value.size() + 16;
        mem_[r.key] = r;
    }
}

// ---- write path ----
void LSMTree::put(const std::string& key, const std::string& value) {
    std::lock_guard<std::mutex> lk(mu_);
    Record r{RecordType::VALUE, key, value};
    wal_->append(r);
    auto it = mem_.find(key);
    if (it == mem_.end()) mem_bytes_ += key.size() + value.size() + 16;
    else                  mem_bytes_ += value.size() - it->second.value.size();
    mem_[key] = std::move(r);
    if (mem_bytes_ >= opts_.memtable_max_bytes) flush_locked();
}

void LSMTree::remove(const std::string& key) {
    std::lock_guard<std::mutex> lk(mu_);
    Record r{RecordType::TOMBSTONE, key, ""};
    wal_->append(r);
    auto it = mem_.find(key);
    if (it == mem_.end()) mem_bytes_ += key.size() + 16;
    else                  mem_bytes_ -= it->second.value.size();
    mem_[key] = std::move(r);
    if (mem_bytes_ >= opts_.memtable_max_bytes) flush_locked();
}

// ---- read path: MemTable, then SSTables newest -> oldest ----
std::optional<std::string> LSMTree::get(const std::string& key) {
    std::lock_guard<std::mutex> lk(mu_);
    auto it = mem_.find(key);
    if (it != mem_.end()) {
        if (it->second.type == RecordType::TOMBSTONE) return std::nullopt;
        return it->second.value;
    }
    for (const auto& t : ssts_) {
        auto r = t->get(key);
        if (r) {
            if (r->type == RecordType::TOMBSTONE) return std::nullopt;
            return r->value;
        }
    }
    return std::nullopt;
}

// ---- flush: active MemTable -> new immutable SSTable ----
void LSMTree::flush_locked() {
    if (mem_.empty()) return;
    std::vector<Record> recs;
    recs.reserve(mem_.size());
    for (auto& kv : mem_) recs.push_back(kv.second); // std::map iterates sorted

    uint64_t id = next_id_++;
    if (!SSTable::write(sst_path(id), recs, opts_.sparse_every, opts_.bloom_fp))
        return;
    auto t = SSTable::open(sst_path(id), id);
    if (!t) return;

    ssts_.insert(ssts_.begin(), std::make_unique<SSTable>(std::move(*t)));
    mem_.clear();
    mem_bytes_ = 0;

    write_manifest_locked();
    wal_->reset(); // the flushed MemTable's WAL is now obsolete

    if (ssts_.size() > opts_.compaction_trigger) compact_locked();
}

// ---- compaction: merge ALL SSTables into one, newest value wins, drop tombstones ----
void LSMTree::compact_locked() {
    if (ssts_.size() < 2) return;

    // ssts_ is newest-first. Insert-if-absent keeps the newest version per key.
    std::map<std::string, Record> merged;
    for (const auto& t : ssts_)
        for (auto& r : t->scan_all())
            merged.emplace(r.key, r); // first insert (newest table) wins

    std::vector<Record> out;
    out.reserve(merged.size());
    for (auto& kv : merged)
        if (kv.second.type != RecordType::TOMBSTONE) // merging all tables => safe to drop
            out.push_back(kv.second);

    uint64_t id = next_id_++;
    if (!SSTable::write(sst_path(id), out, opts_.sparse_every, opts_.bloom_fp))
        return;
    auto t = SSTable::open(sst_path(id), id);
    if (!t) return;

    std::vector<std::string> old_paths;
    for (const auto& s : ssts_) old_paths.push_back(s->path());

    ssts_.clear();
    ssts_.push_back(std::make_unique<SSTable>(std::move(*t)));
    write_manifest_locked();

    for (const auto& p : old_paths) std::remove(p.c_str());
}

// ---- manifest: list of live SSTable ids, newest-first, written atomically ----
void LSMTree::write_manifest_locked() {
    std::string tmp = manifest_path() + ".tmp";
    {
        std::ofstream out(tmp, std::ios::trunc);
        for (const auto& t : ssts_) out << t->id() << "\n";
        out.flush();
    }
    fs::rename(tmp, manifest_path());
}

void LSMTree::flush()   { std::lock_guard<std::mutex> lk(mu_); flush_locked(); }
void LSMTree::compact() { std::lock_guard<std::mutex> lk(mu_); compact_locked(); }

size_t LSMTree::sstable_count() { std::lock_guard<std::mutex> lk(mu_); return ssts_.size(); }

} // namespace lsm
