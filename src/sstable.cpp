#include "lsm/sstable.h"
#include <algorithm>
#include <fstream>

namespace lsm {

std::atomic<uint64_t> SSTableStats::probes{0};
bool                  SSTableStats::bloom_enabled = true;

static const uint64_t SST_MAGIC = 0x4C534D5353540001ULL; // "LSMSST" + version

bool SSTable::write(const std::string& path,
                    const std::vector<Record>& records,
                    int sparse_every,
                    double bloom_fp) {
    std::string data;     // data block
    std::string index;    // sparse index block
    BloomFilter bloom(records.size(), bloom_fp);

    int since_index = sparse_every; // force an index entry on the first record
    for (const auto& r : records) {
        uint64_t offset = data.size();
        if (since_index >= sparse_every) {
            put_u32(index, static_cast<uint32_t>(r.key.size()));
            index.append(r.key);
            put_u64(index, offset);
            since_index = 0;
        }
        ++since_index;
        encode_record(data, r);
        bloom.add(r.key);
    }

    std::string bloom_blob = bloom.serialize();

    uint64_t index_off  = data.size();
    uint64_t index_size = index.size();
    uint64_t bloom_off  = index_off + index_size;
    uint64_t bloom_size = bloom_blob.size();

    std::string footer;
    put_u64(footer, index_off);
    put_u64(footer, index_size);
    put_u64(footer, bloom_off);
    put_u64(footer, bloom_size);
    put_u64(footer, SST_MAGIC);

    std::ofstream out(path, std::ios::binary | std::ios::trunc);
    if (!out) return false;
    out.write(data.data(),       static_cast<std::streamsize>(data.size()));
    out.write(index.data(),      static_cast<std::streamsize>(index.size()));
    out.write(bloom_blob.data(), static_cast<std::streamsize>(bloom_blob.size()));
    out.write(footer.data(),     static_cast<std::streamsize>(footer.size()));
    out.flush();
    return static_cast<bool>(out);
}

std::optional<SSTable> SSTable::open(const std::string& path, uint64_t id) {
    std::ifstream in(path, std::ios::binary);
    if (!in) return std::nullopt;
    std::string file((std::istreambuf_iterator<char>(in)),
                      std::istreambuf_iterator<char>());
    const size_t FOOTER = 40;
    if (file.size() < FOOTER) return std::nullopt;

    const char* f = file.data() + file.size() - FOOTER;
    uint64_t index_off  = get_u64(f +  0);
    uint64_t index_size = get_u64(f +  8);
    uint64_t bloom_off  = get_u64(f + 16);
    uint64_t bloom_size = get_u64(f + 24);
    uint64_t magic      = get_u64(f + 32);
    if (magic != SST_MAGIC) return std::nullopt;
    if (bloom_off + bloom_size + FOOTER != file.size()) return std::nullopt;

    SSTable t;
    t.path_     = path;
    t.id_       = id;
    t.file_     = std::move(file);
    t.data_end_ = index_off;

    // Parse the sparse index.
    size_t pos = index_off, end = index_off + index_size;
    while (pos < end) {
        uint32_t klen = get_u32(t.file_.data() + pos); pos += 4;
        std::string key(t.file_, pos, klen);           pos += klen;
        uint64_t offset = get_u64(t.file_.data() + pos); pos += 8;
        t.index_.emplace_back(std::move(key), offset);
    }
    t.bloom_ = BloomFilter::deserialize(t.file_.data() + bloom_off, bloom_size);
    return t;
}

std::optional<Record> SSTable::get(const std::string& key) const {
    if (SSTableStats::bloom_enabled && !bloom_.maybe_contains(key))
        return std::nullopt;

    SSTableStats::probes.fetch_add(1, std::memory_order_relaxed);

    // Largest sparse-index entry whose key <= target.
    auto it = std::upper_bound(
        index_.begin(), index_.end(), key,
        [](const std::string& k, const std::pair<std::string, uint64_t>& e) {
            return k < e.first;
        });
    if (it == index_.begin()) return std::nullopt; // target < first key in table
    --it;

    size_t pos = it->second;
    Record r;
    while (pos < data_end_ && decode_record(file_, pos, r)) {
        if (r.key == key) return r;
        if (r.key > key)  return std::nullopt; // passed it; sorted, so absent
    }
    return std::nullopt;
}

std::vector<Record> SSTable::scan_all() const {
    std::vector<Record> out;
    size_t pos = 0;
    Record r;
    while (pos < data_end_ && decode_record(file_, pos, r)) out.push_back(r);
    return out;
}

} // namespace lsm
