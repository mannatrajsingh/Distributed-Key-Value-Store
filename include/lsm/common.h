#pragma once
// Common types and little-endian serialization helpers shared across the engine.
#include <cstdint>
#include <string>

namespace lsm {

// A record is either a live value or a tombstone marking a deleted key.
enum class RecordType : uint8_t { VALUE = 0, TOMBSTONE = 1 };

struct Record {
    RecordType  type = RecordType::VALUE;
    std::string key;
    std::string value;   // empty when type == TOMBSTONE
};

// ---- Little-endian fixed-width encoding (portable across machines) ----

inline void put_u32(std::string& out, uint32_t v) {
    for (int i = 0; i < 4; ++i) out.push_back(static_cast<char>((v >> (8 * i)) & 0xff));
}
inline void put_u64(std::string& out, uint64_t v) {
    for (int i = 0; i < 8; ++i) out.push_back(static_cast<char>((v >> (8 * i)) & 0xff));
}
inline uint32_t get_u32(const char* p) {
    uint32_t v = 0;
    for (int i = 0; i < 4; ++i)
        v |= static_cast<uint32_t>(static_cast<unsigned char>(p[i])) << (8 * i);
    return v;
}
inline uint64_t get_u64(const char* p) {
    uint64_t v = 0;
    for (int i = 0; i < 8; ++i)
        v |= static_cast<uint64_t>(static_cast<unsigned char>(p[i])) << (8 * i);
    return v;
}

// Encode one record as [type:1][klen:4][key][vlen:4][value], appended to `out`.
inline void encode_record(std::string& out, const Record& r) {
    out.push_back(static_cast<char>(r.type));
    put_u32(out, static_cast<uint32_t>(r.key.size()));
    out.append(r.key);
    put_u32(out, static_cast<uint32_t>(r.value.size()));
    out.append(r.value);
}

// Decode one record from buffer `buf` starting at `pos`; advances `pos`.
// Returns false if there are not enough bytes (truncated / torn write).
inline bool decode_record(const std::string& buf, size_t& pos, Record& out) {
    if (pos + 1 > buf.size()) return false;
    out.type = static_cast<RecordType>(static_cast<unsigned char>(buf[pos]));
    pos += 1;
    if (pos + 4 > buf.size()) return false;
    uint32_t klen = get_u32(buf.data() + pos); pos += 4;
    if (pos + klen > buf.size()) return false;
    out.key.assign(buf, pos, klen); pos += klen;
    if (pos + 4 > buf.size()) return false;
    uint32_t vlen = get_u32(buf.data() + pos); pos += 4;
    if (pos + vlen > buf.size()) return false;
    out.value.assign(buf, pos, vlen); pos += vlen;
    return true;
}

} // namespace lsm
