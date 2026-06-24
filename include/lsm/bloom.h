#pragma once
// Per-SSTable bloom filter. Lets a read skip an SSTable when a key is
// definitely absent. False positives are possible; false negatives are not.
#include <cmath>
#include <cstdint>
#include <string>
#include <vector>
#include "common.h"

namespace lsm {

class BloomFilter {
public:
    BloomFilter() = default;

    // Size the filter for `n` expected keys at false-positive rate `p`.
    BloomFilter(size_t n, double p) {
        if (n == 0) n = 1;
        double m = std::ceil(-(double(n) * std::log(p)) / (std::log(2.0) * std::log(2.0)));
        num_bits_ = static_cast<uint64_t>(m);
        if (num_bits_ < 8) num_bits_ = 8;
        k_ = static_cast<uint32_t>(std::round((double(num_bits_) / n) * std::log(2.0)));
        if (k_ < 1) k_ = 1;
        bits_.assign((num_bits_ + 7) / 8, 0);
    }

    void add(const std::string& key) {
        uint64_t a = hash1(key), b = hash2(key);
        for (uint32_t i = 0; i < k_; ++i) set_bit((a + uint64_t(i) * b) % num_bits_);
    }

    bool maybe_contains(const std::string& key) const {
        if (num_bits_ == 0) return true; // empty filter: be conservative
        uint64_t a = hash1(key), b = hash2(key);
        for (uint32_t i = 0; i < k_; ++i)
            if (!get_bit((a + uint64_t(i) * b) % num_bits_)) return false;
        return true;
    }

    // Serialize: [num_bits:8][k:4][bytes...]
    std::string serialize() const {
        std::string out;
        put_u64(out, num_bits_);
        put_u32(out, k_);
        out.append(reinterpret_cast<const char*>(bits_.data()), bits_.size());
        return out;
    }

    static BloomFilter deserialize(const char* data, size_t len) {
        BloomFilter bf;
        if (len < 12) return bf;
        bf.num_bits_ = get_u64(data);
        bf.k_        = get_u32(data + 8);
        size_t nbytes = (bf.num_bits_ + 7) / 8;
        bf.bits_.assign(data + 12, data + 12 + std::min(nbytes, len - 12));
        bf.bits_.resize(nbytes, 0);
        return bf;
    }

private:
    uint64_t              num_bits_ = 0;
    uint32_t              k_        = 0;
    std::vector<uint8_t>  bits_;

    void set_bit(uint64_t i)       { bits_[i >> 3] |= uint8_t(1u << (i & 7)); }
    bool get_bit(uint64_t i) const { return bits_[i >> 3] & uint8_t(1u << (i & 7)); }

    // Two independent hashes; k indices synthesized via double hashing.
    static uint64_t hash1(const std::string& s) {
        return std::hash<std::string>{}(s);
    }
    static uint64_t hash2(const std::string& s) { // FNV-1a 64-bit
        uint64_t h = 1469598103934665603ULL;
        for (unsigned char c : s) { h ^= c; h *= 1099511628211ULL; }
        return h | 1; // ensure odd/non-zero so the step never stalls
    }
};

} // namespace lsm
