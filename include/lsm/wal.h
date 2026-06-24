#pragma once
// Write-Ahead Log: every write is appended here before going into the MemTable,
// so a crash before the MemTable is flushed loses nothing. On startup the WAL
// is replayed to rebuild the active MemTable.
#include <fstream>
#include <string>
#include <vector>
#include "common.h"

namespace lsm {

class WAL {
public:
    explicit WAL(const std::string& path) : path_(path) {
        out_.open(path_, std::ios::binary | std::ios::app);
    }

    // Append a record and push it to the OS. flush() makes it survive a process
    // crash (kill -9); a production system would also fsync() for power-loss
    // durability — see notes in the spec.
    void append(const Record& r) {
        std::string buf;
        encode_record(buf, r);
        out_.write(buf.data(), static_cast<std::streamsize>(buf.size()));
        out_.flush();
    }

    // Replay every record in a WAL file, in order, stopping at the first
    // truncated (torn) record.
    static std::vector<Record> replay(const std::string& path) {
        std::vector<Record> out;
        std::ifstream in(path, std::ios::binary);
        if (!in) return out;
        std::string buf((std::istreambuf_iterator<char>(in)),
                         std::istreambuf_iterator<char>());
        size_t pos = 0;
        Record r;
        while (pos < buf.size() && decode_record(buf, pos, r)) out.push_back(r);
        return out;
    }

    // Start a fresh WAL after the MemTable it covered has been flushed.
    void reset() {
        out_.close();
        out_.open(path_, std::ios::binary | std::ios::trunc);
    }

private:
    std::string   path_;
    std::ofstream out_;
};

} // namespace lsm
