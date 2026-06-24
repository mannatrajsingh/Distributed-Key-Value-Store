#pragma once
#include <string>
#include <map>
#include <mutex>
#include <memory>
#include <condition_variable>
#include "raft.h"
#include "lsm/lsm_tree.h"

struct KVResult {
    bool        ok;
    std::string value;
    std::string error;
    bool        is_leader;
    int         leader_id;

    json to_json() const {
        return {{"ok", ok}, {"value", value}, {"error", error},
                {"is_leader", is_leader}, {"leader_id", leader_id}};
    }
};

class KVStore {
public:
    KVStore(RaftNode* raft, const std::string& data_dir);

    KVResult get(const std::string& key);
    KVResult set(const std::string& key, const std::string& value, int client_id, int seq);
    KVResult del(const std::string& key, int client_id, int seq);

    void apply(int index, const std::string& command); // called by Raft on commit

private:
    RaftNode*                     raft_;
    std::unique_ptr<lsm::LSMTree> lsm_;          // was: std::map<string,string> data_
    mutable std::mutex            mu_;
    std::map<int,int>             last_seq_;      // client_id -> last applied seq

    struct PendingOp {
        int                     expected_index;
        int                     term_at_propose;
        std::condition_variable cv;
        bool done = false, failed = false;
    };
    std::map<int, std::shared_ptr<PendingOp>> pending_;
    std::mutex pending_mu_;

    void     execute_command(const std::string& command, int index);
    KVResult wait_for_commit(int index, int term, bool is_leader);
};
