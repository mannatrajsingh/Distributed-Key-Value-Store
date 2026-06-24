#include "kvstore.h"
#include "utils.h"
#include <chrono>

static const int COMMIT_TIMEOUT_MS = 3000;

KVStore::KVStore(RaftNode* raft, const std::string& data_dir)
    : raft_(raft), lsm_(std::make_unique<lsm::LSMTree>(data_dir)) {
    raft_->set_apply_callback([this](int index, const std::string& cmd) {
        apply(index, cmd);
    });
}

KVResult KVStore::get(const std::string& key) {
    if (!raft_->is_leader())
        return {false, "", "not_leader", false, raft_->leader_id()};
    auto v = lsm_->get(key);                         // was: data_.find(key)
    if (!v)
        return {false, "", "key_not_found", true, raft_->get_id()};
    return {true, *v, "", true, raft_->get_id()};
}

KVResult KVStore::set(const std::string& key, const std::string& value,
                      int client_id, int seq) {
    {
        std::lock_guard<std::mutex> lk(mu_);
        auto it = last_seq_.find(client_id);
        if (it != last_seq_.end() && it->second >= seq) {          // duplicate request
            auto v = lsm_->get(key);
            return {true, v ? *v : "", "", true, raft_->get_id()};
        }
    }
    std::string cmd = "SET " + key + " " + value + " " +
                      std::to_string(client_id) + " " + std::to_string(seq);
    auto [idx, term, is_leader] = raft_->propose(cmd);
    return wait_for_commit(idx, term, is_leader);
}

KVResult KVStore::del(const std::string& key, int client_id, int seq) {
    {
        std::lock_guard<std::mutex> lk(mu_);
        auto it = last_seq_.find(client_id);
        if (it != last_seq_.end() && it->second >= seq)
            return {true, "", "", true, raft_->get_id()};
    }
    std::string cmd = "DEL " + key + " " +
                      std::to_string(client_id) + " " + std::to_string(seq);
    auto [idx, term, is_leader] = raft_->propose(cmd);
    return wait_for_commit(idx, term, is_leader);
}

void KVStore::apply(int index, const std::string& command) {
    if (command == "__SENTINEL__") return;
    execute_command(command, index);
    std::lock_guard<std::mutex> plk(pending_mu_);
    auto it = pending_.find(index);
    if (it != pending_.end()) {
        it->second->done = true;
        it->second->cv.notify_all();
    }
}

void KVStore::execute_command(const std::string& command, int) {
    auto tokens = utils::split(command, ' ');
    if (tokens.empty()) return;
    std::string op = tokens[0];
    std::lock_guard<std::mutex> lk(mu_);

    if (op == "SET" && tokens.size() >= 5) {
        std::string key = tokens[1], value = tokens[2];
        int client_id = 0, seq = 0;
        try { client_id = std::stoi(utils::trim(tokens[3]));
              seq       = std::stoi(utils::trim(tokens[4])); } catch (...) { return; }
        if (last_seq_[client_id] >= seq) return;
        last_seq_[client_id] = seq;
        lsm_->put(key, value);                       // was: data_[key] = value
    } else if (op == "DEL" && tokens.size() >= 4) {
        std::string key = tokens[1];
        int client_id = 0, seq = 0;
        try { client_id = std::stoi(utils::trim(tokens[2]));
              seq       = std::stoi(utils::trim(tokens[3])); } catch (...) { return; }
        if (last_seq_[client_id] >= seq) return;
        last_seq_[client_id] = seq;
        lsm_->remove(key);                           // was: data_.erase(key)
    }
}

KVResult KVStore::wait_for_commit(int index, int term, bool is_leader) {
    if (!is_leader)
        return {false, "", "not_leader", false, raft_->leader_id()};
    auto op = std::make_shared<PendingOp>();
    op->expected_index  = index;
    op->term_at_propose = term;
    { std::lock_guard<std::mutex> plk(pending_mu_); pending_[index] = op; }

    std::unique_lock<std::mutex> lk(pending_mu_);
    bool ok = op->cv.wait_for(lk, std::chrono::milliseconds(COMMIT_TIMEOUT_MS),
                              [&op]{ return op->done || op->failed; });
    pending_.erase(index);
    if (!ok || op->failed)
        return {false, "", "commit_timeout_or_leadership_lost", false, raft_->leader_id()};
    return {true, "", "", true, raft_->get_id()};
}
