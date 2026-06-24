#include "raft.h"
#include "utils.h"
#include <algorithm>
#include <fstream>

static const int ELECTION_TIMEOUT_LO = 300;
static const int ELECTION_TIMEOUT_HI = 600;
static const int HEARTBEAT_INTERVAL  = 100;

RaftNode::RaftNode(int id, int port, const std::vector<Peer>& peers,
                   const std::string& persist_path)
    : id_(id), port_(port), peers_(peers), persist_path_(persist_path),
      current_term_(0), voted_for_(-1),
      state_(NodeState::FOLLOWER),
      commit_index_(0), last_applied_(0), known_leader_id_(-1),
      running_(false) {
    log_.push_back({0, 0, "__SENTINEL__"});
    next_index_.assign(peers_.size(), 1);
    match_index_.assign(peers_.size(), 0);
    load_state();
    reset_election_timer();
}

RaftNode::~RaftNode() { stop(); }

void RaftNode::start() {
    running_ = true;
    election_thread_  = std::thread([this]{ run_election_timer(); });
    heartbeat_thread_ = std::thread([this]{ run_heartbeat_loop(); });
    apply_thread_     = std::thread([this]{ run_apply_loop(); });
    utils::log_info("Raft-" + std::to_string(id_),
                    "Started (port " + std::to_string(port_) + ", " +
                    std::to_string(peers_.size()) + " peers)");
}

void RaftNode::stop() {
    if (!running_) return;
    running_ = false;
    apply_cv_.notify_all();
    if (election_thread_.joinable())  election_thread_.join();
    if (heartbeat_thread_.joinable()) heartbeat_thread_.join();
    if (apply_thread_.joinable())     apply_thread_.join();
}

void RaftNode::set_apply_callback(std::function<void(int, const std::string&)> cb) {
    apply_cb_ = std::move(cb);
}

bool RaftNode::is_leader() const {
    std::lock_guard<std::mutex> lk(mu_);
    return state_ == NodeState::LEADER;
}
int RaftNode::current_term() const {
    std::lock_guard<std::mutex> lk(mu_);
    return current_term_;
}
std::string RaftNode::state_str() const {
    std::lock_guard<std::mutex> lk(mu_);
    switch (state_) {
        case NodeState::FOLLOWER:  return "follower";
        case NodeState::CANDIDATE: return "candidate";
        case NodeState::LEADER:    return "leader";
    }
    return "unknown";
}

std::tuple<int,int,bool> RaftNode::propose(const std::string& command) {
    std::lock_guard<std::mutex> lk(mu_);
    if (state_ != NodeState::LEADER) return {-1, current_term_, false};
    int idx  = last_log_index() + 1;
    int term = current_term_;
    log_.push_back({term, idx, command});
    match_index_[id_ < (int)match_index_.size() ? id_ : 0] = idx; // leader's own copy
    save_state();
    return {idx, term, true};
}

void RaftNode::reset_election_timer() {
    last_heartbeat_      = std::chrono::steady_clock::now();
    election_timeout_ms_ = utils::rand_int(ELECTION_TIMEOUT_LO, ELECTION_TIMEOUT_HI);
}

void RaftNode::run_election_timer() {
    while (running_) {
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
        std::lock_guard<std::mutex> lk(mu_);
        if (state_ == NodeState::LEADER) continue;
        auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::steady_clock::now() - last_heartbeat_).count();
        if (elapsed >= election_timeout_ms_) start_election();
    }
}

void RaftNode::start_election() {
    state_         = NodeState::CANDIDATE;
    current_term_ += 1;
    voted_for_     = id_;
    save_state();
    reset_election_timer();

    int votes_needed = (int)(peers_.size() + 1) / 2 + 1;
    int term         = current_term_;
    int last_idx     = last_log_index();
    int last_term    = last_log_term();

    utils::log_info("Raft-" + std::to_string(id_),
                    "Starting election for term " + std::to_string(term));

    std::vector<Peer> peers_copy = peers_;
    mu_.unlock();

    std::mutex vote_mu;
    int  votes_received = 1;
    bool became_leader  = false;

    std::vector<std::thread> vote_threads;
    for (const auto& peer : peers_copy) {
        vote_threads.emplace_back([&, peer]() {
            json req = {{"term", term}, {"candidateId", id_},
                        {"lastLogIndex", last_idx}, {"lastLogTerm", last_term}};
            try {
                json resp = peer.send("/raft/request_vote", req);
                std::lock_guard<std::mutex> lk(vote_mu);
                if (resp.value("voteGranted", false)) {
                    votes_received++;
                    if (!became_leader && votes_received >= votes_needed)
                        became_leader = true;
                }
            } catch (...) {}
        });
    }
    for (auto& t : vote_threads) t.join();

    mu_.lock();
    if (state_ != NodeState::CANDIDATE || current_term_ != term) return;

    if (became_leader || votes_received >= votes_needed) {
        state_           = NodeState::LEADER;
        known_leader_id_ = id_;
        int next = last_log_index() + 1;
        for (size_t i = 0; i < peers_.size(); i++) { next_index_[i] = next; match_index_[i] = 0; }
        utils::log_info("Raft-" + std::to_string(id_),
                        "Became LEADER for term " + std::to_string(term) +
                        " (votes=" + std::to_string(votes_received) + ")");
    }
}

// --------- THREAD-EXIT CRASH FIX ---------
// The original code spawned detached threads for each heartbeat
// (std::thread(...).detach()); if the process exited while one was still
// running, the C++ runtime called std::terminate ("terminate called without an
// active exception"). Fix: (1) take the leader check WITHOUT holding mu_ so the
// peer threads can lock it, and (2) spawn the per-peer replication threads into
// a vector and JOIN them before returning — no detached threads survive past a
// heartbeat tick, so shutdown is always clean.
void RaftNode::run_heartbeat_loop() {
    while (running_) {
        bool is_leader;
        { std::lock_guard<std::mutex> lk(mu_); is_leader = (state_ == NodeState::LEADER); }
        if (is_leader) send_heartbeats();
        std::this_thread::sleep_for(std::chrono::milliseconds(HEARTBEAT_INTERVAL));
    }
}

void RaftNode::send_heartbeats() {
    std::vector<std::thread> ths;
    ths.reserve(peers_.size());
    for (size_t i = 0; i < peers_.size(); i++) {
        int peer_idx = (int)i;
        ths.emplace_back([this, peer_idx]{ replicate_to_peer(peer_idx); });
    }
    for (auto& t : ths) t.join(); // bounded: all joined before the next tick / shutdown
}
// -----------------------------------------

void RaftNode::replicate_to_peer(int pi) {
    std::unique_lock<std::mutex> lk(mu_);
    if (state_ != NodeState::LEADER) return;

    int ni        = next_index_[pi];
    int prev_idx  = ni - 1;
    int prev_term = (prev_idx >= 0 && prev_idx < (int)log_.size()) ? log_[prev_idx].term : 0;

    std::vector<LogEntry> entries;
    for (int i = ni; i < (int)log_.size(); i++) entries.push_back(log_[i]);

    int  term = current_term_, leader_id = id_, commit = commit_index_;
    Peer peer = peers_[pi];
    lk.unlock();

    json entries_json = json::array();
    for (const auto& e : entries) entries_json.push_back(e.to_json());

    json req = {{"term", term}, {"leaderId", leader_id},
                {"prevLogIndex", prev_idx}, {"prevLogTerm", prev_term},
                {"entries", entries_json}, {"leaderCommit", commit}};

    json resp;
    try { resp = peer.send("/raft/append_entries", req); }
    catch (...) { return; }

    lk.lock();
    if (state_ != NodeState::LEADER) return;

    if (resp.value("term", 0) > current_term_) {
        current_term_ = resp["term"].get<int>();
        voted_for_    = -1;
        state_        = NodeState::FOLLOWER;
        save_state();
        reset_election_timer();
        return;
    }
    if (resp.value("success", false)) {
        int new_match    = prev_idx + (int)entries.size();
        match_index_[pi] = std::max(match_index_[pi], new_match);
        next_index_[pi]  = match_index_[pi] + 1;
        advance_commit_index();
    } else {
        int conflict_idx = resp.value("conflictIndex", ni - 1);
        next_index_[pi]  = std::max(1, conflict_idx);
    }
}

void RaftNode::advance_commit_index() {
    int n = (int)log_.size() - 1;
    for (int idx = n; idx > commit_index_; idx--) {
        if (log_[idx].term != current_term_) continue;
        int count = 1;
        for (size_t pi = 0; pi < peers_.size(); pi++)
            if (match_index_[pi] >= idx) count++;
        int majority = ((int)peers_.size() + 1) / 2 + 1;
        if (count >= majority) {
            commit_index_ = idx;
            apply_cv_.notify_all();
            break;
        }
    }
}

void RaftNode::run_apply_loop() {
    while (running_) {
        std::unique_lock<std::mutex> lk(mu_);
        apply_cv_.wait(lk, [this]{ return !running_ || last_applied_ < commit_index_; });
        while (last_applied_ < commit_index_) {
            last_applied_++;
            auto cmd = log_[last_applied_].command;
            int  idx = last_applied_;
            lk.unlock();
            if (apply_cb_) apply_cb_(idx, cmd);
            lk.lock();
        }
    }
}

json RaftNode::handle_request_vote(const json& body) {
    RequestVoteArgs args{body["term"], body["candidateId"],
                         body["lastLogIndex"], body["lastLogTerm"]};
    std::lock_guard<std::mutex> lk(mu_);

    if (args.term > current_term_) {
        current_term_ = args.term; voted_for_ = -1;
        state_ = NodeState::FOLLOWER; save_state();
    }
    bool grant = false;
    if (args.term >= current_term_ &&
        (voted_for_ == -1 || voted_for_ == args.candidateId) &&
        log_is_up_to_date(args.lastLogIndex, args.lastLogTerm)) {
        grant = true; voted_for_ = args.candidateId;
        save_state(); reset_election_timer();
    }
    return {{"term", current_term_}, {"voteGranted", grant}};
}

json RaftNode::handle_append_entries(const json& body) {
    AppendEntriesArgs args;
    args.term         = body["term"];
    args.leaderId     = body["leaderId"];
    args.prevLogIndex = body["prevLogIndex"];
    args.prevLogTerm  = body["prevLogTerm"];
    args.leaderCommit = body["leaderCommit"];
    for (const auto& e : body["entries"]) args.entries.push_back(LogEntry::from_json(e));

    std::lock_guard<std::mutex> lk(mu_);

    if (args.term < current_term_)
        return {{"term", current_term_}, {"success", false},
                {"conflictIndex", -1}, {"conflictTerm", -1}};

    if (args.term > current_term_) {
        current_term_ = args.term; voted_for_ = -1; save_state();
    }
    state_           = NodeState::FOLLOWER;
    known_leader_id_ = args.leaderId;
    reset_election_timer();

    if (args.prevLogIndex > 0) {
        if (args.prevLogIndex >= (int)log_.size())
            return {{"term", current_term_}, {"success", false},
                    {"conflictIndex", (int)log_.size()}, {"conflictTerm", -1}};
        if (log_[args.prevLogIndex].term != args.prevLogTerm) {
            int ct = log_[args.prevLogIndex].term;
            int ci = args.prevLogIndex;
            while (ci > 0 && log_[ci].term == ct) ci--;
            return {{"term", current_term_}, {"success", false},
                    {"conflictIndex", ci + 1}, {"conflictTerm", ct}};
        }
    }

    for (size_t i = 0; i < args.entries.size(); i++) {
        int idx = args.prevLogIndex + 1 + (int)i;
        if (idx < (int)log_.size()) {
            if (log_[idx].term != args.entries[i].term) {
                log_.erase(log_.begin() + idx, log_.end());
                log_.push_back(args.entries[i]);
            }
        } else {
            log_.push_back(args.entries[i]);
        }
    }
    save_state();

    if (args.leaderCommit > commit_index_) {
        commit_index_ = std::min(args.leaderCommit, last_log_index());
        apply_cv_.notify_all();
    }
    return {{"term", current_term_}, {"success", true},
            {"conflictIndex", -1}, {"conflictTerm", -1}};
}

int  RaftNode::last_log_index() const { return (int)log_.size() - 1; }
int  RaftNode::last_log_term()  const { return log_.empty() ? 0 : log_.back().term; }

bool RaftNode::log_is_up_to_date(int last_idx, int last_term) const {
    int my_last_term = last_log_term();
    int my_last_idx  = last_log_index();
    if (last_term != my_last_term) return last_term > my_last_term;
    return last_idx >= my_last_idx;
}

void RaftNode::save_state() const {
    json state;
    state["currentTerm"] = current_term_;
    state["votedFor"]    = voted_for_;
    json log_arr = json::array();
    for (const auto& e : log_) log_arr.push_back(e.to_json());
    state["log"] = log_arr;
    std::ofstream f(persist_path_, std::ios::trunc);
    if (f.is_open()) f << state.dump();
}

void RaftNode::load_state() {
    std::ifstream f(persist_path_);
    if (!f.is_open()) return;
    try {
        json state; f >> state;
        current_term_ = state.value("currentTerm", 0);
        voted_for_    = state.value("votedFor", -1);
        log_.clear();
        for (const auto& e : state["log"]) log_.push_back(LogEntry::from_json(e));
    } catch (...) {
        utils::log_warn("Raft-" + std::to_string(id_), "Failed to parse persisted state");
    }
}

json Peer::send(const std::string& path, const json& body) const {
    return utils::http_post(host, port, path, body);
}
