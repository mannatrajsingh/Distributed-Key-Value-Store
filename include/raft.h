#pragma once
#include <string>
#include <vector>
#include <mutex>
#include <thread>
#include <functional>
#include <map>
#include <atomic>
#include <condition_variable>
#include <fstream>
#include <sstream>
#include <chrono>
#include <tuple>
#include <nlohmann/json.hpp>

using json = nlohmann::json;

enum class NodeState { FOLLOWER, CANDIDATE, LEADER };

struct LogEntry {
    int         term;
    int         index;
    std::string command;

    json to_json() const {
        return {{"term", term}, {"index", index}, {"command", command}};
    }
    static LogEntry from_json(const json& j) {
        return {j["term"], j["index"], j["command"]};
    }
};

struct RequestVoteArgs  { int term, candidateId, lastLogIndex, lastLogTerm; };
struct RequestVoteReply { int term; bool voteGranted; };

struct AppendEntriesArgs {
    int                   term, leaderId, prevLogIndex, prevLogTerm;
    std::vector<LogEntry> entries;
    int                   leaderCommit;
};
struct AppendEntriesReply { int term; bool success; int conflictIndex, conflictTerm; };

class Peer {
public:
    int         id;
    std::string host;
    int         port;
    Peer(int id, const std::string& host, int port) : id(id), host(host), port(port) {}
    json send(const std::string& path, const json& body) const;
};

class RaftNode {
public:
    RaftNode(int id, int port, const std::vector<Peer>& peers, const std::string& persist_path);
    ~RaftNode();

    void start();
    void stop();

    json handle_request_vote(const json& body);
    json handle_append_entries(const json& body);

    std::tuple<int,int,bool> propose(const std::string& command);
    void set_apply_callback(std::function<void(int index, const std::string& command)> cb);

    bool        is_leader()    const;
    int         current_term() const;
    int         get_id()       const { return id_; }
    std::string state_str()    const;
    int         leader_id()    const { return known_leader_id_; }

private:
    int                   id_, port_;
    std::vector<Peer>     peers_;
    std::string           persist_path_;

    int                   current_term_;
    int                   voted_for_;
    std::vector<LogEntry> log_;

    NodeState             state_;
    int                   commit_index_, last_applied_, known_leader_id_;

    std::vector<int>      next_index_, match_index_;

    mutable std::mutex          mu_;
    std::condition_variable     apply_cv_;
    std::atomic<bool>           running_;

    std::chrono::steady_clock::time_point last_heartbeat_;
    int election_timeout_ms_;

    std::thread election_thread_, apply_thread_, heartbeat_thread_;

    std::function<void(int, const std::string&)> apply_cb_;

    void reset_election_timer();
    void run_election_timer();
    void start_election();
    void send_heartbeats();
    void run_heartbeat_loop();
    void run_apply_loop();
    void replicate_to_peer(int peer_idx);

    int  last_log_index() const;
    int  last_log_term()  const;
    bool log_is_up_to_date(int last_idx, int last_term) const;
    void advance_commit_index();

    void save_state() const;
    void load_state();
};
