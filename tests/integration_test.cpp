// In-process integration test for the Raft + LSM distributed database.
// Spins up a real 3-node cluster (each node = RaftNode + LSM-backed KVStore +
// HttpServer on a localhost port, talking to each other over HTTP), then checks:
//   1. exactly one leader is elected
//   2. SET / GET / overwrite / DELETE work through the leader
//   3. writes to a follower are correctly rejected with a leader redirect
//   4. the cluster keeps serving after a follower crashes (2/3 majority)
//   5. committed data is persisted by the LSM engine and survives a full
//      cluster restart (LSM recovery + Raft log replay)
//   6. every node shuts down cleanly (no std::terminate — the bug that's fixed)
#include "raft.h"
#include "kvstore.h"
#include "httpserver.h"
#include "node_routes.h"
#include "utils.h"

#include <filesystem>
#include <iostream>
#include <memory>
#include <thread>
#include <vector>

namespace fs = std::filesystem;

static int g_pass = 0, g_fail = 0;
static void check(bool cond, const std::string& name) {
    if (cond) { ++g_pass; std::cout << "  PASS  " << name << "\n"; }
    else      { ++g_fail; std::cout << "  FAIL  " << name << "\n"; }
}

struct Node {
    int id, port;
    std::unique_ptr<RaftNode>   raft;
    std::unique_ptr<KVStore>    kv;
    std::unique_ptr<HttpServer> server;
    std::thread                 th;
    bool                        up = false;

    void start() {
        raft->start();
        th = std::thread([this]{ server->start(); });
        up = true;
    }
    void stop() {
        if (!up) return;
        server->stop();
        if (th.joinable()) th.join();
        raft->stop();
        up = false;
    }
};

static std::vector<int> PORTS = {9101, 9102, 9103};

static std::unique_ptr<Node> make_node(int idx, const std::string& suffix) {
    auto n = std::make_unique<Node>();
    n->id = idx; n->port = PORTS[idx];
    std::vector<Peer> peers;
    for (int j = 0; j < 3; ++j)
        if (j != idx) peers.emplace_back(j, "127.0.0.1", PORTS[j]);
    n->raft   = std::make_unique<RaftNode>(idx, PORTS[idx], peers,
                    "raft_state_" + suffix + "_" + std::to_string(idx) + ".json");
    n->kv     = std::make_unique<KVStore>(n->raft.get(),
                    "kvdata_" + suffix + "_" + std::to_string(idx));
    n->server = std::make_unique<HttpServer>(PORTS[idx]);
    register_routes(*n->server, *n->raft, *n->kv);
    return n;
}

// --- HTTP helpers (with a few retries to tolerate a node mid-accept) ---
static json req(int port, const std::string& path, const json& body) {
    for (int i = 0; i < 5; ++i) {
        try { return utils::http_post("127.0.0.1", port, path, body, 1500); }
        catch (...) { std::this_thread::sleep_for(std::chrono::milliseconds(50)); }
    }
    return json{{"ok", false}, {"error", "unreachable"}};
}
static json status(int port) { return req(port, "/status", json::object()); }
static json kv_set(int port, const std::string& k, const std::string& v, int cid, int seq) {
    return req(port, "/kv/set", {{"key", k}, {"value", v}, {"client_id", cid}, {"seq", seq}});
}
static json kv_get(int port, const std::string& k) {
    return req(port, "/kv/get", {{"key", k}});
}
static json kv_del(int port, const std::string& k, int cid, int seq) {
    return req(port, "/kv/delete", {{"key", k}, {"client_id", cid}, {"seq", seq}});
}

// Poll until a leader appears; returns its port (or -1).
static int wait_for_leader(const std::vector<int>& live_ports, int max_ms = 6000) {
    int waited = 0;
    while (waited < max_ms) {
        for (int p : live_ports) {
            try {
                json s = status(p);
                if (s.value("state", "") == "leader") return p;
            } catch (...) {}
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(100));
        waited += 100;
    }
    return -1;
}

static void wipe(const std::string& suffix) {
    for (int i = 0; i < 3; ++i) {
        std::error_code ec;
        fs::remove("raft_state_" + suffix + "_" + std::to_string(i) + ".json", ec);
        fs::remove_all("kvdata_" + suffix + "_" + std::to_string(i), ec);
    }
}

int main() {
    std::cout << "=== Raft + LSM distributed database — integration test ===\n";
    wipe("main");

    // ---- bring up a fresh 3-node cluster ----
    std::vector<std::unique_ptr<Node>> nodes;
    for (int i = 0; i < 3; ++i) nodes.push_back(make_node(i, "main"));
    for (auto& n : nodes) n->start();

    std::vector<int> all_ports = PORTS;
    int leader_port = wait_for_leader(all_ports);
    check(leader_port != -1, "a leader is elected");

    // exactly one leader
    int leaders = 0;
    for (int p : all_ports) if (status(p).value("state", "") == "leader") ++leaders;
    check(leaders == 1, "exactly one leader across the cluster");

    const int CID = 7;
    int seq = 0;

    // ---- basic SET / GET ----
    check(kv_set(leader_port, "foo", "bar", CID, ++seq).value("ok", false), "SET foo=bar via leader");
    check(kv_get(leader_port, "foo").value("value", "") == "bar", "GET foo == bar");

    // ---- overwrite ----
    check(kv_set(leader_port, "foo", "baz", CID, ++seq).value("ok", false), "SET foo=baz (overwrite)");
    check(kv_get(leader_port, "foo").value("value", "") == "baz", "GET foo == baz");

    // ---- delete ----
    check(kv_del(leader_port, "foo", CID, ++seq).value("ok", false), "DEL foo");
    check(kv_get(leader_port, "foo").value("error", "") == "key_not_found", "GET foo -> key_not_found");

    // ---- follower correctly rejects writes and redirects ----
    int follower_port = -1;
    for (int p : all_ports) if (p != leader_port) { follower_port = p; break; }
    json fr = kv_set(follower_port, "x", "y", CID, ++seq);
    check(!fr.value("ok", true) && fr.value("error", "") == "not_leader",
          "write to follower rejected with not_leader");

    // ---- write the key we'll verify survives a restart ----
    check(kv_set(leader_port, "persist", "value42", CID, ++seq).value("ok", false), "SET persist=value42");
    std::this_thread::sleep_for(std::chrono::milliseconds(400)); // let followers apply

    // ---- LSM actually persisted to disk ----
    bool wal_nonempty = false;
    for (int i = 0; i < 3; ++i) {
        std::string wal = "kvdata_main_" + std::to_string(i) + "/wal.log";
        std::error_code ec;
        if (fs::exists(wal) && fs::file_size(wal, ec) > 0) { wal_nonempty = true; break; }
    }
    check(wal_nonempty, "LSM engine persisted committed writes to a WAL on disk");

    // ---- fault tolerance: crash a follower, cluster must still serve ----
    Node* crash = nullptr;
    for (auto& n : nodes) if (n->port == follower_port) crash = n.get();
    crash->stop();
    std::vector<int> remaining;
    for (int p : all_ports) if (p != follower_port) remaining.push_back(p);
    int new_leader = wait_for_leader(remaining);
    check(new_leader != -1, "leader still present after a follower crash");
    check(kv_set(new_leader, "after_crash", "ok", CID, ++seq).value("ok", false),
          "SET succeeds with only 2/3 nodes alive (majority)");
    check(kv_get(new_leader, "after_crash").value("value", "") == "ok", "GET after_crash == ok");

    // ---- clean shutdown (the crash-bug check) ----
    for (auto& n : nodes) n->stop();
    check(true, "all nodes shut down without std::terminate");

    // ===================================================================
    // PERSISTENCE ACROSS A FULL RESTART: new cluster, same data dirs/files.
    // ===================================================================
    std::vector<std::unique_ptr<Node>> nodes2;
    for (int i = 0; i < 3; ++i) nodes2.push_back(make_node(i, "main")); // same "main" suffix
    for (auto& n : nodes2) n->start();
    int leader2 = wait_for_leader(all_ports);
    check(leader2 != -1, "cluster re-forms a leader after full restart");

    // The LSM engine recovered committed state from disk, so reads work even
    // before Raft re-commits anything.
    check(kv_get(leader2, "persist").value("value", "") == "value42",
          "RESTART: persist == value42 recovered from LSM");
    check(kv_get(leader2, "foo").value("error", "") == "key_not_found",
          "RESTART: deleted key foo stays deleted");

    for (auto& n : nodes2) n->stop();

    std::cout << "==========================================================\n";
    std::cout << "PASS: " << g_pass << "   FAIL: " << g_fail << "\n";
    wipe("main");
    return g_fail == 0 ? 0 : 1;
}
