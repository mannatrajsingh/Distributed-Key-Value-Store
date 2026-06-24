#include "raft.h"
#include "kvstore.h"
#include "httpserver.h"
#include "node_routes.h"
#include "utils.h"

#include <csignal>
#include <fstream>
#include <iostream>
#include <memory>

static HttpServer* g_server = nullptr;

static void on_signal(int) {
    if (g_server) g_server->stop();
}

int main(int argc, char** argv) {
    if (argc < 2) {
        std::cerr << "usage: server <config.json>\n";
        return 1;
    }

    std::ifstream cf(argv[1]);
    if (!cf) { std::cerr << "cannot open config " << argv[1] << "\n"; return 1; }
    json cfg; cf >> cfg;

    int id   = cfg.at("id");
    int port = cfg.at("port");

    std::vector<Peer> peers;
    for (const auto& p : cfg.at("peers"))
        peers.emplace_back(p.at("id"), p.at("host"), p.at("port"));

    RaftNode raft(id, port, peers, "raft_state_" + std::to_string(id) + ".json");
    KVStore  kv(&raft, "kvdata_" + std::to_string(id));
    HttpServer server(port);
    register_routes(server, raft, kv);

    g_server = &server;
    std::signal(SIGINT,  on_signal);
    std::signal(SIGTERM, on_signal);

    raft.start();
    std::cout << "node " << id << " listening on port " << port << "\n";
    server.start();   // blocks until SIGINT/SIGTERM
    raft.stop();
    std::cout << "node " << id << " shut down cleanly\n";
    return 0;
}
