#pragma once
#include "httpserver.h"
#include "raft.h"
#include "kvstore.h"
#include "utils.h"

// Wire the Raft RPC endpoints and the KV client endpoints onto an HttpServer.
// Shared by the standalone server (server.cpp) and the in-process test.
inline void register_routes(HttpServer& server, RaftNode& raft, KVStore& kv) {
    server.add_route("/raft/request_vote",
        [&](const std::string&, const std::string& body, const std::string&) {
            return raft.handle_request_vote(json::parse(body));
        });

    server.add_route("/raft/append_entries",
        [&](const std::string&, const std::string& body, const std::string&) {
            return raft.handle_append_entries(json::parse(body));
        });

    server.add_route("/kv/set",
        [&](const std::string&, const std::string& body, const std::string&) {
            auto j = json::parse(body);
            return kv.set(j.at("key"), j.at("value"),
                          j.value("client_id", 0), j.value("seq", 0)).to_json();
        });

    server.add_route("/kv/delete",
        [&](const std::string&, const std::string& body, const std::string&) {
            auto j = json::parse(body);
            return kv.del(j.at("key"),
                          j.value("client_id", 0), j.value("seq", 0)).to_json();
        });

    server.add_route("/kv/get",
        [&](const std::string&, const std::string& body, const std::string& query) {
            std::string key;
            if (!query.empty()) {
                // parse key=... from the query string
                for (auto& part : utils::split(query, '&')) {
                    auto eq = part.find('=');
                    if (eq != std::string::npos && part.substr(0, eq) == "key")
                        key = part.substr(eq + 1);
                }
            } else if (!body.empty()) {
                key = json::parse(body).at("key");
            }
            return kv.get(key).to_json();
        });

    server.add_route("/status",
        [&](const std::string&, const std::string&, const std::string&) {
            return json{{"id", raft.get_id()},
                        {"state", raft.state_str()},
                        {"term", raft.current_term()},
                        {"leader_id", raft.leader_id()}};
        });
}
