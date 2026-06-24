#include "utils.h"
#include <iostream>
#include <string>

// Interactive client. Connects to one node; on a "not_leader" response it
// reports which node is the leader so you can point at it.
//   usage: client <host> <port>
//   commands: set <k> <v> | get <k> | del <k> | status | quit
int main(int argc, char** argv) {
    std::string host = (argc > 1) ? argv[1] : "127.0.0.1";
    int         port = (argc > 2) ? std::stoi(argv[2]) : 8080;
    int         client_id = utils::rand_int(1, 1'000'000);
    int         seq = 0;

    std::cout << "connected to " << host << ":" << port
              << " (client_id=" << client_id << ")\n";
    std::cout << "commands: set <k> <v> | get <k> | del <k> | status | quit\n";

    std::string line;
    while (std::cout << "kv> " && std::getline(std::cin, line)) {
        auto t = utils::split(utils::trim(line), ' ');
        if (t.empty()) continue;
        std::string op = t[0];
        try {
            if (op == "quit" || op == "exit") break;
            else if (op == "status") {
                json r = utils::http_post(host, port, "/status", json::object(), 1000);
                std::cout << r.dump(2) << "\n";
            } else if (op == "set" && t.size() >= 3) {
                json body = {{"key", t[1]}, {"value", t[2]},
                             {"client_id", client_id}, {"seq", ++seq}};
                json r = utils::http_post(host, port, "/kv/set", body, 4000);
                if (r.value("ok", false)) std::cout << "OK\n";
                else std::cout << "ERR " << r.value("error", "") << " (leader="
                               << r.value("leader_id", -1) << ")\n";
            } else if (op == "get" && t.size() >= 2) {
                json body = {{"key", t[1]}};
                json r = utils::http_post(host, port, "/kv/get", body, 2000);
                if (r.value("ok", false)) std::cout << r.value("value", "") << "\n";
                else std::cout << "ERR " << r.value("error", "") << " (leader="
                               << r.value("leader_id", -1) << ")\n";
            } else if (op == "del" && t.size() >= 2) {
                json body = {{"key", t[1]}, {"client_id", client_id}, {"seq", ++seq}};
                json r = utils::http_post(host, port, "/kv/delete", body, 4000);
                if (r.value("ok", false)) std::cout << "OK\n";
                else std::cout << "ERR " << r.value("error", "") << " (leader="
                               << r.value("leader_id", -1) << ")\n";
            } else {
                std::cout << "unknown command\n";
            }
        } catch (const std::exception& e) {
            std::cout << "request failed: " << e.what() << "\n";
        }
    }
    return 0;
}
