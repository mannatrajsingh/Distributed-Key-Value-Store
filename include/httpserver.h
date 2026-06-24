#pragma once
#include <string>
#include <functional>
#include <map>
#include <atomic>
#include <nlohmann/json.hpp>

using json = nlohmann::json;

class HttpServer {
public:
    using Handler = std::function<json(const std::string& method,
                                       const std::string& body,
                                       const std::string& query)>;

    explicit HttpServer(int port);
    ~HttpServer();

    void add_route(const std::string& path, Handler handler);
    void start();   // blocks until stop() is called
    void stop();

private:
    int                              port_;
    int                              server_fd_;
    std::atomic<bool>                running_;
    std::map<std::string, Handler>   routes_;

    void handle_client(int client_fd);
    void send_response(int fd, int status, const json& body);
    void send_error(int fd, int status, const std::string& msg);

    struct Request {
        std::string method;
        std::string path;
        std::string query;
        std::string body;
        bool        valid = false;
    };
    Request parse_request(const std::string& raw);
};
