#include "httpserver.h"
#include "utils.h"

#include <cstring>
#include <stdexcept>

#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <sys/time.h>
#include <unistd.h>

HttpServer::HttpServer(int port)
    : port_(port), server_fd_(-1), running_(false) {}

HttpServer::~HttpServer() { stop(); }

void HttpServer::add_route(const std::string& path, Handler handler) {
    routes_[path] = std::move(handler);
}

void HttpServer::stop() {
    running_ = false; // accept loop polls this and exits within the accept timeout
}

void HttpServer::start() {
    server_fd_ = ::socket(AF_INET, SOCK_STREAM, 0);
    if (server_fd_ < 0) throw std::runtime_error("socket() failed");

    int opt = 1;
    setsockopt(server_fd_, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));

    // Periodic accept timeout so the loop can observe stop() without a separate
    // wakeup mechanism — this is what makes shutdown clean (no detached threads).
    timeval tv{};
    tv.tv_sec = 0; tv.tv_usec = 200000; // 200 ms
    setsockopt(server_fd_, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));

    sockaddr_in addr{};
    addr.sin_family      = AF_INET;
    addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    addr.sin_port        = htons(static_cast<uint16_t>(port_));

    if (::bind(server_fd_, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) < 0) {
        ::close(server_fd_);
        throw std::runtime_error("bind() failed on port " + std::to_string(port_));
    }
    if (::listen(server_fd_, 64) < 0) {
        ::close(server_fd_);
        throw std::runtime_error("listen() failed");
    }

    running_ = true;
    while (running_) {
        int cfd = ::accept(server_fd_, nullptr, nullptr);
        if (cfd < 0) continue; // timeout (EAGAIN) or transient error -> recheck running_
        handle_client(cfd);    // synchronous: fine for a low-volume 3-node cluster
        ::close(cfd);
    }
    ::close(server_fd_);
    server_fd_ = -1;
}

HttpServer::Request HttpServer::parse_request(const std::string& raw) {
    Request r;
    auto header_end = raw.find("\r\n\r\n");
    if (header_end == std::string::npos) return r;

    std::string head = raw.substr(0, header_end);
    auto line_end = head.find("\r\n");
    std::string request_line = head.substr(0, line_end);

    // METHOD PATH[?QUERY] HTTP/1.1
    auto sp1 = request_line.find(' ');
    auto sp2 = request_line.find(' ', sp1 + 1);
    if (sp1 == std::string::npos || sp2 == std::string::npos) return r;
    r.method = request_line.substr(0, sp1);
    std::string target = request_line.substr(sp1 + 1, sp2 - sp1 - 1);

    auto q = target.find('?');
    if (q == std::string::npos) {
        r.path = target;
    } else {
        r.path  = target.substr(0, q);
        r.query = target.substr(q + 1);
    }

    // Body: respect Content-Length if present, else take the remainder.
    std::string rest = raw.substr(header_end + 4);
    size_t clen = std::string::npos;
    std::string lower = head;
    for (auto& c : lower) c = static_cast<char>(::tolower(c));
    auto cl = lower.find("content-length:");
    if (cl != std::string::npos) {
        size_t s = cl + std::strlen("content-length:");
        clen = static_cast<size_t>(std::stoul(utils::trim(
            head.substr(s, head.find("\r\n", s) - s))));
    }
    r.body  = (clen != std::string::npos && clen <= rest.size())
                ? rest.substr(0, clen) : rest;
    r.valid = true;
    return r;
}

void HttpServer::handle_client(int client_fd) {
    // Read until headers (and any declared body) are available.
    std::string raw;
    char buf[4096];
    while (true) {
        ssize_t n = ::recv(client_fd, buf, sizeof(buf), 0);
        if (n <= 0) break;
        raw.append(buf, static_cast<size_t>(n));

        auto he = raw.find("\r\n\r\n");
        if (he == std::string::npos) continue;

        std::string head = raw.substr(0, he);
        for (auto& c : head) c = static_cast<char>(::tolower(c));
        auto cl = head.find("content-length:");
        if (cl == std::string::npos) break; // no body expected
        size_t s = cl + std::strlen("content-length:");
        size_t clen = static_cast<size_t>(std::stoul(utils::trim(
            head.substr(s, head.find("\r\n", s) - s))));
        if (raw.size() >= he + 4 + clen) break; // full body received
    }

    Request req = parse_request(raw);
    if (!req.valid) { send_error(client_fd, 400, "bad request"); return; }

    auto it = routes_.find(req.path);
    if (it == routes_.end()) { send_error(client_fd, 404, "not found"); return; }

    try {
        json result = it->second(req.method, req.body, req.query);
        send_response(client_fd, 200, result);
    } catch (const std::exception& e) {
        send_error(client_fd, 500, e.what());
    }
}

void HttpServer::send_response(int fd, int status, const json& body) {
    std::string payload = body.dump();
    std::string resp =
        "HTTP/1.1 " + std::to_string(status) + " OK\r\n"
        "Content-Type: application/json\r\n"
        "Content-Length: " + std::to_string(payload.size()) + "\r\n"
        "Connection: close\r\n\r\n" + payload;
    ::send(fd, resp.data(), resp.size(), 0);
}

void HttpServer::send_error(int fd, int status, const std::string& msg) {
    json body = {{"error", msg}};
    send_response(fd, status, body);
}
