#include "utils.h"

#include <atomic>
#include <cstring>
#include <iostream>
#include <mutex>
#include <stdexcept>

#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <sys/time.h>
#include <unistd.h>

namespace utils {

std::vector<std::string> split(const std::string& s, char delim) {
    std::vector<std::string> out;
    std::string cur;
    std::istringstream iss(s);
    while (std::getline(iss, cur, delim)) out.push_back(cur);
    return out;
}

std::string join(const std::vector<std::string>& parts, char delim) {
    std::string out;
    for (size_t i = 0; i < parts.size(); ++i) {
        if (i) out.push_back(delim);
        out += parts[i];
    }
    return out;
}

std::string trim(const std::string& s) {
    size_t a = s.find_first_not_of(" \t\r\n");
    if (a == std::string::npos) return "";
    size_t b = s.find_last_not_of(" \t\r\n");
    return s.substr(a, b - a + 1);
}

int rand_int(int lo, int hi) {
    static thread_local std::mt19937 rng(
        std::random_device{}() ^
        static_cast<unsigned>(
            std::chrono::steady_clock::now().time_since_epoch().count()));
    std::uniform_int_distribution<int> d(lo, hi);
    return d(rng);
}

int64_t now_ms() {
    return std::chrono::duration_cast<std::chrono::milliseconds>(
               std::chrono::steady_clock::now().time_since_epoch())
        .count();
}

static std::mutex g_log_mu;
static void logline(const char* lvl, const std::string& who, const std::string& msg) {
    std::lock_guard<std::mutex> lk(g_log_mu);
    std::cerr << "[" << lvl << "] " << who << ": " << msg << "\n";
}
void log_info (const std::string& who, const std::string& msg) { logline("INFO", who, msg); }
void log_warn (const std::string& who, const std::string& msg) { logline("WARN", who, msg); }
void log_error(const std::string& who, const std::string& msg) { logline("ERR ", who, msg); }

json http_post(const std::string& host, int port,
               const std::string& path, const json& body, int timeout_ms) {
    int fd = ::socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0) throw std::runtime_error("socket() failed");

    timeval tv{};
    tv.tv_sec  = timeout_ms / 1000;
    tv.tv_usec = (timeout_ms % 1000) * 1000;
    setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));
    setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &tv, sizeof(tv));

    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_port   = htons(static_cast<uint16_t>(port));
    if (::inet_pton(AF_INET, host.c_str(), &addr.sin_addr) <= 0) {
        ::close(fd);
        throw std::runtime_error("bad host");
    }
    if (::connect(fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) < 0) {
        ::close(fd);
        throw std::runtime_error("connect failed");
    }

    std::string payload = body.dump();
    std::string req =
        "POST " + path + " HTTP/1.1\r\n"
        "Host: " + host + "\r\n"
        "Content-Type: application/json\r\n"
        "Content-Length: " + std::to_string(payload.size()) + "\r\n"
        "Connection: close\r\n\r\n" + payload;

    size_t sent = 0;
    while (sent < req.size()) {
        ssize_t n = ::send(fd, req.data() + sent, req.size() - sent, 0);
        if (n <= 0) { ::close(fd); throw std::runtime_error("send failed"); }
        sent += static_cast<size_t>(n);
    }

    std::string resp;
    char buf[4096];
    while (true) {
        ssize_t n = ::recv(fd, buf, sizeof(buf), 0);
        if (n > 0)      resp.append(buf, static_cast<size_t>(n));
        else            break; // peer closed (Connection: close) or timeout
    }
    ::close(fd);

    auto pos = resp.find("\r\n\r\n");
    if (pos == std::string::npos) throw std::runtime_error("malformed response");
    std::string json_body = resp.substr(pos + 4);
    return json::parse(json_body);
}

} // namespace utils
