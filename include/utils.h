#pragma once
#include <string>
#include <vector>
#include <chrono>
#include <random>
#include <sstream>
#include <nlohmann/json.hpp>

using json = nlohmann::json;

namespace utils {

std::vector<std::string> split(const std::string& s, char delim);
std::string join(const std::vector<std::string>& parts, char delim);
std::string trim(const std::string& s);

int     rand_int(int lo, int hi);
int64_t now_ms();

void log_info (const std::string& who, const std::string& msg);
void log_warn (const std::string& who, const std::string& msg);
void log_error(const std::string& who, const std::string& msg);

// Minimal HTTP/1.1 client over a raw TCP socket. Throws std::runtime_error on
// connect/IO failure (callers treat a failed RPC as "peer unreachable").
json http_post(const std::string& host, int port,
               const std::string& path, const json& body,
               int timeout_ms = 200);

} // namespace utils
