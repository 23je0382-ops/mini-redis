#include "server.hpp"

#include <cerrno>
#include <cstdlib>
#include <iostream>
#include <limits>
#include <signal.h>
#include <string>

namespace {

Server* g_server = nullptr;

void handle_shutdown_signal(int /*sig*/) {
    if (g_server) {
        g_server->stop();
    }
}

void print_usage(const char* prog) {
    std::cout << "Usage: " << prog << " [options]\n"
              << "Options:\n"
              << "  --port <port>        TCP port to listen on (default: 6379)\n"
              << "  --max-keys <count>   Maximum keys before O(1) LRU eviction (default: 100000)\n"
              << "  --aof                Enable Append-Only File persistence (default)\n"
              << "  --aof-file <path>    Path to AOF file (default: appendonly.aof)\n"
              << "  --no-aof             Disable AOF persistence\n"
              << "  -h, --help           Show this help message\n";
}

bool parse_positive_ull(const std::string& s, unsigned long long& out) {
    if (s.empty()) {
        return false;
    }
    char* endptr = nullptr;
    errno = 0;
    unsigned long long val = std::strtoull(s.c_str(), &endptr, 10);
    if (errno != 0 || endptr == s.c_str() || *endptr != '\0' || s[0] == '-') {
        return false;
    }
    out = val;
    return val > 0;
}

}  // namespace

int main(int argc, char* argv[]) {
    uint16_t port = 6379;
    size_t max_keys = 100000;
    std::string aof_file = "appendonly.aof";
    bool aof_enabled = true;

    for (int i = 1; i < argc; ++i) {
        std::string arg = argv[i];
        if (arg == "-h" || arg == "--help") {
            print_usage(argv[0]);
            return 0;
        } else if (arg == "--port") {
            if (i + 1 >= argc) {
                std::cerr << "Error: --port requires a value\n";
                return 1;
            }
            unsigned long long p = 0;
            if (!parse_positive_ull(argv[++i], p) || p > 65535) {
                std::cerr << "Error: invalid port number\n";
                return 1;
            }
            port = static_cast<uint16_t>(p);
        } else if (arg == "--max-keys") {
            if (i + 1 >= argc) {
                std::cerr << "Error: --max-keys requires a value\n";
                return 1;
            }
            unsigned long long mk = 0;
            if (!parse_positive_ull(argv[++i], mk) ||
                mk > static_cast<unsigned long long>(std::numeric_limits<size_t>::max())) {
                std::cerr << "Error: invalid max-keys value\n";
                return 1;
            }
            max_keys = static_cast<size_t>(mk);
        } else if (arg == "--aof-file") {
            if (i + 1 >= argc) {
                std::cerr << "Error: --aof-file requires a path\n";
                return 1;
            }
            aof_file = argv[++i];
            aof_enabled = true;
        } else if (arg == "--aof") {
            aof_enabled = true;
        } else if (arg == "--no-aof") {
            aof_enabled = false;
        } else {
            std::cerr << "Unknown option: " << arg << "\n";
            print_usage(argv[0]);
            return 1;
        }
    }

    Server server(port, max_keys, aof_file, aof_enabled);
    if (!server.init()) {
        return 1;
    }

    g_server = &server;
    struct sigaction sa {};
    sa.sa_handler = handle_shutdown_signal;
    sigemptyset(&sa.sa_mask);
    sigaction(SIGINT, &sa, nullptr);
    sigaction(SIGTERM, &sa, nullptr);

    server.run();
    g_server = nullptr;
    return 0;
}
