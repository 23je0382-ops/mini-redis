#ifndef MINI_REDIS_AOF_HPP
#define MINI_REDIS_AOF_HPP

#include <chrono>
#include <string>
#include <vector>

class Store;

class AofLogger {
public:
    AofLogger() = default;
    ~AofLogger();

    AofLogger(const AofLogger&) = delete;
    AofLogger& operator=(const AofLogger&) = delete;

    // Initializes AOF file (if enabled) and replays existing commands into `store`.
    // Returns false on fatal I/O error.
    bool init_and_replay(const std::string& path, bool enabled, Store& store);

    // Appends a mutating command in RESP format to the AOF file.
    void log_command(const std::vector<std::string>& args);

    // Periodically flushes dirty writes to disk via fsync (every ~1s).
    void maybe_fsync();

    // Flushes and closes the AOF file descriptor cleanly.
    void close();

    bool is_enabled() const { return enabled_; }
    const std::string& path() const { return path_; }

private:
    bool write_all(const char* data, size_t len);

    bool enabled_ = false;
    std::string path_;
    int fd_ = -1;
    bool dirty_ = false;
    std::chrono::steady_clock::time_point last_fsync_{};
};

#endif  // MINI_REDIS_AOF_HPP
