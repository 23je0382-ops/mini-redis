#include "aof.hpp"
#include "resp.hpp"
#include "store.hpp"

#include <cerrno>
#include <cstring>
#include <fcntl.h>
#include <iostream>
#include <unistd.h>

AofLogger::~AofLogger() {
    close();
}

bool AofLogger::init_and_replay(const std::string& path, bool enabled, Store& store) {
    enabled_ = enabled;
    path_ = path;

    if (!enabled_) {
        return true;
    }

    // Replay existing AOF file if present
    int read_fd = ::open(path_.c_str(), O_RDONLY);
    if (read_fd >= 0) {
        std::string buf;
        char chunk[65536];
        ssize_t n = 0;
        while ((n = ::read(read_fd, chunk, sizeof(chunk))) > 0) {
            buf.append(chunk, static_cast<size_t>(n));
        }
        if (n < 0) {
            std::cerr << "[AOF] Warning: error reading " << path_ << ": "
                      << std::strerror(errno) << "\n";
        }
        ::close(read_fd);

        size_t offset = 0;
        size_t replayed = 0;
        std::vector<std::string> args;
        std::string err_msg;

        while (offset < buf.size()) {
            resp::ParseStatus status = resp::parse_command(buf, offset, args, err_msg);
            if (status == resp::ParseStatus::OK) {
                if (!args.empty()) {
                    bool should_quit = false;
                    store.execute(args, nullptr, should_quit);
                    ++replayed;
                }
            } else {
                std::cerr << "[AOF] Stopped replay at byte " << offset
                          << (status == resp::ParseStatus::ERROR ? (" (" + err_msg + ")") : " (incomplete trailing frame)")
                          << "\n";
                break;
            }
        }
        if (replayed > 0) {
            std::cout << "[AOF] Replayed " << replayed << " command(s) from " << path_ << "\n";
        }
    } else if (errno != ENOENT) {
        std::cerr << "[AOF] Failed to open " << path_ << " for reading: "
                  << std::strerror(errno) << "\n";
        return false;
    }

    fd_ = ::open(path_.c_str(), O_WRONLY | O_CREAT | O_APPEND, 0644);
    if (fd_ < 0) {
        std::cerr << "[AOF] Failed to open " << path_ << " for appending: "
                  << std::strerror(errno) << "\n";
        return false;
    }

    dirty_ = false;
    last_fsync_ = std::chrono::steady_clock::now();
    return true;
}

bool AofLogger::write_all(const char* data, size_t len) {
    size_t written = 0;
    while (written < len) {
        ssize_t n = ::write(fd_, data + written, len - written);
        if (n < 0) {
            if (errno == EINTR) {
                continue;
            }
            std::cerr << "[AOF] Write failed: " << std::strerror(errno) << "\n";
            return false;
        }
        written += static_cast<size_t>(n);
    }
    return true;
}

void AofLogger::log_command(const std::vector<std::string>& args) {
    if (!enabled_ || fd_ < 0 || args.empty()) {
        return;
    }
    std::string encoded = resp::encode_command(args);
    if (write_all(encoded.data(), encoded.size())) {
        dirty_ = true;
    }
}

void AofLogger::maybe_fsync() {
    if (!enabled_ || fd_ < 0 || !dirty_) {
        return;
    }
    auto now = std::chrono::steady_clock::now();
    if (now - last_fsync_ >= std::chrono::seconds(1)) {
        ::fsync(fd_);
        dirty_ = false;
        last_fsync_ = now;
    }
}

void AofLogger::close() {
    if (fd_ >= 0) {
        if (dirty_) {
            ::fsync(fd_);
            dirty_ = false;
        }
        ::close(fd_);
        fd_ = -1;
    }
}
