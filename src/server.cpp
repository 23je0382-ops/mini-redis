#include "server.hpp"
#include "resp.hpp"

#include <arpa/inet.h>
#include <cerrno>
#include <chrono>
#include <cstring>
#include <fcntl.h>
#include <iostream>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <signal.h>
#include <sys/epoll.h>
#include <sys/socket.h>
#include <unistd.h>
#include <vector>

namespace {
constexpr int kMaxEpollEvents = 256;
constexpr int kEpollTimeoutMs = 100;
constexpr size_t kReadChunkSize = 65536;
}  // namespace

Server::Server(uint16_t port,
               size_t max_keys,
               const std::string& aof_file,
               bool aof_enabled)
    : port_(port),
      aof_file_(aof_file),
      aof_enabled_(aof_enabled),
      store_(max_keys) {}

Server::~Server() {
    for (auto& kv : clients_) {
        if (kv.first >= 0) {
            ::close(kv.first);
        }
    }
    clients_.clear();

    if (epoll_fd_ >= 0) {
        ::close(epoll_fd_);
        epoll_fd_ = -1;
    }
    if (listen_fd_ >= 0) {
        ::close(listen_fd_);
        listen_fd_ = -1;
    }
    aof_.close();
}

bool Server::set_nonblocking(int fd) {
    int flags = ::fcntl(fd, F_GETFL, 0);
    if (flags < 0) {
        return false;
    }
    return ::fcntl(fd, F_SETFL, flags | O_NONBLOCK) == 0;
}

void Server::set_tcp_nodelay(int fd) {
    int yes = 1;
    ::setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &yes, sizeof(yes));
}

bool Server::update_epoll_events(Client& client, uint32_t events) {
    if (client.epoll_events == events) {
        return true;
    }
    struct epoll_event ev {};
    ev.events = events;
    ev.data.fd = client.fd;
    if (::epoll_ctl(epoll_fd_, EPOLL_CTL_MOD, client.fd, &ev) < 0) {
        return false;
    }
    client.epoll_events = events;
    return true;
}

bool Server::init() {
    ::signal(SIGPIPE, SIG_IGN);

    // Recover from AOF before binding and accepting connections
    if (!aof_.init_and_replay(aof_file_, aof_enabled_, store_)) {
        return false;
    }

    listen_fd_ = ::socket(AF_INET, SOCK_STREAM, 0);
    if (listen_fd_ < 0) {
        std::cerr << "socket() failed: " << std::strerror(errno) << "\n";
        return false;
    }

    int opt = 1;
    if (::setsockopt(listen_fd_, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt)) < 0) {
        std::cerr << "setsockopt(SO_REUSEADDR) failed: " << std::strerror(errno) << "\n";
        return false;
    }

    if (!set_nonblocking(listen_fd_)) {
        std::cerr << "fcntl(O_NONBLOCK) failed on listen socket: " << std::strerror(errno) << "\n";
        return false;
    }

    sockaddr_in addr {};
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = htonl(INADDR_ANY);
    addr.sin_port = htons(port_);

    if (::bind(listen_fd_, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) < 0) {
        std::cerr << "bind() on port " << port_ << " failed: " << std::strerror(errno) << "\n";
        return false;
    }

    if (::listen(listen_fd_, SOMAXCONN) < 0) {
        std::cerr << "listen() failed: " << std::strerror(errno) << "\n";
        return false;
    }

    epoll_fd_ = ::epoll_create1(0);
    if (epoll_fd_ < 0) {
        std::cerr << "epoll_create1() failed: " << std::strerror(errno) << "\n";
        return false;
    }

    struct epoll_event ev {};
    ev.events = EPOLLIN;
    ev.data.fd = listen_fd_;
    if (::epoll_ctl(epoll_fd_, EPOLL_CTL_ADD, listen_fd_, &ev) < 0) {
        std::cerr << "epoll_ctl(ADD listen_fd) failed: " << std::strerror(errno) << "\n";
        return false;
    }

    std::cout << "mini-redis listening on 0.0.0.0:" << port_
              << " (max-keys=" << store_.max_keys()
              << ", aof=" << (aof_enabled_ ? aof_file_ : "disabled") << ")\n";
    return true;
}

void Server::stop() {
    running_ = false;
}

void Server::run() {
    running_ = true;
    struct epoll_event events[kMaxEpollEvents];
    auto last_sweep = std::chrono::steady_clock::now();

    while (running_) {
        int nready = ::epoll_wait(epoll_fd_, events, kMaxEpollEvents, kEpollTimeoutMs);
        if (nready < 0) {
            if (errno == EINTR) {
                continue;
            }
            std::cerr << "epoll_wait() failed: " << std::strerror(errno) << "\n";
            break;
        }

        for (int i = 0; i < nready; ++i) {
            int fd = events[i].data.fd;
            uint32_t ev = events[i].events;

            if (fd == listen_fd_) {
                accept_connections();
                continue;
            }

            if (ev & (EPOLLERR | EPOLLHUP)) {
                close_client(fd);
                continue;
            }

            if (ev & EPOLLIN) {
                handle_client_read(fd);
            }

            // Client may have been closed during read handling
            if (clients_.find(fd) == clients_.end()) {
                continue;
            }

            if (ev & EPOLLOUT) {
                handle_client_write(fd);
            } else if (ev & EPOLLRDHUP) {
                auto it = clients_.find(fd);
                if (it != clients_.end() && it->second.write_offset >= it->second.write_buf.size()) {
                    close_client(fd);
                } else if (it != clients_.end()) {
                    it->second.close_after_write = true;
                }
            }
        }

        auto now = std::chrono::steady_clock::now();
        if (now - last_sweep >= std::chrono::milliseconds(kEpollTimeoutMs)) {
            store_.active_expire_sweep();
            aof_.maybe_fsync();
            last_sweep = now;
        }
    }

    aof_.close();
}

void Server::accept_connections() {
    while (true) {
        sockaddr_in client_addr {};
        socklen_t client_len = sizeof(client_addr);
        int client_fd = ::accept(listen_fd_, reinterpret_cast<sockaddr*>(&client_addr), &client_len);
        if (client_fd < 0) {
            if (errno == EAGAIN || errno == EWOULDBLOCK) {
                break;
            }
            if (errno == EINTR) {
                continue;
            }
            std::cerr << "accept() error: " << std::strerror(errno) << "\n";
            break;
        }

        if (!set_nonblocking(client_fd)) {
            ::close(client_fd);
            continue;
        }
        set_tcp_nodelay(client_fd);

        Client client;
        client.fd = client_fd;
        client.epoll_events = EPOLLIN | EPOLLRDHUP;

        struct epoll_event ev {};
        ev.events = client.epoll_events;
        ev.data.fd = client_fd;
        if (::epoll_ctl(epoll_fd_, EPOLL_CTL_ADD, client_fd, &ev) < 0) {
            ::close(client_fd);
            continue;
        }

        clients_.emplace(client_fd, std::move(client));
    }
}

void Server::handle_client_read(int fd) {
    auto it = clients_.find(fd);
    if (it == clients_.end()) {
        return;
    }
    Client& client = it->second;

    char buf[kReadChunkSize];
    bool peer_eof = false;

    while (true) {
        ssize_t n = ::read(fd, buf, sizeof(buf));
        if (n > 0) {
            client.read_buf.append(buf, static_cast<size_t>(n));
        } else if (n == 0) {
            peer_eof = true;
            break;
        } else {
            if (errno == EINTR) {
                continue;
            }
            if (errno == EAGAIN || errno == EWOULDBLOCK) {
                break;
            }
            close_client(fd);
            return;
        }
    }

    size_t offset = 0;
    std::vector<std::string> args;
    std::string err_msg;

    while (offset < client.read_buf.size()) {
        resp::ParseStatus status = resp::parse_command(client.read_buf, offset, args, err_msg);
        if (status == resp::ParseStatus::OK) {
            if (!args.empty()) {
                bool should_quit = false;
                std::string reply = store_.execute(args, aof_enabled_ ? &aof_ : nullptr, should_quit);
                client.write_buf.append(reply);
                if (should_quit) {
                    client.close_after_write = true;
                    break;
                }
            }
        } else if (status == resp::ParseStatus::INCOMPLETE) {
            break;
        } else {
            client.write_buf.append(resp::encode_error("ERR Protocol error: " + err_msg));
            client.close_after_write = true;
            offset = client.read_buf.size();
            break;
        }
    }

    if (offset > 0) {
        if (offset >= client.read_buf.size()) {
            client.read_buf.clear();
        } else {
            client.read_buf.erase(0, offset);
        }
    }

    if (peer_eof) {
        client.close_after_write = true;
    }

    handle_client_write(fd);
}

void Server::handle_client_write(int fd) {
    auto it = clients_.find(fd);
    if (it == clients_.end()) {
        return;
    }
    Client& client = it->second;

    while (client.write_offset < client.write_buf.size()) {
        size_t remaining = client.write_buf.size() - client.write_offset;
        ssize_t n = ::write(fd, client.write_buf.data() + client.write_offset, remaining);
        if (n > 0) {
            client.write_offset += static_cast<size_t>(n);
        } else if (n < 0) {
            if (errno == EINTR) {
                continue;
            }
            if (errno == EAGAIN || errno == EWOULDBLOCK) {
                if (!update_epoll_events(client, EPOLLIN | EPOLLOUT | EPOLLRDHUP)) {
                    close_client(fd);
                }
                return;
            }
            close_client(fd);
            return;
        }
    }

    // All pending bytes written
    client.write_buf.clear();
    client.write_offset = 0;

    if (client.close_after_write) {
        close_client(fd);
        return;
    }

    if (client.epoll_events & EPOLLOUT) {
        if (!update_epoll_events(client, EPOLLIN | EPOLLRDHUP)) {
            close_client(fd);
        }
    }
}

void Server::close_client(int fd) {
    auto it = clients_.find(fd);
    if (it == clients_.end()) {
        return;
    }
    ::epoll_ctl(epoll_fd_, EPOLL_CTL_DEL, fd, nullptr);
    ::close(fd);
    clients_.erase(it);
}
