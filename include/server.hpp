#ifndef MINI_REDIS_SERVER_HPP
#define MINI_REDIS_SERVER_HPP

#include "aof.hpp"
#include "store.hpp"

#include <cstddef>
#include <cstdint>
#include <string>
#include <unordered_map>

class Server {
public:
    Server(uint16_t port, size_t max_keys, const std::string& aof_file, bool aof_enabled);
    ~Server();

    Server(const Server&) = delete;
    Server& operator=(const Server&) = delete;

    // Initializes AOF recovery, listening socket, and epoll instance.
    bool init();

    // Runs the single-threaded epoll event loop until stopped.
    void run();

    // Signals the event loop to stop cleanly.
    void stop();

private:
    struct Client {
        int fd = -1;
        std::string read_buf;
        std::string write_buf;
        size_t write_offset = 0;
        uint32_t epoll_events = 0;
        bool close_after_write = false;
    };

    bool set_nonblocking(int fd);
    void set_tcp_nodelay(int fd);
    bool update_epoll_events(Client& client, uint32_t events);
    void accept_connections();
    void handle_client_read(int fd);
    void handle_client_write(int fd);
    void close_client(int fd);

    uint16_t port_;
    std::string aof_file_;
    bool aof_enabled_;

    int listen_fd_ = -1;
    int epoll_fd_ = -1;
    volatile bool running_ = false;

    Store store_;
    AofLogger aof_;
    std::unordered_map<int, Client> clients_;
};

#endif  // MINI_REDIS_SERVER_HPP
