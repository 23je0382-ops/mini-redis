#ifndef MINI_REDIS_STORE_HPP
#define MINI_REDIS_STORE_HPP

#include <chrono>
#include <cstddef>
#include <deque>
#include <list>
#include <string>
#include <unordered_map>
#include <unordered_set>
#include <vector>

class AofLogger;

class Store {
public:
    explicit Store(size_t max_keys = 100000);

    // Executes a parsed command and returns a RESP-encoded reply.
    // If `aof` is non-null, mutating commands are logged to AOF.
    // Sets `should_quit` to true when QUIT is executed.
    std::string execute(const std::vector<std::string>& args,
                        AofLogger* aof,
                        bool& should_quit);

    // Runs an active periodic sweep to purge expired keys.
    size_t active_expire_sweep(size_t max_samples = 128);

    size_t max_keys() const { return max_keys_; }
    size_t size() const { return data_.size(); }

private:
    enum class ValueType {
        STRING,
        LIST
    };

    struct Entry {
        ValueType type = ValueType::STRING;
        std::string str_val;
        std::deque<std::string> list_val;
        bool has_expiry = false;
        std::chrono::steady_clock::time_point expires_at{};
        std::list<std::string>::iterator lru_it;
    };

    using MapIter = std::unordered_map<std::string, Entry>::iterator;

    // Helpers
    void touch_lru(MapIter it);
    void erase_entry(MapIter it);
    bool is_expired_and_purge(const std::string& key);
    void evict_to_capacity(size_t target_size);
    void set_max_keys(size_t new_max);
    bool get_or_create_list(const std::string& key, MapIter& out_it, std::string& err_reply);
    std::string pop_list(const std::vector<std::string>& args, bool from_front, AofLogger* aof);

    // Command handlers
    std::string cmd_ping(const std::vector<std::string>& args);
    std::string cmd_echo(const std::vector<std::string>& args);
    std::string cmd_set(const std::vector<std::string>& args, AofLogger* aof);
    std::string cmd_get(const std::vector<std::string>& args);
    std::string cmd_del(const std::vector<std::string>& args, AofLogger* aof);
    std::string cmd_exists(const std::vector<std::string>& args);
    std::string cmd_dbsize(const std::vector<std::string>& args);
    std::string cmd_flushall(const std::vector<std::string>& args, AofLogger* aof);
    std::string cmd_config(const std::vector<std::string>& args);
    std::string cmd_expire(const std::vector<std::string>& args, AofLogger* aof);
    std::string cmd_ttl(const std::vector<std::string>& args);
    std::string cmd_lpush(const std::vector<std::string>& args, AofLogger* aof);
    std::string cmd_rpush(const std::vector<std::string>& args, AofLogger* aof);
    std::string cmd_lpop(const std::vector<std::string>& args, AofLogger* aof);
    std::string cmd_rpop(const std::vector<std::string>& args, AofLogger* aof);
    std::string cmd_llen(const std::vector<std::string>& args);
    std::string cmd_lrange(const std::vector<std::string>& args);

    size_t max_keys_;
    std::unordered_map<std::string, Entry> data_;
    std::list<std::string> lru_order_;  // front = MRU, back = LRU
    std::unordered_set<std::string> expiry_keys_;
};

#endif  // MINI_REDIS_STORE_HPP
