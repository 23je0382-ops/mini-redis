#include "store.hpp"
#include "aof.hpp"
#include "resp.hpp"

#include <algorithm>
#include <cctype>
#include <limits>

namespace {

std::string to_upper(const std::string& s) {
    std::string out = s;
    for (char& c : out) {
        c = static_cast<char>(std::toupper(static_cast<unsigned char>(c)));
    }
    return out;
}

bool parse_signed_ll(const std::string& s, long long& out) {
    if (s.empty()) {
        return false;
    }
    size_t i = 0;
    bool neg = false;
    if (s[0] == '-' || s[0] == '+') {
        neg = (s[0] == '-');
        i = 1;
        if (i >= s.size()) {
            return false;
        }
    }
    unsigned long long acc = 0;
    const unsigned long long limit =
        neg ? static_cast<unsigned long long>(std::numeric_limits<long long>::max()) + 1ULL
            : static_cast<unsigned long long>(std::numeric_limits<long long>::max());

    for (; i < s.size(); ++i) {
        unsigned char ch = static_cast<unsigned char>(s[i]);
        if (!std::isdigit(ch)) {
            return false;
        }
        unsigned long long digit = static_cast<unsigned long long>(ch - '0');
        if (acc > (limit - digit) / 10ULL) {
            return false;
        }
        acc = acc * 10ULL + digit;
    }
    if (neg) {
        if (acc == static_cast<unsigned long long>(std::numeric_limits<long long>::max()) + 1ULL) {
            out = std::numeric_limits<long long>::min();
        } else {
            out = -static_cast<long long>(acc);
        }
    } else {
        out = static_cast<long long>(acc);
    }
    return true;
}

}  // namespace

Store::Store(size_t max_keys) : max_keys_(max_keys > 0 ? max_keys : 1) {}

void Store::touch_lru(MapIter it) {
    lru_order_.splice(lru_order_.begin(), lru_order_, it->second.lru_it);
}

void Store::erase_entry(MapIter it) {
    if (it->second.has_expiry) {
        expiry_keys_.erase(it->first);
    }
    lru_order_.erase(it->second.lru_it);
    data_.erase(it);
}

bool Store::is_expired_and_purge(const std::string& key) {
    auto it = data_.find(key);
    if (it == data_.end()) {
        return false;
    }
    if (it->second.has_expiry && std::chrono::steady_clock::now() >= it->second.expires_at) {
        erase_entry(it);
        return true;
    }
    return false;
}

void Store::evict_to_capacity(size_t target_size) {
    while (data_.size() > target_size && !lru_order_.empty()) {
        const std::string& lru_key = lru_order_.back();
        auto it = data_.find(lru_key);
        if (it != data_.end()) {
            erase_entry(it);
        } else {
            lru_order_.pop_back();
        }
    }
}

void Store::set_max_keys(size_t new_max) {
    max_keys_ = new_max > 0 ? new_max : 1;
    evict_to_capacity(max_keys_);
}

bool Store::get_or_create_list(const std::string& key, MapIter& out_it, std::string& err_reply) {
    is_expired_and_purge(key);
    auto it = data_.find(key);
    if (it == data_.end()) {
        evict_to_capacity(max_keys_ - 1);
        lru_order_.push_front(key);
        Entry entry;
        entry.type = ValueType::LIST;
        entry.lru_it = lru_order_.begin();
        out_it = data_.emplace(key, std::move(entry)).first;
        return true;
    }
    if (it->second.type != ValueType::LIST) {
        err_reply = resp::encode_error("WRONGTYPE Operation against a key holding the wrong kind of value");
        return false;
    }
    touch_lru(it);
    out_it = it;
    return true;
}

size_t Store::active_expire_sweep(size_t max_samples) {
    if (expiry_keys_.empty()) {
        return 0;
    }
    auto now = std::chrono::steady_clock::now();
    std::vector<std::string> expired;
    expired.reserve(std::min(max_samples, expiry_keys_.size()));

    size_t checked = 0;
    for (const std::string& key : expiry_keys_) {
        auto it = data_.find(key);
        if (it != data_.end() && it->second.has_expiry && now >= it->second.expires_at) {
            expired.push_back(key);
        }
        if (++checked >= max_samples) {
            break;
        }
    }

    for (const std::string& key : expired) {
        auto it = data_.find(key);
        if (it != data_.end()) {
            erase_entry(it);
        } else {
            expiry_keys_.erase(key);
        }
    }
    return expired.size();
}

std::string Store::execute(const std::vector<std::string>& args,
                           AofLogger* aof,
                           bool& should_quit) {
    should_quit = false;
    if (args.empty()) {
        return "";
    }

    const std::string cmd = to_upper(args[0]);

    if (cmd == "PING") {
        return cmd_ping(args);
    } else if (cmd == "ECHO") {
        return cmd_echo(args);
    } else if (cmd == "SET") {
        return cmd_set(args, aof);
    } else if (cmd == "GET") {
        return cmd_get(args);
    } else if (cmd == "DEL") {
        return cmd_del(args, aof);
    } else if (cmd == "EXISTS") {
        return cmd_exists(args);
    } else if (cmd == "DBSIZE") {
        return cmd_dbsize(args);
    } else if (cmd == "FLUSHALL") {
        return cmd_flushall(args, aof);
    } else if (cmd == "CONFIG") {
        return cmd_config(args);
    } else if (cmd == "QUIT") {
        should_quit = true;
        return resp::encode_simple_string("OK");
    } else if (cmd == "EXPIRE") {
        return cmd_expire(args, aof);
    } else if (cmd == "TTL") {
        return cmd_ttl(args);
    } else if (cmd == "LPUSH") {
        return cmd_lpush(args, aof);
    } else if (cmd == "RPUSH") {
        return cmd_rpush(args, aof);
    } else if (cmd == "LPOP") {
        return cmd_lpop(args, aof);
    } else if (cmd == "RPOP") {
        return cmd_rpop(args, aof);
    } else if (cmd == "LLEN") {
        return cmd_llen(args);
    } else if (cmd == "LRANGE") {
        return cmd_lrange(args);
    }

    return resp::encode_error("ERR unknown command '" + args[0] + "'");
}

std::string Store::cmd_ping(const std::vector<std::string>& args) {
    if (args.size() == 1) {
        return resp::encode_simple_string("PONG");
    }
    if (args.size() == 2) {
        return resp::encode_bulk_string(args[1]);
    }
    return resp::encode_error("ERR wrong number of arguments for 'ping' command");
}

std::string Store::cmd_echo(const std::vector<std::string>& args) {
    if (args.size() != 2) {
        return resp::encode_error("ERR wrong number of arguments for 'echo' command");
    }
    return resp::encode_bulk_string(args[1]);
}

std::string Store::cmd_set(const std::vector<std::string>& args, AofLogger* aof) {
    if (args.size() != 3 && args.size() != 5) {
        return resp::encode_error("ERR wrong number of arguments for 'set' command");
    }

    bool has_ex = false;
    long long ex_seconds = 0;
    if (args.size() == 5) {
        if (to_upper(args[3]) != "EX") {
            return resp::encode_error("ERR syntax error");
        }
        if (!parse_signed_ll(args[4], ex_seconds) || ex_seconds <= 0) {
            return resp::encode_error("ERR invalid expire time in 'set' command");
        }
        has_ex = true;
    }

    const std::string& key = args[1];
    const std::string& val = args[2];

    auto it = data_.find(key);
    if (it != data_.end()) {
        if (it->second.has_expiry) {
            expiry_keys_.erase(key);
        }
        it->second.type = ValueType::STRING;
        it->second.str_val = val;
        it->second.list_val.clear();
        it->second.has_expiry = has_ex;
        if (has_ex) {
            it->second.expires_at = std::chrono::steady_clock::now() + std::chrono::seconds(ex_seconds);
            expiry_keys_.insert(key);
        }
        touch_lru(it);
    } else {
        evict_to_capacity(max_keys_ - 1);

        lru_order_.push_front(key);
        Entry entry;
        entry.type = ValueType::STRING;
        entry.str_val = val;
        entry.has_expiry = has_ex;
        if (has_ex) {
            entry.expires_at = std::chrono::steady_clock::now() + std::chrono::seconds(ex_seconds);
            expiry_keys_.insert(key);
        }
        entry.lru_it = lru_order_.begin();
        data_.emplace(key, std::move(entry));
    }

    if (aof) {
        aof->log_command(args);
    }
    return resp::encode_simple_string("OK");
}

std::string Store::cmd_get(const std::vector<std::string>& args) {
    if (args.size() != 2) {
        return resp::encode_error("ERR wrong number of arguments for 'get' command");
    }
    const std::string& key = args[1];
    if (is_expired_and_purge(key)) {
        return resp::encode_null_bulk();
    }
    auto it = data_.find(key);
    if (it == data_.end()) {
        return resp::encode_null_bulk();
    }
    if (it->second.type != ValueType::STRING) {
        return resp::encode_error("WRONGTYPE Operation against a key holding the wrong kind of value");
    }
    touch_lru(it);
    return resp::encode_bulk_string(it->second.str_val);
}

std::string Store::cmd_del(const std::vector<std::string>& args, AofLogger* aof) {
    if (args.size() < 2) {
        return resp::encode_error("ERR wrong number of arguments for 'del' command");
    }
    long long deleted = 0;
    for (size_t i = 1; i < args.size(); ++i) {
        const std::string& key = args[i];
        if (is_expired_and_purge(key)) {
            continue;
        }
        auto it = data_.find(key);
        if (it != data_.end()) {
            erase_entry(it);
            ++deleted;
        }
    }
    if (deleted > 0 && aof) {
        aof->log_command(args);
    }
    return resp::encode_integer(deleted);
}

std::string Store::cmd_exists(const std::vector<std::string>& args) {
    if (args.size() < 2) {
        return resp::encode_error("ERR wrong number of arguments for 'exists' command");
    }
    long long count = 0;
    for (size_t i = 1; i < args.size(); ++i) {
        const std::string& key = args[i];
        if (!is_expired_and_purge(key) && data_.find(key) != data_.end()) {
            ++count;
        }
    }
    return resp::encode_integer(count);
}

std::string Store::cmd_dbsize(const std::vector<std::string>& args) {
    if (args.size() != 1) {
        return resp::encode_error("ERR wrong number of arguments for 'dbsize' command");
    }
    active_expire_sweep(expiry_keys_.size());
    return resp::encode_integer(static_cast<long long>(data_.size()));
}

std::string Store::cmd_flushall(const std::vector<std::string>& args, AofLogger* aof) {
    if (args.size() != 1) {
        return resp::encode_error("ERR wrong number of arguments for 'flushall' command");
    }
    data_.clear();
    lru_order_.clear();
    expiry_keys_.clear();
    if (aof) {
        aof->log_command(args);
    }
    return resp::encode_simple_string("OK");
}

std::string Store::cmd_config(const std::vector<std::string>& args) {
    if (args.size() < 2) {
        return resp::encode_error("ERR wrong number of arguments for 'config' command");
    }
    std::string sub = to_upper(args[1]);
    if (sub == "SET") {
        if (args.size() != 4) {
            return resp::encode_error("ERR wrong number of arguments for 'config|set' command");
        }
        std::string param = to_upper(args[2]);
        if (param != "MAXKEYS") {
            return resp::encode_error("ERR Unsupported CONFIG parameter: " + args[2]);
        }
        long long val = 0;
        if (!parse_signed_ll(args[3], val) || val <= 0) {
            return resp::encode_error("ERR Invalid argument '" + args[3] + "' for CONFIG SET 'maxkeys'");
        }
        set_max_keys(static_cast<size_t>(val));
        return resp::encode_simple_string("OK");
    } else if (sub == "GET") {
        if (args.size() != 3) {
            return resp::encode_error("ERR wrong number of arguments for 'config|get' command");
        }
        std::string param = to_upper(args[2]);
        if (param == "MAXKEYS") {
            return resp::encode_array({"maxkeys", std::to_string(max_keys_)});
        }
        return resp::encode_array({});
    }
    return resp::encode_error("ERR unknown subcommand '" + args[1] + "'");
}

std::string Store::cmd_expire(const std::vector<std::string>& args, AofLogger* aof) {
    if (args.size() != 3) {
        return resp::encode_error("ERR wrong number of arguments for 'expire' command");
    }
    const std::string& key = args[1];
    long long seconds = 0;
    if (!parse_signed_ll(args[2], seconds)) {
        return resp::encode_error("ERR value is not an integer or out of range");
    }

    if (is_expired_and_purge(key)) {
        return resp::encode_integer(0);
    }
    auto it = data_.find(key);
    if (it == data_.end()) {
        return resp::encode_integer(0);
    }

    if (seconds <= 0) {
        erase_entry(it);
    } else {
        it->second.has_expiry = true;
        it->second.expires_at = std::chrono::steady_clock::now() + std::chrono::seconds(seconds);
        expiry_keys_.insert(key);
        touch_lru(it);
    }

    if (aof) {
        aof->log_command(args);
    }
    return resp::encode_integer(1);
}

std::string Store::cmd_ttl(const std::vector<std::string>& args) {
    if (args.size() != 2) {
        return resp::encode_error("ERR wrong number of arguments for 'ttl' command");
    }
    const std::string& key = args[1];
    if (is_expired_and_purge(key)) {
        return resp::encode_integer(-2);
    }
    auto it = data_.find(key);
    if (it == data_.end()) {
        return resp::encode_integer(-2);
    }
    if (!it->second.has_expiry) {
        return resp::encode_integer(-1);
    }
    auto remaining_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                            it->second.expires_at - std::chrono::steady_clock::now())
                            .count();
    if (remaining_ms <= 0) {
        erase_entry(it);
        return resp::encode_integer(-2);
    }
    long long remaining_sec = (remaining_ms + 500) / 1000;
    return resp::encode_integer(remaining_sec);
}

std::string Store::cmd_lpush(const std::vector<std::string>& args, AofLogger* aof) {
    if (args.size() < 3) {
        return resp::encode_error("ERR wrong number of arguments for 'lpush' command");
    }
    MapIter it;
    std::string err_reply;
    if (!get_or_create_list(args[1], it, err_reply)) {
        return err_reply;
    }
    for (size_t i = 2; i < args.size(); ++i) {
        it->second.list_val.push_front(args[i]);
    }
    if (aof) {
        aof->log_command(args);
    }
    return resp::encode_integer(static_cast<long long>(it->second.list_val.size()));
}

std::string Store::cmd_rpush(const std::vector<std::string>& args, AofLogger* aof) {
    if (args.size() < 3) {
        return resp::encode_error("ERR wrong number of arguments for 'rpush' command");
    }
    MapIter it;
    std::string err_reply;
    if (!get_or_create_list(args[1], it, err_reply)) {
        return err_reply;
    }
    for (size_t i = 2; i < args.size(); ++i) {
        it->second.list_val.push_back(args[i]);
    }
    if (aof) {
        aof->log_command(args);
    }
    return resp::encode_integer(static_cast<long long>(it->second.list_val.size()));
}

std::string Store::pop_list(const std::vector<std::string>& args, bool from_front, AofLogger* aof) {
    const std::string& key = args[1];
    if (is_expired_and_purge(key)) {
        return resp::encode_null_bulk();
    }
    auto it = data_.find(key);
    if (it == data_.end()) {
        return resp::encode_null_bulk();
    }
    if (it->second.type != ValueType::LIST) {
        return resp::encode_error("WRONGTYPE Operation against a key holding the wrong kind of value");
    }
    if (it->second.list_val.empty()) {
        erase_entry(it);
        return resp::encode_null_bulk();
    }

    std::string val = from_front ? std::move(it->second.list_val.front())
                                 : std::move(it->second.list_val.back());
    if (from_front) {
        it->second.list_val.pop_front();
    } else {
        it->second.list_val.pop_back();
    }
    if (it->second.list_val.empty()) {
        erase_entry(it);
    } else {
        touch_lru(it);
    }
    if (aof) {
        aof->log_command(args);
    }
    return resp::encode_bulk_string(val);
}

std::string Store::cmd_lpop(const std::vector<std::string>& args, AofLogger* aof) {
    if (args.size() != 2) {
        return resp::encode_error("ERR wrong number of arguments for 'lpop' command");
    }
    return pop_list(args, true, aof);
}

std::string Store::cmd_rpop(const std::vector<std::string>& args, AofLogger* aof) {
    if (args.size() != 2) {
        return resp::encode_error("ERR wrong number of arguments for 'rpop' command");
    }
    return pop_list(args, false, aof);
}

std::string Store::cmd_llen(const std::vector<std::string>& args) {
    if (args.size() != 2) {
        return resp::encode_error("ERR wrong number of arguments for 'llen' command");
    }
    const std::string& key = args[1];
    if (is_expired_and_purge(key)) {
        return resp::encode_integer(0);
    }
    auto it = data_.find(key);
    if (it == data_.end()) {
        return resp::encode_integer(0);
    }
    if (it->second.type != ValueType::LIST) {
        return resp::encode_error("WRONGTYPE Operation against a key holding the wrong kind of value");
    }
    touch_lru(it);
    return resp::encode_integer(static_cast<long long>(it->second.list_val.size()));
}

std::string Store::cmd_lrange(const std::vector<std::string>& args) {
    if (args.size() != 4) {
        return resp::encode_error("ERR wrong number of arguments for 'lrange' command");
    }
    long long start = 0;
    long long stop = 0;
    if (!parse_signed_ll(args[2], start) || !parse_signed_ll(args[3], stop)) {
        return resp::encode_error("ERR value is not an integer or out of range");
    }

    const std::string& key = args[1];
    if (is_expired_and_purge(key)) {
        return resp::encode_array({});
    }
    auto it = data_.find(key);
    if (it == data_.end()) {
        return resp::encode_array({});
    }
    if (it->second.type != ValueType::LIST) {
        return resp::encode_error("WRONGTYPE Operation against a key holding the wrong kind of value");
    }
    touch_lru(it);

    const auto& list = it->second.list_val;
    const long long len = static_cast<long long>(list.size());
    if (len == 0) {
        return resp::encode_array({});
    }

    if (start < 0) start = len + start;
    if (stop < 0) stop = len + stop;
    if (start < 0) start = 0;

    if (start > stop || start >= len) {
        return resp::encode_array({});
    }
    if (stop >= len) {
        stop = len - 1;
    }

    std::vector<std::string> items;
    items.reserve(static_cast<size_t>(stop - start + 1));
    for (long long i = start; i <= stop; ++i) {
        items.push_back(list[static_cast<size_t>(i)]);
    }
    return resp::encode_array(items);
}
