#ifndef MINI_REDIS_RESP_HPP
#define MINI_REDIS_RESP_HPP

#include <cstddef>
#include <string>
#include <vector>

namespace resp {

enum class ParseStatus {
    OK,
    INCOMPLETE,
    ERROR
};

// Parses a single RESP Array or inline plain-text command starting at `offset`.
// On OK, advances `offset` past the consumed frame and populates `args`.
// On INCOMPLETE, leaves `offset` unchanged.
// On ERROR, populates `err_msg`.
ParseStatus parse_command(const std::string& buf,
                          size_t& offset,
                          std::vector<std::string>& args,
                          std::string& err_msg);

// RESP serialization helpers
std::string encode_simple_string(const std::string& s);
std::string encode_error(const std::string& msg);
std::string encode_integer(long long value);
std::string encode_bulk_string(const std::string& s);
std::string encode_null_bulk();
std::string encode_array(const std::vector<std::string>& items);
std::string encode_command(const std::vector<std::string>& args);

}  // namespace resp

#endif  // MINI_REDIS_RESP_HPP
