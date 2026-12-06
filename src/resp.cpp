#include "resp.hpp"

#include <cctype>
#include <limits>

namespace resp {

namespace {

bool parse_ll(const std::string& s, long long& out) {
    if (s.empty()) {
        return false;
    }
    size_t i = 0;
    bool neg = false;
    if (s[0] == '-') {
        neg = true;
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

size_t find_crlf(const std::string& buf, size_t start) {
    size_t pos = buf.find("\r\n", start);
    return pos;
}

bool tokenize_inline(const std::string& line,
                     std::vector<std::string>& args,
                     std::string& err_msg) {
    args.clear();
    size_t i = 0;
    const size_t n = line.size();

    while (i < n) {
        while (i < n && std::isspace(static_cast<unsigned char>(line[i]))) {
            ++i;
        }
        if (i >= n) {
            break;
        }

        std::string token;
        if (line[i] == '"' || line[i] == '\'') {
            char quote = line[i++];
            bool closed = false;
            while (i < n) {
                char c = line[i++];
                if (c == quote) {
                    closed = true;
                    break;
                }
                if (c == '\\' && quote == '"' && i < n) {
                    char next = line[i++];
                    switch (next) {
                        case 'n': token.push_back('\n'); break;
                        case 'r': token.push_back('\r'); break;
                        case 't': token.push_back('\t'); break;
                        case '\\': token.push_back('\\'); break;
                        case '"': token.push_back('"'); break;
                        default: token.push_back(next); break;
                    }
                } else {
                    token.push_back(c);
                }
            }
            if (!closed) {
                err_msg = "unbalanced quotes in inline request";
                return false;
            }
            if (i < n && !std::isspace(static_cast<unsigned char>(line[i]))) {
                err_msg = "unbalanced quotes in inline request";
                return false;
            }
        } else {
            while (i < n && !std::isspace(static_cast<unsigned char>(line[i]))) {
                token.push_back(line[i++]);
            }
        }
        args.push_back(std::move(token));
    }
    return true;
}

}  // namespace

ParseStatus parse_command(const std::string& buf,
                          size_t& offset,
                          std::vector<std::string>& args,
                          std::string& err_msg) {
    if (offset >= buf.size()) {
        return ParseStatus::INCOMPLETE;
    }

    if (buf[offset] == '*') {
        size_t line_end = find_crlf(buf, offset + 1);
        if (line_end == std::string::npos) {
            if (buf.size() - offset > 64 * 1024) {
                err_msg = "too big multibulk count string";
                return ParseStatus::ERROR;
            }
            return ParseStatus::INCOMPLETE;
        }

        long long array_len = 0;
        if (!parse_ll(buf.substr(offset + 1, line_end - (offset + 1)), array_len)) {
            err_msg = "invalid multibulk length";
            return ParseStatus::ERROR;
        }

        if (array_len == -1 || array_len == 0) {
            args.clear();
            offset = line_end + 2;
            return ParseStatus::OK;
        }
        if (array_len < 0 || array_len > 1024 * 1024) {
            err_msg = "invalid multibulk length";
            return ParseStatus::ERROR;
        }

        size_t pos = line_end + 2;
        std::vector<std::string> parsed;
        parsed.reserve(static_cast<size_t>(array_len));

        for (long long i = 0; i < array_len; ++i) {
            if (pos >= buf.size()) {
                return ParseStatus::INCOMPLETE;
            }
            if (buf[pos] != '$') {
                err_msg = "expected '$' for bulk string";
                return ParseStatus::ERROR;
            }
            size_t len_end = find_crlf(buf, pos + 1);
            if (len_end == std::string::npos) {
                if (buf.size() - pos > 64 * 1024) {
                    err_msg = "too big bulk count string";
                    return ParseStatus::ERROR;
                }
                return ParseStatus::INCOMPLETE;
            }

            long long bulk_len = 0;
            if (!parse_ll(buf.substr(pos + 1, len_end - (pos + 1)), bulk_len) ||
                bulk_len < 0 || bulk_len > 512LL * 1024 * 1024) {
                err_msg = "invalid bulk length";
                return ParseStatus::ERROR;
            }

            size_t data_start = len_end + 2;
            size_t ulen = static_cast<size_t>(bulk_len);
            if (buf.size() - data_start < ulen + 2) {
                return ParseStatus::INCOMPLETE;
            }
            if (buf[data_start + ulen] != '\r' || buf[data_start + ulen + 1] != '\n') {
                err_msg = "expected CRLF after bulk string";
                return ParseStatus::ERROR;
            }

            parsed.emplace_back(buf, data_start, ulen);
            pos = data_start + ulen + 2;
        }

        args = std::move(parsed);
        offset = pos;
        return ParseStatus::OK;
    }

    // Inline plain-text command (e.g., nc / telnet)
    size_t nl = buf.find('\n', offset);
    if (nl == std::string::npos) {
        if (buf.size() - offset > 64 * 1024) {
            err_msg = "too big inline request";
            return ParseStatus::ERROR;
        }
        return ParseStatus::INCOMPLETE;
    }

    size_t line_len = nl - offset;
    if (line_len > 0 && buf[offset + line_len - 1] == '\r') {
        --line_len;
    }
    std::string line = buf.substr(offset, line_len);

    std::vector<std::string> parsed;
    if (!tokenize_inline(line, parsed, err_msg)) {
        return ParseStatus::ERROR;
    }

    args = std::move(parsed);
    offset = nl + 1;
    return ParseStatus::OK;
}

std::string encode_simple_string(const std::string& s) {
    std::string out;
    out.reserve(s.size() + 3);
    out.push_back('+');
    out.append(s);
    out.append("\r\n");
    return out;
}

std::string encode_error(const std::string& msg) {
    std::string out;
    out.reserve(msg.size() + 3);
    out.push_back('-');
    out.append(msg);
    out.append("\r\n");
    return out;
}

std::string encode_integer(long long value) {
    return ":" + std::to_string(value) + "\r\n";
}

std::string encode_bulk_string(const std::string& s) {
    std::string len_str = std::to_string(s.size());
    std::string out;
    out.reserve(1 + len_str.size() + 2 + s.size() + 2);
    out.push_back('$');
    out.append(len_str);
    out.append("\r\n");
    out.append(s);
    out.append("\r\n");
    return out;
}

std::string encode_null_bulk() {
    return "$-1\r\n";
}

std::string encode_array(const std::vector<std::string>& items) {
    std::string out = "*" + std::to_string(items.size()) + "\r\n";
    for (const auto& item : items) {
        out.append(encode_bulk_string(item));
    }
    return out;
}

std::string encode_command(const std::vector<std::string>& args) {
    return encode_array(args);
}

}  // namespace resp
