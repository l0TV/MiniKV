#include "common.hpp"

#include <charconv>
#include <system_error>

namespace minikv {

std::vector<std::string> split(std::string_view input, char delimiter) {
    std::vector<std::string> parts;
    std::size_t start = 0;
    while (start <= input.size()) {
        const std::size_t end = input.find(delimiter, start);
        if (end == std::string_view::npos) {
            parts.emplace_back(input.substr(start));
            break;
        }
        parts.emplace_back(input.substr(start, end - start));
        start = end + 1;
    }
    return parts;
}

std::string hex_encode(std::string_view input) {
    // 将任意字符串转为16进制表示（对于string的每个char，分别提取其低4位和高4位，产生2个16进制位）
    static constexpr char kHex[] = "0123456789abcdef";
    std::string result;
    result.reserve(input.size() * 2);
    for (unsigned char byte : input) {
        result.push_back(kHex[byte >> 4U]);
        result.push_back(kHex[byte & 0x0FU]);
    }
    return result;
}

namespace {

int hex_value(char value) {
    if (value >= '0' && value <= '9') {
        return value - '0';
    }
    if (value >= 'a' && value <= 'f') {
        return value - 'a' + 10;
    }
    if (value >= 'A' && value <= 'F') {
        return value - 'A' + 10;
    }
    return -1;
}

std::optional<std::uint16_t> parse_port(std::string_view value) {
    unsigned int parsed = 0;
    const auto [ptr, error] = std::from_chars(value.data(), value.data() + value.size(), parsed);
    if (error != std::errc{} || ptr != value.data() + value.size() || parsed == 0 || parsed > 65535U) {
        return std::nullopt;
    }
    return static_cast<std::uint16_t>(parsed);
}

}  // namespace

std::optional<std::string> hex_decode(std::string_view input) {
    // 对hex_encode产生的16进制数进行解码，产生原string
    if (input.size() % 2 != 0) {
        return std::nullopt;
    }
    std::string result;
    result.reserve(input.size() / 2);
    for (std::size_t index = 0; index < input.size(); index += 2) {
        const int high = hex_value(input[index]);
        const int low = hex_value(input[index + 1]);
        if (high < 0 || low < 0) {
            return std::nullopt;
        }
        result.push_back(static_cast<char>((high << 4) | low));
    }
    return result;
}

std::optional<Endpoint> parse_endpoint(std::string_view spec) {
    const std::size_t at = spec.find('@');
    if (at == std::string_view::npos || at == 0 || at + 1 >= spec.size()) {
        return std::nullopt;
    }
    auto address = parse_address(spec.substr(at + 1));
    if (!address.has_value()) {
        return std::nullopt;
    }
    address->id = std::string(spec.substr(0, at));
    return address;
}

std::optional<Endpoint> parse_address(std::string_view spec) {
    const std::size_t colon = spec.rfind(':');
    if (colon == std::string_view::npos || colon == 0 || colon + 1 >= spec.size()) {
        return std::nullopt;
    }
    const auto port = parse_port(spec.substr(colon + 1));
    if (!port.has_value()) {
        return std::nullopt;
    }
    return Endpoint{"", std::string(spec.substr(0, colon)), *port};
}

std::string endpoint_address(const Endpoint& endpoint) {
    return endpoint.host + ":" + std::to_string(endpoint.port);
}

}  // namespace minikv
