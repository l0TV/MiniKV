#pragma once

#include <cstdint>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

namespace minikv {

struct Endpoint {
    std::string id;
    std::string host;
    std::uint16_t port{};
};

std::vector<std::string> split(std::string_view input, char delimiter);
std::string hex_encode(std::string_view input);
std::optional<std::string> hex_decode(std::string_view input);
std::optional<Endpoint> parse_endpoint(std::string_view spec);
std::optional<Endpoint> parse_address(std::string_view spec);
std::string endpoint_address(const Endpoint& endpoint);

}  // namespace minikv
