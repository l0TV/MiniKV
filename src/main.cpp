#include "common.hpp"
#include "network.hpp"
#include "raft_node.hpp"

#include <algorithm>
#include <atomic>
#include <chrono>
#include <csignal>
#include <cctype>
#include <iostream>
#include <iterator>
#include <optional>
#include <stdexcept>
#include <string>
#include <thread>
#include <unordered_set>
#include <utility>
#include <vector>

namespace {

std::atomic<bool> stop_requested{false};

void signal_handler(int) {
    stop_requested.store(true);
}

void print_usage() {
    std::cerr
        << "MiniKV - a consise distributed key/value database\n\n"
        << "Server:\n"
        << "  minikv server --id n1 --nodes "
           "n1@127.0.0.1:7001,n2@127.0.0.1:7002,n3@127.0.0.1:7003 "
           "--data ./data/n1\n\n"
        << "Client:\n"
        << "  minikv client --addr 127.0.0.1:7001 put <key> <value>\n"
        << "  minikv client --addr 127.0.0.1:7001 get <key>\n"
        << "  minikv client --addr 127.0.0.1:7001 get-local <key>\n"
        << "  minikv client --addr 127.0.0.1:7001 get-linearizable <key>\n"
        << "  minikv client --addr 127.0.0.1:7001 del <key>\n"
        << "  minikv client --addr 127.0.0.1:7001 status\n";
}

std::optional<std::string> option_value(const std::vector<std::string>& arguments,
                                        const std::string& option) {
    const auto found = std::find(arguments.begin(), arguments.end(), option);
    if (found == arguments.end() || std::next(found) == arguments.end()) {
        return std::nullopt;
    }
    return *std::next(found);
}

std::vector<minikv::Endpoint> parse_nodes(const std::string& value) {
    std::vector<minikv::Endpoint> nodes;
    std::unordered_set<std::string> identifiers;
    for (const auto& item : minikv::split(value, ',')) {
        const auto endpoint = minikv::parse_endpoint(item);
        if (!endpoint.has_value()) {
            throw std::invalid_argument("invalid node endpoint: " + item);
        }
        if (!identifiers.insert(endpoint->id).second) {
            throw std::invalid_argument("duplicate node id: " + endpoint->id);
        }
        nodes.push_back(*endpoint);
    }
    if (nodes.empty()) {
        throw std::invalid_argument("node list cannot be empty");
    }
    return nodes;
}

int run_server(const std::vector<std::string>& arguments) { // 启动服务器程序
    // 解析、校验用户输入的命令
    const auto id = option_value(arguments, "--id");
    const auto nodes_value = option_value(arguments, "--nodes");
    const auto data = option_value(arguments, "--data");
    if (!id.has_value() || !nodes_value.has_value() || !data.has_value()) {
        print_usage();
        return 2;
    }

    const auto nodes = parse_nodes(*nodes_value);
    const auto self = std::find_if(nodes.begin(), nodes.end(),
                                   [&id](const minikv::Endpoint& endpoint) {
                                       return endpoint.id == *id;
                                   });
    if (self == nodes.end()) {
        throw std::invalid_argument("--id does not exist in --nodes");
    }

    minikv::NodeConfig config;
    config.self = *self;
    config.data_directory = *data;
    for (const auto& endpoint : nodes) {
        if (endpoint.id != *id) {
            config.peers.push_back(endpoint);
        }
    }

    // 构造Raft节点，进行读文件、将日志放入内存的对象中、恢复状态机状态等操作
    minikv::RaftNode node(std::move(config));
    std::signal(SIGINT, signal_handler); // 捕获CtrlC信号，收到时将stop_requested设为true
    std::signal(SIGTERM, signal_handler);
    node.start(); // 启动节点
    while (!stop_requested.load()) { // 未收到CtrlC信号，主线程就一直循环等待
        std::this_thread::sleep_for(std::chrono::milliseconds(100));
    }
    node.stop(); // 收到停止信号时关闭节点
    return 0;
}

std::string lowercase(std::string value) {
    std::transform(value.begin(), value.end(), value.begin(),
                   [](unsigned char character) { return static_cast<char>(std::tolower(character)); });
    return value;
}

std::string make_client_request(const std::vector<std::string>& arguments,
                                std::size_t command_index) {
    const std::string command = lowercase(arguments[command_index]);
    if (command == "status" && command_index + 1 == arguments.size()) {
        return "STATUS";
    }
    if (command == "get" && command_index + 2 == arguments.size()) {
        return "GET\t" + minikv::hex_encode(arguments[command_index + 1]);
    }
    if (command == "get-local" && command_index + 2 == arguments.size()) {
        return "GET_LOCAL\t" + minikv::hex_encode(arguments[command_index + 1]);
    }
    if ((command == "get-linearizable" || command == "get-strong") &&
        command_index + 2 == arguments.size()) {
        return "GET_LINEARIZABLE\t" + minikv::hex_encode(arguments[command_index + 1]);
    }
    if (command == "del" && command_index + 2 == arguments.size()) {
        return "DEL\t" + minikv::hex_encode(arguments[command_index + 1]);
    }
    if (command == "put" && command_index + 3 == arguments.size()) {
        return "PUT\t" + minikv::hex_encode(arguments[command_index + 1]) + "\t" +
               minikv::hex_encode(arguments[command_index + 2]);
    }
    throw std::invalid_argument("invalid client command or argument count");
}

int print_client_response(const std::string& response) {
    const auto fields = minikv::split(response, '\t');
    if (fields.size() == 2 && fields[0] == "VALUE") {
        const auto value = minikv::hex_decode(fields[1]);
        if (!value.has_value()) {
            std::cerr << "server returned invalid value encoding\n";
            return 1;
        }
        std::cout << *value << '\n';
        return 0;
    }
    if (fields.size() == 3 && fields[0] == "ERR" && fields[1] == "bad_request") {
        const auto message = minikv::hex_decode(fields[2]);
        std::cerr << "ERR bad_request";
        if (message.has_value()) {
            std::cerr << ": " << *message;
        }
        std::cerr << '\n';
        return 1;
    }
    std::cout << response << '\n';
    return response.rfind("ERR", 0) == 0 ? 1 : 0;
}

int run_client(const std::vector<std::string>& arguments) {
    const auto address_value = option_value(arguments, "--addr");
    if (!address_value.has_value()) {
        print_usage();
        return 2;
    }
    const auto address_option =
        std::find(arguments.begin(), arguments.end(), std::string("--addr"));
    const std::size_t command_index =
        static_cast<std::size_t>(std::distance(arguments.begin(), address_option)) + 2;
    if (command_index >= arguments.size()) {
        print_usage();
        return 2;
    }

    auto target = minikv::parse_address(*address_value);
    if (!target.has_value()) {
        throw std::invalid_argument("invalid --addr value");
    }
    const std::string request = make_client_request(arguments, command_index);

    for (int attempt = 0; attempt < 4; ++attempt) {
        std::string error;
        const auto response =
            minikv::tcp_request(target->host, target->port, request, 4000, &error);
        if (!response.has_value()) {
            std::cerr << "request to " << minikv::endpoint_address(*target)
                      << " failed: " << error << '\n';
            return 1;
        }
        const auto fields = minikv::split(*response, '\t');
        if (fields.size() == 2 && fields[0] == "REDIRECT") {
            target = minikv::parse_address(fields[1]);
            if (!target.has_value()) {
                std::cerr << "server returned invalid redirect\n";
                return 1;
            }
            continue;
        }
        return print_client_response(*response);
    }
    std::cerr << "too many redirects\n";
    return 1;
}

}  // namespace

int main(int argc, char** argv) {
    try {
        if (argc < 2) {
            print_usage();
            return 2;
        }
        const std::vector<std::string> arguments(argv + 1, argv + argc);
        if (arguments[0] == "server") {
            return run_server(arguments);
        }
        if (arguments[0] == "client") {
            return run_client(arguments);
        }
        print_usage();
        return 2;
    } catch (const std::exception& error) {
        std::cerr << "fatal: " << error.what() << '\n';
        return 1;
    }
}
