#pragma once

#include <cstdint>
#include <functional>
#include <memory>
#include <optional>
#include <string>

namespace minikv {

class TcpServer {
public:
    using Handler = std::function<std::string(const std::string&)>;

    TcpServer();
    ~TcpServer();
    TcpServer(const TcpServer&) = delete;
    TcpServer& operator=(const TcpServer&) = delete;

    void start(const std::string& host, std::uint16_t port, Handler handler);
    void stop();

private:
    struct Impl;
    std::unique_ptr<Impl> impl_;
};

// Each calling thread keeps one persistent connection per endpoint. A broken
// connection is discarded and will be re-established by the next request.
std::optional<std::string> tcp_request(const std::string& host, std::uint16_t port,
                                       const std::string& request, int timeout_ms,
                                       std::string* error_message = nullptr);

}  // namespace minikv
