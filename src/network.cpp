#include "network.hpp"

#include <arpa/inet.h>
#include <algorithm>
#include <atomic>
#include <cerrno>
#include <condition_variable>
#include <cstring>
#include <deque>
#include <fcntl.h>
#include <memory>
#include <mutex>
#include <netdb.h>
#include <netinet/tcp.h>
#include <poll.h>
#include <stdexcept>
#include <sys/epoll.h>
#include <sys/eventfd.h>
#include <sys/socket.h>
#include <sys/time.h>
#include <thread>
#include <unistd.h>
#include <unordered_map>
#include <utility>
#include <vector>

namespace minikv {
namespace {

constexpr std::size_t kMaxLineSize = 1024U * 1024U;
constexpr std::size_t kMaxBufferedInput = 4U * kMaxLineSize;
constexpr std::size_t kReadBufferSize = 8192U;
constexpr std::size_t kMaxQueuedTasks = 4096U;
constexpr int kListenBacklog = 512;
constexpr int kMaxEpollEvents = 64;

void close_fd(int fd) {
    if (fd >= 0) {
        ::close(fd);
    }
}

bool set_nonblocking(int fd) {
    const int flags = ::fcntl(fd, F_GETFL, 0);
    return flags >= 0 && ::fcntl(fd, F_SETFL, flags | O_NONBLOCK) == 0;
}

void configure_connected_socket(int fd) {
    const int enabled = 1;
    (void)::setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &enabled, sizeof(enabled));
    (void)::setsockopt(fd, SOL_SOCKET, SO_KEEPALIVE, &enabled, sizeof(enabled));
}

bool send_all(int fd, const std::string& value) {
    std::size_t offset = 0;
    while (offset < value.size()) {
        const ssize_t sent = ::send(fd, value.data() + offset, value.size() - offset, MSG_NOSIGNAL);
        if (sent > 0) {
            offset += static_cast<std::size_t>(sent);
            continue;
        }
        if (sent < 0 && errno == EINTR) {
            continue;
        }
        return false;
    }
    return true;
}

std::optional<std::string> read_line(int fd) {
    std::string result;
    result.reserve(256);
    char buffer[kReadBufferSize];

    while (result.size() <= kMaxLineSize) {
        const ssize_t received = ::recv(fd, buffer, sizeof(buffer), 0);
        if (received < 0 && errno == EINTR) {
            continue;
        }
        if (received <= 0) {
            return std::nullopt;
        }

        const auto length = static_cast<std::size_t>(received);
        const void* newline_pointer = std::memchr(buffer, '\n', length);
        const std::size_t fragment_length =
            newline_pointer == nullptr
                ? length
                : static_cast<std::size_t>(static_cast<const char*>(newline_pointer) - buffer);
        if (result.size() + fragment_length > kMaxLineSize) {
            return std::nullopt;
        }
        result.append(buffer, fragment_length);
        if (newline_pointer != nullptr) {
            if (!result.empty() && result.back() == '\r') {
                result.pop_back();
            }
            return result;
        }
    }
    return std::nullopt;
}

void set_socket_timeout(int fd, int timeout_ms) {
    const timeval timeout{timeout_ms / 1000, (timeout_ms % 1000) * 1000};
    (void)::setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &timeout, sizeof(timeout));
    (void)::setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &timeout, sizeof(timeout));
}

int connect_with_timeout(const addrinfo* address, int timeout_ms) {
    const int fd = ::socket(address->ai_family, address->ai_socktype, address->ai_protocol);
    if (fd < 0) {
        return -1;
    }

    const int previous_flags = ::fcntl(fd, F_GETFL, 0);
    if (previous_flags < 0 || ::fcntl(fd, F_SETFL, previous_flags | O_NONBLOCK) < 0) {
        close_fd(fd);
        return -1;
    }

    const int connect_result = ::connect(fd, address->ai_addr, address->ai_addrlen);
    if (connect_result < 0 && errno != EINPROGRESS) {
        close_fd(fd);
        return -1;
    }
    if (connect_result < 0) {
        pollfd descriptor{fd, POLLOUT, 0};
        if (::poll(&descriptor, 1, timeout_ms) <= 0) {
            close_fd(fd);
            return -1;
        }
        int socket_error = 0;
        socklen_t length = sizeof(socket_error);
        if (::getsockopt(fd, SOL_SOCKET, SO_ERROR, &socket_error, &length) < 0 ||
            socket_error != 0) {
            close_fd(fd);
            return -1;
        }
    }

    if (::fcntl(fd, F_SETFL, previous_flags) < 0) {
        close_fd(fd);
        return -1;
    }
    configure_connected_socket(fd);
    set_socket_timeout(fd, timeout_ms);
    return fd;
}

int connect_to(const std::string& host, std::uint16_t port, int timeout_ms) {
    addrinfo hints{};
    hints.ai_family = AF_UNSPEC;
    hints.ai_socktype = SOCK_STREAM;
    addrinfo* addresses = nullptr;
    const std::string port_string = std::to_string(port);
    const int lookup = ::getaddrinfo(host.c_str(), port_string.c_str(), &hints, &addresses);
    if (lookup != 0) {
        return -1;
    }

    int fd = -1;
    for (addrinfo* address = addresses; address != nullptr; address = address->ai_next) {
        fd = connect_with_timeout(address, timeout_ms);
        if (fd >= 0) {
            break;
        }
    }
    ::freeaddrinfo(addresses);
    return fd;
}

int create_listener(const std::string& host, std::uint16_t port) {
    addrinfo hints{};
    hints.ai_family = AF_UNSPEC;
    hints.ai_socktype = SOCK_STREAM;
    hints.ai_flags = AI_PASSIVE;
    addrinfo* addresses = nullptr;
    const std::string port_string = std::to_string(port);
    const int lookup = ::getaddrinfo(host.empty() ? nullptr : host.c_str(), port_string.c_str(),
                                     &hints, &addresses);
    if (lookup != 0) {
        throw std::runtime_error("getaddrinfo failed: " + std::string(::gai_strerror(lookup)));
    }

    int listener = -1;
    for (addrinfo* address = addresses; address != nullptr; address = address->ai_next) {
        const int fd = ::socket(address->ai_family, address->ai_socktype, address->ai_protocol);
        if (fd < 0) {
            continue;
        }
        const int reuse = 1;
        (void)::setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &reuse, sizeof(reuse));
        if (set_nonblocking(fd) && ::bind(fd, address->ai_addr, address->ai_addrlen) == 0 &&
            ::listen(fd, kListenBacklog) == 0) {
            listener = fd;
            break;
        }
        close_fd(fd);
    }
    ::freeaddrinfo(addresses);
    if (listener < 0) {
        throw std::runtime_error("cannot bind TCP listener on " + host + ":" + port_string);
    }
    return listener;
}

std::string connection_key(const std::string& host, std::uint16_t port) {
    return host + "\n" + std::to_string(port);
}

struct ThreadConnections {
    ~ThreadConnections() {
        for (const auto& [key, fd] : connections) {
            (void)key;
            close_fd(fd);
        }
    }

    std::unordered_map<std::string, int> connections;
};

thread_local ThreadConnections thread_connections;

}  // namespace

struct TcpServer::Impl {
    struct Connection {
        std::uint64_t id{};
        std::string input;
        std::string output;
        std::size_t output_offset{};
        bool busy{false};
        bool close_after_write{false};
    };

    struct Task {
        int fd{-1};
        std::uint64_t connection_id{};
        std::string request;
    };

    struct Completion {
        int fd{-1};
        std::uint64_t connection_id{};
        std::string response;
    };

    ~Impl() { stop(); }

    void start(const std::string& host, std::uint16_t port, TcpServer::Handler new_handler) {
        if (running.exchange(true)) {
            throw std::runtime_error("TCP server is already running");
        }

        handler = std::move(new_handler);
        try {
            listener_fd = create_listener(host, port);
            epoll_fd = ::epoll_create1(EPOLL_CLOEXEC);
            wake_fd = ::eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC);
            if (epoll_fd < 0 || wake_fd < 0) {
                throw std::runtime_error("cannot create epoll/eventfd");
            }

            add_epoll_fd(listener_fd, EPOLLIN);
            add_epoll_fd(wake_fd, EPOLLIN);

            {
                std::lock_guard<std::mutex> lock(tasks_mutex);
                workers_stopping = false;
                tasks.clear();
            }
            {
                std::lock_guard<std::mutex> lock(completions_mutex);
                completions.clear();
            }

            const unsigned int detected = std::thread::hardware_concurrency();
            const unsigned int worker_count =
                detected == 0U ? 4U : std::clamp(detected, 2U, 8U);
            workers.reserve(worker_count);
            for (unsigned int index = 0; index < worker_count; ++index) {
                workers.emplace_back(&Impl::worker_loop, this);
            }
            io_thread = std::thread(&Impl::io_loop, this);
        } catch (...) {
            running.store(false);
            stop_workers();
            close_runtime_fds();
            throw;
        }
    }

    void stop() {
        if (!running.exchange(false)) {
            return;
        }
        wake_io_thread();
        if (io_thread.joinable()) {
            io_thread.join();
        }
        stop_workers();
        close_runtime_fds();
        handler = {};
    }

    void add_epoll_fd(int fd, std::uint32_t events) const {
        epoll_event event{};
        event.events = events;
        event.data.fd = fd;
        if (::epoll_ctl(epoll_fd, EPOLL_CTL_ADD, fd, &event) < 0) {
            throw std::runtime_error("epoll_ctl add failed: " +
                                     std::string(std::strerror(errno)));
        }
    }

    bool modify_connection(int fd) {
        const auto found = connections.find(fd);
        if (found == connections.end()) {
            return false;
        }
        std::uint32_t events = EPOLLRDHUP;
        if (!found->second.close_after_write) {
            events |= EPOLLIN;
        }
        if (!found->second.output.empty()) {
            events |= EPOLLOUT;
        }
        epoll_event event{};
        event.events = events;
        event.data.fd = fd;
        if (::epoll_ctl(epoll_fd, EPOLL_CTL_MOD, fd, &event) < 0) {
            close_connection(fd);
            return false;
        }
        return true;
    }

    void close_connection(int fd) {
        const auto found = connections.find(fd);
        if (found == connections.end()) {
            return;
        }
        (void)::epoll_ctl(epoll_fd, EPOLL_CTL_DEL, fd, nullptr);
        close_fd(fd);
        connections.erase(found);
    }

    void accept_connections() {
        while (running.load()) {
            const int client = ::accept4(listener_fd, nullptr, nullptr, SOCK_NONBLOCK | SOCK_CLOEXEC);
            if (client < 0) {
                if (errno == EINTR) {
                    continue;
                }
                if (errno == EAGAIN || errno == EWOULDBLOCK) {
                    return;
                }
                return;
            }

            configure_connected_socket(client);
            epoll_event event{};
            event.events = EPOLLIN | EPOLLRDHUP;
            event.data.fd = client;
            if (::epoll_ctl(epoll_fd, EPOLL_CTL_ADD, client, &event) < 0) {
                close_fd(client);
                continue;
            }
            connections.emplace(client, Connection{next_connection_id++, "", "", 0, false,
                                                   false});
        }
    }

    bool dispatch_request(int fd) {
        auto found = connections.find(fd);
        if (found == connections.end()) {
            return false;
        }
        Connection& connection = found->second;
        if (connection.busy || !connection.output.empty()) {
            return true;
        }

        const std::size_t newline = connection.input.find('\n');
        if (newline == std::string::npos) {
            return true;
        }
        std::string request = connection.input.substr(0, newline);
        connection.input.erase(0, newline + 1);
        if (!request.empty() && request.back() == '\r') {
            request.pop_back();
        }

        {
            std::lock_guard<std::mutex> lock(tasks_mutex);
            if (tasks.size() >= kMaxQueuedTasks) {
                connection.output = "ERR\tserver_busy\n";
                connection.output_offset = 0;
                return modify_connection(fd);
            }
            tasks.push_back(Task{fd, connection.id, std::move(request)});
            connection.busy = true;
        }
        tasks_ready.notify_one();
        return true;
    }

    bool read_from_connection(int fd) {
        auto found = connections.find(fd);
        if (found == connections.end()) {
            return false;
        }
        char buffer[kReadBufferSize];
        bool peer_closed = false;
        while (true) {
            const ssize_t received = ::recv(fd, buffer, sizeof(buffer), 0);
            if (received > 0) {
                found->second.input.append(buffer, static_cast<std::size_t>(received));
                if (found->second.input.size() > kMaxBufferedInput ||
                    (found->second.input.size() > kMaxLineSize &&
                     found->second.input.find('\n') == std::string::npos)) {
                    close_connection(fd);
                    return false;
                }
                continue;
            }
            if (received == 0) {
                peer_closed = true;
                break;
            }
            if (errno == EINTR) {
                continue;
            }
            if (errno == EAGAIN || errno == EWOULDBLOCK) {
                break;
            }
            close_connection(fd);
            return false;
        }

        if (!dispatch_request(fd)) {
            return false;
        }
        found = connections.find(fd);
        if (found == connections.end()) {
            return false;
        }
        if (peer_closed) {
            found->second.close_after_write = true;
            if (!found->second.busy && found->second.output.empty()) {
                close_connection(fd);
                return false;
            }
            return modify_connection(fd);
        }
        return true;
    }

    bool write_to_connection(int fd) {
        auto found = connections.find(fd);
        if (found == connections.end()) {
            return false;
        }
        Connection& connection = found->second;
        while (connection.output_offset < connection.output.size()) {
            const char* data = connection.output.data() + connection.output_offset;
            const std::size_t remaining = connection.output.size() - connection.output_offset;
            const ssize_t sent = ::send(fd, data, remaining, MSG_NOSIGNAL);
            if (sent > 0) {
                connection.output_offset += static_cast<std::size_t>(sent);
                continue;
            }
            if (sent < 0 && errno == EINTR) {
                continue;
            }
            if (sent < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) {
                return modify_connection(fd);
            }
            close_connection(fd);
            return false;
        }

        connection.output.clear();
        connection.output_offset = 0;
        if (connection.close_after_write) {
            close_connection(fd);
            return false;
        }
        if (!dispatch_request(fd)) {
            return false;
        }
        return modify_connection(fd);
    }

    void handle_connection_event(int fd, std::uint32_t events) {
        if ((events & EPOLLIN) != 0U && !read_from_connection(fd)) {
            return;
        }
        if ((events & EPOLLOUT) != 0U && !write_to_connection(fd)) {
            return;
        }
        if ((events & (EPOLLERR | EPOLLHUP)) != 0U) {
            close_connection(fd);
            return;
        }
        if ((events & EPOLLRDHUP) != 0U) {
            auto found = connections.find(fd);
            if (found == connections.end()) {
                return;
            }
            found->second.close_after_write = true;
            if (!found->second.busy && found->second.output.empty()) {
                close_connection(fd);
            } else {
                (void)modify_connection(fd);
            }
        }
    }

    void drain_wake_fd() const {
        std::uint64_t value = 0;
        while (::read(wake_fd, &value, sizeof(value)) < 0 && errno == EINTR) {
        }
    }

    void apply_completions() {
        std::deque<Completion> ready;
        {
            std::lock_guard<std::mutex> lock(completions_mutex);
            ready.swap(completions);
        }
        for (auto& completion : ready) {
            auto found = connections.find(completion.fd);
            if (found == connections.end() || found->second.id != completion.connection_id) {
                continue;
            }
            Connection& connection = found->second;
            connection.busy = false;
            connection.output = std::move(completion.response);
            connection.output.push_back('\n');
            connection.output_offset = 0;
            (void)modify_connection(completion.fd);
        }
    }

    void io_loop() {
        std::vector<epoll_event> events(kMaxEpollEvents);
        while (running.load()) {
            const int count = ::epoll_wait(epoll_fd, events.data(), kMaxEpollEvents, -1);
            if (count < 0) {
                if (errno == EINTR) {
                    continue;
                }
                break;
            }
            for (int index = 0; index < count; ++index) {
                const int fd = events[static_cast<std::size_t>(index)].data.fd;
                if (fd == listener_fd) {
                    accept_connections();
                } else if (fd == wake_fd) {
                    drain_wake_fd();
                    apply_completions();
                } else {
                    handle_connection_event(fd,
                                            events[static_cast<std::size_t>(index)].events);
                }
            }
        }

        for (auto& [fd, connection] : connections) {
            (void)connection;
            close_fd(fd);
        }
        connections.clear();
    }

    void worker_loop() {
        while (true) {
            Task task;
            {
                std::unique_lock<std::mutex> lock(tasks_mutex);
                tasks_ready.wait(lock, [this] { return workers_stopping || !tasks.empty(); });
                if (workers_stopping) {
                    return;
                }
                task = std::move(tasks.front());
                tasks.pop_front();
            }

            std::string response;
            try {
                response = handler(task.request);
            } catch (const std::exception&) {
                response = "ERR\tinternal_error";
            } catch (...) {
                response = "ERR\tinternal_error";
            }

            if (!running.load()) {
                continue;
            }
            {
                std::lock_guard<std::mutex> lock(completions_mutex);
                completions.push_back(
                    Completion{task.fd, task.connection_id, std::move(response)});
            }
            wake_io_thread();
        }
    }

    void wake_io_thread() const {
        if (wake_fd < 0) {
            return;
        }
        const std::uint64_t value = 1;
        const ssize_t written = ::write(wake_fd, &value, sizeof(value));
        (void)written;
    }

    void stop_workers() {
        {
            std::lock_guard<std::mutex> lock(tasks_mutex);
            workers_stopping = true;
            tasks.clear();
        }
        tasks_ready.notify_all();
        for (auto& worker : workers) {
            if (worker.joinable()) {
                worker.join();
            }
        }
        workers.clear();
    }

    void close_runtime_fds() {
        close_fd(listener_fd);
        close_fd(wake_fd);
        close_fd(epoll_fd);
        listener_fd = -1;
        wake_fd = -1;
        epoll_fd = -1;
    }

    TcpServer::Handler handler;
    std::atomic<bool> running{false};
    int listener_fd{-1};
    int epoll_fd{-1};
    int wake_fd{-1};
    std::thread io_thread;
    std::vector<std::thread> workers;

    std::unordered_map<int, Connection> connections;
    std::uint64_t next_connection_id{1};

    std::mutex tasks_mutex;
    std::condition_variable tasks_ready;
    std::deque<Task> tasks;
    bool workers_stopping{false};

    std::mutex completions_mutex;
    std::deque<Completion> completions;
};

TcpServer::TcpServer() : impl_(std::make_unique<Impl>()) {}

TcpServer::~TcpServer() {
    stop();
}

void TcpServer::start(const std::string& host, std::uint16_t port, Handler handler) {
    impl_->start(host, port, std::move(handler));
}

void TcpServer::stop() {
    impl_->stop();
}

std::optional<std::string> tcp_request(const std::string& host, std::uint16_t port,
                                       const std::string& request, int timeout_ms,
                                       std::string* error_message) {
    const std::string key = connection_key(host, port);
    auto found = thread_connections.connections.find(key);
    if (found == thread_connections.connections.end()) {
        const int connected = connect_to(host, port, timeout_ms);
        if (connected < 0) {
            if (error_message != nullptr) {
                *error_message = "connection failed";
            }
            return std::nullopt;
        }
        found = thread_connections.connections.emplace(key, connected).first;
    }

    const int fd = found->second;
    set_socket_timeout(fd, timeout_ms);
    if (!send_all(fd, request + "\n")) {
        close_fd(fd);
        thread_connections.connections.erase(found);
        if (error_message != nullptr) {
            *error_message = "send failed; persistent connection discarded";
        }
        return std::nullopt;
    }

    const auto response = read_line(fd);
    if (!response.has_value()) {
        close_fd(fd);
        thread_connections.connections.erase(found);
        if (error_message != nullptr) {
            *error_message = "response timed out or connection closed";
        }
        return std::nullopt;
    }
    return response;
}

}  // namespace minikv
