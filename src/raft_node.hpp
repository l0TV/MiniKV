#pragma once

#include "common.hpp"
#include "network.hpp"
#include "storage.hpp"

#include <atomic>
#include <chrono>
#include <cstdint>
#include <mutex>
#include <optional>
#include <random>
#include <string>
#include <thread>
#include <unordered_map>
#include <vector>

namespace minikv {

struct NodeConfig {
    Endpoint self;
    std::vector<Endpoint> peers;
    std::string data_directory;
    int election_min_ms{450};
    int election_max_ms{850};
    int heartbeat_ms{120};
    int rpc_timeout_ms{250};
};

class RaftNode {
public:
    explicit RaftNode(NodeConfig config);
    ~RaftNode();

    RaftNode(const RaftNode&) = delete;
    RaftNode& operator=(const RaftNode&) = delete;

    void start();
    void stop();
    std::string status() const;

private:
    enum class Role { Follower, Candidate, Leader };

    struct PeerProgress {
        std::uint64_t next_index{1}; // leader给这个node发同步log请求时，从这个index的log开始发
        std::uint64_t match_index{}; // leader已知这个node在这个index及此前的log都已匹配leader自己
    };

    std::string handle_request(const std::string& request);
    std::string handle_client(const std::vector<std::string>& fields);
    std::string handle_request_vote(const std::vector<std::string>& fields);
    std::string handle_append_entries(const std::vector<std::string>& fields);
    std::string handle_read_index(const std::vector<std::string>& fields);

    void control_loop();
    void start_election();
    void become_leader_locked();
    void become_follower_locked(std::uint64_t term, const std::string& leader_id);
    void reset_election_deadline_locked();
    void apply_committed_locked();
    void update_commit_index_locked();
    void persist_meta_locked();

    int majority() const;
    bool replicate_peer(const Endpoint& peer);
    int replicate_round();
    // ReadIndex：在当前任期向多数派确认 Leader 身份，再读取已应用状态机。
    bool read_index(std::uint64_t& term, std::uint64_t& index);
    std::optional<Endpoint> endpoint_for_id(const std::string& id) const;
    std::string redirect_or_no_leader_locked() const;
    std::string client_get_local(const std::string& key);
    std::string client_get_linearizable(const std::string& key);
    std::string client_write(const std::string& operation, const std::string& key,
                             const std::string& value);
    static std::string role_name(Role role);

    NodeConfig config_;
    mutable std::mutex mutex_;
    std::mutex write_mutex_;
    std::mutex replication_mutex_;
    RaftStorage storage_;
    TcpServer server_;

    Role role_{Role::Follower};
    std::uint64_t current_term_{};
    std::string voted_for_;
    std::string leader_id_;
    std::vector<LogEntry> log_;
    std::uint64_t commit_index_{};
    std::uint64_t last_applied_{};
    std::unordered_map<std::string, std::string> state_machine_;
    std::unordered_map<std::string, PeerProgress> progress_;

    std::chrono::steady_clock::time_point election_deadline_;
    std::chrono::steady_clock::time_point last_heartbeat_;
    std::mt19937 random_;
    std::atomic<std::uint64_t> read_request_sequence_{0};
    std::atomic<bool> running_{false};
    std::thread control_thread_;
};

}  // namespace minikv
