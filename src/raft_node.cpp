#include "raft_node.hpp"

#include <algorithm>
#include <charconv>
#include <chrono>
#include <functional>
#include <iostream>
#include <sstream>
#include <stdexcept>
#include <utility>

namespace minikv {
namespace {

constexpr std::size_t kAppendBatchSize = 32; // leader向follower发送的同步日志请求中，最多能包含的日志数

std::optional<std::uint64_t> parse_u64(const std::string& value) { // str -> uint64_t
    std::uint64_t parsed = 0;
    const auto [pointer, error] =
        std::from_chars(value.data(), value.data() + value.size(), parsed);
    if (error != std::errc{} || pointer != value.data() + value.size()) {
        return std::nullopt;
    }
    return parsed;
}

bool same_entry(const LogEntry& left, const LogEntry& right) { // 检测两个日志项是否完全相同
    return left.term == right.term && left.operation == right.operation && left.key == right.key &&
           left.value == right.value;
}

}  // namespace

RaftNode::RaftNode(NodeConfig config)
    : config_(std::move(config)),
      storage_(config_.data_directory),
      random_(std::random_device{}() ^
              static_cast<unsigned int>(std::hash<std::string>{}(config_.self.id))) {
    if (config_.self.id.empty() || config_.self.host.empty() || config_.self.port == 0) {
        throw std::invalid_argument("self endpoint is incomplete");
    }
    if (config_.election_min_ms <= config_.heartbeat_ms * 2 ||
        config_.election_max_ms <= config_.election_min_ms) {
        throw std::invalid_argument("election timeout must be greater than heartbeat interval");
    }

    const PersistedState state = storage_.load();
    current_term_ = state.current_term;
    voted_for_ = state.voted_for;
    commit_index_ = state.commit_index;
    log_.push_back(LogEntry{});  // Raft日志索引从1开始
    log_.insert(log_.end(), state.log.begin(), state.log.end());
    apply_committed_locked(); // 根据日志恢复状态机的状态
    reset_election_deadline_locked();
    last_heartbeat_ = std::chrono::steady_clock::now(); // tcp_client隐式地被默认构造函数构造了
}

RaftNode::~RaftNode() {
    stop();
}

void RaftNode::start() {
    if (running_.exchange(true)) {
        return;
    }
    try {
        server_.start(config_.self.host, config_.self.port,
                      [this](const std::string& request) { return handle_request(request); });
        control_thread_ = std::thread(&RaftNode::control_loop, this);
    } catch (...) {
        running_.store(false);
        server_.stop();
        throw;
    }
    std::cout << "node " << config_.self.id << " listening on "
              << endpoint_address(config_.self) << std::endl;
}

void RaftNode::stop() {
    if (!running_.exchange(false)) {
        return;
    }
    server_.stop();
    if (control_thread_.joinable()) {
        control_thread_.join();
    }
}

std::string RaftNode::role_name(Role role) {
    switch (role) {
        case Role::Follower:
            return "follower";
        case Role::Candidate:
            return "candidate";
        case Role::Leader:
            return "leader";
    }
    return "unknown";
}

std::string RaftNode::status() const {
    std::lock_guard<std::mutex> lock(mutex_);
    std::ostringstream output;
    output << "OK node=" << config_.self.id << " role=" << role_name(role_)
           << " term=" << current_term_ << " leader=" << (leader_id_.empty() ? "-" : leader_id_)
           << " log=" << (log_.size() - 1) << " commit=" << commit_index_
           << " applied=" << last_applied_ << " keys=" << state_machine_.size();
    return output.str();
}

std::string RaftNode::handle_request(const std::string& request) { // 交由不同的函数来处理各类请求
    try {
        const auto fields = split(request, '\t');
        if (fields.empty()) {
            return "ERR\tempty_request";
        }
        if (fields[0] == "PUT" || fields[0] == "GET" || fields[0] == "GET_LOCAL" ||
            fields[0] == "GET_LINEARIZABLE" || fields[0] == "DEL" || fields[0] == "STATUS") {
            return handle_client(fields);
        }
        if (fields[0] == "RV") {
            return handle_request_vote(fields);
        }
        if (fields[0] == "AE") {
            return handle_append_entries(fields);
        }
        if (fields[0] == "RI") {
            return handle_read_index(fields);
        }
        return "ERR\tunknown_command";
    } catch (const std::exception& error) {
        return "ERR\tbad_request\t" + hex_encode(error.what());
    }
}

std::string RaftNode::handle_client(const std::vector<std::string>& fields) {
    if (fields[0] == "STATUS") {
        return fields.size() == 1 ? status() : "ERR\tusage";
    }
    if (fields[0] == "GET" || fields[0] == "GET_LINEARIZABLE" || fields[0] == "GET_LOCAL") {
        if (fields.size() != 2) {
            return "ERR\tusage";
        }
        const auto key = hex_decode(fields[1]);
        if (!key.has_value()) {
            return "ERR\tinvalid_hex";
        }
        return fields[0] == "GET_LOCAL" ? client_get_local(*key)
                                         : client_get_linearizable(*key);
    }
    if (fields[0] == "PUT") {
        if (fields.size() != 3) {
            return "ERR\tusage";
        }
        const auto key = hex_decode(fields[1]);
        const auto value = hex_decode(fields[2]);
        if (!key.has_value() || !value.has_value()) {
            return "ERR\tinvalid_hex";
        }
        return client_write("PUT", *key, *value);
    }
    if (fields[0] == "DEL") {
        if (fields.size() != 2) {
            return "ERR\tusage";
        }
        const auto key = hex_decode(fields[1]);
        return key.has_value() ? client_write("DEL", *key, "") : "ERR\tinvalid_hex";
    }
    return "ERR\tunknown_command";
}

std::string RaftNode::handle_request_vote(const std::vector<std::string>& fields) {
    if (fields.size() != 5) {
        return "ERR\tusage";
    }
    const auto term = parse_u64(fields[1]);
    const auto candidate_last_index = parse_u64(fields[3]);
    const auto candidate_last_term = parse_u64(fields[4]);
    if (!term.has_value() || !candidate_last_index.has_value() ||
        !candidate_last_term.has_value()) {
        return "ERR\tinvalid_integer";
    }

    std::lock_guard<std::mutex> lock(mutex_);
    if (*term < current_term_) {
        return "RVR\t" + std::to_string(current_term_) + "\t0";
    }
    if (*term > current_term_) {
        become_follower_locked(*term, "");
    }

    const std::uint64_t local_last_index = static_cast<std::uint64_t>(log_.size() - 1);
    const std::uint64_t local_last_term = log_.back().term;
    const bool up_to_date = *candidate_last_term > local_last_term ||
                            (*candidate_last_term == local_last_term &&
                             *candidate_last_index >= local_last_index); // candidate的日志是否够新
    const bool can_vote = voted_for_.empty() || voted_for_ == fields[2]; // 是否已经投票给别人
    const bool granted = can_vote && up_to_date;
    if (granted) {
        voted_for_ = fields[2];
        leader_id_.clear();
        reset_election_deadline_locked();
        persist_meta_locked();
    }
    return "RVR\t" + std::to_string(current_term_) + "\t" + (granted ? "1" : "0");
}

std::string RaftNode::handle_append_entries(const std::vector<std::string>& fields) {
    if (fields.size() < 7) {
        return "ERR\tusage";
    }
    const auto term = parse_u64(fields[1]);
    const auto previous_index = parse_u64(fields[3]);
    const auto previous_term = parse_u64(fields[4]);
    const auto leader_commit = parse_u64(fields[5]);
    const auto entry_count = parse_u64(fields[6]);
    if (!term.has_value() || !previous_index.has_value() || !previous_term.has_value() ||
        !leader_commit.has_value() || !entry_count.has_value() ||
        *entry_count > kAppendBatchSize || fields.size() != 7 + 4 * *entry_count) {
        return "ERR\tinvalid_append_entries";
    }

    std::vector<LogEntry> incoming;
    incoming.reserve(static_cast<std::size_t>(*entry_count));
    for (std::uint64_t offset = 0; offset < *entry_count; ++offset) {
        const std::size_t base = 7 + static_cast<std::size_t>(offset) * 4;
        const auto entry_term = parse_u64(fields[base]);
        const auto key = hex_decode(fields[base + 2]);
        const auto value = hex_decode(fields[base + 3]);
        if (!entry_term.has_value() || !key.has_value() || !value.has_value() ||
            (fields[base + 1] != "PUT" && fields[base + 1] != "DEL" &&
             fields[base + 1] != "NOOP")) {
            return "ERR\tinvalid_log_entry";
        }
        incoming.push_back(LogEntry{*entry_term, fields[base + 1], *key, *value});
    }

    std::lock_guard<std::mutex> lock(mutex_);
    if (*term < current_term_) {
        return "AER\t" + std::to_string(current_term_) + "\t0\t" +
               std::to_string(log_.size() - 1);
    }
    if (*term > current_term_ || role_ != Role::Follower) { // leader或candidate收到大term的AE请求直接退位
        become_follower_locked(*term, fields[2]);
    } else {
        leader_id_ = fields[2];
        reset_election_deadline_locked();
    }

    if (*previous_index >= log_.size() || log_[static_cast<std::size_t>(*previous_index)].term !=
                                                   *previous_term) {
        return "AER\t" + std::to_string(current_term_) + "\t0\t" +
               std::to_string(log_.size() - 1);
    }

    bool changed = false;
    for (std::size_t offset = 0; offset < incoming.size(); ++offset) {
        const std::size_t index = static_cast<std::size_t>(*previous_index) + 1 + offset;
        if (index < log_.size() && !same_entry(log_[index], incoming[offset])) {
            if (index <= commit_index_) {
                return "AER\t" + std::to_string(current_term_) + "\t0\t" +
                       std::to_string(log_.size() - 1); // fatal error，数据完整性已遭破坏，正常情况下不应出现
            }
            log_.resize(index);
            changed = true;
        }
        if (index >= log_.size()) {
            log_.push_back(incoming[offset]);
            changed = true;
        }
    }
    if (changed) {
        storage_.rewrite(std::vector<LogEntry>(log_.begin() + 1, log_.end()));
    }

    const std::uint64_t new_commit =
        std::min(*leader_commit, static_cast<std::uint64_t>(log_.size() - 1));
    if (new_commit > commit_index_) {
        commit_index_ = new_commit;
        apply_committed_locked();
        persist_meta_locked();
    }
    const std::uint64_t matched = *previous_index + *entry_count;
    return "AER\t" + std::to_string(current_term_) + "\t1\t" + std::to_string(matched);
}

std::string RaftNode::handle_read_index(const std::vector<std::string>& fields) {
    if (fields.size() != 4) {
        return "ERR\tusage";
    }
    const auto requester_term = parse_u64(fields[3]);
    if (!requester_term.has_value()) {
        return "ERR\tinvalid_integer";
    }

    {
        std::lock_guard<std::mutex> lock(mutex_);
        if (*requester_term > current_term_) {
            become_follower_locked(*requester_term, "");
        }
        if (role_ != Role::Leader) {
            return "RIR\t" + fields[1] + "\t" + std::to_string(current_term_) +
                   "\t0\tnot_leader";
        }
    }

    std::uint64_t read_term = 0;
    std::uint64_t read_index_value = 0;
    if (!read_index(read_term, read_index_value)) {
        std::lock_guard<std::mutex> lock(mutex_);
        const std::string reason = role_ == Role::Leader ? "no_quorum" : "not_leader";
        return "RIR\t" + fields[1] + "\t" + std::to_string(current_term_) + "\t0\t" +
               reason;
    }
    {
        std::lock_guard<std::mutex> lock(mutex_);
        if (role_ != Role::Leader || current_term_ != read_term) {
            return "RIR\t" + fields[1] + "\t" + std::to_string(current_term_) +
                   "\t0\tnot_leader";
        }
    }
    return "RIR\t" + fields[1] + "\t" + std::to_string(read_term) + "\t1\t" +
           std::to_string(read_index_value);
}

void RaftNode::control_loop() { // 每隔20ms检查一下是否要发心跳信号或发起选举了
    using namespace std::chrono_literals;
    while (running_.load()) {
        bool start_vote = false;
        bool send_heartbeat = false;
        {
            std::lock_guard<std::mutex> lock(mutex_);
            const auto now = std::chrono::steady_clock::now();
            if (role_ == Role::Leader) {
                if (now - last_heartbeat_ >= std::chrono::milliseconds(config_.heartbeat_ms)) {
                    last_heartbeat_ = now;
                    send_heartbeat = true;
                }
            } else if (now >= election_deadline_) {
                start_vote = true;
            }
        }
        if (start_vote) {
            start_election();
        } else if (send_heartbeat) {
            (void)replicate_round();
        }
        std::this_thread::sleep_for(20ms);
    }
}

void RaftNode::start_election() {
    std::uint64_t election_term = 0;
    std::uint64_t last_index = 0;
    std::uint64_t last_term = 0;
    {   // 将自己的状态调成candidate
        std::lock_guard<std::mutex> lock(mutex_);
        if (role_ == Role::Leader) {
            return;
        }
        role_ = Role::Candidate;
        ++current_term_;
        election_term = current_term_;
        voted_for_ = config_.self.id;
        leader_id_.clear();
        last_index = static_cast<std::uint64_t>(log_.size() - 1);
        last_term = log_.back().term;
        reset_election_deadline_locked();
        persist_meta_locked();
    }

    int votes = 1;
    if (votes >= majority()) {
        std::lock_guard<std::mutex> lock(mutex_);
        if (role_ == Role::Candidate && current_term_ == election_term) {
            become_leader_locked();
        }
        return;
    }

    const std::string request = "RV\t" + std::to_string(election_term) + "\t" + config_.self.id +
                                "\t" + std::to_string(last_index) + "\t" +
                                std::to_string(last_term);
    for (const auto& peer : config_.peers) { // 向peers拉票
        const auto response =
            tcp_request(peer.host, peer.port, request, config_.rpc_timeout_ms, nullptr);
        if (!response.has_value()) {
            continue;
        }
        const auto fields = split(*response, '\t');
        if (fields.size() != 3 || fields[0] != "RVR") {
            continue;
        }
        const auto response_term = parse_u64(fields[1]);
        if (!response_term.has_value()) {
            continue;
        }

        std::lock_guard<std::mutex> lock(mutex_);
        if (*response_term > current_term_) {
            become_follower_locked(*response_term, ""); // 检测到大terms退位
            return;
        }
        if (role_ != Role::Candidate || current_term_ != election_term) {
            return;
        }
        if (fields[2] == "1") {
            ++votes;
            if (votes >= majority()) {
                become_leader_locked(); // 多数票上位
                return;
            }
        }
    }
}

void RaftNode::become_leader_locked() {
    role_ = Role::Leader;
    leader_id_ = config_.self.id;
    const std::uint64_t first_new_index = static_cast<std::uint64_t>(log_.size());
    progress_.clear();
    for (const auto& peer : config_.peers) {
        progress_[peer.id] = PeerProgress{first_new_index, 0};
    }

    const LogEntry no_op{current_term_, "NOOP", "", ""};
    log_.push_back(no_op);
    storage_.append(no_op);
    last_heartbeat_ = std::chrono::steady_clock::now() -
                      std::chrono::milliseconds(config_.heartbeat_ms);
    std::cout << "node " << config_.self.id << " became leader for term " << current_term_
              << std::endl;
}

void RaftNode::become_follower_locked(std::uint64_t term, const std::string& leader_id) {
    const bool term_changed = term > current_term_;
    if (term_changed) {
        current_term_ = term;
        voted_for_.clear();
    }
    role_ = Role::Follower;
    leader_id_ = leader_id;
    reset_election_deadline_locked();
    if (term_changed) {
        persist_meta_locked();
    }
}

void RaftNode::reset_election_deadline_locked() { // 重设选举失效时间点
    std::uniform_int_distribution<int> timeout(config_.election_min_ms, config_.election_max_ms);
    election_deadline_ =
        std::chrono::steady_clock::now() + std::chrono::milliseconds(timeout(random_));
}

void RaftNode::apply_committed_locked() { // 将已提交但未应用至状态机的日志应用至状态机
    while (last_applied_ < commit_index_) {
        ++last_applied_;
        const auto& entry = log_[static_cast<std::size_t>(last_applied_)];
        if (entry.operation == "PUT") {
            state_machine_[entry.key] = entry.value;
        } else if (entry.operation == "DEL") {
            state_machine_.erase(entry.key);
        }
    }
}

void RaftNode::update_commit_index_locked() { // 将已被多数node同步的日志设为committed，并存至状态机
    const std::uint64_t last_index = static_cast<std::uint64_t>(log_.size() - 1);
    for (std::uint64_t candidate = last_index; candidate > commit_index_; --candidate) {
        if (log_[static_cast<std::size_t>(candidate)].term != current_term_) {
            continue;
        }
        int replicated = 1;
        for (const auto& [peer_id, progress] : progress_) {
            (void)peer_id;
            if (progress.match_index >= candidate) {
                ++replicated;
            }
        }
        if (replicated >= majority()) {
            commit_index_ = candidate;
            apply_committed_locked();
            persist_meta_locked();
            return;
        }
    }
}

void RaftNode::persist_meta_locked() {
    storage_.persist_meta(current_term_, voted_for_, commit_index_);
}

int RaftNode::majority() const {
    const int node_count = static_cast<int>(config_.peers.size()) + 1;
    return node_count / 2 + 1;
}

bool RaftNode::replicate_peer(const Endpoint& peer) { // 向一个 peer发送同步log请求
    std::string request;
    std::uint64_t request_term = 0;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        if (role_ != Role::Leader) {
            return false;
        }
        request_term = current_term_;
        auto& progress = progress_[peer.id];
        if (progress.next_index == 0 || progress.next_index > log_.size()) {
            progress.next_index = static_cast<std::uint64_t>(log_.size());
        }
        const std::uint64_t previous_index = progress.next_index - 1;
        const std::uint64_t previous_term = log_[static_cast<std::size_t>(previous_index)].term;
        const std::uint64_t available =
            static_cast<std::uint64_t>(log_.size()) - progress.next_index;
        const std::uint64_t count =
            std::min(available, static_cast<std::uint64_t>(kAppendBatchSize));

        std::ostringstream output;
        output << "AE\t" << current_term_ << '\t' << config_.self.id << '\t' << previous_index
               << '\t' << previous_term << '\t' << commit_index_ << '\t' << count;
        for (std::uint64_t offset = 0; offset < count; ++offset) {
            const auto& entry =
                log_[static_cast<std::size_t>(progress.next_index + offset)];
            output << '\t' << entry.term << '\t' << entry.operation << '\t'
                   << hex_encode(entry.key) << '\t' << hex_encode(entry.value);
        }
        request = output.str();
    }

    // 期望的response格式：AER  任期  是否赞同  follower最近一个日志的index（matchIndex）
    const auto response =
        tcp_request(peer.host, peer.port, request, config_.rpc_timeout_ms, nullptr);
    if (!response.has_value()) {
        return false;
    }
    const auto fields = split(*response, '\t');
    if (fields.size() != 4 || fields[0] != "AER") {
        return false;
    }
    const auto response_term = parse_u64(fields[1]);
    const auto match_index = parse_u64(fields[3]);
    if (!response_term.has_value() || !match_index.has_value()) {
        return false;
    }

    std::lock_guard<std::mutex> lock(mutex_);
    if (*response_term > current_term_) {
        become_follower_locked(*response_term, "");
        return false;
    }
    if (*response_term != request_term || role_ != Role::Leader || current_term_ != request_term) {
        return false;
    }
    auto& progress = progress_[peer.id];
    if (fields[2] == "1") {
        progress.match_index = std::max(progress.match_index, *match_index);
        progress.next_index = progress.match_index + 1;
        return true;
    }
    if (progress.next_index > 1) {
        --progress.next_index;
    }
    return false;
}

int RaftNode::replicate_round() { // 向所有 peers发送同步log请求，并将已被多数node同步的日志设为committed存至状态机
    std::lock_guard<std::mutex> replication_lock(replication_mutex_);
    {
        std::lock_guard<std::mutex> lock(mutex_);
        if (role_ != Role::Leader) {
            return 0;
        }
    }

    int acknowledgements = 1;
    for (const auto& peer : config_.peers) {
        if (replicate_peer(peer)) {
            ++acknowledgements;
        }
    }
    {
        std::lock_guard<std::mutex> lock(mutex_);
        if (role_ == Role::Leader) {
            update_commit_index_locked();
        }
    }
    return acknowledgements;
}

bool RaftNode::read_index(std::uint64_t& term, std::uint64_t& index) {
    using namespace std::chrono_literals;
    std::uint64_t read_term = 0;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        if (role_ != Role::Leader) {
            return false;
        }
        read_term = current_term_;
        term = read_term;
    }

    const auto deadline = std::chrono::steady_clock::now() + 2500ms;

    // Raft 的安全读前提：Leader 必须先提交至少一条本任期日志。这里对应
    // become_leader_locked() 追加的 NOOP；提交它也会间接提交之前任期的日志。
    while (std::chrono::steady_clock::now() < deadline) {
        {
            std::lock_guard<std::mutex> lock(mutex_);
            if (role_ != Role::Leader || current_term_ != read_term) {
                return false;
            }
            if (commit_index_ > 0 &&
                log_[static_cast<std::size_t>(commit_index_)].term == read_term) {
                index = commit_index_;
                break;
            }
        }
        (void)replicate_round();
        std::this_thread::sleep_for(1ms);
    }

    {
        std::lock_guard<std::mutex> lock(mutex_);
        if (role_ != Role::Leader || current_term_ != read_term || commit_index_ == 0 ||
            log_[static_cast<std::size_t>(commit_index_)].term != read_term) {
            return false;
        }
        // ReadIndex 是 quorum 确认之前观察到的 committed index。
        index = commit_index_;
    }

    // 带当前任期的 AppendEntries/heartbeat quorum 确认该节点仍然是 Leader。
    if (replicate_round() < majority()) {
        return false;
    }

    while (std::chrono::steady_clock::now() < deadline) {
        {
            std::lock_guard<std::mutex> lock(mutex_);
            if (role_ != Role::Leader || current_term_ != read_term) {
                return false;
            }
            if (last_applied_ >= index) {
                return true;
            }
        }
        std::this_thread::sleep_for(1ms);
    }
    return false;
}

std::optional<Endpoint> RaftNode::endpoint_for_id(const std::string& id) const { // 根据节点id找节点信息
    if (id == config_.self.id) {
        return config_.self;
    }
    const auto found = std::find_if(config_.peers.begin(), config_.peers.end(),
                                    [&id](const Endpoint& endpoint) { return endpoint.id == id; });
    return found == config_.peers.end() ? std::nullopt : std::optional<Endpoint>(*found);
}

std::string RaftNode::redirect_or_no_leader_locked() const {
    const auto leader = endpoint_for_id(leader_id_);
    return leader.has_value() ? "REDIRECT\t" + endpoint_address(*leader) : "ERR\tno_leader";
}

std::string RaftNode::client_get_local(const std::string& key) {
    // 非一致性读允许直接从任意节点的本地状态机读取，不要求 Leader 或 quorum。
    std::lock_guard<std::mutex> lock(mutex_);
    const auto found = state_machine_.find(key);
    return found == state_machine_.end() ? "NOT_FOUND" : "VALUE\t" + hex_encode(found->second);
}

std::string RaftNode::client_get_linearizable(const std::string& key) {
    bool serve_on_leader = false;
    std::uint64_t requester_term = 0;
    Endpoint leader;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        serve_on_leader = role_ == Role::Leader;
        requester_term = current_term_;
        if (!serve_on_leader) {
            const auto known_leader = endpoint_for_id(leader_id_);
            if (!known_leader.has_value()) {
                return "ERR\tno_leader";
            }
            leader = *known_leader;
        }
    }

    if (serve_on_leader) {
        std::uint64_t read_term = 0;
        std::uint64_t read_index_value = 0;
        if (!read_index(read_term, read_index_value)) {
            std::lock_guard<std::mutex> lock(mutex_);
            return role_ == Role::Leader ? "ERR\tno_quorum" : "ERR\tleadership_changed";
        }

        std::lock_guard<std::mutex> lock(mutex_);
        if (role_ != Role::Leader || current_term_ != read_term) {
            return "ERR\tleadership_changed";
        }
        if (last_applied_ < read_index_value) {
            return "ERR\tnot_applied";
        }
        const auto found = state_machine_.find(key);
        return found == state_machine_.end() ? "NOT_FOUND"
                                              : "VALUE\t" + hex_encode(found->second);
    }

    const std::uint64_t sequence = read_request_sequence_.fetch_add(1) + 1;
    const std::string request_id = config_.self.id + "-" + std::to_string(sequence);
    const std::string request = "RI\t" + request_id + "\t" + config_.self.id + "\t" +
                                std::to_string(requester_term);
    const auto response = tcp_request(leader.host, leader.port, request, 3000, nullptr);
    if (!response.has_value()) {
        return "ERR\tleader_unreachable";
    }

    const auto fields = split(*response, '\t');
    if (fields.size() != 5 || fields[0] != "RIR" || fields[1] != request_id) {
        return "ERR\tinvalid_read_index_response";
    }
    const auto leader_term = parse_u64(fields[2]);
    if (!leader_term.has_value()) {
        return "ERR\tinvalid_read_index_response";
    }
    if (fields[3] != "1") {
        std::lock_guard<std::mutex> lock(mutex_);
        if (*leader_term > current_term_) {
            become_follower_locked(*leader_term, leader.id);
        }
        return fields[4] == "no_quorum" ? "ERR\tno_quorum" : "ERR\tno_leader";
    }
    const auto read_index_value = parse_u64(fields[4]);
    if (!read_index_value.has_value()) {
        return "ERR\tinvalid_read_index_response";
    }

    using namespace std::chrono_literals;
    const auto deadline = std::chrono::steady_clock::now() + 2500ms;
    while (std::chrono::steady_clock::now() < deadline) {
        {
            std::lock_guard<std::mutex> lock(mutex_);
            if (*leader_term > current_term_) {
                become_follower_locked(*leader_term, leader.id);
            }
            if (current_term_ != *leader_term || role_ != Role::Follower ||
                leader_id_ != leader.id) {
                return "ERR\tleadership_changed";
            }
            if (last_applied_ >= *read_index_value) {
                const auto found = state_machine_.find(key);
                return found == state_machine_.end() ? "NOT_FOUND"
                                                      : "VALUE\t" + hex_encode(found->second);
            }
        }
        std::this_thread::sleep_for(1ms);
    }
    return "ERR\tnot_caught_up";
}

std::string RaftNode::client_write(const std::string& operation, const std::string& key,
                                   const std::string& value) {
    using namespace std::chrono_literals;
    std::lock_guard<std::mutex> write_lock(write_mutex_);
    std::uint64_t target_index = 0;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        if (role_ != Role::Leader) {
            return redirect_or_no_leader_locked();
        }
        const LogEntry entry{current_term_, operation, key, value};
        log_.push_back(entry);
        storage_.append(entry);
        target_index = static_cast<std::uint64_t>(log_.size() - 1);
    }

    const auto deadline = std::chrono::steady_clock::now() + 2500ms;
    while (std::chrono::steady_clock::now() < deadline) { // 循环尝试获取多数票
        (void)replicate_round();
        {
            std::lock_guard<std::mutex> lock(mutex_);
            if (role_ != Role::Leader) {
                return "ERR\tleadership_changed";
            }
            if (commit_index_ >= target_index) {
                return "OK";
            }
        }
        std::this_thread::sleep_for(15ms);
    }
    return "ERR\tno_quorum"; // 意思是结果未确定，不代表就插入失败了
}

}  // namespace minikv
