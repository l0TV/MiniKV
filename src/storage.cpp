#include "storage.hpp"

#include "common.hpp"

#include <fstream>
#include <stdexcept>
#include <utility>

namespace minikv {

RaftStorage::RaftStorage(std::filesystem::path directory) : directory_(std::move(directory)) {
    std::filesystem::create_directories(directory_);
}

std::filesystem::path RaftStorage::meta_path() const {
    return directory_ / "raft.meta"; // 一行，记录任期、投票给谁（hex编码）、最近提交的日志的索引
}

std::filesystem::path RaftStorage::log_path() const {
    return directory_ / "raft.log"; // 多行，每行记录任期、操作类型、key（hex编码）、value（hex编码）
}

PersistedState RaftStorage::load() const { // 从硬盘中读出raft.meta和raft.log，保存至PersistedState对象
    PersistedState state;

    if (std::ifstream meta(meta_path()); meta.good()) {
        std::string line;
        if (!std::getline(meta, line)) {
            throw std::runtime_error("raft.meta is empty");
        }
        const auto fields = split(line, '\t');
        if (fields.size() != 3) {
            throw std::runtime_error("invalid raft.meta format");
        }
        try {
            state.current_term = std::stoull(fields[0]);
            state.commit_index = std::stoull(fields[2]);
        } catch (const std::exception&) {
            throw std::runtime_error("invalid integer in raft.meta");
        }
        const auto decoded_vote = hex_decode(fields[1]);
        if (!decoded_vote.has_value()) {
            throw std::runtime_error("invalid voted_for encoding in raft.meta");
        }
        state.voted_for = *decoded_vote;
    }

    if (std::ifstream log(log_path()); log.good()) {
        std::string line;
        std::size_t line_number = 0;
        while (std::getline(log, line)) {
            ++line_number;
            const auto fields = split(line, '\t');
            if (fields.size() != 4) {
                throw std::runtime_error("invalid raft.log record at line " +
                                         std::to_string(line_number));
            }
            LogEntry entry;
            try {
                entry.term = std::stoull(fields[0]);
            } catch (const std::exception&) {
                throw std::runtime_error("invalid term in raft.log at line " +
                                         std::to_string(line_number));
            }
            entry.operation = fields[1];
            const auto key = hex_decode(fields[2]);
            const auto value = hex_decode(fields[3]);
            if (!key.has_value() || !value.has_value()) {
                throw std::runtime_error("invalid value encoding in raft.log at line " +
                                         std::to_string(line_number));
            }
            entry.key = *key;
            entry.value = *value;
            state.log.push_back(std::move(entry));
        }
    }

    if (state.commit_index > state.log.size()) {
        throw std::runtime_error("commit index exceeds persisted log length");
    }
    return state;
}

void RaftStorage::atomic_replace(const std::filesystem::path& temporary,
                                 const std::filesystem::path& destination) const {
    std::error_code error;
    std::filesystem::rename(temporary, destination, error);
    if (!error) {
        return;
    }
    std::filesystem::remove(destination, error);
    error.clear();
    std::filesystem::rename(temporary, destination, error);
    if (error) {
        throw std::runtime_error("cannot replace " + destination.string() + ": " + error.message());
    }
}

void RaftStorage::persist_meta(std::uint64_t current_term, const std::string& voted_for,
                               std::uint64_t commit_index) const { // 保存meta数据
    const auto temporary = directory_ / "raft.meta.tmp";
    {
        std::ofstream output(temporary, std::ios::trunc);
        if (!output) {
            throw std::runtime_error("cannot write raft metadata");
        }
        output << current_term << '\t' << hex_encode(voted_for) << '\t' << commit_index << '\n';
        output.flush();
        if (!output) {
            throw std::runtime_error("cannot flush raft metadata");
        }
    }
    atomic_replace(temporary, meta_path());
}

void RaftStorage::append(const LogEntry& entry) const {
    std::ofstream output(log_path(), std::ios::app);
    if (!output) {
        throw std::runtime_error("cannot append raft log");
    }
    output << entry.term << '\t' << entry.operation << '\t' << hex_encode(entry.key) << '\t'
           << hex_encode(entry.value) << '\n';
    output.flush();
    if (!output) {
        throw std::runtime_error("cannot flush raft log");
    }
}

void RaftStorage::rewrite(const std::vector<LogEntry>& entries) const {
    const auto temporary = directory_ / "raft.log.tmp";
    {
        std::ofstream output(temporary, std::ios::trunc);
        if (!output) {
            throw std::runtime_error("cannot rewrite raft log");
        }
        for (const auto& entry : entries) {
            output << entry.term << '\t' << entry.operation << '\t' << hex_encode(entry.key) << '\t'
                   << hex_encode(entry.value) << '\n';
        }
        output.flush();
        if (!output) {
            throw std::runtime_error("cannot flush raft log");
        }
    }
    atomic_replace(temporary, log_path());
}

}  // namespace minikv
