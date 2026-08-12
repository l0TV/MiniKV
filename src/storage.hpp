#pragma once

#include <cstdint>
#include <filesystem>
#include <string>
#include <vector>

namespace minikv {

struct LogEntry {
    std::uint64_t term{};
    std::string operation;
    std::string key;
    std::string value;
};

struct PersistedState {
    std::uint64_t current_term{};
    std::string voted_for;
    std::uint64_t commit_index{};
    std::vector<LogEntry> log;
};

class RaftStorage {
public:
    explicit RaftStorage(std::filesystem::path directory);

    PersistedState load() const;
    void persist_meta(std::uint64_t current_term, const std::string& voted_for,
                      std::uint64_t commit_index) const;
    void append(const LogEntry& entry) const;
    void rewrite(const std::vector<LogEntry>& entries) const;

private:
    std::filesystem::path meta_path() const;
    std::filesystem::path log_path() const;
    void atomic_replace(const std::filesystem::path& temporary,
                        const std::filesystem::path& destination) const;

    std::filesystem::path directory_;
};

}  // namespace minikv
