#include "storage.hpp"

#include <cassert>
#include <filesystem>
#include <iostream>
#include <string>
#include <unistd.h>
#include <vector>

int main() {
    const std::filesystem::path directory =
        std::filesystem::temp_directory_path() /
        ("minikv-storage-test-" + std::to_string(static_cast<long long>(::getpid())));
    std::filesystem::remove_all(directory);

    {
        minikv::RaftStorage storage(directory);
        storage.persist_meta(7, "n2", 1);
        storage.append(minikv::LogEntry{7, "PUT", "language", "C++"});
        storage.append(minikv::LogEntry{7, "DEL", "old-key", ""});

        const auto loaded = storage.load();
        assert(loaded.current_term == 7);
        assert(loaded.voted_for == "n2");
        assert(loaded.commit_index == 1);
        assert(loaded.log.size() == 2);
        assert(loaded.log[0].key == "language");
        assert(loaded.log[0].value == "C++");

        storage.rewrite(std::vector<minikv::LogEntry>{loaded.log[0]});
        storage.persist_meta(8, "", 1);
        const auto rewritten = storage.load();
        assert(rewritten.current_term == 8);
        assert(rewritten.voted_for.empty());
        assert(rewritten.log.size() == 1);
    }

    std::filesystem::remove_all(directory);
    std::cout << "storage_test passed\n";
    return 0;
}
