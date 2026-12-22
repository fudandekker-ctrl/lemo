#pragma once
#include "lemo/protocol/remote_task.hpp"
#include <string>

namespace lemo::worker_detail {
// Attempt receipts and held results share remote_task_key's hex query ID.
// Include its delimiter so a longer query ID never falls in the same range.
struct QueryLookup {
    explicit QueryLookup(const std::string &query) : id(query), prefix(make_prefix(query)) {}
    const std::string id, prefix;
private:
    static std::string make_prefix(const std::string &query) {
        auto key = remote_task_key({query, 0, 0, 0});
        key.resize(key.find('-') + 1);
        return key;
    }
};
} // namespace lemo::worker_detail
