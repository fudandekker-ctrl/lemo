#pragma once

#include <array>
#include <cstddef>
#include <cstdint>
#include <map>
#include <memory>
#include <set>
#include <stdexcept>
#include <string>
#include <utility>

namespace lemo::master_detail {

// Serialized by QueryService's mutex. A query belongs to exactly one map.
// Moving a node keeps the object alive for concurrent waiters and readers.
template<class Query>
class QueryRegistry {
    using Entry = std::shared_ptr<Query>;
    using Map = std::map<std::string, Entry>;
    Map active_;    // Queued through publication.
    Map finished_;  // Terminal, with a consumer lease or pending cleanup.
    Map archived_;  // Committed, detached, waiting only for retention expiry.
    std::set<std::pair<std::uint64_t, std::string>> expirations_;

public:
    static constexpr std::size_t execution_limit = 4096;
    static constexpr std::size_t queue_limit = 4096;
    static constexpr std::size_t active_limit = execution_limit + queue_limit;

    bool can_admit(std::size_t queued) const {
        return queued < queue_limit && active_.size() < active_limit;
    }
    static bool can_dispatch(std::size_t callers) { return callers < execution_limit; }

    const Map &active() const { return active_; }
    std::array<const Map *, 2> monitored() const { return {&active_, &finished_}; }
    std::array<const Map *, 3> all() const { return {&active_, &finished_, &archived_}; }
    std::size_t size() const { return active_.size() + finished_.size() + archived_.size(); }

    Entry find(const std::string &id) const {
        for (const auto *group : all()) {
            const auto it = group->find(id);
            if (it != group->end()) return it->second;
        }
        return {};
    }
    void admit(const Entry &query, std::size_t queued) {
        if (!can_admit(queued)) throw std::runtime_error("query registry full");
        if (find(query->id)) throw std::logic_error("duplicate query identity");
        active_.emplace(query->id, query);
    }
    void finish(const std::string &id) {
        auto node = active_.extract(id);
        if (!node.empty()) finished_.insert(std::move(node));
    }
    void restore(const Entry &query) {
        if (find(query->id)) throw std::runtime_error("duplicate result history identity");
        finished_.emplace(query->id, query);
        if (query->archive_committed) detach(*query);
    }

    // Detached results do not need per-consumer lease scans. Reopening a
    // result returns it to lease monitoring, never to execution admission.
    void detach(const Query &query) {
        const auto it = finished_.find(query.id);
        if (it == finished_.end()) return;
        expirations_.emplace(query.archive_expiry, query.id);
        archived_.insert(finished_.extract(it));
    }
    void attach(const Query &query) {
        const auto it = archived_.find(query.id);
        if (it == archived_.end()) return;
        expirations_.erase({query.archive_expiry, query.id});
        finished_.insert(archived_.extract(it));
    }
    void wake_expired(std::uint64_t now) {
        while (!expirations_.empty() && expirations_.begin()->first <= now) {
            auto node = archived_.extract(expirations_.begin()->second);
            expirations_.erase(expirations_.begin());
            finished_.insert(std::move(node));
        }
    }
    void erase(const Query &query) {
        if (query.archive_expiry) expirations_.erase({query.archive_expiry, query.id});
        active_.erase(query.id);
        finished_.erase(query.id);
        archived_.erase(query.id);
    }
};

} // namespace lemo::master_detail
