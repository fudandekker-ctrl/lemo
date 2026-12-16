#pragma once
#include "lemo/master/output_tracker.hpp"
#include "lemo/plan/shared_shuffle.hpp"
#include "lemo/common/fingerprint.hpp"
#include <algorithm>
#include <iterator>
#include <mutex>
#include <iomanip>
#include <limits>
#include <set>
#include <sstream>

namespace lemo {
// Immutable leases derived on the Coordinator control turn. Weak lookup entries
// do not select outputs or extend a consumer's lifetime. OutputTracker remains
// the sole selection authority; a lease can never switch to a newer Attempt.
class ShuffleMetadataRegistry {
public:
    using WorkerLocations = std::set<std::pair<std::string,std::string>>;

    static WorkerLocations paired_preferences(const WorkerLocations &left, const WorkerLocations &right) {
        WorkerLocations preferred;
        std::set_intersection(left.begin(),left.end(),right.begin(),right.end(),
            std::inserter(preferred,preferred.end()));
        if (preferred.empty()) {
            preferred.insert(left.begin(),left.end());
            preferred.insert(right.begin(),right.end());
        }
        return preferred;
    }

    struct View;
    void track(const OutputTracker::InputSnapshot &outputs) {
        std::lock_guard<std::mutex> guard(mutex_);
        for (auto it = checks_.begin(); it != checks_.end();)
            if (it->second.expired()) it = checks_.erase(it); else ++it;
        for (const auto &item : outputs) {
            const auto &selected = item.second;
            const auto &id = selected->local.identity;
            checks_[{id.query_id,id.stage_id,id.task_id,id.attempt_id,selected->worker.incarnation}] = selected;
        }
    }
    ShuffleOutputState check_output(const ShuffleBlockIdentity &block) const {
        std::lock_guard<std::mutex> guard(mutex_);
        const auto &id = block.producer;
        if (id.query_id.empty() || id.query_id.size()>80 || block.incarnation.empty() ||
                block.incarnation.size()>256 || block.snapshot.size()>64) return ShuffleOutputState::Unknown;
        const auto found = checks_.find({id.query_id,id.stage_id,id.task_id,id.attempt_id,block.incarnation});
        if (found == checks_.end()) return ShuffleOutputState::Unknown;
        const auto selected = found->second.lock();
        if (!selected || (!selected->output_indices.count({block.port,block.bucket}) &&
                !selected->is_compact_empty(block.port,block.bucket))) return ShuffleOutputState::Unknown;
        if (!block.snapshot.empty()) {
            const auto view = views_.find(block.snapshot);
            const auto lease = view == views_.end() ? std::shared_ptr<const View>{} : view->second.lock();
            if (!lease || lease->query != id.query_id || lease->domain.port != block.port ||
                    block.bucket >= lease->domain.buckets ||
                    std::find(lease->selected.begin(),lease->selected.end(),selected) == lease->selected.end())
                return ShuffleOutputState::Unknown;
        }
        const auto revoked = selected->revoked();
        if (!revoked) return ShuffleOutputState::Unknown;
        return *revoked ? ShuffleOutputState::Revoked : ShuffleOutputState::Selected;
    }
    struct View {
        std::string token, query;
        PlanShuffleDomains::Domain domain;
        std::vector<std::shared_ptr<const SelectedTaskOutput>> selected;
        // Derived using the original canonical bucket text, in selected order.
        std::vector<std::string> map_digests;
        void add_mapper_preferences(uint32_t begin, uint32_t end,
                WorkerLocations &preferred) const {
            for (auto mapper = begin; mapper < end; ++mapper) {
                const auto &worker = selected.at(mapper)->worker;
                if (!worker.incarnation.empty())
                    preferred.emplace(worker.endpoint.str(),worker.incarnation);
            }
        }
        void add_reducer_preferences(uint32_t begin, uint32_t end,
                WorkerLocations &preferred) const {
            // Spark MapOutputTracker bounds reducer locality to small shuffle
            // domains, then uses each reducer's own distribution of bytes.
            constexpr size_t locality_limit = 1000;
            constexpr double fraction = 0.2;
            if (selected.size() >= locality_limit || domain.buckets >= locality_limit) return;
            for (auto bucket = begin; bucket < end; ++bucket) {
                std::map<std::pair<std::string,std::string>,uint64_t> locations;
                uint64_t total = 0;
                for (const auto &entry : selected) {
                    if (entry->is_compact_empty(domain.port,bucket)) continue;
                    const auto index = entry->output_index(domain.port,bucket);
                    const auto bytes = entry->local.outputs.at(index).bytes;
                    if (!bytes) continue;
                    if (bytes > std::numeric_limits<uint64_t>::max()-total) return;
                    total += bytes;
                    const auto &worker = entry->worker;
                    if (!worker.incarnation.empty())
                        locations[{worker.endpoint.str(),worker.incarnation}] += bytes;
                }
                for (const auto &[location,bytes] : locations)
                    if (double(bytes)/double(total) >= fraction) preferred.insert(location);
            }
        }
    };
    std::shared_ptr<const View> publish(const std::string &query,
        const PlanShuffleDomains::Domain &domain, const OutputTracker::InputSnapshot &outputs) {
        require(bool(domain.maps),"missing map domain");
        const PublicationKey key{query,domain.stage,domain.port,domain.exchange,domain.buckets,domain.kind};
        std::shared_ptr<const View> prior;
        {
            std::lock_guard<std::mutex> guard(mutex_);
            // Weak entries never retain selected outputs after the last reader.
            for (auto it = publications_.begin(); it != publications_.end();)
                if (it->second.expired()) it = publications_.erase(it); else ++it;
            const auto found = publications_.find(key);
            if (found != publications_.end()) if (auto previous = found->second.lock()) {
                bool same = *previous->domain.maps == *domain.maps &&
                    previous->selected.size() == domain.maps->size();
                for (size_t i = 0; same && i < domain.maps->size(); ++i) {
                    const auto selected = outputs.find({domain.stage,domain.maps->at(i)});
                    same = selected != outputs.end() && selected->second == previous->selected[i];
                }
                if (same) return previous;
                prior = std::move(previous);
            }
        }
        std::map<const SelectedTaskOutput *,size_t> prior_maps;
        if (prior) {
            require(prior->map_digests.size() == prior->selected.size(),"incomplete cached map digests");
            for (size_t i = 0; i < prior->selected.size(); ++i) prior_maps.emplace(prior->selected[i].get(),i);
        }
        auto view = std::make_shared<View>(); view->query = query; view->domain = domain;
        std::ostringstream identity;
        identity << "shared-shuffle-v1 " << std::quoted(query) << ' ' << domain.stage << ' '
            << domain.port << ' ' << domain.exchange << ' ' << domain.buckets << ' ' << unsigned(domain.kind);
        static const auto empty_digest = fingerprint_bytes("").sha256;
        const auto write_empty = [&](auto &stream, uint32_t bucket) {
            stream << ' ' << bucket << " 0 0 " << empty_digest;
        };
        std::string empty_map_digest;
        const auto append_digest = [&](const auto &selected, const std::string &digest) {
            identity << ' ' << digest;
            view->selected.push_back(selected);
            view->map_digests.push_back(digest);
        };
        for (auto map : *domain.maps) {
            const auto found = outputs.find({domain.stage,map});
            require(found != outputs.end() && bool(found->second),"selected map missing at read binding");
            const auto &selected = *found->second;
            require(selected.local.identity.query_id == query && selected.local.identity.stage_id == domain.stage &&
                selected.local.identity.task_id == map,"foreign selected map identity");
            identity << ' ' << map << ' ' << selected.local.identity.attempt_id << ' '
                << std::quoted(selected.worker.incarnation);
            // The prior View pins immutable records while these pointer keys
            // are compared. A replacement record must take the original hash path.
            const auto cached = prior_maps.find(found->second.get());
            if (cached != prior_maps.end()) {
                append_digest(found->second,prior->map_digests[cached->second]);
                continue;
            }
            // Acceptance already verified the complete immutable manifest. The
            // digest binds all its bytes/coordinates, including empty proofs.
            const auto *empty = selected.empty_buckets();
            if (empty) {
                const auto port = empty->ports().find(domain.port);
                if (port != empty->ports().end() && port->second.buckets == domain.buckets &&
                    port->second.count == domain.buckets) {
                    if (empty_map_digest.empty()) {
                        std::ostringstream empty_map;
                        for (uint32_t bucket = 0; bucket < domain.buckets; ++bucket) write_empty(empty_map, bucket);
                        empty_map_digest = fingerprint_bytes(empty_map.str()).sha256;
                    }
                    append_digest(found->second,empty_map_digest);
                    continue;
                }
            }
            std::ostringstream map_identity;
            for (uint32_t bucket = 0; bucket < domain.buckets; ++bucket) {
                if (selected.is_compact_empty(domain.port, bucket)) {
                    write_empty(map_identity, bucket);
                    continue;
                }
                const auto index = selected.output_index(domain.port,bucket);
                const auto &output = selected.local.outputs.at(index);
                map_identity << ' ' << bucket << ' ' << output.bytes << ' ' << output.rows << ' '
                    << selected.sha256.at(index);
            }
            append_digest(found->second,fingerprint_bytes(map_identity.str()).sha256);
        }
        view->token = fingerprint_bytes(identity.str()).sha256;
        std::lock_guard<std::mutex> guard(mutex_);
        for (auto it = views_.begin(); it != views_.end();)
            if (it->second.expired()) it = views_.erase(it); else ++it;
        const auto existing = views_.find(view->token);
        if (existing != views_.end()) if (auto previous = existing->second.lock()) {
            publications_[key] = previous;
            return previous;
        }
        views_[view->token] = view;
        publications_[key] = view;
        return view;
    }
    ShuffleMetadataPage page(const ShuffleMetadataRequest &request) const {
        require(request.count && request.count <= 128,"metadata page budget exceeded");
        std::shared_ptr<const View> view;
        {
            std::lock_guard<std::mutex> guard(mutex_);
            const auto found = views_.find(request.read.snapshot);
            if (found != views_.end()) view = found->second.lock();
        }
        require(bool(view),"read snapshot retired or unknown");
        const auto &read = request.read; const auto &domain = view->domain;
        require(request.query == view->query && read.stage == domain.stage && read.port == domain.port &&
            read.exchange == domain.exchange,"foreign read snapshot");
        require(read.map_begin < read.map_end && read.map_end <= domain.maps->size() &&
            read.bucket_begin < read.bucket_end && read.bucket_end <= domain.buckets,"read outside snapshot domain");
        const uint64_t maps = read.map_end - read.map_begin;
        const uint64_t total = maps * (read.bucket_end - read.bucket_begin);
        require(request.offset <= total,"metadata cursor outside read");
        ShuffleMetadataPage result{view->token,request.offset,total,{}};
        const auto count = std::min<uint64_t>(request.count,total-request.offset);
        for (uint64_t i = 0; i < count; ++i) {
            const auto ordinal = request.offset+i;
            const auto map = read.map_begin + ordinal % maps;
            const auto bucket = read.bucket_begin + ordinal / maps;
            const auto &selected = *view->selected.at(map);
            ShuffleBlockMetadata block;
            block.identity = {selected.local.identity,selected.worker.incarnation,domain.port,
                static_cast<uint32_t>(bucket),view->token};
            static const auto empty_digest = fingerprint_bytes("").sha256;
            if (selected.is_compact_empty(domain.port, bucket)) {
                block.empty = true;
                block.sha256 = empty_digest;
            } else {
                const auto index = selected.output_index(domain.port, bucket);
                const auto &output = selected.local.outputs.at(index);
                block.file = selected.sources.at(index);
                block.sha256 = selected.sha256.at(index);
                block.empty = !output.rows && !output.bytes;
                if (block.empty) require(block.sha256 == empty_digest, "invalid empty output proof");
            }
            result.blocks.push_back(std::move(block));
        }
        return result;
    }
private:
    static void require(bool valid,const char *message) {
        if (!valid) throw std::invalid_argument(std::string("Shuffle metadata: ") + message);
    }
    using PublicationKey = std::tuple<std::string,uint32_t,uint32_t,uint32_t,uint32_t,ExchangeKind>;
    std::map<PublicationKey,std::weak_ptr<const View>> publications_;
    std::map<std::tuple<std::string,uint32_t,uint32_t,uint32_t,std::string>,
        std::weak_ptr<const SelectedTaskOutput>> checks_;
    mutable std::mutex mutex_;
    std::map<std::string,std::weak_ptr<const View>> views_;
};
} // namespace lemo
