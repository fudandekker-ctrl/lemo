#pragma once
#include "lemo/common/query_partitions.h"
#include "lemo/plan/projection_transfer.hpp"
#include "lemo/plan/projection_wire.hpp"
#include <chrono>
#include <map>
#include <mutex>

namespace lemo {
// No read lease is held while a frontend binds. Tickets belong to a single
// service lifetime and are discarded on restart. Never evict a live grant.
class ProjectionTickets final {
    using Clock = std::chrono::steady_clock;
    struct Entry {
        Clock::time_point expires;
        std::string principal, tag;
        uint32_t partitions;
        bool shared_join_allowed;
        std::vector<SourceBinding> bindings;
    };
    std::mutex mutex_;
    std::map<std::string, Entry> entries_;
    static void require(bool ok) {
        if (!ok) throw std::invalid_argument("invalid or expired DuckDB projection");
    }
public:
    void offer(const MessageKey &key, const wire::ReadContextRequest &request,
            wire::ReadContextResponse &response, bool allow_shared_join = false, Clock::time_point now = Clock::now()) {
        const auto &hello = request.projection();
        const auto count = request.sources_size();
        if (hello.engine() != native_engine_build_id || count < 1 || count > 2 ||
            response.bindings_size() != count) return;
        require(valid_query_partitions(hello.partitions()) && hello.nonce().size() == 32 &&
            key.verify(hello.tag(), {projection_wire::hello_domain, hello.engine(), request.principal(),
                request.sources(0), count == 2 ? request.sources(1) : std::string{},
                std::to_string(hello.partitions()), hello.nonce()}));
        std::vector<SourceBinding> bindings;
        size_t bytes = 0;
        for (int i = 0; i < count; ++i) {
            const auto &source = response.bindings(i);
            bytes += source.ByteSizeLong();
            if (!source.has_snapshot() || bytes > projection_wire::max_binding) return;
            auto binding = protobuf::from_wire(source);
            require(binding.source_name == request.sources(i));
            bindings.push_back(std::move(binding));
        }
        if (count == 2 && (bindings[0].source_name == bindings[1].source_name ||
            bindings[0].snapshot->table_id == bindings[1].snapshot->table_id)) return;
        const bool shared_join_allowed = count == 1 && allow_shared_join;
        const auto ticket = MessageKey::nonce();
        const auto tag = key.sign({projection_wire::grant_domain, hello.tag(), encode_source_binding(bindings.front()),
            count == 2 ? encode_source_binding(bindings.back()) : std::string{},
            ticket, std::to_string(projection_wire::ttl_seconds), shared_join_allowed ? "1" : "0"});
        std::lock_guard<std::mutex> lock(mutex_);
        for (auto it = entries_.begin(); it != entries_.end();) {
            if (it->second.expires <= now) it = entries_.erase(it);
            else ++it;
        }
        if (entries_.size() >= 256) return;
        require(entries_.emplace(ticket, Entry{now + std::chrono::seconds(projection_wire::ttl_seconds),
            request.principal(), tag, hello.partitions(), shared_join_allowed, std::move(bindings)}).second);
        auto &grant = *response.mutable_projection();
        grant.set_shared_join_allowed(shared_join_allowed);
        grant.set_ticket(ticket);
        grant.set_tag(tag);
        grant.set_ttl_seconds(projection_wire::ttl_seconds);
    }

    std::shared_ptr<const VerifiedProjection> consume(const MessageKey &key, const wire::SignedProjection &input,
            const std::string &principal, uint32_t partitions, bool explain) {
        require(input.ticket().size() == 32 && !input.payload().empty() &&
            input.payload().size() <= projection_wire::max_payload);
        // Authenticate the exact payload before parsing it. Only one racing
        // caller can remove the same still-live grant, even across RPC kinds.
        std::string tag;
        {
            std::lock_guard<std::mutex> lock(mutex_);
            const auto it = entries_.find(input.ticket());
            require(it != entries_.end() && it->second.expires > Clock::now() &&
                it->second.principal == principal && it->second.partitions == partitions);
            tag = it->second.tag;
        }
        require(key.verify(input.tag(), {projection_wire::purpose(explain), tag, input.ticket(), input.payload()}));
        std::vector<SourceBinding> bindings;
        bool shared_join_allowed;
        {
            std::lock_guard<std::mutex> lock(mutex_);
            const auto it = entries_.find(input.ticket());
            require(it != entries_.end() && it->second.expires > Clock::now() && it->second.tag == tag);
            shared_join_allowed = it->second.shared_join_allowed;
            bindings = std::move(it->second.bindings);
            entries_.erase(it);
        }
        wire::ProjectionPayload payload;
        require(payload.ParseFromString(input.payload()) && !payload.logical_plan().empty() &&
            !payload.environment().empty() && payload.output_size() > 0 && payload.output_size() <= 10000);
        LogicalSchema output;
        for (const auto &item : payload.output()) {
            auto field = protobuf::from_wire(item);
            require(field.id == output.size() + 1);
            output.push_back(std::move(field));
        }
        validate_schema(output);
        require(payload.aliases_size() == static_cast<int>(bindings.size()));
        std::vector<BoundRelation> sources;
        for (size_t i = 0; i < bindings.size(); ++i) {
            auto &binding = bindings[i];
            BoundRelation source{static_cast<uint32_t>(i + 1), binding.source_name,
                payload.aliases(static_cast<int>(i)), TableDefinition({}, binding.source_schema)};
            source.definition.snapshot = std::move(binding.snapshot);
            sources.push_back(std::move(source));
        }
        return std::shared_ptr<const VerifiedProjection>(new VerifiedProjection(explain, shared_join_allowed, std::move(sources),
            std::move(output), std::move(*payload.mutable_environment()), std::move(*payload.mutable_logical_plan())));
    }
};
} // namespace lemo
