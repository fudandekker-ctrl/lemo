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
        SourceBinding source;
    };
    std::mutex mutex_;
    std::map<std::string, Entry> entries_;
    static void require(bool ok) {
        if (!ok) throw std::invalid_argument("invalid or expired DuckDB projection");
    }
public:
    void offer(const MessageKey &key, const wire::ReadContextRequest &request,
            wire::ReadContextResponse &response, Clock::time_point now = Clock::now()) {
        const auto &hello = request.projection();
        if (hello.version() != projection_wire::version || hello.engine() != native_engine_build_id ||
            request.sources_size() != 1 || response.bindings_size() != 1 ||
            !response.bindings(0).has_snapshot() ||
            response.bindings(0).ByteSizeLong() > projection_wire::max_binding) return;
        require(valid_query_partitions(hello.partitions()) && hello.nonce().size() == 32 &&
            key.verify(hello.tag(), {"lemo.projection.hello.v1", hello.engine(), request.principal(),
                request.sources(0), std::to_string(hello.partitions()), hello.nonce()}));
        auto binding = protobuf::from_wire(response.bindings(0));
        require(binding.source_name == request.sources(0));
        const auto ticket = MessageKey::nonce();
        const auto tag = key.sign({"lemo.projection.grant.v1", hello.tag(), encode_source_binding(binding),
            ticket, std::to_string(projection_wire::ttl_seconds)});
        std::lock_guard<std::mutex> lock(mutex_);
        for (auto it = entries_.begin(); it != entries_.end();) {
            if (it->second.expires <= now) it = entries_.erase(it);
            else ++it;
        }
        if (entries_.size() >= 256) return;
        require(entries_.emplace(ticket, Entry{now + std::chrono::seconds(projection_wire::ttl_seconds),
            request.principal(), tag, hello.partitions(), std::move(binding)}).second);
        auto &grant = *response.mutable_projection();
        grant.set_version(projection_wire::version);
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
        SourceBinding binding;
        {
            std::lock_guard<std::mutex> lock(mutex_);
            const auto it = entries_.find(input.ticket());
            require(it != entries_.end() && it->second.expires > Clock::now() && it->second.tag == tag);
            binding = std::move(it->second.source);
            entries_.erase(it);
        }
        wire::ProjectionPayload payload;
        require(payload.ParseFromString(input.payload()) && !payload.logical_plan().empty() &&
            !payload.environment().empty() && payload.output_size() > 0 && payload.output_size() <= 10000);
        LogicalSchema output;
        for (const auto &item : payload.output()) {
            auto field = protobuf::from_wire(item);
            require(field.id == output.size() + 1 && field.nullable);
            output.push_back(std::move(field));
        }
        validate_schema(output);
        BoundRelation source{1, binding.source_name, payload.alias(), TableDefinition({}, binding.source_schema)};
        source.definition.snapshot = std::move(binding.snapshot);
        return std::shared_ptr<const VerifiedProjection>(new VerifiedProjection(std::move(source),
            std::move(output), std::move(*payload.mutable_environment()), std::move(*payload.mutable_logical_plan())));
    }
};
} // namespace lemo
