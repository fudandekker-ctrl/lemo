#pragma once
#include "lemo/common/environment.hpp"
#include "lemo/common/message_key.hpp"
#include "lemo/common/native_engine_identity.hpp"
#include "lemo/plan/query_wire.hpp"

namespace lemo::projection_wire {
inline constexpr char hello_domain[] = "lemo.projection.hello";
inline constexpr char grant_domain[] = "lemo.projection.grant";
inline constexpr uint32_t ttl_seconds = 30;
inline constexpr size_t max_payload = 512 * 1024;
inline constexpr size_t max_binding = 64 * 1024;

inline std::shared_ptr<const MessageKey> configured_key() {
    const auto path = get_environment("LEMO_DUCKDB_PLAN_KEY_FILE");
    if (!path) return {};
    return std::make_shared<MessageKey>(path);
}

inline wire::ProjectionHello hello(const MessageKey &key, const std::string &principal,
        const std::vector<std::string> &sources, uint32_t partitions) {
    if (sources.empty() || sources.size() > 2 || sources.back().empty())
        throw std::invalid_argument("invalid DuckDB source count");
    wire::ProjectionHello result;
    result.set_engine(native_engine_build_id);
    result.set_partitions(partitions);
    result.set_nonce(MessageKey::nonce());
    result.set_tag(key.sign({hello_domain, result.engine(), principal, sources.front(),
        sources.size() == 2 ? sources.back() : std::string{},
        std::to_string(partitions), result.nonce()}));
    return result;
}

inline void verify_grant(const MessageKey &key, const wire::ProjectionHello &hello,
        const std::vector<SourceBinding> &bindings, const wire::ProjectionGrant &grant) {
    if (bindings.empty() || bindings.size() > 2 || (grant.shared_join_allowed() && bindings.size() != 1) ||
        grant.ttl_seconds() != ttl_seconds || grant.ticket().size() != 32 ||
        !key.verify(grant.tag(), {grant_domain, hello.tag(), encode_source_binding(bindings.front()),
            bindings.size() == 2 ? encode_source_binding(bindings.back()) : std::string{},
            grant.ticket(), std::to_string(ttl_seconds), grant.shared_join_allowed() ? "1" : "0"}))
        throw std::invalid_argument("invalid DuckDB projection grant");
}

inline const char *purpose(bool explain) {
    return explain ? "lemo.projection.explain" : "lemo.projection.cursor";
}

inline wire::SignedProjection seal(const MessageKey &key, const wire::ProjectionGrant &grant,
        const wire::ProjectionPayload &payload, bool explain) {
    wire::SignedProjection result;
    result.set_ticket(grant.ticket());
    if (payload.ByteSizeLong() > max_payload || !payload.SerializeToString(result.mutable_payload()))
        throw std::invalid_argument("invalid DuckDB projection size");
    result.set_tag(key.sign({purpose(explain), grant.tag(), result.ticket(), result.payload()}));
    return result;
}
} // namespace lemo::projection_wire
