#pragma once
#include "lemo/common/environment.hpp"
#include "lemo/common/message_key.hpp"
#include "lemo/common/native_engine_identity.hpp"
#include "lemo/plan/query_wire.hpp"

namespace lemo::projection_wire {
// v3 adds direct single-key grouping. The signed domains and the
// negotiated version change together, independently of SubmitPlanRequest.
inline constexpr uint32_t version = 3;
inline constexpr char hello_domain[] = "lemo.projection.hello.v3";
inline constexpr char grant_domain[] = "lemo.projection.grant.v3";
inline constexpr uint32_t ttl_seconds = 30;
inline constexpr size_t max_payload = 512 * 1024;
inline constexpr size_t max_binding = 64 * 1024;

inline std::shared_ptr<const MessageKey> configured_key() {
    const auto path = get_environment("LEMO_DUCKDB_PLAN_KEY_FILE");
    if (!path) return {};
    return std::make_shared<MessageKey>(path);
}

inline wire::ProjectionHello hello(const MessageKey &key, const std::string &principal,
        const std::string &source, uint32_t partitions) {
    wire::ProjectionHello result;
    result.set_version(version);
    result.set_engine(native_engine_build_id);
    result.set_partitions(partitions);
    result.set_nonce(MessageKey::nonce());
    result.set_tag(key.sign({hello_domain, result.engine(), principal, source,
        std::to_string(partitions), result.nonce()}));
    return result;
}

inline void verify_grant(const MessageKey &key, const wire::ProjectionHello &hello,
        const SourceBinding &binding, const wire::ProjectionGrant &grant) {
    if (hello.version() != version || grant.version() != version ||
        grant.ttl_seconds() != ttl_seconds || grant.ticket().size() != 32 ||
        !key.verify(grant.tag(), {grant_domain, hello.tag(), encode_source_binding(binding),
            grant.ticket(), std::to_string(ttl_seconds)}))
        throw std::invalid_argument("invalid DuckDB projection grant");
}

inline const char *purpose(bool explain) {
    return explain ? "lemo.projection.explain.v3" : "lemo.projection.cursor.v3";
}

inline wire::SignedProjection seal(const MessageKey &key, const wire::ProjectionGrant &grant,
        const wire::ProjectionPayload &payload, bool explain) {
    if (grant.version() != version) throw std::invalid_argument("unsupported DuckDB projection version");
    wire::SignedProjection result;
    result.set_ticket(grant.ticket());
    if (payload.ByteSizeLong() > max_payload || !payload.SerializeToString(result.mutable_payload()))
        throw std::invalid_argument("invalid DuckDB projection size");
    result.set_tag(key.sign({purpose(explain), grant.tag(), result.ticket(), result.payload()}));
    return result;
}
} // namespace lemo::projection_wire
