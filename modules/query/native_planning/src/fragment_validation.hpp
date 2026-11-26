#pragma once
namespace duckdb { class LogicalOperator; }
namespace lemo::native_fragment_detail {
// Same validation used by fragment serialization, borrowed synchronously.
void require_engine_version();
void validate_planned_fragment(duckdb::LogicalOperator &);
} // namespace lemo::native_fragment_detail
