#pragma once
namespace duckdb { class Connection; }
namespace lemo::native_query_detail {
inline constexpr const char *public_sum_result_name = "__cspark_public_sum_result";
void register_public_sum_result(duckdb::Connection &);
} // namespace lemo::native_query_detail
