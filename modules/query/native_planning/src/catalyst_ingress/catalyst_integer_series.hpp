#pragma once
#include "lemo/catalyst/expressions/native_integer_series.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"

namespace duckdb { class Connection; }
namespace lemo::catalyst_ingress_detail {
// Bound native provider. Arguments have already been normalized to
// BIGINT by their owner; no scalar LIST, cardinality or runtime state is built.
catalyst::PlanningBorrow<const catalyst::Generator> bind_integer_series_generator(
    duckdb::Connection &, catalyst::Expression::Children, bool ordinality=false, bool fixed_from=false, bool project_set=false, bool lateral_ordinal=false);
bool is_integer_series_generator(const catalyst::Generator &);
void qualify_integer_series_generate(duckdb::Connection &, const catalyst::Generate &);
} // namespace lemo::catalyst_ingress_detail
