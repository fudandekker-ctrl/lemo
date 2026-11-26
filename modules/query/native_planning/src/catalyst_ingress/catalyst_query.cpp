#include "catalyst_query_builder.hpp"
#include <duckdb/main/connection.hpp>
#include <unordered_set>
#include "lemo/catalyst/plans/logical/data_source_v2_scan_relation.hpp"
#include <algorithm>
#include "lemo/catalyst/expressions/grouping.hpp"
#include "lemo/native_planning/catalyst_query.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include "lemo/plan/native_subquery.hpp"
#include "lemo/catalyst/expressions/scalar_subquery.hpp"
#include "lemo/catalyst/expressions/exists.hpp"
#include "lemo/catalyst/expressions/in_subquery.hpp"
#include "lemo/catalyst/expressions/sub_expr_utils.hpp"
#include "lemo/native_planning/catalyst_arithmetic.hpp"
#include "lemo/catalyst/expressions/datetime_expressions.hpp"
#include <duckdb/planner/expression/bound_comparison_expression.hpp>
#include <duckdb/main/client_context.hpp>
#include "lemo/native_planning/catalyst_aggregate.hpp"
#include "lemo/native_planning/catalyst_inline_table.hpp"
#include "lemo/native_planning/catalyst_local_relation.hpp"
#include "lemo/common/integer_series.hpp"
#include "lemo/catalyst/plans/logical/range.hpp"
#include "lemo/native_planning/catalyst_ranking_window.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/expressions/boolean_expressions.hpp"
#include "lemo/catalyst/expressions/null_expressions.hpp"
#include "lemo/catalyst/expressions/conditional_expressions.hpp"
#include "lemo/catalyst/expressions/coalesce.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/duckdb/types.hpp"
#include "lemo/catalyst/catalog/catalog_v2_util.hpp"
#include "lemo/catalyst/analysis/resolve_references_in_sort.hpp"
#include <map>
#include <limits>
#include <set>
namespace lemo {
namespace c=catalyst;
namespace d=duckdb;
using catalyst_ingress_detail::BoundValues;
using catalyst_ingress_detail::Builder;
using catalyst_ingress_detail::require;
NativeQueryTable::GCArgs NativeQueryTable::prepare(c::PlanningOwnerAccess &access, BoundRelation relation, ReadBuilder read_builder) {
    auto native_relation = c::qualify_native(std::move(relation));
    auto builder = c::FieldCodec<ReadBuilder>::store(access, read_builder);
    return {Fields(std::make_tuple(std::move(native_relation), std::move(builder)))};
}
NativeQueryTable::NativeQueryTable(c::PlanningOwnerAccess &access, GCArgs &&args) noexcept
    : c::Table(access), c::SupportsRead(), fields_(std::move(args.fields)) {
    static_assert(std::is_nothrow_move_constructible_v<Fields>);
}
std::set<c::TableCapability> NativeQueryTable::capabilities() const {
    if (read_builder()) return {c::TableCapability::BATCH_READ};
    return {};
}
execution::PlanningBorrow<const c::ScanBuilder> NativeQueryTable::new_scan_builder(const c::CaseInsensitiveStringMap &options) const {
    auto provider = read_builder();
    if (!provider) throw c::UnsupportedScanPath("NativeQueryTable read provider unavailable");
    auto builder = provider(relation(), options);
    if (!builder) throw c::UnsupportedScanPath("NativeQueryTable read provider returned null ScanBuilder");
    return builder;
}
std::vector<c::Column::Ptr> NativeQueryTable::columns() const {
    auto access = execution::CurrentAccess::get();
    std::vector<c::Column::Ptr> columns;
    for (const auto &column : relation().definition.schema)
        columns.push_back(c::Column::create(access, column.name, c::AnnotatedType(decode_duckdb_type(column.type)), column.nullable));
    return columns;
}
c::PlanSchema NativeQueryTable::schema() const { return c::CatalogV2Util::v2_columns_to_struct_type(columns()); }
c::LogicalPlan::Ptr build_catalyst_query(d::Connection &connection, const NativeQuery &query,
        NativeQueryTable::ReadBuilder read_builder) {
    size_t expanded_entries=0;
    BoundValues values;
    return Builder(connection, std::move(read_builder),expanded_entries,values).build(query);
}
c::LogicalPlan::Ptr build_catalyst_query(NativePlanningConnection connection, const NativeQuery &query,
        NativeQueryTable::ReadBuilder read_builder) {
    require(bool(connection),"Catalyst bound ingress requires its controlled native Connection");
    auto access=execution::CurrentAccess::get();
    auto values=c::NodeFactory<NativeInlineTableEvaluator>::make(access,connection);
    size_t expanded_entries=0;
    BoundValues templates;
    return Builder(*connection.get(),std::move(read_builder),expanded_entries,templates,values).build(query);
}

}
