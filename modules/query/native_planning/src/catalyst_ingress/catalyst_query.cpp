#include "catalyst_query_builder.hpp"
#include "catalyst_integer_series.hpp"
#include "lemo/duckdb/builtin_identity.hpp"
#include <duckdb/catalog/catalog.hpp>
#include <duckdb/catalog/catalog_entry/table_function_catalog_entry.hpp>
#include <duckdb/function/table_function.hpp>
#include <duckdb/main/connection.hpp>
#include "lemo/duckdb/binding_environment.hpp"
#include <unordered_set>
#include "lemo/catalyst/plans/logical/data_source_scan_relation.hpp"
#include <algorithm>
#include "lemo/catalyst/expressions/grouping.hpp"
#include "lemo/native_planning/catalyst_query.hpp"
#include "lemo/native_planning/fixed_scan.hpp"
#include "lemo/catalyst/connector/write/row_level_operation_table.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include "lemo/native_planning/catalyst_type_coercion.hpp"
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
using catalyst_ingress_detail::QueryBindings;
using catalyst_ingress_detail::Builder;
using catalyst_ingress_detail::require;
c::LogicalPlan::Ptr build_catalyst_range(d::Connection &connection,const c::Expression::Children &arguments) {
    auto access=execution::CurrentAccess::get();
    class NativeRangeAdapter final : public c::RangeExpressionAdapter {
    public:
        explicit NativeRangeAdapter(d::Connection &connection)
            : connection_(connection), compiler_(connection,c::AttributeSeq({})) {}
        std::optional<d::Value> cast_and_evaluate(c::Expression::Ptr argument,const d::LogicalType &target) const override {
            // Retain the established DuckDB computation/type-policy boundary.
            // Literal privileges are checked before evaluation, not inferred
            // from the value of an arbitrary foldable expression.
            if(!can_implicitly_cast_native_operand(connection_,argument,target)) return std::nullopt;
            if(!argument->data_type().EqualsIncludingCollation(target)) {
                auto access=c::CurrentAccess::get();
                argument=compiler_.bind_cast(c::NodeFactory<c::Cast>::make(access,argument,target));
            }
            return compiler_.evaluate_constant(argument);
        }
    private:
        d::Connection &connection_;
        CatalystExpressionCompiler compiler_;
    };
    const NativeRangeAdapter adapter(connection);
    return c::Range::from_expressions(access,arguments,&adapter);
}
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
    const auto &definition = relation().definition;
    // Field-ID binding checks presence and type, but does not establish
    // non-nullness of the values in the selected files.
    const bool mapped_parquet = !definition.parquet_read_schema.empty();
    for (const auto &column : definition.schema)
        columns.push_back(c::Column::create(access, column.name,
            c::AnnotatedType(decode_duckdb_type(column.type)), column.nullable || mapped_parquet));
    return columns;
}
c::PlanSchema NativeQueryTable::schema() const { return c::CatalogV2Util::v2_columns_to_struct_type(columns()); }
NativeRowLevelQueryTable::GCArgs NativeRowLevelQueryTable::prepare(c::PlanningOwnerAccess &access,
        BoundRelation relation, ReadBuilder read, OperationBuilder operation) {
    if (!relation.definition.snapshot || !read || !operation)
        throw std::invalid_argument("row-level table requires its pinned source, scan and operation providers");
    return {NativeQueryTable::prepare(access, std::move(relation), read),
        c::PlanningFields<Stored>(std::make_tuple(c::FieldCodec<OperationBuilder>::store(access, operation)))};
}
c::connector::RowLevelOperationBuilder::Ptr NativeRowLevelQueryTable::new_row_level_operation_builder(
        c::connector::RowLevelOperationInfo::Ptr info) const {
    if (!info) throw std::invalid_argument("row-level operation requires command information");
    auto access = c::CurrentAccess::get();
    const auto provider = c::FieldRead<Stored>::read(access, builder_.get<0>());
    auto result = provider(relation(), info);
    if (!result) throw std::logic_error("row-level provider returned no operation builder");
    return result;
}
execution::PlanningBorrow<const NativeQueryTable> native_scan_source(c::Table::Ptr table) {
    auto access = c::CurrentAccess::get();
    if (const auto operation = access.cast<const c::connector::RowLevelOperationTable>(table)) {
        if (access.cast<const c::connector::SupportsDelta>(operation->operation())) return {};
        return access.cast<const NativeRowLevelQueryTable>(operation->table());
    }
    return access.cast<const NativeQueryTable>(table);
}
namespace {
void check_query_dialect(d::Connection &connection, const NativeQuery &query) {
    const auto policy = query.resolve_policy();
    require(policy.profile.id == binding_dialect(connection),
        "Catalyst query dialect does not match the binding connection");
    // A plan without function snapshots still has to honor the session mapping.
    check_native_binding_environment(connection, policy.division);
}
}
c::LogicalPlan::Ptr build_catalyst_query(d::Connection &connection, const NativeQuery &query,
        NativeQueryTable::ReadBuilder read_builder) {
    check_query_dialect(connection, query);
    QueryBindings bindings;
    return Builder(connection, std::move(read_builder), bindings).build(native_query_detail::CheckedRead(query));
}
static c::LogicalPlan::Ptr build_bound_query(NativePlanningConnection connection,
        const native_query_detail::CheckedRead &checked, NativeQueryTable::ReadBuilder read_builder,
        const TableCatalog *fixed) {
    require(bool(connection),"Catalyst bound ingress requires its controlled native Connection");
    check_query_dialect(*connection.get(), checked.query());
    auto access=execution::CurrentAccess::get();
    auto values=c::NodeFactory<NativeInlineTableEvaluator>::make(access,connection);
    QueryBindings bindings;
    bindings.fixed = fixed;
    return Builder(*connection.get(), std::move(read_builder), bindings, values).build(checked);
}

c::LogicalPlan::Ptr build_catalyst_query(NativePlanningConnection connection, const NativeQuery &query,
        NativeQueryTable::ReadBuilder read_builder) {
    return build_bound_query(std::move(connection), native_query_detail::CheckedRead(query),
                             std::move(read_builder), nullptr);
}

c::LogicalPlan::Ptr NativeFixedCatalogValue::build_query(NativePlanningConnection connection,
        const native_query_detail::CheckedRead &checked, NativeFixedSplitProvider split, bool share_fixed_scans,
        NativeFixedPartitionCatalog partitions) const {
    auto access = execution::CurrentAccess::get();
    auto builder = read_builder(access, std::move(split), share_fixed_scans, std::move(partitions));
    return build_bound_query(std::move(connection), checked, std::move(builder), &get());
}

}

namespace lemo::catalyst_ingress_detail {
namespace {
void qualify_integer_series_builtin(d::Connection &connection) {
    const auto &expected=fixed_integer_series_identity();
    connection.context->RunFunctionInTransaction([&] {
        auto &entry=d::Catalog::GetEntry<d::TableFunctionCatalogEntry>(*connection.context,"system","main","generate_series");
        const auto actual=entry.functions.GetFunctionByArguments(*connection.context,d::vector<d::LogicalType>(3,d::LogicalType::BIGINT));
        // Native equality covers the complete callback/signature/flag domain;
        // parallelism is deliberately compared too (not included by native ==).
        require(entry.internal && *actual==expected && actual->parallelism==expected.parallelism &&
            actual->in_out_function && actual->init_local,
            "integer series Generator requires its fixed native in-out builtin identity");
    });
}
}
c::PlanningBorrow<const c::Generator> bind_integer_series_generator(d::Connection &connection,c::Expression::Children arguments,bool ordinality,bool fixed_from,bool project_set,bool lateral_ordinal) {
    qualify_integer_series_builtin(connection);
    auto access=execution::CurrentAccess::get();
    const auto result=c::NodeFactory<c::NativeIntegerSeriesGenerator>::make(access,std::move(arguments),ordinality,fixed_from,project_set,lateral_ordinal);
    require(result->resolved(),"integer series Generator requires resolved plain BIGINT arguments");
    return result;
}
bool is_integer_series_generator(const c::Generator &generator) {
    return dynamic_cast<const c::NativeIntegerSeriesGenerator *>(&generator)!=nullptr;
}
void qualify_integer_series_generate(d::Connection &connection,const c::Generate &generate) {
    const auto *generator=dynamic_cast<const c::NativeIntegerSeriesGenerator *>(&*generate.generator());
    require(generator && generate.resolved() && !generate.outer() &&
        generate.generator_output().size()==(generator->ordinality()?2u:1u),"integer series Generate requires its resolved inner provider schema");
    const auto output=generate.generator_output();
    for(size_t i=0;i<output.size();++i) {
        require(output[i]->data_type()==d::LogicalType::BIGINT && !output[i]->type_annotations() && !output[i]->nullable(),
            "integer series Generate requires native non-NULL BIGINT outputs");
        if(i)require(output[i]->expr_id()!=output[0]->expr_id(),"integer series ordinal output identity overlaps its value");
        for(const auto &input:generate.child()->output())require(input->expr_id()!=output[i]->expr_id(),
            "integer series Generate output identity overlaps its input");
    }
    qualify_integer_series_builtin(connection);
}
} // namespace lemo::catalyst_ingress_detail
