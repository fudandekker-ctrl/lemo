#include "catalyst_query_builder.hpp"
#include "catalyst_integer_series.hpp"
#include "lemo/duckdb/builtin_identity.hpp"
#include <duckdb/catalog/catalog.hpp>
#include <duckdb/catalog/catalog_entry/table_function_catalog_entry.hpp>
#include <duckdb/function/table_function.hpp>
#include <duckdb/main/connection.hpp>
#include <unordered_set>
#include "lemo/catalyst/plans/logical/data_source_v2_scan_relation.hpp"
#include <algorithm>
#include "lemo/catalyst/expressions/grouping.hpp"
#include "lemo/native_planning/catalyst_query.hpp"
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
namespace lemo::catalyst {
namespace {
// An internal provider of the existing Spark Generator contract. Only the
// three traced expression children enter the graph, never a native function,
// Connection, bind data, evaluator, iterator, callback or generated row.
class NativeIntegerSeriesGenerator final : public Generator {
    using Fields=PlanningFields<std::vector<cppgc::Member<const Expression>>,bool>;
    struct GCArgs { PreparedOrigin origin; Fields fields; };
    friend struct NodeFactory<NativeIntegerSeriesGenerator>;
    static GCArgs prepare(PlanningOwnerAccess &access,Children arguments,bool ordinality) {
        if(arguments.size()!=3)throw std::invalid_argument("integer series Generator requires three BIGINT arguments");
        auto origin=capture_origin();std::vector<cppgc::Member<const Expression>> stored;
        for(const auto &argument:arguments) {
            if(!argument)throw std::invalid_argument("null integer series Generator argument");
            stored.push_back(access.member(argument));
        }
        return {std::move(origin),Fields(std::make_tuple(std::move(stored),ordinality))};
    }
public:
    NativeIntegerSeriesGenerator(PlanningOwnerAccess &access,GCArgs &&args) noexcept
        : Generator(access,std::move(args.origin)),fields_(std::move(args.fields)) {}
    PlanningChildrenView<const Expression> children() const override { return member_view(fields_.get<0>()); }
    void Trace(cppgc::Visitor *visitor) const override { Generator::Trace(visitor);fields_.Trace(visitor); }
    TypeCheckResult check_input_data_types() const override {
        for(const auto &argument:children())if(!argument->resolved() || argument->data_type()!=duckdb::LogicalType::BIGINT ||
                argument->type_annotations() || argument->data_type().HasAlias() || argument->data_type().HasExtensionInfo())
            return {TypeCheckResult::Kind::DataTypeMismatch,"integer series Generator requires resolved plain BIGINT arguments",{}};
        return {};
    }
    bool ordinality() const {return fields_.get<1>();}
    duckdb::LogicalType element_schema() const override {
        if(ordinality())return duckdb::LogicalType::STRUCT({{"value",duckdb::LogicalType::BIGINT},{"ordinality",duckdb::LogicalType::BIGINT}});
        return duckdb::LogicalType::STRUCT({{"value",duckdb::LogicalType::BIGINT}});
    }
    TypeAnnotationsPtr element_schema_annotations() const override {
        if(ordinality())return TypeAnnotations::struct_type(element_schema(),{{"value",duckdb::LogicalType::BIGINT,false,{},{}},{"ordinality",duckdb::LogicalType::BIGINT,false,{},{}}});
        return TypeAnnotations::struct_type(element_schema(),{{"value",duckdb::LogicalType::BIGINT,false,{},{}}});
    }
    bool throwable() const override { return true; } // Zero step/row-domain errors remain demand-driven.
    std::string node_name() const override { return "NativeIntegerSeries"; }
    std::string arg_string(int32_t max_fields) const override {
        std::string result=ordinality()?"ordinality=true;":"";
        for(size_t i=0;i<children().size() && i< lemo::catalyst::diagnostic_field_count(max_fields);++i){if(i)result+=",";result+=children()[i]->simple_string(max_fields);}
        return result;
    }
    std::string code_arguments() const override { return arg_string(3); }
    JsonFields json_fields() const override { return {}; }
protected:
    Ptr copy_with_children(Children arguments) const override {
        auto access=CurrentAccess::get();return NodeFactory<NativeIntegerSeriesGenerator>::make(access,std::move(arguments),ordinality());
    }
    bool same_parameters(const Expression &other) const override { return ordinality()==dynamic_cast<const NativeIntegerSeriesGenerator &>(other).ordinality(); }
    size_t parameter_hash() const override { return ordinality()?1:0; }
private:
    const Fields fields_;
};
} // namespace
} // namespace lemo::catalyst

namespace lemo {
namespace c=catalyst;
namespace d=duckdb;
using catalyst_ingress_detail::BoundValues;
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
c::PlanningBorrow<const c::Generator> bind_integer_series_generator(d::Connection &connection,c::Expression::Children arguments,bool ordinality) {
    qualify_integer_series_builtin(connection);
    auto access=execution::CurrentAccess::get();
    const auto result=c::NodeFactory<c::NativeIntegerSeriesGenerator>::make(access,std::move(arguments),ordinality);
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
