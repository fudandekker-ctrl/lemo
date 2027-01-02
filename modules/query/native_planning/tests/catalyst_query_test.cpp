#include "gtest_runner.hpp"
#include "scalar_contract_cases.hpp"
#include "../src/catalyst_binding/scalar_arguments.hpp"
#include "../src/catalyst_binding/scalar_behavior.hpp"
#include "lemo/catalyst/optimizer/constant_folding.hpp"
#include "lemo/catalyst/optimizer/null_propagation.hpp"
#include "lemo/native_planning/planning_connection.hpp"
#include "../src/shared/scalar_signature.hpp"
#include "../src/catalyst_ingress/catalyst_integer_series.hpp"
#include "lemo/duckdb/builtin_identity.hpp"
#include "lemo/duckdb/binding_environment.hpp"
#include "lemo/duckdb/semantic.hpp"
#include "lemo/native_planning/query.hpp"
#include <duckdb/common/enums/dialect_compatibility_mode.hpp>
#include <duckdb/common/string_util.hpp>
#include <map>
#include <duckdb/execution/expression_executor.hpp>
#include <duckdb/main/client_context.hpp>
#include "lemo/catalyst/expressions/replicate_rows.hpp"
#include "lemo/catalyst/expressions/math_expressions.hpp"
#include "lemo/duckdb/types.hpp"
#include "lemo/native_planning/catalyst_query.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include "lemo/native_planning/catalyst_callable.hpp"
#include "lemo/native_planning/scalar_selection.hpp"
#include "lemo/native_planning/catalyst_type_coercion.hpp"
#include "lemo/native_planning/catalyst_least.hpp"
#include "lemo/catalyst/expressions/apply_function_expression.hpp"
#include "lemo/catalyst/expressions/regexp_expressions.hpp"
#include "lemo/catalyst/expressions/string_expressions.hpp"
#include "lemo/catalyst/expressions/collection_operations.hpp"
#include "lemo/native_planning/catalyst_local_relation.hpp"
#include "lemo/catalyst/expressions/arithmetic.hpp"
#include "lemo/catalyst/expressions/bitwise_expressions.hpp"
#include "lemo/catalyst/expressions/grouping.hpp"
#include "lemo/catalyst/expressions/datetime_expressions.hpp"
#include "lemo/native_planning/catalyst_arithmetic.hpp"
#include "lemo/execution/native_preparations.hpp"
#include "lemo/execution/basic_physical_operators.hpp"
#include "lemo/execution/range_exec.hpp"
#include "lemo/execution/sort_exec.hpp"
#include "lemo/execution/limit.hpp"
#include "lemo/catalyst/plans/logical/range.hpp"
#include "lemo/native_planning/catalyst_aggregate.hpp"
#include "lemo/native_planning/catalyst_aggregate_window.hpp"
#include "lemo/native_planning/catalyst_optimizer_read.hpp"
#include "lemo/native_planning/catalyst_analyzer_read.hpp"
#include "lemo/native_planning/catalyst_ranking_window.hpp"
#include "lemo/catalyst/expressions/collation_key.hpp"
#include "lemo/native_planning/catalyst_bound_value_window.hpp"
#include "lemo/native_planning/catalyst_value_window.hpp"
#include "lemo/catalyst/expressions/nth_value.hpp"
#include "lemo/native_planning/fixed_scan.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/catalyst/plans/logical/data_source_relation.hpp"
#include "lemo/catalyst/analysis/check_analysis.hpp"
#include "lemo/catalyst/analysis/resolved_inline_table.hpp"
#include "lemo/catalyst/analysis/eliminate_subquery_aliases.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/expressions/coalesce.hpp"
#include "lemo/catalyst/expressions/conditional_expressions.hpp"
#include "lemo/catalyst/expressions/scalar_subquery.hpp"
#include "lemo/catalyst/expressions/lateral_subquery.hpp"
#include "lemo/catalyst/analysis/unresolved_attribute.hpp"
#include "lemo/catalyst/expressions/exists.hpp"
#include "lemo/catalyst/expressions/in_subquery.hpp"
#include "lemo/catalyst/expressions/in.hpp"
#include "lemo/catalyst/expressions/null_expressions.hpp"
#include "lemo/catalyst/expressions/boolean_expressions.hpp"
#include "lemo/catalyst/optimizer/pull_out_grouping_expressions.hpp"
#include "lemo/catalyst/optimizer/replace_expressions.hpp"
#include "lemo/catalyst/optimizer/inline_cte.hpp"
#include "lemo/catalyst/optimizer/eliminate_limits.hpp"
#include "lemo/catalyst/optimizer/eliminate_offsets.hpp"
#include "lemo/catalyst/optimizer/limit_push_down.hpp"
#include <limits>
#include <cmath>
#include <duckdb/planner/expression/expression_barrier.hpp>
#include "lemo/duckdb/expression_definition.hpp"
#include "lemo/sql/internal/sql_conf.hpp"
#include <algorithm>
#include <atomic>
#include <unordered_set>
#include "../../../../tests/native_query_fixture.hpp"
#include "../../../../tests/planning_fixture.hpp"
#include <duckdb.hpp>
#include <duckdb/parser/parser.hpp>
#include <duckdb/planner/binder.hpp>
#include <duckdb/planner/expression_binder.hpp>
#include <duckdb/planner/expression/bound_subquery_expression.hpp>
#include <duckdb/planner/expression/bound_case_expression.hpp>
#include <duckdb/planner/expression/bound_comparison_expression.hpp>
#include <duckdb/planner/expression/bound_function_expression.hpp>
#include <duckdb/planner/expression/bound_constant_expression.hpp>
#include <duckdb/planner/expression/bound_operator_expression.hpp>
#include <duckdb/planner/operator/logical_projection.hpp>
#include <duckdb/planner/planner.hpp>
#include <duckdb/planner/expression/bound_reference_expression.hpp>
#include <iostream>
#include <duckdb/main/settings.hpp>
namespace {
using namespace lemo;
namespace c=lemo::catalyst;
namespace d=duckdb;
using Access=execution::PlanningOwnerAccess;
using test::planning_node;
using test::planning_cast;
class ConfigurationRuntime final : public sql::internal::SQLConfRuntime {
public:
    bool is_scheduler_event_loop_thread() const override { return false; }
    bool is_testing() const override { return true; }
};
void check(bool value,const char *message) { if (!value) throw std::runtime_error(message); }
Expression integer_control(int32_t count) {
    BoundExpression value{ExpressionKind::Integer, {LogicalTypeId::Integer}, false};
    value.integer = count;
    return std::make_shared<const BoundExpression>(std::move(value));
}
template<class F> void rejects(F f,const std::string &fragment) {
    try { f(); } catch (const std::exception &error) { if(std::string(error.what()).find(fragment)!=std::string::npos)return;throw std::runtime_error("expected refusal containing "+fragment+": "+error.what()); }
    throw std::runtime_error("expected ingress refusal: "+fragment);
}
class SplitCounter final : public execution::PlanningHeapObject {
    using Fields=c::PlanningFields<size_t>;
    struct GCArgs { Fields fields; };
    friend struct lemo::catalyst::NodeFactory<SplitCounter>;
    static GCArgs prepare(Access &) { return {Fields(std::make_tuple(size_t{0}))}; }
public:
    SplitCounter(Access &access,GCArgs &&args) noexcept : PlanningHeapObject(access),fields_(std::move(args.fields)) {}
    void increment() const { ++fields_.get<0>(); }
    size_t value() const { return fields_.get<0>(); }
    void Trace(cppgc::Visitor *visitor) const override { fields_.Trace(visitor); }
private:
    mutable Fields fields_;
};
using SplitClosure=c::PlanningClosure<std::vector<physical::PhysicalSourcePartition>(physical::SourcePartitionDomain)>;
using SplitCaptures=std::tuple<execution::PlanningBorrow<const SplitCounter>>;
c::LogicalPlan::Ptr build_readable_query(d::Connection &connection,const NativeQuery &query) {
    TableCatalog fixed;
    for(const auto &relation:query.relational->relations)fixed.emplace(relation.table,relation.definition);
    auto access=execution::CurrentAccess::get();
    return build_catalyst_query(connection,query,make_native_fixed_read_builder(access,std::move(fixed)));
}
c::LogicalPlan::Ptr admitted_scalar_query(d::Connection &connection, const NativeQuery &query,
        std::string *bindings = nullptr) {
    auto plan=build_readable_query(connection,query);
    validate_native_analyzer_read_plan(connection,plan);
    validate_native_optimizer_read_plan(connection, plan, c::OptimizerReadPhase::Before, {}, bindings);
    return plan;
}
// Keep Filter/Sort/Project intact while supplying already admitted scan slots.
c::LogicalPlan::Ptr with_admitted_scan_fixture(const c::LogicalPlan::Ptr &plan) {
    const auto validation_plan = plan->transform_down([](const c::LogicalPlan::Ptr &node) -> std::optional<c::LogicalPlan::Ptr> {
        const auto alias = planning_cast<const c::SubqueryAlias>(node);
        if (!alias || !planning_cast<const c::DataSourceRelation>(alias->child())) return {};
        return planning_node<c::LocalRelation>(alias->output());
    });
    check(validation_plan != plan, "fixture replaces its raw scan for post-optimizer validation");
    auto access = execution::CurrentAccess::get();
    return c::NodeFactory<c::EliminateSubqueryAliases>::make(access)->apply(validation_plan);
}
// Exercise the post-optimizer expression gate with its input already admitted.
c::LogicalPlan::Ptr post_optimizer_validation_projection(const c::LogicalPlan::Ptr &plan) {
    const auto project = planning_cast<const c::Project>(plan);
    check(bool(project), "post-optimizer expression validation requires the original projection");
    const auto input = planning_node<c::LocalRelation>(project->child()->output());
    return planning_node<c::Project>(project->project_list().to_vector(), input);
}
void prepared_fixed_projection_closure(d::Connection &connection) {
    const LogicalSchema schema{{7,"key",{LogicalTypeId::BigInt},false},{31,"value",{LogicalTypeId::Varchar},true}};
    TableDefinition fixed({"prepared-source-must-not-open.parquet"},schema);
    fixed.snapshot=SourceSnapshot{"prepared-fixed",4,"hdfs://fixed/metadata-4.json",23};
    auto query=test::scan_query_fixture("prepared_source",fixed);
    auto key=test::query_column(query,1,"key"),value=test::query_column(query,1,"value");
    test::query_outputs(query,{{"renamed",value},{"key_again",key},{"duplicate_occurrence",value}});
    auto access=execution::CurrentAccess::get();
    auto splits=planning_node<SplitCounter>();
    auto split=SplitClosure::make(access,std::make_tuple(splits),
        [](Access &,const SplitCaptures &captures,physical::SourcePartitionDomain domain) {
            std::get<0>(captures)->increment();return physical::fixed_source_domain_partitions(domain);
        });
    auto provider=make_native_fixed_read_builder(access,TableCatalog{{"prepared_source",fixed}},split);
    c::Origin origin;origin.line=314;origin.object_name=std::u16string(2048,u'F');
    c::LogicalPlan::Ptr logical;
    c::CurrentOrigin::with_origin(origin,[&]{logical=build_catalyst_query(connection,query,provider);});
    auto project=planning_cast<const c::Project>(logical);
    auto alias=project?planning_cast<const c::SubqueryAlias>(project->child()):execution::PlanningBorrow<const c::SubqueryAlias>{};
    auto relation=alias?planning_cast<const c::DataSourceRelation>(alias->child()):execution::PlanningBorrow<const c::DataSourceRelation>{};
    check(project && alias && relation && splits->value()==0,"actual fixed-source parser produces the permanent prepared source-to-Project closure without reading/splitting");
    const auto fields=relation->output(),qualified=alias->output(),output=project->output();
    check(fields.size()==2 && fields.at(0)->name()=="key" && !fields.at(0)->nullable() && fields.at(1)->nullable() &&
        qualified.at(0)->expr_id()==fields.at(0)->expr_id() && qualified.at(0)->qualifier()==std::vector<std::string>({alias->alias()}),
        "prepared fixed source retains typed/nullability fields and actual SubqueryAlias qualifier identity");
    check(project->origin().line==314 && alias->origin().line==314 && relation->origin().line==314 &&
        fields.at(0)->origin().object_name==origin.object_name && project->project_list()[0]->origin().line==314,
        "all actual source/AttributeReference/Alias/Project constructors capture the parser Origin");
    auto first=planning_cast<const c::Alias>(project->project_list()[0]);
    auto repeated=planning_cast<const c::Alias>(project->project_list()[2]);
    check(first && repeated && first->expr_id()!=repeated->expr_id() && first->child()->semantic_equals(*repeated->child()) &&
        first->to_attribute()->expr_id()==first->expr_id() && output.at(0)->nullable() && !output.at(1)->nullable() &&
        c::same_type_annotations(output.at(0)->type_annotations(),fields.at(1)->type_annotations()),
        "separate parser projection occurrences keep fresh Alias identities and native annotations");
    auto native=CatalystExpressionCompiler(connection,c::AttributeSeq(qualified)).compile(first->child());
    check(native && native->GetReturnType()==d::LogicalType::VARCHAR,"actual native reference compiler consumes the prepared Alias child");
    const c::TreeNodeTag<int> tag{"prepared_fixed_projection"};project->set_tag_value(tag,9);
    auto cloned=planning_cast<const c::Project>(project->clone());
    check(cloned && cloned->get_tag_value(tag)==9 && cloned->origin().line==314 && cloned->child()!=project->child() &&
        cloned->project_list().size()==project->project_list().size() &&
        std::equal(cloned->project_list().begin(),cloned->project_list().end(),project->project_list().begin()) && cloned->output().at(0)->expr_id()==output.at(0)->expr_id(),
        "actual closure clone retains project occurrence IDs/tags while deep-copying ordinary children");
    check(project->canonicalized()==project->canonicalized() && project->canonicalized()->is_canonicalized_plan() &&
        !project->is_canonicalized_plan(),"actual fixed projection closure retains canonical publication semantics");
    auto malformed=query;malformed.native_blocks[0].output_schema[0].name="inconsistent";
    // The production signature validator checks the name before Catalyst nodes
    // are built; its diagnostic prints both equal types for this name mismatch.
    rejects([&]{build_catalyst_query(connection,malformed,provider);},
        "native query values: native projection signature column=1 expression=VARCHAR output=VARCHAR");
    auto recovered=planning_cast<const c::Project>(build_catalyst_query(connection,query,provider));
    check(recovered && recovered->output().size()==3 && recovered->output().at(0)->expr_id()!=output.at(0)->expr_id() && splits->value()==0,
        "native ingress signature failure leaves subsequent real source-to-Project construction usable");
}
void grouping_lp_ingress(d::Connection &connection) {
    const TableDefinition source({},{{7,"k",{LogicalTypeId::BigInt},false},{31,"v",{LogicalTypeId::BigInt},true},{63,"extra",{LogicalTypeId::BigInt},true}});
    auto query=test::scan_query_fixture("grouping_lp",source);
    const auto key=test::query_column(query,1,"k"),value=test::query_column(query,1,"v");
    auto &block=query.native_blocks[0];block.aggregation=true;block.groups={key,value};
    block.grouping_sets={{1},{0,1},{1},{}};
    block.aggregates={{"count_star",{LogicalTypeId::BigInt},{},false,{}}};
    BoundExpression marker{ExpressionKind::Scalar,{LogicalTypeId::Integer},false};marker.name="__lemo_native_grouping";marker.children={key,value};
    const auto mask=std::make_shared<const BoundExpression>(marker);
    const auto count=test::aggregate_reference({LogicalTypeId::BigInt},1,false);
    block.having=comparison_expression("=",mask,integer_expression(0));block.order={{mask,false,false}};
    test::query_outputs(query,{{"mask",mask},{"n",count}});
    const auto find_aggregate=[](const c::LogicalPlan::Ptr &plan) {
        execution::PlanningBorrow<const c::Aggregate> result;
        plan->foreach([&](const c::LogicalPlan::Ptr &node) {if(const auto aggregate=planning_cast<const c::Aggregate>(node))result=aggregate;});
        return result;
    };
    const auto plan=build_readable_query(connection,query);const auto aggregate=find_aggregate(plan);
    check(aggregate && aggregate->grouping_expressions().size()==1,"grouping analytics remains one standard Aggregate descriptor");
    const auto sets=planning_cast<const c::GroupingSets>(aggregate->grouping_expressions().at(0));
    check(sets && sets->group_by_exprs().size()==2 && sets->selected_group_by_exprs().size()==4,
        "declared grouping tuple and every duplicate/empty selected set are retained");
    const auto groups=sets->group_by_exprs();
    const auto selected=sets->selected_group_by_exprs();
    check(groups.at(0)->semantic_equals(*aggregate->child()->output().at(0)) &&
        selected.at(0).at(0)->semantic_equals(*groups.at(1)) && selected.at(2).at(0)->semantic_equals(*groups.at(1)) && selected.at(3).empty(),
        "first omitted key does not reorder declared grouping keys or collapse duplicate sets");
    c::AttributePtr first_bit,last_bit;
    for(const auto &output:aggregate->aggregate_expressions()) {
        const auto alias=planning_cast<const c::Alias>(output);
        const auto grouping=alias?planning_cast<const c::Grouping>(alias->child()):execution::PlanningBorrow<const c::Grouping>{};
        if(grouping && grouping->child()->semantic_equals(*groups.at(0)))first_bit=alias->to_attribute();
        if(grouping && grouping->child()->semantic_equals(*groups.at(1)))last_bit=alias->to_attribute();
    }
    bool bit_order=false;
    plan->foreach([&](const c::LogicalPlan::Ptr &node) {
        for(const auto &expression:node->expressions())expression->foreach([&](const c::Expression::Ptr &child) {
            if(const auto bits=planning_cast<const c::BitwiseOr>(child)) {
                const auto shift=planning_cast<const c::ShiftLeft>(bits->left());
                if(shift && first_bit && last_bit)bit_order=bit_order ||
                    (shift->left()->semantic_equals(*first_bit) && bits->right()->semantic_equals(*last_bit));
            }
        });
    });
    check(bit_order && plan->output().at(0)->data_type()==d::LogicalType::INTEGER,
        "PG GROUPING combines earlier arguments as high bits and exports INTEGER");
    auto key_only=query;key_only.native_blocks[0].aggregates.clear();key_only.native_blocks[0].having={};
    test::query_outputs(key_only,{{"mask",mask}});
    check(bool(find_aggregate(build_readable_query(connection,key_only))),"grouping sets do not require a synthetic aggregate call");
    auto ordinary=key_only;ordinary.native_blocks[0].grouping_sets.clear();
    const auto ordinary_aggregate=find_aggregate(build_readable_query(connection,ordinary));
    bool ordinary_grouping=false;
    for(const auto &expression:ordinary_aggregate->expressions())expression->foreach([&](const c::Expression::Ptr &node) {
        ordinary_grouping=ordinary_grouping || bool(planning_cast<const c::Grouping>(node));
    });
    check(ordinary_aggregate->resolved() && !ordinary_grouping,"ordinary GROUP BY supplies zero grouping bits without a grouping-set placeholder");
    auto global=query;auto &global_block=global.native_blocks[0];global_block.groups.clear();global_block.grouping_sets.clear();
    global_block.aggregates.clear();global_block.order.clear();global_block.having=comparison_expression("=",integer_expression(1),integer_expression(1));
    test::query_outputs(global,{{"constant",integer_expression(42)}});
    const auto global_aggregate=find_aggregate(build_readable_query(connection,global));
    check(global_aggregate && global_aggregate->grouping_expressions().empty() && global_aggregate->aggregate_expressions().empty(),
        "HAVING without keys/functions retains the standard global aggregate domain");
    auto invalid=query;auto wrong=std::make_shared<BoundExpression>(marker);wrong->children={test::query_column(query,1,"extra")};
    test::query_outputs(invalid,{{"bad",wrong}});
    rejects([&]{build_readable_query(connection,invalid);},"not its grouping key");
}
void pg_values_division_binding(d::Connection &owner) {
    d::Connection connection(*owner.context->db);
    NativeQuery query;
    query.native_root = 1;
    query.relational = LogicalPlan{};
    query.dialect = NativeQueryDialect::Postgres174V1;
    configure_native_query_dialect(connection, query);
    NativeQueryInput input;
    input.kind = NativeQueryInputKind::Values;
    input.alias = "v";
    input.schema = {{1, "n", {LogicalTypeId::Double}, true}};
    NativeQueryBlock block;
    block.inputs = {input};
    block.joins = {{1, 0, 0, NativeJoinKind::Inner, {}}};
    block.join_root = 1;
    block.projections = {{"n", bind_column(1, "v", input.schema, "n")}};
    block.output_schema = input.schema;
    query.native_blocks = {block};
    auto build = [&](LogicalTypeId hint) {
        BoundExpression divide{ExpressionKind::Divide, {hint}, true};
        divide.children = {integer_control(3), integer_control(2)};
        query.native_blocks[0].inputs[0].rows = {{std::make_shared<const BoundExpression>(std::move(divide))}};
        return build_catalyst_query(connection, decode_native_query(encode_native_query(query)));
    };
    // A cast to the final column type must not mask a stale operator signature.
    rejects([&] { build(LogicalTypeId::Integer); }, "bound DOUBLE");
    const auto plan = build(LogicalTypeId::Double);
    const auto project = planning_cast<const c::Project>(plan);
    ASSERT_TRUE(project);
    const auto alias = planning_cast<const c::SubqueryAlias>(project->child());
    ASSERT_TRUE(alias);
    const auto table = planning_cast<const c::ResolvedInlineTable>(alias->child());
    ASSERT_TRUE(table);
    const auto bound = planning_cast<const c::Divide>(table->rows().at(0).at(0));
    ASSERT_TRUE(bound && bound->binding_matches_input());
    CatalystExpressionCompiler compiler(connection, c::AttributeSeq({}));
    EXPECT_EQ(compiler.evaluate_constant(bound), d::Value::DOUBLE(1.5));
}

void values_lp_ingress(d::Connection &connection) {
    NativeQuery query;query.native_root=1;query.relational=LogicalPlan{};
    NativeQueryInput input;input.kind=NativeQueryInputKind::Values;input.alias="v";
    input.schema={{7,"k",{LogicalTypeId::BigInt},false},{31,"n",{LogicalTypeId::BigInt},true}};
    input.rows={{integer_expression(5),null_expression({LogicalTypeId::BigInt})},
        {integer_expression(5),null_expression({LogicalTypeId::BigInt})},{integer_expression(9),integer_expression(3)}};
    NativeQueryBlock block;block.inputs={input};block.joins={{1,0,0,NativeJoinKind::Inner,{}}};block.join_root=1;
    block.projections={{"k",bind_column(1,"v",input.schema,"k")},{"n",bind_column(1,"v",input.schema,"n")}};
    block.output_schema={{1,"k",{LogicalTypeId::BigInt},false},{2,"n",{LogicalTypeId::BigInt},true}};
    query.native_blocks={block};
    const auto plan=build_catalyst_query(connection,query);
    const auto project=planning_cast<const c::Project>(plan);
    const auto alias=project?planning_cast<const c::SubqueryAlias>(project->child()):execution::PlanningBorrow<const c::SubqueryAlias>{};
    const auto table=alias?planning_cast<const c::ResolvedInlineTable>(alias->child()):execution::PlanningBorrow<const c::ResolvedInlineTable>{};
    check(table && plan->resolved() && table->rows().size()==3,"VALUES without an evaluator retains a standard inline-table LP");
    check(table->output().size()==2 && !table->output().at(0)->nullable() && table->output().at(1)->nullable(),"VALUES retains selected types and output nullability");
    check(table->rows().at(0).at(0)->fast_equals(*table->rows().at(1).at(0)) &&
        planning_cast<const c::Literal>(table->rows().at(0).at(1))->value().IsNull(),"VALUES preserves duplicates, NULL cells and row positions");
    auto marked = query;
    marked.dialect = NativeQueryDialect::Spark401V1;
    rejects([&] { build_catalyst_query(connection, marked); }, "query dialect does not match");
    const auto second=planning_cast<const c::Project>(build_catalyst_query(connection,query));
    check(second->child()->output().at(0)->expr_id()!=alias->output().at(0)->expr_id(),"separate VALUES occurrences do not share field identity");
    auto nullable=query;nullable.native_blocks[0].inputs[0].rows[0][0]=null_expression({LogicalTypeId::BigInt});
    check(build_catalyst_query(connection,nullable)->output().at(0)->nullable(),
        "unevaluated NULL cell must not publish a false non-nullable output fact");
    auto invalid=query;invalid.native_blocks[0].inputs[0].rows[0].pop_back();
    rejects([&]{build_catalyst_query(connection,invalid);},"VALUES row width");
    invalid=query;invalid.native_blocks[0].inputs[0].rows[0][0]=block.projections[0].expression;
    rejects([&]{build_catalyst_query(connection,invalid);},"native composition column scope");

    // PG permits a nonconstant scalar subquery in each VALUES row. Keep
    // each row in its own Project/OneRowRelation instead of extending the
    // source inline-table foldability contract or evaluating the subquery.
    NativeQuery nested;nested.native_root=2;nested.relational=LogicalPlan{};
    NativeQueryBlock sub;sub.parent=2;sub.projections={{"x",integer_expression(17)}};sub.output_schema={{1,"x",{LogicalTypeId::BigInt},false}};
    BoundExpression marker{ExpressionKind::Scalar,{LogicalTypeId::BigInt},true};marker.name="__lemo_native_subquery";marker.integer=1;
    NativeQueryInput rows;rows.kind=NativeQueryInputKind::Values;rows.alias="r";rows.schema={{7,"x",{LogicalTypeId::BigInt},true}};
    const auto value=std::make_shared<const BoundExpression>(marker);rows.rows={{value},{value}};
    NativeQueryBlock root;root.inputs={rows};root.joins={{1,0,0,NativeJoinKind::Inner,{}}};root.join_root=1;
    root.subqueries={{NativeQuerySubqueryKind::Scalar,1,{}}};root.projections={{"x",bind_column(1,"r",rows.schema,"x")}};root.output_schema={{1,"x",{LogicalTypeId::BigInt},true}};
    nested.native_blocks={sub,root};
    const auto dynamic=planning_cast<const c::Project>(build_catalyst_query(connection,nested));
    const auto dynamic_alias=planning_cast<const c::SubqueryAlias>(dynamic->child());
    const auto combined=planning_cast<const c::Union>(dynamic_alias->child());
    check(combined && combined->resolved() && combined->children().size()==2,"nonconstant VALUES uses duplicate-preserving standard Union");
    for(const auto &branch:combined->children()) {
        const auto row=planning_cast<const c::Project>(branch);
        check(row && planning_cast<const c::OneRowRelation>(row->child()),"each VALUES row keeps a one-row input domain");
        const auto cell=planning_cast<const c::Alias>(row->project_list()[0]);
        check(cell && planning_cast<const c::ScalarSubquery>(cell->child()),"VALUES subquery remains inside its row expression");
    }
}
void dialect_admission(d::Connection &owner) {
    d::Connection connection(*owner.context->db);
    NativeQuery query;
    query.relational = LogicalPlan{};
    query.native_root = 1;
    query.native_blocks.emplace_back();
    query.dialect = NativeQueryDialect::Postgres174V1;
    rejects([&] { build_catalyst_query(connection, query); }, "query dialect does not match");
    configure_native_query_dialect(connection, query);
    check(build_catalyst_query(connection, query)->resolved(), "PG accepts an empty projection");
    auto legacy = query;
    legacy.dialect = NativeQueryDialect::Unspecified;
    rejects([&] { build_catalyst_query(connection, legacy); }, "query dialect does not match");
    auto result = connection.Query("SET SESSION dialect_compatibility_mode='SPARK'");
    check(!result->HasError(), "change the backend mode after PG configuration");
    rejects([&] { build_catalyst_query(connection, query); }, "incompatible dialect setting");
    check(build_catalyst_query(owner, legacy)->resolved(), "a sibling session retains its original profile");

    d::Connection spark(*owner.context->db);
    query.dialect = NativeQueryDialect::Spark401V1;
    query.spark_ansi = false;
    configure_native_query_dialect(spark, query);
    freeze_native_binding_environment(spark);
    check(build_catalyst_query(spark, query)->resolved(), "non-ANSI query admitted on its own session");
    query.spark_ansi = true;
    rejects([&] { build_catalyst_query(spark, query); }, "incompatible division policy");
}
void zero_column_project(d::Connection &connection) {
    NativeQuery query;query.relational=LogicalPlan{};
    query.native_root=1;query.native_blocks.emplace_back();
    const auto wire=encode_native_query(query);
    check(encode_native_query(decode_native_query(wire))==wire,"zero-column query roundtrip");
    auto plan=build_catalyst_query(connection,query);
    const auto project=planning_cast<const c::Project>(plan);
    check(project && project->resolved() && project->output().empty() &&
        planning_cast<const c::OneRowRelation>(project->child()),"empty Project preserves OneRowRelation without a public dummy column");
    auto derived=query;derived.native_root=2;derived.native_blocks.emplace_back();
    NativeQueryInput input;input.query=1;input.alias="zero_width";
    derived.native_blocks[1].inputs={input};derived.native_blocks[1].joins={{1,0,0,NativeJoinKind::Inner,{}}};derived.native_blocks[1].join_root=1;
    check(build_catalyst_query(connection,derived)->resolved(),"zero-column derived input reaches LP");
    auto set=query;set.native_root=3;set.native_blocks.resize(3);
    set.native_blocks[2].kind=NativeQueryKind::UnionAll;set.native_blocks[2].left=1;set.native_blocks[2].right=2;
    const auto combined=build_catalyst_query(connection,set);
    check(combined->resolved() && combined->output().empty(),"zero-column UNION ALL retains both relational children");
    auto bad=query;bad.native_blocks[0].projections={{"unexpected",integer_expression(1)}};
    rejects([&]{build_catalyst_query(connection,bad);},"shape");
}
void scan_filter_project(d::Connection &connection) {
    LogicalSchema schema{{7,"k",{LogicalTypeId::BigInt},false},{31,"v",{LogicalTypeId::Varchar},true}};
    TableDefinition table({"must_not_be_opened.parquet"},schema);
    auto query=test::scan_query_fixture("physical_table",table);
    auto key=test::query_column(query,1,"k"),text=test::query_column(query,1,"v");
    query.native_blocks[0].filter=comparison_expression(">",key,integer_expression(2));
    test::query_outputs(query,{{"value_out",text},{"key_out",key},{"again",text}});
    auto first=build_catalyst_query(connection,query),second=build_catalyst_query(connection,query);
    auto project=planning_cast<const c::Project>(first);check(project && project->resolved(),"permanent Project is resolved without whole-query analysis");
    auto filter=planning_cast<const c::Filter>(project->child());check(bool(filter),"permanent Filter remains a real tree node");
    auto alias=planning_cast<const c::SubqueryAlias>(filter->child());check(bool(alias),"permanent relation alias");
    auto scan=planning_cast<const c::DataSourceRelation>(alias->child());check(bool(scan),"permanent DataSourceRelation, not temporary LP Scan");
    auto metadata=planning_cast<const NativeQueryTable>(scan->table());check(metadata && metadata->relation().table=="physical_table" && metadata->relation().definition.files.empty() && metadata->capabilities().empty(),"fixed metadata retained and no reader capability fabricated");
    check(filter->output().at(0)->expr_id()==alias->output().at(0)->expr_id() && project->output().at(0)->expr_id()!=project->output().at(2)->expr_id() && project->output().at(0)->expr_id()!=second->output().at(0)->expr_id(),"filter preserves IDs, PG targets and adapter invocations get fresh alias identities");
    const auto expressions=project->project_list();auto selected=planning_cast<const c::Alias>(expressions[0]);check(selected && selected->child()->references().contains(*alias->output().at(1)),"PG noncontiguous column ID selects actual second attribute without name rebinding");
    auto native=CatalystExpressionCompiler(connection,c::AttributeSeq(filter->output())).compile(selected->child());check(native && native->GetReturnType()==d::LogicalType::VARCHAR,"permanent reference is consumed by actual native compiler");
    rejects([&] { scan->compute_stats(c::StatisticsOptions{}); },"read provider unavailable");
    auto readable=planning_cast<const c::SupportsRead>(scan->table());
    check(bool(readable),"metadata implements the read contract without advertising an absent provider");
    rejects([&] { readable->new_scan_builder(scan->options()); },"read provider unavailable");
    auto malformed=query;auto changed=std::make_shared<BoundExpression>(*text);changed->column_id=999;test::query_outputs(malformed,{{"bad",changed}});rejects([&] { build_catalyst_query(connection,malformed); },"column");
    auto duplicates=query;test::query_outputs(duplicates,{{"duplicate",text},{"duplicate",key}});rejects([&] { build_catalyst_query(connection,duplicates); },"invalid/duplicate column");
    auto nary=query;auto conjunction=std::make_shared<BoundExpression>(*query.native_blocks[0].filter);conjunction->kind=ExpressionKind::And;conjunction->name.clear();conjunction->children={query.native_blocks[0].filter,query.native_blocks[0].filter,query.native_blocks[0].filter};nary.native_blocks[0].filter=conjunction;
    check(build_catalyst_query(connection,nary)->resolved(),"native n-ary AND retains its complete input domain");
    conjunction->children={query.native_blocks[0].filter};
    rejects([&] { build_catalyst_query(connection,nary); },"conjunction arity");
    auto scalar_query=query;test::query_outputs(scalar_query,{{"product",arithmetic_expression(ExpressionKind::Multiply,key,integer_expression(2))}});check(build_catalyst_query(connection,scalar_query)->resolved(),"native multiplication preserves bound projection scope");
    auto ordered=query;ordered.native_blocks[0].order.push_back({key,false,false});
    const auto sort=planning_cast<const c::Sort>(build_catalyst_query(connection,ordered));
    check(sort && sort->global() && sort->resolved() && planning_cast<const c::Project>(sort->child()),
        "scan/filter/project accepts ordinary global ORDER BY without LIMIT");
}
void terminal_clauses(d::Connection &connection) {
    const LogicalSchema schema{{7,"k",{LogicalTypeId::BigInt},true},{31,"v",{LogicalTypeId::BigInt},true}};
    auto query=test::scan_query_fixture("terminal_source",TableDefinition({},schema));
    const auto key=test::query_column(query,1,"k"),value=test::query_column(query,1,"v");
    // Two direct projections of one source value have distinct public ExprIds.
    // The second source value deliberately has a misleading output label.
    test::query_outputs(query,{{"k",value},{"chosen",key},{"again",key}});
    auto &block=query.native_blocks[0];block.has_slice=true;block.limit=5;block.offset=3;
    for(bool descending:{false,true})for(bool nulls_first:{false,true}) {
        block.order={{key,descending,nulls_first},{value,!descending,!nulls_first}};
        const auto plan=build_catalyst_query(connection,query);
        const auto global=planning_cast<const c::GlobalLimit>(plan);
        const auto local=global?planning_cast<const c::LocalLimit>(global->child()):execution::PlanningBorrow<const c::LocalLimit>{};
        const auto offset=local?planning_cast<const c::Offset>(local->child()):execution::PlanningBorrow<const c::Offset>{};
        const auto sort=offset?planning_cast<const c::Sort>(offset->child()):execution::PlanningBorrow<const c::Sort>{};
        const auto project=sort?planning_cast<const c::Project>(sort->child()):execution::PlanningBorrow<const c::Project>{};
        check(global && local && offset && sort && project && plan->resolved() && sort->global(),
            "PG terminal LP is GlobalLimit(LocalLimit(Offset(Sort(Project))))");
        const auto count=planning_cast<const c::Literal>(global->limit_expr());
        const auto local_count=planning_cast<const c::Literal>(local->limit_expr());
        const auto skip=planning_cast<const c::Literal>(offset->offset_expr());
        check(count && local_count && skip && count->data_type()==d::LogicalType::INTEGER &&
            count->value().GetValue<int32_t>()==5 && local_count->value().GetValue<int32_t>()==5 &&
            skip->value().GetValue<int32_t>()==3,"PG counts remain count/skip, not an eagerly inflated upper");
        const auto output=project->output();
        const auto first=planning_cast<const c::AttributeReference>(sort->order().at(0)->child());
        const auto second=planning_cast<const c::AttributeReference>(sort->order().at(1)->child());
        check(first && second && first->expr_id()==output.at(1)->expr_id() && second->expr_id()==output.at(0)->expr_id() &&
            first->expr_id()!=output.at(2)->expr_id(),"ORDER keys use actual direct projection identity, never matching labels");
        check(sort->order().at(0)->direction().is_ascending()==!descending &&
            sort->order().at(0)->null_ordering().is_nulls_first()==nulls_first &&
            sort->order().at(1)->direction().is_ascending()==descending &&
            sort->order().at(1)->null_ordering().is_nulls_first()==!nulls_first,
            "PG explicit per-key direction and NULL ordering survive independently");
        CatalystExpressionCompiler compiler(connection,c::AttributeSeq(output));
        for(const auto &order:sort->order()) {
            check(order->native_binding() && order->binding_matches_input(),"PG Sort keys are qualified at real output");
            (void)compiler.compile_order(*order);
        }
    }
    auto plain=query;plain.native_blocks[0].order.clear();plain.native_blocks[0].offset=0;
    const auto plain_global=planning_cast<const c::GlobalLimit>(build_catalyst_query(connection,plain));
    const auto plain_local=planning_cast<const c::LocalLimit>(plain_global->child());
    check(plain_local && planning_cast<const c::Project>(plain_local->child()),
        "unsorted positive LIMIT uses the same original Limit.apply with no invented Sort/Offset");
    auto boundary=plain;boundary.native_blocks[0].limit=uint64_t(std::numeric_limits<int32_t>::max());
    check(bool(build_catalyst_query(connection,boundary)),"INTEGER maximum stays available to original strategy fallback");
    boundary.native_blocks[0].offset=1;
    check(build_catalyst_query(connection,boundary)->resolved(),"combined count beyond INTEGER preserves a wide LP");
    boundary.native_blocks[0].offset=0;boundary.native_blocks[0].limit=uint64_t(std::numeric_limits<int32_t>::max())+1;
    check(build_catalyst_query(connection,boundary)->resolved(),"BIGINT count preserves a standard Limit LP");
    for(bool ordered:{false,true}) {
        auto zero=query;if(!ordered)zero.native_blocks[0].order.clear();zero.native_blocks[0].limit=0;
        const auto zero_limit=planning_cast<const c::GlobalLimit>(build_catalyst_query(connection,zero));
        const auto zero_count=zero_limit?planning_cast<const c::Literal>(zero_limit->limit_expr()):execution::PlanningBorrow<const c::Literal>{};
        check(zero_count && zero_count->value().GetValue<int32_t>()==0,
            "LIMIT zero preserves the actual zero-row bound with or without ORDER BY");
        auto unbounded=zero;unbounded.native_blocks[0].limit.reset();
        const auto offset_only=planning_cast<const c::Offset>(build_catalyst_query(connection,unbounded));
        check(offset_only && offset_only->resolved(),"OFFSET without LIMIT retains its independent native plan");
    }
    auto order_only=query;order_only.native_blocks[0].has_slice=false;order_only.native_blocks[0].limit.reset();order_only.native_blocks[0].offset=0;
    const auto ordinary=planning_cast<const c::Sort>(build_catalyst_query(connection,order_only));
    const auto ordinary_project=ordinary?planning_cast<const c::Project>(ordinary->child()):execution::PlanningBorrow<const c::Project>{};
    check(ordinary && ordinary_project && ordinary->global() && ordinary->resolved() && ordinary->order().size()==2,
        "ordinary ORDER BY is global Sort(Project) without an invented Limit or Offset");
    const auto ordinary_key=planning_cast<const c::AttributeReference>(ordinary->order().at(0)->child());
    check(ordinary_key && ordinary_key->expr_id()==ordinary_project->output().at(1)->expr_id() &&
        ordinary->order().at(0)->native_binding() && ordinary->order().at(0)->binding_matches_input(),
        "ordinary ORDER BY retains the actual projected key identity and native binding");
    auto hidden=query;test::query_outputs(hidden,{{"payload",value}});hidden.native_blocks[0].order={{key,false,false}};
    check(bool(build_catalyst_query(connection,hidden)),"positive LIMIT accepts a direct hidden sort key");
    auto complex=query;complex.native_blocks[0].order={{arithmetic_expression(ExpressionKind::Add,key,integer_expression(1)),false,false}};
    check(build_catalyst_query(connection,complex)->resolved(),"BIGINT offset ordering retains its bound expression");
    auto wrong=query;auto unknown=std::make_shared<BoundExpression>(*key);unknown->column_id=999;wrong.native_blocks[0].order={{unknown,false,false}};
    rejects([&]{build_catalyst_query(connection,wrong);},"column");
    auto ties=query;ties.native_blocks[0].with_ties=true;
    check(build_catalyst_query(connection,ties)->resolved(),"WITH TIES reaches standard selection nodes");
    auto aggregate=query;aggregate.native_blocks[0].aggregation=true;
    aggregate.native_blocks[0].aggregates={{"count_star",{LogicalTypeId::BigInt},{},false,{}}};
    aggregate.native_blocks[0].order.clear();test::query_outputs(aggregate,{{"rows",test::aggregate_reference({LogicalTypeId::BigInt},1,false)}});
    const auto aggregate_limit=planning_cast<const c::GlobalLimit>(build_catalyst_query(connection,aggregate));
    check(aggregate_limit && aggregate_limit->exists([](const auto &node) { return bool(planning_cast<const c::Aggregate>(node)); }),
        "bound terminal scope keeps LIMIT above the actual Aggregate");
    const TableCatalog tables{{"left",TableDefinition({},schema)},{"right",TableDefinition({},schema)}};
    auto joined=test::join_query_fixture(tables,"left","right");joined.native_blocks[0].has_slice=true;joined.native_blocks[0].limit=2;
    const auto joined_limit=planning_cast<const c::GlobalLimit>(build_catalyst_query(connection,joined));
    check(joined_limit && joined_limit->exists([](const auto &node) { return bool(planning_cast<const c::Join>(node)); }),
        "bound terminal scope keeps LIMIT above the complete Join graph");
}
NativeQuery ordinal_series_query(LogicalTypeId type,int64_t start,int64_t end,int64_t step) {
    const auto number=[&](int64_t value) -> Expression {
        BoundExpression literal{ExpressionKind::Integer,{type},false};literal.integer=value;
        return std::make_shared<const BoundExpression>(std::move(literal));
    };
    NativeQuery query;query.native_root=1;query.relational=LogicalPlan{};
    NativeQueryInput input;input.kind=NativeQueryInputKind::IntegerSeries;input.alias="series";
    input.schema={{1,"v",{type},false},{2,"position",{LogicalTypeId::BigInt},false}};
    input.generator=NativeQueryGenerator{{type},number(start),number(end),number(step),true};
    NativeQueryBlock block;block.inputs={input};block.joins={{1,0,0,NativeJoinKind::Inner,{}}};block.join_root=1;
    block.output_schema=input.schema;
    for(const auto &field:input.schema)block.projections.push_back({field.name,bind_column(1,input.alias,input.schema,field.name)});
    query.native_blocks={block};return query;
}
void ordinal_series_lp_ingress(const NativePlanningConnection &owner) {
    auto &connection=*owner.get();
    const auto admitted=[&](const NativeQuery &query) {
        const auto plan=build_catalyst_query(owner,query);
        validate_native_analyzer_read_plan(connection,plan);
        validate_native_optimizer_read_plan(connection,plan,c::OptimizerReadPhase::Before);
        return plan;
    };
    auto access=execution::CurrentAccess::get();
    CatalystExpressionCompiler constants(connection,c::AttributeSeq({}));
    struct Case { LogicalTypeId type;int64_t start,end,step; };
    const std::vector<Case> cases{
        {LogicalTypeId::Integer,1,5,2},{LogicalTypeId::Integer,5,-1,-2},{LogicalTypeId::Integer,4,4,1},
        {LogicalTypeId::Integer,4,1,1},{LogicalTypeId::Integer,1,4,-1},
        {LogicalTypeId::Integer,INT32_MAX-2,INT32_MAX,1},{LogicalTypeId::Integer,INT32_MIN,INT32_MIN+2,1},
        {LogicalTypeId::BigInt,INT64_MIN,INT64_MAX,INT64_MAX},{LogicalTypeId::BigInt,INT64_MAX,INT64_MIN,INT64_MIN},
        {LogicalTypeId::BigInt,INT64_MAX,INT64_MAX,1},{LogicalTypeId::BigInt,INT64_MIN,INT64_MIN,-1}};
    for(const auto &item:cases) {
        const auto query=ordinal_series_query(item.type,item.start,item.end,item.step);
        const auto plan=admitted(query);
        const auto project=planning_cast<const c::Project>(plan);
        const auto alias=project?planning_cast<const c::SubqueryAlias>(project->child()):execution::PlanningBorrow<const c::SubqueryAlias>{};
        check(alias && plan->output().size()==2 && plan->output().at(1)->data_type()==d::LogicalType::BIGINT &&
            !plan->output().at(1)->nullable(),"series ordinal is an independent non-NULL BIGINT field");
        const d::LogicalType type=item.type==LogicalTypeId::Integer?d::LogicalType::INTEGER:d::LogicalType::BIGINT;
        const auto sql_number=[](int64_t value) {return "CAST('"+std::to_string(value)+"' AS BIGINT)";};
        auto reference=connection.Query("SELECT CAST(v AS "+type.ToString()+"),o FROM generate_series("+
            sql_number(item.start)+","+sql_number(item.end)+","+sql_number(item.step)+
            ") WITH ORDINALITY AS s(v,o) ORDER BY o");
        check(reference && !reference->HasError(),"independent native ordinal series must bind");
        const auto rows=reference->Fetch();
        const auto generated=planning_cast<const c::Project>(alias->child());
        if(!rows || !rows->size()) {
            const auto empty=planning_cast<const c::LocalRelation>(alias->child());
            check(empty && empty->max_rows()==0 && empty->output().size()==2,
                "wrong-direction ordinal series retains a typed empty two-column relation");
            continue;
        }
        const auto range=generated?planning_cast<const c::Range>(generated->child()):execution::PlanningBorrow<const c::Range>{};
        check(range && range->start()==1 && range->step()==1 && range->num_elements()==c::BigInt(rows->size()),
            "ordinal Range counts the complete source independently of value direction");
        const auto value=planning_cast<const c::Alias>(generated->project_list()[0])->child();
        const auto ordinal=planning_cast<const c::Alias>(generated->project_list()[1])->child();
        check(ordinal->fast_equals(*range->output().at(0)),"ordinal output keeps the actual global Range field identity");
        // Substitute only test copies at known ordinal values. This checks the
        // constructed native scalar calculation, not execution of the LP/PP.
        for(d::idx_t row=0;row<rows->size();++row) {
            auto scalar=value->transform([&](const c::Expression::Ptr &node)->std::optional<c::Expression::Ptr> {
                const auto field=planning_cast<const c::AttributeReference>(node);
                if(field && field->expr_id()==range->output().at(0)->expr_id())
                    return c::NodeFactory<c::Literal>::make(access,rows->GetValue(1,row));
                return {};
            });
            const auto actual=constants.evaluate_constant(scalar);
            check(actual.type()==type && !actual.IsNull() && actual==rows->GetValue(0,row),
                "constructed ordinal value matches independent DuckDB series including wide displacement");
        }
        check(plan->with_new_children({project->child()})->fast_equals(*plan),"ordinal series copies keep both field identities");
    }
    for(auto kind:{ExpressionKind::Add,ExpressionKind::Subtract,ExpressionKind::Multiply}){
        auto query=ordinal_series_query(LogicalTypeId::Integer,1,3,1);auto &generator=*query.native_blocks[0].inputs[0].generator;
        auto two=std::make_shared<BoundExpression>(*integer_expression(2));two->type={LogicalTypeId::Integer};
        BoundExpression arithmetic{kind,{LogicalTypeId::Integer},false};arithmetic.children={generator.end,two};generator.end=std::make_shared<const BoundExpression>(arithmetic);
        check(admitted(query)->max_rows()==(kind==ExpressionKind::Add?5:kind==ExpressionKind::Subtract?1:6),"fixed arithmetic controls are natively evaluated before Range cardinality");
    }
    {
        auto query=ordinal_series_query(LogicalTypeId::Integer,1,3,1);auto &generator=*query.native_blocks[0].inputs[0].generator;
        auto maximum=std::make_shared<BoundExpression>(*integer_expression(INT32_MAX));maximum->type={LogicalTypeId::Integer};
        BoundExpression overflow{ExpressionKind::Add,{LogicalTypeId::Integer},false};overflow.children={maximum,generator.start};generator.end=std::make_shared<const BoundExpression>(overflow);
        rejects([&]{(void)build_catalyst_query(owner,query);},"Overflow"); // INTEGER overflows before a BIGINT provider conversion.
        overflow.children={null_expression({LogicalTypeId::Integer}),generator.start};overflow.nullable=true;generator.end=std::make_shared<const BoundExpression>(overflow);
        check(admitted(query)->max_rows()==0,"NULL arithmetic control produces the native empty series");
    }
    {
        auto query=ordinal_series_query(LogicalTypeId::BigInt,1,-3,1);auto &generator=*query.native_blocks[0].inputs[0].generator;
        generator.end=scalar_expression("abs",{generator.end});check(admitted(query)->max_rows()==3,"fixed scalar generator argument is evaluated by the existing native constant owner");
        generator.end=scalar_expression("abs",{null_expression()});check(admitted(query)->max_rows()==0,"NULL scalar control preserves the empty series");
    }
    for(bool descending:{false,true}) {
        const auto query=ordinal_series_query(LogicalTypeId::BigInt,descending?INT64_MAX:1,descending?1:INT64_MAX,descending?-1:1);
        const auto plan=admitted(query);
        const auto outer=planning_cast<const c::Project>(plan);
        const auto alias=planning_cast<const c::SubqueryAlias>(outer->child());
        const auto combined=planning_cast<const c::Union>(alias->child());
        const auto prefix=combined?planning_cast<const c::Project>(combined->children()[0]):execution::PlanningBorrow<const c::Project>{};
        const auto range=prefix?planning_cast<const c::Range>(prefix->child()):execution::PlanningBorrow<const c::Range>{};
        const auto tail=combined?planning_cast<const c::LocalRelation>(combined->children()[1]):execution::PlanningBorrow<const c::LocalRelation>{};
        check(range && range->start()==1 && range->end()==INT64_MAX && range->num_elements()==c::BigInt(INT64_MAX)-1 &&
            tail && tail->data() && tail->data()->row_count()==1 && combined->max_rows()==INT64_MAX,
            "maximum ordinal is appended as one real final row without overflowing a Range end");
        const auto data=native_local_relation_data(*tail->data());
        check(static_cast<bool>(data), "ordinal tail retains native relation data");
        data->for_each_chunk([&](const d::DataChunk &chunk) {
            check(chunk.size()==1 && chunk.GetValue(0,0).GetValue<int64_t>()==(descending?1:INT64_MAX) &&
                chunk.GetValue(1,0).GetValue<int64_t>()==INT64_MAX,"ordinal tail contains the exact value and global position");
        });
    }
    auto nulls=ordinal_series_query(LogicalTypeId::Integer,1,2,0);
    nulls.native_blocks[0].inputs[0].generator->start=null_expression({LogicalTypeId::Integer});
    check(admitted(nulls)->max_rows()==0,"strict NULL precedes zero-step qualification");
    auto invalid=ordinal_series_query(LogicalTypeId::Integer,1,2,0);
    const auto deferred=admitted(invalid);
    size_t deferred_count=0;
    deferred->foreach([&](const c::LogicalPlan::Ptr &node) {
        if (const auto generate=planning_cast<const c::Generate>(node)) {
            validate_native_optimizer_read_plan(connection,generate,c::OptimizerReadPhase::After);
            check(generate->child()->max_rows()==1 && generate->generator()->throwable(),
                "zero-step FROM uses a singleton seed and a demand-driven provider");
            ++deferred_count;
        }
    });
    check(deferred_count==1,"zero-step FROM retains its actual Generate");
    invalid=ordinal_series_query(LogicalTypeId::Integer,1,2,1);invalid.native_blocks[0].inputs[0].schema[1].nullable=true;
    rejects([&]{build_catalyst_query(owner,invalid);},"native generator ordinality schema");
    invalid=ordinal_series_query(LogicalTypeId::Integer,1,2,1);invalid.native_blocks[0].inputs[0].schema[1].type={LogicalTypeId::Integer};
    rejects([&]{build_catalyst_query(owner,invalid);},"native generator ordinality schema");
    auto repeated=ordinal_series_query(LogicalTypeId::Integer,1,2,1);auto &block=repeated.native_blocks[0];
    auto second=block.inputs[0];second.alias="again";block.inputs.push_back(second);
    BoundExpression truth{ExpressionKind::BooleanLiteral,{LogicalTypeId::Boolean},false};truth.integer=1;
    block.joins={{1,0,0,NativeJoinKind::Inner,{}},{2,0,0,NativeJoinKind::Inner,{}},
        {0,1,2,NativeJoinKind::Inner,std::make_shared<const BoundExpression>(truth)}};block.join_root=3;
    test::query_outputs(repeated,{{"left",bind_column(1,"series",second.schema,"position")},{"right",bind_column(2,"again",second.schema,"position")}});
    const auto plan=admitted(repeated);const auto projection=planning_cast<const c::Project>(plan);
    const auto left=planning_cast<const c::Alias>(projection->project_list()[0])->child();
    const auto right=planning_cast<const c::Alias>(projection->project_list()[1])->child();
    check(left->references().intersect(right->references()).empty(),"repeated ordinal sources allocate independent positions");
}
void frozen_slice_counts(d::Connection &connection) {
    auto access=execution::CurrentAccess::get();
    const auto maximum=uint64_t(INT32_MAX);
    const TableDefinition source({},{{7,"k",{LogicalTypeId::BigInt},true}});
    for (bool ordered : {false,true}) for (unsigned profile=0;profile<7;++profile) {
        auto query=test::scan_query_fixture("wide_slice",source);
        auto &block=query.native_blocks[0];block.has_slice=true;
        block.offset=profile==0?1:profile==1?0:profile==2?maximum+1:uint64_t(INT64_MAX);
        if(profile==0)block.limit=maximum;
        else if(profile==1)block.limit=maximum+1;
        else if(profile==3)block.limit=uint64_t(INT64_MAX);
        else if(profile==4)block.limit=0;
        else if(profile==5)block.limit=1;
        if(ordered)block.order={{test::query_column(query,1,"k"),false,true}};
        if(block.limit && *block.limit>uint64_t(INT64_MAX)-block.offset) {
            rejects([&] { (void)admitted_scalar_query(connection,query); }, "LIMIT + OFFSET exceeds INT64_MAX");
            continue;
        }
        const auto plan=admitted_scalar_query(connection,query);
        check(plan->resolved() && plan->output().size()==1,"wide slice retains resolved public output");
        size_t row_numbers=0;
        std::optional<int64_t> lower,upper;
        plan->foreach([&](const c::LogicalPlan::Ptr &node) {
            for(const auto &expression:node->expressions())expression->foreach([&](const c::Expression::Ptr &child) {
                row_numbers+=bool(planning_cast<const c::RowNumber>(child));
                if(const auto bound=planning_cast<const c::LessThanOrEqual>(child)) {
                    const auto literal=planning_cast<const c::Literal>(bound->right());
                    if(literal && literal->data_type()==d::LogicalType::BIGINT)upper=literal->value().GetValue<int64_t>();
                }
                if(const auto bound=planning_cast<const c::GreaterThan>(child)) {
                    const auto literal=planning_cast<const c::Literal>(bound->right());
                    if(literal && literal->data_type()==d::LogicalType::BIGINT)lower=literal->value().GetValue<int64_t>();
                }
            });
        });
        if(block.limit==0) {
            check(plan->max_rows()==std::optional<int64_t>(0) && row_numbers==0,"wide zero limit avoids evaluating row positions");
            continue;
        }
        check(row_numbers==1 && lower==(block.offset ? std::optional<int64_t>(block.offset) : std::nullopt) &&
            upper==(block.limit ? std::optional<int64_t>(block.offset+*block.limit) : std::nullopt),
            "wide slice preserves exact lower and upper row positions");
        check(plan->exists([](const c::LogicalPlan::Ptr &node) { return bool(planning_cast<const c::Sort>(node)); })==ordered,
            "wide slice preserves terminal ordering");
        const auto copied=plan->with_new_children({plan->children().front()});
        check(copied->fast_equals(*plan),"standard node copies preserve BIGINT counts");
        // These optional int4 algorithms have no callbacks. A conservative
        // wider plan must survive without evaluating or adding its counts.
        for(const auto &rule : std::vector<execution::PlanningBorrow<const c::Rule<c::LogicalPlan>>>{
                c::NodeFactory<c::EliminateLimits>::make(access),c::NodeFactory<c::EliminateOffsets>::make(access),
                c::NodeFactory<c::LimitPushDown>::make(access)})
            check(rule->apply(plan)->fast_equals(*plan),"int4-only optimization preserves the wide slice LP");
    }
    // Mixed adjacent native/Spark counts must not enter int4 Least/Add.
    const auto wide=c::NodeFactory<c::Literal>::make(access,d::Value::BIGINT(INT64_MAX));
    const auto small=c::NodeFactory<c::Literal>::make(access,d::Value::INTEGER(2));
    const auto leaf=c::NodeFactory<c::Project>::make(access,c::Project::ProjectList{},c::NodeFactory<c::OneRowRelation>::make(access));
    const auto nested_limit=c::Limit::apply(small,c::Limit::apply(wide,leaf));
    check(c::NodeFactory<c::EliminateLimits>::make(access)->apply(nested_limit)->fast_equals(*nested_limit),
        "mixed nested limits must not invoke int4 Least");
    const auto nested_offset=c::NodeFactory<c::Offset>::make(access,small,c::NodeFactory<c::Offset>::make(access,wide,leaf));
    check(c::NodeFactory<c::EliminateOffsets>::make(access)->apply(nested_offset)->fast_equals(*nested_offset),
        "mixed nested offsets must not invoke int4 Add");
    const auto mixed=c::NodeFactory<c::LocalLimit>::make(access,small,c::NodeFactory<c::Offset>::make(access,wide,leaf));
    check(c::NodeFactory<c::LimitPushDown>::make(access)->apply(mixed)->fast_equals(*mixed),
        "mixed limit/offset must not invoke int4 Add");
}
void expression_slice_counts(d::Connection &connection) {
    auto access=execution::CurrentAccess::get();
    const auto fixture=[] {
        auto query=test::scan_query_fixture("expression_slice",TableDefinition({},{{1,"k",{LogicalTypeId::BigInt},true}}));
        query.native_blocks[0].has_slice=true;return query;
    };
    for(bool ordered:{false,true})for(unsigned profile=0;profile<4;++profile) {
        auto query=fixture();auto &block=query.native_blocks[0];
        block.limit_expression=profile==0?null_expression({LogicalTypeId::BigInt}):
            arithmetic_expression(ExpressionKind::Add,integer_expression(2),integer_expression(3));
        if(profile==1)block.offset_expression=null_expression({LogicalTypeId::BigInt});
        else if(profile==2)block.offset_expression=arithmetic_expression(ExpressionKind::Multiply,integer_expression(2),integer_expression(2));
        else block.offset=3;
        if(ordered)block.order={{test::query_column(query,1,"k"),false,true}};
        const auto plan=admitted_scalar_query(connection,decode_native_query(encode_native_query(query)));
        check(plan->resolved() && plan->output().size()==1,
            "frozen expression counts retain resolved public output");
        size_t limits=0,offsets=0;
        plan->foreach([&](const c::LogicalPlan::Ptr &node) {
            if(const auto global=planning_cast<const c::GlobalLimit>(node)) {
                const auto local=planning_cast<const c::LocalLimit>(global->child());
                const auto literal=planning_cast<const c::Literal>(global->limit_expr());
                check(local && access.same_identity(global->limit_expr(),local->limit_expr()),
                    "frozen limit keeps one identity in the standard Global/Local pair");
                check(literal && !literal->value().IsNull() && literal->value().DefaultCastAs(d::LogicalType::BIGINT).GetValue<int64_t>()==5,
                    "constant arithmetic freezes to its exact count");
                ++limits;
            }
            if(const auto offset=planning_cast<const c::Offset>(node)) {
                const auto literal=planning_cast<const c::Literal>(offset->offset_expr());
                if(profile==2)
                    check(bool(planning_cast<const c::Multiply>(offset->offset_expr())) &&
                        offset->offset_expr()->data_type()==d::LogicalType::BIGINT,
                        "unfrozen multiplication retains its native BIGINT initialization expression");
                else
                    check(literal && literal->value().DefaultCastAs(d::LogicalType::BIGINT).GetValue<int64_t>()==3,
                        "constant offset freezes without changing its value");
                ++offsets;
            }
        });
        check(limits==(profile==0?0u:1u) && offsets==(profile==1?0u:1u),
            "NULL LIMIT is unbounded and NULL OFFSET is zero before planning");
        if(profile==2)
            rejects([&]{validate_native_optimizer_read_plan(connection, with_admitted_scan_fixture(plan), c::OptimizerReadPhase::After);},
                "unprepared slice expression");

    }
    auto subquery=fixture();auto root=subquery.native_blocks[0];NativeQueryBlock rhs;rhs.parent=2;
    rhs.projections={{"n",integer_expression(5)}};rhs.output_schema={{1,"n",{LogicalTypeId::BigInt},false}};
    root.subqueries={{NativeQuerySubqueryKind::Scalar,1,{}}};
    BoundExpression marker{ExpressionKind::Scalar,{LogicalTypeId::BigInt},true};marker.name="__lemo_native_subquery";marker.integer=1;
    root.limit_expression=std::make_shared<const BoundExpression>(marker);subquery.native_blocks={rhs,root};subquery.native_root=2;
    const auto plan=admitted_scalar_query(connection,subquery);const auto global=planning_cast<const c::GlobalLimit>(plan);
    const auto scalar=global?planning_cast<const c::ScalarSubquery>(global->limit_expr()):execution::PlanningBorrow<const c::ScalarSubquery>{};
    check(scalar && scalar->outer_attrs().empty() && !scalar->foldable() && scalar->plan()->output().size()==1,
        "independent count subquery retains its actual scoped plan without evaluation");
    auto selected=fixture();selected.native_blocks[0].limit_expression=arithmetic_expression(ExpressionKind::Add,integer_expression(1),integer_expression(1));
    selected.native_blocks[0].distinct_on={test::query_column(selected,1,"k")};selected.native_blocks[0].order={{test::query_column(selected,1,"k"),false,false}};
    const auto selected_plan=admitted_scalar_query(connection,selected);
    size_t selection_windows=0;bool frozen_cutoff=false;
    selected_plan->foreach([&](const c::LogicalPlan::Ptr &node) {
        selection_windows+=bool(planning_cast<const c::Window>(node));
        for(const auto &expression:node->expressions())expression->foreach([&](const c::Expression::Ptr &part) {
            if(const auto upper=planning_cast<const c::LessThanOrEqual>(part)) {
                const auto literal=planning_cast<const c::Literal>(upper->right());
                frozen_cutoff|=literal && literal->value()==d::Value::BIGINT(2);
            }
        });
    });
    check(selected_plan->resolved() && selection_windows==2 && frozen_cutoff,
        "DISTINCT ON selects representatives before its frozen two-row slice");
    // Independent native SQL, not execution of the constructed LP.
    for(const auto &item:std::vector<std::pair<std::string,int64_t>>{{"LIMIT (2+1)::BIGINT OFFSET (1+1)::BIGINT",3},{"LIMIT NULL::BIGINT OFFSET NULL::BIGINT",8},{"LIMIT (SELECT 2::BIGINT)",2}}) {
        auto result=connection.Query("SELECT count(*) FROM (SELECT * FROM range(8) "+item.first+") q");
        check(result && !result->HasError(),"independent native expression slice SQL binds");const auto rows=result->Fetch();
        check(rows && rows->size()==1 && rows->ColumnCount()==1 && rows->GetValue(0,0)==d::Value::BIGINT(item.second),"native count NULL/offset/subquery semantics retain the reference row domain");
    }
}
void sample_lp_ingress(d::Connection &connection) {
    auto access=execution::CurrentAccess::get();
    for(int64_t percent:{0,25,100}) {
        auto query=test::sample_query_fixture(integer_expression(percent),integer_expression(0));
        query.native_blocks[0].filter=comparison_expression("=",test::query_column(query,1,"v"),integer_expression(1));
        const auto plan=build_readable_query(connection,decode_native_query(encode_native_query(query)));
        execution::PlanningBorrow<const c::Sample> sample;
        plan->foreach([&](const c::LogicalPlan::Ptr &node){if(auto value=planning_cast<const c::Sample>(node))sample=value;});
        check(sample && sample->lower_bound()==0 && sample->fraction()==double(percent)/100 && !sample->with_replacement() && sample->seed()==0,
            "BERNOULLI has the standard row Sample bounds and preserves explicit zero seed");
        check(!planning_cast<const c::Filter>(sample->child()) && sample->output()==sample->child()->output(),
            "Sample stays below WHERE and retains its base occurrence output");
        const auto copy=planning_cast<const c::Sample>(sample->with_new_children({sample->child()}));
        check(copy && copy->seed()==sample->seed() && copy->fraction()==sample->fraction(),"Sample copies retain seed and fraction");
        validate_native_optimizer_read_plan(connection, plan, c::OptimizerReadPhase::Before);
    }
    BoundExpression division{ExpressionKind::Divide,{LogicalTypeId::Integer},false};
    division.children={integer_expression(1),integer_expression(2)}; // Original PG integer hint is not the native division domain.
    const auto fractional=build_readable_query(connection,test::sample_query_fixture(std::make_shared<const BoundExpression>(division)));
    size_t fractional_samples=0;
    fractional->foreach([&](const c::LogicalPlan::Ptr &node){if(auto sample=planning_cast<const c::Sample>(node)){
        ++fractional_samples;
        check(sample->fraction()==0.005,"sampling controls use native division rather than PG integer truncation");
    }});
    check(fractional_samples==1,"fractional sampling retains one actual Sample");
    BoundExpression large_seed{ExpressionKind::TextLiteral,{LogicalTypeId::Varchar},false};large_seed.name="9223372036854775808";
    const auto large=build_readable_query(connection,test::sample_query_fixture(integer_expression(25),cast_expression(std::make_shared<const BoundExpression>(large_seed),{LogicalTypeId::Decimal,20,0})));
    size_t large_seed_samples=0;
    large->foreach([&](const c::LogicalPlan::Ptr &node){if(auto sample=planning_cast<const c::Sample>(node)){
        ++large_seed_samples;
        check(sample->seed()==INT64_MIN,"unsigned native seed bits survive the standard signed seed field");
    }});
    check(large_seed_samples==1,"large-seed sampling retains one actual Sample");
    for(const auto &control:{integer_expression(-1),integer_expression(101),null_expression({LogicalTypeId::BigInt})})
        rejects([&]{build_readable_query(connection,test::sample_query_fixture(control));},"sampling percentage");
    rejects([&]{build_readable_query(connection,test::sample_query_fixture(integer_expression(25),null_expression({LogicalTypeId::BigInt})));},"sampling seed");
    rejects([&]{build_readable_query(connection,test::sample_query_fixture(integer_expression(25),integer_expression(-1)));},"out of range for the destination type");
    const auto plan=build_readable_query(connection,test::sample_query_fixture(integer_expression(25),{}));
    size_t samples=0;plan->foreach([&](const c::LogicalPlan::Ptr &node){if(auto sample=planning_cast<const c::Sample>(node)){++samples;check(sample->seed()>=0,"DuckDB default 32-bit seed belongs to the actual LP");}});
    check(samples==1,"unseeded descriptor still produces one actual standard Sample");
}
void recursive_cte_lp_ingress(d::Connection &connection) {
    auto access=execution::CurrentAccess::get();
    for(bool distinct:{false,true})for(bool repeated:{false,true}) {
        const auto query=test::recursive_query_fixture(distinct,repeated);
        const auto plan=build_readable_query(connection,decode_native_query(encode_native_query(query)));
        execution::PlanningBorrow<const c::CTERelationDef> definition;
        execution::PlanningBorrow<const c::UnionLoop> loop;
        std::vector<execution::PlanningBorrow<const c::CTERelationRef>> uses;
        std::vector<execution::PlanningBorrow<const c::UnionLoopRef>> refs;
        plan->foreach([&](const c::LogicalPlan::Ptr &node){
            if(const auto value=planning_cast<const c::CTERelationDef>(node))definition=value;
            if(const auto value=planning_cast<const c::UnionLoop>(node))loop=value;
            if(const auto value=planning_cast<const c::CTERelationRef>(node))uses.push_back(value);
            if(const auto value=planning_cast<const c::UnionLoopRef>(node))refs.push_back(value);
        });
        check(plan->resolved() && definition && loop && definition->materialized() && definition->id()==loop->id() && definition->has_self_reference_as_union_loop_ref(),
            "recursive CTE definition and standard loop share one actual identity");
        check(uses.size()==size_t(repeated?2:1) && refs.size()==size_t(distinct?2:1) && !loop->limit(),"one symbolic previous-round input and optional accumulated history retain an unlimited loop");
        size_t previous=0,history=0;for(const auto &ref:refs) {
            check(ref->loop_id()==loop->id() && ref->children().empty() && ref->output().at(0)->nullable() && ref->output().at(0)->data_type()==loop->anchor()->output().at(0)->data_type(),
                "working references retain the native anchor type and conservative later-round NULL domain");
            previous+=!ref->accumulated();history+=ref->accumulated();
            check(ref->output().at(0)->expr_id()!=loop->anchor()->output().at(0)->expr_id(),"work table occurrence fields are independent from the seed's producer");
        }
        check(previous==1 && history==size_t(distinct),"DISTINCT recursion subtracts accumulated history, not only the final output");
        check(bool(planning_cast<const c::Distinct>(loop->anchor()))==distinct && bool(planning_cast<const c::Except>(loop->recursion()))==distinct,
            "UNION ALL preserves anchor/term while UNION DISTINCT uses standard Distinct plus Except");
        for(const auto &use:uses)check(use->cte_id()==definition->id() && !use->recursive(),"external references share one recursive definition rather than masquerading as work-table refs");
        if(repeated)check(uses.at(0)->output().at(0)->expr_id()!=uses.at(1)->output().at(0)->expr_id(),"repeated CTE occurrences export independent fields");
        const auto clone=planning_cast<const c::UnionLoop>(loop->with_new_children({loop->anchor(),loop->recursion()}));
        check(clone && clone->id()==loop->id() && clone->fast_equals(*loop),"standard loop cloning preserves its identity and children");
        rejects([&]{validate_native_analyzer_read_plan(connection,plan);},"CTE requires a resolved nonrecursive batch definition");
        rejects([&]{validate_native_optimizer_read_plan(connection,plan,c::OptimizerReadPhase::After);},"unlowered WithCTE");
    }
    const auto narrowed=build_readable_query(connection,test::recursive_integer_division_fixture());size_t term_casts=0;
    narrowed->foreach([&](const c::LogicalPlan::Ptr &node){if(const auto loop=planning_cast<const c::UnionLoop>(node)){
        check(loop->anchor()->output().at(0)->data_type()==d::LogicalType::INTEGER,"recursive anchor retains its own INTEGER domain");
        loop->recursion()->foreach([&](const c::LogicalPlan::Ptr &term){for(const auto &expression:term->expressions())expression->foreach([&](const c::Expression::Ptr &value){
            if(const auto cast=planning_cast<const c::Cast>(value);cast && cast->data_type()==d::LogicalType::INTEGER && cast->child()->data_type()==d::LogicalType::DOUBLE)++term_casts;
        });});
    }});
    check(term_casts==1 && narrowed->output().at(0)->data_type()==d::LogicalType::INTEGER,"a real native Cast returns the DOUBLE recursive result to the INTEGER anchor domain");
    // Provisional PG integer division is native DOUBLE. The computed anchor,
    // not a two-sided common type or PG schema hint, owns the work-table type.
    auto native=test::recursive_query_fixture();auto &blocks=native.native_blocks;
    blocks[0].projections[0].expression=arithmetic_expression(ExpressionKind::Divide,integer_expression(3),integer_expression(2));
    blocks[0].output_schema[0].type={LogicalTypeId::Double};blocks[1].output_schema[0].type={LogicalTypeId::Double};blocks[3].output_schema[0].type={LogicalTypeId::Double};
    // The loop/ref declarations remain provisional BIGINT hints. The actual
    // anchor/work table is DOUBLE, with an explicit public DOUBLE boundary.
    const auto value=bind_column(1,"work",blocks[1].inputs[0].schema,"n");
    blocks[1].projections[0].expression=arithmetic_expression(ExpressionKind::Add,cast_expression(value,{LogicalTypeId::Double}),cast_expression(integer_expression(1),{LogicalTypeId::Double}));
    blocks[1].filter=comparison_expression("<",cast_expression(value,{LogicalTypeId::Double}),cast_expression(integer_expression(3),{LogicalTypeId::Double}));
    blocks[3].projections[0].expression=cast_expression(bind_column(1,"a",blocks[3].inputs[0].schema,"n"),{LogicalTypeId::Double});
    const auto plan=build_readable_query(connection,native);size_t refs=0;
    plan->foreach([&](const c::LogicalPlan::Ptr &node){if(const auto ref=planning_cast<const c::UnionLoopRef>(node)){
        ++refs;check(ref->output().at(0)->data_type()==d::LogicalType::DOUBLE,"work table uses the actual native DOUBLE anchor");}});
    check(refs==1 && plan->output().at(0)->data_type()==d::LogicalType::DOUBLE,"recursive native type survives the final public interface");
}
void materialized_cte_lp_ingress(d::Connection &connection) {
    auto access=execution::CurrentAccess::get();
    auto query=test::scan_query_fixture("cte_lp",TableDefinition({},{{7,"k",{LogicalTypeId::BigInt},true}}));

    auto body=query.native_blocks[0];body.materialized=true;body.parent=2;
    const auto use_twice=[&](uint32_t id,const LogicalSchema &schema) {
        NativeQueryBlock root;root.inputs={{0,id,"a",schema},{0,id,"b",schema}};
        root.joins={{1,0,0,NativeJoinKind::Inner,{}},{2,0,0,NativeJoinKind::Inner,{}},{0,1,2,NativeJoinKind::Inner,{}}};root.join_root=3;
        root.joins[2].condition=comparison_expression("=",integer_expression(1),integer_expression(1));
        root.projections={{"a",bind_column(1,"a",schema,schema[0].name)},{"b",bind_column(2,"b",schema,schema[0].name)}};
        root.output_schema={{1,"a",{LogicalTypeId::BigInt},true},{2,"b",{LogicalTypeId::BigInt},true}};return root;
    };
    auto root=use_twice(1,body.output_schema);query.native_blocks={body,root};query.native_root=2;
    const auto plan=build_catalyst_query(connection,query);
    const auto with=planning_cast<const c::WithCTE>(plan);
    check(with && with->resolved() && with->cte_defs().size()==1 && with->cte_defs().at(0)->materialized(),
        "one lexical owner retains one standard fenced CTE definition");
    std::vector<execution::PlanningBorrow<const c::CTERelationRef>> refs;
    with->plan()->foreach([&](const c::LogicalPlan::Ptr &node) {
        if(const auto reference=planning_cast<const c::CTERelationRef>(node))refs.push_back(reference);
    });
    check(refs.size()==2 && refs.at(0)->cte_id()==with->cte_defs().at(0)->id() && refs.at(1)->cte_id()==refs.at(0)->cte_id() &&
        refs.at(0)->output().at(0)->expr_id()!=refs.at(1)->output().at(0)->expr_id(),
        "CTE uses share definition identity while keeping independent output identities");
    check(c::NodeFactory<c::InlineCTE>::make(access,true)->apply(plan)->fast_equals(*plan),
        "forced optional inlining cannot erase a PG materialized definition");
    auto unfenced=query;unfenced.native_blocks[0].materialized=false;
    const auto independent=build_catalyst_query(connection,unfenced);
    check(!independent->exists([](const auto &node){return bool(planning_cast<const c::WithCTE>(node));}),
        "nonmaterialized derived occurrences retain independent expansion");
    unfenced.native_blocks[0].ordinary_cte=true;
    const auto ordinary_query=decode_native_composition(encode_native_composition(unfenced));
    const auto ordinary_plan=build_catalyst_query(connection,ordinary_query);
    const auto ordinary=planning_cast<const c::WithCTE>(ordinary_plan);
    check(ordinary && ordinary->cte_defs().size()==1 && !ordinary->cte_defs().at(0)->materialized(),
        "ordinary CTE survives the wire and reaches Catalyst without a materialization fence");
    check(!c::NodeFactory<c::InlineCTE>::make(access)->apply(ordinary_plan)->exists([](const auto &node) {
        return bool(planning_cast<const c::CTERelationRef>(node));
    }),"Catalyst can inline an ordinary deterministic CTE with two references");
    // Repeat an entire owning query. Its local CTE must be instantiated in
    // each occurrence, rather than cached globally by NativeQuery block ID.
    query.native_blocks[1].parent=3;query.native_blocks.push_back(use_twice(2,root.output_schema));query.native_root=3;
    const auto repeated=build_catalyst_query(connection,query);
    std::set<int64_t> definitions;size_t owners=0,references=0;
    repeated->foreach([&](const c::LogicalPlan::Ptr &node) {
        if(const auto scope=planning_cast<const c::WithCTE>(node)) {++owners;for(const auto &definition:scope->cte_defs())definitions.insert(definition->id());}
        references+=bool(planning_cast<const c::CTERelationRef>(node));
    });
    check(repeated->resolved() && owners==2 && definitions.size()==2 && references==4,
        "repeated lexical scopes own separate shared CTE definitions");
    // A reference reached through a nested query still belongs to its actual
    // ancestor owner. It must not install a second definition in the child.
    body.parent=3;NativeQueryBlock nested; nested.parent=3;nested.inputs={{0,1,"n",body.output_schema}};
    nested.joins={{1,0,0,NativeJoinKind::Inner,{}}};nested.join_root=1;
    nested.projections={{"k",bind_column(1,"n",body.output_schema,body.output_schema[0].name)}};nested.output_schema=body.output_schema;
    root=use_twice(1,body.output_schema);root.inputs[1].query=2;
    query.native_blocks={body,nested,root};
    const auto inherited=planning_cast<const c::WithCTE>(build_catalyst_query(connection,query));
    check(inherited && inherited->cte_defs().size()==1 && !inherited->plan()->exists([](const auto &node){return bool(planning_cast<const c::WithCTE>(node));}),
        "nested references attach to the ancestor's one definition");
}
void selection_lp_ingress(d::Connection &connection) {
    const TableDefinition source({},{{7,"k",{LogicalTypeId::BigInt},true},{31,"v",{LogicalTypeId::BigInt},true}});
    auto query=test::scan_query_fixture("selection_lp",source);
    const auto key=test::query_column(query,1,"k"),value=test::query_column(query,1,"v");
    const auto payload=arithmetic_expression(ExpressionKind::Add,value,integer_expression(1));
    auto &block=query.native_blocks[0];block.distinct_on={key};block.order={{key,false,false},{value,true,true}};
    test::query_outputs(query,{{"payload",payload}});
    const auto plan=build_catalyst_query(connection,query);
    const auto public_project=planning_cast<const c::Project>(plan);
    check(plan->resolved() && public_project && plan->output().size()==1,"DISTINCT ON exports only its declared output");
    const auto alias=planning_cast<const c::Alias>(public_project->project_list()[0]);
    check(alias && planning_cast<const c::Add>(alias->child()),"non-key payload remains in the final Project after selection");
    size_t partitions=0,sorts=0;
    plan->foreach([&](const c::LogicalPlan::Ptr &node) {
        if(const auto window=planning_cast<const c::Window>(node)) {
            ++partitions;check(window->partition_spec().size()==1 && window->order_spec().size()==2,
                "DISTINCT ON uses a standard partitioned first-row Window");
            check(window->order_spec().at(0)->null_ordering().is_nulls_first()==false && !window->order_spec().at(1)->is_ascending() &&
                window->order_spec().at(1)->null_ordering().is_nulls_first(),"selection keeps direction and explicit NULL order");
        }
        if(const auto projected=planning_cast<const c::Project>(node))if(node!=plan)
            for(const auto &expression:projected->expressions())expression->foreach([&](const c::Expression::Ptr &child) {
                check(!planning_cast<const c::Add>(child),"unrelated payload is not evaluated before row selection");
            });
        if(planning_cast<const c::Sort>(node))++sorts;
    });
    check(partitions==1 && sorts==1,"partition selection restores public global ordering");
    auto unordered=query;unordered.native_blocks[0].order.clear();
    check(build_catalyst_query(connection,unordered)->resolved(),"unordered DISTINCT ON retains unspecified first representative");
    auto selected=query;test::query_outputs(selected,{{"key",key}});
    const auto selected_plan=planning_cast<const c::Project>(build_catalyst_query(connection,selected));
    const auto selected_alias=planning_cast<const c::Alias>(selected_plan->project_list()[0]);
    const auto selected_attribute=selected_alias?planning_cast<const c::AttributeReference>(selected_alias->child()):c::AttributePtr{};
    check(bool(selected_attribute),"selected DISTINCT ON key reuses the materialized key identity");
    auto ties=query;auto &tied=ties.native_blocks[0];
    tied.distinct_on.clear();tied.with_ties=true;tied.has_slice=true;tied.offset=2;tied.limit=3;
    const auto tied_plan=build_catalyst_query(connection,ties);
    size_t ranks=0,rows=0;bool lower=false,upper=false;
    tied_plan->foreach([&](const c::LogicalPlan::Ptr &node) {
        for(const auto &expression:node->expressions())expression->foreach([&](const c::Expression::Ptr &child) {
            ranks+=bool(planning_cast<const c::Rank>(child));rows+=bool(planning_cast<const c::RowNumber>(child));
            if(const auto comparison=planning_cast<const c::LessThanOrEqual>(child)) {
                const auto bound=planning_cast<const c::Literal>(comparison->right());
                if(bound && bound->value().type()==d::LogicalType::BIGINT)upper=bound->value().GetValue<int64_t>()==5;
            }
            if(const auto comparison=planning_cast<const c::GreaterThan>(child)) {
                const auto bound=planning_cast<const c::Literal>(comparison->right());
                if(bound && bound->value().type()==d::LogicalType::BIGINT)lower=bound->value().GetValue<int64_t>()==2;
            }
        });
    });
    check(tied_plan->resolved() && ranks==1 && rows==1 && lower && upper,
        "WITH TIES uses global rank at offset+count and row-number lower bound");
    auto zero=ties;zero.native_blocks[0].limit=0;
    const auto empty=build_catalyst_query(connection,zero);
    check(empty->max_rows()==std::optional<int64_t>(0) && !empty->exists([](const auto &node) {return bool(planning_cast<const c::Window>(node));}),
        "zero WITH TIES count remains zero instead of admitting the first peer group");
    auto unbounded=ties;unbounded.native_blocks[0].limit.reset();
    const auto offset_only=build_catalyst_query(connection,unbounded);
    check(offset_only->resolved(),"unbounded WITH TIES keeps its offset");
    auto combined=ties;combined.native_blocks[0].distinct_on={key};
    check(build_catalyst_query(connection,combined)->resolved(),"DISTINCT ON precedes global WITH TIES selection");
    auto ordinary_distinct=ties;ordinary_distinct.native_blocks[0].distinct=true;
    test::query_outputs(ordinary_distinct,{{"k",key},{"v",value}});
    check(build_catalyst_query(connection,ordinary_distinct)->resolved(),"ordinary DISTINCT precedes WITH TIES on selected ordering keys");
    auto hidden_distinct=ties;hidden_distinct.native_blocks[0].distinct=true;
    rejects([&]{build_catalyst_query(connection,hidden_distinct);},"selected expressions");
    auto zero_width=query;test::query_outputs(zero_width,{});
    check(build_catalyst_query(connection,zero_width)->output().empty(),"DISTINCT ON hidden keys do not escape a zero-column output");
    NativeQuery nested;nested.native_root=2;nested.relational=LogicalPlan{};
    NativeQueryBlock sub;sub.parent=2;sub.projections={{"x",integer_expression(17)}};sub.output_schema={{1,"x",{LogicalTypeId::BigInt},false}};
    BoundExpression marker{ExpressionKind::Scalar,{LogicalTypeId::BigInt},true};marker.name="__lemo_native_subquery";marker.integer=1;
    const auto scalar_key=std::make_shared<const BoundExpression>(marker);
    NativeQueryBlock root;root.distinct=true;root.with_ties=true;root.has_slice=true;root.limit=1;
    root.subqueries={{NativeQuerySubqueryKind::Scalar,1,{}}};root.projections={{"x",scalar_key}};
    root.output_schema={{1,"x",{LogicalTypeId::BigInt},true}};root.order={{scalar_key,false,false}};
    nested.native_blocks={sub,root};
    const auto subquery_order=build_catalyst_query(connection,nested);size_t scalar_keys=0;
    subquery_order->foreach([&](const c::LogicalPlan::Ptr &node) {
        for(const auto &expression:node->expressions())expression->foreach([&](const c::Expression::Ptr &child) {
            scalar_keys+=bool(planning_cast<const c::ScalarSubquery>(child));
        });
    });
    check(subquery_order->resolved() && scalar_keys==1,"DISTINCT WITH TIES reuses the selected scalar-subquery occurrence");
    auto wide=ties;wide.native_blocks[0].offset=uint64_t(INT64_MAX);wide.native_blocks[0].limit=uint64_t(INT64_MAX);
    check(build_catalyst_query(connection,wide)->resolved(),"PG int8 selection bounds do not acquire Spark int4 execution gates or overflow");
    auto no_order=ties;no_order.native_blocks[0].order.clear();
    rejects([&]{build_catalyst_query(connection,no_order);},"WITH TIES");
}
void arithmetic_terminal_order(d::Connection &connection) {
    const LogicalSchema schema{{7,"k",{LogicalTypeId::BigInt},true},{31,"v",{LogicalTypeId::BigInt},true}};
    for(auto kind:{ExpressionKind::Add,ExpressionKind::Subtract})for(bool hidden:{false,true})for(bool int4:{false,true}) {
        auto query=test::scan_query_fixture("arithmetic_sort",TableDefinition({},schema));
        const auto key=test::query_column(query,1,"k"),value=test::query_column(query,1,"v");
        test::query_outputs(query,{{"result",hidden?value:key}});
        auto arithmetic=std::make_shared<BoundExpression>(*arithmetic_expression(kind,key,integer_expression(-1)));
        if(int4) {
            // Match PG's int8 +/- int4 operator descriptor without inserting a generic Cast.
            auto literal=std::make_shared<BoundExpression>(*arithmetic->children[1]);literal->type={LogicalTypeId::Integer};
            arithmetic->children[1]=literal;
        }
        query.native_blocks[0].order={{arithmetic,true,true},{value,false,false}};
        auto plan=build_readable_query(connection,query);
        validate_native_analyzer_read_plan(connection,plan);
        validate_native_optimizer_read_plan(connection,plan,c::OptimizerReadPhase::Before);
        const auto public_project=planning_cast<const c::Project>(plan);
        const auto sort=public_project?planning_cast<const c::Sort>(public_project->child()):planning_cast<const c::Sort>(plan);
        check(sort && c::is_bound_bigint_column_offset(*sort->order().at(0)->child()) &&
            sort->order().at(0)->direction().is_ascending()==false && sort->order().at(0)->null_ordering().is_nulls_first() &&
            plan->output().size()==1,"logical sort retains checked expression and public schema");
        const auto offset = planning_cast<const c::BinaryArithmetic>(sort->order().at(0)->child());
        const auto delta = planning_cast<const c::Literal>(offset->right());
        check(delta && delta->value() == d::Value::BIGINT(-1) &&
            restore_native_binary_arithmetic(connection, *offset)->GetReturnType() == d::LogicalType::BIGINT,
            "rebased and hidden sort offsets restore the selected native signature and signed constant");
        if (!hidden) {
            const auto selected = planning_cast<const c::AttributeReference>(offset->left());
            check(selected && selected->expr_id() == sort->child()->output().at(0)->expr_id(),
                "sort offset uses the projected key identity");
        }
        if(int4) {
            auto invalid=std::make_shared<BoundExpression>(*arithmetic);
            auto literal=std::make_shared<BoundExpression>(*invalid->children[1]);
            literal->integer=std::numeric_limits<int64_t>::max();invalid->children[1]=literal;
            auto bad=query;bad.native_blocks[0].order[0].expression=invalid;
            rejects([&]{build_readable_query(connection,bad);},"out of range");
        }
        auto bad=query;bad.native_blocks[0].order[0].expression=arithmetic_expression(ExpressionKind::Multiply,key,integer_expression(1));
        check(admitted_scalar_query(connection,bad)->resolved(),"qualified arithmetic is independent of scalar position and offset shape");
        bad=query;bad.native_blocks[0].order[0].expression=arithmetic_expression(kind,integer_expression(1),key);
        check(admitted_scalar_query(connection,bad)->resolved(),"qualified arithmetic is independent of scalar position and offset shape");
        bad=query;bad.native_blocks[0].order[0].expression=arithmetic_expression(kind,
            arithmetic_expression(kind,key,integer_expression(1)),integer_expression(1));
        check(admitted_scalar_query(connection,bad)->resolved(),"qualified arithmetic is independent of scalar position and offset shape");
    }
}
void arithmetic_project(d::Connection &connection) {
    const LogicalSchema schema{{7,"k",{LogicalTypeId::BigInt},true},{31,"v",{LogicalTypeId::BigInt},false}};
    for(auto kind:{ExpressionKind::Add,ExpressionKind::Subtract})for(bool int4:{false,true})
            for(int order_shape:{0,1,2})for(bool limited:{false,true}) {
        auto query=test::scan_query_fixture("computed_projection",TableDefinition({},schema));
        const auto key=test::query_column(query,1,"k"),value=test::query_column(query,1,"v");
        auto computed=std::make_shared<BoundExpression>(*arithmetic_expression(kind,key,integer_expression(-1)));
        if(int4) {
            auto literal=std::make_shared<BoundExpression>(*computed->children[1]);literal->type={LogicalTypeId::Integer};
            computed->children[1]=literal;
        }
        // Misleading names and repeated values must not replace expression identity.
        test::query_outputs(query,{{"v",computed},{"k",value},{"again",computed}});
        auto &block=query.native_blocks[0];
        if(order_shape)block.order={{order_shape==1?Expression(computed):arithmetic_expression(kind,key,integer_expression(2)),true,true},{value,false,false}};
        if(limited){block.has_slice=true;block.limit=3;block.offset=1;}
        const auto plan=build_readable_query(connection,query);
        validate_native_analyzer_read_plan(connection,plan);
        validate_native_optimizer_read_plan(connection,plan,c::OptimizerReadPhase::Before);
        auto node=plan;
        while(!planning_cast<const c::Sort>(node) && node->children().size()==1)node=node->children()[0];
        const auto sort=planning_cast<const c::Sort>(node);
        if(order_shape) {
            check(sort && sort->resolved(),"computed Project must feed a bound global Sort");
            const auto input=planning_cast<const c::Project>(sort->child());
            check(input && input->output().size()==size_t(order_shape==1?3:4),
                "projected arithmetic binds its real slot; a different hidden expression retains its source");
            if(order_shape==1) {
                const auto attribute=planning_cast<const c::AttributeReference>(sort->order().at(0)->child());
                check(attribute && attribute->expr_id()==input->output().at(0)->expr_id() &&
                    attribute->expr_id()!=input->output().at(2)->expr_id(),
                    "ORDER BY computed alias uses the first actual computed output identity");
            } else check(c::is_bound_bigint_column_offset(*sort->order().at(0)->child()),
                "different constants must not match the visible computed alias");
        }
        const auto output=plan->output();
        check(output.size()==3 && output.at(0)->name()=="v" && output.at(1)->name()=="k" &&
            output.at(0)->expr_id()!=output.at(2)->expr_id() && output.at(0)->nullable() &&
            output.at(0)->data_type()==d::LogicalType::BIGINT,"computed Project preserves public aliases/types/NULLs");
        if(!order_shape && !limited && !int4) {
            const auto project=planning_cast<const c::Project>(plan);
            const auto alias=planning_cast<const c::Alias>(project->project_list()[0]);
            CatalystExpressionCompiler compiler(connection,c::AttributeSeq(project->child()->output()));
            auto condition=compiler.bind_comparison(planning_node<c::GreaterThan>(alias->child(),
                planning_node<c::Literal>(d::Value::BIGINT(0))));
            auto filter=planning_node<c::Filter>(condition,project->child());
            validate_native_analyzer_read_plan(connection,filter);
            validate_native_optimizer_read_plan(connection,filter,c::OptimizerReadPhase::Before);
            const auto original=planning_cast<const c::BinaryArithmetic>(alias->child());
            auto unbound=planning_node<c::Add>(original->left(),original->right());
            auto non_boolean=planning_node<c::Filter>(alias->child(),project->child());
            rejects([&]{validate_native_analyzer_read_plan(connection,non_boolean);},"BOOLEAN");
            rejects([&]{validate_native_optimizer_read_plan(connection,non_boolean,c::OptimizerReadPhase::Before);},"BOOLEAN");
            auto invalid=planning_node<c::Project>(c::Project::ProjectList{planning_node<c::Alias>(unbound,"bad")},project->child());
            rejects([&]{validate_native_analyzer_read_plan(connection,invalid);},"native definition provider");
            rejects([&]{validate_native_optimizer_read_plan(connection,invalid,c::OptimizerReadPhase::Before);},"native definition provider");
        }
        auto bad=query;test::query_outputs(bad,{{"bad",arithmetic_expression(ExpressionKind::Add,computed,integer_expression(1))}});
        check(admitted_scalar_query(connection,bad)->resolved(),"qualified arithmetic is independent of scalar position and offset shape");
        bad=query;test::query_outputs(bad,{{"bad",arithmetic_expression(ExpressionKind::Subtract,integer_expression(1),key)}});
        check(admitted_scalar_query(connection,bad)->resolved(),"qualified arithmetic is independent of scalar position and offset shape");
        bad=query;bad.native_blocks[0].filter=comparison_expression(">",
            arithmetic_expression(ExpressionKind::Multiply,key,integer_expression(2)),integer_expression(0));
        check(admitted_scalar_query(connection,bad)->resolved(),"qualified arithmetic is independent of scalar position and offset shape");
    }
}
void arithmetic_filter(d::Connection &connection) {
    const LogicalSchema schema{{7,"k",{LogicalTypeId::BigInt},true},{31,"v",{LogicalTypeId::BigInt},false}};
    for(auto kind:{ExpressionKind::Add,ExpressionKind::Subtract})for(const char *op:{"=","<","<=",">",">="})
            for(bool reversed:{false,true})for(bool int4:{false,true}) {
        auto query=test::scan_query_fixture("arithmetic_filter",TableDefinition({},schema));
        const auto key=test::query_column(query,1,"k"),value=test::query_column(query,1,"v");
        auto offset=std::make_shared<BoundExpression>(*arithmetic_expression(kind,key,integer_expression(1)));
        if(int4) {
            auto literal=std::make_shared<BoundExpression>(*offset->children[1]);literal->type={LogicalTypeId::Integer};
            offset->children[1]=literal;
        }
        auto threshold=std::make_shared<BoundExpression>(*integer_expression(10));
        if(int4)threshold->type={LogicalTypeId::Integer};
        // Preserve PG's mixed int8/int4 descriptor instead of the test DSL's casts.
        auto comparison=std::make_shared<BoundExpression>(BoundExpression{ExpressionKind::Compare,{LogicalTypeId::Boolean},true,
            0,0,{},op,0,reversed?std::vector<Expression>{threshold,offset}:std::vector<Expression>{offset,threshold}});
        query.native_blocks[0].filter=comparison;
        test::query_outputs(query,{{"computed",offset},{"v",value}});
        const auto plan=build_readable_query(connection,query);
        validate_native_analyzer_read_plan(connection,plan);
        validate_native_optimizer_read_plan(connection,plan,c::OptimizerReadPhase::Before);
        const auto project=planning_cast<const c::Project>(plan);
        const auto filter=planning_cast<const c::Filter>(project->child());
        const auto condition=planning_cast<const c::BinaryComparison>(filter->condition());
        check(bool(condition),"WHERE must retain its actual binary comparison");
        const auto actual=reversed?condition->right():condition->left();
        check(condition->binding_matches_input() && c::is_bound_bigint_column_offset(*actual) &&
            condition->left()->data_type()==d::LogicalType::BIGINT && condition->right()->data_type()==d::LogicalType::BIGINT &&
            actual->throwable(),"WHERE preserves actual checked arithmetic and its qualified BIGINT comparison");
        if(std::string(op)==">" && !reversed && !int4) {
            for(const auto &other:std::vector<Expression>{value,arithmetic_expression(ExpressionKind::Subtract,value,integer_expression(1))}) {
                auto columns=query;columns.native_blocks[0].filter=comparison_expression(">",offset,other);
                const auto result=build_readable_query(connection,columns);
                validate_native_analyzer_read_plan(connection,result);
                validate_native_optimizer_read_plan(connection,result,c::OptimizerReadPhase::Before);
            }
        }
        CatalystExpressionCompiler protected_compiler(connection,c::AttributeSeq(filter->child()->output()),true);
        const auto protected_condition=protected_compiler.compile(condition);
        check(protected_condition && d::ExpressionBarrier::Contains(*protected_condition),
            "WHERE checked arithmetic must retain its native error barrier before local optimization");
        if(std::string(op)==">" && !reversed && !int4) {
            const auto snapshot=snapshot_native_expression(connection,*protected_condition);
            const auto restored=restore_native_expression(connection,snapshot);
            check(restored && d::ExpressionBarrier::Contains(*restored) && restored->GetReturnType()==d::LogicalType::BOOLEAN,
                "native expression serialization must preserve checked WHERE barriers and result type");
            CatalystExpressionCompiler ordinary(connection,c::AttributeSeq(filter->child()->output()));
            const auto ordinary_condition=ordinary.compile(condition);
            check(ordinary_condition && d::ExpressionBarrier::Contains(*ordinary_condition),
                "value-position comparisons also retain checked operands against native constant movement");
        }
        auto invalid=std::make_shared<BoundExpression>(*comparison);
        invalid->children[reversed?1:0]=arithmetic_expression(ExpressionKind::Add,offset,integer_expression(1));
        auto bad=query;bad.native_blocks[0].filter=invalid;
        check(admitted_scalar_query(connection,bad)->resolved(),"qualified arithmetic is independent of scalar position and offset shape");
        if(int4) {
            auto outside=std::make_shared<BoundExpression>(*threshold);outside->integer=std::numeric_limits<int64_t>::max();
            invalid=std::make_shared<BoundExpression>(*comparison);invalid->children[reversed?0:1]=outside;
            bad=query;bad.native_blocks[0].filter=invalid;
            rejects([&]{build_readable_query(connection,bad);},"out of range");
        }
        for(bool disjunction:{false,true}) {
            auto combined=std::make_shared<BoundExpression>(BoundExpression{disjunction?ExpressionKind::Or:ExpressionKind::And,
                {LogicalTypeId::Boolean},true,0,0,{},{},0,{comparison,comparison_expression(">=",value,integer_expression(0))}});
            auto boolean=query;boolean.native_blocks[0].filter=combined;
            const auto result=build_readable_query(connection,boolean);
            validate_native_analyzer_read_plan(connection,result);
            validate_native_optimizer_read_plan(connection,result,c::OptimizerReadPhase::Before);
        }
        auto null_condition=std::make_shared<BoundExpression>(*comparison);
        null_condition->children[reversed?0:1]=null_expression({int4?LogicalTypeId::Integer:LogicalTypeId::BigInt});
        auto unknown=query;unknown.native_blocks[0].filter=null_condition;
        const auto null_plan=build_readable_query(connection,unknown);
        validate_native_analyzer_read_plan(connection,null_plan);
        validate_native_optimizer_read_plan(connection,null_plan,c::OptimizerReadPhase::Before);
        // Raw arithmetic is not a Boolean predicate. IS NULL uses the same
        // bound arithmetic definition and preserves its error domain.
        bad=query;bad.native_blocks[0].filter=offset;
        rejects([&]{build_readable_query(connection,bad);},"native filter type");
        bad=query;bad.native_blocks[0].filter=std::make_shared<BoundExpression>(BoundExpression{
            ExpressionKind::IsNull,{LogicalTypeId::Boolean},false,0,0,{},{},0,{offset}});
        check(admitted_scalar_query(connection,bad)->resolved(),"qualified arithmetic is independent of scalar position and offset shape");
    }
}
void typed_scalar_closure(d::Connection &connection) {
    const LogicalSchema schema{{1,"i",{LogicalTypeId::Integer},true},{2,"j",{LogicalTypeId::Integer},false},
        {3,"d",{LogicalTypeId::Decimal,4,1},true},{4,"e",{LogicalTypeId::Decimal,4,1},true},
        {5,"day",{LogicalTypeId::Date},true},{6,"f",{LogicalTypeId::Double},true}};
    auto query=test::scan_query_fixture("typed_scalars",TableDefinition({},schema));
    const auto i=test::query_column(query,1,"i"),j=test::query_column(query,1,"j"),
        dcol=test::query_column(query,1,"d"),ecol=test::query_column(query,1,"e"),
        day=test::query_column(query,1,"day"),floating=test::query_column(query,1,"f");
    const auto binary=[](ExpressionKind kind,LogicalType type,Expression left,Expression right) -> Expression {
        return std::make_shared<BoundExpression>(BoundExpression{kind,type,true,0,0,{},{},0,{left,right}});
    };
    const auto constant=[](ExpressionKind kind,LogicalType type,const char *text) -> Expression {
        return std::make_shared<BoundExpression>(BoundExpression{kind,type,false,0,0,{},text,0,{}});
    };
    for (const auto kind : {ExpressionKind::Add,ExpressionKind::Subtract,ExpressionKind::Multiply}) {
        const auto expression=binary(kind,{LogicalTypeId::Integer},i,j);
        const auto nested=binary(kind,{LogicalTypeId::Integer},expression,j);
        auto input=query;test::query_outputs(input,{{"value",nested}});
        input.native_blocks[0].filter=comparison_expression(">",nested,integer_expression(0));
        const auto plan=planning_cast<const c::Project>(admitted_scalar_query(connection,input));
        const auto filter=planning_cast<const c::Filter>(plan->child());
        const auto alias=planning_cast<const c::Alias>(plan->project_list()[0]);
        const auto arithmetic=planning_cast<const c::BinaryArithmetic>(alias->child());
        check(arithmetic && arithmetic->binding_matches_input() && arithmetic->data_type()==d::LogicalType::INTEGER,
            "nested arithmetic retains native INTEGER signatures instead of forced BIGINT offsets");
        CatalystExpressionCompiler compiler(connection,c::AttributeSeq(filter->child()->output()),true);
        const auto native_condition=compiler.compile(filter->condition());
        check(native_condition && d::ExpressionBarrier::Contains(*native_condition),
            "general checked arithmetic remains protected in the WHERE candidate domain");
        auto ordered=input;ordered.native_blocks[0].filter={};
        test::query_outputs(ordered,{{"visible",j}});
        ordered.native_blocks[0].order={{nested,false,false},{nested,true,true}};
        auto result=planning_cast<const c::Project>(admitted_scalar_query(connection,ordered));
        auto sort=planning_cast<const c::Sort>(result->child());
        auto evaluated=sort?planning_cast<const c::Project>(sort->child()):execution::PlanningBorrow<const c::Project>{};
        check(evaluated && evaluated->project_list().size()==2 &&
            sort->order().at(0)->child()->fast_equals(*sort->order().at(1)->child()) && result->output().size()==1,
            "repeated hidden computed ordering evaluates one key slot and restores the public schema");
    }
    for (const auto kind : {ExpressionKind::Add,ExpressionKind::Subtract,ExpressionKind::Multiply}) {
        const LogicalType result=kind==ExpressionKind::Multiply?LogicalType{LogicalTypeId::Decimal,8,2}:LogicalType{LogicalTypeId::Decimal,5,1};
        auto input=query;test::query_outputs(input,{{"decimal",binary(kind,result,dcol,ecol)},
            {"floating",binary(kind,{LogicalTypeId::Double},floating,floating)}});
        check(admitted_scalar_query(connection,input)->resolved(),"native Decimal precision and DOUBLE arithmetic compose");
    }
    auto int_day=std::make_shared<BoundExpression>(*integer_expression(1));int_day->type={LogicalTypeId::Integer};
    for (auto kind : {ExpressionKind::Add,ExpressionKind::Subtract}) {
        auto input=query;test::query_outputs(input,{{"day",binary(kind,{LogicalTypeId::Date},day,int_day)}});
        check(admitted_scalar_query(connection,input)->resolved(),"DATE arithmetic uses the existing prepared day role");
        test::query_outputs(input, {{"day", binary(kind, {LogicalTypeId::Date}, day, integer_expression(1))}});
        rejects([&] { build_catalyst_query(connection, input); }, "requires a prepared day count");
    }
    auto literals=query;test::query_outputs(literals,{
        {"decimal",constant(ExpressionKind::DecimalLiteral,{LogicalTypeId::Decimal,2,1},"1.2")},
        {"floating",constant(ExpressionKind::DoubleLiteral,{LogicalTypeId::Double},"1.25")},
        {"date",cast_expression(constant(ExpressionKind::TextLiteral,{LogicalTypeId::Varchar},"2024-02-29"),{LogicalTypeId::Date})},
        {"timestamp",cast_expression(constant(ExpressionKind::TextLiteral,{LogicalTypeId::Varchar},"2024-02-29 12:34:56"),{LogicalTypeId::Timestamp})}});
    check(admitted_scalar_query(connection,literals)->resolved(),"typed literals and temporal Cast keep native types");
    auto invalid=literals;test::query_outputs(invalid,{{"wrong",constant(ExpressionKind::DateLiteral,{LogicalTypeId::Integer},"1")}});
    rejects([&]{build_readable_query(connection,invalid);},"unsupported native composition expression");
    invalid=literals;test::query_outputs(invalid,{{"overflow",constant(ExpressionKind::DecimalLiteral,{LogicalTypeId::Decimal,2,1},"123.4")}});
    rejects([&]{build_readable_query(connection,invalid);},"Could not convert");
    auto integral=query;test::query_outputs(integral,{{"quotient",binary(ExpressionKind::Divide,{LogicalTypeId::Integer},i,j)}});
    check(admitted_scalar_query(connection,integral)->resolved(),"bounded integral division retains its checked output Cast");
    auto unqualified=query;test::query_outputs(unqualified,{{"quotient",binary(ExpressionKind::Divide,{LogicalTypeId::Double},floating,floating)}});
    check(admitted_scalar_query(connection,unqualified)->resolved(),"DOUBLE division binds the default native IEEE settings");
    d::DuckDB qualified_database(nullptr);d::Connection qualified(qualified_database);
    auto config=qualified.Query("SET ieee_floating_point_ops=false");
    check(static_cast<bool>(config),"native IEEE setting returns a result");
    if(config->HasError())config->ThrowError();
    check(admitted_scalar_query(qualified,unqualified)->resolved(),"DOUBLE division also binds explicit non-IEEE native settings");
}
void arithmetic_filter_scope(d::Connection &connection) {
    const LogicalSchema schema{{7,"k",{LogicalTypeId::BigInt},true},{31,"v",{LogicalTypeId::BigInt},false}};
    const TableCatalog tables{{"left",TableDefinition({},schema)},{"right",TableDefinition({},schema)}};
    auto query=test::join_query_fixture(tables,"left","right");
    const auto key=test::query_column(query,1,"k");
    query.native_blocks[0].filter=comparison_expression(">",arithmetic_expression(ExpressionKind::Add,key,integer_expression(1)),integer_expression(0));
    check(admitted_scalar_query(connection,query)->resolved(),"bound Join fields remain visible to arithmetic WHERE");
    auto aggregate=test::scan_query_fixture("aggregate_input",TableDefinition({},schema));
    auto &block=aggregate.native_blocks[0];block.aggregation=true;
    block.aggregates={{"count_star",{LogicalTypeId::BigInt},{},false,{}}};
    block.filter=comparison_expression(">",arithmetic_expression(ExpressionKind::Add,test::query_column(aggregate,1,"k"),integer_expression(1)),integer_expression(0));
    test::query_outputs(aggregate,{{"rows",test::aggregate_reference({LogicalTypeId::BigInt},1)}});
    check(admitted_scalar_query(connection,aggregate)->resolved(),"aggregate input WHERE retains bound arithmetic");
}
void arithmetic_sort_preparation(d::Connection &connection) {
    namespace e=lemo::execution;
    auto range=planning_node<c::Range>(0,10,1,4);
    auto scan=planning_node<e::RangeExec>(range);scan->set_logical_link(range);
    const auto attribute=scan->output().at(0);
    auto filtered=planning_node<e::FilterExec>(planning_node<c::IsNotNull>(attribute),scan);
    auto expression=bind_native_binary_arithmetic(connection,planning_node<c::Add>(attribute,planning_node<c::Literal>(d::Value::BIGINT(1))));
    auto order=planning_node<c::SortOrder>(expression,c::SortDirection::descending(),c::NullOrdering::nulls_last());
    e::NativeBatchPreparationOptions options;
    options.remove_redundant_projects=false;options.remove_redundant_sorts=false;
    options.ordering_aware_limit_offset=false;options.replace_hash_with_sort_aggregate=false;
    options.remove_redundant_window_group_limits=false;options.optimize_out_repartition=false;
    for(bool global:{false,true}) {
        auto sort=planning_node<e::SortExec>(c::SortOrder::Ordering{order},global,filtered,9);
        auto prepared=e::prepare_native_batch_plan(sort,options);
        auto public_project=planning_cast<const e::ProjectExec>(prepared);
        auto sorted=public_project?planning_cast<const e::SortExec>(public_project->child()):e::PlanningBorrow<const e::SortExec>{};
        auto input=sorted?sorted->child():e::SparkPlan::Ptr{};
        if(global) {
            auto exchange=planning_cast<const e::exchange::ShuffleExchangeExec>(input);
            check(bool(exchange),"global expression Sort still requires a Range Exchange");input=exchange->child();
        }
        auto keys=planning_cast<const e::ProjectExec>(input);
        auto alias=keys && !keys->project_list().empty()?planning_cast<const c::Alias>(keys->project_list().back()):e::PlanningBorrow<const c::Alias>{};
        check(public_project && sorted && keys && alias && keys->child()==filtered &&
            alias->child()->fast_equals(*expression) && keys->output().size()==2 &&
            prepared->output()==sort->output() && sorted->test_spill_frequency()==9 &&
            sorted->sort_order().at(0)->child()->fast_equals(*alias->to_attribute()),
            "mandatory key slots follow Filter, retain checked arithmetic and restore public output");
        auto again=e::prepare_native_batch_plan(prepared,options);
        check(again->fast_equals(*prepared),"sort key preparation is idempotent");
    }
    auto topk=planning_node<e::TakeOrderedAndProjectExec>(7,c::SortOrder::Ordering{order},
        e::TakeOrderedAndProjectExec::NamedList{attribute},filtered,2);
    auto prepared=planning_cast<const e::TakeOrderedAndProjectExec>(e::prepare_native_batch_plan(topk,options));
    auto keys=prepared?planning_cast<const e::ProjectExec>(prepared->child()):e::PlanningBorrow<const e::ProjectExec>{};
    check(keys && keys->child()==filtered && keys->output().size()==2 && prepared->output()==topk->output() &&
        prepared->limit()==7 && prepared->offset()==2 &&
        bool(planning_cast<const c::AttributeReference>(prepared->sort_order().at(0)->child())),
        "TopK keeps internal keys in candidates and its original final projection/offset");
}
void hidden_terminal_order(d::Connection &connection) {
    const LogicalSchema schema{{7,"k",{LogicalTypeId::BigInt},true},{31,"v",{LogicalTypeId::BigInt},true},{53,"payload",{LogicalTypeId::BigInt},false}};
    for(int shape:{0,1,2,3})for(bool descending:{false,true})for(bool nulls_first:{false,true}) {
        auto query=test::scan_query_fixture("hidden_source",TableDefinition({},schema));
        const auto key=test::query_column(query,1,"k"),value=test::query_column(query,1,"v"),payload=test::query_column(query,1,"payload");
        if(shape==0)test::query_outputs(query,{{"result",value}});
        if(shape==1)test::query_outputs(query,{{"result",payload}});
        if(shape==2)test::query_outputs(query,{{"k",payload},{"again",payload}});
        if(shape==3)test::query_outputs(query,{{"result",key}});
        auto &block=query.native_blocks.front();
        block.filter=comparison_expression(">=",payload,integer_expression(0));
        block.order={{key,descending,nulls_first},{value,!descending,!nulls_first},{key,descending,nulls_first}};
        const auto result=build_readable_query(connection,query);
        const auto final=planning_cast<const c::Project>(result);
        const auto sort=final?planning_cast<const c::Sort>(final->child()):execution::PlanningBorrow<const c::Sort>{};
        const auto expanded=sort?planning_cast<const c::Project>(sort->child()):execution::PlanningBorrow<const c::Project>{};
        check(final && sort && expanded && sort->global() && result->resolved() && sort->order().size()==3,
            "hidden ORDER BY uses Project(Sort(expanded Project)) without Limit or Offset");
        const auto output=final->output(),input=expanded->output();
        const size_t visible=shape==2?2:1,missing=shape==1 || shape==2?2:1;
        check(output.size()==visible && input.size()==visible+missing,
            "only distinct missing identities are appended, repeated keys do not duplicate columns");
        for(size_t i=0;i<visible;++i)check(output.at(i)->fast_equals(*input.at(i)) &&
            planning_cast<const c::AttributeReference>(final->project_list()[i]),
            "final projection restores exact public ExprId, name, type and nullability");
        if(shape==2)check(output.at(0)->name()=="k" && output.at(0)->expr_id()!=output.at(1)->expr_id(),
            "misleading labels and repeated public values preserve independent output identities");
        const auto source=expanded->child()->output();
        CatalystExpressionCompiler compiler(connection,c::AttributeSeq(input));
        for(size_t i=0;i<sort->order().size();++i) {
            const auto reference=planning_cast<const c::AttributeReference>(sort->order().at(i)->child());
            const auto expected=i==1?(shape==0?input.at(0):source.at(1)):(shape==3?input.at(0):source.at(0));
            check(reference && reference->expr_id()==expected->expr_id() &&
                sort->order().at(i)->native_binding() && sort->order().at(i)->binding_matches_input(),
                "mixed hidden/visible keys bind to actual expanded slots, never output labels");
            check(sort->order().at(i)->direction().is_ascending()==(i==1?descending:!descending) &&
                sort->order().at(i)->null_ordering().is_nulls_first()==(i==1?!nulls_first:nulls_first),
                "each hidden and visible key retains independent direction and NULL order");
            (void)compiler.compile_order(*sort->order().at(i));
        }
        validate_native_optimizer_read_plan(connection,result,c::OptimizerReadPhase::Before);
        for(uint64_t skip:{uint64_t{0},uint64_t{3}}) {
            auto limited=query;auto &slice=limited.native_blocks[0];slice.has_slice=true;slice.limit=2;slice.offset=skip;
            const auto global=planning_cast<const c::GlobalLimit>(build_readable_query(connection,limited));
            const auto local=global?planning_cast<const c::LocalLimit>(global->child()):execution::PlanningBorrow<const c::LocalLimit>{};
            const auto offset=local?planning_cast<const c::Offset>(local->child()):execution::PlanningBorrow<const c::Offset>{};
            const auto visible=local?planning_cast<const c::Project>(offset?offset->child():local->child()):execution::PlanningBorrow<const c::Project>{};
            check(global && local && bool(offset)==bool(skip) && visible &&
                planning_cast<const c::Sort>(visible->child()) && visible->output().size()==output.size(),
                "hidden LIMIT/OFFSET retains original Limit.apply above Project(Sort), with unchanged public width");
            check(planning_cast<const c::Literal>(global->limit_expr())->value().GetValue<int32_t>()==2,
                "hidden LIMIT retains count instead of eagerly adding OFFSET");
            validate_native_optimizer_read_plan(connection,global,c::OptimizerReadPhase::Before);
            slice.limit=0;
            const auto empty=planning_cast<const c::GlobalLimit>(build_readable_query(connection,limited));
            const auto bound=empty?planning_cast<const c::Literal>(empty->limit_expr()):execution::PlanningBorrow<const c::Literal>{};
            check(bound && bound->value().GetValue<int32_t>()==0,"hidden ORDER retains its zero LIMIT");
            slice.limit.reset();const auto unbounded=build_readable_query(connection,limited);
            check(unbounded->resolved() && unbounded->output().size()==result->output().size() &&
                !unbounded->exists([](const auto &node) { return bool(planning_cast<const c::GlobalLimit>(node)) ||
                    bool(planning_cast<const c::LocalLimit>(node)); }),
                "hidden ORDER/optional OFFSET retains public columns without inventing an unbounded LIMIT");
            const auto large_limit = int64_t(std::numeric_limits<int32_t>::max()) + 1;
            slice.limit = uint64_t(large_limit);
            slice.offset = 1;
            const auto large = planning_cast<const c::Project>(build_readable_query(connection, limited));
            const auto sort = large ? planning_cast<const c::Sort>(large->child()) : execution::PlanningBorrow<const c::Sort>{};
            check(sort && sort->global() && sort->order().size()==block.order.size() &&
                large->output().size()==output.size(),"wide slice retains all ORDER clauses and public width");
            for(size_t i=0;i<sort->order().size();++i) {
                check(sort->order()[i]->is_ascending()!=block.order[i].descending &&
                    sort->order()[i]->null_ordering().is_nulls_first()==block.order[i].nulls_first,
                    "wide slice retains direction and explicit NULL placement");
            }
            slice.limit = uint64_t(std::numeric_limits<int64_t>::max()) + 1;
            rejects([&] { build_readable_query(connection, limited); }, "native block slice bounds");
        }
        auto foreign=query;auto unknown=std::make_shared<BoundExpression>(*key);unknown->column_id=999;
        foreign.native_blocks[0].order={{unknown,false,false}};
        rejects([&]{build_readable_query(connection,foreign);},"column");
        auto complex=query;complex.native_blocks[0].order={{arithmetic_expression(ExpressionKind::Add,key,integer_expression(1)),false,false}};
        check(build_readable_query(connection,complex)->resolved(),"BIGINT offset ordering retains its bound expression");
    }
}
void joins(d::Connection &connection) {
    const LogicalSchema schema{{17,"k",{LogicalTypeId::BigInt},false},{29,"v",{LogicalTypeId::BigInt},false}};
    TableDefinition table({},schema);TableCatalog tables{{"left",table},{"right",table}};
    for(auto kind:{NativeJoinKind::Inner,NativeJoinKind::Left,NativeJoinKind::Right,NativeJoinKind::Full}) {
        auto query=test::join_query_fixture(tables,"left","right",kind);
        // BoundRelation/source IDs are global descriptors; join leaves and
        // BoundExpression.relation_id address query-local input occurrences.
        query.relational->relations[0].id=41;query.relational->relations[1].id=99;query.native_blocks[0].inputs[0].source=41;query.native_blocks[0].inputs[1].source=99;
        auto lhs=std::make_shared<BoundExpression>(*test::query_column(query,1,"k"));lhs->nullable=(kind==NativeJoinKind::Right || kind==NativeJoinKind::Full);
        auto rhs=std::make_shared<BoundExpression>(*test::query_column(query,2,"k"));rhs->nullable=(kind==NativeJoinKind::Left || kind==NativeJoinKind::Full);
        query.native_blocks[0].joins.back().condition=comparison_expression("=",lhs,rhs);
        test::query_outputs(query,{{"lhs",lhs},{"rhs",rhs}});
        auto plan=planning_cast<const c::Project>(build_catalyst_query(connection,query));auto join=planning_cast<const c::Join>(plan->child());
        check(join && join->resolved() && join->duplicate_resolved(),"actual permanent Join with distinct source occurrence IDs");
        check(plan->output().at(0)->nullable()==(kind==NativeJoinKind::Right || kind==NativeJoinKind::Full) && plan->output().at(1)->nullable()==(kind==NativeJoinKind::Left || kind==NativeJoinKind::Full),"outer join extension comes from permanent Join outputs, not prejoin PG nullable field");
        check(join->left()->output().at(0)->expr_id()!=join->right()->output().at(0)->expr_id(),"equal schemas never merge input identities");
    }
    auto self=test::join_query_fixture(tables,"left","right");self.relational->relations.pop_back();self.native_blocks[0].inputs[1].source=1;
    test::query_outputs(self,{{"left_key",test::query_column(self,1,"k")},{"right_key",test::query_column(self,2,"k")}});
    auto project=planning_cast<const c::Project>(build_catalyst_query(connection,self));auto join=planning_cast<const c::Join>(project->child());
    auto lhs_alias=planning_cast<const c::SubqueryAlias>(join->left()),rhs_alias=planning_cast<const c::SubqueryAlias>(join->right());
    auto lhs_scan=planning_cast<const c::DataSourceRelation>(lhs_alias->child()),rhs_scan=planning_cast<const c::DataSourceRelation>(rhs_alias->child());
    auto lhs_table=planning_cast<const NativeQueryTable>(lhs_scan->table()),rhs_table=planning_cast<const NativeQueryTable>(rhs_scan->table());
    check(lhs_table->relation().id==rhs_table->relation().id && lhs_alias->output().at(0)->expr_id()!=rhs_alias->output().at(0)->expr_id(),"same global source used twice still has distinct local occurrence identities");
}
// PG buildMergedJoinVar/flatten_join_alias_vars produce these owned shapes.
// This exercises their LP consumption, not the PG parser or alias flattener.
void merged_join_columns(d::Connection &connection) {
    const LogicalSchema left_schema{{17,"k",{LogicalTypeId::Integer},false},{29,"v",{LogicalTypeId::BigInt},false}};
    const LogicalSchema right_schema{{17,"k",{LogicalTypeId::BigInt},false},{29,"v",{LogicalTypeId::BigInt},false}};
    const TableCatalog tables{{"left",TableDefinition({},left_schema)},{"right",TableDefinition({},right_schema)}};
    for(auto kind:{NativeJoinKind::Inner,NativeJoinKind::Left,NativeJoinKind::Right,NativeJoinKind::Full}) {
        auto query=test::join_query_fixture(tables,"left","right",kind);
        const auto column=[&](uint32_t input,const char *name) -> Expression {
            auto value=*test::query_column(query,input,name);
            value.nullable=input==1?(kind==NativeJoinKind::Right || kind==NativeJoinKind::Full):
                (kind==NativeJoinKind::Left || kind==NativeJoinKind::Full);
            return std::make_shared<const BoundExpression>(value);
        };
        const auto left=column(1,"k"),right=column(2,"k");
        query.native_blocks[0].joins.back().condition=comparison_expression("=",left,right);
        const auto cast_left=cast_expression(left,{LogicalTypeId::BigInt});
        Expression key_value;
        if(kind==NativeJoinKind::Full) {
            BoundExpression merged{ExpressionKind::Coalesce,{LogicalTypeId::BigInt},true};merged.children={cast_left,right};
            key_value=std::make_shared<const BoundExpression>(merged);
        } else key_value=kind==NativeJoinKind::Left?cast_left:right;
        // PG prefers an uncoerced Var for INNER, left for LEFT, right for RIGHT,
        // and COALESCE for FULL. The native descriptor uses unique output names.
        test::query_outputs(query, {{"k", key_value}, {"v", column(1, "v")}, {"v", column(2, "v")}});
        rejects([&] { (void)encode_native_query(query); }, "invalid/duplicate column ID or name");
        test::query_outputs(query, {{"k", key_value}, {"left_v", column(1, "v")}, {"right_v", column(2, "v")}});
        const auto wire=encode_native_query(query);query=decode_native_query(wire);check(encode_native_query(query)==wire,"merged Join columns survive the owned codec");
        const auto plan=admitted_scalar_query(connection,query);validate_native_optimizer_read_plan(connection, with_admitted_scan_fixture(plan), c::OptimizerReadPhase::After);
        const auto project=planning_cast<const c::Project>(plan);const auto join=planning_cast<const c::Join>(project->child());
        check(join && join->duplicate_resolved() && project->output().size()==3 && project->output().at(1)->name()=="left_v" &&
            project->output().at(2)->name()=="right_v" && project->output().at(1)->expr_id()!=project->output().at(2)->expr_id(),"merged key and same-named source payloads preserve output positions and identities");
        const auto output=join->output();
        for(size_t i=0;i<output.size();++i)check(output.at(i)->nullable()==(i<2?
            kind==NativeJoinKind::Right || kind==NativeJoinKind::Full:kind==NativeJoinKind::Left || kind==NativeJoinKind::Full),"outer extension belongs to actual Join output fields");
        const auto merged=planning_cast<const c::Alias>(project->project_list()[0])->child();
        check(merged->data_type()==d::LogicalType::BIGINT,"merged key retains its real common type");
        if(kind==NativeJoinKind::Full) {
            const auto coalesce=planning_cast<const c::Coalesce>(merged);check(bool(coalesce),"FULL merged key stays standard Coalesce");
            const auto left_cast=planning_cast<const c::Cast>(coalesce->children()[0]);
            const auto left_key=left_cast?planning_cast<const c::AttributeReference>(left_cast->child()):execution::PlanningBorrow<const c::AttributeReference>{};
            const auto right_key=planning_cast<const c::AttributeReference>(coalesce->children()[1]);
            check(left_key && right_key && left_key->nullable() && right_key->nullable() && left_key->expr_id()==output.at(0)->expr_id() &&
                right_key->expr_id()==output.at(2)->expr_id(),"FULL merged key uses null-extended actual fields rather than base schema facts");
            const auto native_key=CatalystExpressionCompiler(connection,c::AttributeSeq(output)).compile(coalesce);
            check(native_key && native_key->GetReturnType()==d::LogicalType::BIGINT,"merged key compiles against both actual Join fields");
            auto access=execution::CurrentAccess::get();
            const auto literal=[&](d::Value value) {return c::NodeFactory<c::Literal>::make(access,std::move(value));};
            CatalystExpressionCompiler compiler(connection,c::AttributeSeq({}));
            auto unmatched=coalesce->with_new_children({literal(d::Value(d::LogicalType::BIGINT)),literal(d::Value::BIGINT(7))});
            check(compiler.evaluate_constant(unmatched).GetValue<int64_t>()==7,"FULL merged expression retains a right-only key");
            auto both_null=coalesce->with_new_children({literal(d::Value(d::LogicalType::BIGINT)),literal(d::Value(d::LogicalType::BIGINT))});
            check(compiler.evaluate_constant(both_null).IsNull(),"two NULL keys remain NULL");
            // A second FULL USING expands to nested Coalesce, without creating
            // a fake local input for the first join's merged column.
            auto nested=query;auto &block=nested.native_blocks[0];
            nested.relational->relations.push_back({3,"third","t",TableDefinition({},right_schema)});
            block.inputs.push_back({3,0,"t",right_schema});
            auto third_column=*bind_column(3,"t",right_schema,"k");third_column.nullable=true;
            const Expression third=std::make_shared<const BoundExpression>(third_column);
            block.joins.push_back({3,0,0,NativeJoinKind::Inner,{}});
            block.joins.push_back({0,3,4,NativeJoinKind::Full,comparison_expression("=",key_value,third)});block.join_root=5;
            BoundExpression outer_key{ExpressionKind::Coalesce,{LogicalTypeId::BigInt},true};outer_key.children={key_value,third};
            test::query_outputs(nested,{{"k",std::make_shared<const BoundExpression>(outer_key)}});
            const auto nested_plan=admitted_scalar_query(connection,decode_native_query(encode_native_query(nested)));
            const auto nested_project=planning_cast<const c::Project>(nested_plan);
            const auto nested_key=planning_cast<const c::Coalesce>(planning_cast<const c::Alias>(nested_project->project_list()[0])->child());
            check(nested_key && nested_key->references().size()==3 && planning_cast<const c::Coalesce>(nested_key->children()[0]) &&
                nested_plan->missing_input().empty(),"chained FULL merged keys retain three actual input identities and nested Coalesce");
            validate_native_optimizer_read_plan(connection, with_admitted_scan_fixture(nested_plan), c::OptimizerReadPhase::After);
        } else {
            const auto cast=planning_cast<const c::Cast>(merged);
            const auto selected=planning_cast<const c::AttributeReference>(cast?cast->child():merged);
            check(selected && selected->expr_id()==output.at(kind==NativeJoinKind::Left?0:2)->expr_id(),"merged key chooses the PG-bound side without rebinding by name");
        }
    }
}
// PG exports canonical instructions only after its actual OID/namespace admission.
// These fixtures exercise the owned instruction adapter, not that PG admission.
void aggregates(d::Connection &connection) {
    const LogicalSchema schema{{7,"k",{LogicalTypeId::BigInt},true},{31,"v",{LogicalTypeId::Integer},true}};
    auto query=test::scan_query_fixture("aggregate_source",TableDefinition({},schema));
    auto &block=query.native_blocks[0];block.aggregation=true;
    const auto key=test::query_column(query,1,"k"),value=test::query_column(query,1,"v");
    block.filter=comparison_expression(">",key,integer_expression(-10));
    block.aggregates={{"count",{LogicalTypeId::BigInt},{value},false,{}},
                      {"count_star",{LogicalTypeId::BigInt},{},false,{}}};
    const auto count=test::aggregate_reference({LogicalTypeId::BigInt},1,false);
    const auto star=test::aggregate_reference({LogicalTypeId::BigInt},2,false);
    test::query_outputs(query,{{"values",count},{"rows",star},{"again",count}});
    auto project=planning_cast<const c::Project>(build_readable_query(connection,query));
    auto aggregate=planning_cast<const c::Aggregate>(project->child());
    check(aggregate && aggregate->resolved() && aggregate->grouping_expressions().empty() &&
        aggregate->aggregate_expressions().size()==2 && aggregate->child()->node_name()=="Filter",
        "global ingress retains real Aggregate/Filter and both occurrence slots");
    const auto function_at=[](execution::PlanningBorrow<const c::Aggregate> node,size_t slot) {
        auto alias=planning_cast<const c::Alias>(node->aggregate_expressions().at(slot));
        auto expression=planning_cast<const c::AggregateExpression>(alias->child());
        check(bool(expression),"aggregate slot is an actual AggregateExpression");
        return planning_cast<const c::NativeAggregateFunction>(expression->aggregate_function());
    };
    const auto native_count=function_at(aggregate,0),native_star=function_at(aggregate,1);
    check(native_count && native_star && native_count_role(*native_count)==NativeCountRole::Arguments &&
        native_count_role(*native_star)==NativeCountRole::Star && native_count->children().size()==1 &&
        native_star->children().empty() && !native_count->nullable() && !native_star->nullable(),
        "Count and CountStar are qualified fixed native implementations with distinct NULL policy");
    auto first=planning_cast<const c::Alias>(project->project_list()[0]);
    auto again=planning_cast<const c::Alias>(project->project_list()[2]);
    check(first->child()->fast_equals(*again->child()) && first->expr_id()!=again->expr_id() &&
        project->output().at(0)->name()=="values" && project->output().at(2)->name()=="again",
        "repeated slots share the actual aggregate identity but public aliases remain distinct");
    auto grouped=query;grouped.native_blocks[0].groups={key};
    test::query_outputs(grouped,{{"group_key",key},{"rows",star}});
    auto grouped_project=planning_cast<const c::Project>(build_readable_query(connection,grouped));
    auto grouped_aggregate=planning_cast<const c::Aggregate>(grouped_project->child());
    auto group=planning_cast<const c::AttributeReference>(grouped_aggregate->grouping_expressions().at(0));
    auto selected=planning_cast<const c::Alias>(grouped_project->project_list()[0]);
    check(group && selected->child()->references().contains(*group) &&
        group->expr_id()==grouped_aggregate->child()->output().at(0)->expr_id(),
        "group output keeps the actual source occurrence identity");
    auto grouped_star=grouped;grouped_star.native_blocks[0].aggregates.erase(grouped_star.native_blocks[0].aggregates.begin());
    test::query_outputs(grouped_star,{{"rows",count}});
    check(build_readable_query(connection,grouped_star)->resolved(),"single actual group permits COUNTSTAR-only even if group is not public");
    auto integer_group=query;integer_group.native_blocks[0].groups={value};
    check(build_readable_query(connection,integer_group)->resolved(),"INTEGER grouping attribute is supported");
    // Spark PullOutGroupingExpressions preserves complete expression identity,
    // shares duplicate keys and keeps raw input columns outside aggregate scope.
    auto nullable_key=std::make_shared<BoundExpression>(BoundExpression{
        ExpressionKind::IsNull,{LogicalTypeId::Boolean},false,0,0,{},{},0,{value}});
    auto same_key=std::make_shared<BoundExpression>(*nullable_key);
    auto negated=std::make_shared<BoundExpression>(BoundExpression{
        ExpressionKind::Scalar,{LogicalTypeId::Boolean},false,0,0,{},"not",0,{same_key}});
    auto compound=query;compound.native_blocks[0].groups={nullable_key,same_key};
    compound.native_blocks[0].having=same_key;
    test::query_outputs(compound,{{"key",same_key},{"not_key",negated},{"rows",star}});
    auto compound_project=planning_cast<const c::Project>(build_readable_query(connection,compound));
    auto having=planning_cast<const c::Filter>(compound_project->child());
    auto compound_aggregate=planning_cast<const c::Aggregate>(having->child());
    auto exported_key=compound_aggregate->output().at(0);
    auto selected_key=planning_cast<const c::Alias>(compound_project->project_list()[0]);
    auto selected_not=planning_cast<const c::Alias>(compound_project->project_list()[1]);
    check(compound_aggregate->grouping_expressions().size()==2 &&
        compound_aggregate->aggregate_expressions().size()==3 &&
        planning_cast<const c::IsNull>(compound_aggregate->grouping_expressions().at(0)) &&
        selected_key->child()->fast_equals(*exported_key) && having->condition()->fast_equals(*exported_key) &&
        planning_cast<const c::Not>(selected_not->child())->child()->fast_equals(*exported_key),
        "compound keys share one aggregate output across projection, nested expressions and HAVING");
    validate_native_analyzer_read_plan(connection,compound_project);
    validate_native_optimizer_read_plan(connection,compound_project,c::OptimizerReadPhase::Before);
    auto extracted=planning_cast<const c::Aggregate>(planning_node<c::PullOutGroupingExpressions>()->apply(compound_aggregate));
    auto grouping_project=planning_cast<const c::Project>(extracted->child());
    check(grouping_project && grouping_project->project_list().size()==compound_aggregate->child()->output().size()+1 &&
        extracted->grouping_expressions().at(0)->fast_equals(*extracted->grouping_expressions().at(1)) &&
        extracted->output().at(0)->expr_id()==exported_key->expr_id(),
        "source extraction owns one canonical pre-aggregate computation and retains public output identity");
    auto escaped=compound;test::query_outputs(escaped,{{"raw",value},{"rows",star}});
    rejects([&]{build_readable_query(connection,escaped);},"escapes its input scope");
    auto constant_group=query;constant_group.native_blocks[0].groups={integer_expression(7)};
    test::query_outputs(constant_group,{{"key",integer_expression(7)},{"rows",star}});
    check(build_readable_query(connection,constant_group)->resolved(),"foldable group stays in the grouped domain");
    auto cast_group=query;auto cast_key=cast_expression(value,{LogicalTypeId::BigInt});
    cast_group.native_blocks[0].groups={cast_key};
    test::query_outputs(cast_group,{{"key",cast_expression(value,{LogicalTypeId::BigInt})},{"rows",star}});
    check(build_readable_query(connection,cast_group)->resolved(),"bound Cast grouping key reuses its actual output");
    auto compound_sets=compound;compound_sets.native_blocks[0].having={};
    compound_sets.native_blocks[0].groups={nullable_key};compound_sets.native_blocks[0].grouping_sets={{0},{}};
    check(bool(build_readable_query(connection,compound_sets)),"computed GROUPING SETS key reaches the standard grouping descriptor");
    auto bad=query;test::query_outputs(bad,{{"bad",test::aggregate_reference({LogicalTypeId::BigInt},3)}});
    rejects([&]{build_readable_query(connection,bad);},"aggregate");
    bad=query;bad.native_blocks[0].aggregates[0].type={LogicalTypeId::Integer};
    test::query_outputs(bad,{{"bad",test::aggregate_reference({LogicalTypeId::Integer},1)}});
    rejects([&]{build_readable_query(connection,bad);},"count return type");
    bad=query;test::query_outputs(bad,{{"escaped",key},{"count",count}});
    rejects([&]{build_readable_query(connection,bad);},"escapes its input scope");
    bad=grouped;test::query_outputs(bad,{{"escaped",value},{"count",count}});
    rejects([&]{build_readable_query(connection,bad);},"escapes its input scope");
    bad=query;bad.native_blocks[0].aggregates[0].function="sum";
    rejects([&]{build_readable_query(connection,bad);},"PG output");
    auto sum_query=grouped;
    sum_query.native_blocks[0].aggregates={{"sum",{LogicalTypeId::Decimal,38,0},{value},false,{}}};
    test::query_outputs(sum_query,{{"key",key},{"total",test::aggregate_reference({LogicalTypeId::Decimal,38,0},1)}});
    auto sum_project=planning_cast<const c::Project>(build_readable_query(connection,sum_query));
    auto native_sum_project=planning_cast<const c::Project>(sum_project->child());
    auto sum_aggregate=planning_cast<const c::Aggregate>(native_sum_project->child());
    auto sum_alias=planning_cast<const c::Alias>(sum_aggregate->aggregate_expressions().at(1));
    auto sum_call=planning_cast<const c::AggregateExpression>(sum_alias->child());
    auto public_sum=planning_cast<const c::Alias>(sum_project->project_list()[1]);
    auto export_cast=planning_cast<const c::Cast>(public_sum->child());
    check(sum_call && sum_call->aggregate_function()->data_type()==d::LogicalType::HUGEINT &&
        sum_call->aggregate_function()->children()[0]->data_type()==d::LogicalType::INTEGER &&
        sum_aggregate->output().at(1)->data_type()==d::LogicalType::HUGEINT &&
        export_cast && export_cast->native_binding() && export_cast->child()->data_type()==d::LogicalType::HUGEINT &&
        export_cast->data_type()==d::LogicalType::DECIMAL(38,0),
        "SUM and its slot use DuckDB HUGEINT; only the public projection uses the existing NUMERIC bridge");
    validate_native_analyzer_read_plan(connection,sum_project);
    validate_native_optimizer_read_plan(connection,sum_project,c::OptimizerReadPhase::Before);
    // Two exports of the same aggregate separated by untouched keys. Both
    // casts must read their own slot, and the result order must survive.
    auto repeated_sum = sum_query;
    const auto total_ref = test::aggregate_reference({LogicalTypeId::Decimal,38,0}, 1);
    test::query_outputs(repeated_sum, {{"first_key", key}, {"first_total", total_ref},
                                       {"second_key", key}, {"second_total", total_ref}, {"last_key", key}});
    const auto exported = planning_cast<const c::Project>(build_readable_query(connection, repeated_sum));
    check(bool(exported), "repeated SUM requires a public projection");
    const auto slots = exported->child()->output();
    const auto aliases = exported->project_list();
    const auto &names = repeated_sum.native_blocks.front().output_schema;
    check(slots.size() == names.size() && aliases.size() == names.size(), "repeated SUM export width");
    for (size_t i = 0; i < names.size(); ++i) {
        const auto alias = planning_cast<const c::Alias>(aliases[i]);
        check(alias && alias->name() == names[i].name, "repeated SUM export order");
        auto child = alias->child();
        if (i == 1 || i == 3) {
            const auto cast = planning_cast<const c::Cast>(child);
            check(cast && cast->native_binding() && cast->data_type() == d::LogicalType::DECIMAL(38,0),
                "each repeated SUM needs the bound export cast");
            child = cast->child();
        }
        const auto slot = planning_cast<const c::Attribute>(child);
        check(slot && slot->expr_id() == slots[i]->expr_id(), "public projection changed the native input slot");
    }
    auto folded_cast=CatalystExpressionCompiler(connection,c::AttributeSeq(sum_aggregate->child()->output())).bind_cast(
        planning_node<c::Cast>(sum_call,d::LogicalType::DECIMAL(38,0)));
    auto folded=planning_node<c::Aggregate>(sum_aggregate->grouping_expressions(),c::Aggregate::AggregateList{
        sum_aggregate->aggregate_expressions().at(0),planning_node<c::Alias>(folded_cast,"total")},sum_aggregate->child());
    validate_native_analyzer_read_plan(connection,folded);
    validate_native_optimizer_read_plan(connection,folded,c::OptimizerReadPhase::Before);
    auto unbound=planning_node<c::Aggregate>(sum_aggregate->grouping_expressions(),c::Aggregate::AggregateList{
        sum_aggregate->aggregate_expressions().at(0),planning_node<c::Alias>(
            planning_node<c::Cast>(sum_call,d::LogicalType::DECIMAL(38,0)),"total")},sum_aggregate->child());
    rejects([&] { validate_native_analyzer_read_plan(connection,unbound); },"analyzed native binding");
    rejects([&] { validate_native_optimizer_read_plan(connection,unbound,c::OptimizerReadPhase::Before); },"analyzed native binding");
    auto derived=sum_query;
    NativeQueryBlock parent;
    parent.inputs={{0,1,"s",derived.native_blocks[0].output_schema}};
    parent.joins={{1,0,0,NativeJoinKind::Inner,{}}};parent.join_root=1;
    parent.aggregation=true;
    auto total=bind_column(1,"s",parent.inputs[0].schema,"total");
    parent.aggregates={{"count",{LogicalTypeId::BigInt},{total},false,{}}};
    parent.projections={{"n",test::aggregate_reference({LogicalTypeId::BigInt},1,false)}};
    parent.output_schema={{1,"n",{LogicalTypeId::BigInt},false}};
    derived.native_blocks.push_back(parent);derived.native_root=2;
    auto derived_project=planning_cast<const c::Project>(build_readable_query(connection,derived));
    auto parent_aggregate=planning_cast<const c::Aggregate>(derived_project->child());
    auto parent_call=function_at(parent_aggregate,0);
    check(parent_call && parent_call->children()[0]->data_type()==d::LogicalType::HUGEINT &&
        parent_aggregate->child()->output().at(1)->data_type()==d::LogicalType::HUGEINT &&
        !parent_aggregate->child()->exists([](const auto &node) {
            bool cast=false;for(const auto &expression:node->expressions())
                cast|=expression->exists([](const auto &child) { return bool(planning_cast<const c::Cast>(child)); });
            return cast;
        }),"derived SUM consumers inherit native HUGEINT without a premature public export cast");
    for(const auto &type:std::vector<LogicalType>{{LogicalTypeId::Decimal,37,0},{LogicalTypeId::Decimal,38,1}}) {
        auto wrong=sum_query;wrong.native_blocks[0].aggregates[0].type=type;
        test::query_outputs(wrong,{{"bad",test::aggregate_reference(type,1)}});
        rejects([&]{build_readable_query(connection,wrong);},"PG output");
    }
    bad=query;bad.native_blocks[0].aggregates[0].function="business.count";
    rejects([&]{build_readable_query(connection,bad);},"unsupported native aggregate name/arity");
    bad=query;bad.native_blocks[0].aggregates[0].arguments={integer_expression(1)};
    check(build_readable_query(connection,bad)->resolved(),"COUNT literal preserves its native argument/default contract");
    bad=query;bad.native_blocks[0].aggregates[0].arguments={};
    rejects([&]{build_readable_query(connection,bad);},"unsupported native aggregate name/arity");
    bad=query;bad.native_blocks[0].aggregates[1].arguments={value};
    rejects([&]{build_readable_query(connection,bad);},"native count_star arguments/distinct");
    bad=query;bad.native_blocks[0].aggregates[0].distinct=true;
    check(build_readable_query(connection,bad)->resolved(),"owned DISTINCT instruction reaches the Spark rewrite/strategy");
    bad=query;bad.native_blocks[0].aggregates[0].filter=block.filter;
    check(build_readable_query(connection,bad)->resolved(),"aggregate FILTER retains its bound Boolean input scope");
    // Ingress preserves the real zero-reference expression. The default
    // optimizer/Session tests own its Project(empty) and row-domain lowering.
    auto star_only=query;star_only.native_blocks[0].aggregates={block.aggregates[1]};
    test::query_outputs(star_only,{{"rows",count}});
    auto star_project=planning_cast<const c::Project>(build_readable_query(connection,star_only));
    auto star_aggregate=planning_cast<const c::Aggregate>(star_project->child());
    auto only_star=function_at(star_aggregate,0);
    check(star_aggregate && star_aggregate->resolved() && star_aggregate->grouping_expressions().empty() &&
        star_aggregate->aggregate_expressions().size()==1 && star_aggregate->references().empty() &&
        only_star && native_count_role(*only_star)==NativeCountRole::Star && only_star->children().empty(),
        "pure global CountStar remains a real zero-reference Aggregate without synthetic input fields");
    auto unused_value=query;test::query_outputs(unused_value,{{"rows",star}});
    auto unused_project=planning_cast<const c::Project>(build_readable_query(connection,unused_value));
    auto unused_aggregate=planning_cast<const c::Aggregate>(unused_project->child());
    check(unused_aggregate && unused_aggregate->aggregate_expressions().size()==2 &&
        unused_project->references().contains(*unused_aggregate->output().at(1)) &&
        !unused_project->references().contains(*unused_aggregate->output().at(0)) &&
        native_count_role(*function_at(unused_aggregate,1))==NativeCountRole::Star,
        "unused value COUNT is not artificially referenced to inhibit default ColumnPruning");
    bad=query;bad.native_blocks[0].inputs.clear();bad.native_blocks[0].joins.clear();bad.native_blocks[0].join_root=0;
    rejects([&]{build_readable_query(connection,bad);},"native composition column scope");
    bad=query;bad.native_blocks[0].groups={key,value};
    check(build_readable_query(connection,bad)->resolved(),"Aggregate retains its complete grouping tuple");
    bad=query;test::query_outputs(bad,{{"constant",integer_expression(1)}});
    check(build_readable_query(connection,bad)->resolved(),"unused aggregate instructions do not prevent a legal Project over Aggregate");
    bad=query;bad.native_blocks[0].output_schema[0].name="wrong";
    rejects([&]{build_readable_query(connection,bad);},"native projection signature");
    bad=query;auto foreign=std::make_shared<BoundExpression>(*value);foreign->column_id=999;
    bad.native_blocks[0].aggregates[0].arguments={foreign};
    rejects([&]{build_readable_query(connection,bad);},"column");
    bad=query;auto wrong_slot=std::make_shared<BoundExpression>(*count);wrong_slot->relation_id=1;
    test::query_outputs(bad,{{"bad",wrong_slot}});
    rejects([&]{build_readable_query(connection,bad);},"slot");
    bad=grouped;test::query_outputs(bad,{{"key_only",key}});
    check(build_readable_query(connection,bad)->resolved(),"unused aggregate instructions do not prevent a legal Project over Aggregate");
    TableCatalog tables{{"left",TableDefinition({},schema)},{"right",TableDefinition({},schema)}};
    auto joined=test::join_query_fixture(tables,"left","right");joined.native_blocks[0].aggregation=true;
    joined.native_blocks[0].aggregates={{"count",{LogicalTypeId::BigInt},{test::query_column(joined,1,"v")},false,{}}};
    test::query_outputs(joined,{{"rows",count}});
    check(build_readable_query(connection,joined)->resolved(),"bound Join output remains the actual Aggregate input scope");
    auto repeated=query;repeated.native_blocks[0].aggregates.push_back(block.aggregates[0]);
    test::query_outputs(repeated,{{"first",count},{"second",test::aggregate_reference({LogicalTypeId::BigInt},3,false)}});
    auto repeated_project=planning_cast<const c::Project>(build_readable_query(connection,repeated));
    auto repeated_aggregate=planning_cast<const c::Aggregate>(repeated_project->child());
    check(repeated_aggregate->output().at(0)->expr_id()!=repeated_aggregate->output().at(2)->expr_id(),
        "equal aggregate instructions remain distinct incoming occurrence slots");
}
// Deliberately metadata-only scan fixtures: no reader, file discovery or Task.
class ReadTrace final : public execution::PlanningHeapObject {
    using Relations=std::vector<c::QualifiedNative<BoundRelation>>;
    using Options=std::vector<std::vector<std::pair<std::string,std::string>>>;
    using Fields=c::PlanningFields<Relations,Options,size_t>;
    struct GCArgs { Fields fields; };
    friend struct lemo::catalyst::NodeFactory<ReadTrace>;
    static GCArgs prepare(Access &) { return {Fields(std::make_tuple(Relations{},Options{},size_t{0}))}; }
public:
    ReadTrace(Access &access,GCArgs &&args) noexcept : PlanningHeapObject(access),fields_(std::move(args.fields)) {}
    ~ReadTrace() noexcept override { ++destroyed_; }
    static size_t destroyed() { return destroyed_.load(); }
    void record(BoundRelation relation,const c::CaseInsensitiveStringMap &options) const {
        fields_.get<0>().push_back(c::qualify_native(std::move(relation)));
        const auto &map=options.as_case_sensitive_map();
        fields_.get<1>().emplace_back(map.begin(),map.end());
    }
    size_t requests() const { return fields_.get<0>().size(); }
    size_t scans_built() const { return fields_.get<2>(); }
    void scan_built() const { ++fields_.get<2>(); }
    const BoundRelation &relation(size_t index) const { return fields_.get<0>().at(index).get(); }
    bool same_options(size_t index,const c::CaseInsensitiveStringMap &options) const {
        const auto &map=options.as_case_sensitive_map();
        return fields_.get<1>().at(index)==std::vector<std::pair<std::string,std::string>>(map.begin(),map.end());
    }
    void Trace(cppgc::Visitor *visitor) const override { fields_.Trace(visitor); }
private:
    mutable Fields fields_;
    inline static std::atomic<size_t> destroyed_{0};
};
class FixedReadScan final : public c::Scan {
    using Fields=c::PlanningFields<c::QualifiedNative<BoundRelation>>;
    struct GCArgs { Fields fields; };
    friend struct lemo::catalyst::NodeFactory<FixedReadScan>;
    static GCArgs prepare(Access &,BoundRelation relation) {
        return {Fields(std::make_tuple(c::qualify_native(std::move(relation))))};
    }
public:
    FixedReadScan(Access &access,GCArgs &&args) noexcept : Scan(access),fields_(std::move(args.fields)) {}
    c::PlanSchema read_schema() const override { return planning_node<NativeQueryTable>(relation())->schema(); }
    const BoundRelation &relation() const { return fields_.get<0>().get(); }
    void Trace(cppgc::Visitor *visitor) const override { Scan::Trace(visitor);fields_.Trace(visitor); }
private:
    Fields fields_;
};
class FixedReadBuilder final : public c::ScanBuilder {
    using Fields=c::PlanningFields<c::QualifiedNative<BoundRelation>,cppgc::Member<const ReadTrace>>;
    struct GCArgs { Fields fields; };
    friend struct lemo::catalyst::NodeFactory<FixedReadBuilder>;
    static GCArgs prepare(Access &access,BoundRelation relation,execution::PlanningBorrow<const ReadTrace> trace) {
        auto stored_trace=access.member(trace);
        return {Fields(std::make_tuple(c::qualify_native(std::move(relation)),stored_trace))};
    }
public:
    FixedReadBuilder(Access &access,GCArgs &&args) noexcept : ScanBuilder(access),fields_(std::move(args.fields)) {}
    c::Scan::Ptr build() const override {
        trace()->scan_built();
        return planning_node<FixedReadScan>(fields_.get<0>().get());
    }
    execution::PlanningBorrow<const ReadTrace> trace() const {
        auto access=execution::CurrentAccess::get();return access.local(fields_.get<1>());
    }
    void Trace(cppgc::Visitor *visitor) const override { ScanBuilder::Trace(visitor);fields_.Trace(visitor); }
private:
    Fields fields_;
};
void read_provider(execution::PlanningHeapHost &host,d::Connection &connection) {
    const LogicalSchema schema{{17,"k",{LogicalTypeId::BigInt},false},{29,"v",{LogicalTypeId::BigInt},false}};
    TableDefinition definition({"not_opened.parquet"},schema);
    definition.snapshot=SourceSnapshot{"stable-table",17,"hdfs://fixed/metadata.json",42};
    TableCatalog tables{{"left",definition},{"right",definition}};
    auto query=test::join_query_fixture(tables,"left","right");
    query.relational->relations.pop_back();query.native_blocks[0].inputs[1].source=1;
    test::query_outputs(query,{{"left_key",test::query_column(query,1,"k")},{"right_key",test::query_column(query,2,"k")}});
    const c::CaseInsensitiveStringMap options({{"BATCH","true"},{"opaque-token","unchanged"}});
    const auto destroyed_before=ReadTrace::destroyed();
    execution::PlanningRoot<const c::Project> project_root;
    execution::PlanningRoot<const FixedReadBuilder> first,second,repeated;
    execution::PlanningRoot<const FixedReadScan> scan;
    host.invoke([&](Access &access) {
        auto trace=planning_node<ReadTrace>();
        auto provider=NativeQueryTable::ReadBuilder::make(access,std::make_tuple(trace),
            [](Access &,const std::tuple<execution::PlanningBorrow<const ReadTrace>> &captures,
               const BoundRelation &relation,const c::CaseInsensitiveStringMap &options)->execution::PlanningBorrow<const c::ScanBuilder> {
                auto state=std::get<0>(captures);state->record(relation,options);
                return planning_node<FixedReadBuilder>(relation,state);
            });
        auto project=planning_cast<const c::Project>(build_catalyst_query(connection,query,provider));
        check(trace->requests()==0 && trace->scans_built()==0,"ingress never calls the read provider or builds scans");
        project_root=access.export_root(project);
    });
    host.collect();
    check(ReadTrace::destroyed()==destroyed_before,"permanent relation owns its query read collaborator after ingress returns");
    host.invoke([&](Access &access) {
        auto project=access.borrow(project_root);
        auto join=planning_cast<const c::Join>(project->child());
        const auto table_of=[](const c::LogicalPlan::Ptr &node) {
            auto alias=planning_cast<const c::SubqueryAlias>(node);
            auto relation=planning_cast<const c::DataSourceRelation>(alias->child());
            return planning_cast<const NativeQueryTable>(relation->table());
        };
        auto left=table_of(join->left()),right=table_of(join->right());
        check(left && right && left!=right && left->relation().id==right->relation().id,
            "self join occurrences own distinct Tables with one fixed source identity");
        check(left->capabilities()==std::set<c::TableCapability>{c::TableCapability::BATCH_READ} &&
            right->capabilities()==left->capabilities(),"only a real read provider advertises batch reads");
        const auto left_id=join->left()->output().at(0)->expr_id(),right_id=join->right()->output().at(0)->expr_id();
        query.relational->relations[0].table="changed_after_ingress";
        query.relational->relations.at(0).definition.snapshot.value().snapshot_id=99;
        auto first_builder=planning_cast<const FixedReadBuilder>(left->new_scan_builder(options));
        auto second_builder=planning_cast<const FixedReadBuilder>(right->new_scan_builder(options));
        auto repeated_builder=planning_cast<const FixedReadBuilder>(left->new_scan_builder(options));
        check(first_builder && second_builder && repeated_builder && first_builder!=second_builder && first_builder!=repeated_builder,
            "each occurrence and each construction request obtains a fresh builder");
        auto kept=first_builder->trace();check(kept->requests()==3 && kept->scans_built()==0,
            "provider construction does not execute ScanBuilder.build or source IO");
        for(size_t i=0;i<kept->requests();++i) {
            const auto &fixed=kept->relation(i);
            check(fixed.table=="left" && fixed.id==1 && fixed.definition.schema==schema && fixed.definition.files.empty(),
                "provider sees the owned metadata-only relation without an added file list");
            check(fixed.definition.snapshot && fixed.definition.snapshot->table_id=="stable-table" &&
                fixed.definition.snapshot->catalog_revision==17 && fixed.definition.snapshot->snapshot_id==42 &&
                fixed.definition.snapshot->metadata_uri=="hdfs://fixed/metadata.json","provider keeps the original fixed snapshot rather than latest");
            check(kept->same_options(i,options),"provider receives identical opaque options with original spelling");
        }
        check(join->left()->output().at(0)->expr_id()==left_id && join->right()->output().at(0)->expr_id()==right_id && left_id!=right_id,
            "read preparation cannot reassign occurrence field identities");
        auto null_provider=NativeQueryTable::ReadBuilder::make(access,std::tuple<>{},
            [](Access &,const std::tuple<> &,const BoundRelation &,const c::CaseInsensitiveStringMap &)->execution::PlanningBorrow<const c::ScanBuilder> { return {}; });
        auto throwing_provider=NativeQueryTable::ReadBuilder::make(access,std::tuple<>{},
            [](Access &,const std::tuple<> &,const BoundRelation &,const c::CaseInsensitiveStringMap &)->execution::PlanningBorrow<const c::ScanBuilder> { throw std::runtime_error("provider actual failure"); });
        rejects([&] { planning_node<NativeQueryTable>(left->relation(),null_provider)->new_scan_builder(options); },"returned null ScanBuilder");
        rejects([&] { planning_node<NativeQueryTable>(left->relation(),throwing_provider)->new_scan_builder(options); },"provider actual failure");
        first=access.export_root(first_builder);second=access.export_root(second_builder);repeated=access.export_root(repeated_builder);
    });
    project_root.reset();host.collect();
    check(ReadTrace::destroyed()==destroyed_before,"returned builders own their required lifetime after the Table is gone");
    host.invoke([&](Access &access) {
        auto result=planning_cast<const FixedReadScan>(access.borrow(first)->build());
        check(result && result->relation().definition.snapshot.value().snapshot_id==42 && result->read_schema().fields.size()==schema.size(),
            "scan built after source Table destruction owns its fixed metadata");
        scan=access.export_root(result);
    });
    first.reset();second.reset();repeated.reset();host.collect();
    check(ReadTrace::destroyed()==destroyed_before+1,"read collaborator state is released when its Table and builders are gone");
    host.invoke([&](Access &access) { check(access.borrow(scan)->read_schema().fields.size()==schema.size(),"published Scan metadata outlives provider and builder"); });
    scan.reset();host.collect();
}
Expression window_slot(uint32_t slot) {
    BoundExpression value{ExpressionKind::Scalar,{LogicalTypeId::BigInt},true};
    value.name="__lemo_native_window";value.integer=slot;
    return std::make_shared<const BoundExpression>(std::move(value));
}
void ranking_window_ingress(d::Connection &connection) {
    const LogicalSchema schema{{7,"k",{LogicalTypeId::BigInt},true},{31,"v",{LogicalTypeId::BigInt},true}};
    const TableDefinition fixed({"must_not_open_window.parquet"},schema);
    auto query=test::scan_query_fixture("window_source",fixed);
    auto access=execution::CurrentAccess::get();
    auto splits=planning_node<SplitCounter>();
    auto split=SplitClosure::make(access,std::make_tuple(splits),
        [](Access &,const SplitCaptures &captures,physical::SourcePartitionDomain)->std::vector<physical::PhysicalSourcePartition> {
            std::get<0>(captures)->increment();throw std::runtime_error("Window ingress proof must not plan source partitions");
        });
    const auto provider=make_native_fixed_read_builder(access,TableCatalog{{"window_source",fixed}},split);
    const auto key=test::query_column(query,1,"k"),value=test::query_column(query,1,"v");
    auto &block=query.native_blocks[0];
    block.filter=comparison_expression(">",value,integer_expression(0));
    for(const auto &name:{"row_number","rank","dense_rank"}) {
        NativeQueryWindow call;call.function=name;call.type={LogicalTypeId::BigInt};
        call.order={{key,false,false},{value,true,true}};block.windows.push_back(call);
    }
    // PG keeps public labels separately and supplies unique internal target
    // names. Repeated references must share the common slot but each public
    // Alias gets a distinct ExprId; hidden ORDER fields stay below Project.
    test::query_outputs(query,{{"__pg_col_1",window_slot(2)},{"__pg_col_2",window_slot(1)},
        {"__pg_col_3",window_slot(2)},{"__pg_col_4",window_slot(3)}});
    for(const auto unit:{NativeWindowFrameUnit::Rows,NativeWindowFrameUnit::Range})
        for(bool descending:{false,true})for(bool nulls_first:{false,true}) {
            auto input=query;
            for(auto &call:input.native_blocks[0].windows) {
                call.frame_unit=unit;call.order[0].descending=descending;call.order[0].nulls_first=nulls_first;
            }
            const auto plan=build_catalyst_query(connection,input,provider);
            const auto project=planning_cast<const c::Project>(plan);
            const auto window=project?planning_cast<const c::Window>(project->child()):execution::PlanningBorrow<const c::Window>{};
            check(window && project->output().size()==4 && window->output().size()==5 &&
                window->child()->output().size()==2 && window->window_expressions().size()==3 &&
                planning_cast<const c::Filter>(window->child()) && plan->resolved(),
                "Window adapter must retain complete actual common child and separate final Project");
            const auto a=planning_cast<const c::Alias>(project->project_list()[0]);
            const auto b=planning_cast<const c::Alias>(project->project_list()[2]);
            const auto ar=planning_cast<const c::AttributeReference>(a->child());
            const auto br=planning_cast<const c::AttributeReference>(b->child());
            check(ar && br && ar->expr_id()==br->expr_id() &&
                ar->expr_id()==window->window_expressions().at(1)->expr_id() && a->expr_id()!=b->expr_id(),
                "1-based repeated Window slot identity or public Alias identity changed");
            check(window->order_spec().at(0)->direction().is_ascending()==!descending &&
                window->order_spec().at(0)->null_ordering().is_nulls_first()==nulls_first,
                "Window adapter changed resolved ORDER direction or NULL policy");
            for(const auto &named:window->window_expressions()) {
                const auto alias=planning_cast<const c::Alias>(named);
                const auto expression=planning_cast<const c::WindowExpression>(alias->child());
                const auto frame=planning_cast<const c::SpecifiedWindowFrame>(expression->window_spec()->frame_specification());
                const auto function=planning_cast<const c::RankingWindowFunction>(expression->window_function());
                check(frame && frame->frame_type()==c::RowFrame &&
                    planning_cast<const c::UnboundedPreceding>(frame->lower()) &&
                    planning_cast<const c::CurrentRow>(frame->upper()) &&
                    function && function->binding_matches_input() && function->data_type()==d::LogicalType::BIGINT,
                    "Window adapter did not build the complete canonical native ranking expression");
                const auto compiled=compile_native_ranking_window_expression(connection,*expression,c::AttributeSeq(window->child()->output()));
                check(compiled && compiled->GetReturnType()==d::LogicalType::BIGINT,"Window adapter bypassed the private native definition");
            }
            // This is the production application's pre-Session proof, not a
            // probe Analyzer or a promise of later frame/order resolution.
            check(!plan->analyzed() && !window->analyzed(),"typed ingress incorrectly marked its LP analyzed");
            validate_native_analyzer_read_plan(connection,plan);
        validate_native_optimizer_read_plan(connection,plan,c::OptimizerReadPhase::Before);
            check(!plan->analyzed() && !window->analyzed(),"Before proof incorrectly marked its LP analyzed");
        }
    const auto reject_query=[&](const auto &change,const char *expected) {
        auto bad=query;change(bad);rejects([&]{build_catalyst_query(connection,bad,provider);},expected);
    };
    const auto accept_spec=[&](const auto &change) {
        auto changed=query;change(changed);const auto plan=build_catalyst_query(connection,changed,provider);
        check(plan->resolved() && plan->output().size()==query.native_blocks[0].output_schema.size(),
            "standard Window grouping preserves declared output across valid specifications");
        plan->foreach([&](const c::LogicalPlan::Ptr &node) {
            if(const auto window=planning_cast<const c::Window>(node))for(const auto &named:window->window_expressions()) {
                const auto alias=planning_cast<const c::Alias>(named);
                const auto expression=planning_cast<const c::WindowExpression>(alias->child());
                const auto ranking=planning_cast<const c::RankingWindowFunction>(expression->window_function());
                const auto frame=planning_cast<const c::SpecifiedWindowFrame>(expression->window_spec()->frame_specification());
                check(ranking && frame && ranking->accepts_frame(*frame),
                    "ranking LP retains the standard function-required frame after ignoring user options");
            }
        });
    };
    // Mixed specifications use separate standard Window groups. Unordered
    // and constant ordering are valid PG LP inputs, independent of PP gates.
    accept_spec([](auto &value){value.native_blocks[0].windows[0].partitions={test::query_column(value,1,"k")};});
    accept_spec([](auto &value){value.native_blocks[0].windows[0].order.clear();});
    accept_spec([](auto &value){value.native_blocks[0].windows[0].order[0].descending=true;});
    accept_spec([](auto &value){value.native_blocks[0].windows[0].order[0].nulls_first=true;});
    accept_spec([](auto &value){value.native_blocks[0].windows[0].order[0].expression=integer_expression(1);});
    reject_query([](auto &bad){bad.native_blocks[0].windows[0].arguments={test::query_column(bad,1,"k")};},"native window argument count");
    reject_query([](auto &bad){bad.native_blocks[0].windows[0].filter=comparison_expression("=",integer_expression(1),integer_expression(1));},"FILTER requires aggregate window");
    reject_query([](auto &bad){bad.native_blocks[0].windows[0].function="percent_rank";bad.native_blocks[0].windows[0].type={LogicalTypeId::Double};},"native window reference scope/signature");
    reject_query([](auto &bad){bad.native_blocks[0].windows[0].type={LogicalTypeId::Integer};},"native ranking/count return type");
    accept_spec([](auto &bad){bad.native_blocks[0].windows[0].frame_unit=NativeWindowFrameUnit::Groups;});
    accept_spec([](auto &bad){bad.native_blocks[0].windows[0].end=NativeWindowBoundary::UnboundedFollowing;});
    accept_spec([](auto &bad){bad.native_blocks[0].windows[0].exclusion=NativeWindowExclusion::Ties;});
    accept_spec([](auto &bad){auto &call=bad.native_blocks[0].windows[0];call.end=NativeWindowBoundary::Following;call.end_offset=1;});
    accept_spec([](auto &bad){auto &call=bad.native_blocks[0].windows[0];call.end=NativeWindowBoundary::Following;call.end_expression=integer_expression(1);});
    reject_query([](auto &bad){test::query_outputs(bad,{{"bad",window_slot(4)}});},"native window reference scope/signature");
    reject_query([](auto &bad){test::query_outputs(bad,{{"bad",window_slot(0)}});},"native window reference scope/signature");
    for(unsigned field=0;field<4;++field)reject_query([&](auto &bad){
        auto slot=std::make_shared<BoundExpression>(*window_slot(1));
        if(field==0)slot->relation_id=1;
        else if(field==1)slot->column_id=7;
        else if(field==2)slot->qualifier="forged";
        else slot->children={integer_expression(1)};
        test::query_outputs(bad,{{"bad",slot}});
    },field==3?"native window reference scope/signature":"Catalyst ingress window slot is outside its scope or has forged metadata");
    reject_query([](auto &bad){auto slot=std::make_shared<BoundExpression>(*window_slot(1));slot->type={LogicalTypeId::Integer};test::query_outputs(bad,{{"bad",slot}});},"native window reference scope/signature");
    reject_query([](auto &bad){bad.native_blocks[0].filter=comparison_expression(">",window_slot(1),integer_expression(0));},"native window reference scope/signature");
    reject_query([](auto &bad){bad.native_blocks[0].aggregation=true;},"escapes its input scope");
    // The real Before proof must still reject an invalid typed Window even
    // when a caller bypasses the DTO adapter. Do not weaken it for ingress.
    const auto project=planning_cast<const c::Project>(build_catalyst_query(connection,query,provider));
    const auto window=planning_cast<const c::Window>(project->child());
    const auto original_orders = window->order_spec();
    const auto original_alias=planning_cast<const c::Alias>(window->window_expressions().at(0));
    const auto original=planning_cast<const c::WindowExpression>(original_alias->child());
    auto wrong_spec=planning_node<c::WindowSpecDefinition>(c::Expression::Children{},original_orders,
        planning_node<c::UnspecifiedFrame>());
    c::Window::WindowExpressions wrong_outputs{planning_node<c::Alias>(
        planning_node<c::WindowExpression>(original->window_function(),wrong_spec),"wrong_frame")};
    auto wrong=planning_node<c::Window>(wrong_outputs,c::Expression::Children{},original_orders,window->child());
    rejects([&]{validate_native_optimizer_read_plan(connection,wrong,c::OptimizerReadPhase::Before);},"ranking window requires analyzed ORDER and its actual required prefix frame");
    c::Window::WindowExpressions unbound_outputs{planning_node<c::Alias>(
        planning_node<c::WindowExpression>(planning_node<c::RowNumber>(),original->window_spec()),"unbound")};
    auto unbound=planning_node<c::Window>(unbound_outputs,c::Expression::Children{},original_orders,window->child());
    rejects([&]{validate_native_optimizer_read_plan(connection,unbound,c::OptimizerReadPhase::Before);},"native read Window requires an actual bound native function definition");
    auto missing_order=bind_native_ranking_window(connection,planning_node<c::Rank>());
    c::Window::WindowExpressions inconsistent_outputs{planning_node<c::Alias>(
        planning_node<c::WindowExpression>(missing_order,original->window_spec()),"missing_internal_order")};
    auto inconsistent=planning_node<c::Window>(inconsistent_outputs,c::Expression::Children{},original_orders,window->child());
    rejects([&]{validate_native_optimizer_read_plan(connection,inconsistent,c::OptimizerReadPhase::Before);},"ORDER");
    auto unknown=query;unknown.native_blocks[0].windows.clear();
    rejects([&]{build_catalyst_query(connection,unknown,provider);},"native window reference scope/signature");
    check(splits->value()==0,"Window ingress/Before proof planned fixed source partitions");
}
void window_child_ingress(d::Connection &connection) {
    const TableDefinition source({},{{7,"k",{LogicalTypeId::BigInt},true},{31,"v",{LogicalTypeId::BigInt},true}});
    for(unsigned shape=0;shape<6;++shape) {
        auto query=test::window_child_query(source,shape);
        c::LogicalPlan::Ptr plan;
        if (shape == 5) {
            auto lease = NativePlanningConnection::create(std::make_unique<d::Connection>(*connection.context->db));
            plan = build_catalyst_query(lease, query);
            validate_native_analyzer_read_plan(*lease.get(), plan);
            validate_native_optimizer_read_plan(*lease.get(), plan, c::OptimizerReadPhase::Before);
        } else {
            plan = admitted_scalar_query(connection, query);
        }
        const auto project = planning_cast<const c::Project>(plan);
        const auto window=project?planning_cast<const c::Window>(project->child()):execution::PlanningBorrow<const c::Window>{};
        check(window && window->resolved(),"same-block child must reach an admitted actual Window");
        const auto input=window->child()->output();
        const c::AttributeSeq visible(input);
        for(const auto &key:window->partition_spec()) {
            const auto attribute=planning_cast<const c::AttributeReference>(key);
            check(attribute && visible.index_of(attribute->expr_id())>=0,"Window partition escaped its actual child output");
        }
        if(shape>0 && shape<5) {
            const auto having=planning_cast<const c::Filter>(window->child());
            const auto aggregate=having?planning_cast<const c::Aggregate>(having->child()):execution::PlanningBorrow<const c::Aggregate>{};
            check(aggregate && having->references().subset_of(aggregate->output_set()),
                "same-block Window must follow actual Aggregate and HAVING");
            auto bad=query;bad.native_blocks[0].windows[0].order[0].expression=test::query_column(bad,1,"v");
            rejects([&]{build_readable_query(connection,bad);},"scope");
            bad=query;bad.native_blocks[0].windows[0].order[0].expression=test::aggregate_reference({LogicalTypeId::BigInt},2);
            rejects([&]{build_readable_query(connection,bad);},"aggregate reference scope/signature");
        }
        auto bad=query;bad.native_blocks[0].windows[0].order[0].expression=integer_expression(1);
        check(build_readable_query(connection,bad)->resolved(),"constant Window ordering remains in its actual child scope");
    }
}
void window_terminal_ingress(d::Connection &connection) {
    const TableDefinition source({},{{7,"k",{LogicalTypeId::BigInt},true},{31,"v",{LogicalTypeId::BigInt},true}});
    for(unsigned profile=0;profile<8;++profile) {
        auto query=test::window_terminal_query(source,profile);
        auto plan=admitted_scalar_query(connection,query);
        check(plan->resolved() && plan->output().size()==(profile==2?2u:3u) &&
            plan->exists([](const auto &node){return bool(planning_cast<const c::Window>(node));}),
            "terminal clauses must retain actual Window and only the public output slots");
        if(!query.native_blocks[0].order.empty())check(plan->exists([&](const auto &node) {
            const auto sort=planning_cast<const c::Sort>(node);
            if(!sort)return false;
            check(sort->global() && sort->references().subset_of(sort->child()->output_set()),
                "Window terminal Sort lost its actual visible key identities");
            if(profile==2)check(sort->child()->output().size()==3,"hidden Window rank was not retained below Sort");
            return true;
        }),"ordered Window terminal lost its global Sort");
    }
    for(unsigned mode=0;mode<4;++mode) {
        const auto plan=admitted_scalar_query(connection,test::window_terminal_bridge_query(source,mode));
        check(plan->output().at(1)->data_type()==d::LogicalType::DECIMAL(38,0),
            "aggregate Window marker must retain its native type until the final public bridge");
    }
    auto repeated=test::window_terminal_query(source,0);
    auto targets=repeated.native_blocks[0].projections;targets.push_back({"rank_again",targets.back().expression});
    test::query_outputs(repeated,targets);
    const auto repeated_plan=admitted_scalar_query(connection,repeated);
    check(repeated_plan->output().size()==4 && repeated_plan->output().at(2)->expr_id()!=repeated_plan->output().at(3)->expr_id(),
        "repeated Window result references must retain distinct public Alias identities");
    auto upper=test::window_terminal_query(source,4);upper.native_blocks[0].offset=uint64_t(std::numeric_limits<int32_t>::max())-3;
    check(admitted_scalar_query(connection,upper)->resolved(),"Window terminal must admit the exact INTEGER combined upper bound");
    auto bad=test::window_terminal_query(source,4);bad.native_blocks[0].offset=uint64_t(std::numeric_limits<int32_t>::max());
    check(admitted_scalar_query(connection,bad)->resolved(),"Window terminal preserves wide combined counts");
    bad=test::window_terminal_query(source,5);bad.native_blocks[0].offset=uint64_t(std::numeric_limits<int32_t>::max())+1;
    check(admitted_scalar_query(connection,bad)->resolved(),"Window terminal preserves a BIGINT OFFSET");
    bad=test::window_terminal_query(source,2);auto foreign=std::make_shared<BoundExpression>(*bad.native_blocks[0].order[0].expression);
    foreign->integer=2;bad.native_blocks[0].order[0].expression=foreign;
    rejects([&]{build_readable_query(connection,bad);},"native window reference scope/signature");
}
// Safe navigation-frame controls have no observable initialization left to
// preserve. Lead/Lag keeps its own offset-only source frame, not this frame.
void navigation_constant_frame_lp_ingress(d::Connection &connection) {
    const TableDefinition source({},{{1,"k",{LogicalTypeId::BigInt},true}});
    for(const auto unit:{NativeWindowFrameUnit::Rows,NativeWindowFrameUnit::Groups})
    for(const auto &name:{"lead","lag"})for(bool empty:{false,true})for(bool expression:{false,true}) {
        auto query=test::scan_query_fixture("navigation_constant_frame",source);
        NativeQueryWindow call;call.function=name;call.type={LogicalTypeId::BigInt};call.frame_unit=unit;
        call.arguments={test::query_column(query,1,"k")};call.order={{test::query_column(query,1,"k"),false,true}};
        call.start=NativeWindowBoundary::Preceding;call.end=NativeWindowBoundary::Following;
        if(expression){BoundExpression control{ExpressionKind::Coalesce,{LogicalTypeId::BigInt},true};control.children={integer_expression(2),integer_expression(0)};call.start_expression=std::make_shared<const BoundExpression>(control);call.end_expression=cast_expression(integer_expression(3),{LogicalTypeId::BigInt});}
        else {call.start_offset=2;call.end_offset=uint64_t(INT64_MAX);}
        query.native_blocks[0].windows={call};test::query_outputs(query,{{"v",window_slot(1)}});
        if(empty)query.native_blocks[0].filter=comparison_expression("=",integer_expression(0),integer_expression(1));
        const auto plan=build_catalyst_query(connection,decode_native_query(encode_native_query(query)));
        size_t found=0;
        plan->foreach([&](const c::LogicalPlan::Ptr &node){
            const auto window=planning_cast<const c::Window>(node);if(!window)return;
            for(const auto &named:window->window_expressions()) {
                const auto value=planning_cast<const c::WindowExpression>(planning_cast<const c::Alias>(named)->child());
                const auto function=planning_cast<const c::LeadLag>(value->window_function());
                const auto frame=planning_cast<const c::SpecifiedWindowFrame>(value->window_spec()->frame_specification());
                check(function && frame && function->accepts_frame(*frame),"navigation keeps its actual offset-only required frame");++found;
            }
        });
        check(plan->resolved() && found==1,"constant navigation controls add no helper Window or initialization stage");
        auto dynamic = query;
        auto &dynamic_frame = dynamic.native_blocks[0].windows[0];
        if (!dynamic_frame.end_expression)
            dynamic_frame.end_expression = integer_expression(int64_t(dynamic_frame.end_offset));
        dynamic_frame.start_offset = dynamic_frame.end_offset = 0;
        dynamic_frame.start_expression = test::query_column(dynamic, 1, "k");
        rejects([&] { (void)build_catalyst_query(connection, dynamic); }, "frozen integral literal");
        auto unsafe = dynamic;
        BoundExpression abs{ExpressionKind::Scalar,{LogicalTypeId::BigInt},true};
        abs.name = "abs";
        abs.children = {integer_expression(INT64_MIN)};
        unsafe.native_blocks[0].windows[0].start_expression = std::make_shared<const BoundExpression>(abs);
        rejects([&] { (void)build_catalyst_query(connection, unsafe); }, "frozen integral literal");
    }
}
void pg_navigation_default_binding(d::Connection &owner) {
    using T = LogicalTypeId;
    const TableDefinition source({}, {{1, "v", {T::Decimal, 9, 2}, true}, {2, "ctrl", {T::Integer}, true},
        {3, "narrow", {T::Decimal, 6, 1}, true}, {4, "wide", {T::Decimal, 12, 3}, true}});
    d::Connection connection(*owner.context->db);
    auto query = test::scan_query_fixture("navigation_default", source);
    query.dialect = NativeQueryDialect::Postgres174V1;
    configure_native_query_dialect(connection, query);
    const auto value = test::query_column(query, 1, "v");
    const auto narrow = test::query_column(query, 1, "narrow");
    const auto wide = test::query_column(query, 1, "wide");
    const auto expected = d::LogicalType::DECIMAL(9, 2);
    for (const auto *name : {"lead", "lag"}) for (bool dynamic : {false, true}) {
        SCOPED_TRACE(name);
        SCOPED_TRACE(dynamic);
        NativeQueryWindow call;
        call.function = name;
        call.type = pg_numeric_family;
        call.arguments = {value, dynamic ? test::query_column(query, 1, "ctrl") : integer_control(1),
            dynamic ? narrow : wide};
        call.order = {{value, false, false}};
        query.native_blocks[0].windows = {call};
        auto marker = std::make_shared<BoundExpression>(*window_slot(1));
        marker->type = call.type;
        test::query_outputs(query, {{"v", cast_expression(marker, {T::Decimal, 9, 2})}});
        const auto plan = build_catalyst_query(connection, decode_native_query(encode_native_query(query)));
        execution::PlanningBorrow<const c::Window> window;
        plan->foreach([&](const c::LogicalPlan::Ptr &node) {
            if (const auto found = planning_cast<const c::Window>(node)) window = found;
        });
        ASSERT_TRUE(window && plan->resolved());
        const auto alias = planning_cast<const c::Alias>(window->window_expressions().at(0));
        ASSERT_TRUE(alias);
        const auto expression = planning_cast<const c::WindowExpression>(alias->child());
        ASSERT_TRUE(expression);
        const auto function = expression->window_function();
        EXPECT_EQ(function->data_type(), expected);
        ASSERT_EQ(function->children().size(), 3U);
        const auto conversion = planning_cast<const c::Cast>(function->children()[2]);
        ASSERT_TRUE(conversion && conversion->binding_matches_input());
        EXPECT_EQ(conversion->data_type(), expected);
        EXPECT_EQ(conversion->child()->data_type(), dynamic ? d::LogicalType::DECIMAL(6, 1) : d::LogicalType::DECIMAL(12, 3));
        ASSERT_TRUE(planning_cast<const c::AttributeReference>(conversion->child()));
        const c::AttributeSeq input(window->child()->output());
        if (dynamic) {
            ASSERT_TRUE(planning_cast<const c::BoundValueWindow>(function));
            const auto native = compile_native_runtime_value_window(connection, *expression, input);
            EXPECT_EQ(native->GetChildren().at(2)->GetReturnType(), expected);
            EXPECT_FALSE(native->GetChildren().at(2)->IsFoldable());
            query.native_blocks[0].windows[0].arguments[2] = wide;
            rejects([&] { (void)build_catalyst_query(connection, query); }, "safe default widening");
        } else {
            const auto fixed = planning_cast<const c::LeadLag>(function);
            ASSERT_TRUE(fixed && fixed->default_value() == conversion);
            const auto native = compile_native_lead_lag_kernel(connection, *expression, input);
            const auto &arg = *native->GetChildren().at(2);
            EXPECT_EQ(arg.GetReturnType(), expected);
            ASSERT_EQ(arg.GetExpressionClass(), d::ExpressionClass::BOUND_CONSTANT);
            EXPECT_TRUE(arg.Cast<d::BoundConstantExpression>().GetValue().IsNull());
        }
    }
}

void controlled_value_window_lp_ingress(d::Connection &connection) {
    const TableDefinition source({},{{7,"v",{LogicalTypeId::BigInt},true},{31,"control",{LogicalTypeId::Integer},true}});
    for(const auto &name:{"nth_value","lead","lag","ntile"})for(unsigned profile=0;profile<8;++profile) {
        auto query=test::scan_query_fixture("controlled_window",source);
        const auto value=test::query_column(query,1,"v"),dynamic=test::query_column(query,1,"control");
        BoundExpression number{ExpressionKind::Integer,{LogicalTypeId::Integer},false};number.integer=profile==5?-2:profile==6?INT32_MIN:profile==3?0:1;
        const Expression literal=std::make_shared<const BoundExpression>(number);
        const Expression control=profile==1?dynamic:profile==2?null_expression({LogicalTypeId::Integer}):
            profile==4?cast_expression(integer_expression(1),{LogicalTypeId::Integer}):literal;
        NativeQueryWindow call;call.function=name;const bool tile=call.function=="ntile";
        const bool navigation=call.function=="lead" || call.function=="lag";
        call.type={tile?LogicalTypeId::Integer:LogicalTypeId::BigInt};call.arguments=tile?std::vector<Expression>{control}:std::vector<Expression>{value,control};
        if(navigation && profile==7)call.arguments={value};
        else if(navigation)call.arguments.push_back(arithmetic_expression(ExpressionKind::Add,value,integer_expression(INT64_MAX)));
        if(profile%2==0)call.order={{value,false,false}};
        if(navigation || tile){
            call.frame_unit=call.order.empty()?NativeWindowFrameUnit::Rows:NativeWindowFrameUnit::Groups;
            call.exclusion=NativeWindowExclusion::Ties;
        }
        query.native_blocks[0].windows={call};auto marker=std::make_shared<BoundExpression>(*window_slot(1));marker->type=call.type;
        test::query_outputs(query,{{"result",marker},{"again",marker}});
        const auto plan=build_catalyst_query(connection,query);
        execution::PlanningBorrow<const c::Window> window;
        plan->foreach([&](const c::LogicalPlan::Ptr &node){if(const auto found=planning_cast<const c::Window>(node))window=found;});
        check(plan->resolved() && window && plan->output().at(0)->data_type().EqualsIncludingCollation(decode_duckdb_type(call.type)),
            "controlled value Window admits PG runtime controls with its public result type");
        const auto expression=planning_cast<const c::WindowExpression>(planning_cast<const c::Alias>(window->window_expressions().at(0))->child());
        const auto function=expression->window_function();
        const bool fixed=profile==0 || profile==7 || (navigation && (profile==3 || profile==5 || (profile==6 && call.function=="lead")));
        const auto pg=planning_cast<const c::BoundValueWindow>(function);
        check(bool(pg)==(!fixed && !tile),"only controls outside the standard frozen domain use the PG descriptor");
        if(pg) {
            check(pg->function_name()==name && pg->children().size()==call.arguments.size() && pg->nullable() && !pg->foldable(),
                "PG control/null/error facts remain inside one typed value call");
            const auto clone=planning_cast<const c::BoundValueWindow>(pg->clone());
            check(clone && clone->fast_equals(*pg),"PG value description clones every argument and semantic policy");
            check(pg->references().subset_of(window->child()->output_set()),"PG value call retains its actual input scope");
            const auto bound=compile_native_runtime_value_window(connection,*expression,c::AttributeSeq(window->child()->output()));
            check(bound->GetReturnType()==d::LogicalType::BIGINT && bound->GetChildren()[1]->GetReturnType()==d::LogicalType::BIGINT,
                "runtime value Window compiles the actual value and BIGINT DuckDB control");
            if(profile==1)check(!bound->GetChildren()[1]->IsFoldable(),"row-dependent control survives native binding");
        } else if(tile) {
            const auto ntile=planning_cast<const c::NTile>(function);
            check(ntile && ntile->binding_matches_input() && ntile->definition()->uses_runtime_buckets()==!fixed &&
                window->window_expressions().at(0)->data_type()==d::LogicalType::BIGINT,
                "NTILE retains its bucket evaluation mode and uses the native BIGINT result before INTEGER conversion");
        } else if(navigation) {
            const auto offset=planning_cast<const c::LeadLag>(function);
            const auto frame=planning_cast<const c::SpecifiedWindowFrame>(expression->window_spec()->frame_specification());
            check(offset && offset->binding_matches_input() && frame && offset->accepts_frame(*frame),
                "frozen navigation uses standard Lead/Lag and its required offset frame");
        } else check(bool(planning_cast<const c::NthValue>(function)),"positive frozen nth control uses standard NthValue");
        check(plan->output().at(0)->expr_id()!=plan->output().at(1)->expr_id(),"repeated controlled slots keep separate public aliases");
        if(navigation)plan->foreach([&](const c::LogicalPlan::Ptr &node) {
            if(planning_cast<const c::Project>(node))for(const auto &expr:node->expressions())expr->foreach([&](const c::Expression::Ptr &child) {
                check(!planning_cast<const c::Add>(child),"navigation default must not be evaluated in an eager Project");
            });
        });
    }
    for(const auto &name:{"lead","lag"})for(bool null_offset:{false,true}) {
        auto query=test::scan_query_fixture("navigation_frame_init",source);
        NativeQueryWindow call;call.function=name;call.type={LogicalTypeId::BigInt};call.arguments={test::query_column(query,1,"v")};
        call.order={{test::query_column(query,1,"v"),false,false}};call.start=NativeWindowBoundary::Preceding;
        call.start_expression=null_offset?null_expression({LogicalTypeId::BigInt}):integer_expression(-1);
        query.native_blocks[0].windows={call};test::query_outputs(query,{{"v",window_slot(1)}});
        check(build_readable_query(connection,query)->resolved(),"navigation keeps its value results with an ignored fixed ROWS control");
    }
    auto mixed=test::scan_query_fixture("mixed_controls",source);
    BoundExpression positive{ExpressionKind::Integer,{LogicalTypeId::Integer},false};positive.integer=2;
    const auto count=std::make_shared<const BoundExpression>(positive),value=test::query_column(mixed,1,"v");
    NativeQueryWindow tile;tile.function="ntile";tile.type={LogicalTypeId::Integer};tile.arguments={count};tile.order={{value,false,false}};
    NativeQueryWindow lead;lead.function="lead";lead.type={LogicalTypeId::BigInt};lead.arguments={value,count};
    lead.order={{value,true,true}};mixed.native_blocks[0].windows={tile,lead,tile};
    auto integer_slot=[](uint32_t slot){auto value=std::make_shared<BoundExpression>(*window_slot(slot));value->type={LogicalTypeId::Integer};return value;};
    test::query_outputs(mixed,{{"last_tile",integer_slot(3)},{"first_tile",integer_slot(1)},{"lead",window_slot(2)},{"repeat",integer_slot(1)}});
    const auto result=build_catalyst_query(connection,mixed);
    check(result->resolved() && result->output().size()==4 && result->output().at(0)->data_type()==d::LogicalType::INTEGER &&
        result->output().at(1)->data_type()==d::LogicalType::INTEGER && result->output().at(2)->data_type()==d::LogicalType::BIGINT,
        "mixed standard Window groups restore positional types after NTILE output conversion");
    rejects([&]{
        auto access=execution::CurrentAccess::get();
        c::NodeFactory<c::BoundValueWindow>::make(access,"first_value",c::Expression::Children{
            c::NodeFactory<c::Literal>::make(access,d::Value::BIGINT(1))});
    },"name/arity");

}
void first_last_value_lp_ingress(d::Connection &connection) {
    const TableDefinition source({},{{7,"k",{LogicalTypeId::BigInt},true},{31,"text",{LogicalTypeId::Varchar},true},
        {63,"decimal",{LogicalTypeId::Decimal,18,4},true}});
    for(const auto &name:{"first_value","last_value"})for(const auto &field:{"k","text","decimal"})for(unsigned mode=0;mode<5;++mode) {
        auto query=test::scan_query_fixture("frame_value",source);
        const auto argument=test::query_column(query,1,field);
        NativeQueryWindow call;call.function=name;call.type=argument->type;call.arguments={argument};
        call.frame_unit=mode==0 || mode==2?NativeWindowFrameUnit::Rows:NativeWindowFrameUnit::Range;
        if(mode<4)call.order={{test::query_column(query,1,"k"),false,false}};
        if(mode==2 || mode==3)call.end=NativeWindowBoundary::UnboundedFollowing;
        query.native_blocks[0].windows={call};auto marker=std::make_shared<BoundExpression>(*window_slot(1));marker->type=call.type;
        test::query_outputs(query,{{"value",marker},{"again",marker}});
        const auto plan=build_catalyst_query(connection,query);size_t windows=0;
        plan->foreach([&](const c::LogicalPlan::Ptr &node) {
            if(const auto window=planning_cast<const c::Window>(node)) {
                ++windows;const auto alias=planning_cast<const c::Alias>(window->window_expressions().at(0));
                const auto expression=planning_cast<const c::WindowExpression>(alias->child());
                const auto aggregate=planning_cast<const c::AggregateExpression>(expression->window_function());
                const auto native=aggregate?planning_cast<const c::NativeAggregateFunction>(aggregate->aggregate_function()):execution::PlanningBorrow<const c::NativeAggregateFunction>{};
                check(native && native->binding_matches_input() && native->children().size()==1 && !aggregate->filter(),
                    "first/last value uses the existing bound aggregate expression instead of a new value provider");
                const auto policy=call.function=="first_value"?native_first_ignore_nulls(connection,*native):native_last_ignore_nulls(connection,*native);
                check(policy && !*policy,"PG first/last value always retains RESPECT NULLS");
                const auto frame=planning_cast<const c::SpecifiedWindowFrame>(expression->window_spec()->frame_specification());
                check(frame && frame->frame_type()==(mode==1?c::RangeFrame:c::RowFrame),
                    "first/last value retains prefix peers and equivalent whole-partition frames");
                check(alias->nullable() && alias->data_type().EqualsIncludingCollation(decode_duckdb_type(call.type)),
                    "nullable frame value preserves its native result type");
            }
        });
        check(plan->resolved() && windows==1 && plan->output().size()==2 && plan->output().at(0)->expr_id()!=plan->output().at(1)->expr_id(),
            "repeated first/last slot consumers keep separate public aliases");
    }
    auto expression=test::scan_query_fixture("frame_value_expression",source);
    NativeQueryWindow call;call.function="first_value";call.type={LogicalTypeId::BigInt};
    call.arguments={arithmetic_expression(ExpressionKind::Add,test::query_column(expression,1,"k"),integer_expression(INT64_MAX))};
    call.frame_unit=NativeWindowFrameUnit::Range;expression.native_blocks[0].windows={call};
    test::query_outputs(expression,{{"value",window_slot(1)}});
    const auto plan=build_catalyst_query(connection,expression);size_t arguments=0;
    plan->foreach([&](const c::LogicalPlan::Ptr &node) {
        for(const auto &value:node->expressions())value->foreach([&](const c::Expression::Ptr &child) {
            if(planning_cast<const c::Add>(child)) {++arguments;check(bool(planning_cast<const c::Window>(node)),
                "frame value argument is not moved to an eager child Project");}
        });
    });
    check(arguments==1 && plan->resolved(),"frame value keeps its argument occurrence inside the call");
    auto bridge=test::scan_query_fixture("frame_value_bridge",source);
    auto &block=bridge.native_blocks[0];block.aggregation=true;block.aggregates={{"sum",{LogicalTypeId::Decimal,38,0},{test::query_column(bridge,1,"k")},false,{}}};
    call.type={LogicalTypeId::Decimal,38,0};call.arguments={test::aggregate_reference(call.type,1)};block.windows={call};
    auto marker=std::make_shared<BoundExpression>(*window_slot(1));marker->type=call.type;test::query_outputs(bridge,{{"value",marker}});
    const auto bridged=build_catalyst_query(connection,bridge);bool actual_type=false;
    bridged->foreach([&](const c::LogicalPlan::Ptr &node) {
        if(const auto window=planning_cast<const c::Window>(node))actual_type=window->window_expressions().at(0)->data_type()==d::LogicalType::HUGEINT;
    });
    check(actual_type && bridged->output().at(0)->data_type()==d::LogicalType::DECIMAL(38,0),"frame value inherits an aggregate's actual native type until final public export");
}
void window_function_lp_ingress(d::Connection &connection) {
    const TableDefinition source({},{{7,"k",{LogicalTypeId::BigInt},true},{31,"x",{LogicalTypeId::Double},true},
        {63,"y",{LogicalTypeId::Double},true},{95,"flag",{LogicalTypeId::Boolean},true}});
    const auto find_window=[](const c::LogicalPlan::Ptr &plan) {
        execution::PlanningBorrow<const c::Window> result;
        plan->foreach([&](const c::LogicalPlan::Ptr &node){if(const auto window=planning_cast<const c::Window>(node))result=window;});return result;
    };
    for(const auto &name:{"percent_rank","cume_dist"})for(bool ordered:{false,true}) {
        auto query=test::scan_query_fixture("fractional_window",source);
        NativeQueryWindow call;call.function=name;call.type={LogicalTypeId::Double};
        if(ordered)call.order={{test::query_column(query,1,"k"),false,false}};
        query.native_blocks[0].windows={call};auto marker=std::make_shared<BoundExpression>(*window_slot(1));marker->type={LogicalTypeId::Double};
        test::query_outputs(query,{{"fraction",marker}});
        const auto plan=build_catalyst_query(connection,query);const auto window=find_window(plan);
        const auto alias=planning_cast<const c::Alias>(window->window_expressions().at(0));
        const auto expression=planning_cast<const c::WindowExpression>(alias->child());
        const auto frame=planning_cast<const c::SpecifiedWindowFrame>(expression->window_spec()->frame_specification());
        check(plan->resolved() && plan->output().at(0)->data_type()==d::LogicalType::DOUBLE && frame &&
            frame->frame_type()==(call.function=="cume_dist"?c::RangeFrame:c::RowFrame),
            "fractional ranking retains standard function-required peer frame and native DOUBLE output");
        check(call.function=="cume_dist"?bool(planning_cast<const c::CumeDist>(expression->window_function())):
            bool(planning_cast<const c::PercentRank>(expression->window_function())),"fractional calls reuse standard ranking nodes");
        query.native_blocks[0].windows[0].exclusion=NativeWindowExclusion::Ties;
        check(build_catalyst_query(connection,query)->resolved(),"fractional ranking ignores a user frame exclusion as PG prosupport does");
    }
    for(const auto &name:{"count_star","count","sum","avg","min","max","stddev_samp","stddev_pop","var_samp","var_pop",
            "bool_and","bool_or","covar_samp","covar_pop","corr","regr_count","regr_slope","regr_intercept","regr_r2",
            "regr_avgx","regr_avgy","regr_sxx","regr_syy","regr_sxy"})for(bool filtered:{false,true}) {
        auto query=test::scan_query_fixture("aggregate_window",source);
        NativeQueryWindow call;call.function=name;
        const bool count=call.function=="count" || call.function=="count_star" || call.function=="regr_count";
        const bool boolean=call.function=="bool_and" || call.function=="bool_or";
        const bool pair=call.function=="covar_samp" || call.function=="covar_pop" || call.function=="corr" || call.function.rfind("regr_",0)==0;
        call.type={count?LogicalTypeId::BigInt:boolean?LogicalTypeId::Boolean:LogicalTypeId::Double};
        if(call.function!="count_star")call.arguments={test::query_column(query,1,boolean?"flag":"x")};
        if(pair)call.arguments.push_back(test::query_column(query,1,"y"));
        call.order={{test::query_column(query,1,"k"),false,false}};
        if(filtered)call.filter=test::query_column(query,1,"flag");
        query.native_blocks[0].windows={call};auto marker=std::make_shared<BoundExpression>(*window_slot(1));marker->type=call.type;
        test::query_outputs(query,{{"result",marker}});
        const auto plan=build_catalyst_query(connection,query);const auto window=find_window(plan);
        const auto expression=planning_cast<const c::WindowExpression>(planning_cast<const c::Alias>(window->window_expressions().at(0))->child());
        const auto aggregate=planning_cast<const c::AggregateExpression>(expression->window_function());
        check(plan->resolved() && aggregate && bool(aggregate->filter())==filtered &&
            aggregate->aggregate_function()->children().size()==call.arguments.size(),
            "canonical aggregate Window retains its full argument tuple and per-call FILTER");
        if (call.function == "corr") {
            for (const auto dialect : {NativeQueryDialect::Unspecified, NativeQueryDialect::Spark401V1,
                    NativeQueryDialect::Postgres174V1}) {
                d::Connection session(*connection.context->db);
                query.dialect = dialect;
                configure_native_query_dialect(session, query);
                const auto selected = find_window(build_catalyst_query(session, query));
                const auto alias = planning_cast<const c::Alias>(selected->window_expressions().at(0));
                const auto window_call = planning_cast<const c::WindowExpression>(alias->child());
                const auto agg = planning_cast<const c::AggregateExpression>(window_call->window_function());
                const auto native = planning_cast<const c::NativeAggregateFunction>(agg->aggregate_function());
                const auto expected = dialect == NativeQueryDialect::Spark401V1 ? "corr_null" : "corr";
                check(native && native->definition()->name() == expected && bool(agg->filter()) == filtered,
                    "two-input Window CORR must follow the query profile without losing FILTER");
            }
        }
        if(filtered)check((*aggregate->filter())->references().subset_of(window->child()->output_set()),"Window FILTER remains in its actual child scope");
    }
    auto filtered=test::scan_query_fixture("fallible_window_argument",source);
    NativeQueryWindow call;call.function="count";call.type={LogicalTypeId::BigInt};call.frame_unit=NativeWindowFrameUnit::Range;
    call.arguments={arithmetic_expression(ExpressionKind::Add,test::query_column(filtered,1,"k"),integer_expression(INT64_MAX))};
    call.filter=test::query_column(filtered,1,"flag");filtered.native_blocks[0].windows={call};
    test::query_outputs(filtered,{{"n",window_slot(1)}});
    const auto plan=build_catalyst_query(connection,filtered);size_t arguments=0;
    plan->foreach([&](const c::LogicalPlan::Ptr &node) {
        for(const auto &expression:node->expressions())expression->foreach([&](const c::Expression::Ptr &child) {
            if(planning_cast<const c::Add>(child)) {++arguments;check(bool(planning_cast<const c::Window>(node)),
                "fallible filtered arguments must stay inside Window rather than an earlier Project");}
        });
        check(!planning_cast<const c::Filter>(node),"aggregate FILTER must not remove rows from the Window input");
    });
    check(plan->resolved() && arguments==1,"filtered argument retains one call occurrence");
}
// DuckDB 2.0.0 test_window_exclude/test_value_exclude: exclusion is
// applied inside the frame, preserving GROUP/TIES peer identity and empty frames.
void excluded_window_lp_ingress(d::Connection &connection) {
    const TableDefinition source({},{{1,"k",{LogicalTypeId::BigInt},true}});
    for (const auto unit : {NativeWindowFrameUnit::Rows, NativeWindowFrameUnit::Range, NativeWindowFrameUnit::Groups})
    for (const auto exclusion : {NativeWindowExclusion::NoOthers, NativeWindowExclusion::CurrentRow,
            NativeWindowExclusion::Group, NativeWindowExclusion::Ties})
    for (const auto &name : {"count_star", "avg", "first_value", "last_value", "nth_value"}) {
        auto query=test::scan_query_fixture("excluded_frame",source);
        NativeQueryWindow call;call.function=name;call.type={call.function=="avg"?LogicalTypeId::Double:LogicalTypeId::BigInt};
        if(call.function!="count_star")call.arguments={test::query_column(query,1,"k")};
        if(call.function=="nth_value")call.arguments.push_back(integer_control(2));
        call.order={{test::query_column(query,1,"k"),true,true}};
        call.frame_unit=unit;call.exclusion=exclusion;
        call.start=NativeWindowBoundary::UnboundedPreceding;call.end=NativeWindowBoundary::CurrentRow;
        query.native_blocks[0].windows={call};
        auto marker=std::make_shared<BoundExpression>(*window_slot(1));marker->type=call.type;
        test::query_outputs(query,{{"value",marker}});
        auto plan=build_catalyst_query(connection,decode_native_query(encode_native_query(query)));
        check(plan->resolved() && plan->missing_input().empty(),"excluded frames bind in their real input scope");
        size_t found=0;
        plan->foreach([&](const c::LogicalPlan::Ptr &node) {
            const auto window=planning_cast<const c::Window>(node);if(!window)return;
            for(const auto &named:window->window_expressions()) {
                const auto alias=planning_cast<const c::Alias>(named);
                const auto expression=alias?planning_cast<const c::WindowExpression>(alias->child()):execution::PlanningBorrow<const c::WindowExpression>{};
                if(!expression || planning_cast<const c::RankingWindowFunction>(expression->window_function()))continue;
                const auto frame=planning_cast<const c::SpecifiedWindowFrame>(expression->window_spec()->frame_specification());
                check(frame && static_cast<unsigned>(frame->exclusion())==static_cast<unsigned>(exclusion),
                    "LP retains the complete exclusion mode after GROUPS composition and range binding");
                const auto compiled=compile_native_basic_window_expression(connection,*expression,c::AttributeSeq(window->child()->output()));
                const auto expected=exclusion==NativeWindowExclusion::NoOthers?d::WindowExcludeMode::NO_OTHER:
                    exclusion==NativeWindowExclusion::CurrentRow?d::WindowExcludeMode::CURRENT_ROW:
                    exclusion==NativeWindowExclusion::Group?d::WindowExcludeMode::GROUP:d::WindowExcludeMode::TIES;
                check(compiled && compiled->WindowExclude()==expected,"native window binding carries the actual exclusion without another kernel");
                ++found;
            }
        });
        check(found==1,"helper DenseRank keeps its original frame while only the requested call is excluded");
    }
}
// Fixed Spark Window/SpecifiedWindowFrame shape with DuckDB's signed BIGINT
// ROWS domain, including reversed numeric bounds that denote an empty frame.
// These are LP-only assertions; current backend offset eligibility is separate.
void static_rows_window_lp_ingress(d::Connection &connection) {
    using B=NativeWindowBoundary;
    struct Frame { B start,end; uint64_t start_offset,end_offset; };
    const std::vector<Frame> frames{
        {B::UnboundedPreceding,B::CurrentRow,0,0},
        {B::CurrentRow,B::UnboundedFollowing,0,0},
        {B::Preceding,B::Following,2,3},
        {B::Preceding,B::Preceding,3,1},
        {B::Following,B::Following,1,3},
        {B::Following,B::Following,3,1},
        {B::Preceding,B::Preceding,1,2},
        {B::CurrentRow,B::CurrentRow,0,0},
        {B::Preceding,B::Following,0,0},
        {B::Preceding,B::Following,uint64_t(INT64_MAX),uint64_t(INT64_MAX)},
        {B::Following,B::Following,uint64_t(INT32_MAX)+7,uint64_t(INT32_MAX)+9},
        {B::UnboundedPreceding,B::UnboundedFollowing,0,0}
    };
    const TableDefinition source({},{{1,"k",{LogicalTypeId::BigInt},true}});
    const auto check_boundary=[](const c::Expression::Ptr &expression,B boundary,uint64_t offset,c::NativeFrameDirection direction) {
        if(boundary==B::UnboundedPreceding)check(bool(planning_cast<const c::UnboundedPreceding>(expression)),
            "ROWS keeps its original unbounded lower boundary");
        else if(boundary==B::UnboundedFollowing)check(bool(planning_cast<const c::UnboundedFollowing>(expression)),
            "ROWS keeps its original unbounded upper boundary");
        else if(boundary==B::CurrentRow)check(bool(planning_cast<const c::CurrentRow>(expression)),
            "ROWS keeps CURRENT ROW as the standard special boundary");
        else {
            const auto literal=planning_cast<const c::Literal>(expression);
            const bool wide=offset>uint64_t(INT32_MAX);
            const auto expected=boundary==B::Preceding && !wide?-static_cast<int64_t>(offset):static_cast<int64_t>(offset);
            const auto expected_direction=wide?(boundary==B::Preceding?c::NativeFrameDirection::Preceding:
                c::NativeFrameDirection::Following):c::NativeFrameDirection::Infer;
            check(literal && literal->data_type()==d::LogicalType::BIGINT && direction==expected_direction &&
                !literal->value().IsNull() && literal->value().GetValue<int64_t>()==expected,
                "ROWS offset retains its exact BIGINT value and direction without int4 narrowing");
        }
    };
    for(const auto &frame:frames)for(bool ordered:{false,true})
            for(const auto &name:{"count_star","avg","first_value","last_value","nth_value"}) {
        auto query=test::scan_query_fixture("static_rows",source);
        NativeQueryWindow call;call.function=name;
        call.type={call.function=="avg"?LogicalTypeId::Double:LogicalTypeId::BigInt};
        if(call.function!="count_star")call.arguments={test::query_column(query,1,"k")};
        if(call.function=="nth_value")call.arguments.push_back(cast_expression(integer_expression(2),{LogicalTypeId::Integer}));
        if(ordered)call.order={{test::query_column(query,1,"k"),true,true}};
        call.start=frame.start;call.end=frame.end;call.start_offset=frame.start_offset;call.end_offset=frame.end_offset;
        query.native_blocks[0].windows={call};
        auto marker=std::make_shared<BoundExpression>(*window_slot(1));marker->type=call.type;
        test::query_outputs(query,{{"value",marker},{"again",marker}});
        const auto plan=build_catalyst_query(connection,query);
        check(plan->resolved() && plan->output().size()==2,"frozen ROWS builds a resolved standard LP without PP admission");
        size_t windows=0;
        plan->foreach([&](const c::LogicalPlan::Ptr &node) {
            const auto window=planning_cast<const c::Window>(node);if(!window)return;
            ++windows;
            check(window->window_expressions().size()==1 && window->order_spec().size()==size_t(ordered || call.function=="nth_value"),
                "frame expansion retains each call and the existing unordered NthValue constant order");
            const auto alias=planning_cast<const c::Alias>(window->window_expressions().at(0));
            const auto expression=planning_cast<const c::WindowExpression>(alias->child());
            const auto actual=planning_cast<const c::SpecifiedWindowFrame>(expression->window_spec()->frame_specification());
            check(actual && actual->frame_type()==c::RowFrame && actual->native_rows_allow_empty() && actual->resolved(),
                "adapter explicitly selects native ROWS semantics on the standard frame");
            check_boundary(actual->lower(),frame.start,frame.start_offset,actual->native_frame_direction(true));
            check_boundary(actual->upper(),frame.end,frame.end_offset,actual->native_frame_direction(false));
            const bool lower_value=frame.start==B::Preceding || frame.start==B::Following;
            const bool upper_value=frame.end==B::Preceding || frame.end==B::Following;
            if(lower_value && upper_value && frame.start_offset<=uint64_t(INT32_MAX) && frame.end_offset<=uint64_t(INT32_MAX)) {
                check(actual->comparison_matches_input(),"two implicit frame boundaries retain real native comparison evidence");
                const auto lower=frame.start==B::Preceding?-static_cast<int64_t>(frame.start_offset):static_cast<int64_t>(frame.start_offset);
                const auto upper=frame.end==B::Preceding?-static_cast<int64_t>(frame.end_offset):static_cast<int64_t>(frame.end_offset);
                check(actual->native_comparison().value().greater==(lower>upper),
                    "empty frames retain a true reversed comparison instead of fabricating source validity");
            }
            if(ordered)check(window->order_spec().at(0)->direction().is_ascending()==false &&
                window->order_spec().at(0)->null_ordering().is_nulls_first(),"frame mapping retains DESC and NULL ordering");
        });
        check(windows==1,"frozen ROWS retains one standard Window node");
        auto invalid=query;invalid.native_blocks[0].windows[0].start=B::UnboundedFollowing;
        invalid.native_blocks[0].windows[0].start_offset=0;
        rejects([&]{build_catalyst_query(connection,invalid);},"native ROWS boundary order");
        invalid=query;invalid.native_blocks[0].windows[0].exclusion=NativeWindowExclusion::Ties;
        check(build_catalyst_query(connection,invalid)->resolved(),"ROWS exclusion is represented by the standard frame extension");
    }
}
void typed_rows_window_lp_ingress(d::Connection &connection) {
    const TableDefinition source({},{{1,"k",{LogicalTypeId::BigInt},true}});
    const auto make_query=[&](const Expression &lower,const Expression &upper,const std::string &name="count_star") {
        auto query=test::scan_query_fixture("typed_rows",source);
        NativeQueryWindow call;call.function=name;call.type={name=="avg"?LogicalTypeId::Double:LogicalTypeId::BigInt};
        if(name!="count_star")call.arguments={test::query_column(query,1,"k")};
        if(name=="nth_value")call.arguments.push_back(cast_expression(integer_expression(2),{LogicalTypeId::Integer}));
        call.order={{test::query_column(query,1,"k"),true,true}};
        call.start=NativeWindowBoundary::Preceding;call.end=NativeWindowBoundary::Following;
        call.start_expression=lower;call.end_expression=upper;query.native_blocks[0].windows={call};
        auto marker=std::make_shared<BoundExpression>(*window_slot(1));marker->type=call.type;
        test::query_outputs(query,{{"v",marker}});return query;
    };
    const auto frame_of=[](const c::LogicalPlan::Ptr &plan) {
        execution::PlanningBorrow<const c::SpecifiedWindowFrame> frame;
        plan->foreach([&](const c::LogicalPlan::Ptr &node) {
            if(const auto window=planning_cast<const c::Window>(node)) {
                const auto alias=planning_cast<const c::Alias>(window->window_expressions().at(0));
                const auto expression=planning_cast<const c::WindowExpression>(alias->child());
                frame=planning_cast<const c::SpecifiedWindowFrame>(expression->window_spec()->frame_specification());
            }
        });return frame;
    };
    const std::vector<std::pair<Expression,int64_t>> offsets{
        {integer_expression(0),0},{integer_expression(2),2},
        {integer_expression(int64_t(INT32_MAX)+7),int64_t(INT32_MAX)+7},{integer_expression(INT64_MAX),INT64_MAX},
        {cast_expression(integer_expression(2),{LogicalTypeId::Integer}),2},
        {cast_expression(cast_expression(cast_expression(integer_expression(2),{LogicalTypeId::SmallInt}),{LogicalTypeId::Integer}),{LogicalTypeId::BigInt}),2}};
    for(const auto &offset:offsets) {
        auto query=make_query(offset.first,integer_expression(3));
        query=decode_native_query(encode_native_query(query));
        check(query.native_blocks[0].windows[0].start_expression && !query.native_blocks[0].windows[0].start_offset,"typed ROWS codec retains the original expression carrier");
        const auto plan=build_catalyst_query(connection,query);const auto frame=frame_of(plan);
        const auto lower=frame?planning_cast<const c::Literal>(frame->lower()):execution::PlanningBorrow<const c::Literal>{};
        const auto upper=frame?planning_cast<const c::Literal>(frame->upper()):execution::PlanningBorrow<const c::Literal>{};
        const bool wide=offset.second>INT32_MAX;
        check(frame && frame->native_rows_allow_empty() && frame->resolved() && lower && upper && lower->data_type()==d::LogicalType::BIGINT &&
            lower->value().GetValue<int64_t>()==(wide?offset.second:-offset.second) &&
            frame->native_frame_direction(true)==(wide?c::NativeFrameDirection::Preceding:c::NativeFrameDirection::Infer) &&
            upper->value().GetValue<int64_t>()==3,
            "typed ROWS keeps exact BIGINT bounds and the direction of wide offsets");
    }
    for(const auto *name:{"avg","first_value","last_value","nth_value"}) {
        const auto plan=build_catalyst_query(connection,make_query(cast_expression(integer_expression(2),{LogicalTypeId::Integer}),integer_expression(3),name));
        check(plan->resolved() && frame_of(plan)->native_rows_allow_empty(),"typed offsets share the existing aggregate and value Window frame path");
    }
    const auto safe_add=arithmetic_expression(ExpressionKind::Add,integer_expression(1),integer_expression(1));
    const auto safe_frame=frame_of(build_catalyst_query(connection,make_query(safe_add,integer_expression(1))));
    const auto safe_lower=safe_frame?planning_cast<const c::Literal>(safe_frame->lower()):execution::PlanningBorrow<const c::Literal>{};
    check(safe_lower && safe_lower->value()==d::Value::BIGINT(-2),
        "safe arithmetic preserves the exact ROWS endpoint");
    for(const auto &bad:std::vector<Expression>{arithmetic_expression(ExpressionKind::Add,integer_expression(INT64_MAX),integer_expression(1)),
            cast_expression(integer_expression(int64_t(INT32_MAX)+1),{LogicalTypeId::Integer})}) {
        rejects([&]{(void)build_catalyst_query(connection,make_query(bad,integer_expression(1)));},"frozen integral literal");
    }
    const auto null=frame_of(build_catalyst_query(connection,make_query(null_expression({LogicalTypeId::BigInt}),integer_expression(1))));
    check(null && null->native_frame_direction(true)==c::NativeFrameDirection::Preceding &&
        planning_cast<const c::Literal>(null->lower())->value().IsNull(),
        "NULL ROWS retains the typed NULL and original direction for native execution");
    const auto negative=frame_of(build_catalyst_query(connection,make_query(integer_expression(-1),integer_expression(1))));
    check(negative && negative->native_frame_direction(true)==c::NativeFrameDirection::Preceding &&
        planning_cast<const c::Literal>(negative->lower())->value()==d::Value::BIGINT(-1),
        "negative ROWS retains its original value and direction for native execution");
    auto reversed=make_query(integer_expression(3),integer_expression(1));reversed.native_blocks[0].windows[0].start=NativeWindowBoundary::Following;
    const auto empty=frame_of(build_catalyst_query(connection,reversed));
    check(empty && empty->comparison_matches_input() && empty->native_comparison().value().greater,"typed ROWS retains a reversed empty frame");
    auto dynamic=make_query(integer_expression(1),integer_expression(1));dynamic.native_blocks[0].windows[0].start_expression=test::query_column(dynamic,1,"k");
    rejects([&]{(void)build_catalyst_query(connection,dynamic);},"frozen integral literal");
}
void total_constant_frame_lp_ingress(d::Connection &connection) {
    const auto coalesce=[](Expression last) -> Expression {
        BoundExpression value{ExpressionKind::Coalesce,{LogicalTypeId::BigInt},true};
        value.children={null_expression({LogicalTypeId::BigInt}),last};
        return std::make_shared<const BoundExpression>(value);
    };
    const auto two=coalesce(integer_expression(2)),zero=coalesce(integer_expression(0));
    const auto null=coalesce(null_expression({LogicalTypeId::BigInt}));
    const auto one=cast_expression(comparison_expression("<",integer_expression(1),integer_expression(2)),{LogicalTypeId::BigInt});
    const TableDefinition source({},{{1,"k",{LogicalTypeId::BigInt},true},{2,"id",{LogicalTypeId::BigInt},false}});
    const auto query_for=[&](NativeWindowFrameUnit unit,const std::string &name,Expression lower,Expression upper) {
        auto query=test::scan_query_fixture("total_frame",source);
        NativeQueryWindow call;call.function=name;call.type={name=="avg"?LogicalTypeId::Double:LogicalTypeId::BigInt};
        if(name!="count_star")call.arguments={test::query_column(query,1,"k")};
        if(name=="nth_value")call.arguments.push_back(integer_control(2));
        call.order={{test::query_column(query,1,"k"),false,true}};call.frame_unit=unit;
        if(unit==NativeWindowFrameUnit::Rows)call.order.push_back({test::query_column(query,1,"id"),false,false});
        call.start=NativeWindowBoundary::Preceding;call.end=NativeWindowBoundary::Following;
        call.start_expression=lower;call.end_expression=upper;query.native_blocks[0].windows={call};
        auto marker=std::make_shared<BoundExpression>(*window_slot(1));marker->type=call.type;
        test::query_outputs(query,{{"n",marker}});return query;
    };
    const std::string seed="WITH input(id,k) AS (VALUES (1,1),(2,1),(3,2),(4,NULL),(5,NULL)) ";
    for(auto unit:{NativeWindowFrameUnit::Rows,NativeWindowFrameUnit::Groups})
        for(const auto *name:{"count_star","avg","first_value","last_value","nth_value"})
            for(bool null_lower:{false,true}) {
                if(null_lower && unit==NativeWindowFrameUnit::Rows)continue;
                auto query=decode_native_query(encode_native_query(query_for(unit,name,null_lower?null:two,one)));
                const auto plan=build_readable_query(connection,query);
                execution::PlanningBorrow<const c::SpecifiedWindowFrame> frame;
                size_t ranks=0;
                plan->foreach([&](const c::LogicalPlan::Ptr &node){if(const auto window=planning_cast<const c::Window>(node)) {
                    for(const auto &output:window->window_expressions()) {
                        const auto call=planning_cast<const c::WindowExpression>(planning_cast<const c::Alias>(output)->child());
                        if(planning_cast<const c::DenseRank>(call->window_function())){++ranks;continue;}
                        frame=planning_cast<const c::SpecifiedWindowFrame>(call->window_spec()->frame_specification());
                    }
                }});
                check(plan->resolved() && plan->missing_input().empty() && frame && frame->resolved(),
                    "total constant ROWS/GROUPS expressions construct a resolved standard Window");
                const bool groups=unit==NativeWindowFrameUnit::Groups;
                const auto type=groups?d::LogicalType::DECIMAL(38,0):d::LogicalType::BIGINT;
                const auto lower=planning_cast<const c::Literal>(frame->lower()),upper=planning_cast<const c::Literal>(frame->upper());
                check(lower && upper && lower->data_type()==type && upper->data_type()==type &&
                    lower->value()==d::Value::BIGINT(null_lower?0:-2).DefaultCastAs(type) &&
                    upper->value()==d::Value::BIGINT(1).DefaultCastAs(type),
                    "constant expressions freeze exact signed endpoints, with GROUPS NULL selecting the current peer");
                check(ranks==size_t(groups) && (groups?frame->native_range_semantics():frame->native_rows_allow_empty()),
                    "constant controls retain the existing ROWS or dense-peer GROUPS lowering");
                try {
                    validate_native_optimizer_read_plan(connection, plan, c::OptimizerReadPhase::Before);
                } catch (const std::exception &error) {
                    throw std::runtime_error(std::string(name) + ": " + error.what());
                }
                const auto argument=std::string(name)=="count_star"?"count(*)":std::string(name)+
                    (std::string(name)=="nth_value"?"(k,2)":"(k)");
                const auto unit_sql=groups?"GROUPS":"ROWS";
                const auto lower_sql=null_lower?"coalesce(NULL::BIGINT,NULL::BIGINT)":"coalesce(NULL::BIGINT,2::BIGINT)";
                const auto order=groups?"k NULLS FIRST":"k NULLS FIRST,id";
                const auto prefix=seed+"SELECT id,"+argument+" OVER (ORDER BY "+order+" "+unit_sql+" BETWEEN ";
                auto native=connection.Query(prefix+lower_sql+" PRECEDING AND CAST(1 < 2 AS BIGINT) FOLLOWING) FROM input ORDER BY id");
                auto literal=connection.Query(prefix+(null_lower?"0":"2")+" PRECEDING AND 1 FOLLOWING) FROM input ORDER BY id");
                check(native && literal && !native->HasError() && !literal->HasError(),"independent native expression and literal frames bind");
                auto actual=native->Fetch(),expected=literal->Fetch();
                check(actual && expected && actual->size()==5 && expected->size()==5 && actual->ColumnCount()==2 && expected->ColumnCount()==2,"frame controls preserve all duplicate and NULL peer rows");
                for(size_t row=0;row<5;++row)
                    check(actual->GetValue(0,row)==expected->GetValue(0,row) && d::Value::NotDistinctFrom(actual->GetValue(1,row),expected->GetValue(1,row)),
                        "independent native constant-expression frame equals the exact frozen frame");
            }
    // An actual constant expression, as opposed to the resulting Literal,
    // has the required native foldability/stability/error evidence.
    auto constant=test::scan_query_fixture("total_frame_proof",source);test::query_outputs(constant,{{"n",two}});
    const auto project=planning_cast<const c::Project>(build_catalyst_query(connection,constant));
    const auto expression=planning_cast<const c::Alias>(project->project_list()[0])->child();
    const auto compiled=CatalystExpressionCompiler(connection,c::AttributeSeq({})).compile(expression);
    check(static_cast<bool>(compiled),"total frame control compiles to a native expression");
    const auto proof=native_expression_properties(*compiled);
    check(proof.foldable && proof.consistent && !proof.volatile_expression && !proof.can_throw,
        "newly admitted control is a genuinely total native constant");
    const auto added=arithmetic_expression(ExpressionKind::Add,integer_expression(1),integer_expression(1));
    const auto subtracted=arithmetic_expression(ExpressionKind::Subtract,integer_expression(2),integer_expression(1));
    const auto overflow=arithmetic_expression(ExpressionKind::Add,integer_expression(INT64_MAX),integer_expression(1));
    for(auto unit:{NativeWindowFrameUnit::Rows,NativeWindowFrameUnit::Groups}) {
        const auto exact=build_readable_query(connection,query_for(unit,"count_star",added,subtracted));
        check(exact->resolved() && exact->missing_input().empty(),"safe arithmetic freezes both integral frame endpoints");
        rejects([&]{(void)build_catalyst_query(connection,query_for(unit,"count_star",overflow,zero));},"frozen integral literal");
        const auto negative=build_readable_query(connection,query_for(unit,"count_star",coalesce(integer_expression(-1)),zero));
        check(negative->resolved() && negative->missing_input().empty(),
            "negative constant frame values remain native execution controls");
        BoundExpression unsafe{ExpressionKind::Scalar,{LogicalTypeId::BigInt},true};unsafe.name="abs";unsafe.children={integer_expression(INT64_MIN)};
        for(bool empty:{false,true}) {
            auto bad=query_for(unit,"count_star",std::make_shared<const BoundExpression>(unsafe),zero);
            if(empty)bad.native_blocks[0].filter=comparison_expression("=",integer_expression(0),integer_expression(1));
            rejects([&]{(void)build_catalyst_query(connection,bad);},"frozen integral literal");
        }
        auto dynamic=query_for(unit,"count_star",two,zero);
        dynamic.native_blocks[0].windows[0].start_expression=test::query_column(dynamic,1,"k");
        rejects([&]{(void)build_catalyst_query(connection,dynamic);},"frozen integral literal");
    }
    check(build_readable_query(connection,query_for(NativeWindowFrameUnit::Rows,"count_star",null,zero))->resolved(),
        "typed NULL ROWS is preserved for the frame consumer");
}
void groups_window_lp_ingress(d::Connection &connection) {
    using B=NativeWindowBoundary;
    const TableDefinition source({},{{1,"p",{LogicalTypeId::BigInt},false},{2,"k",{LogicalTypeId::BigInt},true},
        {3,"s",{LogicalTypeId::Integer},true},{4,"v",{LogicalTypeId::BigInt},true}});
    const auto fixture=[&]() {
        auto query=test::scan_query_fixture("groups_frame",source);
        NativeQueryWindow call;call.function="count_star";call.type={LogicalTypeId::BigInt};call.frame_unit=NativeWindowFrameUnit::Groups;
        call.partitions={test::query_column(query,1,"p")};call.order={{test::query_column(query,1,"k"),true,true},{test::query_column(query,1,"s"),false,false}};
        call.start=B::Preceding;call.end=B::Following;call.start_offset=1;call.end_offset=1;
        query.native_blocks[0].windows={call};test::query_outputs(query,{{"n",window_slot(1)}});return query;
    };
    struct Frame {B start,end;uint64_t lower,upper;};
    const std::vector<Frame> frames{{B::CurrentRow,B::CurrentRow,0,0},{B::Preceding,B::Following,1,1},
        {B::Preceding,B::Preceding,2,1},{B::Following,B::Following,3,1},
        {B::Following,B::Following,uint64_t(INT64_MAX),uint64_t(INT64_MAX)},
        {B::UnboundedPreceding,B::UnboundedFollowing,0,0}};
    for(const auto &bounds:frames)for(bool typed:{false,true}) {
        auto query=fixture();auto &call=query.native_blocks[0].windows[0];call.start=bounds.start;call.end=bounds.end;
        call.start_offset=bounds.lower;call.end_offset=bounds.upper;
        if(typed) {
            if(call.start==B::Preceding || call.start==B::Following){call.start_expression=integer_expression(int64_t(bounds.lower));call.start_offset=0;}
            if(call.end==B::Preceding || call.end==B::Following){call.end_expression=integer_expression(int64_t(bounds.upper));call.end_offset=0;}
        }
        const auto plan=build_catalyst_query(connection,decode_native_query(encode_native_query(query)));
        size_t windows=0,ranks=0;execution::PlanningBorrow<const c::Window> consumer;
        plan->foreach([&](const c::LogicalPlan::Ptr &node) {
            if(const auto window=planning_cast<const c::Window>(node)) {
                ++windows;const auto expression=planning_cast<const c::WindowExpression>(planning_cast<const c::Alias>(window->window_expressions().at(0))->child());
                if(planning_cast<const c::DenseRank>(expression->window_function())) {
                    ++ranks;check(window->order_spec().size()==2 && !window->order_spec().at(0)->direction().is_ascending() &&
                        window->order_spec().at(0)->null_ordering().is_nulls_first() && !window->order_spec().at(1)->null_ordering().is_nulls_first(),"peer rank retains every original direction and NULL ordering");
                } else consumer=window;
            }
        });
        check(plan->resolved() && windows==2 && ranks==1 && consumer && plan->missing_input().empty(),"GROUPS uses standard peer DenseRank and one consuming Window with closed field scopes");
        const auto expression=planning_cast<const c::WindowExpression>(planning_cast<const c::Alias>(consumer->window_expressions().at(0))->child());
        const auto spec=expression->window_spec();const auto frame=planning_cast<const c::SpecifiedWindowFrame>(spec->frame_specification());
        check(frame && frame->native_range_semantics() && !frame->native_rows_allow_empty() && spec->resolved() &&
            spec->order_spec().size()==1 && spec->order_spec()[0]->data_type()==d::LogicalType::DECIMAL(38,0) &&
            spec->order_spec()[0]->direction().is_ascending(),"GROUPS counts peers with an ascending DECIMAL(38,0) ordinal RANGE");
        for(const auto &offset:frame->value_boundary())check(offset->data_type()==d::LogicalType::DECIMAL(38,0),"GROUPS extreme boundary arithmetic cannot overflow signed BIGINT");
        check(plan->output().size()==1 && plan->output().at(0)->name()=="n" && plan->output().at(0)->data_type()==d::LogicalType::BIGINT,"helper rank and ordinal stay outside public output");
    }
    // Independent native SQL checks the peer-distance equivalence. This is
    // an oracle for the formula, not execution of the constructed Catalyst LP.
    for(const auto &bounds:frames) {
        const auto boundary=[](B value,uint64_t count,bool wide) {
            if(value==B::UnboundedPreceding)return std::string("UNBOUNDED PRECEDING");
            if(value==B::UnboundedFollowing)return std::string("UNBOUNDED FOLLOWING");
            if(value==B::CurrentRow)return std::string("CURRENT ROW");
            return std::to_string(count)+(wide?"::DECIMAL(38,0)":"::BIGINT")+(value==B::Preceding?" PRECEDING":" FOLLOWING");
        };
        const std::string seed="WITH input(id,p,k,s) AS (VALUES (1,1,3,1),(2,1,3,1),(3,1,2,1),(4,1,NULL,0),(5,1,NULL,0),(6,2,5,NULL),(7,2,5,NULL),(8,2,4,1)) ";
        const std::string keys="PARTITION BY p ORDER BY k DESC NULLS FIRST,s ASC NULLS LAST";
        auto native=connection.Query(seed+"SELECT id,count(*) OVER ("+keys+" GROUPS BETWEEN "+boundary(bounds.start,bounds.lower,false)+" AND "+boundary(bounds.end,bounds.upper,false)+") FROM input ORDER BY id");
        auto ordinal=connection.Query(seed+",ranked AS (SELECT *,dense_rank() OVER ("+keys+")::DECIMAL(38,0) peer FROM input) SELECT id,count(*) OVER (PARTITION BY p ORDER BY peer RANGE BETWEEN "+boundary(bounds.start,bounds.lower,true)+" AND "+boundary(bounds.end,bounds.upper,true)+") FROM ranked ORDER BY id");
        check(native && ordinal && !native->HasError() && !ordinal->HasError(),"native GROUPS and ordinal RANGE oracle queries bind and execute");
        auto left=native->Fetch(),right=ordinal->Fetch();
        check(left && right && left->size()==8 && right->size()==8 && left->ColumnCount()==2 && right->ColumnCount()==2,"GROUPS oracle retains every duplicate and NULL-key row");
        for(size_t row=0;row<8;++row)for(size_t col=0;col<2;++col)
            check(left->GetValue(col,row)==right->GetValue(col,row),"ordinal RANGE matches native GROUPS peers, clipping, empty and extreme frames");
    }
    auto shared=fixture();auto &block=shared.native_blocks[0];const auto seed=block.windows[0];
    for(const auto *name:{"avg","first_value","last_value","nth_value"}) {
        auto call=seed;call.function=name;call.type={call.function=="avg"?LogicalTypeId::Double:LogicalTypeId::BigInt};call.arguments={test::query_column(shared,1,"v")};
        if(call.function=="nth_value")call.arguments.push_back(cast_expression(integer_expression(2),{LogicalTypeId::Integer}));block.windows.push_back(call);
    }
    std::vector<BoundProjection> selected;
    for(size_t i=0;i<block.windows.size();++i){auto marker=std::make_shared<BoundExpression>(*window_slot(i+1));marker->type=block.windows[i].type;selected.push_back({"w"+std::to_string(i),marker});}
    test::query_outputs(shared,selected);const auto shared_plan=build_catalyst_query(connection,shared);
    size_t ranks=0;shared_plan->foreach([&](const c::LogicalPlan::Ptr &node){if(const auto window=planning_cast<const c::Window>(node))for(const auto &output:window->window_expressions())
        if(planning_cast<const c::DenseRank>(planning_cast<const c::WindowExpression>(planning_cast<const c::Alias>(output)->child())->window_function()))++ranks;});
    check(ranks==1 && shared_plan->output().size()==5 && shared_plan->resolved(),"aggregate/value GROUPS calls reuse an identical peer definition while preserving public order");
    auto different=fixture();auto other=different.native_blocks[0].windows[0];other.order[0].descending=false;
    different.native_blocks[0].windows.push_back(other);test::query_outputs(different,{{"a",window_slot(1)},{"b",window_slot(2)}});
    size_t distinct_ranks=0;const auto different_plan=build_catalyst_query(connection,different);
    different_plan->foreach([&](const c::LogicalPlan::Ptr &node){if(const auto window=planning_cast<const c::Window>(node))for(const auto &output:window->window_expressions())
        if(planning_cast<const c::DenseRank>(planning_cast<const c::WindowExpression>(planning_cast<const c::Alias>(output)->child())->window_function()))++distinct_ranks;});
    check(distinct_ranks==2 && different_plan->resolved() && different_plan->missing_input().empty(),"different peer orders never share an ordinal definition");
    auto bad=fixture();bad.native_blocks[0].windows[0].order.clear();rejects([&]{build_catalyst_query(connection,bad);},"native GROUPS requires ordering");
    bad=fixture();bad.native_blocks[0].windows[0].exclusion=NativeWindowExclusion::Group;check(build_catalyst_query(connection,bad)->resolved(),"GROUPS exclusion retains its peer-rank RANGE composition");
    bad=fixture();bad.native_blocks[0].windows[0].start=B::Following;bad.native_blocks[0].windows[0].end=B::CurrentRow;bad.native_blocks[0].windows[0].end_offset=0;
    rejects([&]{build_catalyst_query(connection,bad);},"native ROWS boundary order");
    for(const auto &offset:std::vector<Expression>{arithmetic_expression(ExpressionKind::Add,integer_expression(INT64_MAX),integer_expression(1))}) {
        bad=fixture();auto &call = bad.native_blocks[0].windows[0];
        call.end_expression = integer_expression(int64_t(call.end_offset));
        call.start_offset = call.end_offset = 0;
        call.start_expression = offset;
        rejects([&]{build_catalyst_query(connection,bad);},"frozen integral literal");
    }
}
void groups_null_offsets(d::Connection &connection) {
    const TableDefinition source({},{{1,"k",{LogicalTypeId::BigInt},true}});
    const auto fixture=[&]() {
        auto query=test::scan_query_fixture("null_group_frame",source);
        NativeQueryWindow call;call.function="count_star";call.type={LogicalTypeId::BigInt};call.frame_unit=NativeWindowFrameUnit::Groups;
        call.order={{test::query_column(query,1,"k"),false,true}};call.start=NativeWindowBoundary::Preceding;call.end=NativeWindowBoundary::Following;
        call.start_offset=1;call.end_offset=1;query.native_blocks[0].windows={call};test::query_outputs(query,{{"n",window_slot(1)}});return query;
    };
    const std::vector<Expression> nulls{null_expression({LogicalTypeId::BigInt}),
        cast_expression(null_expression({LogicalTypeId::Integer}),{LogicalTypeId::BigInt}),
        cast_expression(cast_expression(null_expression({LogicalTypeId::SmallInt}),{LogicalTypeId::Integer}),{LogicalTypeId::BigInt}),
        cast_expression(null_expression({LogicalTypeId::Double}),{LogicalTypeId::BigInt}),
        cast_expression(null_expression({LogicalTypeId::Varchar}),{LogicalTypeId::BigInt})};
    for(const auto &offset:nulls)for(unsigned sides:{1u,2u,3u}) {
        auto query=fixture();auto &call=query.native_blocks[0].windows[0];
        call.start_expression = sides & 1 ? offset : integer_expression(int64_t(call.start_offset));
        call.end_expression = sides & 2 ? offset : integer_expression(int64_t(call.end_offset));
        call.start_offset = call.end_offset = 0;
        query=decode_native_query(encode_native_query(query));const auto plan=build_catalyst_query(connection,query);
        execution::PlanningBorrow<const c::SpecifiedWindowFrame> frame;
        plan->foreach([&](const c::LogicalPlan::Ptr &node){if(const auto window=planning_cast<const c::Window>(node)) {
            const auto expression=planning_cast<const c::WindowExpression>(planning_cast<const c::Alias>(window->window_expressions().at(0))->child());
            if(!planning_cast<const c::DenseRank>(expression->window_function()))frame=planning_cast<const c::SpecifiedWindowFrame>(expression->window_spec()->frame_specification());
        }});
        check(frame && frame->native_range_semantics() && frame->resolved() && plan->missing_input().empty(),"fixed NULL GROUPS retains a qualified standard ordinal RANGE");
        const auto lower=planning_cast<const c::Literal>(frame->lower()),upper=planning_cast<const c::Literal>(frame->upper());
        check(lower && upper && lower->value()==d::Value::BIGINT(sides&1?0:-1).DefaultCastAs(d::LogicalType::DECIMAL(38,0)) &&
            upper->value()==d::Value::BIGINT(sides&2?0:1).DefaultCastAs(d::LogicalType::DECIMAL(38,0)),"GROUPS NULL maps only its own endpoint to the current peer distance");
        auto rows=query;rows.native_blocks[0].windows[0].frame_unit=NativeWindowFrameUnit::Rows;
        const auto row_plan=build_readable_query(connection,rows);
        check(row_plan->resolved(),"ROWS keeps its NULL endpoint for native evaluation");
    }
    const std::string seed="WITH input(id,k) AS (VALUES (1,1),(2,1),(3,2),(4,NULL),(5,NULL)) ";
    auto native=connection.Query(seed+"SELECT id,count(*) OVER (ORDER BY k NULLS FIRST GROUPS BETWEEN NULL::BIGINT PRECEDING AND NULL::BIGINT FOLLOWING) FROM input ORDER BY id");
    auto ordinal=connection.Query(seed+",ranked AS (SELECT *,dense_rank() OVER (ORDER BY k NULLS FIRST)::DECIMAL(38,0) peer FROM input) SELECT id,count(*) OVER (ORDER BY peer RANGE BETWEEN 0::DECIMAL(38,0) PRECEDING AND 0::DECIMAL(38,0) FOLLOWING) FROM ranked ORDER BY id");
    check(native && ordinal && !native->HasError() && !ordinal->HasError(),"native NULL GROUPS and zero-distance ordinal formula bind and execute");
    auto left=native->Fetch(),right=ordinal->Fetch();check(left && right && left->size()==5 && right->size()==5 && left->ColumnCount()==2 && right->ColumnCount()==2,"NULL GROUPS formula retains every peer row");
    for(size_t row=0;row<5;++row)check(left->GetValue(0,row)==right->GetValue(0,row) && left->GetValue(1,row)==right->GetValue(1,row),"native NULL GROUPS selects the complete current peer group");
    for(const auto *direction:{"PRECEDING","FOLLOWING"}) {
        const std::string sql=direction;
        auto rows=connection.Query(seed+"SELECT count(*) OVER (ORDER BY k ROWS BETWEEN "+(sql=="PRECEDING"?"NULL::BIGINT PRECEDING AND CURRENT ROW":"CURRENT ROW AND NULL::BIGINT FOLLOWING")+") FROM input");
        check(rows && rows->HasError() && rows->GetError().find("cannot be NULL")!=std::string::npos,"native ROWS NULL remains an error rather than a zero-row offset");
    }
}
void frozen_range_window_lp_ingress(d::Connection &connection) {
    using B=NativeWindowBoundary;
    const auto decimal=[](const std::string &text) -> Expression {
        BoundExpression value{ExpressionKind::DecimalLiteral,{LogicalTypeId::Decimal,8,2},false};value.name=text;
        return std::make_shared<const BoundExpression>(std::move(value));
    };
    const auto real=[](const std::string &text) -> Expression {
        BoundExpression value{ExpressionKind::DoubleLiteral,{LogicalTypeId::Double},false};value.name=text;
        return std::make_shared<const BoundExpression>(std::move(value));
    };
    struct Frame { B start,end; Expression lower,upper; };
    const std::vector<Frame> frames{
        {B::UnboundedPreceding,B::Following,{},integer_expression(2)},
        {B::CurrentRow,B::UnboundedFollowing,{},{}},
        {B::CurrentRow,B::CurrentRow,{},{}},
        {B::CurrentRow,B::Following,{},integer_expression(2)},
        {B::Preceding,B::CurrentRow,integer_expression(3),{}},
        {B::Preceding,B::Preceding,integer_expression(3),integer_expression(1)},
        {B::Preceding,B::Preceding,integer_expression(1),integer_expression(3)},
        {B::Following,B::Following,integer_expression(3),integer_expression(1)},
        {B::Preceding,B::Following,decimal("1.25"),integer_expression(2)},
        {B::Preceding,B::Following,real("0.5"),decimal("2.50")},
        {B::Preceding,B::Following,integer_expression(0),integer_expression(0)}
    };
    const TableDefinition source({},{{1,"k",{LogicalTypeId::Integer},true},{2,"v",{LogicalTypeId::BigInt},true}});
    const auto boundary=[](const c::Expression::Ptr &actual,B kind,const Expression &offset) {
        if(!offset) {
            check((kind==B::UnboundedPreceding && bool(planning_cast<const c::UnboundedPreceding>(actual))) ||
                (kind==B::UnboundedFollowing && bool(planning_cast<const c::UnboundedFollowing>(actual))) ||
                (kind==B::CurrentRow && bool(planning_cast<const c::CurrentRow>(actual))),
                "native RANGE preserves the actual special boundary");return;
        }
        const auto literal=planning_cast<const c::Literal>(actual);
        check(literal && literal->data_type().EqualsIncludingCollation(decode_duckdb_type(offset->type)),
            "RANGE must retain each original offset type rather than narrowing to INTEGER ORDER");
        if(offset->kind==ExpressionKind::Integer) {
            const auto expected=offset->integer;
            check(literal->value().GetValue<int64_t>()==expected,"RANGE retains the original integral offset independently of frame direction");
        } else {
            const auto expected=std::stod(offset->name);
            check(literal->value().DefaultCastAs(d::LogicalType::DOUBLE).GetValue<double>()==expected,
                "RANGE retains the original decimal/floating offset");
        }
    };
    for(const auto &frame:frames)for(bool descending:{false,true})
            for(const auto &name:{"count_star","avg","first_value","last_value","nth_value"}) {
        auto query=test::scan_query_fixture("frozen_range",source);
        NativeQueryWindow call;call.function=name;call.frame_unit=NativeWindowFrameUnit::Range;
        call.type={call.function=="avg"?LogicalTypeId::Double:LogicalTypeId::BigInt};
        if(call.function!="count_star")call.arguments={test::query_column(query,1,"v")};
        if(call.function=="nth_value")call.arguments.push_back(cast_expression(integer_expression(2),{LogicalTypeId::Integer}));
        call.order={{test::query_column(query,1,"k"),descending,descending}};
        call.start=frame.start;call.end=frame.end;call.start_expression=frame.lower;call.end_expression=frame.upper;
        query.native_blocks[0].windows={call};
        auto marker=std::make_shared<BoundExpression>(*window_slot(1));marker->type=call.type;
        test::query_outputs(query,{{"result",marker},{"again",marker}});
        const auto plan=build_catalyst_query(connection,query);
        check(plan->resolved() && plan->output().size()==2,"frozen RANGE constructs its standard resolved LP without compiling a task Window");
        size_t windows=0;
        plan->foreach([&](const c::LogicalPlan::Ptr &node) {
            const auto window=planning_cast<const c::Window>(node);if(!window)return;++windows;
            check(window->window_expressions().size()==1 && window->order_spec().size()==1,
                "RANGE keeps one native call and the actual ORDER tuple");
            const auto alias=planning_cast<const c::Alias>(window->window_expressions().at(0));
            const auto expression=planning_cast<const c::WindowExpression>(alias->child());
            const auto spec=expression->window_spec();
            const auto actual=planning_cast<const c::SpecifiedWindowFrame>(spec->frame_specification());
            check(actual && actual->frame_type()==c::RangeFrame && actual->native_range_semantics() &&
                actual->resolved() && !actual->native_rows_allow_empty(),"RANGE uses its explicit native semantics without changing ROWS");
            boundary(actual->lower(),frame.start,frame.lower);boundary(actual->upper(),frame.end,frame.upper);
            if (frame.lower) check(actual->native_frame_direction(true) == (frame.start == B::Preceding ? c::NativeFrameDirection::Preceding : c::NativeFrameDirection::Following), "RANGE retains explicit lower direction");
            if (frame.upper) check(actual->native_frame_direction(false) == (frame.end == B::Preceding ? c::NativeFrameDirection::Preceding : c::NativeFrameDirection::Following), "RANGE retains explicit upper direction");
            if(frame.lower || frame.upper) {
                check(spec->binding_matches_input() && spec->native_binding().value().accepted &&
                    spec->native_binding().value().order_type==d::LogicalType::INTEGER,
                    "RANGE binds actual ORDER arithmetic instead of casting its offsets to ORDER");
                const auto first=frame.lower?frame.lower:frame.upper;
                check(spec->native_binding().value().offset_type.EqualsIncludingCollation(decode_duckdb_type(first->type)),
                    "RANGE records the first bound's real type");
                if(frame.lower && frame.upper)check(spec->native_binding().value().second_offset_type &&
                    spec->native_binding().value().second_offset_type.value().EqualsIncludingCollation(decode_duckdb_type(frame.upper->type)),
                    "RANGE separately authenticates the second bound's real type");
            }
            check(window->order_spec().at(0)->direction().is_ascending()==!descending &&
                window->order_spec().at(0)->null_ordering().is_nulls_first()==descending,
                "RANGE retains ASC/DESC and NULL placement independently of signed offsets");
        });
        check(windows==1,"frozen RANGE must not duplicate the standard Window");
    }
    auto query=test::scan_query_fixture("invalid_range",source);
    NativeQueryWindow call;call.function="count_star";call.type={LogicalTypeId::BigInt};call.frame_unit=NativeWindowFrameUnit::Range;
    call.start=B::Preceding;call.start_expression=integer_expression(1);call.order={{test::query_column(query,1,"k"),false,false}};
    query.native_blocks[0].windows={call};test::query_outputs(query,{{"n",window_slot(1)}});
    auto negative = query;
    negative.native_blocks[0].windows[0].start_expression = integer_expression(-1);
    const auto negative_plan = build_catalyst_query(connection, negative);
    const auto negative_window = planning_cast<const c::Window>(negative_plan->find([](const auto &node) {
        return bool(planning_cast<const c::Window>(node));
    }));
    check(negative_plan->resolved() && negative_window, "negative RANGE is admitted for native execution");
    const auto negative_alias = planning_cast<const c::Alias>(negative_window->window_expressions()[0]);
    const auto negative_expression = planning_cast<const c::WindowExpression>(negative_alias->child());
    const auto negative_frame = planning_cast<const c::SpecifiedWindowFrame>(negative_expression->window_spec()->frame_specification());
    const auto negative_offset = planning_cast<const c::Literal>(negative_frame->lower());
    check(negative_offset && negative_offset->value().GetValue<int64_t>() == -1 &&
        negative_frame->native_frame_direction(true) == c::NativeFrameDirection::Preceding,
        "negative RANGE retains its original value and PRECEDING direction");
    for(const auto &bad:std::vector<Expression>{real("inf"),
            arithmetic_expression(ExpressionKind::Add,integer_expression(INT64_MAX),integer_expression(1))}) {
        auto changed=query;changed.native_blocks[0].windows[0].start_expression=bad;
        rejects([&]{build_catalyst_query(connection,changed);},"RANGE");
    }
    auto missing=query;missing.native_blocks[0].windows[0].order.clear();
    rejects([&]{build_catalyst_query(connection,missing);},"native RANGE offsets require one order key");
    auto duplicate=query;duplicate.native_blocks[0].windows[0].order.push_back(call.order[0]);
    rejects([&]{build_catalyst_query(connection,duplicate);},"native RANGE offsets require one order key");
    auto incompatible=query;incompatible.native_blocks[0].windows[0].order[0].expression=
        comparison_expression(">",test::query_column(query,1,"k"),integer_expression(0));
    rejects([&]{build_catalyst_query(connection,incompatible);},"qualified ORDER and offset arithmetic");
    check(build_catalyst_query(connection,query)->resolved(),"failed RANGE admission does not poison subsequent native binding");
}
void typed_range_window_lp_ingress(d::Connection &connection) {
    const auto typed=[](int64_t value,LogicalTypeId kind) -> Expression {
        auto result=std::make_shared<BoundExpression>(*integer_expression(value));result->type={kind};return result;
    };
    const auto fixture=[](const Expression &offset,unsigned sides,bool descending) {
        auto query=test::scan_query_fixture("typed_range",TableDefinition({},{{1,"k",{LogicalTypeId::BigInt},true}}));
        NativeQueryWindow call;call.function="count_star";call.type={LogicalTypeId::BigInt};call.frame_unit=NativeWindowFrameUnit::Range;
        call.order={{test::query_column(query,1,"k"),descending,true}};call.start=NativeWindowBoundary::Preceding;call.end=NativeWindowBoundary::Following;
        call.start_expression=sides&1?offset:integer_expression(1);call.end_expression=sides&2?offset:integer_expression(1);
        query.native_blocks[0].windows={call};test::query_outputs(query,{{"n",window_slot(1)}});return query;
    };
    const std::vector<Expression> offsets{
        cast_expression(typed(2,LogicalTypeId::Integer),{LogicalTypeId::BigInt}),
        cast_expression(typed(2,LogicalTypeId::BigInt),{LogicalTypeId::SmallInt}),
        cast_expression(cast_expression(typed(3,LogicalTypeId::SmallInt),{LogicalTypeId::Integer}),{LogicalTypeId::BigInt}),
        cast_expression(cast_expression(typed(INT32_MAX,LogicalTypeId::BigInt),{LogicalTypeId::Integer}),{LogicalTypeId::BigInt}),
        cast_expression(typed(INT64_MAX,LogicalTypeId::BigInt),{LogicalTypeId::BigInt}),
        cast_expression(typed(0,LogicalTypeId::Integer),{LogicalTypeId::SmallInt})};
    for(const auto &offset:offsets)for(unsigned sides:{1u,2u,3u})for(bool descending:{false,true}) {
        const auto query=decode_native_query(encode_native_query(fixture(offset,sides,descending)));
        const auto plan=build_catalyst_query(connection,query);
        const auto window=planning_cast<const c::Window>(planning_cast<const c::Project>(plan)->child());
        const auto expression=planning_cast<const c::WindowExpression>(planning_cast<const c::Alias>(window->window_expressions().at(0))->child());
        const auto spec=expression->window_spec();const auto frame=planning_cast<const c::SpecifiedWindowFrame>(spec->frame_specification());
        auto leaf=offset;while(leaf->kind==ExpressionKind::Cast)leaf=leaf->children[0];
        const auto lower=planning_cast<const c::Literal>(frame->lower()),upper=planning_cast<const c::Literal>(frame->upper());
        check(plan->resolved() && frame->native_range_semantics() && spec->binding_matches_input() && spec->native_binding().value().accepted,
            "safe integer Cast carriers reach a qualified standard RANGE frame");
        check(lower && upper && lower->data_type()==decode_duckdb_type(sides&1?offset->type:LogicalType{LogicalTypeId::BigInt}) &&
            upper->data_type()==decode_duckdb_type(sides&2?offset->type:LogicalType{LogicalTypeId::BigInt}) &&
            lower->value().GetValue<int64_t>()==(sides&1?leaf->integer:1) && upper->value().GetValue<int64_t>()==(sides&2?leaf->integer:1),
            "RANGE keeps actual Cast target types and original offsets");
        check(frame->native_frame_direction(true) == c::NativeFrameDirection::Preceding &&
            frame->native_frame_direction(false) == c::NativeFrameDirection::Following, "typed RANGE retains each explicit direction");
        check(window->order_spec().at(0)->direction().is_ascending()==!descending && plan->missing_input().empty(),
            "integer Cast admission preserves original order direction and input identity");
        check(native_basic_window_frame_supported(*frame,true),"normalized integer RANGE controls retain the existing basic consumer qualification");
    }
    const auto safe_add=cast_expression(arithmetic_expression(ExpressionKind::Add,integer_expression(1),integer_expression(1)),{LogicalTypeId::BigInt});
    const auto safe_plan=build_catalyst_query(connection,fixture(safe_add,3,false));
    const auto safe_window=planning_cast<const c::Window>(planning_cast<const c::Project>(safe_plan)->child());
    const auto safe_call=planning_cast<const c::WindowExpression>(planning_cast<const c::Alias>(safe_window->window_expressions()[0])->child());
    const auto safe_frame=planning_cast<const c::SpecifiedWindowFrame>(safe_call->window_spec()->frame_specification());
    const auto safe_lower=planning_cast<const c::Literal>(safe_frame->lower()),safe_upper=planning_cast<const c::Literal>(safe_frame->upper());
    check(safe_lower && safe_upper && safe_lower->value()==d::Value::BIGINT(2) && safe_upper->value()==d::Value::BIGINT(2),
        "safe arithmetic CAST preserves exact RANGE offsets");
    check(safe_frame->native_frame_direction(true) == c::NativeFrameDirection::Preceding &&
        safe_frame->native_frame_direction(false) == c::NativeFrameDirection::Following, "arithmetic RANGE retains explicit directions");
    check(build_catalyst_query(connection,fixture(cast_expression(typed(-1,LogicalTypeId::Integer),{LogicalTypeId::BigInt}),3,false))->resolved(),
        "a negative typed RANGE cast remains a native execution control");
    for(const auto &offset:std::vector<Expression>{
            cast_expression(typed(INT16_MAX+1,LogicalTypeId::BigInt),{LogicalTypeId::SmallInt}),
            cast_expression(cast_expression(typed(INT16_MAX+1,LogicalTypeId::BigInt),{LogicalTypeId::SmallInt}),{LogicalTypeId::BigInt}),
            cast_expression(arithmetic_expression(ExpressionKind::Add,integer_expression(INT64_MAX),integer_expression(1)),{LogicalTypeId::BigInt})})
        rejects([&]{(void)build_catalyst_query(connection,fixture(offset,3,false));},"RANGE");
    auto incompatible=fixture(offsets[0],3,false);
    incompatible.native_blocks[0].windows[0].order[0].expression=comparison_expression(">",test::query_column(incompatible,1,"k"),integer_expression(0));
    rejects([&]{(void)build_catalyst_query(connection,incompatible);},"qualified ORDER and offset arithmetic");
}
void total_constant_range_lp_ingress(d::Connection &connection) {
    const auto number=[](ExpressionKind kind,LogicalType type,const std::string &text) -> Expression {
        BoundExpression value{kind,type,false};value.name=text;return std::make_shared<const BoundExpression>(value);
    };
    const auto coalesce=[](Expression value,bool null_result) -> Expression {
        BoundExpression result{ExpressionKind::Coalesce,value->type,true};
        result.children={null_expression(value->type),null_result?null_expression(value->type):value};
        return std::make_shared<const BoundExpression>(result);
    };
    struct Profile {Expression value;const char *sql,*magnitude;bool direct_cast=false;};
    const std::vector<Profile> profiles{
        {integer_expression(2),"2::BIGINT","2"},
        {number(ExpressionKind::DoubleLiteral,{LogicalTypeId::Double},"0.5"),"0.5::DOUBLE","0.5"},
        {number(ExpressionKind::DecimalLiteral,{LogicalTypeId::Decimal,8,2},"1.25"),"1.25::DECIMAL(8,2)","1.25"},
        {cast_expression(integer_expression(2),{LogicalTypeId::Double}),"CAST(2::BIGINT AS DOUBLE)","2",true}};
    const TableDefinition source({},{{1,"k",{LogicalTypeId::Integer},true},{2,"v",{LogicalTypeId::BigInt},true}});
    const auto query_for=[&](Expression control,bool upper,bool descending,const std::string &name, bool integer_order = false) {
        auto typed_source = source;
        if (control->type.kind == LogicalTypeId::Double && !integer_order)
            typed_source.schema[0].type = {LogicalTypeId::Double};
        auto query=test::scan_query_fixture("total_range",typed_source);
        NativeQueryWindow call;call.function=name;call.type={name=="avg"?LogicalTypeId::Double:LogicalTypeId::BigInt};
        if(name!="count_star")call.arguments={test::query_column(query,1,"v")};
        if(name=="nth_value")call.arguments.push_back(integer_control(2));
        call.frame_unit=NativeWindowFrameUnit::Range;call.order={{test::query_column(query,1,"k"),descending,true}};
        call.start=NativeWindowBoundary::Preceding;call.end=NativeWindowBoundary::Following;
        call.start_expression=upper?integer_expression(1):control;call.end_expression=upper?control:integer_expression(1);
        query.native_blocks[0].windows={call};auto marker=std::make_shared<BoundExpression>(*window_slot(1));marker->type=call.type;
        test::query_outputs(query,{{"n",marker}});return query;
    };
    const std::string seed="WITH input(id,k,v) AS (VALUES (1,1::INTEGER,10::BIGINT),(2,1,10),(3,2,20),(4,4,40),(5,NULL,NULL)) ";
    for(const auto &profile:profiles)for(bool upper:{false,true})for(bool descending:{false,true})
        for(const auto *name:{"count_star","avg","first_value","last_value","nth_value"})for(bool null_control:{false,true}) {
            if(null_control && std::string(name)!="count_star")continue;
            const auto control=profile.direct_cast?cast_expression(null_control?null_expression({LogicalTypeId::BigInt}):integer_expression(2),{LogicalTypeId::Double}):
                coalesce(profile.value,null_control);
            const auto plan=build_readable_query(connection,decode_native_query(encode_native_query(query_for(control,upper,descending,name))));
            const auto window=planning_cast<const c::Window>(planning_cast<const c::Project>(plan)->child());
            const auto expression=planning_cast<const c::WindowExpression>(planning_cast<const c::Alias>(window->window_expressions()[0])->child());
            const auto spec=expression->window_spec();const auto frame=planning_cast<const c::SpecifiedWindowFrame>(spec->frame_specification());
            const auto lower=planning_cast<const c::Literal>(frame->lower()),higher=planning_cast<const c::Literal>(frame->upper());
            const auto type=decode_duckdb_type(profile.value->type);
            check(plan->resolved() && plan->missing_input().empty() && frame->native_range_semantics() && spec->binding_matches_input() && spec->native_binding()->accepted,
                "native total numeric constants build an authenticated standard RANGE specification");
            check(lower && higher && lower->data_type()==(upper?d::LogicalType::BIGINT:type) &&
                higher->data_type()==(upper?type:d::LogicalType::BIGINT),"RANGE preserves independently typed constant results on each side");
            const auto endpoint=upper?higher:lower;
            const auto expected=null_control?d::Value(type):d::Value(profile.magnitude).DefaultCastAs(type);
            check(d::Value::NotDistinctFrom(endpoint->value(),expected) && (upper?lower:higher)->value()==d::Value::BIGINT(1),
                "frozen RANGE preserves original decimals, fractions and NULL payloads without integer narrowing");
            if (!null_control) check(frame->native_frame_direction(true) == c::NativeFrameDirection::Preceding &&
                frame->native_frame_direction(false) == c::NativeFrameDirection::Following, "constant RANGE retains explicit directions");
            const auto order_type = type == d::LogicalType::DOUBLE ? d::LogicalType::DOUBLE : d::LogicalType::INTEGER;
            check(spec->native_binding()->order_type==order_type && window->order_spec()[0]->data_type()==order_type &&
                window->order_spec()[0]->direction().is_ascending()==!descending,
                "constant freezing preserves original ORDER type and direction");
            check(native_basic_window_frame_supported(*frame,true),
                "downstream frame eligibility includes typed NULL RANGE controls");
            try {
                    validate_native_optimizer_read_plan(connection, plan, c::OptimizerReadPhase::Before);
                } catch (const std::exception &error) {
                    throw std::runtime_error(std::string(name) + ": " + error.what());
                }
            const auto target=type.ToString();
            const auto original=profile.direct_cast?(null_control?"CAST(NULL::BIGINT AS DOUBLE)":std::string(profile.sql)):
                "coalesce(NULL::"+target+","+(null_control?"NULL::"+target:std::string(profile.sql))+")";
            const auto literal=null_control?"NULL::"+target:std::string(profile.sql);
            const auto argument=std::string(name)=="count_star"?"count(*)":std::string(name)+(std::string(name)=="nth_value"?"(v,2)":"(v)");
            const auto order_sql = type == d::LogicalType::DOUBLE ? "k::DOUBLE" : "k";
            const auto prefix=seed+"SELECT id,"+argument+" OVER (ORDER BY "+order_sql+" "+(descending?"DESC":"ASC")+" NULLS FIRST RANGE BETWEEN ";
            const auto sql=[&](const std::string &offset) {
                return prefix+(upper?std::string("1"):offset)+" PRECEDING AND "+(upper?offset:std::string("1"))+" FOLLOWING) FROM input ORDER BY id";
            };
            auto actual=connection.Query(sql(original)),oracle=connection.Query(sql(literal));
            check(!actual->HasError() && !oracle->HasError(),"independent native constant and frozen RANGE SQL bind");
            auto rows=actual->Fetch(),expected_rows=oracle->Fetch();
            check(rows && expected_rows && rows->size()==5 && expected_rows->size()==5,"constant RANGE preserves duplicate and NULL peer rows");
            for(size_t row=0;row<5;++row)check(rows->GetValue(0,row)==expected_rows->GetValue(0,row) && d::Value::NotDistinctFrom(rows->GetValue(1,row),expected_rows->GetValue(1,row)),
                "independent native expression RANGE equals its exact typed frozen controls");
        }
    const auto mixed = query_for(profiles[1].value, false, false, "count_star", true);
    rejects([&] {
        validate_native_optimizer_read_plan(connection, build_readable_query(connection, mixed), c::OptimizerReadPhase::Before);
    }, "native RANGE endpoint coercion would change the actual ORDER peer domain");
    BoundExpression unsafe{ExpressionKind::Scalar,{LogicalTypeId::BigInt},true};unsafe.name="abs";unsafe.children={integer_expression(INT64_MIN)};
    check(build_readable_query(connection,query_for(coalesce(integer_expression(-1),false),false,false,"count_star"))->resolved(),
        "a total negative RANGE expression reaches native execution");
    for(const auto &bad:std::vector<Expression>{
            coalesce(number(ExpressionKind::DoubleLiteral,{LogicalTypeId::Double},"inf"),false),
            coalesce(number(ExpressionKind::DoubleLiteral,{LogicalTypeId::Double},"nan"),false),std::make_shared<const BoundExpression>(unsafe)}) {
        for(bool empty:{false,true}) {
            auto query=query_for(bad,false,false,"count_star");
            if(empty)query.native_blocks[0].filter=comparison_expression("=",integer_expression(0),integer_expression(1));
            rejects([&]{(void)build_catalyst_query(connection,query);},"RANGE");
        }
    }
    auto dynamic=query_for(integer_expression(1),false,false,"count_star");
    dynamic.native_blocks[0].windows[0].start_expression=test::query_column(dynamic,1,"k");
    rejects([&]{(void)build_catalyst_query(connection,dynamic);},"scope");
}
void calendar_range_window_lp_ingress(d::Connection &connection) {
    const auto fixture=[](const CalendarOffset &offset,unsigned sides,LogicalTypeId type,bool descending) {
        auto query=test::scan_query_fixture("calendar_range",TableDefinition({},{{1,"k",{type},true}}));
        NativeQueryWindow call;call.function="count_star";call.type={LogicalTypeId::BigInt};call.frame_unit=NativeWindowFrameUnit::Range;
        call.order={{test::query_column(query,1,"k"),descending,true}};call.start=NativeWindowBoundary::Preceding;call.end=NativeWindowBoundary::Following;
        const CalendarOffset day{0,1,0};call.start_calendar=sides&1?offset:day;call.end_calendar=sides&2?offset:day;
        query.native_blocks[0].windows={call};test::query_outputs(query,{{"n",window_slot(1)}});return query;
    };
    CalendarOffset null;null.operation=1;
    std::vector<std::pair<CalendarOffset,CalendarOffset>> offsets;
    for(const auto &literal:std::vector<CalendarOffset>{{1,0,0},{0,40,0},{0,0,1},{1,2,3},{0,0,0},
            {INT32_MAX,INT32_MAX,INT64_MAX},null})offsets.push_back({literal,literal});
    const auto operation=[](uint32_t kind,std::vector<CalendarOffset> children){CalendarOffset result;result.operation=kind;result.arguments=std::move(children);return result;};
    offsets.push_back({operation(2,{{1,0,0},{0,2,3}}),{1,2,3}});
    offsets.push_back({operation(3,{{2,3,5},{1,1,2}}),{1,2,3}});
    offsets.push_back({operation(4,{{-1,-2,-3}}),{1,2,3}});
    offsets.push_back({operation(2,{{0,1,0},operation(4,{{-1,-1,-3}})}),{1,2,3}});
    offsets.push_back({operation(3,{{INT32_MIN,INT32_MIN,INT64_MIN},{INT32_MIN,INT32_MIN,INT64_MIN}}),{0,0,0}});
    offsets.push_back({operation(2,{null,{1,2,3}}),null});
    for(const auto &entry:offsets)for(unsigned sides:{1u,2u,3u})
        for(const auto type:{LogicalTypeId::Date,LogicalTypeId::Timestamp})for(bool descending:{false,true}) {
        const auto &offset=entry.first,&expected_offset=entry.second;
        const auto query=decode_native_query(encode_native_query(fixture(offset,sides,type,descending)));
        const auto plan=build_catalyst_query(connection,query);
        const auto window=planning_cast<const c::Window>(planning_cast<const c::Project>(plan)->child());
        const auto expression=planning_cast<const c::WindowExpression>(planning_cast<const c::Alias>(window->window_expressions()[0])->child());
        const auto spec=expression->window_spec();const auto frame=planning_cast<const c::SpecifiedWindowFrame>(spec->frame_specification());
        check(plan->resolved() && frame && frame->native_range_semantics() && spec->binding_matches_input() && spec->native_binding()->accepted,
            "calendar RANGE retains a standard frame with qualified original ORDER arithmetic");
        const auto boundary=[&](const c::Expression::Ptr &value,bool selected,bool preceding) {
            const auto literal=planning_cast<const c::Literal>(value);
            check(literal && literal->data_type()==d::LogicalType::INTERVAL,"calendar endpoint retains its native INTERVAL type");
            const auto expected=selected?expected_offset:CalendarOffset{0,1,0};
            check(literal->value().IsNull()==(expected.operation==1),"calendar NULL remains typed rather than zero/current row");
            if(expected.operation==1)return;
            const auto interval=literal->value().GetValue<d::interval_t>();const int sign=preceding?-1:1;
            check(interval.months==sign*expected.months && interval.days==sign*expected.days && interval.micros==sign*expected.micros,
                "native sign preparation preserves separate month/day/microsecond components");
        };
        boundary(frame->lower(),sides&1,true);boundary(frame->upper(),sides&2,false);
        check(spec->order_spec()[0]->data_type()==decode_duckdb_type({type}) &&
            window->order_spec()[0]->direction().is_ascending()==!descending && plan->missing_input().empty(),
            "calendar LP does not eagerly rewrite the actual ORDER domain or identity");
        check(native_basic_window_frame_supported(*frame,true),
            "consumer accepts fixed interval directions and typed NULL interval bounds");
    }
    check(build_readable_query(connection,fixture({-1,0,0},3,LogicalTypeId::Date,false))->resolved(),
        "a fixed negative calendar offset remains a native execution control");
    for(const auto &offset:std::vector<CalendarOffset>{{1,-1,0},{0,1,-1},
            operation(2,{{INT32_MAX,0,0},{1,0,0}}),operation(2,{{0,INT32_MAX,0},{0,1,0}}),
            operation(2,{{0,0,INT64_MAX},{0,0,1}}),operation(3,{{INT32_MIN,0,0},{1,0,0}}),
            operation(4,{{INT32_MIN,0,0}}),operation(4,{{0,INT32_MIN,0}}),operation(4,{{0,0,INT64_MIN}}),
            operation(3,{operation(2,{{INT32_MAX,0,0},{1,0,0}}),{1,0,0}})})
        for(bool empty:{false,true}) {
            auto query=fixture(offset,3,LogicalTypeId::Date,false);
            if(empty)query.native_blocks[0].filter=comparison_expression("=",integer_expression(0),integer_expression(1));
            rejects([&]{(void)build_catalyst_query(connection,query);},"calendar RANGE");
        }
    BoundExpression factor{ExpressionKind::DoubleLiteral,{LogicalTypeId::Double},false};factor.name="2";
    for (const unsigned op:{5u,6u}) for (const char *value:{"2","0"}) {
        factor.name=value;
        auto scale=operation(op,{{1,0,0}});
        scale.factor=std::make_shared<const BoundExpression>(factor);
        const auto query=decode_native_query(encode_native_query(fixture(scale,3,LogicalTypeId::Date,false)));
        const auto plan=admitted_scalar_query(connection,query);
        check(plan->resolved() && plan->missing_input().empty(),"calendar scale remains a bound native frame control");
    }
    rejects([&]{(void)build_catalyst_query(connection,fixture({1,0,0},3,LogicalTypeId::BigInt,false));},"qualified ORDER and offset arithmetic");
    auto mixed=fixture({1,0,0},3,LogicalTypeId::Date,false);
    mixed.native_blocks[0].windows[0].end_calendar.reset();
    mixed.native_blocks[0].windows[0].end_expression=cast_expression(integer_expression(1),{LogicalTypeId::Integer});
    const auto mixed_plan=build_catalyst_query(connection,decode_native_query(encode_native_query(mixed)));
    const auto mixed_window=planning_cast<const c::Window>(planning_cast<const c::Project>(mixed_plan)->child());
    const auto mixed_spec=planning_cast<const c::WindowExpression>(planning_cast<const c::Alias>(mixed_window->window_expressions()[0])->child())->window_spec();
    check(mixed_spec->native_binding()->offset_type==d::LogicalType::INTERVAL &&
        mixed_spec->native_binding()->second_offset_type==d::LogicalType::INTEGER,
        "calendar and integer endpoints retain independent qualified DATE arithmetic domains");
    mixed.native_blocks[0].windows[0].exclusion=NativeWindowExclusion::CurrentRow;
    check(build_catalyst_query(connection,mixed)->resolved(),"frozen calendar RANGE retains CURRENT ROW exclusion");
    // A native-only counterexample for calendar semantics, not LP execution:
    // March 31 minus one month includes Feb 29, unlike minus thirty days.
    const std::string seed="WITH t(k) AS (VALUES (DATE '2024-02-29'),(DATE '2024-03-01'),(DATE '2024-03-31')) ";
    const auto range_count = [&](const char *interval) {
        auto oracle = connection.Query(seed + "SELECT count(*) OVER (ORDER BY k RANGE BETWEEN INTERVAL '" +
            interval + "' PRECEDING AND CURRENT ROW) FROM t ORDER BY k");
        check(!oracle->HasError(), "independent month/day RANGE counterexample binds");
        const auto chunk = oracle->Fetch();
        check(chunk && chunk->size() == 3, "calendar RANGE oracle returns three rows");
        return chunk->GetValue(0, 2).GetValue<int64_t>();
    };
    const auto months = range_count("1 month");
    const auto days = range_count("30 days");
    if (months != 3 || days != 2)
        throw std::runtime_error("March 31 RANGE counts, one month=" + std::to_string(months) +
            ", thirty days=" + std::to_string(days) + "; expected 3 and 2");
}
void null_range_window_lp_ingress(d::Connection &connection) {
    const TableDefinition source({},{{1,"k",{LogicalTypeId::BigInt},true}});
    const auto fixture=[&](const Expression &offset,unsigned sides) {
        auto query=test::scan_query_fixture("null_range",source);
        NativeQueryWindow call;call.function="count_star";call.type={LogicalTypeId::BigInt};call.frame_unit=NativeWindowFrameUnit::Range;
        call.order={{test::query_column(query,1,"k"),false,true}};call.start=NativeWindowBoundary::Preceding;call.end=NativeWindowBoundary::Following;
        call.start_expression=sides&1?offset:integer_expression(1);call.end_expression=sides&2?offset:integer_expression(1);
        query.native_blocks[0].windows={call};test::query_outputs(query,{{"n",window_slot(1)}});return query;
    };
    const std::vector<Expression> nulls{null_expression({LogicalTypeId::BigInt}),null_expression({LogicalTypeId::Double}),
        null_expression({LogicalTypeId::Decimal,9,2}),cast_expression(null_expression({LogicalTypeId::Integer}),{LogicalTypeId::BigInt}),
        cast_expression(null_expression({LogicalTypeId::Varchar}),{LogicalTypeId::Double})};
    for(const auto &offset:nulls)for(unsigned sides:{1u,2u,3u}) {
        const auto query=decode_native_query(encode_native_query(fixture(offset,sides)));
        const auto plan=build_catalyst_query(connection,query);execution::PlanningBorrow<const c::WindowExpression> expression;
        c::LogicalPlan::Attributes input;
        plan->foreach([&](const c::LogicalPlan::Ptr &node) {
            if(const auto window=planning_cast<const c::Window>(node)) {
                expression=planning_cast<const c::WindowExpression>(planning_cast<const c::Alias>(window->window_expressions()[0])->child());
                input=window->child()->output();
            }
        });
        const auto spec=expression->window_spec();const auto frame=planning_cast<const c::SpecifiedWindowFrame>(spec->frame_specification());
        check(plan->resolved() && frame && frame->native_range_semantics() && spec->binding_matches_input() && spec->native_binding()->accepted,
            "NULL RANGE keeps the original arithmetic/type qualification on a standard frame");
        check(spec->order_spec()[0]->data_type()==d::LogicalType::BIGINT,"NULL RANGE does not silently replace or erase the actual ORDER type");
        const auto lower=planning_cast<const c::Literal>(frame->lower()),upper=planning_cast<const c::Literal>(frame->upper());
        check(lower && upper && lower->value().IsNull()==bool(sides&1) && upper->value().IsNull()==bool(sides&2),"NULL RANGE preserves each endpoint independently rather than replacing both by zero");
        if(sides&1)check(lower->data_type()==decode_duckdb_type(offset->type),"NULL lower endpoint retains its cast/result type");
        if(sides&2)check(upper->data_type()==decode_duckdb_type(offset->type),"NULL upper endpoint retains its cast/result type");
        check(native_basic_window_frame_supported(*frame,true),"Task accepts typed NULL RANGE controls");
        const auto compile=[&] {
            return compile_native_basic_window_expression(connection,*expression,c::AttributeSeq(input));
        };
        if(decode_duckdb_type(offset->type)==d::LogicalType::DOUBLE && sides!=3) {
            rejects([&] { (void)compile(); }, "native RANGE endpoint coercion would change the actual ORDER peer domain");
        } else {
            const auto native=compile();
            const auto check_null=[&](const d::unique_ptr<d::Expression> &bound) {
                const auto *literal=dynamic_cast<const d::BoundConstantExpression *>(bound.get());
                check(literal && literal->GetValue().IsNull() &&
                    literal->GetReturnType()==native->OrderBy()[0].expression->GetReturnType(),
                    "native NULL endpoint uses the same final type as its promoted ORDER key");
            };
            if(sides&1)check_null(native->StartExpr());
            if(sides&2)check_null(native->EndExpr());
            if(decode_duckdb_type(offset->type)==d::LogicalType::DOUBLE)
                check(native->OrderBy()[0].expression->GetReturnType()==d::LogicalType::DOUBLE,
                    "NULL-only DOUBLE endpoints preserve DuckDB's peer-domain promotion");
        }
        auto incompatible=query;incompatible.native_blocks[0].windows[0].order[0].expression=
            comparison_expression(">",test::query_column(query,1,"k"),integer_expression(0));
        rejects([&]{build_catalyst_query(connection,incompatible);},"qualified ORDER and offset arithmetic");
    }
    const std::string seed="WITH input(id,k) AS (VALUES (1,9007199254740992::BIGINT),(2,9007199254740993::BIGINT)) ";
    auto typed=connection.Query(seed+"SELECT id,count(*) OVER (ORDER BY k RANGE BETWEEN NULL::DOUBLE PRECEDING AND NULL::DOUBLE FOLLOWING) FROM input ORDER BY id");
    auto promoted=connection.Query(seed+"SELECT id,count(*) OVER (ORDER BY k::DOUBLE RANGE BETWEEN CURRENT ROW AND CURRENT ROW) FROM input ORDER BY id");
    auto original=connection.Query(seed+"SELECT id,count(*) OVER (ORDER BY k RANGE BETWEEN CURRENT ROW AND CURRENT ROW) FROM input ORDER BY id");
    check(!typed->HasError() && !promoted->HasError() && !original->HasError(),"native NULL RANGE peer-promotion oracles bind and execute");
    auto a=typed->Fetch(),b=promoted->Fetch(),c=original->Fetch();check(a && b && c && a->size()==2 && b->size()==2 && c->size()==2,"peer-promotion oracle retains both BIGINT rows");
    for(size_t row=0;row<2;++row)check(a->GetValue(1,row)==b->GetValue(1,row) && a->GetValue(1,row).GetValue<int64_t>()==2 &&
        c->GetValue(1,row).GetValue<int64_t>()==1,"NULL DOUBLE RANGE can promote ORDER and merge peers, so unconditional CURRENT ROW normalization is invalid");
}
void window_scope_lp_ingress(d::Connection &connection) {
    NativeQuery source_free;source_free.native_root=1;source_free.relational=LogicalPlan{};
    NativeQueryBlock block;
    for(const auto &name:{"row_number","rank","dense_rank"}) {
        NativeQueryWindow call;call.function=name;call.type={LogicalTypeId::BigInt};call.frame_unit=NativeWindowFrameUnit::Range;
        block.windows.push_back(call);
    }
    block.projections={{"row",window_slot(1)},{"rank",window_slot(2)},{"dense",window_slot(3)}};
    block.output_schema={{1,"row",{LogicalTypeId::BigInt},true},{2,"rank",{LogicalTypeId::BigInt},true},{3,"dense",{LogicalTypeId::BigInt},true}};
    source_free.native_blocks={block};
    const auto singleton=build_catalyst_query(connection,source_free);
    check(singleton->resolved() && singleton->output().size()==3 && singleton->exists([](const auto &node){return bool(planning_cast<const c::OneRowRelation>(node));}),
        "Window without FROM uses its real one-row logical input");
    size_t singleton_calls=0;
    std::set<c::RankingWindowKind> singleton_kinds;
    singleton->foreach([&](const c::LogicalPlan::Ptr &node) {
        if(const auto window=planning_cast<const c::Window>(node)) {
            for(const auto &named:window->window_expressions()) {
                const auto alias=planning_cast<const c::Alias>(named);
                const auto expression=planning_cast<const c::WindowExpression>(alias->child());
                const auto ranking=planning_cast<const c::RankingWindowFunction>(expression->window_function());
                check(static_cast<bool>(ranking),"source-free Window retains an actual ranking call");
                ++singleton_calls;
                singleton_kinds.insert(ranking->kind());
            }
            check(window->order_spec().size()==1 && window->order_spec()[0]->child()->foldable(),
                "PG unordered ranking uses a constant internal order with all rows peers");
            check(window->order_spec()[0]->native_binding() && window->order_spec()[0]->binding_matches_input(),
                "internal ranking order carries ordinary native type facts");
        }
        check(!planning_cast<const c::Sort>(node),"unordered Window does not invent public output ordering");
    });
    check(singleton_calls==3 && singleton_kinds==std::set<c::RankingWindowKind>{
        c::RankingWindowKind::RowNumber,c::RankingWindowKind::Rank,c::RankingWindowKind::DenseRank},
        "source-free Window preserves all three declared ranking functions");
    auto query=test::scan_query_fixture("computed_window",TableDefinition({},{{7,"k",{LogicalTypeId::BigInt},true}}));

    const auto key=arithmetic_expression(ExpressionKind::Add,test::query_column(query,1,"k"),integer_expression(1));
    NativeQueryWindow ranked;ranked.function="rank";ranked.type={LogicalTypeId::BigInt};ranked.partitions={key,key};ranked.order={{key,true,true}};
    query.native_blocks[0].windows={ranked};test::query_outputs(query,{{"rank",window_slot(1)}});
    const auto computed=build_catalyst_query(connection,query);
    check(computed->resolved() && computed->output().size()==1,"computed Window keys do not leak helper fields");
    size_t windows=0;
    computed->foreach([&](const c::LogicalPlan::Ptr &node) {
        if(const auto window=planning_cast<const c::Window>(node)) {
            ++windows;const auto keys=window->partition_spec();const auto order=window->order_spec();
            const auto projected=planning_cast<const c::Project>(window->child());
            check(projected && projected->output().size()==2 && keys.size()==2 && keys[0]->semantic_equals(*keys[1]) &&
                keys[0]->semantic_equals(*order[0]->child()) && keys[0]->references().subset_of(projected->output_set()),
                "deterministic computed keys share one child Project identity across ordered tuples");
            check(!order[0]->is_ascending() && order[0]->null_ordering().is_nulls_first(),"computed order preserves direction and NULL policy");
        }
    });
    check(windows==1,"one standard Window owns the computed specification");
    auto prefix=source_free;auto &aggregate=prefix.native_blocks[0];aggregate.windows.clear();
    NativeQueryWindow count;count.function="count_star";count.type={LogicalTypeId::BigInt};aggregate.windows={count};
    aggregate.projections={{"n",window_slot(1)}};aggregate.output_schema={{1,"n",{LogicalTypeId::BigInt},true}};
    check(build_catalyst_query(connection,prefix)->resolved(),"unordered ROWS aggregate prefix remains expressible in standard LP");
    aggregate.windows[0].frame_unit=NativeWindowFrameUnit::Range;
    check(build_catalyst_query(connection,prefix)->resolved(),"unordered RANGE aggregate retains its whole-peer-partition semantics");
}
void rtrim_window_key_ingress(d::Connection &owner) {
    auto query = test::scan_query_fixture("window_text", TableDefinition({}, {{7,"k",{LogicalTypeId::Varchar},true}}));
    const auto key = test::query_column(query, 1, "k");
    for (const auto name : {"rank", "dense_rank"}) {
        NativeQueryWindow call;
        call.function = name;
        call.type = {LogicalTypeId::BigInt};
        call.partitions = {key};
        call.order = {{key,true,false}};
        query.native_blocks[0].windows.push_back(std::move(call));
    }
    test::query_outputs(query, {{"k",key},{"r",window_slot(1)},{"d",window_slot(2)}});
    query.dialect = NativeQueryDialect::Spark401RtrimV1;
    d::Connection session(*owner.context->db);
    configure_native_query_dialect(session, query);
    freeze_native_binding_environment(session);
    const auto plan = build_catalyst_query(session, query);
    check(plan->resolved() && plan->output().size() == 3 && plan->output()[0]->data_type() == d::LogicalType::VARCHAR,
        "Window exposed an internal comparison key instead of the original text");
    size_t windows = 0;
    plan->foreach([&](const c::LogicalPlan::Ptr &node) {
        const auto window = planning_cast<const c::Window>(node);
        if (!window) return;
        ++windows;
        const auto project = planning_cast<const c::Project>(window->child());
        check(project && project->output().size() == 2 && window->window_expressions().size() == 2,
            "equal partition and order expressions must share one projected key across ranking functions");
        const auto alias = planning_cast<const c::Alias>(project->project_list()[1]);
        check(bool(alias), "expected a named Window comparison key");
        const auto prepared = planning_cast<const c::CollationKey>(alias->child());
        const auto slot = project->output()[1];
        check(prepared && prepared->binding_matches_input() && slot->data_type() == d::LogicalType::BLOB &&
                prepared->child()->fast_equals(*project->output()[0]) &&
                window->partition_spec().at(0)->fast_equals(*slot) && window->order_spec().at(0)->child()->fast_equals(*slot),
            "Window lost the authenticated binary key or reused the original text slot");
        for (const auto &named : window->window_expressions()) {
            const auto output = planning_cast<const c::Alias>(named);
            check(bool(output), "expected a named ranking expression");
            const auto expression = planning_cast<const c::WindowExpression>(output->child());
            check(bool(expression), "expected a WindowExpression for each ranking output");
            const auto inputs = expression->window_function()->children();
            check(inputs.size() == 1 && inputs[0]->fast_equals(*slot),
                "RankLike internal ORDER must use the prepared Window key");
        }
    });
    check(windows == 1, "matching RTRIM window specifications must be grouped");
}
void partitioned_ranking_window_ingress(d::Connection &connection) {
    const LogicalSchema schema{{7,"k",{LogicalTypeId::BigInt},true},{31,"v",{LogicalTypeId::BigInt},true},
        {53,"payload",{LogicalTypeId::BigInt},true}};
    const TableDefinition fixed({"must_not_open_partitioned_window.parquet"},schema);
    auto query=test::scan_query_fixture("partitioned_window_source",fixed);
    const auto key=test::query_column(query,1,"k"),value=test::query_column(query,1,"v");
    const auto payload=test::query_column(query,1,"payload");
    query.native_blocks[0].filter=comparison_expression(">",payload,integer_expression(0));
    for(const auto &name:{"row_number","rank","dense_rank"}) {
        NativeQueryWindow call;call.function=name;call.type={LogicalTypeId::BigInt};
        call.partitions={key,value};call.order={{payload,false,false}};
        query.native_blocks[0].windows.push_back(std::move(call));
    }
    test::query_outputs(query,{{"__pg_col_1",payload},{"__pg_col_2",window_slot(2)},
        {"__pg_col_3",window_slot(1)},{"__pg_col_4",window_slot(2)},{"__pg_col_5",window_slot(3)}});
    auto access=execution::CurrentAccess::get();
    auto splits=planning_node<SplitCounter>();
    auto split=SplitClosure::make(access,std::make_tuple(splits),
        [](Access &,const SplitCaptures &captures,physical::SourcePartitionDomain)->std::vector<physical::PhysicalSourcePartition> {
            std::get<0>(captures)->increment();throw std::runtime_error("partitioned Window ingress proof must not discover fixed source partitions");
        });
    const auto provider=make_native_fixed_read_builder(access,TableCatalog{{"partitioned_window_source",fixed}},split);
    for(const auto &ordinals:std::vector<std::vector<size_t>>{{0},{1,0},{0,0,1}})
        for(const auto unit:{NativeWindowFrameUnit::Rows,NativeWindowFrameUnit::Range})
            for(bool descending:{false,true})for(bool nulls_first:{false,true}) {
                auto input=query;const std::vector<Expression> columns{key,value,payload};
                for(auto &call:input.native_blocks[0].windows) {
                    call.partitions.clear();for(auto ordinal:ordinals)call.partitions.push_back(columns[ordinal]);
                    call.frame_unit=unit;call.order[0].descending=descending;call.order[0].nulls_first=nulls_first;
                }
                // Source occurrence/column ID, not this display qualifier,
                // identifies the same input field in another owned descriptor.
                auto decorated=std::make_shared<BoundExpression>(*input.native_blocks[0].windows[1].partitions[0]);
                decorated->qualifier="display_only";input.native_blocks[0].windows[1].partitions[0]=decorated;
                const auto plan=build_catalyst_query(connection,input,provider);
                const auto project=planning_cast<const c::Project>(plan);
                const auto window=project?planning_cast<const c::Window>(project->child()):execution::PlanningBorrow<const c::Window>{};
                check(window && planning_cast<const c::Filter>(window->child()) &&
                    window->child()->output().size()==3 && window->output().size()==6 && project->output().size()==5,
                    "partitioned Window adapter must retain hidden partition/order fields and complete common output");
                const auto actual=window->child()->output();
                check(window->partition_spec().size()==ordinals.size(),"partitioned Window lost tuple positions or repetitions");
                for(size_t i=0;i<ordinals.size();++i)
                    check(window->partition_spec()[i]->fast_equals(*actual[ordinals[i]]),
                        "partitioned Window key did not bind its actual child ordinal");
                for(const auto &named:window->window_expressions()) {
                    const auto alias=planning_cast<const c::Alias>(named);
                    const auto expression=planning_cast<const c::WindowExpression>(alias->child());
                    const auto &parts=expression->window_spec()->partition_spec();
                    check(parts.size()==window->partition_spec().size(),"ranking function lost its complete common partition tuple");
                    for(size_t i=0;i<parts.size();++i)check(parts[i]->fast_equals(*window->partition_spec()[i]),
                        "ranking expression partition tuple differs from actual Window");
                    const auto compiled=compile_native_ranking_window_expression(connection,*expression,c::AttributeSeq(actual));
                    check(compiled->Partitions().size()==ordinals.size() && compiled->GetReturnType()==d::LogicalType::BIGINT,
                        "partitioned ranking adapter did not use its existing private native definition/tuple compiler");
                }
                const auto a=planning_cast<const c::Alias>(project->project_list()[1]);
                const auto b=planning_cast<const c::Alias>(project->project_list()[3]);
                const auto ar=planning_cast<const c::AttributeReference>(a->child());
                const auto br=planning_cast<const c::AttributeReference>(b->child());
                check(ar && br && ar->expr_id()==br->expr_id() && a->expr_id()!=b->expr_id() &&
                    ar->expr_id()==window->window_expressions()[1]->expr_id(),
                    "partitioned Window repeated slot or final public Alias identity changed");
                check(window->order_spec()[0]->child()->fast_equals(*actual[2]) &&
                    window->order_spec()[0]->direction().is_ascending()==!descending &&
                    window->order_spec()[0]->null_ordering().is_nulls_first()==nulls_first,
                    "partitioned Window changed actual ORDER identity/direction/NULL policy");
                validate_native_analyzer_read_plan(connection,plan);
        validate_native_optimizer_read_plan(connection,plan,c::OptimizerReadPhase::Before);
                check(plan->resolved() && !plan->analyzed() && !window->analyzed() && splits->value()==0,
                    "partitioned Window typed ingress/Before proof executed source policy or impersonated Analyzer authority");
            }
    const auto reject=[&](const auto &change,const std::string &expected) {
        auto bad=query;change(bad);rejects([&]{build_catalyst_query(connection,bad,provider);},expected);
    };
    // Spark ExtractWindowExpressions keeps stable first-spec order and the
    // original descriptor slots, even for an A/B/A interleaving.
    for(unsigned shape=0;shape<4;++shape) {
        auto grouped=query;auto &different=grouped.native_blocks[0].windows[1];
        if(shape==0)different.partitions.clear();
        if(shape==1)std::reverse(different.partitions.begin(),different.partitions.end());
        if(shape==2)different.partitions.push_back(key);
        if(shape==3)different.order[0].descending=true;
        const auto plan=build_catalyst_query(connection,grouped,provider);
        const auto project=planning_cast<const c::Project>(plan);
        const auto restore=project?planning_cast<const c::Project>(project->child()):execution::PlanningBorrow<const c::Project>{};
        const auto outer=restore?planning_cast<const c::Window>(restore->child()):execution::PlanningBorrow<const c::Window>{};
        const auto inner=outer?planning_cast<const c::Window>(outer->child()):execution::PlanningBorrow<const c::Window>{};
        check(inner && outer->window_expressions().size()==1 && inner->window_expressions().size()==2 &&
            inner->window_expressions()[0]->name()=="__native_window_1" &&
            inner->window_expressions()[1]->name()=="__native_window_3" &&
            outer->window_expressions()[0]->name()=="__native_window_2",
            "different specs must group stably without merging ordered tuples or directions");
        const auto selected=planning_cast<const c::Alias>(project->project_list()[1]);
        const auto repeat=planning_cast<const c::Alias>(project->project_list()[3]);
        const auto selected_ref=planning_cast<const c::AttributeReference>(selected->child());
        const auto repeated_ref=planning_cast<const c::AttributeReference>(repeat->child());
        check(selected_ref && repeated_ref && selected_ref->expr_id()==repeated_ref->expr_id() &&
            selected_ref->expr_id()==outer->window_expressions()[0]->expr_id() && selected->expr_id()!=repeat->expr_id(),
            "grouping changed repeated original slot/public alias identity");
        validate_native_analyzer_read_plan(connection,plan);
        validate_native_optimizer_read_plan(connection,plan,c::OptimizerReadPhase::Before);
    }
    for(const auto &key:std::vector<Expression>{integer_expression(1),comparison_expression("=",integer_expression(1),integer_expression(1))}) {
        auto computed=query;computed.native_blocks[0].windows[0].partitions[0]=key;
        check(build_catalyst_query(connection,computed,provider)->resolved(),"standard Window accepts foldable partition expressions");
    }
    // Owned DTO validation independently authenticates input occurrence, field
    // signature and legal Window-reference scope before Builder runs.
    reject([](auto &bad){auto key=std::make_shared<BoundExpression>(*bad.native_blocks[0].windows[0].partitions[0]);key->relation_id=2;bad.native_blocks[0].windows[0].partitions[0]=key;},"native composition column scope");
    reject([](auto &bad){auto key=std::make_shared<BoundExpression>(*bad.native_blocks[0].windows[0].partitions[0]);key->column_id=999;bad.native_blocks[0].windows[0].partitions[0]=key;},"native composition column signature");
    reject([](auto &bad){auto key=std::make_shared<BoundExpression>(*bad.native_blocks[0].windows[0].partitions[0]);key->name="payload";bad.native_blocks[0].windows[0].partitions[0]=key;},"native composition column signature");
    reject([](auto &bad){bad.native_blocks[0].windows[0].partitions[0]=window_slot(1);},"native window reference scope/signature");
    // Existing global restrictions remain independent of partition support.
    auto ignored_frame=query;ignored_frame.native_blocks[0].windows[0].end=NativeWindowBoundary::UnboundedFollowing;
    check(build_catalyst_query(connection,ignored_frame,provider)->resolved(),"partitioned ranking ignores user frame bounds");
    reject([](auto &bad){bad.native_blocks[0].windows[0].arguments={test::query_column(bad,1,"k")};},"native window argument count");
    auto sliced=query;sliced.native_blocks[0].has_slice=true;sliced.native_blocks[0].limit=2;
    check(build_catalyst_query(connection,sliced,provider)->resolved(),"standard Window retains a separate terminal Limit");
    check(splits->value()==0,"partitioned Window negative contracts called the fixed-input split provider");
}
void quantified_predicate_lp_ingress(d::Connection &connection) {
    const auto slot=[](LogicalType type,uint32_t position) -> Expression {
        BoundExpression value{ExpressionKind::Scalar,type,true};value.name="__lemo_native_subquery_column";value.integer=position;
        return std::make_shared<const BoundExpression>(value);
    };
    const auto make_query=[&](Expression predicate,bool all,bool owner=false,bool empty=false) {
        auto query=test::scan_query_fixture("quantified_source",TableDefinition({},{{1,"p",{LogicalTypeId::Boolean},true},{2,"n",{LogicalTypeId::BigInt},true}}));
        auto rhs=query.native_blocks[0];rhs.parent=2;
        test::query_outputs(query,{{"p",test::query_column(query,1,"p")},{"n",test::query_column(query,1,"n")}});
        rhs.projections=query.native_blocks[0].projections;rhs.output_schema=query.native_blocks[0].output_schema;
        if(empty)rhs.filter=comparison_expression("=",integer_expression(0),integer_expression(1));
        NativeQueryBlock root;if(owner){root.inputs=rhs.inputs;root.joins=rhs.joins;root.join_root=rhs.join_root;}
        root.subqueries={{all?NativeQuerySubqueryKind::All:NativeQuerySubqueryKind::Any,1,predicate}};
        BoundExpression result{ExpressionKind::Scalar,{LogicalTypeId::Boolean},true};result.name="__lemo_native_subquery";result.integer=1;
        root.output_schema={{1,"result",{LogicalTypeId::Boolean},true}};root.projections={{"result",std::make_shared<const BoundExpression>(result)}};
        query.native_root=2;query.native_blocks={rhs,root};
        return decode_native_query(encode_native_query(query));
    };
    const auto in_of=[](const c::LogicalPlan::Ptr &plan,bool all) {
        auto value=planning_cast<const c::Alias>(planning_cast<const c::Project>(plan)->project_list()[0])->child();
        if(all){const auto inverted=planning_cast<const c::Not>(value);check(bool(inverted),"ALL retains its external Not");value=inverted->child();}
        const auto in=planning_cast<const c::InSubquery>(value);check(in && in->binding_matches_input() && in->query()->num_cols()==1,"wrapped test uses authenticated one-column Boolean InSubquery");
        return in;
    };
    // Quantify the exact constructed row predicate as a local finite bag.
    // This validates its 3VL algebra, not execution of the original LP/PP.
    struct Truth {const char *rows;std::vector<int> values;int any,all;};
    for(const auto &truth:std::vector<Truth>{{"SELECT TRUE AS p WHERE FALSE",{},0,1},{"VALUES (NULL::BOOLEAN)",{-1},-1,-1},
            {"VALUES (TRUE),(NULL::BOOLEAN)",{1,-1},1,-1},{"VALUES (FALSE),(NULL::BOOLEAN)",{0,-1},-1,0},
            {"VALUES (TRUE),(FALSE)",{1,0},1,0},{"VALUES (TRUE)",{1},1,1},{"VALUES (FALSE)",{0},0,0}})for(bool all:{false,true}) {
        const auto query=make_query(slot({LogicalTypeId::Boolean},1),all,false,truth.values.empty());
        const auto in=in_of(admitted_scalar_query(connection,query),all);
        const auto projected=planning_cast<const c::Project>(in->query()->plan());
        auto predicate=planning_cast<const c::Alias>(projected->project_list()[0])->child();
        check(bool(planning_cast<const c::Not>(predicate))==all,"ALL negates the row predicate before membership");
        check(in->values().size()==1 && planning_cast<const c::Literal>(in->values()[0])->value().GetValue<bool>(),"wrapped quantifier compares TRUE with the predicate bag");
        const auto rhs_field=projected->child()->output()[0];c::Expression::Children candidates;
        for(const auto value:truth.values) {
            const auto boolean=value<0?d::Value(d::LogicalType::BOOLEAN):d::Value::BOOLEAN(bool(value));
            candidates.push_back(predicate->transform([&](const c::Expression::Ptr &node)->std::optional<c::Expression::Ptr> {
                const auto attribute=planning_cast<const c::AttributeReference>(node);
                if(attribute && attribute->expr_id()==rhs_field->expr_id())return planning_node<c::Literal>(boolean);
                return {};
            }));
        }
        CatalystExpressionCompiler compiler(connection,c::AttributeSeq({}));
        c::Expression::Ptr local=compiler.bind_in(planning_node<c::In>(in->values()[0],candidates));if(all)local=planning_node<c::Not>(local);
        const auto actual=compiler.evaluate_constant(local);const auto expected=all?truth.all:truth.any;
        check(expected<0?actual.IsNull():!actual.IsNull() && actual.GetValue<bool>()==bool(expected),"constructed Boolean membership preserves NULL and empty ANY/ALL identities");
        auto reference=connection.Query(std::string("SELECT TRUE")+(all?"=ALL(":"=ANY(")+truth.rows+")");check(!reference->HasError(),"independent quantified truth oracle binds");
        const auto chunk=reference->Fetch();const auto oracle=chunk->GetValue(0,0);
        check(actual.IsNull()==oracle.IsNull() && (actual.IsNull() || actual.GetValue<bool>()==oracle.GetValue<bool>()),"Boolean LP algebra matches independent DuckDB ANY/ALL");
    }
    for(bool all:{false,true}) {
        auto shape=make_query(slot({LogicalTypeId::Boolean},1),all,true);
        const auto owner=bind_column(1,shape.native_blocks[1].inputs[0].alias,shape.native_blocks[1].inputs[0].schema,"n");
        BoundExpression add{ExpressionKind::Add,{LogicalTypeId::BigInt},true};add.children={slot({LogicalTypeId::BigInt},2),integer_expression(1)};
        const auto comparison=comparison_expression("<",owner,std::make_shared<const BoundExpression>(add));
        BoundExpression test{all?ExpressionKind::Or:ExpressionKind::And,{LogicalTypeId::Boolean},true};test.children={comparison,slot({LogicalTypeId::Boolean},1)};
        shape.native_blocks[1].subqueries[0].test=std::make_shared<const BoundExpression>(test);
        const auto plan=admitted_scalar_query(connection,decode_native_query(encode_native_query(shape)));const auto in=in_of(plan,all);
        const auto projected=planning_cast<const c::Project>(in->query()->plan());const auto predicate=planning_cast<const c::Alias>(projected->project_list()[0])->child();
        const auto owner_field=planning_cast<const c::Project>(plan)->child()->output()[1];
        check(in->query()->outer_attrs().size()==1 && in->query()->outer_attrs()[0]->references().contains(*owner_field),"Boolean RHS Project captures its real owner field by ExprId");
        check(predicate->exists([&](const c::Expression::Ptr &node){const auto outer=planning_cast<const c::OuterReference>(node);return outer && outer->to_attribute()->expr_id()==owner_field->expr_id();}),"owner field is an OuterReference, never a local RHS attribute");
        const auto validation_plan = post_optimizer_validation_projection(plan);
        rejects([&] { validate_native_optimizer_read_plan(connection, validation_plan, c::OptimizerReadPhase::After); },
            "subquery");
        // Non-ordered/repeated RHS slots are a full Boolean test, not a guessed
        // tuple mapping. Original RHS width is independent of Boolean width.
        shape.native_blocks[1].subqueries[0].test=comparison_expression(all?"<>":"=",integer_expression(7),std::make_shared<const BoundExpression>(add));
        check(in_of(admitted_scalar_query(connection,shape),all)->query()->num_cols()==1,"computed RHS expression survives in the Boolean predicate projection");
        shape.native_blocks[1].subqueries[0].test=comparison_expression("<",integer_expression(7),slot({LogicalTypeId::BigInt},2));
        // Two-column RHS selects the bridge's Boolean wrapper even for one comparison.
        check(in_of(admitted_scalar_query(connection,shape),all)->query()->num_cols()==1,"wrapped ordered comparison may use a subset of the actual RHS outputs");
    }
    auto direct=make_query(slot({LogicalTypeId::Boolean},1),false);
    direct.native_blocks[0].projections.erase(direct.native_blocks[0].projections.begin());direct.native_blocks[0].output_schema={{1,"n",{LogicalTypeId::BigInt},true}};
    direct.native_blocks[1].subqueries[0].test=comparison_expression("<",integer_expression(7),slot({LogicalTypeId::BigInt},1));
    check(bool(planning_cast<const c::WithCTE>(build_catalyst_query(connection,direct))),
        "uncorrelated ordered quantifier constructs its shared standard summary");
    const auto admitted = planning_cast<const c::WithCTE>(admitted_scalar_query(connection, direct));
    check(admitted && admitted->resolved() && !admitted->cte_defs().empty(),
        "analysis and pre-optimizer admission retain the resolved shared quantifier summary");
    auto bad=make_query(slot({LogicalTypeId::Boolean},1),false);
    bad.native_blocks[1].subqueries[0].test=slot({LogicalTypeId::Boolean},3);
    rejects([&]{(void)build_readable_query(connection,bad);},"native quantified column signature");
}
void ordered_quantified_lp_ingress(d::Connection &connection) {
    const auto make_query=[](const std::string &operation,bool all,Expression left) {
        auto query=test::scan_query_fixture("ordered_quantified",TableDefinition({},{{1,"n",{LogicalTypeId::BigInt},true}}));
        auto rhs=query.native_blocks[0];rhs.parent=2;
        BoundExpression slot{ExpressionKind::Scalar,{LogicalTypeId::BigInt},true};
        slot.name="__lemo_native_subquery_column";slot.integer=1;
        NativeQueryBlock root;root.subqueries={{all?NativeQuerySubqueryKind::All:NativeQuerySubqueryKind::Any,1,
            comparison_expression(operation,left,std::make_shared<const BoundExpression>(slot))}};
        BoundExpression result{ExpressionKind::Scalar,{LogicalTypeId::Boolean},true};result.name="__lemo_native_subquery";result.integer=1;
        root.output_schema={{1,"result",{LogicalTypeId::Boolean},true}};root.projections={{"result",std::make_shared<const BoundExpression>(result)}};
        query.native_root=2;query.native_blocks={rhs,root};
        return decode_native_query(encode_native_query(query));
    };
    for(const auto &operation:std::vector<std::string>{"<","<=",">",">="})for(bool all:{false,true}) {
        auto query=make_query(operation,all,integer_expression(2));
        const auto plan=build_catalyst_query(connection,query);
        const auto with=planning_cast<const c::WithCTE>(plan);
        check(with && with->resolved() && with->cte_defs().size()==1 && with->cte_defs()[0]->materialized(),
            "one quantifier owns one mandatory lexical RHS summary");
        const auto definition=with->cte_defs()[0];
        const auto aggregate=planning_cast<const c::Aggregate>(definition->child());
        check(aggregate && aggregate->grouping_expressions().empty() && aggregate->aggregate_expressions().size()==3,
            "standard global summary retains extremum and both native counts");
        const bool minimum=all?(operation=="<" || operation=="<="):(operation==">" || operation==">=");
        check(aggregate->output()[0]->name()==(minimum?"min":"max") && aggregate->output()[1]->name()=="count_star" &&
            aggregate->output()[2]->name()=="count","ALL negates the ordered operator before choosing its extremum");
        auto value=planning_cast<const c::Alias>(planning_cast<const c::Project>(with->plan())->project_list()[0])->child();
        if(all)value=planning_cast<const c::Not>(value)->child();
        const auto branches=planning_cast<const c::CaseWhen>(value);
        check(branches && branches->branches().size()==5 && planning_cast<const c::IsNull>(branches->branches()[0].first) &&
            planning_cast<const c::EqualTo>(branches->branches()[1].first) && planning_cast<const c::IsNull>(branches->branches()[2].first),
            "native empty/count checks precede the original owner operand");
        std::unordered_set<c::ExprId,c::ExprIdHash> slots;
        value->foreach([&](const c::Expression::Ptr &expression) {
            if(const auto scalar=planning_cast<const c::ScalarSubquery>(expression)) {
                check(scalar->outer_attrs().empty(),"summary readers must remain uncorrelated");
                const auto project=planning_cast<const c::Project>(scalar->plan());
                const auto reference=planning_cast<const c::CTERelationRef>(project->child());
                check(reference && reference->cte_id()==definition->id(),"all scalar readers refer to this occurrence's one definition");
                slots.insert(project->output()[0]->expr_id());
            }
        });
        check(slots.size()==3 && with->output().size()==1,"three summary slots remain private to the quantified expression");
        auto access=execution::CurrentAccess::get();
        check(c::NodeFactory<c::InlineCTE>::make(access,true)->apply(plan)->fast_equals(*plan),
            "mandatory fence prevents duplicating the RHS through scalar readers");
        // Evaluate the constructed CASE after substituting independently
        // computed aggregate results. This does not execute its LP/PP/CTE.
        for(const auto &rows:std::vector<std::string>{"SELECT NULL::BIGINT AS n WHERE FALSE","VALUES (NULL::BIGINT)",
                "VALUES (1::BIGINT),(NULL::BIGINT),(4::BIGINT)","VALUES (1::BIGINT),(4::BIGINT)"}) {
            auto summary=connection.Query("SELECT "+std::string(minimum?"min":"max")+"(n),count(*),count(n) FROM ("+rows+") r(n)");
            check(!summary->HasError(),"independent native summary oracle binds");auto chunk=summary->Fetch();
            auto formula=planning_cast<const c::Alias>(planning_cast<const c::Project>(with->plan())->project_list()[0])->child();
            formula=formula->transform([&](const c::Expression::Ptr &expression)->std::optional<c::Expression::Ptr> {
                const auto scalar=planning_cast<const c::ScalarSubquery>(expression);if(!scalar)return {};
                const auto project=planning_cast<const c::Project>(scalar->plan());
                const auto field=planning_cast<const c::Alias>(project->project_list()[0])->child();
                const auto name=planning_cast<const c::Attribute>(field)->name();
                const size_t position=name=="count_star"?1:name=="count"?2:0;
                return planning_node<c::Literal>(chunk->GetValue(position,0));
            });
            const auto actual=CatalystExpressionCompiler(connection,c::AttributeSeq({})).evaluate_constant(formula);
            auto oracle=connection.Query("SELECT 2 "+operation+(all?" ALL(":" ANY(")+rows+")");
            check(!oracle->HasError(),"independent original quantified oracle binds");const auto expected=oracle->Fetch()->GetValue(0,0);
            check(actual.IsNull()==expected.IsNull() && (actual.IsNull() || actual.GetValue<bool>()==expected.GetValue<bool>()),
                "standard CASE preserves native ordered ANY/ALL empty and NULL identities");
        }
        auto repeated=query;repeated.native_blocks[1].projections.push_back({"second",repeated.native_blocks[1].projections[0].expression});
        repeated.native_blocks[1].output_schema.push_back({2,"second",{LogicalTypeId::Boolean},true});
        const auto independent=planning_cast<const c::WithCTE>(build_catalyst_query(connection,repeated));
        check(independent->cte_defs().size()==2 && independent->cte_defs()[0]->id()!=independent->cte_defs()[1]->id(),
            "different expression occurrences never share an RHS definition");
    }
    auto mixed=make_query("<",false,integer_expression(2));
    mixed.relational->relations[0].definition.schema[0].type={LogicalTypeId::Double};
    auto &mixed_rhs=mixed.native_blocks[0];mixed_rhs.inputs[0].schema[0].type={LogicalTypeId::Double};
    mixed_rhs.output_schema[0].type={LogicalTypeId::Double};
    mixed_rhs.projections[0].expression=bind_column(1,"s",mixed_rhs.inputs[0].schema,"n");
    auto mixed_test=std::make_shared<BoundExpression>(*mixed.native_blocks[1].subqueries[0].test);
    auto mixed_slot=std::make_shared<BoundExpression>(*mixed_test->children[1]);mixed_slot->type={LogicalTypeId::Double};
    mixed_test->children[1]=mixed_slot;mixed.native_blocks[1].subqueries[0].test=mixed_test;
    const auto mixed_plan=planning_cast<const c::WithCTE>(build_catalyst_query(connection,decode_native_query(encode_native_query(mixed))));
    const auto mixed_case=planning_cast<const c::CaseWhen>(planning_cast<const c::Alias>(
        planning_cast<const c::Project>(mixed_plan->plan())->project_list()[0])->child());
    const auto null_guard=planning_cast<const c::IsNull>(mixed_case->branches()[2].first);
    const auto mixed_compare=planning_cast<const c::BinaryComparison>(mixed_case->branches()[3].first);
    check(planning_cast<const c::Cast>(null_guard->child()) && null_guard->child()->data_type()==d::LogicalType::DOUBLE &&
        null_guard->child()->fast_equals(*mixed_compare->left()),
        "left NULL guard retains the native ANY comparison Cast before testing NULL");
    BoundExpression failing_value{ExpressionKind::Scalar,{LogicalTypeId::BigInt},true};
    failing_value.name="abs";failing_value.children={integer_expression(INT64_MIN)};
    const Expression failing=std::make_shared<const BoundExpression>(failing_value);
    for(bool all:{false,true})for(const auto &left:std::vector<Expression>{null_expression({LogicalTypeId::BigInt}),failing}) {
        const auto with=planning_cast<const c::WithCTE>(build_catalyst_query(connection,make_query("<",all,left)));
        auto formula=planning_cast<const c::Alias>(planning_cast<const c::Project>(with->plan())->project_list()[0])->child();
        formula=formula->transform([&](const c::Expression::Ptr &expression)->std::optional<c::Expression::Ptr> {
            const auto scalar=planning_cast<const c::ScalarSubquery>(expression);if(!scalar)return {};
            const auto project=planning_cast<const c::Project>(scalar->plan());
            const auto field=planning_cast<const c::Attribute>(planning_cast<const c::Alias>(project->project_list()[0])->child());
            return planning_node<c::Literal>(field->name()=="count" || field->name()=="count_star"?
                d::Value::BIGINT(0):d::Value(d::LogicalType::BIGINT));
        });
        const auto actual=CatalystExpressionCompiler(connection,c::AttributeSeq({})).evaluate_constant(formula);
        check(!actual.IsNull() && actual.GetValue<bool>()==all,"empty ANY/ALL bypasses NULL and fallible owner operands");
    }
    auto correlated=make_query("<",false,integer_expression(2));
    auto &root=correlated.native_blocks[1];root.inputs=correlated.native_blocks[0].inputs;
    root.joins=correlated.native_blocks[0].joins;root.join_root=correlated.native_blocks[0].join_root;
    auto field=test::query_column(correlated,1,"n");
    BoundExpression outer{ExpressionKind::Scalar,{LogicalTypeId::BigInt},true};outer.name="__lemo_native_outer_ref";outer.integer=1;outer.children={field};
    BoundExpression null_row{ExpressionKind::IsNull,{LogicalTypeId::Boolean},false};null_row.children={field};
    BoundExpression keep{ExpressionKind::Or,{LogicalTypeId::Boolean},true};
    keep.children={comparison_expression("=",field,std::make_shared<const BoundExpression>(outer)),std::make_shared<const BoundExpression>(null_row)};
    correlated.native_blocks[0].filter=std::make_shared<const BoundExpression>(keep);
    for(const auto &operation:std::vector<std::string>{"<","<=",">",">="})for(bool all:{false,true})for(bool computed:{false,true})for(bool mixed:{false,true}) {
        auto query=correlated;query.native_blocks[1].subqueries[0].kind=all?NativeQuerySubqueryKind::All:NativeQuerySubqueryKind::Any;
        auto test=std::make_shared<BoundExpression>(*query.native_blocks[1].subqueries[0].test);test->name=operation;test->children[0]=field;
        if(computed) {
            BoundExpression total{ExpressionKind::Coalesce,{LogicalTypeId::BigInt},false};total.children={field,integer_expression(2)};
            test->children[0]=std::make_shared<const BoundExpression>(total);
        }
        if(mixed)test->children[0]=cast_expression(test->children[0],{LogicalTypeId::Double});
        query.native_blocks[1].subqueries[0].test=test;
        const auto plan=admitted_scalar_query(connection,decode_native_query(encode_native_query(query)));
        const auto owner=planning_cast<const c::Project>(plan)->child()->output()[0];
        auto expression=planning_cast<const c::Alias>(planning_cast<const c::Project>(plan)->project_list()[0])->child();
        if(all)expression=planning_cast<const c::Not>(expression)->child();
        const auto in=planning_cast<const c::InSubquery>(expression);
        check(in && in->binding_matches_input() && in->query()->outer_attrs().size()==2,
            "correlated ordered quantifier retains both row-predicate and RHS-filter capture occurrences");
        for(const auto &capture:in->query()->outer_attrs())
            check(capture->references().size()==1 && capture->references().contains(*owner),
                "both capture occurrences retain the same real owner identity without deduplicating ListQuery parameters");
        const auto project=planning_cast<const c::Project>(in->query()->plan());
        const auto predicate=planning_cast<const c::Alias>(project->project_list()[0])->child();
        auto comparison=predicate;if(all)comparison=planning_cast<const c::Not>(comparison)->child();
        const auto binary=planning_cast<const c::BinaryComparison>(comparison);
        check(bool(binary),"correlated ordered predicate remains a standard comparison");
        const auto lhs_cast=planning_cast<const c::Cast>(binary->left());
        check(bool(lhs_cast)==mixed && bool(planning_cast<const c::Cast>(binary->right()))==mixed &&
            bool(planning_cast<const c::Coalesce>(lhs_cast?lhs_cast->child():binary->left()))==computed,
            "correlated ordered comparison retains its scalar and native mixed-type conversion");
        check(!plan->exists([](const c::LogicalPlan::Ptr &node){return bool(planning_cast<const c::WithCTE>(node));}),
            "correlated RHS never acquires the uncorrelated materialized summary");
        c::Expression::Ptr filter;
        project->child()->foreach([&](const c::LogicalPlan::Ptr &node){if(const auto f=planning_cast<const c::Filter>(node))filter=f->condition();});
        check(bool(filter),"original correlated RHS filter remains in the ListQuery");
        struct Bag {const char *sql;std::vector<std::optional<int64_t>> values;};
        for(const auto &bag:std::vector<Bag>{{"SELECT NULL::BIGINT WHERE FALSE",{}},{"VALUES (NULL::BIGINT)",{std::nullopt}},
                {"VALUES (1::BIGINT),(2::BIGINT),(2::BIGINT),(3::BIGINT),(NULL::BIGINT)",{1,2,2,3,std::nullopt}}})
            for(const auto &owner_value:std::vector<std::optional<int64_t>>{std::nullopt,2,4}) {
                c::Expression::Children candidates;
                for(const auto &row:bag.values) {
                    const auto replace=[&](const c::Expression::Ptr &node)->std::optional<c::Expression::Ptr> {
                        if(const auto capture=planning_cast<const c::OuterReference>(node);capture && capture->expr_id()==owner->expr_id())
                            return planning_node<c::Literal>(owner_value?d::Value::BIGINT(*owner_value):d::Value(d::LogicalType::BIGINT));
                        if(const auto attribute=planning_cast<const c::AttributeReference>(node);attribute && attribute->expr_id()!=owner->expr_id())
                            return planning_node<c::Literal>(row?d::Value::BIGINT(*row):d::Value(d::LogicalType::BIGINT));
                        return {};
                    };
                    const auto kept=CatalystExpressionCompiler(connection,c::AttributeSeq({})).evaluate_constant(filter->transform(replace));
                    if(!kept.IsNull() && kept.GetValue<bool>())candidates.push_back(predicate->transform(replace));
                }
                CatalystExpressionCompiler compiler(connection,c::AttributeSeq({}));
                c::Expression::Ptr formula=compiler.bind_in(planning_node<c::In>(in->values()[0],candidates));
                if(all)formula=planning_node<c::Not>(formula);
                const auto actual=compiler.evaluate_constant(formula);const auto value=owner_value?std::to_string(*owner_value):"NULL::BIGINT";
                auto lhs=computed?"coalesce("+value+",2::BIGINT)":value;
                if(mixed)lhs="CAST("+lhs+" AS DOUBLE)";
                auto oracle=connection.Query("SELECT "+lhs+" "+operation+(all?" ALL(":" ANY(")+"SELECT n FROM ("+bag.sql+") r(n) WHERE n="+value+" OR n IS NULL)");
                check(!oracle->HasError(),"independent correlated ordered-quantifier oracle binds");const auto expected=oracle->Fetch()->GetValue(0,0);
                check(actual.IsNull()==expected.IsNull() && (actual.IsNull() || actual.GetValue<bool>()==expected.GetValue<bool>()),
                    "constructed correlated filter and Boolean quantification retain owner NULL, duplicates and empty bag identities");
            }
        const auto validation_plan = post_optimizer_validation_projection(plan);
        rejects([&] { validate_native_optimizer_read_plan(connection, validation_plan, c::OptimizerReadPhase::After); },
            "subquery");
    }
    auto fallible=correlated;auto unsafe=std::make_shared<BoundExpression>(*fallible.native_blocks[1].subqueries[0].test);
    unsafe->children[0]=failing;fallible.native_blocks[1].subqueries[0].test=unsafe;
    rejects([&]{(void)build_catalyst_query(connection,fallible);},"direct quantified comparison requires");
    rejects([&]{(void)build_catalyst_query(connection,make_query("<>",false,failing));},"direct quantified comparison requires");
}
void total_leaf_quantified_lp_ingress(d::Connection &connection) {
    const auto text=[](const std::string &value) -> Expression {
        BoundExpression node{ExpressionKind::TextLiteral,{LogicalTypeId::Varchar},false};node.name=value;
        return std::make_shared<const BoundExpression>(std::move(node));
    };
    const auto make_query=[](bool all,Expression left,bool owner=false,bool rhs_double=false) {
        auto query=test::scan_query_fixture("total_leaf_quantified",TableDefinition({},{{1,"n",{LogicalTypeId::BigInt},true}}));
        auto rhs=query.native_blocks[0];rhs.parent=2;
        if(rhs_double) {
            rhs.projections[0].expression=cast_expression(rhs.projections[0].expression,{LogicalTypeId::Double});
            rhs.output_schema[0].type={LogicalTypeId::Double};
        }
        BoundExpression slot{ExpressionKind::Scalar,rhs_double?LogicalType{LogicalTypeId::Double}:LogicalType{LogicalTypeId::BigInt},true};slot.name="__lemo_native_subquery_column";slot.integer=1;
        NativeQueryBlock root;
        if(owner){root.inputs=rhs.inputs;root.joins=rhs.joins;root.join_root=rhs.join_root;}
        const auto comparison = std::make_shared<const BoundExpression>(BoundExpression{
            ExpressionKind::Compare, {LogicalTypeId::Boolean}, true, 0, 0, {}, all ? "=" : "<>", 0,
            {left, std::make_shared<const BoundExpression>(slot)}});
        root.subqueries={{all?NativeQuerySubqueryKind::All:NativeQuerySubqueryKind::Any,1,comparison}};
        BoundExpression result{ExpressionKind::Scalar,{LogicalTypeId::Boolean},true};result.name="__lemo_native_subquery";result.integer=1;
        root.output_schema={{1,"result",{LogicalTypeId::Boolean},true}};root.projections={{"result",std::make_shared<const BoundExpression>(result)}};
        query.native_root=2;query.native_blocks={rhs,root};
        return decode_native_query(encode_native_query(query));
    };
    struct Bag { const char *sql;std::vector<std::optional<int64_t>> values;int any,all; };
    const std::vector<Bag> bags{
        {"SELECT NULL::BIGINT WHERE FALSE",{},0,1},{"VALUES (NULL::BIGINT)",{std::nullopt},-1,-1},
        {"VALUES (2::BIGINT)",{2},0,1},{"VALUES (3::BIGINT)",{3},1,0},
        {"VALUES (2::BIGINT),(NULL::BIGINT)",{2,std::nullopt},-1,-1},
        {"VALUES (3::BIGINT),(NULL::BIGINT)",{3,std::nullopt},1,0},
        {"VALUES (2::BIGINT),(3::BIGINT),(2::BIGINT)",{2,3,2},1,0}};
    for(bool all:{false,true})for(bool null_left:{false,true})for(bool owner:{false,true})for(bool computed:{false,true})for(int mixed:{0,1,2}) {
        auto query=make_query(all,null_left?null_expression({LogicalTypeId::BigInt}):integer_expression(2),owner,mixed==2);
        if (owner) {
            auto test = std::make_shared<BoundExpression>(*query.native_blocks[1].subqueries[0].test);
            test->children[0] = bind_column(1, query.native_blocks[1].inputs[0].alias,
                query.native_blocks[1].inputs[0].schema, "n");
            query.native_blocks[1].subqueries[0].test = std::move(test);
        }
        if(computed) {
            auto test=std::make_shared<BoundExpression>(*query.native_blocks[1].subqueries[0].test);
            BoundExpression total{ExpressionKind::Coalesce,{LogicalTypeId::BigInt},false};total.children={test->children[0],integer_expression(2)};
            test->children[0]=std::make_shared<const BoundExpression>(total);query.native_blocks[1].subqueries[0].test=test;
        }
        if(mixed==1) {
            auto test=std::make_shared<BoundExpression>(*query.native_blocks[1].subqueries[0].test);
            test->children[0]=cast_expression(test->children[0],{LogicalTypeId::Double});
            query.native_blocks[1].subqueries[0].test=test;
        }
        const auto plan=admitted_scalar_query(connection,query);
        auto value=planning_cast<const c::Alias>(planning_cast<const c::Project>(plan)->project_list()[0])->child();
        if(all){const auto inverted=planning_cast<const c::Not>(value);check(bool(inverted),"direct ALL keeps the external negation");value=inverted->child();}
        const auto in=planning_cast<const c::InSubquery>(value);
        check(in && in->binding_matches_input() && in->query()->num_cols()==1,"total direct quantifier uses authenticated Boolean membership");
        const auto projected=planning_cast<const c::Project>(in->query()->plan());
        const auto predicate=planning_cast<const c::Alias>(projected->project_list()[0])->child();
        // Both <> ANY and = ALL quantify NOT(EqualTo); ALL adds an outer NOT.
        const auto not_equal=planning_cast<const c::Not>(predicate);check(bool(not_equal),"direct quantifier retains its row negation");
        const auto equal=planning_cast<const c::EqualTo>(not_equal->child());
        check(bool(equal),"direct Boolean projection keeps standard equality");
        const auto comparison_type=mixed?d::LogicalType::DOUBLE:d::LogicalType::BIGINT;
        check(equal->left()->data_type()==comparison_type && equal->right()->data_type()==comparison_type,
            "direct mixed comparison preserves native ANY common type on both operands");
        check(bool(planning_cast<const c::Cast>(equal->left()))==bool(mixed) &&
            bool(planning_cast<const c::Cast>(equal->right()))==(mixed==1),
            "native comparison casts occur on the required lexical side");
        check(in->query()->outer_attrs().size()==size_t(owner),"only an actual owner field becomes a capture");
        if(owner) {
            const auto field=planning_cast<const c::Project>(plan)->child()->output()[0];
            check(equal->left()->exists([&](const c::Expression::Ptr &node) {
                const auto capture=planning_cast<const c::OuterReference>(node);
                return capture && capture->to_attribute()->expr_id()==field->expr_id();
            }),"direct owner scalar retains its lexical captured ExprId");
        }
        if(computed) {
            const auto left_cast=planning_cast<const c::Cast>(equal->left());
            const auto coalesce=planning_cast<const c::Coalesce>(left_cast?left_cast->child():equal->left());
            check(coalesce && coalesce->children().size()==2,"native-proven total computation remains inside the standard row predicate");
            auto original=coalesce->transform([](const c::Expression::Ptr &node)->std::optional<c::Expression::Ptr> {
                if(const auto capture=planning_cast<const c::OuterReference>(node))return capture->to_attribute();
                return {};
            });
            const auto fields=planning_cast<const c::Project>(plan)->child()->output();
            const auto native=CatalystExpressionCompiler(connection,c::AttributeSeq(fields)).compile(original);
            const auto proof=native_expression_properties(*native);
            check(proof.consistent && !proof.volatile_expression && !proof.can_throw,
                "accepted computed quantifier LHS has actual total deterministic native proof");
        }
        for(const auto &operand:c::Expression::Children{equal->left(),equal->right()}) {
            if(!planning_cast<const c::Cast>(operand))continue;
            const auto original=operand->transform([](const c::Expression::Ptr &node)->std::optional<c::Expression::Ptr> {
                if(const auto capture=planning_cast<const c::OuterReference>(node))return capture->to_attribute();
                return {};
            });
            auto fields=planning_cast<const c::Project>(plan)->child()->output();
            const auto rhs_fields=projected->child()->output();fields.insert(fields.end(),rhs_fields.begin(),rhs_fields.end());
            const auto native=CatalystExpressionCompiler(connection,c::AttributeSeq(fields)).compile(original);
            const auto proof=native_expression_properties(*native);
            check(proof.consistent && !proof.volatile_expression && !proof.can_throw,
                "each accepted original or inserted comparison cast has actual native total proof");
        }
        const auto rhs=projected->child()->output()[0];
        for(const auto &bag:bags) {
            c::Expression::Children candidates;
            for(const auto &row:bag.values)candidates.push_back(predicate->transform([&](const c::Expression::Ptr &node)->std::optional<c::Expression::Ptr> {
                if(owner && planning_cast<const c::OuterReference>(node))
                    return planning_node<c::Literal>(null_left?d::Value(d::LogicalType::BIGINT):d::Value::BIGINT(2));
                const auto field=planning_cast<const c::AttributeReference>(node);
                if(field && field->expr_id()==rhs->expr_id())return planning_node<c::Literal>(
                    row?(mixed==2?d::Value::DOUBLE(double(*row)):d::Value::BIGINT(*row)):d::Value(rhs->data_type()));
                return {};
            }));
            CatalystExpressionCompiler compiler(connection,c::AttributeSeq({}));
            c::Expression::Ptr formula=compiler.bind_in(planning_node<c::In>(in->values()[0],candidates));
            if(all)formula=planning_node<c::Not>(formula);
            const auto actual=compiler.evaluate_constant(formula);
            const auto expected=null_left && !computed && !bag.values.empty()?-1:(all?bag.all:bag.any);
            check(expected<0?actual.IsNull():!actual.IsNull() && actual.GetValue<bool>()==bool(expected),
                "direct formula retains independent NULL, duplicate and empty-bag truth values");
            const auto original=std::string(null_left?"NULL::BIGINT":"2::BIGINT");
            auto lhs=computed?"coalesce("+original+",2::BIGINT)":original;
            if(mixed==1)lhs="CAST("+lhs+" AS DOUBLE)";
            const auto rhs_sql=mixed==2?"SELECT CAST(n AS DOUBLE) FROM ("+std::string(bag.sql)+") r(n)":std::string(bag.sql);
            auto oracle=connection.Query("SELECT "+lhs+(all?" = ALL(":" <> ANY(")+rhs_sql+")");
            check(!oracle->HasError(),"independent native direct quantifier oracle binds");const auto reference=oracle->Fetch()->GetValue(0,0);
            check(actual.IsNull()==reference.IsNull() && (actual.IsNull() || actual.GetValue<bool>()==reference.GetValue<bool>()),
                "constructed Boolean formula matches original native quantified comparison");
        }
        if (owner) {
            const auto validation_plan = post_optimizer_validation_projection(plan);
            rejects([&] { validate_native_optimizer_read_plan(connection, validation_plan, c::OptimizerReadPhase::After); },
                "unlowered correlated/existence subquery");
        }
    }
    // Native ANY chooses DOUBLE here: the BIGINT value rounds at 2^53.
    // A total conversion need not be injective; preserve DuckDB's actual
    // comparison domain rather than comparing the original integers.
    for(bool all:{false,true}) {
        auto query=make_query(all,integer_expression(INT64_C(9007199254740993)),false,true);
        const auto plan=admitted_scalar_query(connection,query);
        auto expression=planning_cast<const c::Alias>(planning_cast<const c::Project>(plan)->project_list()[0])->child();
        if(all)expression=planning_cast<const c::Not>(expression)->child();
        const auto in=planning_cast<const c::InSubquery>(expression);
        const auto project=planning_cast<const c::Project>(in->query()->plan());
        const auto row=planning_cast<const c::Alias>(project->project_list()[0])->child()->transform(
            [&](const c::Expression::Ptr &node)->std::optional<c::Expression::Ptr> {
                const auto field=planning_cast<const c::AttributeReference>(node);
                if(field && field->expr_id()==project->child()->output()[0]->expr_id())
                    return planning_node<c::Literal>(d::Value::DOUBLE(9007199254740992.0));
                return {};
            });
        CatalystExpressionCompiler compiler(connection,c::AttributeSeq({}));
        c::Expression::Ptr formula=compiler.bind_in(planning_node<c::In>(in->values()[0],c::Expression::Children{row}));
        if(all)formula=planning_node<c::Not>(formula);
        const auto actual=compiler.evaluate_constant(formula);
        auto oracle=connection.Query(std::string("SELECT 9007199254740993::BIGINT")+
            (all?" = ALL(":" <> ANY(")+"SELECT 9007199254740992::DOUBLE)");
        check(!oracle->HasError(),"independent precision-boundary quantifier binds");
        const auto expected=oracle->Fetch()->GetValue(0,0);
        check(!actual.IsNull() && actual.GetValue<bool>()==all && !expected.IsNull() && expected.GetValue<bool>()==all,
            "mixed quantifier preserves native rounding at the DOUBLE integer precision boundary");
        auto decimal=make_query(all,integer_expression(2));
        auto &rhs=decimal.native_blocks[0];
        rhs.projections[0].expression=cast_expression(rhs.projections[0].expression,{LogicalTypeId::Decimal,38,37});
        rhs.output_schema[0].type={LogicalTypeId::Decimal,38,37};
        auto test=std::make_shared<BoundExpression>(*decimal.native_blocks[1].subqueries[0].test);
        auto slot=std::make_shared<BoundExpression>(*test->children[1]);slot->type={LogicalTypeId::Decimal,38,37};
        test->children[1]=slot;decimal.native_blocks[1].subqueries[0].test=test;
        rejects([&]{(void)build_catalyst_query(connection,decimal);},"direct quantified comparison requires");
    }
    for(bool all:{false,true}) {
        BoundExpression failing{ExpressionKind::Scalar,{LogicalTypeId::BigInt},true};failing.name="abs";failing.children={integer_expression(INT64_MIN)};
        for(const auto &left:std::vector<Expression>{std::make_shared<const BoundExpression>(failing),
                text("bad"),cast_expression(text("bad"),{LogicalTypeId::BigInt})})
            rejects([&]{(void)build_catalyst_query(connection,make_query(all,left));},"direct quantified comparison requires");
    }
}
void pg_quantified_binding(d::Connection &owner) {
    d::Connection connection(*owner.context->db);
    NativeQuery query;
    query.dialect = NativeQueryDialect::Postgres174V1;
    query.relational = LogicalPlan{};
    query.native_root = 2;
    configure_native_query_dialect(connection, query);
    using E = ExpressionKind;
    using T = LogicalTypeId;
    const auto build = [&](Expression left, Expression right, const std::string &op, bool all) {
        NativeQueryBlock rhs, root;
        rhs.parent = 2;
        rhs.projections = {{"v", right}};
        rhs.output_schema = {{1, "v", right->type, right->nullable}};
        BoundExpression slot{E::Scalar, right->type, true};
        slot.name = "__lemo_native_subquery_column";
        slot.integer = 1;
        BoundExpression test{E::Compare, {T::Boolean}, true};
        test.name = op;
        test.children = {left, std::make_shared<const BoundExpression>(slot)};
        root.subqueries = {{all ? NativeQuerySubqueryKind::All : NativeQuerySubqueryKind::Any,
                            1, std::make_shared<const BoundExpression>(test)}};
        slot.name = "__lemo_native_subquery";
        slot.type = {T::Boolean};
        root.projections = {{"result", std::make_shared<const BoundExpression>(slot)}};
        root.output_schema = {{1, "result", {T::Boolean}, true}};
        query.native_blocks = {rhs, root};
        return build_catalyst_query(connection, decode_native_query(encode_native_query(query)));
    };
    const auto verify = [&](Expression left, const std::string &lhs, Expression right, const std::string &rhs,
                            const std::string &op, bool all) {
        const auto sql = lhs + " " + op + (all ? " ALL (SELECT " : " ANY (SELECT ") + rhs + ")";
        SCOPED_TRACE(sql);
        // Read the comparison target before DuckDB lowers ANY to a join or extremum.
        d::LogicalType expected;
        connection.context->RunFunctionInTransaction([&] {
            auto parsed = d::Parser(*connection.context).ParseExpressionList(sql);
            auto binder = d::Binder::CreateBinder(*connection.context);
            d::ExpressionBinder scalar(*binder, *connection.context);
            const auto bound = scalar.Bind(parsed.at(0));
            const auto &any = all ? *bound->Cast<d::BoundOperatorExpression>().GetChildren().at(0) : *bound;
            expected = any.Cast<d::BoundSubqueryExpression>().GetChildTargets().at(0);
        });
        const auto plan = build(left, right, op, all);
        const auto summary = planning_cast<const c::WithCTE>(plan);
        ASSERT_EQ(bool(summary), op == "<");
        const auto project = planning_cast<const c::Project>(summary ? summary->plan() : plan);
        ASSERT_TRUE(project && project->project_list().size() == 1);
        auto value = planning_cast<const c::Alias>(project->project_list()[0])->child();
        if (all) value = planning_cast<const c::Not>(value)->child();
        if (summary) {
            const auto branches = planning_cast<const c::CaseWhen>(value);
            ASSERT_TRUE(branches && branches->branches().size() == 5);
            value = branches->branches()[3].first;
        } else {
            const auto in = planning_cast<const c::InSubquery>(value);
            ASSERT_TRUE(in && in->binding_matches_input());
            if (op == (all ? "<>" : "=")) {
                EXPECT_EQ(in->values()[0]->data_type().ToString(), expected.ToString());
                EXPECT_EQ(in->query()->child_outputs()[0]->data_type().ToString(), expected.ToString());
                return;
            }
            const auto projection = planning_cast<const c::Project>(in->query()->plan());
            const auto row = planning_cast<const c::Alias>(projection->project_list()[0])->child();
            value = planning_cast<const c::Not>(row)->child();
        }
        const auto comparison = planning_cast<const c::BinaryComparison>(value);
        ASSERT_TRUE(comparison && comparison->binding_matches_input());
        if (!summary) {
            const auto literal = planning_cast<const c::Literal>(comparison->left());
            ASSERT_TRUE(literal && !literal->value().IsNull());
            EXPECT_EQ(literal->value().GetValue<int64_t>(), left->integer);
        }
        EXPECT_EQ(comparison->left()->data_type().ToString(), expected.ToString());
        EXPECT_EQ(comparison->right()->data_type().ToString(), expected.ToString());
    };
    const auto small = cast_expression(integer_expression(8), {T::SmallInt});
    const auto text = std::make_shared<const BoundExpression>(BoundExpression{
        E::TextLiteral, {T::Varchar}, false, 0, 0, {}, "7"});
    rejects([&] { build(cast_expression(integer_control(7), {T::Varchar}), small, "=", false); },
            "no native common comparison type");
    // Parsing a string can throw and must not be moved below a possibly empty RHS.
    rejects([&] { build(text, small, "<>", false); }, "direct quantified comparison requires");
    BoundExpression sum{E::Add, {T::Integer}, false};
    sum.children = {integer_control(3), integer_control(4)};
    verify(std::make_shared<const BoundExpression>(sum), "(3+4)", small, "8::SMALLINT", "=", false);
    verify(integer_control(40000), "40000", small, "8::SMALLINT", "=", false);
    verify(integer_control(40000), "40000", small, "8::SMALLINT", "<>", false);
    verify(integer_expression(7), "7::BIGINT", small, "8::SMALLINT", "=", false);
    verify(cast_expression(integer_expression(7), {T::Integer}), "7::INTEGER", small, "8::SMALLINT", "=", false);
    verify(integer_control(7), "7", decimal_expression("8.25"), "8.25", "=", false);
    for (bool all : {false, true}) {
        verify(integer_control(7), "7", small, "8::SMALLINT", all ? "<>" : "=", all);
        verify(integer_control(7), "7", small, "8::SMALLINT", "<", all);
        verify(integer_control(7), "7", small, "8::SMALLINT", all ? "=" : "<>", all);
    }
    verify(text, "'7'", small, "8::SMALLINT", "=", false);
}

void duckdb_subquery_comparison_coercion(d::Connection &connection) {
    const auto text=[](const std::string &value) -> Expression {
        BoundExpression node{ExpressionKind::TextLiteral,{LogicalTypeId::Varchar},false};node.name=value;
        return std::make_shared<const BoundExpression>(std::move(node));
    };
    const auto slot=[](const std::string &name,const LogicalType &type,uint32_t index) -> Expression {
        BoundExpression node{ExpressionKind::Scalar,type,true};node.name=name;node.integer=index;
        return std::make_shared<const BoundExpression>(std::move(node));
    };
    const auto make_query=[&](const std::vector<Expression> &left,const std::vector<Expression> &right,
            bool negate,bool empty=false) {
        auto query=test::scan_query_fixture("unused_in_source",TableDefinition({},{{1,"dummy",{LogicalTypeId::BigInt},true}}));
        query.relational->relations.clear();
        NativeQueryBlock rhs;rhs.parent=2;
        for(size_t i=0;i<right.size();++i) {
            const auto name="r"+std::to_string(i+1);
            rhs.projections.push_back({name,right[i]});rhs.output_schema.push_back({uint32_t(i+1),name,right[i]->type,right[i]->nullable});
        }
        if(empty)rhs.filter=comparison_expression("=",integer_expression(0),integer_expression(1));
        NativeQueryBlock root;
        std::vector<Expression> comparisons;
        for (size_t i = 0; i < left.size(); ++i) {
            auto rhs_column = slot("__lemo_native_subquery_column", right[i]->type, uint32_t(i + 1));
            comparisons.push_back(std::make_shared<const BoundExpression>(BoundExpression{
                ExpressionKind::Compare, {LogicalTypeId::Boolean}, left[i]->nullable || rhs_column->nullable,
                0, 0, {}, negate ? "<>" : "=", 0, {left[i], rhs_column}}));
        }
        Expression test=comparisons.at(0);
        if(comparisons.size()>1) {
            BoundExpression row{negate?ExpressionKind::Or:ExpressionKind::And,{LogicalTypeId::Boolean},true};row.children=comparisons;
            test=std::make_shared<const BoundExpression>(std::move(row));
        }
        root.subqueries={{negate?NativeQuerySubqueryKind::All:NativeQuerySubqueryKind::Any,1,test}};
        root.projections={{"result",slot("__lemo_native_subquery",{LogicalTypeId::Boolean},1)}};
        root.output_schema={{1,"result",{LogicalTypeId::Boolean},true}};
        query.native_blocks={rhs,root};query.native_root=2;return query;
    };
    const auto in_expression=[](const c::LogicalPlan::Ptr &plan,bool negate) {
        const auto project=planning_cast<const c::Project>(plan);
        auto value=planning_cast<const c::Alias>(project->project_list()[0])->child();
        if(negate) {
            const auto inverted=planning_cast<const c::Not>(value);check(bool(inverted),"NOT IN retains its standard Not wrapper");
            value=inverted->child();
        }
        const auto in=planning_cast<const c::InSubquery>(value);
        check(in && in->resolved() && in->binding_matches_input(),"typed IN retains a qualified standard InSubquery");
        return in;
    };
    struct Operand { Expression expression; std::string sql; };
    struct Pair { Operand left,right; d::LogicalType target; };
    const std::vector<Pair> pairs{
        {{cast_expression(integer_expression(7),{LogicalTypeId::Integer}),"7::INTEGER"},{integer_expression(7),"7::BIGINT"},d::LogicalType::BIGINT},
        {{cast_expression(integer_expression(7),{LogicalTypeId::SmallInt}),"7::SMALLINT"},{integer_expression(8),"8::BIGINT"},d::LogicalType::BIGINT},
        {{cast_expression(text("7.25"),{LogicalTypeId::Decimal,12,2}),"7.25::DECIMAL(12,2)"},
            {cast_expression(text("7.2501"),{LogicalTypeId::Decimal,14,4}),"7.2501::DECIMAL(14,4)"},d::LogicalType::DECIMAL(14,4)},
        {{cast_expression(text("2020-01-01"),{LogicalTypeId::Date}),"'2020-01-01'::DATE"},
            {cast_expression(text("2020-01-01 12:00:00"),{LogicalTypeId::Timestamp}),"'2020-01-01 12:00:00'::TIMESTAMP"},d::LogicalType::TIMESTAMP},
        {{cast_expression(integer_expression(7),{LogicalTypeId::Float}),"7::FLOAT"},
            {cast_expression(integer_expression(7),{LogicalTypeId::Double}),"7::DOUBLE"},d::LogicalType::DOUBLE},
        {{null_expression({LogicalTypeId::Integer}),"NULL::INTEGER"},{integer_expression(7),"7::BIGINT"},d::LogicalType::BIGINT},
        {{integer_expression(7),"7::BIGINT"},{null_expression({LogicalTypeId::Integer}),"NULL::INTEGER"},d::LogicalType::BIGINT}
    };
    CatalystExpressionCompiler compiler(connection,c::AttributeSeq({}));
    for(const auto &pair:pairs)for(bool negate:{false,true})for(bool empty:{false,true}) {
        const auto query=make_query({pair.left.expression},{pair.right.expression},negate,empty);
        const auto plan=build_catalyst_query(connection,query);const auto in=in_expression(plan,negate);
        check(in->values()[0]->data_type().EqualsIncludingCollation(pair.target) &&
            in->query()->child_outputs()[0]->data_type().EqualsIncludingCollation(pair.target),
            "both IN operands use the native ANY common type");
        const auto projected=planning_cast<const c::Project>(in->query()->plan());
        const auto original=planning_cast<const c::Project>(projected->child());
        const auto output=original->output()[0];
        auto rhs=planning_cast<const c::Alias>(projected->project_list()[0])->child();
        const auto original_value=planning_cast<const c::Alias>(original->project_list()[0])->child();
        rhs=rhs->transform([&](const c::Expression::Ptr &node)->std::optional<c::Expression::Ptr> {
            const auto attribute=planning_cast<const c::AttributeReference>(node);
            if(attribute && attribute->expr_id()==output->expr_id())return original_value;
            return {};
        });
        // Check the exact constructed casts and scalar 3VL independently of
        // any PP subquery implementation. The real query plan is left intact.
        c::Expression::Children candidates;if(!empty)candidates.push_back(rhs);
        c::Expression::Ptr local=compiler.bind_in(planning_node<c::In>(in->values()[0],candidates));
        if(negate)local=planning_node<c::Not>(local);
        const auto actual=compiler.evaluate_constant(local);
        const auto sql="SELECT "+pair.left.sql+(negate?" NOT IN (SELECT ":" IN (SELECT ")+pair.right.sql+
            (empty?" WHERE FALSE)":")");
        auto reference=connection.Query(sql);check(!reference->HasError(),"independent typed DuckDB IN reference must bind");
        const auto chunk=reference->Fetch();check(chunk && chunk->size()==1,"typed IN reference returns one scalar row");
        const auto expected=chunk->GetValue(0,0);
        check(actual.type()==d::LogicalType::BOOLEAN && actual.IsNull()==expected.IsNull() &&
            (actual.IsNull() || actual.GetValue<bool>()==expected.GetValue<bool>()),
            "constructed IN casts preserve typed TRUE/FALSE/NULL and empty-set NOT IN semantics");
        check(projected->output()[0]->expr_id()!=original->output()[0]->expr_id(),
            "aligned RHS has its own output occurrence instead of replacing the inner field identity");
    }
    for(bool negate:{false,true}) {
        auto tuple=make_query({cast_expression(integer_expression(7),{LogicalTypeId::Integer}),
                cast_expression(text("7.25"),{LogicalTypeId::Decimal,12,2})},
            {integer_expression(7),cast_expression(text("7.2501"),{LogicalTypeId::Decimal,14,4})},negate);
        const auto in=in_expression(build_catalyst_query(connection,tuple),negate);
        check(in->values().size()==2 && in->query()->num_cols()==2 && in->values()[0]->data_type()==d::LogicalType::BIGINT &&
            in->values()[1]->data_type()==d::LogicalType::DECIMAL(14,4),"tuple IN coerces each ordered column independently");
        auto bad=std::make_shared<BoundExpression>(*tuple.native_blocks[1].subqueries[0].test);
        auto comparison=std::make_shared<BoundExpression>(*bad->children[0]);
        comparison->children[1]=slot("__lemo_native_subquery_column",{LogicalTypeId::BigInt},2);bad->children[0]=comparison;
        tuple.native_blocks[1].subqueries[0].test=bad;
        rejects([&]{build_catalyst_query(connection,tuple);},"native quantified column signature");
        for(unsigned profile=0;profile<3;++profile) {
            auto wide=make_query({integer_expression(7)},{integer_expression(7)},negate);
            const auto sum=slot("__lemo_native_aggregate",{LogicalTypeId::Decimal,38,0},1);
            if(profile!=1) {
                auto &rhs=wide.native_blocks[0];rhs.aggregation=true;
                rhs.aggregates={{"sum",{LogicalTypeId::Decimal,38,0},{integer_expression(7)},false,{}}};
                rhs.projections[0].expression=sum;rhs.output_schema[0].type=sum->type;
            }
            if(profile!=0) {
                auto &root=wide.native_blocks[1];root.aggregation=true;
                root.aggregates={{"sum",{LogicalTypeId::Decimal,38,0},{integer_expression(7)},false,{}}};
            }
            auto comparison=std::make_shared<BoundExpression>(*wide.native_blocks[1].subqueries[0].test);
            if(profile!=0)comparison->children[0]=sum;
            if(profile!=1)comparison->children[1]=slot("__lemo_native_subquery_column",sum->type,1);
            wide.native_blocks[1].subqueries[0].test=comparison;
            const auto bound=in_expression(build_catalyst_query(connection,wide),negate);
            check(bound->values()[0]->data_type()==d::LogicalType::HUGEINT &&
                bound->query()->child_outputs()[0]->data_type()==d::LogicalType::HUGEINT,
                "IN consumes actual native aggregate slots before the public NUMERIC bridge on either side");
        }
    }
    auto rejected=make_query({text("7")},{integer_expression(7)},false);
    auto reference=connection.Query("SELECT v IN (SELECT 7::BIGINT) FROM (VALUES ('7'::VARCHAR)) AS t(v)");
    check(reference->HasError(),"native IN subquery must reject typed VARCHAR/BIGINT even though scalar string comparison can bind");
    rejects([&]{build_catalyst_query(connection,rejected);},"no native common comparison type");
    check(in_expression(build_catalyst_query(connection,make_query({integer_expression(7)},
        {cast_expression(integer_expression(7),{LogicalTypeId::Integer})},false)),false)->resolved(),
        "native type rejection leaves subsequent IN construction usable");
}
void expression_subquery_ingress(d::Connection &connection) {
    const LogicalSchema schema{{1,"key",{LogicalTypeId::BigInt},true}};
    for(auto kind:{NativeQuerySubqueryKind::Scalar,NativeQuerySubqueryKind::Exists,
            NativeQuerySubqueryKind::Any,NativeQuerySubqueryKind::All}) {
        auto query=test::scan_query_fixture("subquery_source",TableDefinition({},schema));

        const auto key=test::query_column(query,1,"key");
        auto outer=std::make_shared<BoundExpression>();outer->kind=ExpressionKind::Scalar;
        outer->type=key->type;outer->nullable=true;outer->name="__lemo_native_outer_ref";
        outer->integer=1;outer->children={key};
        auto correlation=std::make_shared<BoundExpression>();correlation->kind=ExpressionKind::Compare;
        correlation->name="=";correlation->type={LogicalTypeId::Boolean};correlation->nullable=true;
        correlation->children={key,outer};
        auto root=query.native_blocks.front();query.native_blocks.front().parent=2;
        query.native_blocks.front().filter=correlation;
        query.native_blocks.push_back(std::move(root));query.native_root=2;
        NativeQuerySubquery descriptor;descriptor.kind=kind;descriptor.query=1;
        if(kind==NativeQuerySubqueryKind::Any || kind==NativeQuerySubqueryKind::All) {
            auto output=std::make_shared<BoundExpression>();output->kind=ExpressionKind::Scalar;
            output->type=key->type;output->nullable=true;output->name="__lemo_native_subquery_column";output->integer=1;
            auto test=std::make_shared<BoundExpression>();test->kind=ExpressionKind::Compare;
            test->type={LogicalTypeId::Boolean};test->nullable=true;
            test->name=kind==NativeQuerySubqueryKind::All?"<>":"=";test->children={key,output};
            descriptor.test=test;
        }
        query.native_blocks.back().subqueries={descriptor};
        auto marker=std::make_shared<BoundExpression>();marker->kind=ExpressionKind::Scalar;
        marker->type=kind==NativeQuerySubqueryKind::Scalar?key->type:LogicalType{LogicalTypeId::Boolean};
        marker->nullable=kind!=NativeQuerySubqueryKind::Exists;marker->name="__lemo_native_subquery";marker->integer=1;
        auto &owner = query.native_blocks.back();
        owner.projections = {{"result", marker}};
        owner.output_schema = {{1, "result", marker->type, marker->nullable}};
        const auto project = planning_cast<const c::Project>(build_readable_query(connection, query));
        check(bool(project), "expression subquery exposes its actual Project");
        auto expression=planning_cast<const c::Alias>(project->project_list()[0])->child();
        if(kind==NativeQuerySubqueryKind::All)expression=planning_cast<const c::Not>(expression)->child();
        c::PlanningBorrow<const c::SubqueryExpression<c::LogicalPlan>> sub;
        if(const auto in=planning_cast<const c::InSubquery>(expression)) {
            check(in->binding_matches_input() && in->values().size()==1,"quantified input keeps its native analyzed binding");
            sub=in->query();
        } else sub=planning_cast<const c::SubqueryExpression<c::LogicalPlan>>(expression);
        check(sub && !sub->outer_attrs().empty(),"expression subquery records its lexical outer attributes");
        bool matched=false;
        sub->plan()->foreach([&](const c::LogicalPlan::Ptr &plan) {
            for(const auto &value:plan->expressions())value->foreach([&](const c::Expression::Ptr &node) {
                if(const auto ref=planning_cast<const c::OuterReference>(node))
                    matched |= ref->expr_id()==project->child()->output()[0]->expr_id();
            });
        });
        check(matched,"outer reference is the actual parent occurrence rather than a same-name inner field");
        validate_native_optimizer_read_plan(connection,project,c::OptimizerReadPhase::Before);
        validate_native_analyzer_read_plan(connection,project);
        rejects([&]{validate_native_optimizer_read_plan(connection,with_admitted_scan_fixture(project),c::OptimizerReadPhase::After);},
            "unlowered correlated");
    }
}
void lateral_lp_ingress(d::Connection &connection) {
    auto access=execution::CurrentAccess::get();
    for(bool left:{false,true}) {
        const auto query=test::lateral_query_fixture(left);const auto plan=admitted_scalar_query(connection,query);
        const auto project=planning_cast<const c::Project>(plan);
        const auto join=project?planning_cast<const c::LateralJoin>(project->child()):execution::PlanningBorrow<const c::LateralJoin>{};
        check(join && join->resolved() && join->right()->outer_attrs().size()==1 &&
            join->output()[1]->nullable()==left,"standard LateralJoin retains capture and LEFT null extension");
        const auto right_alias=planning_cast<const c::SubqueryAlias>(join->right()->plan());
        const auto rhs=right_alias?planning_cast<const c::Project>(right_alias->child()):execution::PlanningBorrow<const c::Project>{};
        const auto outer=rhs?planning_cast<const c::OuterReference>(planning_cast<const c::Alias>(rhs->project_list()[0])->child()):execution::PlanningBorrow<const c::OuterReference>{};
        check(outer && outer->expr_id()==join->left()->output()[0]->expr_id() &&
            join->right()->outer_attrs()[0]->references().contains(*join->left()->output()[0]),
            "LATERAL captures the actual left occurrence instead of rebinding by name");
        check(join->with_new_children({join->left()})->fast_equals(*join),"standard LateralJoin copies retain its right plan and captures");
        rejects([&]{validate_native_optimizer_read_plan(connection,plan,c::OptimizerReadPhase::After);},"unlowered LateralJoin");
        const auto forged=c::NodeFactory<c::LateralJoin>::make(access,join->left(),
            c::NodeFactory<c::LateralSubquery>::make(access,join->right()->plan()),join->join_type(),join->condition());
        rejects([&]{validate_native_analyzer_read_plan(connection,forged);},"capture metadata differs");
    }
    auto ordinary=test::lateral_query_fixture();ordinary.native_blocks[1].inputs[1].lateral=false;
    rejects([&]{build_readable_query(connection,ordinary);},"LATERAL reference escapes its legal left prefix");
    auto uncorrelated=test::lateral_query_fixture();uncorrelated.native_blocks[0].projections[0].expression=integer_expression(7);
    const auto independent=admitted_scalar_query(connection,uncorrelated);
    const auto independent_join=planning_cast<const c::LateralJoin>(planning_cast<const c::Project>(independent)->child());
    check(independent_join && independent_join->right()->outer_attrs().empty(),"explicit uncorrelated LATERAL has no invented capture");
    for(auto kind:{NativeJoinKind::Right,NativeJoinKind::Full}) {
        auto query=uncorrelated;query.native_blocks[1].joins.back().kind=kind;
        for(size_t i=0;i<query.native_blocks[1].projections.size();++i) {
            auto column=std::make_shared<BoundExpression>(*query.native_blocks[1].projections[i].expression);
            column->nullable=true;query.native_blocks[1].projections[i].expression=column;
            query.native_blocks[1].output_schema[i].nullable=true;
        }
        const auto plan=admitted_scalar_query(connection,query);
        check(bool(planning_cast<const c::Join>(planning_cast<const c::Project>(plan)->child())),
            "uncorrelated RIGHT/FULL lateral input retains an ordinary legal Join");
    }
    auto zero=test::lateral_query_fixture();const auto captured=zero.native_blocks[0].projections[0].expression;
    zero.native_blocks[0].projections.clear();zero.native_blocks[0].output_schema.clear();
    zero.native_blocks[0].filter=comparison_expression(">",captured,integer_expression(0));
    zero.native_blocks[1].inputs[1].schema.clear();zero.native_blocks[1].projections.resize(1);zero.native_blocks[1].output_schema.resize(1);
    const auto zero_plan=admitted_scalar_query(connection,zero);
    const auto zero_join=planning_cast<const c::LateralJoin>(planning_cast<const c::Project>(zero_plan)->child());
    check(zero_join && zero_join->right()->plan()->output().empty() && zero_join->right()->outer_attrs().size()==1,
        "zero-column lateral RHS retains its row-selection dependency without synthetic public fields");
    auto filtered=test::lateral_query_fixture();auto &body=filtered.native_blocks[0];
    const auto outer=body.projections[0].expression;
    body.inputs={filtered.native_blocks[1].inputs[0]};body.joins={{1,0,0,NativeJoinKind::Inner,{}}};body.join_root=1;
    const auto local=bind_column(1,body.inputs[0].alias,body.inputs[0].schema,"k");
    body.projections[0].expression=local;
    body.filter=comparison_expression("=",local,outer);
    check(admitted_scalar_query(connection,filtered)->resolved(),"lateral RHS retains its own complete filtered relation scope");

    auto composite=test::lateral_query_fixture();auto &root=composite.native_blocks[1];
    auto third=root.inputs[0];third.alias="third";root.inputs.push_back(third);
    const auto truth=root.joins.back().condition;
    root.joins={{1,0,0,NativeJoinKind::Inner,{}},{2,0,0,NativeJoinKind::Inner,{}},{3,0,0,NativeJoinKind::Inner,{}},
        {0,2,3,NativeJoinKind::Inner,truth},{0,1,4,NativeJoinKind::Inner,truth}};root.join_root=5;
    const auto composite_plan=admitted_scalar_query(connection,composite);
    const auto combined=planning_cast<const c::LateralJoin>(planning_cast<const c::Project>(composite_plan)->child());
    check(combined && planning_cast<const c::Join>(combined->right()->plan()) && combined->right()->outer_attrs().size()==1,
        "a lateral RHS may be a composite Join subtree without losing its external capture");
    auto future=composite;auto forward=std::make_shared<BoundExpression>(*future.native_blocks[0].projections[0].expression);
    forward->children={bind_column(3,"third",third.schema,"k")};future.native_blocks[0].projections[0].expression=forward;
    // Change the tree so occurrence three is after the lateral input.
    future.native_blocks[1].joins[3]={0,1,2,NativeJoinKind::Inner,truth};future.native_blocks[1].joins[4]={0,4,3,NativeJoinKind::Inner,truth};
    rejects([&]{build_readable_query(connection,future);},"legal left prefix");
    auto nested=composite;auto &owner=nested.native_blocks[1];
    owner.inputs[1]=third;owner.inputs[1].alias="second";owner.inputs[2]=root.inputs[1];
    auto capture=std::make_shared<BoundExpression>(*outer);
    capture->children={bind_column(2,"second",third.schema,"k")};
    BoundExpression add{ExpressionKind::Add,{LogicalTypeId::BigInt},false};add.children={outer,capture};
    nested.native_blocks[0].projections[0].expression=std::make_shared<const BoundExpression>(add);
    owner.projections[1].expression=bind_column(3,"r",owner.inputs[2].schema,"copy");
    const auto nested_plan = [&] {
        try { return admitted_scalar_query(connection, nested); }
        catch (const std::exception &error) { throw std::runtime_error(std::string("nested scalar: ") + error.what()); }
    }();
    const auto parent=planning_cast<const c::LateralJoin>(planning_cast<const c::Project>(nested_plan)->child());
    const auto child=parent?planning_cast<const c::LateralJoin>(parent->right()->plan()):execution::PlanningBorrow<const c::LateralJoin>{};
    check(parent && child && parent->right()->outer_attrs().size()==1 && child->right()->outer_attrs().size()==2 &&
        child->missing_input().empty(),
        "nested lateral boundaries distinguish external fields from values produced inside the RHS");
}
void lateral_values_lp_ingress(d::Connection &connection) {
    for(bool left:{false,true}) {
        auto query=test::lateral_values_query_fixture(left);
        query=decode_native_query(encode_native_query(query));
        const auto plan=admitted_scalar_query(connection,query);
        const auto project=planning_cast<const c::Project>(plan);
        const auto join=project?planning_cast<const c::LateralJoin>(project->child()):execution::PlanningBorrow<const c::LateralJoin>{};
        check(join && join->right()->outer_attrs().size()==1 && join->missing_input().empty() &&
            join->right()->outer_attrs()[0]->semantic_equals(*join->left()->output()[0]),
            "lateral VALUES captures the actual eligible left field once across duplicate rows");
        check(plan->output().size()==2 && plan->output()[1]->nullable(),
            "lateral VALUES retains row NULL and LEFT null-extension output facts");
        const auto rhs=join->right()->plan();execution::PlanningBorrow<const c::Union> rows;
        rhs->foreach([&](const c::LogicalPlan::Ptr &node){if(const auto value=planning_cast<const c::Union>(node))rows=value;});
        check(rows && rows->children().size()==4 && !rhs->exists([](const c::LogicalPlan::Ptr &node){
            return bool(planning_cast<const c::LocalRelation>(node)) || bool(planning_cast<const c::ResolvedInlineTable>(node));}),
            "correlated VALUES uses four ordinary row Projects and UNION ALL without constant materialization");
        for(size_t i=0;i<rows->children().size();++i) {
            const auto row=planning_cast<const c::Project>(rows->children()[i]);
            check(row && planning_cast<const c::OneRowRelation>(row->child()),"each lateral VALUES row keeps its own one-row evaluation domain");
            const auto alias=planning_cast<const c::Alias>(row->project_list()[0]);
            if(i<2) {
                const auto outer=planning_cast<const c::OuterReference>(alias->child());
                check(outer && outer->expr_id()==join->left()->output()[0]->expr_id(),"both duplicate rows retain the actual outer identity");
            } else if(i==2) {
                const auto null=planning_cast<const c::Literal>(alias->child());
                check(null && null->value().IsNull(),"typed NULL row remains a row rather than disappearing");
            } else {
                const auto literal=planning_cast<const c::Literal>(alias->child());
                check(literal && literal->value()==d::Value::BIGINT(-1),
                    "the independent literal VALUES row retains its fixed value and position");
            }
        }
        check(rows->children()[0]->output()[0]->expr_id()!=rows->children()[1]->output()[0]->expr_id(),
            "duplicate VALUES rows have independent output occurrences");
        rejects([&]{validate_native_optimizer_read_plan(connection,plan,c::OptimizerReadPhase::After);},"unlowered LateralJoin");
        auto single=query;single.native_blocks[0].inputs[0].rows.resize(1);
        const auto one=planning_cast<const c::Project>(admitted_scalar_query(connection,single));
        const auto one_join=planning_cast<const c::LateralJoin>(one->child());
        check(one_join && !one_join->right()->plan()->exists([](const c::LogicalPlan::Ptr &node){return bool(planning_cast<const c::Union>(node));}),
            "one correlated VALUES row needs no invented Union or new node");
        // Keep another marked occurrence so a nonlateral capture failure
        // cannot be hidden by the separate v24 version/flag consistency gate.
        auto illegal=query;auto &root=illegal.native_blocks[1];root.inputs[1].lateral=false;
        auto other=root.inputs[1];other.lateral=true;other.alias="r2";root.inputs.push_back(other);
        root.joins.push_back({3,0,0,NativeJoinKind::Inner,{}});root.joins.push_back({0,3,4,NativeJoinKind::Inner,root.joins[2].condition});root.join_root=5;
        rejects([&]{build_readable_query(connection,illegal);},"LATERAL reference escapes its legal left prefix");
        for(auto kind:{NativeJoinKind::Right,NativeJoinKind::Full}) {
            auto invalid=query;invalid.native_blocks[1].joins.back().kind=kind;
            for(size_t i=0;i<invalid.native_blocks[1].projections.size();++i) {
                auto column=*invalid.native_blocks[1].projections[i].expression;column.nullable=true;
                invalid.native_blocks[1].projections[i].expression=std::make_shared<const BoundExpression>(std::move(column));
                invalid.native_blocks[1].output_schema[i].nullable=true;
            }
            rejects([&]{build_readable_query(connection,invalid);},"LATERAL reference escapes its legal left prefix");
        }
    }
}
void floor_lp_ingress(d::Connection &connection) {
    const auto text=[](const std::string &value) -> Expression {
        BoundExpression literal{ExpressionKind::TextLiteral,{LogicalTypeId::Varchar},false};literal.name=value;
        return std::make_shared<const BoundExpression>(std::move(literal));
    };
    const auto call=[](std::vector<Expression> args,LogicalType type) -> Expression {
        BoundExpression value{ExpressionKind::Scalar,type,true};value.name="floor";value.children=std::move(args);
        return std::make_shared<const BoundExpression>(std::move(value));
    };
    const auto query_for=[](Expression expression) {
        NativeQuery query;query.native_root=1;query.relational=LogicalPlan{};query.native_blocks.emplace_back();
        test::query_outputs(query,{{"v",expression}});return decode_native_query(encode_native_query(query));
    };
    const auto value_of=[](const c::LogicalPlan::Ptr &plan) {
        return planning_cast<const c::Alias>(planning_cast<const c::Project>(plan)->project_list()[0])->child();
    };
    struct Case {Expression input;std::string sql;};
    const std::vector<Case> cases{
        {cast_expression(text("-1.25"),{LogicalTypeId::Double}),"-1.25::DOUBLE"},
        {cast_expression(text("3.75"),{LogicalTypeId::Float}),"3.75::FLOAT"},
        {cast_expression(text("-0.0"),{LogicalTypeId::Double}),"'-0.0'::DOUBLE"},
        {cast_expression(text("NaN"),{LogicalTypeId::Double}),"'NaN'::DOUBLE"},
        {cast_expression(text("Infinity"),{LogicalTypeId::Double}),"'Infinity'::DOUBLE"},
        {cast_expression(text("-Infinity"),{LogicalTypeId::Double}),"'-Infinity'::DOUBLE"},
        {cast_expression(text("-1.25"),{LogicalTypeId::Decimal,9,2}),"-1.25::DECIMAL(9,2)"},
        {cast_expression(text("99999999999999999999999999999999999.99"),{LogicalTypeId::Decimal,38,2}),"99999999999999999999999999999999999.99::DECIMAL(38,2)"},
        {cast_expression(integer_expression(-7),{LogicalTypeId::Decimal,9,0}),"-7::DECIMAL(9,0)"},
        {cast_expression(integer_expression(7),{LogicalTypeId::Integer}),"7::INTEGER"},
        {integer_expression(INT64_MAX),"9223372036854775807::BIGINT"},
        {null_expression({LogicalTypeId::Double}),"NULL::DOUBLE"},
        {null_expression({LogicalTypeId::Decimal,9,2}),"NULL::DECIMAL(9,2)"}};
    for(const auto &item:cases) {
        auto reference=connection.Query("SELECT floor("+item.sql+")");check(!reference->HasError(),"FLOOR independent SQL oracle binds");
        const auto expected_type=reference->GetTypes()[0];const auto chunk=reference->Fetch();
        const auto plan=admitted_scalar_query(connection,query_for(call({item.input},encode_duckdb_type(expected_type))));
        validate_native_optimizer_read_plan(connection,plan,c::OptimizerReadPhase::After);const auto floor=planning_cast<const c::Floor>(value_of(plan));
        check(floor && floor->binding_matches_input() && floor->data_type()==expected_type && floor->child()->data_type()==decode_duckdb_type(item.input->type),
            "FLOOR keeps its source node and actual native input/return types rather than a Spark LONG result");
        const auto actual=CatalystExpressionCompiler(connection,c::AttributeSeq({})).evaluate_constant(floor),expected=chunk->GetValue(0,0);
        check(actual.type()==expected.type() && actual.IsNull()==expected.IsNull() && (actual.IsNull() || actual.ToString()==expected.ToString()),"FLOOR value, NULL and nonfinite results follow native SQL");
        if(!actual.IsNull() && actual.type()==d::LogicalType::DOUBLE && actual.GetValue<double>()==0)
            check(std::signbit(actual.GetValue<double>())==std::signbit(expected.GetValue<double>()),"FLOOR preserves native signed zero");
    }
    const auto decimal_input=cast_expression(text("-1.25"),{LogicalTypeId::Decimal,9,2});
    const auto provisional=call({decimal_input},{LogicalTypeId::Decimal,38,0});
    const auto declared_plan=admitted_scalar_query(connection,query_for(cast_expression(provisional,{LogicalTypeId::Decimal,9,0})));
    const auto declared=planning_cast<const c::Cast>(value_of(declared_plan));
    check(declared && planning_cast<const c::Floor>(declared->child()) && declared->child()->data_type()==d::LogicalType::DECIMAL(9,0),
        "PG provisional NUMERIC function declaration cannot overwrite native FLOOR decimal type before its explicit public Cast");
    rejects([&]{(void)admitted_scalar_query(connection,query_for(provisional));},"expression type disagrees with PG output");
    auto query=test::scan_query_fixture("floor_source",TableDefinition({},{{1,"d",{LogicalTypeId::Decimal,9,2},true},{2,"b",{LogicalTypeId::BigInt},true}}));
    const auto operand=test::query_column(query,1,"d");test::query_outputs(query,{{"v",call({operand},{LogicalTypeId::Decimal,9,0})}});
    const auto plan=admitted_scalar_query(connection,query);const auto floor=planning_cast<const c::Floor>(value_of(plan));
    validate_native_optimizer_read_plan(connection, with_admitted_scan_fixture(plan), c::OptimizerReadPhase::After);
    check(floor && floor->references().size()==1 && !floor->foldable(),"FLOOR retains its dynamic Decimal column");
    const auto compiled=CatalystExpressionCompiler(connection,c::AttributeSeq(planning_cast<const c::Project>(plan)->child()->output())).compile(floor);
    check(compiled->GetReturnType()==d::LogicalType::DECIMAL(9,0),"FLOOR dynamic input reuses existing native compiler");
    auto common_reference=connection.Query("SELECT coalesce(floor(1.25::DECIMAL(9,2)),7::BIGINT)");check(!common_reference->HasError(),"FLOOR mixed consumer oracle binds");
    BoundExpression coalesce{ExpressionKind::Coalesce,encode_duckdb_type(common_reference->GetTypes()[0]),true};coalesce.children={call({operand},{LogicalTypeId::Decimal,9,0}),test::query_column(query,1,"b")};
    auto mixed=query;test::query_outputs(mixed,{{"v",std::make_shared<const BoundExpression>(coalesce)}});
    check(value_of(admitted_scalar_query(connection,mixed))->data_type()==common_reference->GetTypes()[0],"FLOOR computed decimal type participates in common-type merging");
    auto sum_reference=connection.Query("SELECT floor(sum(v)) FROM (VALUES(7::BIGINT)) t(v)");check(!sum_reference->HasError(),"FLOOR scalar SUM oracle binds");
    const LogicalType numeric{LogicalTypeId::Decimal,38,0};
    BoundExpression aggregate{ExpressionKind::Scalar,numeric,true};aggregate.name="__lemo_native_aggregate";aggregate.integer=1;
    BoundExpression scalar{ExpressionKind::Scalar,numeric,true};scalar.name="__lemo_native_subquery";scalar.integer=1;
    NativeQuery subquery;subquery.native_root=2;subquery.relational=LogicalPlan{};
    NativeQueryBlock child;child.parent=2;child.aggregation=true;child.aggregates={{"sum",numeric,{integer_expression(7)},false,{}}};
    child.output_schema={{1,"s",numeric,true}};child.projections={{"s",std::make_shared<const BoundExpression>(aggregate)}};
    NativeQueryBlock root;root.subqueries={{NativeQuerySubqueryKind::Scalar,1,{}}};root.output_schema={{1,"v",encode_duckdb_type(sum_reference->GetTypes()[0]),true}};
    root.projections={{"v",call({std::make_shared<const BoundExpression>(scalar)},root.output_schema[0].type)}};subquery.native_blocks={child,root};
    const auto subquery_plan=admitted_scalar_query(connection,decode_native_query(encode_native_query(subquery)));const auto outer_floor=planning_cast<const c::Floor>(value_of(subquery_plan));
    check(outer_floor && outer_floor->data_type()==sum_reference->GetTypes()[0] && outer_floor->child()->data_type()==d::LogicalType::HUGEINT,
        "FLOOR binds actual scalar SUM input without prematurely inserting its public NUMERIC bridge or compiling the subquery");
    rejects([&]{(void)admitted_scalar_query(connection,query_for(call({},{LogicalTypeId::Double})));},"arity");
    rejects([&]{(void)admitted_scalar_query(connection,query_for(call({integer_expression(1),integer_expression(2)},{LogicalTypeId::Double})));},"arity");
    rejects([&]{(void)admitted_scalar_query(connection,query_for(call({text("7")},{LogicalTypeId::Double})));},"numeric input family");
}
void ceil_lp_ingress(d::Connection &connection) {
    for(const auto *alias:{"ceil","ceiling"}) {
        const auto text=[](const std::string &value) -> Expression {
            BoundExpression literal{ExpressionKind::TextLiteral,{LogicalTypeId::Varchar},false};literal.name=value;
            return std::make_shared<const BoundExpression>(std::move(literal));
        };
        const auto call=[alias](std::vector<Expression> args,LogicalType type) -> Expression {
            BoundExpression value{ExpressionKind::Scalar,type,true};value.name=alias;value.children=std::move(args);
            return std::make_shared<const BoundExpression>(std::move(value));
        };
        const auto query_for=[](Expression expression) {
            NativeQuery query;query.native_root=1;query.relational=LogicalPlan{};query.native_blocks.emplace_back();
            test::query_outputs(query,{{"v",expression}});return decode_native_query(encode_native_query(query));
        };
        const auto value_of=[](const c::LogicalPlan::Ptr &plan) {
            return planning_cast<const c::Alias>(planning_cast<const c::Project>(plan)->project_list()[0])->child();
        };
        struct Case {Expression input;std::string sql;};
        const std::vector<Case> cases{
            {cast_expression(text("-1.25"),{LogicalTypeId::Double}),"-1.25::DOUBLE"},
            {cast_expression(text("3.75"),{LogicalTypeId::Float}),"3.75::FLOAT"},
            {cast_expression(text("-0.0"),{LogicalTypeId::Double}),"'-0.0'::DOUBLE"},
            {cast_expression(text("NaN"),{LogicalTypeId::Double}),"'NaN'::DOUBLE"},
            {cast_expression(text("Infinity"),{LogicalTypeId::Double}),"'Infinity'::DOUBLE"},
            {cast_expression(text("-Infinity"),{LogicalTypeId::Double}),"'-Infinity'::DOUBLE"},
            {cast_expression(text("-1.25"),{LogicalTypeId::Decimal,9,2}),"-1.25::DECIMAL(9,2)"},
            {cast_expression(text("99999999999999999999999999999999999.99"),{LogicalTypeId::Decimal,38,2}),"99999999999999999999999999999999999.99::DECIMAL(38,2)"},
            {cast_expression(integer_expression(-7),{LogicalTypeId::Decimal,9,0}),"-7::DECIMAL(9,0)"},
            {cast_expression(integer_expression(7),{LogicalTypeId::Integer}),"7::INTEGER"},
            {integer_expression(INT64_MAX),"9223372036854775807::BIGINT"},
            {null_expression({LogicalTypeId::Double}),"NULL::DOUBLE"},
            {null_expression({LogicalTypeId::Decimal,9,2}),"NULL::DECIMAL(9,2)"}};
        for(const auto &item:cases) {
            auto reference=connection.Query(std::string("SELECT ")+alias+"("+item.sql+")");check(!reference->HasError(),"CEIL independent SQL oracle binds");
            const auto expected_type=reference->GetTypes()[0];const auto chunk=reference->Fetch();
            const auto plan=admitted_scalar_query(connection,query_for(call({item.input},encode_duckdb_type(expected_type))));
            validate_native_optimizer_read_plan(connection,plan,c::OptimizerReadPhase::After);const auto ceil=planning_cast<const c::Ceil>(value_of(plan));
            check(ceil && ceil->pretty_name()==alias && ceil->func_name()=="ceil" && planning_cast<const c::Ceil>(ceil->clone())->pretty_name()==alias,
                "CEIL/CEILING share the concrete Ceil computation but retain their display alias through binding and clone");
            check(ceil && ceil->binding_matches_input() && ceil->data_type()==expected_type && ceil->child()->data_type()==decode_duckdb_type(item.input->type),
                "CEIL keeps its source node and actual native input/return types rather than a Spark LONG result");
            const auto actual=CatalystExpressionCompiler(connection,c::AttributeSeq({})).evaluate_constant(ceil),expected=chunk->GetValue(0,0);
            check(actual.type()==expected.type() && actual.IsNull()==expected.IsNull() && (actual.IsNull() || actual.ToString()==expected.ToString()),"CEIL value, NULL and nonfinite results follow native SQL");
            if(!actual.IsNull() && actual.type()==d::LogicalType::DOUBLE && actual.GetValue<double>()==0)
                check(std::signbit(actual.GetValue<double>())==std::signbit(expected.GetValue<double>()),"CEIL preserves native signed zero");
        }
        const auto decimal_input=cast_expression(text("-1.25"),{LogicalTypeId::Decimal,9,2});
        const auto provisional=call({decimal_input},{LogicalTypeId::Decimal,38,0});
        const auto declared_plan=admitted_scalar_query(connection,query_for(cast_expression(provisional,{LogicalTypeId::Decimal,9,0})));
        const auto declared=planning_cast<const c::Cast>(value_of(declared_plan));
        check(declared && planning_cast<const c::Ceil>(declared->child()) && declared->child()->data_type()==d::LogicalType::DECIMAL(9,0),
            "PG provisional NUMERIC function declaration cannot overwrite native CEIL decimal type before its explicit public Cast");
        rejects([&]{(void)admitted_scalar_query(connection,query_for(provisional));},"expression type disagrees with PG output");
        auto query=test::scan_query_fixture("ceil_source",TableDefinition({},{{1,"d",{LogicalTypeId::Decimal,9,2},true},{2,"b",{LogicalTypeId::BigInt},true}}));
        const auto operand=test::query_column(query,1,"d");test::query_outputs(query,{{"v",call({operand},{LogicalTypeId::Decimal,9,0})}});
        const auto plan=admitted_scalar_query(connection,query);const auto ceil=planning_cast<const c::Ceil>(value_of(plan));
        validate_native_optimizer_read_plan(connection, with_admitted_scan_fixture(plan), c::OptimizerReadPhase::After);
        check(ceil && ceil->references().size()==1 && !ceil->foldable(),"CEIL retains its dynamic Decimal column");
        const auto compiled=CatalystExpressionCompiler(connection,c::AttributeSeq(planning_cast<const c::Project>(plan)->child()->output())).compile(ceil);
        check(compiled->GetReturnType()==d::LogicalType::DECIMAL(9,0),"CEIL dynamic input reuses existing native compiler");
        auto common_reference=connection.Query("SELECT coalesce(ceil(1.25::DECIMAL(9,2)),7::BIGINT)");check(!common_reference->HasError(),"CEIL mixed consumer oracle binds");
        BoundExpression coalesce{ExpressionKind::Coalesce,encode_duckdb_type(common_reference->GetTypes()[0]),true};coalesce.children={call({operand},{LogicalTypeId::Decimal,9,0}),test::query_column(query,1,"b")};
        auto mixed=query;test::query_outputs(mixed,{{"v",std::make_shared<const BoundExpression>(coalesce)}});
        check(value_of(admitted_scalar_query(connection,mixed))->data_type()==common_reference->GetTypes()[0],"CEIL computed decimal type participates in common-type merging");
        auto sum_reference=connection.Query("SELECT ceil(sum(v)) FROM (VALUES(7::BIGINT)) t(v)");check(!sum_reference->HasError(),"CEIL scalar SUM oracle binds");
        const LogicalType numeric{LogicalTypeId::Decimal,38,0};
        BoundExpression aggregate{ExpressionKind::Scalar,numeric,true};aggregate.name="__lemo_native_aggregate";aggregate.integer=1;
        BoundExpression scalar{ExpressionKind::Scalar,numeric,true};scalar.name="__lemo_native_subquery";scalar.integer=1;
        NativeQuery subquery;subquery.native_root=2;subquery.relational=LogicalPlan{};
        NativeQueryBlock child;child.parent=2;child.aggregation=true;child.aggregates={{"sum",numeric,{integer_expression(7)},false,{}}};
        child.output_schema={{1,"s",numeric,true}};child.projections={{"s",std::make_shared<const BoundExpression>(aggregate)}};
        NativeQueryBlock root;root.subqueries={{NativeQuerySubqueryKind::Scalar,1,{}}};root.output_schema={{1,"v",encode_duckdb_type(sum_reference->GetTypes()[0]),true}};
        root.projections={{"v",call({std::make_shared<const BoundExpression>(scalar)},root.output_schema[0].type)}};subquery.native_blocks={child,root};
        const auto subquery_plan=admitted_scalar_query(connection,decode_native_query(encode_native_query(subquery)));const auto outer_ceil=planning_cast<const c::Ceil>(value_of(subquery_plan));
        check(outer_ceil && outer_ceil->data_type()==sum_reference->GetTypes()[0] && outer_ceil->child()->data_type()==d::LogicalType::HUGEINT,
            "CEIL binds actual scalar SUM input without prematurely inserting its public NUMERIC bridge or compiling the subquery");
        rejects([&]{(void)admitted_scalar_query(connection,query_for(call({},{LogicalTypeId::Double})));},"arity");
        rejects([&]{(void)admitted_scalar_query(connection,query_for(call({integer_expression(1),integer_expression(2)},{LogicalTypeId::Double})));},"arity");
        rejects([&]{(void)admitted_scalar_query(connection,query_for(call({text("7")},{LogicalTypeId::Double})));},"numeric input family");
    }
}
void round_control_lp_ingress(d::Connection &connection) {
    const auto text=[](const std::string &value) -> Expression {
        BoundExpression literal{ExpressionKind::TextLiteral,{LogicalTypeId::Varchar},false};literal.name=value;return std::make_shared<const BoundExpression>(literal);
    };
    const auto integer=[](int value) -> Expression {
        BoundExpression literal{ExpressionKind::Integer,{LogicalTypeId::Integer},false};literal.integer=value;return std::make_shared<const BoundExpression>(literal);
    };
    const auto add=[&](int left,int right) -> Expression {
        BoundExpression value{ExpressionKind::Add,{LogicalTypeId::Integer},false};value.children={integer(left),integer(right)};return std::make_shared<const BoundExpression>(value);
    };
    const auto null_precision=[&]() -> Expression {
        BoundExpression value{ExpressionKind::Scalar,{LogicalTypeId::Integer},true};value.name="null_if";value.children={integer(1),integer(1)};return std::make_shared<const BoundExpression>(value);
    };
    const auto call=[](Expression input,Expression precision,LogicalType type) -> Expression {
        BoundExpression value{ExpressionKind::Scalar,type,true};value.name="round";value.children={input,precision};return std::make_shared<const BoundExpression>(value);
    };
    const auto query_for=[](Expression value) {
        NativeQuery query;query.native_root=1;query.relational=LogicalPlan{};query.native_blocks.emplace_back();
        test::query_outputs(query,{{"v",value}});return decode_native_query(encode_native_query(query));
    };
    const auto value_of=[](const c::LogicalPlan::Ptr &plan) {return planning_cast<const c::Alias>(planning_cast<const c::Project>(plan)->project_list()[0])->child();};
    struct Case {Expression input,precision;LogicalType type;std::string sql;};
    const std::vector<Case> cases{
        {cast_expression(text("2.555"),{LogicalTypeId::Double}),add(1,1),{LogicalTypeId::Double},"round(2.555::DOUBLE,1+1)"},
        {cast_expression(text("-2.555"),{LogicalTypeId::Float}),add(1,1),{LogicalTypeId::Float},"round(-2.555::FLOAT,1+1)"},
        {cast_expression(integer_expression(125),{LogicalTypeId::Integer}),add(-2,1),{LogicalTypeId::Integer},"round(125::INTEGER,-2+1)"},
        {integer_expression(-125),add(-2,1),{LogicalTypeId::BigInt},"round(-125::BIGINT,-2+1)"},
        {null_expression({LogicalTypeId::Double}),cast_expression(text("precision-error"),{LogicalTypeId::Integer}),{LogicalTypeId::Double},"round(NULL::DOUBLE,CAST('precision-error' AS INTEGER))"},
        {cast_expression(text("value-error"),{LogicalTypeId::Double}),null_precision(),{LogicalTypeId::Double},"round(CAST('value-error' AS DOUBLE),nullif(1,1))"},
        {cast_expression(text("NaN"),{LogicalTypeId::Double}),add(1,1),{LogicalTypeId::Double},"round('NaN'::DOUBLE,1+1)"},
        {cast_expression(text("-0.0"),{LogicalTypeId::Double}),add(1,1),{LogicalTypeId::Double},"round('-0.0'::DOUBLE,1+1)"}};
    for(const auto &item:cases) {
        const auto plan=admitted_scalar_query(connection,query_for(call(item.input,item.precision,item.type)));
        validate_native_optimizer_read_plan(connection,plan,c::OptimizerReadPhase::After);
        const auto function=planning_cast<const c::ApplyFunctionExpression>(value_of(plan));
        check(function && is_native_round_function(*function->function()) && function->children().size()==2 &&
            planning_cast<const c::ApplyFunctionExpression>(function->clone())->function()==function->function(),"computed primitive precision keeps both actual children and its private standard ApplyFunctionExpression definition");
        const auto selected = native_scalar_selection(*function->function());
        check(selected && selected->logical_name == "ROUND" && selected->kernel == NativeScalarKernel::RuntimePrecision,
            "primitive ROUND retains a runtime precision slot");
        check(restore_native_scalar_function(connection,*function->function())->GetExpressionClass()==d::ExpressionClass::BOUND_FUNCTION,"ROUND definition contains only typed slots, never a cached value-dependent constant");
        auto oracle=connection.Query("SELECT "+item.sql);check(!oracle->HasError(),"independent computed ROUND SQL binds");const auto chunk=oracle->Fetch();
        CatalystExpressionCompiler compiler(connection,c::AttributeSeq({}));const auto actual=compiler.evaluate_constant(function),expected=chunk->GetValue(0,0);
        check(actual.type()==expected.type() && actual.IsNull()==expected.IsNull() && (actual.IsNull() || actual.ToString()==expected.ToString()),"computed ROUND arguments and both constant-NULL pruning directions match native SQL");
        if(!actual.IsNull() && actual.type()==d::LogicalType::DOUBLE && actual.GetValue<double>()==0)check(std::signbit(actual.GetValue<double>())==std::signbit(expected.GetValue<double>()),"computed precision retains native negative zero");
        if(actual.IsNull())check(compiler.compile(function)->GetExpressionClass()==d::ExpressionClass::BOUND_CONSTANT,"complete-argument native binding prunes NULL before executing the discarded failing argument");
    }
    const auto plan=admitted_scalar_query(connection,query_for(call(cast_expression(text("2.555"),{LogicalTypeId::Double}),add(1,1),{LogicalTypeId::Double})));
    const auto function=planning_cast<const c::ApplyFunctionExpression>(value_of(plan));
    const auto changed=function->with_new_children({planning_node<c::Literal>(d::Value::DOUBLE(8.88)),planning_node<c::Literal>(d::Value::INTEGER(0))});
    check(changed->resolved() && CatalystExpressionCompiler(connection,c::AttributeSeq({})).evaluate_constant(changed).GetValue<double>()==9,"same-type child replacement rebinds actual arguments and cannot reuse a stale folded result");
    const auto ordinary=bind_native_scalar_function(connection,"main","round",function->function()->input_types());
    check(!native_scalar_selection(*ordinary) && ordinary->debug_name()==function->function()->debug_name() && !is_native_round_function(*ordinary),"generic same-name callable does not acquire ROUND read admission");
    const auto forged=planning_node<c::Project>(c::Project::ProjectList{planning_node<c::Alias>(planning_node<c::ApplyFunctionExpression>(ordinary,c::Expression::Children(function->children().begin(),function->children().end())),"v")},planning_cast<const c::Project>(plan)->child());
    rejects([&]{validate_native_analyzer_read_plan(connection,forged);},"expression family is not yet supported");
    rejects([&]{validate_native_optimizer_read_plan(connection,forged,c::OptimizerReadPhase::Before);},"expression family is not yet supported");
    auto query=test::scan_query_fixture("round_controls",TableDefinition({},{{1,"v",{LogicalTypeId::Integer},true},{2,"p",{LogicalTypeId::Integer},true},{3,"b",{LogicalTypeId::BigInt},true}}));
    const auto input=test::query_column(query,1,"v"),precision=test::query_column(query,1,"p"),wide=test::query_column(query,1,"b");
    const auto dynamic=call(input,precision,{LogicalTypeId::Integer});test::query_outputs(query,{{"v",dynamic}});
    const auto dynamic_plan=admitted_scalar_query(connection,query);const auto dynamic_function=planning_cast<const c::ApplyFunctionExpression>(value_of(dynamic_plan));
    check(dynamic_function && dynamic_function->references().size()==2 && !dynamic_function->foldable(),"dynamic ROUND retains independent value and precision fields");
    const auto compiled=CatalystExpressionCompiler(connection,c::AttributeSeq(planning_cast<const c::Project>(dynamic_plan)->child()->output())).compile(dynamic_function);
    const auto native=dynamic_cast<const d::BoundFunctionExpression *>(compiled.get());
    const auto *left_slot=native && native->GetChildren().size()==2?dynamic_cast<const d::BoundReferenceExpression *>(native->GetChildren()[0].get()):nullptr;
    const auto *right_slot=native && native->GetChildren().size()==2?dynamic_cast<const d::BoundReferenceExpression *>(native->GetChildren()[1].get()):nullptr;
    check(left_slot && right_slot && left_slot->Index()==0 && right_slot->Index()==1,"dynamic ROUND compiles in native value-then-precision argument order");
    for(const auto *consumer:{"coalesce","case","least","greatest","in"}) {
        auto mixed=query;BoundExpression value{ExpressionKind::Scalar,{LogicalTypeId::BigInt},true};value.name=consumer;value.children={dynamic,wide};
        if(value.name=="coalesce"){value.kind=ExpressionKind::Coalesce;value.name.clear();}
        if(value.name=="case"){value.kind=ExpressionKind::Case;value.name.clear();value.children={std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::BooleanLiteral,{LogicalTypeId::Boolean},false,0,0,{},"",1}),dynamic,wide};}
        if(value.name=="in")value.type={LogicalTypeId::Boolean};test::query_outputs(mixed,{{"v",std::make_shared<const BoundExpression>(value)}});
        check(value_of(admitted_scalar_query(connection,mixed))->data_type()==decode_duckdb_type(value.type),"dynamic ROUND is a computational integer for mixed-type consumers");
    }
    BoundExpression computed_null{ExpressionKind::Coalesce, {LogicalTypeId::Integer}, true};
    computed_null.children = {null_expression({LogicalTypeId::Integer}), null_expression({LogicalTypeId::Integer})};
    for (bool null : {false, true}) {
        const auto operand = cast_expression(text("9.95"), {LogicalTypeId::Decimal,9,2});
        const auto control = null ? std::make_shared<const BoundExpression>(computed_null) : add(0,1);
        auto oracle=connection.Query(std::string("SELECT round(9.95::DECIMAL(9,2),")+(null?"nullif(1,1)":"0+1")+")");check(!oracle->HasError(),"constant-dependent Decimal control SQL binds");
        const auto expression=value_of(admitted_scalar_query(connection,query_for(call(operand,control,encode_duckdb_type(oracle->GetTypes()[0])))));
        const auto round=planning_cast<const c::Round>(expression);check(round && round->binding_matches_input(),"foldable DECIMAL precision uses the original cached standard Round provider");
        const auto selected = native_scalar_selection(*round->function());
        check(selected && selected->logical_name == "ROUND" && selected->kernel == NativeScalarKernel::FrozenPrecision,
            "DECIMAL ROUND retains frozen precision even for a folded NULL");
        const auto chunk=oracle->Fetch();const auto actual=CatalystExpressionCompiler(connection,c::AttributeSeq({})).evaluate_constant(round),expected=chunk->GetValue(0,0);
        check(actual.type()==expected.type() && actual.IsNull()==expected.IsNull() && (actual.IsNull() || actual.ToString()==expected.ToString()),"DECIMAL cached precision agrees with native type resolution and NULL");
    }
    auto decimal_error=connection.Query("SELECT round(NULL::DECIMAL(9,2),CAST('precision-error' AS INTEGER))");check(decimal_error->HasError(),"incomplete Decimal return type still requires native precision resolution even for typed NULL input");
    rejects([&]{(void)admitted_scalar_query(connection,query_for(call(null_expression({LogicalTypeId::Decimal,9,2}),cast_expression(text("precision-error"),{LogicalTypeId::Integer}),{LogicalTypeId::Decimal,9,0})));},"precision-error");
    auto decimal_dynamic=query;test::query_outputs(decimal_dynamic,{{"v",call(cast_expression(input,{LogicalTypeId::Decimal,9,2}),precision,{LogicalTypeId::Decimal,9,2})}});
    rejects([&]{(void)admitted_scalar_query(connection,decimal_dynamic);},"primitive value");
    const LogicalType numeric{LogicalTypeId::Decimal,38,0};BoundExpression aggregate{ExpressionKind::Scalar,numeric,true};aggregate.name="__lemo_native_aggregate";aggregate.integer=1;
    BoundExpression scalar{ExpressionKind::Scalar,numeric,true};scalar.name="__lemo_native_subquery";scalar.integer=1;
    auto subquery=query;NativeQueryBlock child;child.parent=2;child.aggregation=true;child.aggregates={{"sum",numeric,{integer_expression(125)},false,{}}};child.output_schema={{1,"s",numeric,true}};child.projections={{"s",std::make_shared<const BoundExpression>(aggregate)}};
    auto root=query.native_blocks[0];root.subqueries={{NativeQuerySubqueryKind::Scalar,1,{}}};root.output_schema={{1,"v",numeric,true}};root.projections={{"v",call(std::make_shared<const BoundExpression>(scalar),precision,numeric)}};
    subquery.native_blocks={child,root};subquery.native_root=2;
    const auto subquery_plan=admitted_scalar_query(connection,decode_native_query(encode_native_query(subquery)));
    const auto public_projection = planning_cast<const c::Project>(subquery_plan);
    check(bool(public_projection), "dynamic ROUND query retains its public projection");
    const auto native_projection = planning_cast<const c::Project>(public_projection->child());
    const auto public_cast = planning_cast<const c::Cast>(value_of(public_projection));
    check(native_projection && public_cast && public_cast->data_type() == d::LogicalType::DECIMAL(38, 0) &&
        public_cast->child()->fast_equals(*native_projection->output()[0]),
        "dynamic ROUND exports the native result through the public conversion");
    check(value_of(native_projection)->exists([](const c::Expression::Ptr &node) {
        const auto function = planning_cast<const c::ApplyFunctionExpression>(node);
        return function && is_native_round_function(*function->function()) &&
            planning_cast<const c::ScalarSubquery>(function->children()[0]) &&
            function->children()[0]->data_type() == d::LogicalType::HUGEINT;
    }), "dynamic ROUND retains the real SUM/HUGEINT subquery before export");
    d::DuckDB isolated(nullptr);d::Connection environment(isolated);const auto frozen=value_of(admitted_scalar_query(environment,query_for(call(cast_expression(text("2.55"),{LogicalTypeId::Double}),add(0,1),{LogicalTypeId::Double}))));
    auto setting=environment.Query("SET dialect_compatibility_mode='spark'");check(!setting->HasError(),"ROUND control fixture changes dialect");
    rejects([&]{(void)CatalystExpressionCompiler(environment,c::AttributeSeq({})).compile(frozen);},"binding environment changed");
}
void round_lp_ingress(d::Connection &connection) {
    const auto text=[](const std::string &value) -> Expression {
        BoundExpression literal{ExpressionKind::TextLiteral,{LogicalTypeId::Varchar},false};literal.name=value;
        return std::make_shared<const BoundExpression>(literal);
    };
    const auto precision=[](int64_t value) -> Expression {
        BoundExpression literal{ExpressionKind::Integer,{LogicalTypeId::Integer},false};literal.integer=value;
        return std::make_shared<const BoundExpression>(literal);
    };
    const auto call=[](std::vector<Expression> args,LogicalType type) -> Expression {
        BoundExpression value{ExpressionKind::Scalar,type,true};value.name="round";value.children=std::move(args);
        return std::make_shared<const BoundExpression>(value);
    };
    const auto query_for=[](Expression expression) {
        NativeQuery query;query.native_root=1;query.relational=LogicalPlan{};query.native_blocks.emplace_back();
        test::query_outputs(query,{{"v",expression}});return decode_native_query(encode_native_query(query));
    };
    const auto value_of=[](const c::LogicalPlan::Ptr &plan) {
        return planning_cast<const c::Alias>(planning_cast<const c::Project>(plan)->project_list()[0])->child();
    };
    struct Case {Expression input;std::string sql;};
    const std::vector<Case> cases{
        {cast_expression(text("2.5"),{LogicalTypeId::Double}),"2.5::DOUBLE"},
        {cast_expression(text("-2.5"),{LogicalTypeId::Float}),"-2.5::FLOAT"},
        {cast_expression(text("9.95"),{LogicalTypeId::Decimal,9,2}),"9.95::DECIMAL(9,2)"},
        {cast_expression(text("9999"),{LogicalTypeId::Decimal,4,0}),"9999::DECIMAL(4,0)"},
        {cast_expression(integer_expression(125),{LogicalTypeId::Integer}),"125::INTEGER"},
        {integer_expression(-125),"-125::BIGINT"},
        {cast_expression(text("-0.0"),{LogicalTypeId::Double}),"'-0.0'::DOUBLE"},
        {cast_expression(text("NaN"),{LogicalTypeId::Double}),"'NaN'::DOUBLE"},
        {cast_expression(text("Infinity"),{LogicalTypeId::Double}),"'Infinity'::DOUBLE"},
        {null_expression({LogicalTypeId::Decimal,9,2}),"NULL::DECIMAL(9,2)"}};
    for(const auto &item:cases)for(const auto scale:std::vector<std::optional<int>>{{},0,1,-1,-4,INT32_MIN,INT32_MAX}) {
        const auto suffix=scale?","+std::to_string(*scale):"";
        auto reference=connection.Query("SELECT round("+item.sql+suffix+")");check(!reference->HasError(),"ROUND native SQL type/value oracle binds");
        std::vector<Expression> args{item.input};if(scale)args.push_back(precision(*scale));
        const auto plan=admitted_scalar_query(connection,query_for(call(args,encode_duckdb_type(reference->GetTypes()[0]))));
        validate_native_optimizer_read_plan(connection,plan,c::OptimizerReadPhase::After);const auto round=planning_cast<const c::Round>(value_of(plan));
        check(round && round->binding_matches_input() && round->ansi_enabled() && round->mode_string()=="ROUND_HALF_UP" && planning_cast<const c::Round>(round->clone()),"ROUND retains concrete source identity and checked native definition");
        check(round->child()->data_type()==decode_duckdb_type(item.input->type) && round->data_type()==reference->GetTypes()[0] &&
            planning_cast<const c::Literal>(round->scale())->value().GetValue<int32_t>()==scale.value_or(0),"ROUND preserves its original input and frozen INTEGER scale including the default zero");
        const auto chunk=reference->Fetch();const auto expected=chunk->GetValue(0,0),actual=CatalystExpressionCompiler(connection,c::AttributeSeq({})).evaluate_constant(round);
        check(actual.type()==expected.type() && actual.IsNull()==expected.IsNull() && (actual.IsNull() || actual.ToString()==expected.ToString()),"ROUND types, half-away ties, negative scale, nonfinite and NULL follow native SQL");
        if(!actual.IsNull() && actual.type()==d::LogicalType::DOUBLE && actual.GetValue<double>()==0)
            check(std::signbit(actual.GetValue<double>())==std::signbit(expected.GetValue<double>()),"ROUND preserves native signed zero");
    }
    const auto carry=call({cast_expression(integer_expression(9999),{LogicalTypeId::Decimal,4,0}),precision(-4)},{LogicalTypeId::Decimal,38,0});
    const auto declared=planning_cast<const c::Cast>(value_of(admitted_scalar_query(connection,query_for(cast_expression(carry,{LogicalTypeId::Decimal,5,0})))));
    check(declared && planning_cast<const c::Round>(declared->child()) && declared->child()->data_type()==d::LogicalType::DECIMAL(5,0),"ROUND provisional PG NUMERIC cannot overwrite native Decimal carry width before its public Cast");
    rejects([&]{(void)admitted_scalar_query(connection,query_for(carry));},"expression type disagrees with PG output");
    for(const auto type:std::vector<LogicalType>{{LogicalTypeId::Integer},{LogicalTypeId::Double},{LogicalTypeId::Decimal,9,2}}) {
        auto oracle=connection.Query("SELECT round(CAST('bad' AS "+type_sql(type)+"),NULL::INTEGER)");check(!oracle->HasError(),"native NULL precision prunes failing value computation");
        const auto null_call=call({cast_expression(text("bad"),type),null_expression({LogicalTypeId::Integer})},encode_duckdb_type(oracle->GetTypes()[0]));
        const auto round=planning_cast<const c::Round>(value_of(admitted_scalar_query(connection,query_for(null_call))));
        check(CatalystExpressionCompiler(connection,c::AttributeSeq({})).evaluate_constant(round).IsNull(),"ROUND typed NULL precision skips the failing value child");
    }
    auto overflowing=call({cast_expression(integer_expression(INT32_MAX),{LogicalTypeId::Integer}),precision(-1)},{LogicalTypeId::Integer});
    auto oracle=connection.Query("SELECT round(2147483647::INTEGER,-1)");check(oracle->HasError(),"native integer round overflow is checked");
    rejects([&]{(void)CatalystExpressionCompiler(connection,c::AttributeSeq({})).evaluate_constant(value_of(admitted_scalar_query(connection,query_for(overflowing))));},"Overflow");
    auto safe_cast=call({cast_expression(text("2.55"),{LogicalTypeId::Double}),cast_expression(integer_expression(1),{LogicalTypeId::Integer})},{LogicalTypeId::Double});
    check(bool(planning_cast<const c::Cast>(planning_cast<const c::Round>(value_of(admitted_scalar_query(connection,query_for(safe_cast))))->scale())),"ROUND preserves a safe integer-literal precision Cast");
    auto query=test::scan_query_fixture("round_source",TableDefinition({},{{1,"n",{LogicalTypeId::Integer},true},{2,"b",{LogicalTypeId::BigInt},true}}));
    const auto rounded=call({test::query_column(query,1,"n"),precision(-1)},{LogicalTypeId::Integer}),wide=test::query_column(query,1,"b");
    test::query_outputs(query,{{"v",rounded}});const auto plan=admitted_scalar_query(connection,query);const auto round=planning_cast<const c::Round>(value_of(plan));
    check(round && !round->foldable() && round->references().size()==1 && CatalystExpressionCompiler(connection,c::AttributeSeq(planning_cast<const c::Project>(plan)->child()->output())).compile(round)->GetReturnType()==d::LogicalType::INTEGER,"ROUND dynamic value and frozen control reuse the existing compiler");
    for(const auto *consumer:{"coalesce","case","least","greatest","in"}) {
        auto mixed=query;BoundExpression value{ExpressionKind::Scalar,{LogicalTypeId::BigInt},true};value.name=consumer;value.children={rounded,wide};
        if(value.name=="coalesce"){value.kind=ExpressionKind::Coalesce;value.name.clear();}
        if(value.name=="case") {value.kind=ExpressionKind::Case;value.name.clear();value.children={std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::BooleanLiteral,{LogicalTypeId::Boolean},false,0,0,{},"",1}),rounded,wide};}
        if(value.name=="in")value.type={LogicalTypeId::Boolean};test::query_outputs(mixed,{{"v",std::make_shared<const BoundExpression>(value)}});
        check(value_of(admitted_scalar_query(connection,mixed))->data_type()==decode_duckdb_type(value.type),"ROUND computed integer type participates in native mixed consumers");
    }
    const LogicalType numeric{LogicalTypeId::Decimal,38,0};
    BoundExpression aggregate{ExpressionKind::Scalar,numeric,true};aggregate.name="__lemo_native_aggregate";aggregate.integer=1;
    BoundExpression scalar{ExpressionKind::Scalar,numeric,true};scalar.name="__lemo_native_subquery";scalar.integer=1;
    BoundExpression coalesce{ExpressionKind::Coalesce,numeric,true};coalesce.children={call({std::make_shared<const BoundExpression>(scalar),precision(-1)},numeric),integer_expression(7)};
    NativeQuery subquery;subquery.native_root=2;subquery.relational=LogicalPlan{};
    NativeQueryBlock child;child.parent=2;child.aggregation=true;child.aggregates={{"sum",numeric,{integer_expression(125)},false,{}}};child.output_schema={{1,"s",numeric,true}};child.projections={{"s",std::make_shared<const BoundExpression>(aggregate)}};
    NativeQueryBlock root;root.subqueries={{NativeQuerySubqueryKind::Scalar,1,{}}};root.output_schema={{1,"v",numeric,true}};root.projections={{"v",std::make_shared<const BoundExpression>(coalesce)}};
    subquery.native_blocks={child,root};const auto subquery_plan=admitted_scalar_query(connection,decode_native_query(encode_native_query(subquery)));
    const auto export_projection = planning_cast<const c::Project>(subquery_plan);
    const auto exported_cast = planning_cast<const c::Cast>(value_of(subquery_plan));
    check(export_projection && exported_cast && exported_cast->data_type() == d::LogicalType::DECIMAL(38, 0),
        "ROUND query uses an explicit public NUMERIC conversion");
    const auto native_projection = planning_cast<const c::Project>(export_projection->child());
    const auto native_slot = planning_cast<const c::AttributeReference>(exported_cast->child());
    check(native_projection && native_slot && native_projection->output().size() == 1 &&
        native_slot->expr_id() == native_projection->output()[0]->expr_id() &&
        native_slot->data_type() == d::LogicalType::HUGEINT,
        "public conversion reads the completed native HUGEINT projection");
    check(value_of(native_projection)->exists([](const c::Expression::Ptr &node) {
        const auto round = planning_cast<const c::Round>(node);
        return round && planning_cast<const c::ScalarSubquery>(round->child()) &&
            round->child()->data_type() == d::LogicalType::HUGEINT && round->data_type() == d::LogicalType::HUGEINT;
    }), "ROUND retains the native SUM subquery and its HUGEINT type before public conversion");
    auto native_skipped=connection.Query("SELECT round(NULL::DOUBLE,CAST('bad' AS INTEGER))");check(!native_skipped->HasError(),"native NULL value can prune a failing precision expression");
    const auto skipped=value_of(admitted_scalar_query(connection,query_for(call({null_expression({LogicalTypeId::Double}),cast_expression(text("bad"),{LogicalTypeId::Integer})},{LogicalTypeId::Double}))));
    check(bool(planning_cast<const c::ApplyFunctionExpression>(skipped)) && CatalystExpressionCompiler(connection,c::AttributeSeq({})).evaluate_constant(skipped).IsNull(),"primitive ROUND preserves native constant-NULL pruning before a failing computed precision");
    BoundExpression computed{ExpressionKind::Add,{LogicalTypeId::Integer},false};computed.children={precision(1),precision(1)};
    const auto calculated=value_of(admitted_scalar_query(connection,query_for(call({integer_expression(7),std::make_shared<const BoundExpression>(computed)},{LogicalTypeId::BigInt}))));
    check(bool(planning_cast<const c::ApplyFunctionExpression>(calculated)) && CatalystExpressionCompiler(connection,c::AttributeSeq({})).evaluate_constant(calculated).GetValue<int64_t>()==7,"primitive ROUND accepts computed precision through its qualified builtin");
    auto dynamic=query;test::query_outputs(dynamic,{{"v",call({test::query_column(query,1,"n"),test::query_column(query,1,"n")},{LogicalTypeId::Integer})}});
    check(bool(planning_cast<const c::ApplyFunctionExpression>(value_of(admitted_scalar_query(connection,dynamic)))),"primitive ROUND keeps dynamic INTEGER precision as a real argument");
    const auto bad_cast=value_of(admitted_scalar_query(connection,query_for(call({integer_expression(7),cast_expression(integer_expression(INT64_MAX),{LogicalTypeId::Integer})},{LogicalTypeId::BigInt}))));
    rejects([&]{(void)CatalystExpressionCompiler(connection,c::AttributeSeq({})).evaluate_constant(bad_cast);},"out of range");
    rejects([&]{(void)admitted_scalar_query(connection,query_for(call({},{LogicalTypeId::BigInt})));},"arity");
    rejects([&]{(void)admitted_scalar_query(connection,query_for(call({text("7")},{LogicalTypeId::Double})));},"UNEXPECTED_INPUT_TYPE");
}
void exp_lp_ingress(d::Connection &connection) {
    const auto text=[](const std::string &value) -> Expression {
        BoundExpression literal{ExpressionKind::TextLiteral,{LogicalTypeId::Varchar},false};literal.name=value;
        return std::make_shared<const BoundExpression>(literal);
    };
    const auto call=[](std::vector<Expression> args,LogicalType type=LogicalType{LogicalTypeId::Double}) -> Expression {
        BoundExpression value{ExpressionKind::Scalar,type,true};value.name="exp";value.children=std::move(args);
        return std::make_shared<const BoundExpression>(value);
    };
    const auto query_for=[](Expression expression) {
        NativeQuery query;query.native_root=1;query.relational=LogicalPlan{};query.native_blocks.emplace_back();
        test::query_outputs(query,{{"v",expression}});return decode_native_query(encode_native_query(query));
    };
    const auto value_of=[](const c::LogicalPlan::Ptr &plan) {
        return planning_cast<const c::Alias>(planning_cast<const c::Project>(plan)->project_list()[0])->child();
    };
    struct Case {Expression input;std::string sql;};
    const std::vector<Case> cases{
        {integer_expression(-27),"-27::BIGINT"},
        {cast_expression(text("1000"),{LogicalTypeId::Double}),"1000::DOUBLE"},
        {cast_expression(text("-1000"),{LogicalTypeId::Double}),"-1000::DOUBLE"},
        {cast_expression(text("1e-20"),{LogicalTypeId::Double}),"1e-20::DOUBLE"},
        {cast_expression(text("0.0"),{LogicalTypeId::Double}),"0.0::DOUBLE"},
        {cast_expression(integer_expression(9),{LogicalTypeId::Integer}),"9::INTEGER"},
        {cast_expression(text("-27.0"),{LogicalTypeId::Decimal,9,2}),"-27.0::DECIMAL(9,2)"},
        {cast_expression(text("99999999999999999999999999999999999.99"),{LogicalTypeId::Decimal,38,2}),"99999999999999999999999999999999999.99::DECIMAL(38,2)"},
        {cast_expression(text("-27.0"),{LogicalTypeId::Float}),"-27.0::FLOAT"},
        {cast_expression(text("-0.0"),{LogicalTypeId::Double}),"'-0.0'::DOUBLE"},
        {cast_expression(text("NaN"),{LogicalTypeId::Double}),"'NaN'::DOUBLE"},
        {cast_expression(text("Infinity"),{LogicalTypeId::Double}),"'Infinity'::DOUBLE"},
        {cast_expression(text("-Infinity"),{LogicalTypeId::Double}),"'-Infinity'::DOUBLE"},
        {cast_expression(text("-1.0"),{LogicalTypeId::Double}),"-1.0::DOUBLE"},
        {null_expression({LogicalTypeId::Double}),"NULL::DOUBLE"}};
    for(bool ieee:{true,false}) {
        d::DuckDB isolated(nullptr);d::Connection environment(isolated);
        auto setting=environment.Query(std::string("SET ieee_floating_point_ops=")+(ieee?"true":"false"));check(!setting->HasError(),"EXP fixture selects native IEEE mode");
        for(const auto &item:cases) {
            auto reference=environment.Query("SELECT exp("+item.sql+")");check(!reference->HasError(),"EXP native SQL handles overflow, underflow and nonfinite arguments in both modes");
            const auto plan=admitted_scalar_query(environment,query_for(call({item.input})));
            validate_native_optimizer_read_plan(environment,plan,c::OptimizerReadPhase::After);const auto exp=planning_cast<const c::Exp>(value_of(plan));
            check(exp && exp->binding_matches_input() && exp->func_name()=="exp" && planning_cast<const c::Exp>(exp->clone()) &&
                exp->data_type()==d::LogicalType::DOUBLE && exp->child()->data_type()==decode_duckdb_type(item.input->type),"EXP retains the standard node, original input and native DOUBLE signature through clone");
            CatalystExpressionCompiler compiler(environment,c::AttributeSeq({}));
            const auto chunk=reference->Fetch();const auto expected=chunk->GetValue(0,0),actual=compiler.evaluate_constant(exp);
            check(actual.type()==expected.type() && actual.IsNull()==expected.IsNull() && (actual.IsNull() ||
                (std::isnan(expected.GetValue<double>())?std::isnan(actual.GetValue<double>()):actual.GetValue<double>()==expected.GetValue<double>())),"EXP values, NULL, nonfinite results overflow and underflow match native SQL");
            if(!actual.IsNull() && actual.GetValue<double>()==0)check(std::signbit(actual.GetValue<double>())==std::signbit(expected.GetValue<double>()),"EXP preserves native signed zero");
        }
        const auto frozen=value_of(admitted_scalar_query(environment,query_for(call({integer_expression(9)}))));
        setting=environment.Query(std::string("SET ieee_floating_point_ops=")+(ieee?"false":"true"));check(!setting->HasError(),"EXP fixture changes IEEE mode after binding");
        rejects([&]{(void)CatalystExpressionCompiler(environment,c::AttributeSeq({})).evaluate_constant(frozen);},"IEEE binding environment changed");
    }
    auto query=test::scan_query_fixture("exp_source",TableDefinition({},{{1,"d",{LogicalTypeId::Decimal,9,2},true},{2,"b",{LogicalTypeId::BigInt},true}}));
    const auto operand=test::query_column(query,1,"d");test::query_outputs(query,{{"v",call({operand})}});
    const auto plan=admitted_scalar_query(connection,query);const auto exp=planning_cast<const c::Exp>(value_of(plan));
    check(exp && exp->references().size()==1 && !exp->foldable(),"EXP retains its dynamic Decimal input");
    check(CatalystExpressionCompiler(connection,c::AttributeSeq(planning_cast<const c::Project>(plan)->child()->output())).compile(exp)->GetReturnType()==d::LogicalType::DOUBLE,"EXP reuses the existing native compiler");
    BoundExpression coalesce{ExpressionKind::Coalesce,{LogicalTypeId::Double},true};coalesce.children={call({operand}),test::query_column(query,1,"b")};
    auto mixed=query;test::query_outputs(mixed,{{"v",std::make_shared<const BoundExpression>(coalesce)}});
    check(value_of(admitted_scalar_query(connection,mixed))->data_type()==d::LogicalType::DOUBLE,"EXP computed DOUBLE participates in common-type merging");
    const LogicalType numeric{LogicalTypeId::Decimal,38,0};
    BoundExpression aggregate{ExpressionKind::Scalar,numeric,true};aggregate.name="__lemo_native_aggregate";aggregate.integer=1;
    BoundExpression scalar{ExpressionKind::Scalar,numeric,true};scalar.name="__lemo_native_subquery";scalar.integer=1;
    coalesce.children={call({std::make_shared<const BoundExpression>(scalar)}),integer_expression(7)};
    NativeQuery subquery;subquery.native_root=2;subquery.relational=LogicalPlan{};
    NativeQueryBlock child;child.parent=2;child.aggregation=true;child.aggregates={{"sum",numeric,{integer_expression(7)},false,{}}};
    child.output_schema={{1,"s",numeric,true}};child.projections={{"s",std::make_shared<const BoundExpression>(aggregate)}};
    NativeQueryBlock root;root.subqueries={{NativeQuerySubqueryKind::Scalar,1,{}}};root.output_schema={{1,"v",{LogicalTypeId::Double},true}};root.projections={{"v",std::make_shared<const BoundExpression>(coalesce)}};
    subquery.native_blocks={child,root};const auto subquery_plan=admitted_scalar_query(connection,decode_native_query(encode_native_query(subquery)));
    check(value_of(subquery_plan)->exists([](const c::Expression::Ptr &node){const auto exp=planning_cast<const c::Exp>(node);return exp && exp->child()->data_type()==d::LogicalType::HUGEINT;}),"EXP binds the actual SUM scalar-subquery type without inserting a public NUMERIC bridge or compiling its child");
    const auto boundary=planning_cast<const c::Cast>(value_of(admitted_scalar_query(connection,query_for(cast_expression(call({integer_expression(9)}),{LogicalTypeId::Decimal,9,2})))));
    check(boundary && planning_cast<const c::Exp>(boundary->child()) && boundary->child()->data_type()==d::LogicalType::DOUBLE,"EXP explicit public Decimal Cast preserves the inner DOUBLE computation");
    rejects([&]{(void)admitted_scalar_query(connection,query_for(call({integer_expression(9)},numeric)));},"scalar type disagrees with PG descriptor");
    rejects([&]{(void)admitted_scalar_query(connection,query_for(call({})));},"arity");
    rejects([&]{(void)admitted_scalar_query(connection,query_for(call({integer_expression(1),integer_expression(2)})));},"arity");
    rejects([&]{(void)admitted_scalar_query(connection,query_for(call({text("9")})));},"numeric input family");
}
void cbrt_lp_ingress(d::Connection &connection) {
    const auto text=[](const std::string &value) -> Expression {
        BoundExpression literal{ExpressionKind::TextLiteral,{LogicalTypeId::Varchar},false};literal.name=value;
        return std::make_shared<const BoundExpression>(literal);
    };
    const auto call=[](std::vector<Expression> args,LogicalType type=LogicalType{LogicalTypeId::Double}) -> Expression {
        BoundExpression value{ExpressionKind::Scalar,type,true};value.name="cbrt";value.children=std::move(args);
        return std::make_shared<const BoundExpression>(value);
    };
    const auto query_for=[](Expression expression) {
        NativeQuery query;query.native_root=1;query.relational=LogicalPlan{};query.native_blocks.emplace_back();
        test::query_outputs(query,{{"v",expression}});return decode_native_query(encode_native_query(query));
    };
    const auto value_of=[](const c::LogicalPlan::Ptr &plan) {
        return planning_cast<const c::Alias>(planning_cast<const c::Project>(plan)->project_list()[0])->child();
    };
    struct Case {Expression input;std::string sql;};
    const std::vector<Case> cases{
        {integer_expression(-27),"-27::BIGINT"},
        {cast_expression(integer_expression(9),{LogicalTypeId::Integer}),"9::INTEGER"},
        {cast_expression(text("-27.0"),{LogicalTypeId::Decimal,9,2}),"-27.0::DECIMAL(9,2)"},
        {cast_expression(text("99999999999999999999999999999999999.99"),{LogicalTypeId::Decimal,38,2}),"99999999999999999999999999999999999.99::DECIMAL(38,2)"},
        {cast_expression(text("-27.0"),{LogicalTypeId::Float}),"-27.0::FLOAT"},
        {cast_expression(text("-0.0"),{LogicalTypeId::Double}),"'-0.0'::DOUBLE"},
        {cast_expression(text("NaN"),{LogicalTypeId::Double}),"'NaN'::DOUBLE"},
        {cast_expression(text("Infinity"),{LogicalTypeId::Double}),"'Infinity'::DOUBLE"},
        {cast_expression(text("-Infinity"),{LogicalTypeId::Double}),"'-Infinity'::DOUBLE"},
        {cast_expression(text("-1.0"),{LogicalTypeId::Double}),"-1.0::DOUBLE"},
        {null_expression({LogicalTypeId::Double}),"NULL::DOUBLE"}};
    for(bool ieee:{true,false}) {
        d::DuckDB isolated(nullptr);d::Connection environment(isolated);
        auto setting=environment.Query(std::string("SET ieee_floating_point_ops=")+(ieee?"true":"false"));check(!setting->HasError(),"CBRT fixture selects native IEEE mode");
        for(const auto &item:cases) {
            auto reference=environment.Query("SELECT cbrt("+item.sql+")");check(!reference->HasError(),"CBRT native SQL handles negative and nonfinite arguments in both modes");
            const auto plan=admitted_scalar_query(environment,query_for(call({item.input})));
            validate_native_optimizer_read_plan(environment,plan,c::OptimizerReadPhase::After);const auto cbrt=planning_cast<const c::Cbrt>(value_of(plan));
            check(cbrt && cbrt->binding_matches_input() && cbrt->func_name()=="cbrt" && planning_cast<const c::Cbrt>(cbrt->clone()) &&
                cbrt->data_type()==d::LogicalType::DOUBLE && cbrt->child()->data_type()==decode_duckdb_type(item.input->type),"CBRT retains the standard node, original input and native DOUBLE signature through clone");
            CatalystExpressionCompiler compiler(environment,c::AttributeSeq({}));
            const auto chunk=reference->Fetch();const auto expected=chunk->GetValue(0,0),actual=compiler.evaluate_constant(cbrt);
            check(actual.type()==expected.type() && actual.IsNull()==expected.IsNull() && (actual.IsNull() ||
                (std::isnan(expected.GetValue<double>())?std::isnan(actual.GetValue<double>()):actual.GetValue<double>()==expected.GetValue<double>())),"CBRT values, NULL, nonfinite results and negative inputs match native SQL");
            if(!actual.IsNull() && actual.GetValue<double>()==0)check(std::signbit(actual.GetValue<double>())==std::signbit(expected.GetValue<double>()),"CBRT preserves native signed zero");
        }
        const auto frozen=value_of(admitted_scalar_query(environment,query_for(call({integer_expression(9)}))));
        setting=environment.Query(std::string("SET ieee_floating_point_ops=")+(ieee?"false":"true"));check(!setting->HasError(),"CBRT fixture changes IEEE mode after binding");
        rejects([&]{(void)CatalystExpressionCompiler(environment,c::AttributeSeq({})).evaluate_constant(frozen);},"IEEE binding environment changed");
    }
    auto query=test::scan_query_fixture("cbrt_source",TableDefinition({},{{1,"d",{LogicalTypeId::Decimal,9,2},true},{2,"b",{LogicalTypeId::BigInt},true}}));
    const auto operand=test::query_column(query,1,"d");test::query_outputs(query,{{"v",call({operand})}});
    const auto plan=admitted_scalar_query(connection,query);const auto cbrt=planning_cast<const c::Cbrt>(value_of(plan));
    check(cbrt && cbrt->references().size()==1 && !cbrt->foldable(),"CBRT retains its dynamic Decimal input");
    check(CatalystExpressionCompiler(connection,c::AttributeSeq(planning_cast<const c::Project>(plan)->child()->output())).compile(cbrt)->GetReturnType()==d::LogicalType::DOUBLE,"CBRT reuses the existing native compiler");
    BoundExpression coalesce{ExpressionKind::Coalesce,{LogicalTypeId::Double},true};coalesce.children={call({operand}),test::query_column(query,1,"b")};
    auto mixed=query;test::query_outputs(mixed,{{"v",std::make_shared<const BoundExpression>(coalesce)}});
    check(value_of(admitted_scalar_query(connection,mixed))->data_type()==d::LogicalType::DOUBLE,"CBRT computed DOUBLE participates in common-type merging");
    const LogicalType numeric{LogicalTypeId::Decimal,38,0};
    BoundExpression aggregate{ExpressionKind::Scalar,numeric,true};aggregate.name="__lemo_native_aggregate";aggregate.integer=1;
    BoundExpression scalar{ExpressionKind::Scalar,numeric,true};scalar.name="__lemo_native_subquery";scalar.integer=1;
    coalesce.children={call({std::make_shared<const BoundExpression>(scalar)}),integer_expression(7)};
    NativeQuery subquery;subquery.native_root=2;subquery.relational=LogicalPlan{};
    NativeQueryBlock child;child.parent=2;child.aggregation=true;child.aggregates={{"sum",numeric,{integer_expression(7)},false,{}}};
    child.output_schema={{1,"s",numeric,true}};child.projections={{"s",std::make_shared<const BoundExpression>(aggregate)}};
    NativeQueryBlock root;root.subqueries={{NativeQuerySubqueryKind::Scalar,1,{}}};root.output_schema={{1,"v",{LogicalTypeId::Double},true}};root.projections={{"v",std::make_shared<const BoundExpression>(coalesce)}};
    subquery.native_blocks={child,root};const auto subquery_plan=admitted_scalar_query(connection,decode_native_query(encode_native_query(subquery)));
    check(value_of(subquery_plan)->exists([](const c::Expression::Ptr &node){const auto cbrt=planning_cast<const c::Cbrt>(node);return cbrt && cbrt->child()->data_type()==d::LogicalType::HUGEINT;}),"CBRT binds the actual SUM scalar-subquery type without inserting a public NUMERIC bridge or compiling its child");
    const auto boundary=planning_cast<const c::Cast>(value_of(admitted_scalar_query(connection,query_for(cast_expression(call({integer_expression(9)}),{LogicalTypeId::Decimal,9,2})))));
    check(boundary && planning_cast<const c::Cbrt>(boundary->child()) && boundary->child()->data_type()==d::LogicalType::DOUBLE,"CBRT explicit public Decimal Cast preserves the inner DOUBLE computation");
    rejects([&]{(void)admitted_scalar_query(connection,query_for(call({integer_expression(9)},numeric)));},"scalar type disagrees with PG descriptor");
    rejects([&]{(void)admitted_scalar_query(connection,query_for(call({})));},"arity");
    rejects([&]{(void)admitted_scalar_query(connection,query_for(call({integer_expression(1),integer_expression(2)})));},"arity");
    rejects([&]{(void)admitted_scalar_query(connection,query_for(call({text("9")})));},"numeric input family");
}
void power_lp_ingress(d::Connection &connection) {
    for(const auto *alias:{"power","pow"}) {
        const auto text=[](const std::string &value) -> Expression {
            BoundExpression literal{ExpressionKind::TextLiteral,{LogicalTypeId::Varchar},false};literal.name=value;
            return std::make_shared<const BoundExpression>(literal);
        };
        const auto number=[&](const std::string &value) {return cast_expression(text(value),{LogicalTypeId::Double});};
        const auto call=[alias](std::vector<Expression> args,LogicalType type=LogicalType{LogicalTypeId::Double}) -> Expression {
            BoundExpression value{ExpressionKind::Scalar,type,true};value.name=alias;value.children=std::move(args);
            return std::make_shared<const BoundExpression>(value);
        };
        const auto query_for=[](Expression expression) {
            NativeQuery query;query.native_root=1;query.relational=LogicalPlan{};query.native_blocks.emplace_back();
            test::query_outputs(query,{{"v",expression}});return decode_native_query(encode_native_query(query));
        };
        const auto value_of=[](const c::LogicalPlan::Ptr &plan) {
            return planning_cast<const c::Alias>(planning_cast<const c::Project>(plan)->project_list()[0])->child();
        };
        struct Case {std::string base,exponent;};
        const std::vector<Case> cases{{"2","3"},{"3","2"},{"2","-2"},{"0","-2"},{"0","0"},
            {"-2","3"},{"-2","0.5"},{"'-0.0'","-3"},{"'-0.0'","3"},
            {"'NaN'","0"},{"1","'NaN'"},{"'Infinity'","-1"},{"2","'Infinity'"}};
        for(bool ieee:{true,false}) {
            d::DuckDB isolated(nullptr);d::Connection environment(isolated);
            auto setting=environment.Query(std::string("SET ieee_floating_point_ops=")+(ieee?"true":"false"));check(!setting->HasError(),"POWER/POW selects native IEEE mode");
            for(const auto &item:cases) {
                auto unquote=[](const std::string &value) {return value.front()=='\''?value.substr(1,value.size()-2):value;};
                auto reference=environment.Query(std::string("SELECT ")+alias+"("+item.base+"::DOUBLE,"+item.exponent+"::DOUBLE)");
                const auto plan=admitted_scalar_query(environment,query_for(call({number(unquote(item.base)),number(unquote(item.exponent))})));
                validate_native_optimizer_read_plan(environment,plan,c::OptimizerReadPhase::After);
                const auto power=planning_cast<const c::Pow>(value_of(plan));
                check(power && power->binding_matches_input() && power->data_type()==d::LogicalType::DOUBLE && power->pretty_name()==alias &&
                    planning_cast<const c::Pow>(power->clone())->pretty_name()==alias &&
                    planning_cast<const c::Pow>(power->clone())->binding_matches_input(),"POWER/POW retains the standard base,exponent node and binding through clone");
                CatalystExpressionCompiler compiler(environment,c::AttributeSeq({}));
                if(reference->HasError()) {
                    check(!ieee,"POWER/POW native domain errors require non-IEEE mode");
                    rejects([&]{(void)compiler.evaluate_constant(power);},"zero raised to a negative power");continue;
                }
                const auto chunk=reference->Fetch();const auto expected=chunk->GetValue(0,0),actual=compiler.evaluate_constant(power);
                check(actual.type()==expected.type() && (std::isnan(expected.GetValue<double>())?std::isnan(actual.GetValue<double>()):actual.GetValue<double>()==expected.GetValue<double>()),"POWER/POW preserves native argument order, values and nonfinite behavior");
                if(actual.GetValue<double>()==0)check(std::signbit(actual.GetValue<double>())==std::signbit(expected.GetValue<double>()),"POWER/POW preserves native signed zero");
            }
            for(bool null_base:{true,false}) {
                const auto failing=number("invalid-power-argument");
                const auto null=null_expression({LogicalTypeId::Double});
                const auto node=value_of(admitted_scalar_query(environment,query_for(call(null_base?std::vector<Expression>{null,failing}:std::vector<Expression>{failing,null}))));
                auto reference=environment.Query(null_base?"SELECT pow(NULL::DOUBLE,CAST('invalid-power-argument' AS DOUBLE))":"SELECT pow(CAST('invalid-power-argument' AS DOUBLE),NULL::DOUBLE)");
                check(!reference->HasError() && reference->Fetch()->GetValue(0,0).IsNull(),"native binder prunes either constant-NULL POWER/POW argument");
                CatalystExpressionCompiler compiler(environment,c::AttributeSeq({}));
                check(compiler.compile(node)->GetExpressionClass()==d::ExpressionClass::BOUND_CONSTANT && compiler.evaluate_constant(node).IsNull(),"POWER/POW binds actual arguments before execution and retains native NULL pruning");
                auto changed=planning_cast<const c::Pow>(node->with_new_children({
                    value_of(admitted_scalar_query(environment,query_for(number("2")))),
                    value_of(admitted_scalar_query(environment,query_for(number("64"))))}));
                check(changed && changed->binding_matches_input() && compiler.evaluate_constant(changed).GetValue<double>()==18446744073709551616.0,"same-type POWER/POW child replacement rebinds values rather than caching a NULL root");
            }
            const auto frozen=value_of(admitted_scalar_query(environment,query_for(call({integer_expression(2),integer_expression(64)}))));
            setting=environment.Query(std::string("SET ieee_floating_point_ops=")+(ieee?"false":"true"));check(!setting->HasError(),"POWER/POW changes native IEEE mode");
            rejects([&]{(void)CatalystExpressionCompiler(environment,c::AttributeSeq({})).evaluate_constant(frozen);},"IEEE binding environment changed");
        }
        auto query=test::scan_query_fixture("power_source",TableDefinition({},{{1,"base",{LogicalTypeId::Decimal,9,2},true},{2,"value",{LogicalTypeId::Float},true}}));
        test::query_outputs(query,{{"v",call({test::query_column(query,1,"base"),test::query_column(query,1,"value")})}});
        const auto plan=admitted_scalar_query(connection,query);const auto power=planning_cast<const c::Pow>(value_of(plan));
        check(power && power->references().size()==2 && power->left()->data_type()==d::LogicalType::DECIMAL(9,2) && power->right()->data_type()==d::LogicalType::FLOAT,"POWER/POW retains actual dynamic operand types and references in base,exponent order");
        check(CatalystExpressionCompiler(connection,c::AttributeSeq(planning_cast<const c::Project>(plan)->child()->output())).compile(power)->GetReturnType()==d::LogicalType::DOUBLE,"POWER/POW compiles through the existing native scalar binder");
        const LogicalType numeric{LogicalTypeId::Decimal,38,0};
        BoundExpression aggregate{ExpressionKind::Scalar,numeric,true};aggregate.name="__lemo_native_aggregate";aggregate.integer=1;
        BoundExpression scalar{ExpressionKind::Scalar,numeric,true};scalar.name="__lemo_native_subquery";scalar.integer=1;
        NativeQuery subquery;subquery.native_root=2;subquery.relational=LogicalPlan{};
        NativeQueryBlock child;child.parent=2;child.aggregation=true;child.aggregates={{"sum",numeric,{integer_expression(64)},false,{}}};
        child.output_schema={{1,"s",numeric,true}};child.projections={{"s",std::make_shared<const BoundExpression>(aggregate)}};
        NativeQueryBlock root;root.subqueries={{NativeQuerySubqueryKind::Scalar,1,{}}};root.output_schema={{1,"v",{LogicalTypeId::Double},true}};
        root.projections={{"v",call({integer_expression(2),std::make_shared<const BoundExpression>(scalar)})}};subquery.native_blocks={child,root};
        const auto nested=planning_cast<const c::Pow>(value_of(admitted_scalar_query(connection,decode_native_query(encode_native_query(subquery)))));
        check(nested && nested->right()->data_type()==d::LogicalType::HUGEINT,"POWER/POW binds the real SUM subquery type without public NUMERIC narrowing or premature compilation");
        const auto boundary=planning_cast<const c::Cast>(value_of(admitted_scalar_query(connection,query_for(cast_expression(call({integer_expression(2),integer_expression(64)}),{LogicalTypeId::Decimal,9,2})))));
        check(boundary && planning_cast<const c::Pow>(boundary->child()) && boundary->child()->data_type()==d::LogicalType::DOUBLE,"POWER/POW retains explicit public Cast outside native DOUBLE computation");
        rejects([&]{(void)admitted_scalar_query(connection,query_for(call({integer_expression(2),integer_expression(64)},numeric)));},"scalar type disagrees with PG descriptor");
        rejects([&]{(void)admitted_scalar_query(connection,query_for(call({integer_expression(2),text("64")})));},"numeric input family");
        rejects([&]{(void)admitted_scalar_query(connection,query_for(call({text("2"),integer_expression(64)})));},"numeric input family");
        rejects([&]{(void)admitted_scalar_query(connection,query_for(call({integer_expression(2)})));},"arity");
        rejects([&]{(void)admitted_scalar_query(connection,query_for(call({integer_expression(2),integer_expression(3),integer_expression(4)})));},"arity");
    }
}
void logarithm_lp_ingress(d::Connection &connection) {
    const auto text=[](const std::string &value) -> Expression {
        BoundExpression literal{ExpressionKind::TextLiteral,{LogicalTypeId::Varchar},false};literal.name=value;
        return std::make_shared<const BoundExpression>(literal);
    };
    const auto number=[&](const std::string &value) {return cast_expression(text(value),{LogicalTypeId::Double});};
    const auto call=[](std::vector<Expression> args,LogicalType type=LogicalType{LogicalTypeId::Double}) -> Expression {
        BoundExpression value{ExpressionKind::Scalar,type,true};value.name="log";value.children=std::move(args);
        return std::make_shared<const BoundExpression>(value);
    };
    const auto query_for=[](Expression expression) {
        NativeQuery query;query.native_root=1;query.relational=LogicalPlan{};query.native_blocks.emplace_back();
        test::query_outputs(query,{{"v",expression}});return decode_native_query(encode_native_query(query));
    };
    const auto value_of=[](const c::LogicalPlan::Ptr &plan) {
        return planning_cast<const c::Alias>(planning_cast<const c::Project>(plan)->project_list()[0])->child();
    };
    struct Case {std::string base,value;};
    const std::vector<Case> cases{{"2","64"},{"64","2"},{"0.5","64"},{"1","64"},{"0","64"},
        {"-1","64"},{"2","0"},{"2","-1"},{"2","1"},{"'-0.0'","64"},{"2","'-0.0'"},
        {"'NaN'","64"},{"2","'NaN'"},{"'Infinity'","64"},{"2","'Infinity'"},{"2","'-Infinity'"}};
    for(bool ieee:{true,false}) {
        d::DuckDB isolated(nullptr);d::Connection environment(isolated);
        auto setting=environment.Query(std::string("SET ieee_floating_point_ops=")+(ieee?"true":"false"));check(!setting->HasError(),"binary LOG selects native IEEE mode");
        for(const auto &item:cases) {
            auto unquote=[](const std::string &value) {return value.front()=='\''?value.substr(1,value.size()-2):value;};
            auto reference=environment.Query("SELECT log("+item.base+"::DOUBLE,"+item.value+"::DOUBLE)");
            const auto plan=admitted_scalar_query(environment,query_for(call({number(unquote(item.base)),number(unquote(item.value))})));
            validate_native_optimizer_read_plan(environment,plan,c::OptimizerReadPhase::After);
            const auto logarithm=planning_cast<const c::Logarithm>(value_of(plan));
            check(logarithm && !logarithm->natural_log() && logarithm->binding_matches_input() && logarithm->data_type()==d::LogicalType::DOUBLE &&
                planning_cast<const c::Logarithm>(logarithm->clone())->binding_matches_input(),"binary LOG retains the standard base,value node and binding through clone");
            CatalystExpressionCompiler compiler(environment,c::AttributeSeq({}));
            if(reference->HasError()) {
                check(!ieee,"binary LOG native domain errors require non-IEEE mode");
                rejects([&]{(void)compiler.evaluate_constant(logarithm);},item.base=="1"?"division by zero":"cannot take logarithm");continue;
            }
            const auto chunk=reference->Fetch();const auto expected=chunk->GetValue(0,0),actual=compiler.evaluate_constant(logarithm);
            check(actual.type()==expected.type() && (std::isnan(expected.GetValue<double>())?std::isnan(actual.GetValue<double>()):actual.GetValue<double>()==expected.GetValue<double>()),"binary LOG preserves native argument order, values and nonfinite behavior");
            if(actual.GetValue<double>()==0)check(std::signbit(actual.GetValue<double>())==std::signbit(expected.GetValue<double>()),"binary LOG preserves native signed zero");
        }
        for(bool null_base:{true,false}) {
            const auto failing=number("invalid-log-argument");
            const auto null=null_expression({LogicalTypeId::Double});
            const auto node=value_of(admitted_scalar_query(environment,query_for(call(null_base?std::vector<Expression>{null,failing}:std::vector<Expression>{failing,null}))));
            auto reference=environment.Query(null_base?"SELECT log(NULL::DOUBLE,CAST('invalid-log-argument' AS DOUBLE))":"SELECT log(CAST('invalid-log-argument' AS DOUBLE),NULL::DOUBLE)");
            check(!reference->HasError() && reference->Fetch()->GetValue(0,0).IsNull(),"native binder prunes either constant-NULL LOG argument");
            CatalystExpressionCompiler compiler(environment,c::AttributeSeq({}));
            check(compiler.compile(node)->GetExpressionClass()==d::ExpressionClass::BOUND_CONSTANT && compiler.evaluate_constant(node).IsNull(),"LOG binds actual arguments before execution and retains native NULL pruning");
            auto changed=planning_cast<const c::Logarithm>(node->with_new_children({
                    value_of(admitted_scalar_query(environment,query_for(number("2")))),
                    value_of(admitted_scalar_query(environment,query_for(number("64"))))}));
            check(changed && changed->binding_matches_input() && compiler.evaluate_constant(changed).GetValue<double>()==6,"same-type LOG child replacement rebinds values rather than caching a NULL root");
        }
        const auto frozen=value_of(admitted_scalar_query(environment,query_for(call({integer_expression(2),integer_expression(64)}))));
        setting=environment.Query(std::string("SET ieee_floating_point_ops=")+(ieee?"false":"true"));check(!setting->HasError(),"binary LOG changes native IEEE mode");
        rejects([&]{(void)CatalystExpressionCompiler(environment,c::AttributeSeq({})).evaluate_constant(frozen);},"IEEE binding environment changed");
    }
    auto query=test::scan_query_fixture("logarithm_source",TableDefinition({},{{1,"base",{LogicalTypeId::Decimal,9,2},true},{2,"value",{LogicalTypeId::Float},true}}));
    test::query_outputs(query,{{"v",call({test::query_column(query,1,"base"),test::query_column(query,1,"value")})}});
    const auto plan=admitted_scalar_query(connection,query);const auto logarithm=planning_cast<const c::Logarithm>(value_of(plan));
    check(logarithm && logarithm->references().size()==2 && logarithm->left()->data_type()==d::LogicalType::DECIMAL(9,2) && logarithm->right()->data_type()==d::LogicalType::FLOAT,"LOG retains actual dynamic operand types and references in base,value order");
    check(CatalystExpressionCompiler(connection,c::AttributeSeq(planning_cast<const c::Project>(plan)->child()->output())).compile(logarithm)->GetReturnType()==d::LogicalType::DOUBLE,"binary LOG compiles through the existing native scalar binder");
    const LogicalType numeric{LogicalTypeId::Decimal,38,0};
    BoundExpression aggregate{ExpressionKind::Scalar,numeric,true};aggregate.name="__lemo_native_aggregate";aggregate.integer=1;
    BoundExpression scalar{ExpressionKind::Scalar,numeric,true};scalar.name="__lemo_native_subquery";scalar.integer=1;
    NativeQuery subquery;subquery.native_root=2;subquery.relational=LogicalPlan{};
    NativeQueryBlock child;child.parent=2;child.aggregation=true;child.aggregates={{"sum",numeric,{integer_expression(64)},false,{}}};
    child.output_schema={{1,"s",numeric,true}};child.projections={{"s",std::make_shared<const BoundExpression>(aggregate)}};
    NativeQueryBlock root;root.subqueries={{NativeQuerySubqueryKind::Scalar,1,{}}};root.output_schema={{1,"v",{LogicalTypeId::Double},true}};
    root.projections={{"v",call({integer_expression(2),std::make_shared<const BoundExpression>(scalar)})}};subquery.native_blocks={child,root};
    const auto nested=planning_cast<const c::Logarithm>(value_of(admitted_scalar_query(connection,decode_native_query(encode_native_query(subquery)))));
    check(nested && nested->right()->data_type()==d::LogicalType::HUGEINT,"binary LOG binds the real SUM subquery type without public NUMERIC narrowing or premature compilation");
    const auto boundary=planning_cast<const c::Cast>(value_of(admitted_scalar_query(connection,query_for(cast_expression(call({integer_expression(2),integer_expression(64)}),{LogicalTypeId::Decimal,9,2})))));
    check(boundary && planning_cast<const c::Logarithm>(boundary->child()) && boundary->child()->data_type()==d::LogicalType::DOUBLE,"binary LOG retains explicit public Cast outside native DOUBLE computation");
    rejects([&]{(void)admitted_scalar_query(connection,query_for(call({integer_expression(2),integer_expression(64)},numeric)));},"scalar type disagrees with PG descriptor");
    rejects([&]{(void)admitted_scalar_query(connection,query_for(call({integer_expression(2),text("64")})));},"numeric input family");
    rejects([&]{(void)admitted_scalar_query(connection,query_for(call({text("2"),integer_expression(64)})));},"numeric input family");
}
void log10_lp_ingress(d::Connection &connection) {
    for(const auto *alias:{"log","log10"}) {
        const auto text=[](const std::string &value) -> Expression {
            BoundExpression literal{ExpressionKind::TextLiteral,{LogicalTypeId::Varchar},false};literal.name=value;
            return std::make_shared<const BoundExpression>(literal);
        };
        const auto call=[alias](std::vector<Expression> args,LogicalType type=LogicalType{LogicalTypeId::Double}) -> Expression {
            BoundExpression value{ExpressionKind::Scalar,type,true};value.name=alias;value.children=std::move(args);
            return std::make_shared<const BoundExpression>(value);
        };
        const auto query_for=[](Expression expression) {
            NativeQuery query;query.native_root=1;query.relational=LogicalPlan{};query.native_blocks.emplace_back();
            test::query_outputs(query,{{"v",expression}});return decode_native_query(encode_native_query(query));
        };
        const auto value_of=[](const c::LogicalPlan::Ptr &plan) {
            return planning_cast<const c::Alias>(planning_cast<const c::Project>(plan)->project_list()[0])->child();
        };
        struct Case {Expression input;std::string sql;};
        const std::vector<Case> cases{
            {integer_expression(1),"1::BIGINT"},
            {cast_expression(text("0.0"),{LogicalTypeId::Double}),"0.0::DOUBLE"},
            {cast_expression(text("0.00000000000000000001"),{LogicalTypeId::Decimal,38,20}),"0.00000000000000000001::DECIMAL(38,20)"},
            {cast_expression(integer_expression(9),{LogicalTypeId::Integer}),"9::INTEGER"},
            {cast_expression(text("2.25"),{LogicalTypeId::Decimal,9,2}),"2.25::DECIMAL(9,2)"},
            {cast_expression(text("99999999999999999999999999999999999.99"),{LogicalTypeId::Decimal,38,2}),"99999999999999999999999999999999999.99::DECIMAL(38,2)"},
            {cast_expression(text("2.25"),{LogicalTypeId::Float}),"2.25::FLOAT"},
            {cast_expression(text("-0.0"),{LogicalTypeId::Double}),"'-0.0'::DOUBLE"},
            {cast_expression(text("NaN"),{LogicalTypeId::Double}),"'NaN'::DOUBLE"},
            {cast_expression(text("Infinity"),{LogicalTypeId::Double}),"'Infinity'::DOUBLE"},
            {cast_expression(text("-Infinity"),{LogicalTypeId::Double}),"'-Infinity'::DOUBLE"},
            {cast_expression(text("-1.0"),{LogicalTypeId::Double}),"-1.0::DOUBLE"},
            {null_expression({LogicalTypeId::Double}),"NULL::DOUBLE"}};
        for(bool ieee:{true,false}) {
            d::DuckDB isolated(nullptr);d::Connection environment(isolated);
            auto setting=environment.Query(std::string("SET ieee_floating_point_ops=")+(ieee?"true":"false"));check(!setting->HasError(),"LOG/LOG10 fixture selects native IEEE mode");
            for(const auto &item:cases) {
                auto reference=environment.Query(std::string("SELECT ")+alias+"("+item.sql+")");
                const auto plan=admitted_scalar_query(environment,query_for(call({item.input})));
                validate_native_optimizer_read_plan(environment,plan,c::OptimizerReadPhase::After);const auto logarithm=planning_cast<const c::Log10>(value_of(plan));
                check(logarithm && logarithm->binding_matches_input() && logarithm->func_name()=="log10" && logarithm->pretty_name()==alias && planning_cast<const c::Log10>(logarithm->clone())->pretty_name()==alias && planning_cast<const c::Log10>(logarithm->clone()) &&
                    logarithm->data_type()==d::LogicalType::DOUBLE && logarithm->child()->data_type()==decode_duckdb_type(item.input->type),"LOG/LOG10 retains the standard node, original input and native DOUBLE signature through clone");
                CatalystExpressionCompiler compiler(environment,c::AttributeSeq({}));
                if(reference->HasError()) {
                    check(!ieee,"LOG/LOG10 domain errors belong to non-IEEE native mode");
                    rejects([&]{(void)compiler.evaluate_constant(logarithm);},"cannot take logarithm");continue;
                }
                const auto chunk=reference->Fetch();const auto expected=chunk->GetValue(0,0),actual=compiler.evaluate_constant(logarithm);
                check(actual.type()==expected.type() && actual.IsNull()==expected.IsNull() && (actual.IsNull() ||
                    (std::isnan(expected.GetValue<double>())?std::isnan(actual.GetValue<double>()):actual.GetValue<double>()==expected.GetValue<double>())),"LOG/LOG10 values, NULL, nonfinite results and domain behavior match native SQL");
                if(!actual.IsNull() && actual.GetValue<double>()==0)check(std::signbit(actual.GetValue<double>())==std::signbit(expected.GetValue<double>()),"LOG/LOG10 preserves native signed zero");
            }
            const auto frozen=value_of(admitted_scalar_query(environment,query_for(call({integer_expression(9)}))));
            setting=environment.Query(std::string("SET ieee_floating_point_ops=")+(ieee?"false":"true"));check(!setting->HasError(),"LOG/LOG10 fixture changes IEEE mode after binding");
            rejects([&]{(void)CatalystExpressionCompiler(environment,c::AttributeSeq({})).evaluate_constant(frozen);},"IEEE binding environment changed");
        }
        auto base_oracle=connection.Query("SELECT ln(2.0::DOUBLE),log10(2.0::DOUBLE)");check(!base_oracle->HasError(),"natural and base-ten log oracle binds");
        const auto bases=base_oracle->Fetch();const auto base_ten=CatalystExpressionCompiler(connection,c::AttributeSeq({})).evaluate_constant(value_of(admitted_scalar_query(connection,query_for(call({cast_expression(integer_expression(2),{LogicalTypeId::Double})})))));
        check(base_ten.GetValue<double>()==bases->GetValue(1,0).GetValue<double>() && base_ten.GetValue<double>()!=bases->GetValue(0,0).GetValue<double>(),"unary LOG/LOG10 selects base ten rather than natural LN");
        auto query=test::scan_query_fixture("log10_source",TableDefinition({},{{1,"d",{LogicalTypeId::Decimal,9,2},true},{2,"b",{LogicalTypeId::BigInt},true}}));
        const auto operand=test::query_column(query,1,"d");test::query_outputs(query,{{"v",call({operand})}});
        const auto plan=admitted_scalar_query(connection,query);const auto logarithm=planning_cast<const c::Log10>(value_of(plan));
        check(logarithm && logarithm->references().size()==1 && !logarithm->foldable(),"LOG/LOG10 retains its dynamic Decimal input");
        check(CatalystExpressionCompiler(connection,c::AttributeSeq(planning_cast<const c::Project>(plan)->child()->output())).compile(logarithm)->GetReturnType()==d::LogicalType::DOUBLE,"LOG/LOG10 reuses the existing native compiler");
        BoundExpression coalesce{ExpressionKind::Coalesce,{LogicalTypeId::Double},true};coalesce.children={call({operand}),test::query_column(query,1,"b")};
        auto mixed=query;test::query_outputs(mixed,{{"v",std::make_shared<const BoundExpression>(coalesce)}});
        check(value_of(admitted_scalar_query(connection,mixed))->data_type()==d::LogicalType::DOUBLE,"LOG/LOG10 computed DOUBLE participates in common-type merging");
        const LogicalType numeric{LogicalTypeId::Decimal,38,0};
        BoundExpression aggregate{ExpressionKind::Scalar,numeric,true};aggregate.name="__lemo_native_aggregate";aggregate.integer=1;
        BoundExpression scalar{ExpressionKind::Scalar,numeric,true};scalar.name="__lemo_native_subquery";scalar.integer=1;
        coalesce.children={call({std::make_shared<const BoundExpression>(scalar)}),integer_expression(7)};
        NativeQuery subquery;subquery.native_root=2;subquery.relational=LogicalPlan{};
        NativeQueryBlock child;child.parent=2;child.aggregation=true;child.aggregates={{"sum",numeric,{integer_expression(7)},false,{}}};
        child.output_schema={{1,"s",numeric,true}};child.projections={{"s",std::make_shared<const BoundExpression>(aggregate)}};
        NativeQueryBlock root;root.subqueries={{NativeQuerySubqueryKind::Scalar,1,{}}};root.output_schema={{1,"v",{LogicalTypeId::Double},true}};root.projections={{"v",std::make_shared<const BoundExpression>(coalesce)}};
        subquery.native_blocks={child,root};const auto subquery_plan=admitted_scalar_query(connection,decode_native_query(encode_native_query(subquery)));
        check(value_of(subquery_plan)->exists([](const c::Expression::Ptr &node){const auto logarithm=planning_cast<const c::Log10>(node);return logarithm && logarithm->child()->data_type()==d::LogicalType::HUGEINT;}),"LOG/LOG10 binds the actual SUM scalar-subquery type without inserting a public NUMERIC bridge or compiling its child");
        check(CatalystExpressionCompiler(connection,c::AttributeSeq({})).evaluate_constant(value_of(admitted_scalar_query(connection,query_for(call({cast_expression(integer_expression(100),{LogicalTypeId::Double})}))))).GetValue<double>()==2.0,"unary LOG/LOG10 keeps the fixed source example log(100)=2");
        const auto boundary=planning_cast<const c::Cast>(value_of(admitted_scalar_query(connection,query_for(cast_expression(call({integer_expression(9)}),{LogicalTypeId::Decimal,9,2})))));
        check(boundary && planning_cast<const c::Log10>(boundary->child()) && boundary->child()->data_type()==d::LogicalType::DOUBLE,"LOG/LOG10 explicit public Decimal Cast preserves the inner DOUBLE computation");
        rejects([&]{(void)admitted_scalar_query(connection,query_for(call({integer_expression(9)},numeric)));},"scalar type disagrees with PG descriptor");
        rejects([&]{(void)admitted_scalar_query(connection,query_for(call({})));},"arity");
        rejects([&]{(void)admitted_scalar_query(connection,query_for(call(std::vector<Expression>(std::string(alias)=="log"?3:2,integer_expression(2)))));},"arity");
        rejects([&]{(void)admitted_scalar_query(connection,query_for(call({text("9")})));},"numeric input family");
    }
}
void ln_lp_ingress(d::Connection &connection) {
    const auto text=[](const std::string &value) -> Expression {
        BoundExpression literal{ExpressionKind::TextLiteral,{LogicalTypeId::Varchar},false};literal.name=value;
        return std::make_shared<const BoundExpression>(literal);
    };
    const auto call=[](std::vector<Expression> args,LogicalType type=LogicalType{LogicalTypeId::Double}) -> Expression {
        BoundExpression value{ExpressionKind::Scalar,type,true};value.name="ln";value.children=std::move(args);
        return std::make_shared<const BoundExpression>(value);
    };
    const auto query_for=[](Expression expression) {
        NativeQuery query;query.native_root=1;query.relational=LogicalPlan{};query.native_blocks.emplace_back();
        test::query_outputs(query,{{"v",expression}});return decode_native_query(encode_native_query(query));
    };
    const auto value_of=[](const c::LogicalPlan::Ptr &plan) {
        return planning_cast<const c::Alias>(planning_cast<const c::Project>(plan)->project_list()[0])->child();
    };
    struct Case {Expression input;std::string sql;};
    const std::vector<Case> cases{
        {integer_expression(1),"1::BIGINT"},
        {cast_expression(text("0.0"),{LogicalTypeId::Double}),"0.0::DOUBLE"},
        {cast_expression(text("0.00000000000000000001"),{LogicalTypeId::Decimal,38,20}),"0.00000000000000000001::DECIMAL(38,20)"},
        {cast_expression(integer_expression(9),{LogicalTypeId::Integer}),"9::INTEGER"},
        {cast_expression(text("2.25"),{LogicalTypeId::Decimal,9,2}),"2.25::DECIMAL(9,2)"},
        {cast_expression(text("99999999999999999999999999999999999.99"),{LogicalTypeId::Decimal,38,2}),"99999999999999999999999999999999999.99::DECIMAL(38,2)"},
        {cast_expression(text("2.25"),{LogicalTypeId::Float}),"2.25::FLOAT"},
        {cast_expression(text("-0.0"),{LogicalTypeId::Double}),"'-0.0'::DOUBLE"},
        {cast_expression(text("NaN"),{LogicalTypeId::Double}),"'NaN'::DOUBLE"},
        {cast_expression(text("Infinity"),{LogicalTypeId::Double}),"'Infinity'::DOUBLE"},
        {cast_expression(text("-Infinity"),{LogicalTypeId::Double}),"'-Infinity'::DOUBLE"},
        {cast_expression(text("-1.0"),{LogicalTypeId::Double}),"-1.0::DOUBLE"},
        {null_expression({LogicalTypeId::Double}),"NULL::DOUBLE"}};
    for(bool ieee:{true,false}) {
        d::DuckDB isolated(nullptr);d::Connection environment(isolated);
        auto setting=environment.Query(std::string("SET ieee_floating_point_ops=")+(ieee?"true":"false"));check(!setting->HasError(),"LN fixture selects native IEEE mode");
        for(const auto &item:cases) {
            auto reference=environment.Query("SELECT ln("+item.sql+")");
            const auto plan=admitted_scalar_query(environment,query_for(call({item.input})));
            validate_native_optimizer_read_plan(environment,plan,c::OptimizerReadPhase::After);const auto ln=planning_cast<const c::Log>(value_of(plan));
            check(ln && ln->binding_matches_input() && ln->func_name()=="log" && ln->pretty_name()=="ln" && planning_cast<const c::Log>(ln->clone())->pretty_name()=="ln" && planning_cast<const c::Log>(ln->clone()) &&
                ln->data_type()==d::LogicalType::DOUBLE && ln->child()->data_type()==decode_duckdb_type(item.input->type),"LN retains the standard node, original input and native DOUBLE signature through clone");
            CatalystExpressionCompiler compiler(environment,c::AttributeSeq({}));
            if(reference->HasError()) {
                check(!ieee,"LN domain errors belong to non-IEEE native mode");
                rejects([&]{(void)compiler.evaluate_constant(ln);},"cannot take logarithm");continue;
            }
            const auto chunk=reference->Fetch();const auto expected=chunk->GetValue(0,0),actual=compiler.evaluate_constant(ln);
            check(actual.type()==expected.type() && actual.IsNull()==expected.IsNull() && (actual.IsNull() ||
                (std::isnan(expected.GetValue<double>())?std::isnan(actual.GetValue<double>()):actual.GetValue<double>()==expected.GetValue<double>())),"LN values, NULL, nonfinite results and domain behavior match native SQL");
            if(!actual.IsNull() && actual.GetValue<double>()==0)check(std::signbit(actual.GetValue<double>())==std::signbit(expected.GetValue<double>()),"LN preserves native signed zero");
        }
        const auto frozen=value_of(admitted_scalar_query(environment,query_for(call({integer_expression(9)}))));
        setting=environment.Query(std::string("SET ieee_floating_point_ops=")+(ieee?"false":"true"));check(!setting->HasError(),"LN fixture changes IEEE mode after binding");
        rejects([&]{(void)CatalystExpressionCompiler(environment,c::AttributeSeq({})).evaluate_constant(frozen);},"IEEE binding environment changed");
    }
    auto base_oracle=connection.Query("SELECT ln(2.0::DOUBLE),log10(2.0::DOUBLE)");check(!base_oracle->HasError(),"natural and base-ten log oracle binds");
    const auto bases=base_oracle->Fetch();const auto natural=CatalystExpressionCompiler(connection,c::AttributeSeq({})).evaluate_constant(value_of(admitted_scalar_query(connection,query_for(call({cast_expression(integer_expression(2),{LogicalTypeId::Double})})))));
    check(natural.GetValue<double>()==bases->GetValue(0,0).GetValue<double>() && natural.GetValue<double>()!=bases->GetValue(1,0).GetValue<double>(),"LN selects native natural log rather than DuckDB single-argument log/log10");
    auto query=test::scan_query_fixture("ln_source",TableDefinition({},{{1,"d",{LogicalTypeId::Decimal,9,2},true},{2,"b",{LogicalTypeId::BigInt},true}}));
    const auto operand=test::query_column(query,1,"d");test::query_outputs(query,{{"v",call({operand})}});
    const auto plan=admitted_scalar_query(connection,query);const auto ln=planning_cast<const c::Log>(value_of(plan));
    check(ln && ln->references().size()==1 && !ln->foldable(),"LN retains its dynamic Decimal input");
    check(CatalystExpressionCompiler(connection,c::AttributeSeq(planning_cast<const c::Project>(plan)->child()->output())).compile(ln)->GetReturnType()==d::LogicalType::DOUBLE,"LN reuses the existing native compiler");
    BoundExpression coalesce{ExpressionKind::Coalesce,{LogicalTypeId::Double},true};coalesce.children={call({operand}),test::query_column(query,1,"b")};
    auto mixed=query;test::query_outputs(mixed,{{"v",std::make_shared<const BoundExpression>(coalesce)}});
    check(value_of(admitted_scalar_query(connection,mixed))->data_type()==d::LogicalType::DOUBLE,"LN computed DOUBLE participates in common-type merging");
    const LogicalType numeric{LogicalTypeId::Decimal,38,0};
    BoundExpression aggregate{ExpressionKind::Scalar,numeric,true};aggregate.name="__lemo_native_aggregate";aggregate.integer=1;
    BoundExpression scalar{ExpressionKind::Scalar,numeric,true};scalar.name="__lemo_native_subquery";scalar.integer=1;
    coalesce.children={call({std::make_shared<const BoundExpression>(scalar)}),integer_expression(7)};
    NativeQuery subquery;subquery.native_root=2;subquery.relational=LogicalPlan{};
    NativeQueryBlock child;child.parent=2;child.aggregation=true;child.aggregates={{"sum",numeric,{integer_expression(7)},false,{}}};
    child.output_schema={{1,"s",numeric,true}};child.projections={{"s",std::make_shared<const BoundExpression>(aggregate)}};
    NativeQueryBlock root;root.subqueries={{NativeQuerySubqueryKind::Scalar,1,{}}};root.output_schema={{1,"v",{LogicalTypeId::Double},true}};root.projections={{"v",std::make_shared<const BoundExpression>(coalesce)}};
    subquery.native_blocks={child,root};const auto subquery_plan=admitted_scalar_query(connection,decode_native_query(encode_native_query(subquery)));
    check(value_of(subquery_plan)->exists([](const c::Expression::Ptr &node){const auto ln=planning_cast<const c::Log>(node);return ln && ln->child()->data_type()==d::LogicalType::HUGEINT;}),"LN binds the actual SUM scalar-subquery type without inserting a public NUMERIC bridge or compiling its child");
    const auto boundary=planning_cast<const c::Cast>(value_of(admitted_scalar_query(connection,query_for(cast_expression(call({integer_expression(9)}),{LogicalTypeId::Decimal,9,2})))));
    check(boundary && planning_cast<const c::Log>(boundary->child()) && boundary->child()->data_type()==d::LogicalType::DOUBLE,"LN explicit public Decimal Cast preserves the inner DOUBLE computation");
    rejects([&]{(void)admitted_scalar_query(connection,query_for(call({integer_expression(9)},numeric)));},"scalar type disagrees with PG descriptor");
    rejects([&]{(void)admitted_scalar_query(connection,query_for(call({})));},"arity");
    rejects([&]{(void)admitted_scalar_query(connection,query_for(call({integer_expression(1),integer_expression(2)})));},"arity");
    rejects([&]{(void)admitted_scalar_query(connection,query_for(call({text("9")})));},"numeric input family");
}
void sqrt_lp_ingress(d::Connection &connection) {
    const auto text=[](const std::string &value) -> Expression {
        BoundExpression literal{ExpressionKind::TextLiteral,{LogicalTypeId::Varchar},false};literal.name=value;
        return std::make_shared<const BoundExpression>(literal);
    };
    const auto call=[](std::vector<Expression> args,LogicalType type=LogicalType{LogicalTypeId::Double}) -> Expression {
        BoundExpression value{ExpressionKind::Scalar,type,true};value.name="sqrt";value.children=std::move(args);
        return std::make_shared<const BoundExpression>(value);
    };
    const auto query_for=[](Expression expression) {
        NativeQuery query;query.native_root=1;query.relational=LogicalPlan{};query.native_blocks.emplace_back();
        test::query_outputs(query,{{"v",expression}});return decode_native_query(encode_native_query(query));
    };
    const auto value_of=[](const c::LogicalPlan::Ptr &plan) {
        return planning_cast<const c::Alias>(planning_cast<const c::Project>(plan)->project_list()[0])->child();
    };
    struct Case {Expression input;std::string sql;};
    const std::vector<Case> cases{
        {integer_expression(9),"9::BIGINT"},
        {cast_expression(integer_expression(9),{LogicalTypeId::Integer}),"9::INTEGER"},
        {cast_expression(text("2.25"),{LogicalTypeId::Decimal,9,2}),"2.25::DECIMAL(9,2)"},
        {cast_expression(text("99999999999999999999999999999999999.99"),{LogicalTypeId::Decimal,38,2}),"99999999999999999999999999999999999.99::DECIMAL(38,2)"},
        {cast_expression(text("2.25"),{LogicalTypeId::Float}),"2.25::FLOAT"},
        {cast_expression(text("-0.0"),{LogicalTypeId::Double}),"'-0.0'::DOUBLE"},
        {cast_expression(text("NaN"),{LogicalTypeId::Double}),"'NaN'::DOUBLE"},
        {cast_expression(text("Infinity"),{LogicalTypeId::Double}),"'Infinity'::DOUBLE"},
        {cast_expression(text("-Infinity"),{LogicalTypeId::Double}),"'-Infinity'::DOUBLE"},
        {cast_expression(text("-1.0"),{LogicalTypeId::Double}),"-1.0::DOUBLE"},
        {null_expression({LogicalTypeId::Double}),"NULL::DOUBLE"}};
    for(bool ieee:{true,false}) {
        d::DuckDB isolated(nullptr);d::Connection environment(isolated);
        auto setting=environment.Query(std::string("SET ieee_floating_point_ops=")+(ieee?"true":"false"));check(!setting->HasError(),"SQRT fixture selects native IEEE mode");
        for(const auto &item:cases) {
            auto reference=environment.Query("SELECT sqrt("+item.sql+")");
            const auto plan=admitted_scalar_query(environment,query_for(call({item.input})));
            validate_native_optimizer_read_plan(environment,plan,c::OptimizerReadPhase::After);const auto sqrt=planning_cast<const c::Sqrt>(value_of(plan));
            check(sqrt && sqrt->binding_matches_input() && sqrt->func_name()=="sqrt" && planning_cast<const c::Sqrt>(sqrt->clone()) &&
                sqrt->data_type()==d::LogicalType::DOUBLE && sqrt->child()->data_type()==decode_duckdb_type(item.input->type),"SQRT retains the standard node, original input and native DOUBLE signature through clone");
            CatalystExpressionCompiler compiler(environment,c::AttributeSeq({}));
            if(reference->HasError()) {
                check(!ieee,"SQRT domain errors belong to non-IEEE native mode");
                rejects([&]{(void)compiler.evaluate_constant(sqrt);},"negative number");continue;
            }
            const auto chunk=reference->Fetch();const auto expected=chunk->GetValue(0,0),actual=compiler.evaluate_constant(sqrt);
            check(actual.type()==expected.type() && actual.IsNull()==expected.IsNull() && (actual.IsNull() ||
                (std::isnan(expected.GetValue<double>())?std::isnan(actual.GetValue<double>()):actual.GetValue<double>()==expected.GetValue<double>())),"SQRT values, NULL, nonfinite results and domain behavior match native SQL");
            if(!actual.IsNull() && actual.GetValue<double>()==0)check(std::signbit(actual.GetValue<double>())==std::signbit(expected.GetValue<double>()),"SQRT preserves native signed zero");
        }
        const auto frozen=value_of(admitted_scalar_query(environment,query_for(call({integer_expression(9)}))));
        setting=environment.Query(std::string("SET ieee_floating_point_ops=")+(ieee?"false":"true"));check(!setting->HasError(),"SQRT fixture changes IEEE mode after binding");
        rejects([&]{(void)CatalystExpressionCompiler(environment,c::AttributeSeq({})).evaluate_constant(frozen);},"IEEE binding environment changed");
    }
    auto query=test::scan_query_fixture("sqrt_source",TableDefinition({},{{1,"d",{LogicalTypeId::Decimal,9,2},true},{2,"b",{LogicalTypeId::BigInt},true}}));
    const auto operand=test::query_column(query,1,"d");test::query_outputs(query,{{"v",call({operand})}});
    const auto plan=admitted_scalar_query(connection,query);const auto sqrt=planning_cast<const c::Sqrt>(value_of(plan));
    check(sqrt && sqrt->references().size()==1 && !sqrt->foldable(),"SQRT retains its dynamic Decimal input");
    check(CatalystExpressionCompiler(connection,c::AttributeSeq(planning_cast<const c::Project>(plan)->child()->output())).compile(sqrt)->GetReturnType()==d::LogicalType::DOUBLE,"SQRT reuses the existing native compiler");
    BoundExpression coalesce{ExpressionKind::Coalesce,{LogicalTypeId::Double},true};coalesce.children={call({operand}),test::query_column(query,1,"b")};
    auto mixed=query;test::query_outputs(mixed,{{"v",std::make_shared<const BoundExpression>(coalesce)}});
    check(value_of(admitted_scalar_query(connection,mixed))->data_type()==d::LogicalType::DOUBLE,"SQRT computed DOUBLE participates in common-type merging");
    const LogicalType numeric{LogicalTypeId::Decimal,38,0};
    BoundExpression aggregate{ExpressionKind::Scalar,numeric,true};aggregate.name="__lemo_native_aggregate";aggregate.integer=1;
    BoundExpression scalar{ExpressionKind::Scalar,numeric,true};scalar.name="__lemo_native_subquery";scalar.integer=1;
    coalesce.children={call({std::make_shared<const BoundExpression>(scalar)}),integer_expression(7)};
    NativeQuery subquery;subquery.native_root=2;subquery.relational=LogicalPlan{};
    NativeQueryBlock child;child.parent=2;child.aggregation=true;child.aggregates={{"sum",numeric,{integer_expression(7)},false,{}}};
    child.output_schema={{1,"s",numeric,true}};child.projections={{"s",std::make_shared<const BoundExpression>(aggregate)}};
    NativeQueryBlock root;root.subqueries={{NativeQuerySubqueryKind::Scalar,1,{}}};root.output_schema={{1,"v",{LogicalTypeId::Double},true}};root.projections={{"v",std::make_shared<const BoundExpression>(coalesce)}};
    subquery.native_blocks={child,root};const auto subquery_plan=admitted_scalar_query(connection,decode_native_query(encode_native_query(subquery)));
    check(value_of(subquery_plan)->exists([](const c::Expression::Ptr &node){const auto sqrt=planning_cast<const c::Sqrt>(node);return sqrt && sqrt->child()->data_type()==d::LogicalType::HUGEINT;}),"SQRT binds the actual SUM scalar-subquery type without inserting a public NUMERIC bridge or compiling its child");
    const auto boundary=planning_cast<const c::Cast>(value_of(admitted_scalar_query(connection,query_for(cast_expression(call({integer_expression(9)}),{LogicalTypeId::Decimal,9,2})))));
    check(boundary && planning_cast<const c::Sqrt>(boundary->child()) && boundary->child()->data_type()==d::LogicalType::DOUBLE,"SQRT explicit public Decimal Cast preserves the inner DOUBLE computation");
    rejects([&]{(void)admitted_scalar_query(connection,query_for(call({integer_expression(9)},numeric)));},"scalar type disagrees with PG descriptor");
    rejects([&]{(void)admitted_scalar_query(connection,query_for(call({})));},"arity");
    rejects([&]{(void)admitted_scalar_query(connection,query_for(call({integer_expression(1),integer_expression(2)})));},"arity");
    rejects([&]{(void)admitted_scalar_query(connection,query_for(call({text("9")})));},"numeric input family");
}
void sign_lp_ingress(d::Connection &connection) {
    const auto text=[](const std::string &value) -> Expression {
        BoundExpression literal{ExpressionKind::TextLiteral,{LogicalTypeId::Varchar},false};literal.name=value;
        return std::make_shared<const BoundExpression>(literal);
    };
    const auto call=[](std::vector<Expression> args,LogicalType type=LogicalType{LogicalTypeId::TinyInt}) -> Expression {
        BoundExpression value{ExpressionKind::Scalar,type,true};value.name="sign";value.children=std::move(args);
        return std::make_shared<const BoundExpression>(value);
    };
    const auto query_for=[](Expression expression) {
        NativeQuery query;query.native_root=1;query.relational=LogicalPlan{};query.native_blocks.emplace_back();
        test::query_outputs(query,{{"v",expression}});return decode_native_query(encode_native_query(query));
    };
    const auto value_of=[](const c::LogicalPlan::Ptr &plan) {
        return planning_cast<const c::Alias>(planning_cast<const c::Project>(plan)->project_list()[0])->child();
    };
    struct Case {Expression input;std::string sql;};
    const std::vector<Case> cases{
        {integer_expression(INT64_MIN),"'-9223372036854775808'::BIGINT"},
        {cast_expression(integer_expression(7),{LogicalTypeId::Integer}),"7::INTEGER"},
        {cast_expression(text("-1.25"),{LogicalTypeId::Decimal,9,2}),"-1.25::DECIMAL(9,2)"},
        {cast_expression(text("3.75"),{LogicalTypeId::Float}),"3.75::FLOAT"},
        {cast_expression(text("-0.0"),{LogicalTypeId::Double}),"'-0.0'::DOUBLE"},
        {cast_expression(text("NaN"),{LogicalTypeId::Double}),"'NaN'::DOUBLE"},
        {cast_expression(text("Infinity"),{LogicalTypeId::Double}),"'Infinity'::DOUBLE"},
        {cast_expression(text("-Infinity"),{LogicalTypeId::Double}),"'-Infinity'::DOUBLE"},
        {null_expression({LogicalTypeId::Double}),"NULL::DOUBLE"}};
    for(const auto &item:cases) {
        auto reference=connection.Query("SELECT sign("+item.sql+")");check(!reference->HasError(),"SIGN independent SQL oracle binds");
        const auto chunk=reference->Fetch();const auto plan=admitted_scalar_query(connection,query_for(call({item.input})));
        validate_native_optimizer_read_plan(connection,plan,c::OptimizerReadPhase::After);const auto sign=planning_cast<const c::Signum>(value_of(plan));
        check(sign && sign->binding_matches_input() && sign->data_type()==d::LogicalType::TINYINT && sign->child()->data_type()==decode_duckdb_type(item.input->type),
            "SIGN keeps standard Signum, original input and native TINYINT rather than Spark DOUBLE");
        check(sign->pretty_name()=="sign" && sign->func_name()=="signum" && planning_cast<const c::Signum>(sign->clone())->pretty_name()=="sign","SIGN display alias survives binding and clone");
        const auto actual=CatalystExpressionCompiler(connection,c::AttributeSeq({})).evaluate_constant(sign),expected=chunk->GetValue(0,0);
        check(actual.type()==expected.type() && actual.IsNull()==expected.IsNull() && (actual.IsNull() || actual.ToString()==expected.ToString()),"SIGN values, NaN, zero, infinities and NULL follow native SQL");
    }
    const auto provisional=call({integer_expression(-7)},{LogicalTypeId::SmallInt});
    const auto boundary = std::make_shared<const BoundExpression>(BoundExpression{
        ExpressionKind::Cast, {LogicalTypeId::SmallInt}, true, 0, 0, {}, {}, 0, {provisional}});
    const auto declared = planning_cast<const c::Cast>(value_of(admitted_scalar_query(connection, query_for(boundary))));
    check(declared && planning_cast<const c::Signum>(declared->child()) && declared->child()->data_type()==d::LogicalType::TINYINT && declared->data_type()==d::LogicalType::SMALLINT,
        "SIGN explicit PG SMALLINT boundary cannot overwrite inner native TINYINT");
    rejects([&]{(void)admitted_scalar_query(connection,query_for(provisional));},"expression type disagrees with PG output");
    rejects([&]{(void)admitted_scalar_query(connection,query_for(call({integer_expression(7)},{LogicalTypeId::Integer})));},"scalar type disagrees with PG descriptor");
    auto query=test::scan_query_fixture("sign_source",TableDefinition({},{{1,"d",{LogicalTypeId::Double},true},{2,"b",{LogicalTypeId::BigInt},true}}));
    const auto sign_call=call({test::query_column(query,1,"d")}),wide=test::query_column(query,1,"b");
    test::query_outputs(query,{{"v",sign_call}});const auto plan=admitted_scalar_query(connection,query);
    const auto sign=planning_cast<const c::Signum>(value_of(plan));check(sign && sign->references().size()==1 && !sign->foldable(),"SIGN retains its dynamic column");
    check(CatalystExpressionCompiler(connection,c::AttributeSeq(planning_cast<const c::Project>(plan)->child()->output())).compile(sign)->GetReturnType()==d::LogicalType::TINYINT,"SIGN reuses existing compiler");
    for(const auto *consumer:{"coalesce","case","least","greatest","in"}) {
        auto composite=query;BoundExpression value{ExpressionKind::Scalar,{LogicalTypeId::BigInt},true};value.name=consumer;value.children={sign_call,wide};
        if(value.name=="coalesce"){value.kind=ExpressionKind::Coalesce;value.name.clear();}
        if(value.name=="case") {
            value.kind=ExpressionKind::Case;value.name.clear();
            value.children={std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::BooleanLiteral,{LogicalTypeId::Boolean},false,0,0,{},"",1}),sign_call,wide};
        }
        if(value.name=="in")value.type={LogicalTypeId::Boolean};
        test::query_outputs(composite,{{"v",std::make_shared<const BoundExpression>(value)}});
        const auto composite_plan=admitted_scalar_query(connection,decode_native_query(encode_native_query(composite)));
        validate_native_optimizer_read_plan(connection, with_admitted_scan_fixture(composite_plan), c::OptimizerReadPhase::After);
        check(value_of(composite_plan)->data_type()==decode_duckdb_type(value.type),"SIGN computational TINYINT participates in mixed consumers");
    }
    const LogicalType numeric{LogicalTypeId::Decimal,38,0};
    BoundExpression aggregate{ExpressionKind::Scalar,numeric,true};aggregate.name="__lemo_native_aggregate";aggregate.integer=1;
    BoundExpression scalar{ExpressionKind::Scalar,numeric,true};scalar.name="__lemo_native_subquery";scalar.integer=1;
    BoundExpression coalesce{ExpressionKind::Coalesce, {LogicalTypeId::BigInt}, true};
    coalesce.children = {call({std::make_shared<const BoundExpression>(scalar)}),
        cast_expression(integer_expression(INT64_C(2147483648)), {LogicalTypeId::BigInt})};
    NativeQuery subquery;subquery.native_root=2;subquery.relational=LogicalPlan{};
    NativeQueryBlock child;child.parent=2;child.aggregation=true;child.aggregates={{"sum",numeric,{integer_expression(7)},false,{}}};
    child.output_schema={{1,"s",numeric,true}};child.projections={{"s",std::make_shared<const BoundExpression>(aggregate)}};
    NativeQueryBlock root;root.subqueries={{NativeQuerySubqueryKind::Scalar,1,{}}};root.output_schema={{1,"v",{LogicalTypeId::BigInt},true}};root.projections={{"v",std::make_shared<const BoundExpression>(coalesce)}};
    subquery.native_blocks={child,root};const auto subquery_plan=admitted_scalar_query(connection,decode_native_query(encode_native_query(subquery)));
    check(value_of(subquery_plan)->data_type()==d::LogicalType::BIGINT && value_of(subquery_plan)->exists([](const c::Expression::Ptr &node){
        const auto sign=planning_cast<const c::Signum>(node);return sign && sign->child()->data_type()==d::LogicalType::HUGEINT;
    }),"SIGN common-type probe authenticates metadata without compiling its real SUM scalar-subquery input");
    rejects([&]{(void)admitted_scalar_query(connection,query_for(call({})));},"arity");
    rejects([&]{(void)admitted_scalar_query(connection,query_for(call({integer_expression(1),integer_expression(2)})));},"arity");
    rejects([&]{(void)admitted_scalar_query(connection,query_for(call({text("7")})));},"numeric input family");
}
void chr_lp_ingress(d::Connection &connection) {
    const auto number=[](int64_t value,LogicalType type=LogicalType{LogicalTypeId::Integer}) -> Expression {
        BoundExpression literal{ExpressionKind::Integer,type,false};literal.integer=value;
        return std::make_shared<const BoundExpression>(literal);
    };
    const auto text=[](const std::string &value) -> Expression {
        BoundExpression literal{ExpressionKind::TextLiteral,{LogicalTypeId::Varchar},false};literal.name=value;
        return std::make_shared<const BoundExpression>(literal);
    };
    const auto call=[](std::vector<Expression> args) -> Expression {
        BoundExpression value{ExpressionKind::Scalar,{LogicalTypeId::Varchar},true};value.name="chr";value.children=std::move(args);
        return std::make_shared<const BoundExpression>(std::move(value));
    };
    const auto query_for=[](Expression expression) {
        NativeQuery query;query.native_root=1;query.relational=LogicalPlan{};query.native_blocks.emplace_back();
        test::query_outputs(query,{{"v",expression}});return decode_native_query(encode_native_query(query));
    };
    const auto value_of=[](const c::LogicalPlan::Ptr &plan) {
        return planning_cast<const c::Alias>(planning_cast<const c::Project>(plan)->project_list()[0])->child();
    };
    for(int32_t value:{0,65,149,256,937,128512,1114111,-1,55296,1114112}) {
        const auto plan=admitted_scalar_query(connection,query_for(call({number(value)})));const auto expression=value_of(plan);
        validate_native_optimizer_read_plan(connection,plan,c::OptimizerReadPhase::After);
        const auto chr=planning_cast<const c::Chr>(expression);
        check(chr && chr->binding_matches_input() && chr->throwable() && chr->data_type()==d::LogicalType::VARCHAR,
            "CHR keeps its bound standard node, native VARCHAR and fallibility");
        auto reference=connection.Query("SELECT chr("+std::to_string(value)+"::INTEGER)");
        if(reference->HasError())rejects([&]{(void)CatalystExpressionCompiler(connection,c::AttributeSeq({})).evaluate_constant(expression);},"Invalid UTF8 Codepoint");
        else {
            const auto chunk=reference->Fetch();const auto actual=CatalystExpressionCompiler(connection,c::AttributeSeq({})).evaluate_constant(expression);
            check(actual.GetValue<std::string>()==chunk->GetValue(0,0).GetValue<std::string>(),"CHR Unicode and embedded NUL match native bytes without Spark low-byte truncation");
        }
    }
    const auto null_plan=admitted_scalar_query(connection,query_for(call({null_expression({LogicalTypeId::Integer})})));
    check(CatalystExpressionCompiler(connection,c::AttributeSeq({})).evaluate_constant(value_of(null_plan)).IsNull(),"CHR preserves NULL input");
    const auto literal_plan=admitted_scalar_query(connection,query_for(call({number(128512,{LogicalTypeId::BigInt})})));
    const auto literal_chr=planning_cast<const c::Chr>(value_of(literal_plan));
    check(literal_chr && planning_cast<const c::Cast>(literal_chr->child()) && literal_chr->child()->data_type()==d::LogicalType::INTEGER,
        "wide integer literal gets only the conversion admitted by native INTEGER_LITERAL rules");
    auto literal_reference=connection.Query("SELECT chr(128512)");check(!literal_reference->HasError(),"native literal CHR binds");
    const auto literal_chunk=literal_reference->Fetch();
    check(CatalystExpressionCompiler(connection,c::AttributeSeq({})).evaluate_constant(literal_chr).GetValue<std::string>()==literal_chunk->GetValue(0,0).GetValue<std::string>(),"literal conversion preserves native codepoint result");
    auto query=test::scan_query_fixture("chr_source",TableDefinition({},{{1,"n",{LogicalTypeId::Integer},true},{2,"wide",{LogicalTypeId::BigInt},true}}));
    test::query_outputs(query,{{"v",call({test::query_column(query,1,"n")})}});
    const auto plan=admitted_scalar_query(connection,query);const auto chr=planning_cast<const c::Chr>(value_of(plan));
    check(chr && chr->references().size()==1 && !chr->foldable(),"CHR retains actual input attribute");
    validate_native_optimizer_read_plan(connection, with_admitted_scan_fixture(plan), c::OptimizerReadPhase::After);
    const auto compiled=CatalystExpressionCompiler(connection,c::AttributeSeq(planning_cast<const c::Project>(plan)->child()->output())).compile(chr);
    check(compiled->GetReturnType()==d::LogicalType::VARCHAR,"dynamic CHR uses existing native compiler");
    auto wide=query;test::query_outputs(wide,{{"v",call({test::query_column(wide,1,"wide")})}});
    auto small = test::scan_query_fixture("chr_unmarked", TableDefinition({}, {{1, "n", {LogicalTypeId::SmallInt}, true}}));
    test::query_outputs(small, {{"v", call({test::query_column(small, 1, "n")})}});
    const auto unmarked = planning_cast<const c::Chr>(value_of(admitted_scalar_query(connection, small)));
    check(unmarked && unmarked->binding_matches_input() && unmarked->child()->data_type() == d::LogicalType::SMALLINT,
        "unmarked CHR retains the original SMALLINT slot for native argument preparation");
    auto wide_reference=connection.Query("SELECT chr(n) FROM (VALUES(65::BIGINT)) t(n)");check(wide_reference->HasError(),"native typed BIGINT cannot implicitly narrow for CHR");
    rejects([&]{(void)admitted_scalar_query(connection,wide);},"chr");
    rejects([&]{(void)admitted_scalar_query(connection,query_for(call({cast_expression(number(65),{LogicalTypeId::BigInt})})));},"chr");
    rejects([&]{(void)admitted_scalar_query(connection,query_for(call({number(INT64_MAX,{LogicalTypeId::BigInt})})));},"cannot bind INTEGER");
    rejects([&]{(void)admitted_scalar_query(connection,query_for(call({})));},"arity");
    rejects([&]{(void)admitted_scalar_query(connection,query_for(call({number(1),number(2)})));},"arity");
    rejects([&]{(void)admitted_scalar_query(connection,query_for(call({text("65")})));},"requires an integral input");
    BoundExpression mixed{ExpressionKind::Coalesce,{LogicalTypeId::Varchar},true};mixed.children={call({number(65)}),cast_expression(number(7),{LogicalTypeId::BigInt})};
    auto mixed_reference=connection.Query("SELECT coalesce(chr(65),7::BIGINT)");check(mixed_reference->HasError(),"computed CHR is VARCHAR, not a STRING_LITERAL");
    rejects([&]{(void)admitted_scalar_query(connection,query_for(std::make_shared<const BoundExpression>(mixed)));},"no native common result type");
    BoundExpression marker{ExpressionKind::Scalar,{LogicalTypeId::Integer},true};marker.name="__lemo_native_subquery";marker.integer=1;
    BoundExpression in{ExpressionKind::Scalar,{LogicalTypeId::Boolean},true};in.name="in";in.children={call({std::make_shared<const BoundExpression>(marker)}),text("a")};
    NativeQuery subquery;subquery.native_root=2;subquery.relational=LogicalPlan{};
    NativeQueryBlock child;child.parent=2;child.output_schema={{1,"n",{LogicalTypeId::Integer},false}};child.projections={{"n",number(97)}};
    NativeQueryBlock root;root.subqueries={{NativeQuerySubqueryKind::Scalar,1,{}}};root.output_schema={{1,"v",{LogicalTypeId::Boolean},true}};root.projections={{"v",std::make_shared<const BoundExpression>(in)}};
    subquery.native_blocks={child,root};const auto subquery_plan=admitted_scalar_query(connection,decode_native_query(encode_native_query(subquery)));
    check(value_of(subquery_plan)->data_type()==d::LogicalType::BOOLEAN && value_of(subquery_plan)->exists([](const c::Expression::Ptr &node){return bool(planning_cast<const c::ScalarSubquery>(node));}),
        "CHR metadata probe can bind IN without compiling its actual scalar-subquery child");
}
void ascii_lp_ingress(d::Connection &connection) {
    const LogicalType varchar{LogicalTypeId::Varchar};
    const auto text=[&](const std::string &value) -> Expression {
        BoundExpression literal{ExpressionKind::TextLiteral,varchar,false};literal.name=value;
        return std::make_shared<const BoundExpression>(std::move(literal));
    };
    const auto call=[](std::vector<Expression> args) -> Expression {
        BoundExpression value{ExpressionKind::Scalar,{LogicalTypeId::Integer},true};value.name="ascii";value.children=std::move(args);
        return std::make_shared<const BoundExpression>(std::move(value));
    };
    const auto query_for=[](Expression expression) {
        NativeQuery query;query.native_root=1;query.relational=LogicalPlan{};query.native_blocks.emplace_back();
        test::query_outputs(query,{{"v",expression}});return decode_native_query(encode_native_query(query));
    };
    const auto value_of=[](const c::LogicalPlan::Ptr &plan) {
        return planning_cast<const c::Alias>(planning_cast<const c::Project>(plan)->project_list()[0])->child();
    };
    for(const auto &value:std::vector<Expression>{text(""),text("ABC"),text("ΩΩ"),text("Ä"),text("🦆花"),text("ë"),null_expression(varchar)}) {
        const auto plan=admitted_scalar_query(connection,query_for(call({value})));const auto expression=value_of(plan);
        validate_native_optimizer_read_plan(connection,plan,c::OptimizerReadPhase::After);
        const auto ascii=planning_cast<const c::Ascii>(expression);
        check(ascii && ascii->binding_matches_input() && ascii->data_type()==d::LogicalType::INTEGER && ascii->nullable()==value->nullable,
            "ASCII ingress directly keeps its standard native INTEGER unary node and NULL facts");
        const auto sql=value->kind==ExpressionKind::Null?"NULL::VARCHAR":d::Value(value->name).ToSQLString();
        auto reference=connection.Query("SELECT ascii("+sql+")");check(!reference->HasError(),"ASCII reference binds");const auto chunk=reference->Fetch();
        const auto actual=CatalystExpressionCompiler(connection,c::AttributeSeq({})).evaluate_constant(expression),expected=chunk->GetValue(0,0);
        check(actual.type()==expected.type() && actual.IsNull()==expected.IsNull() && (actual.IsNull() || actual.GetValue<int32_t>()==expected.GetValue<int32_t>()),
            "ASCII first Unicode codepoint, empty and NULL results match fixed native SQL");
    }
    auto query=test::scan_query_fixture("ascii_source",TableDefinition({},{{1,"s",varchar,true},{2,"b",{LogicalTypeId::BigInt},true}}));
    test::query_outputs(query,{{"v",call({test::query_column(query,1,"s")})}});
    const auto plan=admitted_scalar_query(connection,query);const auto ascii=planning_cast<const c::Ascii>(value_of(plan));
    check(ascii && ascii->references().size()==1 && !ascii->foldable(),"ASCII retains its actual row input");
    validate_native_optimizer_read_plan(connection, with_admitted_scan_fixture(plan), c::OptimizerReadPhase::After);
    const auto fields=planning_cast<const c::Project>(plan)->child()->output();
    const auto compiled=CatalystExpressionCompiler(connection,c::AttributeSeq(fields)).compile(ascii);
    check(compiled->GetReturnType()==d::LogicalType::INTEGER,"ASCII reuses the native projection expression compiler");
    const std::string nul(1,'\0');
    const auto closed=ascii->with_new_children({planning_node<c::Literal>(d::Value(nul+"tail"))});
    const auto actual=CatalystExpressionCompiler(connection,c::AttributeSeq({})).evaluate_constant(closed);
    auto reference=connection.Query("SELECT ascii(chr(0)||'tail')");check(!reference->HasError(),"NUL ASCII oracle binds");const auto chunk=reference->Fetch();
    check(actual.GetValue<int32_t>()==chunk->GetValue(0,0).GetValue<int32_t>(),"native field beginning with NUL retains codepoint zero");
    const auto ascii_call=call({test::query_column(query,1,"s")}),wide=test::query_column(query,1,"b");
    for(const auto *consumer:{"coalesce","case","least","greatest","in"}) {
        auto composite=query;
        BoundExpression value{ExpressionKind::Scalar,{LogicalTypeId::BigInt},true};value.name=consumer;value.children={ascii_call,wide};
        if(value.name=="coalesce"){value.kind=ExpressionKind::Coalesce;value.name.clear();}
        if(value.name=="case") {
            value.kind=ExpressionKind::Case;value.name.clear();
            value.children={std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::BooleanLiteral,{LogicalTypeId::Boolean},false,0,0,{},"",1}),ascii_call,wide};
        }
        if(value.name=="in")value.type={LogicalTypeId::Boolean};
        test::query_outputs(composite,{{"v",std::make_shared<const BoundExpression>(value)}});
        const auto composite_plan=admitted_scalar_query(connection,decode_native_query(encode_native_query(composite)));
        validate_native_optimizer_read_plan(connection, with_admitted_scan_fixture(composite_plan), c::OptimizerReadPhase::After);
        check(value_of(composite_plan)->data_type()==decode_duckdb_type(value.type),"ASCII computed INTEGER participates in native mixed-type consumers");
    }
    BoundExpression marker{ExpressionKind::Scalar,varchar,true};marker.name="__lemo_native_subquery";marker.integer=1;
    BoundExpression coalesce{ExpressionKind::Coalesce,{LogicalTypeId::BigInt},true};
    coalesce.children = {call({std::make_shared<const BoundExpression>(marker)}),
        cast_expression(integer_expression(INT64_C(2147483648)), {LogicalTypeId::BigInt})};
    NativeQuery subquery;subquery.native_root=2;subquery.relational=LogicalPlan{};
    NativeQueryBlock root;root.subqueries={{NativeQuerySubqueryKind::Scalar,1,{}}};
    root.output_schema={{1,"v",{LogicalTypeId::BigInt},true}};root.projections={{"v",std::make_shared<const BoundExpression>(coalesce)}};
    NativeQueryBlock child;child.parent=2;child.output_schema={{1,"s",varchar,false}};child.projections={{"s",text("Ω")}};
    subquery.native_blocks={child,root};
    const auto subquery_plan=admitted_scalar_query(connection,decode_native_query(encode_native_query(subquery)));
    check(value_of(subquery_plan)->data_type()==d::LogicalType::BIGINT && value_of(subquery_plan)->exists([](const c::Expression::Ptr &node){return bool(planning_cast<const c::ScalarSubquery>(node));}),
        "ASCII common-type metadata does not compile or evaluate its real scalar-subquery child");
    rejects([&]{(void)admitted_scalar_query(connection,query_for(call({})));},"arity");
    rejects([&]{(void)admitted_scalar_query(connection,query_for(call({text("a"),text("b")})));},"arity");
    rejects([&]{(void)admitted_scalar_query(connection,query_for(call({integer_expression(1)})));},"requires VARCHAR");
    rejects([&]{(void)admitted_scalar_query(connection,query_for(call({null_expression({LogicalTypeId::Blob})})));},"requires VARCHAR");
}
void left_lp_ingress(d::Connection &connection) {
    const LogicalType varchar{LogicalTypeId::Varchar},bigint{LogicalTypeId::BigInt};
    const auto text=[&](const std::string &value) -> Expression {
        BoundExpression literal{ExpressionKind::TextLiteral,varchar,false};literal.name=value;
        return std::make_shared<const BoundExpression>(std::move(literal));
    };
    const auto call=[&](std::vector<Expression> children) -> Expression {
        BoundExpression value{ExpressionKind::Scalar,varchar,true};value.name="left";value.children=std::move(children);
        return std::make_shared<const BoundExpression>(std::move(value));
    };
    const auto query_for=[](Expression expression) {
        NativeQuery query;query.native_root=1;query.relational=LogicalPlan{};query.native_blocks.emplace_back();
        test::query_outputs(query,{{"v",expression}});return decode_native_query(encode_native_query(query));
    };
    const auto value_of=[](const c::LogicalPlan::Ptr &plan) {
        return planning_cast<const c::Alias>(planning_cast<const c::Project>(plan)->project_list()[0])->child();
    };
    struct Case {Expression str,len;std::string sql;std::optional<std::string> expected;};
    const std::vector<Case> cases{
        {text("abc"),integer_expression(0),"left('abc',0)",""},
        {text("abc"),integer_expression(2),"left('abc',2)","ab"},
        {text("abc"),integer_expression(4),"left('abc',4)","abc"},
        {text("abc"),integer_expression(-1),"left('abc',-1)","ab"},
        {text("abc"),integer_expression(-3),"left('abc',-3)",""},
        {text("abc"),integer_expression(std::numeric_limits<int64_t>::min()),"left('abc',(-9223372036854775807::BIGINT - 1::BIGINT))",""},
        {text("🦆é界"),integer_expression(2),"left('🦆é界',2)","🦆e"},
        {text("🦆é界"),integer_expression(-1),"left('🦆é界',-1)","🦆é"},
        {text("abc"),text("2"),"left('abc','2')","ab"},
        {text("abc"),cast_expression(integer_expression(2),{LogicalTypeId::SmallInt}),"left('abc',2::SMALLINT)","ab"},
        {null_expression(varchar),integer_expression(2),"left(NULL::VARCHAR,2)",{}},
        {text("abc"),null_expression(bigint),"left('abc',NULL::BIGINT)",{}},
        {null_expression(varchar),text("bad"),"left(NULL::VARCHAR,'bad')",{}},
        {cast_expression(cast_expression(text("bad"),{LogicalTypeId::Date}),varchar),null_expression(bigint),"left(CAST(CAST('bad' AS DATE) AS VARCHAR),NULL::BIGINT)",{}}};
    for(const auto &item:cases) {
        const auto plan=admitted_scalar_query(connection,query_for(call({item.str,item.len})));const auto expression=value_of(plan);
        const auto left=planning_cast<const c::Left>(expression);const auto body=left?planning_cast<const c::ApplyFunctionExpression>(left->replacement()):c::PlanningBorrow<const c::ApplyFunctionExpression>{};
        check(left && left->binding_matches_input() && left->children().size()==2 && left->right()->data_type()==d::LogicalType::BIGINT && body &&
            left->tree_pattern_bits().contains_pattern(c::TreePattern::RUNTIME_REPLACEABLE),"LEFT retains standard binary RuntimeReplaceable shape with native replacement");
        check(body->children()[0]->fast_equals(*left->left()) && body->children()[1]->fast_equals(*left->right()),"LEFT replacement uses exactly the original prepared arguments");
        validate_native_optimizer_read_plan(connection,plan,c::OptimizerReadPhase::After);
        auto reference=connection.Query("SELECT "+item.sql);check(!reference->HasError(),"native LEFT oracle binds");const auto chunk=reference->Fetch();
        check(chunk && chunk->size()==1,"native LEFT oracle returns one row");
        const auto expected=chunk->GetValue(0,0),actual=CatalystExpressionCompiler(connection,c::AttributeSeq({})).evaluate_constant(expression);
        check(actual.type()==d::LogicalType::VARCHAR && actual.IsNull()==expected.IsNull() && actual.IsNull()==!item.expected &&
            (actual.IsNull() || (actual.GetValue<std::string>()==*item.expected && actual.GetValue<std::string>()==expected.GetValue<std::string>())),
            "LEFT preserves independent codepoint/negative-length/literal/NULL expectations");
        const auto canonical=CatalystExpressionCompiler(connection,c::AttributeSeq({})).evaluate_constant(left->canonicalized());
        check(canonical.IsNull()==actual.IsNull() && (actual.IsNull() || canonical.GetValue<std::string>()==actual.GetValue<std::string>()),"LEFT canonicalized native body preserves values");
    }
    const auto range=value_of(admitted_scalar_query(connection,query_for(call({text("abc"),integer_expression(std::numeric_limits<int64_t>::max())}))));
    auto range_reference=connection.Query("SELECT left('abc',9223372036854775807::BIGINT)");check(range_reference->HasError(),"native LEFT preserves substring range failure");
    rejects([&]{(void)CatalystExpressionCompiler(connection,c::AttributeSeq({})).evaluate_constant(range);},"supported range");
    const auto bad=value_of(admitted_scalar_query(connection,query_for(call({text("abc"),text("bad")}))));
    rejects([&]{(void)CatalystExpressionCompiler(connection,c::AttributeSeq({})).evaluate_constant(bad);},"convert");
    auto query=test::scan_query_fixture("left_source",TableDefinition({},{{1,"s",varchar,true},{2,"n",bigint,true},{3,"small",{LogicalTypeId::Integer},false}}));
    const auto source_call=call({test::query_column(query,1,"s"),test::query_column(query,1,"n")});test::query_outputs(query,{{"v",source_call}});
    const auto plan=admitted_scalar_query(connection,decode_native_query(encode_native_query(query)));const auto left=planning_cast<const c::Left>(value_of(plan));
    check(left && left->references().size()==2 && !left->foldable(),"LEFT keeps both row inputs");
    const auto fields=planning_cast<const c::Project>(plan)->child()->output();const auto compiled=CatalystExpressionCompiler(connection,c::AttributeSeq(fields)).compile(left);
    const auto *function=dynamic_cast<const d::BoundFunctionExpression *>(compiled.get());
    check(function && function->GetChildren().size()==2,"LEFT compiles to the authenticated native binary function");
    const auto *str_slot=dynamic_cast<const d::BoundReferenceExpression *>(function->GetChildren()[0].get());
    const auto *len_slot=dynamic_cast<const d::BoundReferenceExpression *>(function->GetChildren()[1].get());
    check(str_slot && len_slot && str_slot->Index()==0 && len_slot->Index()==1,"LEFT replacement rebuilds with bound row slots instead of stale attributes");
    const auto replacement_plan=planning_node<c::ReplaceExpressions>()->apply(plan);
    check(bool(planning_cast<const c::ApplyFunctionExpression>(value_of(replacement_plan))),"existing ReplaceExpressions rule unwraps LEFT to its authenticated native body");
    validate_native_analyzer_read_plan(connection,replacement_plan);validate_native_optimizer_read_plan(connection,post_optimizer_validation_projection(replacement_plan),c::OptimizerReadPhase::After);
    for(const auto *consumer:{"in","least"}) {
        auto combined_query=query;BoundExpression value{ExpressionKind::Scalar,varchar,true};value.name=consumer;value.children={source_call,text("ab")};
        if(value.name=="in")value.type={LogicalTypeId::Boolean};test::query_outputs(combined_query,{{"v",std::make_shared<const BoundExpression>(value)}});
        const auto combined_plan = admitted_scalar_query(connection, decode_native_query(encode_native_query(combined_query)));
        validate_native_optimizer_read_plan(connection, post_optimizer_validation_projection(combined_plan),
            c::OptimizerReadPhase::After);
    }
    const std::vector<c::AnnotatedType> types{{d::LogicalType::VARCHAR},{d::LogicalType::BIGINT}};
    for(const auto *name:{"left","right","left_grapheme"}) {
        const auto ordinary=bind_native_scalar_function(connection,"main",name,types);
        const auto forged=planning_node<c::Left>(left->left(),left->right(),ordinary);
        rejects([&]{(void)CatalystExpressionCompiler(connection,c::AttributeSeq(fields)).compile(forged);},"qualified native definition");
        const auto forged_plan=planning_node<c::Project>(c::Project::ProjectList{planning_node<c::Alias>(forged,"v")},planning_cast<const c::Project>(plan)->child());
        rejects([&]{validate_native_analyzer_read_plan(connection,forged_plan);},"qualified native definition");
        rejects([&]{validate_native_optimizer_read_plan(connection,post_optimizer_validation_projection(forged_plan),c::OptimizerReadPhase::After);},"qualified native definition");
        rejects([&]{(void)planning_node<c::ReplaceExpressions>()->apply(forged_plan);},"qualified native definition");
        rejects([&]{(void)forged->canonicalized();},"qualified native definition");
        const auto body=planning_node<c::ApplyFunctionExpression>(ordinary,c::Expression::Children{left->left(),left->right()});
        const auto unwrapped=planning_node<c::Project>(c::Project::ProjectList{planning_node<c::Alias>(body,"v")},planning_cast<const c::Project>(plan)->child());
        rejects([&]{validate_native_analyzer_read_plan(connection,unwrapped);},"expression family is not yet supported");
        rejects([&]{validate_native_optimizer_read_plan(connection,post_optimizer_validation_projection(unwrapped),c::OptimizerReadPhase::After);},"expression family is not yet supported");
    }
    const auto opposite=planning_node<c::Left>(left->left(),left->right(),bind_native_right_function(connection,types));
    rejects([&]{(void)opposite->replacement();},"qualified native definition");
    rejects([&]{(void)opposite->canonicalized();},"qualified native definition");
    const auto opposite_plan=planning_node<c::Project>(c::Project::ProjectList{planning_node<c::Alias>(opposite,"v")},planning_cast<const c::Project>(plan)->child());
    rejects([&]{(void)planning_node<c::ReplaceExpressions>()->apply(opposite_plan);},"qualified native definition");
    const auto changed=planning_cast<const c::Left>(left->with_new_children({planning_node<c::Literal>(d::Value("abc")),planning_node<c::Literal>(d::Value::BIGINT(-1))}));
    const auto changed_body=planning_cast<const c::ApplyFunctionExpression>(changed->replacement());
    check(changed->binding_matches_input() && changed_body->children()[0]->fast_equals(*changed->left()) && changed_body->children()[1]->fast_equals(*changed->right()) &&
        CatalystExpressionCompiler(connection,c::AttributeSeq({})).evaluate_constant(changed).GetValue<std::string>()=="ab","LEFT copy rebuilds the real native replacement");
    const auto nul=changed->with_new_children({planning_node<c::Literal>(d::Value(std::string(1,'\0')+"ab")),planning_node<c::Literal>(d::Value::BIGINT(2))});
    check(CatalystExpressionCompiler(connection,c::AttributeSeq({})).evaluate_constant(nul).GetValue<std::string>()==std::string(1,'\0')+"a","LEFT uses explicit lengths across NUL fields");
    const auto stale=left->with_new_children({left->left(),planning_node<c::Literal>(d::Value::INTEGER(2))});check(!stale->resolved(),"LEFT changed count type requires rebinding");
    const auto unbound=planning_node<c::Left>(planning_node<c::Literal>(d::Value("abc")),planning_node<c::Literal>(d::Value::INTEGER(-1)));
    const auto fallback=planning_cast<const c::Substring>(unbound->replacement());
    check(!unbound->resolved() && fallback && planning_cast<const c::Literal>(fallback->second())->value().GetValue<int32_t>()==1,"unbound LEFT keeps Spark's default Substring replacement without pretending native qualification");
    BoundExpression marker{ExpressionKind::Scalar,{LogicalTypeId::Integer},true};marker.name="__lemo_native_subquery";marker.integer=1;
    BoundExpression membership{ExpressionKind::Scalar,{LogicalTypeId::Boolean},true};membership.name="in";membership.children={call({text("abc"),std::make_shared<const BoundExpression>(marker)}),text("ab")};
    NativeQuery subquery;subquery.native_root=2;subquery.relational=LogicalPlan{};
    NativeQueryBlock root;root.subqueries={{NativeQuerySubqueryKind::Scalar,1,{}}};root.output_schema={{1,"v",{LogicalTypeId::Boolean},true}};root.projections={{"v",std::make_shared<const BoundExpression>(membership)}};
    NativeQueryBlock child;child.parent=2;child.output_schema={{1,"n",{LogicalTypeId::Integer},false}};child.projections={{"n",cast_expression(integer_expression(-1),{LogicalTypeId::Integer})}};subquery.native_blocks={child,root};
    const auto combined=admitted_scalar_query(connection,decode_native_query(encode_native_query(subquery)));
    check(value_of(combined)->exists([](const c::Expression::Ptr &node){return bool(planning_cast<const c::Left>(node));}) &&
        value_of(combined)->exists([](const c::Expression::Ptr &node){return bool(planning_cast<const c::ScalarSubquery>(node));}),"LEFT type probes do not evaluate real scalar-subquery input");
    auto bad_column=query;test::query_outputs(bad_column,{{"v",call({text("abc"),test::query_column(query,1,"s")})}});
    rejects([&]{(void)admitted_scalar_query(connection,bad_column);},"native implicit BIGINT binding");
    rejects([&]{(void)admitted_scalar_query(connection,query_for(call({text("a")})));},"arity");
    rejects([&]{(void)admitted_scalar_query(connection,query_for(call({null_expression({LogicalTypeId::Blob}),integer_expression(2)})));},"plain VARCHAR");
}
void remainder_lp_ingress(d::Connection &) {
    d::DuckDB database(nullptr);
    d::Connection connection(database);
    lemo::initialize_builtin_identities(connection);
    const auto text=[](const std::string &s)->Expression{BoundExpression e{ExpressionKind::TextLiteral,{LogicalTypeId::Varchar},false};e.name=s;return std::make_shared<const BoundExpression>(e);};
    const auto call=[](std::vector<Expression> args,LogicalType type)->Expression{BoundExpression e{ExpressionKind::Scalar,type,true};e.name="mod";e.children=std::move(args);return std::make_shared<const BoundExpression>(e);};
    const auto query_for=[](Expression e){NativeQuery q;q.native_root=1;q.relational=LogicalPlan{};q.native_blocks.emplace_back();test::query_outputs(q,{{"v",e}});return decode_native_query(encode_native_query(q));};
    const auto value_of=[](const c::LogicalPlan::Ptr &p){return planning_cast<const c::Alias>(planning_cast<const c::Project>(p)->project_list()[0])->child();};
    const auto set=[&](bool ieee,bool zero_error){auto a=connection.Query(std::string("SET ieee_floating_point_ops=")+(ieee?"true":"false"));auto b=connection.Query(std::string("SET error_on_division_by_zero=")+(zero_error?"true":"false"));check(!a->HasError() && !b->HasError(),"remainder settings accepted");};
    const LogicalType bigint{LogicalTypeId::BigInt},dbl{LogicalTypeId::Double};
    const auto number=[&](const std::string &s){return cast_expression(text(s),dbl);};
    for(bool ieee:{false,true})for(bool zero_error:{false,true}) {
        set(ieee,zero_error);
        struct Case {Expression left,right;LogicalType type;std::string sql;std::optional<double> expected;};
        const std::vector<Case> cases{
            {integer_expression(9),integer_expression(4),bigint,"9::BIGINT % 4::BIGINT",1},
            {integer_expression(-9),integer_expression(4),bigint,"-9::BIGINT % 4::BIGINT",-1},
            {integer_expression(9),integer_expression(-4),bigint,"9::BIGINT % -4::BIGINT",1},
            {number("5.5"),number("2.0"),dbl,"5.5::DOUBLE % 2.0::DOUBLE",1.5},
            {number("-4.0"),number("2.0"),dbl,"-4.0::DOUBLE % 2.0::DOUBLE",-0.0},
            {decimal_expression("5.5"),decimal_expression("2.0"),{LogicalTypeId::Decimal,2,1},"5.5::DECIMAL(2,1) % 2.0::DECIMAL(2,1)",1.5},
            {null_expression(bigint),cast_expression(text("bad"),bigint),bigint,"NULL::BIGINT % CAST('bad' AS BIGINT)",{}},
            {cast_expression(text("bad"),bigint),null_expression(bigint),bigint,"CAST('bad' AS BIGINT) % NULL::BIGINT",{}}};
        for(const auto &item:cases) {
            const auto plan=admitted_scalar_query(connection,query_for(call({item.left,item.right},item.type)));const auto e=value_of(plan);
            const auto remainder=planning_cast<const c::Remainder>(e);
            check(remainder && remainder->kind()==c::BinaryArithmeticKind::Remainder && remainder->binding_matches_input() &&
                remainder->nullable() && !remainder->can_commute() && remainder->sql().find("mod(")==0,
                "MOD uses standard noncommutative nullable Remainder with alias and bound numeric facts");
            const auto actual=CatalystExpressionCompiler(connection,c::AttributeSeq({})).evaluate_constant(e);
            auto reference=connection.Query("SELECT "+item.sql);check(!reference->HasError(),"native remainder oracle executes");const auto chunk=reference->Fetch();
            check(chunk && chunk->size()==1,"native remainder oracle returns one row");const auto expected=chunk->GetValue(0,0);
            check(actual.type()==expected.type() && actual.IsNull()==!item.expected && actual.IsNull()==expected.IsNull() &&
                (actual.IsNull() || (actual.GetValue<double>()==*item.expected && actual.GetValue<double>()==expected.GetValue<double>())),
                "remainder preserves independent sign/fraction/NULL and native result types");
            if(!actual.IsNull() && actual.type()==d::LogicalType::DOUBLE && actual.GetValue<double>()==0)
                check(std::signbit(actual.GetValue<double>())==std::signbit(*item.expected),"remainder retains signed zero");
            validate_native_optimizer_read_plan(connection,plan,c::OptimizerReadPhase::After);
        }
        const auto integer_zero=value_of(admitted_scalar_query(connection,query_for(call({integer_expression(7),integer_expression(0)},bigint))));
        const auto integer_choice = native_scalar_selection(*planning_cast<const c::Remainder>(integer_zero)->function());
        check(integer_choice && integer_choice->logical_name == "REMAINDER" &&
            integer_choice->kernel == (zero_error ? NativeScalarKernel::IntegralError : NativeScalarKernel::IntegralNull),
            "integer Remainder selects the checked family independently of IEEE");
        if(zero_error)rejects([&]{(void)CatalystExpressionCompiler(connection,c::AttributeSeq({})).evaluate_constant(integer_zero);},"Division by zero");
        else check(CatalystExpressionCompiler(connection,c::AttributeSeq({})).evaluate_constant(integer_zero).IsNull(),"integer modulo zero follows native NULL setting");
        const auto floating_zero=value_of(admitted_scalar_query(connection,query_for(call({number("7.0"),number("0.0")},dbl))));
        const auto float_choice = native_scalar_selection(*planning_cast<const c::Remainder>(floating_zero)->function());
        check(float_choice && float_choice->kernel == (ieee ? NativeScalarKernel::FloatingIEEE :
            zero_error ? NativeScalarKernel::FloatingError : NativeScalarKernel::FloatingNull),
            "floating Remainder selects IEEE before applying zero policy");
        if(ieee)check(std::isnan(CatalystExpressionCompiler(connection,c::AttributeSeq({})).evaluate_constant(floating_zero).GetValue<double>()),"IEEE modulo zero is native fmod NaN");
        else if(zero_error)rejects([&]{(void)CatalystExpressionCompiler(connection,c::AttributeSeq({})).evaluate_constant(floating_zero);},"Division by zero");
        else check(CatalystExpressionCompiler(connection,c::AttributeSeq({})).evaluate_constant(floating_zero).IsNull(),"non-IEEE modulo zero follows native NULL setting");
        const auto overflow=value_of(admitted_scalar_query(connection,query_for(call({integer_expression(INT64_MIN),integer_expression(-1)},bigint))));
        rejects([&]{(void)CatalystExpressionCompiler(connection,c::AttributeSeq({})).evaluate_constant(overflow);},"Overflow in division");
        set(!ieee,zero_error);
        rejects([&]{(void)CatalystExpressionCompiler(connection,c::AttributeSeq({})).compile(integer_zero);},"native settings changed");
        set(ieee,!zero_error);
        rejects([&]{(void)CatalystExpressionCompiler(connection,c::AttributeSeq({})).compile(integer_zero);},"native settings changed");
    }
    set(false,true);
    auto query=test::scan_query_fixture("mod_source",TableDefinition({},{{1,"x",bigint,true},{2,"y",bigint,true}}));
    const auto row=call({test::query_column(query,1,"x"),test::query_column(query,1,"y")},bigint);test::query_outputs(query,{{"v",row}});
    const auto plan=admitted_scalar_query(connection,decode_native_query(encode_native_query(query)));const auto remainder=planning_cast<const c::Remainder>(value_of(plan));
    const auto fields=planning_cast<const c::Project>(plan)->child()->output();const auto compiled=CatalystExpressionCompiler(connection,c::AttributeSeq(fields)).compile(remainder);
    const auto *f=dynamic_cast<const d::BoundFunctionExpression *>(compiled.get());check(f && f->GetChildren().size()==2,"remainder compiles to the qualified binary native kernel");
    for(size_t i=0;i<2;++i){const auto *slot=dynamic_cast<const d::BoundReferenceExpression *>(f->GetChildren()[i].get());check(slot && slot->Index()==i,"remainder preserves each actual row slot once");}
    set(true,true);
    rejects([&]{validate_native_analyzer_read_plan(connection,plan);},"native settings changed");
    rejects([&]{validate_native_optimizer_read_plan(connection,post_optimizer_validation_projection(plan),c::OptimizerReadPhase::After);},"native settings changed");
    set(false,true);
    const auto original=planning_node<c::Remainder>(planning_node<c::Literal>(d::Value::BIGINT(7)),planning_node<c::Literal>(d::Value::BIGINT(3)));
    check(!original->resolved() && original->symbol()=="%" && original->fail_on_error(),"unbound Remainder preserves source mode/symbol without claiming a native binding");
    const auto bound=bind_native_binary_arithmetic(connection,original);
    check(!bound->with_new_children({bound->left(),planning_node<c::Literal>(d::Value::BIGINT(4))})->resolved(),"literal-sensitive remainder facts require rebinding after value changes");
    rejects([&]{(void)bind_native_binary_arithmetic(connection,planning_node<c::Remainder>(original->left(),original->right(),c::EvalMode::Legacy));},"legacy");
    rejects([&]{(void)bind_native_binary_arithmetic(connection,planning_node<c::Remainder>(original->left(),original->right(),c::EvalMode::Try));},"TRY arithmetic");
    const auto add=bind_native_binary_arithmetic(connection,planning_node<c::Add>(original->left(),original->right()));
    const auto forged=planning_node<c::Remainder>(add->left(),add->right(),c::EvalMode::Ansi,add->function());
    rejects([&]{(void)CatalystExpressionCompiler(connection,c::AttributeSeq({})).compile(forged);},"NATIVE_BINARY_ARITHMETIC_NOT_BOUND");
    const auto fallback=bind_native_binary_arithmetic(connection,planning_node<c::Remainder>(
        planning_node<c::Literal>(d::Value("1").DefaultCastAs(d::LogicalType::DECIMAL(38,0))),
        planning_node<c::Literal>(d::Value("0.1").DefaultCastAs(d::LogicalType::DECIMAL(38,38)))));
    check(fallback->data_type()==d::LogicalType::DOUBLE,"Remainder records DuckDB DECIMAL overflow fallback domain without a Spark decimal formula");
    const auto fallback_choice = native_scalar_selection(*fallback->function());
    check(fallback_choice && fallback_choice->kernel == NativeScalarKernel::DecimalError,
        "DECIMAL fallback must retain its original checked kernel even with DOUBLE result");
    rejects([&]{(void)restore_native_binary_arithmetic(connection,*fallback);},"restored kernel changed");
    const auto provisional=call({decimal_expression("5.5"),decimal_expression("2.0")},{LogicalTypeId::Decimal,38,0});
    const auto pg=admitted_scalar_query(connection,query_for(cast_expression(provisional,{LogicalTypeId::Decimal,2,1})));
    check(value_of(pg)->children()[0]->data_type()==d::LogicalType::DECIMAL(2,1),"PG provisional NUMERIC retains native remainder scale");
    BoundExpression marker{ExpressionKind::Scalar,bigint,true};marker.name="__lemo_native_subquery";marker.integer=1;
    BoundExpression membership{ExpressionKind::Scalar,{LogicalTypeId::Boolean},true};membership.name="in";membership.children={call({integer_expression(7),std::make_shared<const BoundExpression>(marker)},bigint),integer_expression(1)};
    NativeQuery subquery;subquery.native_root=2;subquery.relational=LogicalPlan{};
    NativeQueryBlock root;root.subqueries={{NativeQuerySubqueryKind::Scalar,1,{}}};root.output_schema={{1,"v",{LogicalTypeId::Boolean},true}};root.projections={{"v",std::make_shared<const BoundExpression>(membership)}};
    NativeQueryBlock child;child.parent=2;child.output_schema={{1,"y",bigint,false}};child.projections={{"y",integer_expression(3)}};subquery.native_blocks={child,root};
    const auto combined=admitted_scalar_query(connection,decode_native_query(encode_native_query(subquery)));
    check(value_of(combined)->exists([](const c::Expression::Ptr &n){return bool(planning_cast<const c::ScalarSubquery>(n));}),"remainder binding/type probes defer real subquery compilation");
    rejects([&]{(void)admitted_scalar_query(connection,query_for(call({text("x"),integer_expression(1)},bigint)));},"source input family");
    rejects([&]{(void)admitted_scalar_query(connection,query_for(call({integer_expression(1)},bigint)));},"arity");
}
void trunc_lp_ingress(d::Connection &connection) {
    const auto text=[](const std::string &value) -> Expression {BoundExpression e{ExpressionKind::TextLiteral,{LogicalTypeId::Varchar},false};e.name=value;return std::make_shared<const BoundExpression>(e);};
    const auto call=[](std::vector<Expression> children,LogicalType type) -> Expression {BoundExpression e{ExpressionKind::Scalar,type,true};e.name="trunc";e.children=std::move(children);return std::make_shared<const BoundExpression>(e);};
    const auto query_for=[](Expression e){NativeQuery q;q.native_root=1;q.relational=LogicalPlan{};q.native_blocks.emplace_back();test::query_outputs(q,{{"v",e}});return decode_native_query(encode_native_query(q));};
    const auto value_of=[](const c::LogicalPlan::Ptr &p){return planning_cast<const c::Alias>(planning_cast<const c::Project>(p)->project_list()[0])->child();};
    struct Case {std::vector<Expression> args;LogicalType type;std::string sql;std::optional<double> expected;std::optional<int64_t> exact_integer={};};
    const LogicalType dbl{LogicalTypeId::Double},integer{LogicalTypeId::Integer};
    const auto number=[&](const std::string &s){return cast_expression(text(s),dbl);};
    const std::vector<Case> cases{
        {{number("-42.123")},dbl,"trunc(-42.123::DOUBLE)",-42},
        {{cast_expression(text("42.123"),{LogicalTypeId::Float})},{LogicalTypeId::Float},"trunc(42.123::FLOAT)",42},
        {{number("-0.9")},dbl,"trunc(-0.9::DOUBLE)",-0.0},
        {{number("123.59"),integer_expression(1)},dbl,"trunc(123.59::DOUBLE,1)",123.5},
        {{integer_expression(-125),integer_expression(-1)},{LogicalTypeId::BigInt},"trunc(-125::BIGINT,-1)",-120},
        {{cast_expression(integer_expression(15),{LogicalTypeId::UTinyInt})},{LogicalTypeId::UTinyInt},"trunc(15::UTINYINT)",15},
        {{integer_expression(INT64_MIN),integer_expression(-1)},{LogicalTypeId::BigInt},"trunc((-9223372036854775807::BIGINT-1),-1)",-9223372036854775800.0,INT64_MIN+8},
        {{integer_expression(125),integer_expression(INT32_MIN)},{LogicalTypeId::BigInt},"trunc(125::BIGINT,(-2147483648)::INTEGER)",0},
        {{number("1.25"),integer_expression(INT32_MAX)},dbl,"trunc(1.25::DOUBLE,2147483647::INTEGER)",1.25},
        {{number("1.25"),integer_expression(INT32_MIN)},dbl,"trunc(1.25::DOUBLE,(-2147483648)::INTEGER)",1.25},
        {{decimal_expression("123.59")},{LogicalTypeId::Decimal,5,0},"trunc(123.59::DECIMAL(5,2))",123},
        {{decimal_expression("123.59"),integer_expression(1)},{LogicalTypeId::Decimal,5,1},"trunc(123.59::DECIMAL(5,2),1)",123.5},
        {{decimal_expression("-125.59"),integer_expression(-1)},{LogicalTypeId::Decimal,5,0},"trunc(-125.59::DECIMAL(5,2),-1)",-120},
        {{decimal_expression("1.25"),integer_expression(4)},{LogicalTypeId::Decimal,3,2},"trunc(1.25::DECIMAL(3,2),4)",1.25},
        {{null_expression({LogicalTypeId::Decimal,5,2}),integer_expression(1)},{LogicalTypeId::Decimal,5,1},"trunc(NULL::DECIMAL(5,2),1)",{}},
        {{null_expression(dbl),text("bad")},dbl,"trunc(NULL::DOUBLE,CAST('bad' AS INTEGER))",{}},
        {{number("bad"),null_expression(integer)},dbl,"trunc(CAST('bad' AS DOUBLE),NULL::INTEGER)",{}},
        {{number("NaN")},dbl,"trunc('NaN'::DOUBLE)",std::numeric_limits<double>::quiet_NaN()},
        {{number("Infinity"),integer_expression(2)},dbl,"trunc('Infinity'::DOUBLE,2)",std::numeric_limits<double>::infinity()}};
    for(const auto &item:cases) {
        const auto plan=admitted_scalar_query(connection,query_for(call(item.args,item.type)));const auto e=value_of(plan);
        const auto apply=planning_cast<const c::ApplyFunctionExpression>(e);
        check(apply && is_native_trunc_function(*apply->function()) && apply->children().size()==item.args.size(),"numeric TRUNC retains the standard n-ary native function descriptor");
        const auto actual=CatalystExpressionCompiler(connection,c::AttributeSeq({})).evaluate_constant(e);
        auto reference = connection.Query("SELECT " + item.sql);
        if (reference->HasError()) throw std::runtime_error("native TRUNC oracle failed for " + item.sql + ": " + reference->GetError());
        const auto chunk = reference->Fetch();
        check(chunk && chunk->size()==1,"native TRUNC oracle returns one row");const auto expected=chunk->GetValue(0,0);
        check(actual.type()==expected.type() && actual.IsNull()==!item.expected && actual.IsNull()==expected.IsNull(),"TRUNC preserves native output type and NULL pruning");
        if(item.exact_integer)check(actual.GetValue<int64_t>()==*item.exact_integer,"TRUNC integer minimum uses exact toward-zero arithmetic without double comparison loss");
        if(!actual.IsNull()) {
            const auto value=actual.GetValue<double>(),oracle=expected.GetValue<double>();
            check((std::isnan(value) && std::isnan(*item.expected) && std::isnan(oracle)) || (value==*item.expected && value==oracle),"TRUNC independent toward-zero/precision/decimal/nonfinite expectations");
            if(value==0 && (actual.type()==d::LogicalType::DOUBLE || actual.type()==d::LogicalType::FLOAT))
                check(std::signbit(value)==std::signbit(*item.expected),"TRUNC preserves signed zero");
        }
        validate_native_optimizer_read_plan(connection,plan,c::OptimizerReadPhase::After);
    }
    const auto provisional=call({decimal_expression("123.59"),integer_expression(1)},{LogicalTypeId::Decimal,38,0});
    const auto pg=admitted_scalar_query(connection,query_for(cast_expression(provisional,{LogicalTypeId::Decimal,5,1})));
    check(value_of(pg)->children()[0]->data_type()==d::LogicalType::DECIMAL(5,1),"PG provisional NUMERIC does not erase native TRUNC scale");
    auto query=test::scan_query_fixture("trunc_source",TableDefinition({},{{1,"x",dbl,true},{2,"p",integer,true},{3,"d",{LogicalTypeId::Decimal,5,2},true}}));
    const auto row_call=call({test::query_column(query,1,"x"),test::query_column(query,1,"p")},dbl);test::query_outputs(query,{{"v",row_call}});
    const auto plan=admitted_scalar_query(connection,decode_native_query(encode_native_query(query)));const auto e=planning_cast<const c::ApplyFunctionExpression>(value_of(plan));
    const auto fields=planning_cast<const c::Project>(plan)->child()->output();const auto compiled=CatalystExpressionCompiler(connection,c::AttributeSeq(fields)).compile(e);
    const auto *f=dynamic_cast<const d::BoundFunctionExpression *>(compiled.get());check(f && f->GetChildren().size()==2 && !e->foldable(),"TRUNC primitive precision stays a runtime argument");
    for(size_t i=0;i<2;++i){const auto *slot=dynamic_cast<const d::BoundReferenceExpression *>(f->GetChildren()[i].get());check(slot && slot->Index()==i,"TRUNC binds each original row operand exactly once");}
    const auto frozen_plan=admitted_scalar_query(connection,query_for(call({decimal_expression("-125.59"),integer_expression(-1)},{LogicalTypeId::Decimal,5,0})));
    const auto frozen=planning_cast<const c::ApplyFunctionExpression>(value_of(frozen_plan));
    const auto runtime_choice = native_scalar_selection(*e->function());
    const auto frozen_choice = native_scalar_selection(*frozen->function());
    check(runtime_choice && frozen_choice && runtime_choice->logical_name == "TRUNC" &&
        frozen_choice->logical_name == "TRUNC" && runtime_choice->kernel == NativeScalarKernel::RuntimePrecision &&
        frozen_choice->kernel == NativeScalarKernel::FrozenPrecision, "TRUNC distinguishes runtime and frozen precision");
    const auto equivalent=frozen->with_new_children({frozen->children()[0],planning_node<c::Literal>(d::Value::INTEGER(-1))});
    check(CatalystExpressionCompiler(connection,c::AttributeSeq({})).evaluate_constant(equivalent).GetValue<double>()==-120,
        "constant folding the frozen precision to an equivalent INTEGER literal retains its binding");
    const auto changed=frozen->with_new_children({frozen->children()[0],planning_node<c::Literal>(d::Value::INTEGER(-2))});
    rejects([&]{(void)CatalystExpressionCompiler(connection,c::AttributeSeq({})).compile(changed);},"frozen precision changed");
    const auto changed_plan=planning_node<c::Project>(c::Project::ProjectList{planning_node<c::Alias>(changed,"v")},planning_cast<const c::Project>(frozen_plan)->child());
    rejects([&]{validate_native_analyzer_read_plan(connection,changed_plan);},"frozen precision changed");
    rejects([&]{validate_native_optimizer_read_plan(connection,changed_plan,c::OptimizerReadPhase::After);},"frozen precision changed");
    BoundExpression marker{ExpressionKind::Scalar,integer,true};marker.name="__lemo_native_subquery";marker.integer=1;
    BoundExpression in{ExpressionKind::Scalar,{LogicalTypeId::Boolean},true};in.name="in";in.children={call({number("12.99"),std::make_shared<const BoundExpression>(marker)},dbl),null_expression(dbl)};
    NativeQuery subquery;subquery.native_root=2;subquery.relational=LogicalPlan{};
    NativeQueryBlock root;root.subqueries={{NativeQuerySubqueryKind::Scalar,1,{}}};root.output_schema={{1,"v",{LogicalTypeId::Boolean},true}};root.projections={{"v",std::make_shared<const BoundExpression>(in)}};
    NativeQueryBlock child;child.parent=2;child.output_schema={{1,"p",integer,false}};child.projections={{"p",cast_expression(integer_expression(-1),integer)}};subquery.native_blocks={child,root};
    const auto combined=admitted_scalar_query(connection,decode_native_query(encode_native_query(subquery)));
    check(value_of(combined)->exists([](const c::Expression::Ptr &n){return bool(planning_cast<const c::ScalarSubquery>(n));}),"TRUNC type probe defers genuine precision subquery compilation");
    const auto ordinary=bind_native_scalar_function(connection,"main","trunc",{{d::LogicalType::DOUBLE},{d::LogicalType::INTEGER}});
    const auto forged=planning_node<c::ApplyFunctionExpression>(ordinary,c::Expression::Children(e->children().begin(),e->children().end()));
    const auto forged_plan=planning_node<c::Project>(c::Project::ProjectList{planning_node<c::Alias>(forged,"v")},planning_cast<const c::Project>(plan)->child());
    rejects([&]{validate_native_analyzer_read_plan(connection,forged_plan);},"expression family is not yet supported");
    rejects([&]{validate_native_optimizer_read_plan(connection,post_optimizer_validation_projection(forged_plan),c::OptimizerReadPhase::After);},"expression family is not yet supported");
    auto dynamic=query;test::query_outputs(dynamic,{{"v",call({test::query_column(query,1,"d"),test::query_column(query,1,"p")},{LogicalTypeId::Decimal,5,2})}});
    rejects([&]{(void)admitted_scalar_query(connection,dynamic);},"frozen precision");
    rejects([&]{(void)admitted_scalar_query(connection,query_for(call({decimal_expression("1.25"),null_expression(integer)},{LogicalTypeId::Decimal,3,2})));},"must not be NULL");
    const auto bad=value_of(admitted_scalar_query(connection,query_for(call({number("bad"),integer_expression(1)},dbl))));
    rejects([&]{(void)CatalystExpressionCompiler(connection,c::AttributeSeq({})).evaluate_constant(bad);},"convert");
    rejects([&]{(void)admitted_scalar_query(connection,query_for(call({},dbl)));},"arity");
    rejects([&]{(void)admitted_scalar_query(connection,query_for(call({text("x")},dbl)));},"numeric input");
}
void date_extract_lp_ingress(d::Connection &connection) {
    const LogicalType varchar{LogicalTypeId::Varchar},date{LogicalTypeId::Date},bigint{LogicalTypeId::BigInt},dbl{LogicalTypeId::Double},
        timestamp{LogicalTypeId::Timestamp},time{LogicalTypeId::Time};
    const auto text=[&](const std::string &value) -> Expression {
        BoundExpression literal{ExpressionKind::TextLiteral,varchar,false};literal.name=value;return std::make_shared<const BoundExpression>(literal);
    };
    const auto call=[](Expression field,Expression source,LogicalType result) -> Expression {
        BoundExpression value{ExpressionKind::Scalar,result,true};value.name="date_extract";value.children={field,source};return std::make_shared<const BoundExpression>(value);
    };
    const auto query_for=[](Expression expression) {
        NativeQuery query;query.native_root=1;query.relational=LogicalPlan{};query.native_blocks.emplace_back();
        test::query_outputs(query,{{"v",expression}});return decode_native_query(encode_native_query(query));
    };
    const auto value_of=[](const c::LogicalPlan::Ptr &plan) {return planning_cast<const c::Alias>(planning_cast<const c::Project>(plan)->project_list()[0])->child();};
    const auto source=cast_expression(text("2024-02-03"),date);
    struct Case {Expression field,source;LogicalType type;std::string sql;std::optional<double> expected;};
    const std::vector<Case> cases{
        {text("epoch"),cast_expression(text("1970-01-01 00:00:00.125"),timestamp),dbl,"date_part('epoch',TIMESTAMP '1970-01-01 00:00:00.125')",0.125},
        {text("second"),cast_expression(text("2024-02-03 12:34:56.125"),timestamp),bigint,"date_part('second',TIMESTAMP '2024-02-03 12:34:56.125')",56},
        {text("microseconds"),cast_expression(text("12:34:56.125"),time),bigint,"date_part('microseconds',TIME '12:34:56.125')",56125000},
        {text("epoch"),cast_expression(text("00:00:00.125"),time),dbl,"date_part('epoch',TIME '00:00:00.125')",0.125},
        {text("year"),cast_expression(text("infinity"),timestamp),bigint,"date_part('year','infinity'::TIMESTAMP)",{}},
        {text("year"),null_expression(timestamp),dbl,"date_part('year',NULL::TIMESTAMP)",{}},
        {text("not_a_field"),null_expression(time),dbl,"date_part('not_a_field',NULL::TIME)",{}},
        {null_expression(varchar),cast_expression(text("bad"),timestamp),dbl,"date_part(NULL::VARCHAR,CAST('bad' AS TIMESTAMP))",{}},
        {null_expression(varchar),cast_expression(text("bad"),time),dbl,"date_part(NULL::VARCHAR,CAST('bad' AS TIME))",{}},
        {text("year"),source,bigint,"date_part('year',DATE '2024-02-03')",2024},
        {text("MONTH"),source,bigint,"date_part('MONTH',DATE '2024-02-03')",2},
        {text("dow"),source,bigint,"date_part('dow',DATE '2024-02-03')",6},
        {text("doy"),source,bigint,"date_part('doy',DATE '2024-02-03')",34},
        {text("epoch"),source,dbl,"date_part('epoch',DATE '2024-02-03')",1706918400.0},
        {text("julian"),source,dbl,"date_part('julian',DATE '2024-02-03')",2460344.0},
        {text("year"),cast_expression(text("infinity"),date),bigint,"date_part('year','infinity'::DATE)",{}},
        {text("year"),null_expression(date),dbl,"date_part('year',NULL::DATE)",{}},
        {text("not_a_field"),null_expression(date),dbl,"date_part('not_a_field',NULL::DATE)",{}},
        {text("year"),cast_expression(null_expression(varchar),date),dbl,"date_part('year',CAST(NULL::VARCHAR AS DATE))",{}},
        {null_expression(varchar),cast_expression(text("bad"),date),dbl,"date_part(NULL::VARCHAR,CAST('bad' AS DATE))",{}}};
    for(const auto &item:cases) {
        const auto plan=admitted_scalar_query(connection,query_for(call(item.field,item.source,item.type)));const auto expression=value_of(plan);
        const auto extract=planning_cast<const c::Extract>(expression);
        check(extract && extract->parameters().size()==2 && extract->children().size()==1 && extract->nullable(),
            "DATE EXTRACT retains standard display parameters and a nullable native replacement");
        const auto actual=CatalystExpressionCompiler(connection,c::AttributeSeq({})).evaluate_constant(expression);
        auto reference=connection.Query("SELECT "+item.sql);check(!reference->HasError(),"native DATE EXTRACT oracle binds");const auto chunk=reference->Fetch();
        check(chunk && chunk->size()==1,"native DATE EXTRACT oracle returns one row");const auto expected=chunk->GetValue(0,0);
        check(actual.type().EqualsIncludingCollation(expected.type()) && actual.IsNull()==!item.expected && actual.IsNull()==expected.IsNull() &&
            (actual.IsNull() || (actual.GetValue<double>()==*item.expected && actual.GetValue<double>()==expected.GetValue<double>())),
            "DATE EXTRACT preserves independent field values, native BIGINT/DOUBLE and constant-NULL pruning");
        const auto replaced=planning_node<c::ReplaceExpressions>()->apply(plan);
        validate_native_analyzer_read_plan(connection,replaced);validate_native_optimizer_read_plan(connection,replaced,c::OptimizerReadPhase::After);
        check(CatalystExpressionCompiler(connection,c::AttributeSeq({})).evaluate_constant(value_of(replaced)).type()==actual.type(),"DATE EXTRACT replacement rule retains native bound type");
    }
    const auto public_value=value_of(admitted_scalar_query(connection,query_for(call(text("year"),source,{LogicalTypeId::Decimal,38,0}))));
    check(planning_cast<const c::Cast>(public_value) && planning_cast<const c::Extract>(public_value->children()[0]) &&
        CatalystExpressionCompiler(connection,c::AttributeSeq({})).evaluate_constant(public_value).GetValue<double>()==2024,
        "PG NUMERIC is a separate qualified Cast around native DATE EXTRACT");
    auto query=test::scan_query_fixture("extract_source",TableDefinition({},{{1,"d",date,true},{2,"f",varchar,false}}));
    test::query_outputs(query,{{"v",call(text("year"),test::query_column(query,1,"d"),bigint)}});
    const auto plan=admitted_scalar_query(connection,decode_native_query(encode_native_query(query)));const auto extract=planning_cast<const c::Extract>(value_of(plan));
    const auto apply=planning_cast<const c::ApplyFunctionExpression>(extract->replacement());
    check(apply && is_native_extract_function(*apply->function()) && extract->references().size()==1,"DATE EXTRACT freezes its private unary kernel without an INTEGER narrowing");
    const auto fields=planning_cast<const c::Project>(plan)->child()->output();const auto compiled=CatalystExpressionCompiler(connection,c::AttributeSeq(fields)).compile(extract);
    const auto *function=dynamic_cast<const d::BoundFunctionExpression *>(compiled.get());
    const auto *slot=function && function->GetChildren().size()==1?dynamic_cast<const d::BoundReferenceExpression *>(function->GetChildren()[0].get()):nullptr;
    check(slot && slot->Index()==0 && function->GetReturnType()==d::LogicalType::BIGINT,"DATE EXTRACT binds the actual source into the fixed unary position");
    for(const auto &source_type:std::vector<LogicalType>{timestamp,time}) {
        auto row=test::scan_query_fixture("temporal_extract",TableDefinition({},{{1,"t",source_type,true}}));
        test::query_outputs(row,{{"v",call(text("epoch"),test::query_column(row,1,"t"),dbl)}});
        const auto temporal=admitted_scalar_query(connection,decode_native_query(encode_native_query(row)));
        const auto node=planning_cast<const c::Extract>(value_of(temporal));
        const auto body=planning_cast<const c::ApplyFunctionExpression>(node->replacement());
        check(body && body->function()->input_types()[0].native_type==decode_duckdb_type(source_type),
            "temporal Extract definition retains its exact input type");
        const auto fields=planning_cast<const c::Project>(temporal)->child()->output();
        const auto native=CatalystExpressionCompiler(connection,c::AttributeSeq(fields)).compile(node);
        const auto *kernel=dynamic_cast<const d::BoundFunctionExpression *>(native.get());
        const auto *input=kernel && kernel->GetChildren().size()==1?dynamic_cast<const d::BoundReferenceExpression *>(kernel->GetChildren()[0].get()):nullptr;
        check(input && input->Index()==0 && input->GetReturnType()==decode_duckdb_type(source_type) && native->GetReturnType()==d::LogicalType::DOUBLE,
            "temporal Extract compiles the original TIME/TIMESTAMP slot without DATE conversion");
        const auto wrong=body->with_new_children({planning_node<c::Literal>(d::Value(d::LogicalType::DATE))});
        rejects([&]{(void)CatalystExpressionCompiler(connection,c::AttributeSeq({})).compile(wrong);},"require rebinding");
        BoundExpression marker{ExpressionKind::Scalar,source_type,true};marker.name="__lemo_native_subquery";marker.integer=1;
        BoundExpression member{ExpressionKind::Scalar,{LogicalTypeId::Boolean},true};member.name="in";
        member.children={call(text("epoch"),std::make_shared<const BoundExpression>(marker),dbl),cast_expression(text("0.125"),dbl)};
        NativeQuery nested;nested.native_root=2;nested.relational=LogicalPlan{};
        NativeQueryBlock child;child.parent=2;child.output_schema={{1,"t",source_type,false}};
        child.projections={{"t",cast_expression(text(source_type==timestamp?"1970-01-01 00:00:00.125":"00:00:00.125"),source_type)}};
        NativeQueryBlock root;root.subqueries={{NativeQuerySubqueryKind::Scalar,1,{}}};
        root.output_schema={{1,"v",{LogicalTypeId::Boolean},true}};root.projections={{"v",std::make_shared<const BoundExpression>(member)}};
        nested.native_blocks={child,root};
        const auto nested_plan=admitted_scalar_query(connection,decode_native_query(encode_native_query(nested)));
        check(value_of(nested_plan)->exists([](const c::Expression::Ptr &node){return bool(planning_cast<const c::ScalarSubquery>(node));}),
            "temporal Extract IN type probe keeps its real scalar subquery without compiling it");
        const auto invalid_numeric=call(text("epoch"),test::query_column(row,1,"t"),{LogicalTypeId::Decimal,38,0});
        test::query_outputs(row,{{"v",invalid_numeric}});
        rejects([&]{(void)build_catalyst_query(connection,row);},"native prepared result type");
    }
    const auto changed_body=apply->with_new_children({planning_node<c::Literal>(d::Value(d::LogicalType::DATE))});
    const auto changed=extract->with_new_children({changed_body});const auto changed_value=CatalystExpressionCompiler(connection,c::AttributeSeq({})).evaluate_constant(changed);
    check(changed_value.IsNull() && changed_value.type()==d::LogicalType::BIGINT,"rewriting an already bound unary source to NULL preserves its bound BIGINT type");
    BoundExpression marker{ExpressionKind::Scalar,date,true};marker.name="__lemo_native_subquery";marker.integer=1;
    BoundExpression membership{ExpressionKind::Scalar,{LogicalTypeId::Boolean},true};membership.name="in";membership.children={call(text("year"),std::make_shared<const BoundExpression>(marker),bigint),integer_expression(2024)};
    NativeQuery subquery;subquery.native_root=2;subquery.relational=LogicalPlan{};
    NativeQueryBlock root;root.subqueries={{NativeQuerySubqueryKind::Scalar,1,{}}};root.output_schema={{1,"v",{LogicalTypeId::Boolean},true}};root.projections={{"v",std::make_shared<const BoundExpression>(membership)}};
    NativeQueryBlock child;child.parent=2;child.output_schema={{1,"d",date,false}};child.projections={{"d",source}};subquery.native_blocks={child,root};
    const auto combined=admitted_scalar_query(connection,decode_native_query(encode_native_query(subquery)));
    c::PlanningBorrow<const c::Extract> nested;
    value_of(combined)->foreach([&](const c::Expression::Ptr &node){if(auto e=planning_cast<const c::Extract>(node))nested=e;});
    check(nested && nested->exists([](const c::Expression::Ptr &node){return bool(planning_cast<const c::ScalarSubquery>(node));}),"DATE EXTRACT type probes preserve real relational operands");
    const auto ordinary=bind_native_scalar_function(connection,"main","year",{{d::LogicalType::DATE}});
    const auto forged_body=planning_node<c::ApplyFunctionExpression>(ordinary,c::Expression::Children{nested->source()});
    const auto forged=planning_node<c::Extract>(nested->field(),nested->source(),forged_body);
    const auto forged_plan=planning_node<c::Project>(c::Project::ProjectList{planning_node<c::Alias>(forged,"v")},planning_cast<const c::Project>(combined)->child());
    rejects([&]{validate_native_analyzer_read_plan(connection,forged_plan);},"expression family is not yet supported");
    rejects([&]{validate_native_optimizer_read_plan(connection,post_optimizer_validation_projection(planning_node<c::ReplaceExpressions>()->apply(forged_plan)),c::OptimizerReadPhase::After);},"expression family is not yet supported");
    const auto invalid=value_of(admitted_scalar_query(connection,query_for(call(text("year"),cast_expression(text("bad"),date),bigint))));
    rejects([&]{(void)CatalystExpressionCompiler(connection,c::AttributeSeq({})).evaluate_constant(invalid);},"date field format");
    rejects([&]{(void)admitted_scalar_query(connection,query_for(call(text("not_a_field"),source,bigint)));},"specifier");
    auto bad_field=query;test::query_outputs(bad_field,{{"v",call(test::query_column(query,1,"f"),test::query_column(query,1,"d"),bigint)}});
    rejects([&]{(void)admitted_scalar_query(connection,bad_field);},"fixed VARCHAR field literal");
    rejects([&]{(void)admitted_scalar_query(connection,query_for(call(text("year"),text("2024-02-03"),bigint)));},"plain DATE, TIMESTAMP or TIME source");
    rejects([&]{(void)admitted_scalar_query(connection,query_for(call(text("year"),null_expression({LogicalTypeId::TimestampTz}),bigint)));},"plain DATE, TIMESTAMP or TIME source");
    rejects([&]{(void)admitted_scalar_query(connection,query_for(call(text("year"),cast_expression(text("12:34:56"),time),bigint)));},"not recognized");
    BoundExpression missing{ExpressionKind::Scalar,bigint,true};missing.name="date_extract";
    rejects([&]{(void)admitted_scalar_query(connection,query_for(std::make_shared<const BoundExpression>(missing)));},"arity");
}
void interval_extract_lp_binding(d::Connection &connection) {
    CatalystExpressionCompiler compiler(connection,c::AttributeSeq({}));
    const auto extract=[&](const d::Value &field,c::Expression::Ptr source) {
        return planning_node<c::Extract>(planning_node<c::Literal>(field),source,
            bind_native_extract_replacement(connection,field,source));
    };
    const std::vector<std::string> fields{"year","month","day","hour","minute","second","microsecond","epoch"};
    struct Case {d::Value value;const char *sql;std::vector<int64_t> parts;double epoch;};
    const std::vector<Case> cases{
        {d::Value::INTERVAL(24,0,0),"INTERVAL '2 years'",{2,0,0,0,0,0,0},63115200.0},
        {d::Value::INTERVAL(16,0,0),"INTERVAL '16 months'",{1,4,0,0,0,0,0},41925600.0},
        {d::Value::INTERVAL(0,42,0),"INTERVAL '42 days'",{0,0,42,0,0,0,0},3628800.0},
        {d::Value::INTERVAL(0,0,2066343400),"INTERVAL '2066343400 microseconds'",{0,0,0,0,34,26,26343400},2066.3434},
        {d::Value::INTERVAL(0,0,90000000000),"INTERVAL '25 hours'",{0,0,0,25,0,0,0},90000.0},
        {d::Value::INTERVAL(-14,3,-7384500000),"INTERVAL '-14 months 3 days -7384.5 seconds'",{-1,-2,3,-2,-3,-4,-4500000},-36489784.5}};
    for(const auto &item:cases)for(size_t i=0;i<fields.size();++i) {
        const auto expression=extract(d::Value(fields[i]),planning_node<c::Literal>(item.value));
        const auto actual=compiler.evaluate_constant(expression);
        const auto type=i==7?d::LogicalType::DOUBLE:d::LogicalType::BIGINT;
        check(expression->data_type()==type && actual.type()==type && !actual.IsNull(),
            "INTERVAL Extract preserves fixed native BIGINT/DOUBLE result types");
        check(i==7?actual.GetValue<double>()==item.epoch:actual.GetValue<int64_t>()==item.parts[i],
            "INTERVAL Extract retains independent pinned field values, fractional epoch and unnormalized hours");
        auto oracle=connection.Query("SELECT EXTRACT("+fields[i]+" FROM "+item.sql+")");
        check(!oracle->HasError(),"independent native interval EXTRACT SQL binds");
        check(oracle->Fetch()->GetValue(0,0)==actual,"interval Extract matches original native SQL values and types");
        const auto plan=planning_node<c::Project>(c::Project::ProjectList{planning_node<c::Alias>(expression,"n")},planning_node<c::OneRowRelation>());
        const auto replaced=planning_node<c::ReplaceExpressions>()->apply(plan);
        const auto lowered=planning_cast<const c::Alias>(planning_cast<const c::Project>(replaced)->project_list()[0])->child();
        check(compiler.evaluate_constant(lowered)==actual,"RuntimeReplaceable lowering retains interval extraction");
        validate_native_analyzer_read_plan(connection,plan);
        validate_native_optimizer_read_plan(connection,replaced,c::OptimizerReadPhase::After);
    }
    for(const auto &field:std::vector<d::Value>{d::Value("second"),d::Value("epoch"),d::Value(d::LogicalType::VARCHAR)}) {
        const auto expression=extract(field,planning_node<c::Literal>(d::Value(d::LogicalType::INTERVAL)));
        const auto actual=compiler.evaluate_constant(expression);
        check(actual.IsNull() && actual.type()==d::LogicalType::DOUBLE,"interval constant NULL preserves native binder DOUBLE pruning");
    }
    const auto input=planning_node<c::AttributeReference>("interval_input",d::LogicalType::INTERVAL,true);
    const auto expression=extract(d::Value("year"),input);
    const auto apply=planning_cast<const c::ApplyFunctionExpression>(expression->replacement());
    check(apply && is_native_extract_function(*apply->function()) &&
        apply->function()->input_types()[0].native_type==d::LogicalType::INTERVAL && expression->references().contains(*input),
        "interval Extract freezes the actual input domain and original attribute identity");
    const auto bound=CatalystExpressionCompiler(connection,c::AttributeSeq({input})).compile(expression);
    const auto *function=dynamic_cast<const d::BoundFunctionExpression *>(bound.get());
    const auto *slot=function?dynamic_cast<const d::BoundReferenceExpression *>(function->GetChildren()[0].get()):nullptr;
    check(slot && slot->Index()==0 && slot->GetReturnType()==d::LogicalType::INTERVAL,
        "interval kernel binds the real native source to its unary slot");
    const auto other=planning_node<c::AttributeReference>("other_interval",d::LogicalType::INTERVAL,true);
    const auto retargeted=expression->with_new_children({apply->with_new_children({other})});
    check(retargeted->references().contains(*other) && !retargeted->references().contains(*input),
        "interval replacement children retarget the executable source without reinterpreting display parameters");
    (void)CatalystExpressionCompiler(connection,c::AttributeSeq({other})).compile(retargeted);
    const auto date=planning_node<c::AttributeReference>("date_input",d::LogicalType::DATE,true);
    const auto date_apply=planning_cast<const c::ApplyFunctionExpression>(extract(d::Value("year"),date)->replacement());
    check(!apply->function()->equals(*date_apply->function()),"same field and result type do not conflate interval and DATE kernels");
    const auto wrong=apply->with_new_children({date});
    check(wrong->check_input_data_types().is_failure(),"interval kernel cannot be retargeted to a different source type");
    const auto invalid=compiler.bind_cast(planning_node<c::Cast>(planning_node<c::Literal>(d::Value("bad interval")),d::LogicalType::INTERVAL));
    check(compiler.evaluate_constant(extract(d::Value(d::LogicalType::VARCHAR),invalid)).IsNull(),
        "NULL field prunes a fallible interval source without evaluating it");
    for(const auto *field:{"week","era","julian"})
        rejects([&]{(void)compiler.evaluate_constant(extract(d::Value(field),planning_node<c::Literal>(d::Value::INTERVAL(1,2,3))));},"not recognized");
    rejects([&]{(void)extract(d::Value("year"),planning_node<c::Literal>(d::Value("not an interval")));},"plain resolved");
}
void concat_ws_lp_ingress(d::Connection &connection) {
    const LogicalType varchar{LogicalTypeId::Varchar};
    const auto text=[&](const std::string &value) -> Expression {
        BoundExpression literal{ExpressionKind::TextLiteral,varchar,false};literal.name=value;
        return std::make_shared<const BoundExpression>(std::move(literal));
    };
    const auto call=[&](std::vector<Expression> children) -> Expression {
        BoundExpression value{ExpressionKind::Scalar,varchar,true};value.name="concat_ws";value.children=std::move(children);
        return std::make_shared<const BoundExpression>(std::move(value));
    };
    const auto query_for=[](Expression expression) {
        NativeQuery query;query.native_root=1;query.relational=LogicalPlan{};query.native_blocks.emplace_back();
        test::query_outputs(query,{{"v",expression}});return decode_native_query(encode_native_query(query));
    };
    const auto value_of=[](const c::LogicalPlan::Ptr &plan) {
        return planning_cast<const c::Alias>(planning_cast<const c::Project>(plan)->project_list()[0])->child();
    };
    struct Case {std::vector<Expression> inputs;std::string sql;std::optional<std::string> expected;};
    const std::vector<Case> cases{
        {{text(",")},"concat_ws(',',NULL::VARCHAR)",""},
        {{null_expression(varchar)},"concat_ws(NULL::VARCHAR,NULL::VARCHAR)",{}},
        {{text(","),text("a")},"concat_ws(',','a')","a"},
        {{text("|"),integer_expression(42),null_expression({LogicalTypeId::Blob}),text("x")},"concat_ws('|',42::BIGINT,NULL::BLOB,'x')","42|x"},
        {{text("||"),text("a"),null_expression(varchar),text("b")},"concat_ws('||','a',NULL::VARCHAR,'b')","a||b"},
        {{text(","),null_expression(varchar),null_expression(varchar)},"concat_ws(',',NULL::VARCHAR,NULL::VARCHAR)",""},
        {{text(","),text(""),text("")},"concat_ws(',','','')",","},
        {{text(""),text("é"),text("界")},"concat_ws('','é','界')","é界"},
        {{null_expression(varchar),text("a"),text("b")},"concat_ws(NULL::VARCHAR,'a','b')",{}}};
    for(const auto &item:cases) {
        const auto plan=admitted_scalar_query(connection,query_for(call(item.inputs)));const auto expression=value_of(plan);
        const auto concat=planning_cast<const c::ConcatWs>(expression);
        check(concat && concat->binding_matches_input() && concat->children().size()==std::max<size_t>(2,item.inputs.size()) &&
            !concat->null_intolerant() && concat->nullable()==concat->children()[0]->nullable() &&
            dynamic_cast<const c::ImplicitCastInputTypes *>(&*concat),"CONCAT_WS keeps ordered n-ary/source input and separator NULL contracts");
        const auto actual=CatalystExpressionCompiler(connection,c::AttributeSeq({})).evaluate_constant(expression);
        auto reference=connection.Query("SELECT "+item.sql);check(!reference->HasError(),"native CONCAT_WS oracle binds");const auto chunk=reference->Fetch();
        check(chunk && chunk->size()==1,"native CONCAT_WS oracle returns one row");const auto expected=chunk->GetValue(0,0);
        check(actual.IsNull()==!item.expected && actual.IsNull()==expected.IsNull() &&
            (actual.IsNull() || (actual.GetValue<std::string>()==*item.expected && actual.GetValue<std::string>()==expected.GetValue<std::string>())),
            "CONCAT_WS preserves independent skipped NULL/empty field/Unicode expectations");
        validate_native_optimizer_read_plan(connection,plan,c::OptimizerReadPhase::After);
    }
    auto query=test::scan_query_fixture("concat_ws_source",TableDefinition({},{{1,"sep",varchar,false},{2,"s",varchar,true}}));
    const auto source_call=call({test::query_column(query,1,"sep"),test::query_column(query,1,"s"),null_expression(varchar)});
    test::query_outputs(query,{{"v",source_call}});const auto plan=admitted_scalar_query(connection,decode_native_query(encode_native_query(query)));
    const auto concat=planning_cast<const c::ConcatWs>(value_of(plan));const auto fields=planning_cast<const c::Project>(plan)->child()->output();
    const auto compiled=CatalystExpressionCompiler(connection,c::AttributeSeq(fields)).compile(concat);
    const auto *function=dynamic_cast<const d::BoundFunctionExpression *>(compiled.get());
    check(function && function->BindInfo() && function->GetChildren().size()==3 && !concat->nullable() && concat->references().size()==2,
        "CONCAT_WS retains native per-argument bind data and separator-only nullable rule");
    for(size_t i=0;i<2;++i) {
        const auto *slot=dynamic_cast<const d::BoundReferenceExpression *>(function->GetChildren()[i].get());
        check(slot && slot->Index()==i,"CONCAT_WS binds original arguments into their unique native positions");
    }
    const auto changed=planning_cast<const c::ConcatWs>(concat->with_new_children({planning_node<c::Literal>(d::Value("|")),planning_node<c::Literal>(d::Value(std::string(1,'\0')+"a")),planning_node<c::Literal>(d::Value("b"))}));
    check(changed->binding_matches_input() && changed->function()->equals(*concat->function()) &&
        CatalystExpressionCompiler(connection,c::AttributeSeq({})).evaluate_constant(changed).GetValue<std::string>()==std::string(1,'\0')+"a|b",
        "CONCAT_WS copies preserve native definition and embedded NUL lengths");
    const c::Expression::Children shorter{changed->children()[0], changed->children()[1]};
    rejects([&] { (void)concat->with_new_children(shorter); }, "Incorrect number of children");
    const auto stale = planning_node<c::ConcatWs>(shorter, concat->function());
    check(!stale->resolved(), "CONCAT_WS changed arity requires rebinding native bind data");
    const auto unbound=planning_node<c::ConcatWs>(c::Expression::Children{changed->children()[0]});
    check(!unbound->resolved() && unbound->children().size()==1,"source separator-only shape stays unbound under native minimum arity");
    rejects([&]{(void)planning_node<c::ConcatWs>(c::Expression::Children{});},"separator");
    const std::vector<c::AnnotatedType> types(3,c::AnnotatedType{d::LogicalType::VARCHAR});
    const auto ordinary=bind_native_scalar_function(connection,"main","concat_ws",types);
    const auto forged=planning_node<c::ConcatWs>(c::Expression::Children(concat->children().begin(),concat->children().end()),ordinary);
    rejects([&]{(void)CatalystExpressionCompiler(connection,c::AttributeSeq(fields)).compile(forged);},"qualified native definition");
    const auto forged_plan=planning_node<c::Project>(c::Project::ProjectList{planning_node<c::Alias>(forged,"v")},planning_cast<const c::Project>(plan)->child());
    rejects([&]{validate_native_analyzer_read_plan(connection,forged_plan);},"qualified native definition");
    rejects([&]{validate_native_optimizer_read_plan(connection,post_optimizer_validation_projection(forged_plan),c::OptimizerReadPhase::After);},"qualified native definition");
    for(const auto *consumer:{"in","least"}) {
        auto combined_query=query;BoundExpression value{ExpressionKind::Scalar,varchar,true};value.name=consumer;value.children={source_call,text("a")};
        if(value.name=="in")value.type={LogicalTypeId::Boolean};test::query_outputs(combined_query,{{"v",std::make_shared<const BoundExpression>(value)}});
        const auto combined_plan = admitted_scalar_query(connection, decode_native_query(encode_native_query(combined_query)));
        validate_native_optimizer_read_plan(connection, post_optimizer_validation_projection(combined_plan),
            c::OptimizerReadPhase::After);
    }
    BoundExpression marker{ExpressionKind::Scalar,varchar,true};marker.name="__lemo_native_subquery";marker.integer=1;
    NativeQuery subquery;subquery.native_root=2;subquery.relational=LogicalPlan{};
    NativeQueryBlock root;root.subqueries={{NativeQuerySubqueryKind::Scalar,1,{}}};root.output_schema={{1,"v",{LogicalTypeId::Boolean},true}};
    BoundExpression membership{ExpressionKind::Scalar,{LogicalTypeId::Boolean},true};membership.name="in";membership.children={call({text(","),std::make_shared<const BoundExpression>(marker),null_expression(varchar)}),text("z")};
    root.projections={{"v",std::make_shared<const BoundExpression>(membership)}};
    NativeQueryBlock child;child.parent=2;child.output_schema={{1,"s",varchar,false}};child.projections={{"s",text("a")}};subquery.native_blocks={child,root};
    const auto combined=admitted_scalar_query(connection,decode_native_query(encode_native_query(subquery)));
    c::PlanningBorrow<const c::ConcatWs> nested;
    value_of(combined)->foreach([&](const c::Expression::Ptr &node){if(auto concat=planning_cast<const c::ConcatWs>(node))nested=concat;});
    check(nested && nested->exists([](const c::Expression::Ptr &node){return bool(planning_cast<const c::ScalarSubquery>(node));}),"CONCAT_WS keeps genuine relational operands for later lowering");
    const auto invalid_subquery=planning_node<c::ConcatWs>(c::Expression::Children(nested->children().begin(),nested->children().end()),ordinary);
    const auto invalid_plan=planning_node<c::Project>(c::Project::ProjectList{planning_node<c::Alias>(invalid_subquery,"v")},planning_cast<const c::Project>(combined)->child());
    rejects([&]{validate_native_analyzer_read_plan(connection,invalid_plan);},"qualified native definition");
    rejects([&]{validate_native_optimizer_read_plan(connection,post_optimizer_validation_projection(invalid_plan),c::OptimizerReadPhase::After);},"qualified native definition");
    const auto invalid=value_of(admitted_scalar_query(connection,query_for(call({null_expression(varchar),cast_expression(cast_expression(text("bad"),{LogicalTypeId::Date}),varchar)}))));
    rejects([&]{(void)CatalystExpressionCompiler(connection,c::AttributeSeq({})).evaluate_constant(invalid);},"date field format");
    rejects([&]{(void)admitted_scalar_query(connection,query_for(call({})));},"arity");
    rejects([&]{(void)admitted_scalar_query(connection,query_for(call({null_expression({LogicalTypeId::Blob}),text("x")})));},"plain VARCHAR");
}
void reverse_lp_ingress(d::Connection &connection) {
    const LogicalType varchar{LogicalTypeId::Varchar};
    const auto text=[&](const std::string &value) -> Expression {
        BoundExpression literal{ExpressionKind::TextLiteral,varchar,false};literal.name=value;
        return std::make_shared<const BoundExpression>(std::move(literal));
    };
    const auto call=[&](std::vector<Expression> children) -> Expression {
        BoundExpression value{ExpressionKind::Scalar,varchar,true};value.name="reverse";value.children=std::move(children);
        return std::make_shared<const BoundExpression>(std::move(value));
    };
    const auto query_for=[](Expression expression) {
        NativeQuery query;query.native_root=1;query.relational=LogicalPlan{};query.native_blocks.emplace_back();
        test::query_outputs(query,{{"v",expression}});return decode_native_query(encode_native_query(query));
    };
    const auto value_of=[](const c::LogicalPlan::Ptr &plan) {
        return planning_cast<const c::Alias>(planning_cast<const c::Project>(plan)->project_list()[0])->child();
    };
    struct Case {Expression str;std::string sql;std::optional<std::string> expected;};
    const std::vector<Case> cases{
        {text(""),"reverse('')",""},
        {text("abc"),"reverse('abc')","cba"},
        {text("MotörHead"),"reverse('MotörHead')","daeHrötoM"},
        {text("é界"),"reverse('é界')","界é"},
        {text("́a"),"reverse('́a')","á"},
        {call({text("́a")}),"reverse(reverse('́a'))","á"},
        {null_expression(varchar),"reverse(NULL::VARCHAR)",{}}};
    for(const auto &item:cases) {
        const auto plan=admitted_scalar_query(connection,query_for(call({item.str})));const auto expression=value_of(plan);
        const auto reverse=planning_cast<const c::Reverse>(expression);
        check(reverse && reverse->function() && reverse->binding_matches_input() && reverse->children().size()==1 &&
            reverse->data_type()==d::LogicalType::VARCHAR && dynamic_cast<const c::ImplicitCastInputTypes *>(&*reverse),"REVERSE keeps the standard unary/type identity with native definition");
        const auto actual=CatalystExpressionCompiler(connection,c::AttributeSeq({})).evaluate_constant(expression);
        auto reference=connection.Query("SELECT "+item.sql);check(!reference->HasError(),"native REVERSE oracle binds");const auto chunk=reference->Fetch();
        check(chunk && chunk->size()==1,"native REVERSE oracle returns one row");const auto expected=chunk->GetValue(0,0);
        check(actual.IsNull()==!item.expected && actual.IsNull()==expected.IsNull() &&
            (actual.IsNull() || (actual.GetValue<std::string>()==*item.expected && actual.GetValue<std::string>()==expected.GetValue<std::string>())),
            "REVERSE preserves independent grapheme/empty/NULL expectations, including non-involution");
        validate_native_optimizer_read_plan(connection,plan,c::OptimizerReadPhase::After);
    }
    auto query=test::scan_query_fixture("reverse_source",TableDefinition({},{{1,"s",varchar,true}}));
    const auto source_call=call({test::query_column(query,1,"s")});test::query_outputs(query,{{"v",source_call}});
    const auto plan=admitted_scalar_query(connection,decode_native_query(encode_native_query(query)));
    const auto reverse=planning_cast<const c::Reverse>(value_of(plan));const auto fields=planning_cast<const c::Project>(plan)->child()->output();
    const auto compiled=CatalystExpressionCompiler(connection,c::AttributeSeq(fields)).compile(reverse);
    const auto *function=dynamic_cast<const d::BoundFunctionExpression *>(compiled.get());
    const auto *slot=function && function->GetChildren().size()==1?dynamic_cast<const d::BoundReferenceExpression *>(function->GetChildren()[0].get()):nullptr;
    check(slot && slot->Index()==0 && reverse->references().size()==1 && !reverse->foldable() && reverse->nullable(),
        "REVERSE compiles its actual row operand once to the qualified native unary kernel");
    const auto unbound=planning_node<c::Reverse>(planning_node<c::Literal>(d::Value("é界")));
    check(CatalystExpressionCompiler(connection,c::AttributeSeq({})).evaluate_constant(unbound).GetValue<std::string>()=="界́e",
        "existing source Reverse retains its distinct codepoint adapter");
    const auto changed=planning_cast<const c::Reverse>(reverse->with_new_children({planning_node<c::Literal>(d::Value("é界"))}));
    check(changed->binding_matches_input() && changed->function()->equals(*reverse->function()) &&
        !changed->fast_equals(*unbound) && !changed->canonicalized()->fast_equals(*unbound->canonicalized()) &&
        CatalystExpressionCompiler(connection,c::AttributeSeq({})).evaluate_constant(changed).GetValue<std::string>()=="界é",
        "REVERSE copies retain their native grapheme semantics");
    const auto nul=changed->with_new_children({planning_node<c::Literal>(d::Value(std::string(1,'\0')+"ab"))});
    check(CatalystExpressionCompiler(connection,c::AttributeSeq({})).evaluate_constant(nul).GetValue<std::string>()==std::string("ba",2)+std::string(1,'\0'),
        "REVERSE preserves embedded NUL with explicit byte lengths");
    const auto stale=reverse->with_new_children({planning_node<c::Literal>(d::Value::INTEGER(1))});
    check(!stale->resolved(),"REVERSE refuses changed child types until rebinding");
    for(const auto *consumer:{"in","least"}) {
        auto combined_query=query;BoundExpression value{ExpressionKind::Scalar,varchar,true};value.name=consumer;value.children={source_call,text("a")};
        if(value.name=="in")value.type={LogicalTypeId::Boolean};test::query_outputs(combined_query,{{"v",std::make_shared<const BoundExpression>(value)}});
        const auto combined_plan = admitted_scalar_query(connection, decode_native_query(encode_native_query(combined_query)));
        validate_native_optimizer_read_plan(connection, post_optimizer_validation_projection(combined_plan),
            c::OptimizerReadPhase::After);
    }
    const std::vector<c::AnnotatedType> types{{d::LogicalType::VARCHAR}};
    for(const auto *name:{"reverse","upper"}) {
        const auto ordinary=bind_native_scalar_function(connection,"main",name,types);
        const auto forged=planning_node<c::Reverse>(reverse->child(),ordinary);
        rejects([&]{(void)CatalystExpressionCompiler(connection,c::AttributeSeq(fields)).compile(forged);},"qualified native definition");
        const auto forged_plan=planning_node<c::Project>(c::Project::ProjectList{planning_node<c::Alias>(forged,"v")},planning_cast<const c::Project>(plan)->child());
        rejects([&]{validate_native_analyzer_read_plan(connection,forged_plan);},"qualified native definition");
        rejects([&]{validate_native_optimizer_read_plan(connection,post_optimizer_validation_projection(forged_plan),c::OptimizerReadPhase::After);},"qualified native definition");
    }
    BoundExpression marker{ExpressionKind::Scalar,varchar,true};marker.name="__lemo_native_subquery";marker.integer=1;
    BoundExpression membership{ExpressionKind::Scalar,{LogicalTypeId::Boolean},true};membership.name="in";membership.children={call({std::make_shared<const BoundExpression>(marker)}),text("á")};
    NativeQuery subquery;subquery.native_root=2;subquery.relational=LogicalPlan{};
    NativeQueryBlock root;root.subqueries={{NativeQuerySubqueryKind::Scalar,1,{}}};root.output_schema={{1,"v",{LogicalTypeId::Boolean},true}};root.projections={{"v",std::make_shared<const BoundExpression>(membership)}};
    NativeQueryBlock child;child.parent=2;child.output_schema={{1,"s",varchar,false}};child.projections={{"s",text("́a")}};subquery.native_blocks={child,root};
    const auto combined=admitted_scalar_query(connection,decode_native_query(encode_native_query(subquery)));
    c::Expression::Ptr nested_reverse;
    value_of(combined)->foreach([&](const c::Expression::Ptr &node){if(planning_cast<const c::Reverse>(node))nested_reverse=node;});
    check(nested_reverse && nested_reverse->exists([](const c::Expression::Ptr &node){return bool(planning_cast<const c::ScalarSubquery>(node));}),
        "REVERSE binding probes defer genuine scalar-subquery operands");
    const auto forged=planning_node<c::Reverse>(nested_reverse->children()[0],bind_native_scalar_function(connection,"main","reverse",types));
    const auto forged_plan=planning_node<c::Project>(c::Project::ProjectList{planning_node<c::Alias>(forged,"v")},planning_cast<const c::Project>(combined)->child());
    rejects([&]{validate_native_analyzer_read_plan(connection,forged_plan);},"qualified native definition");
    rejects([&]{validate_native_optimizer_read_plan(connection,post_optimizer_validation_projection(forged_plan),c::OptimizerReadPhase::After);},"qualified native definition");
    const auto invalid=value_of(admitted_scalar_query(connection,query_for(call({cast_expression(cast_expression(text("bad"),{LogicalTypeId::Date}),varchar)}))));
    rejects([&]{(void)CatalystExpressionCompiler(connection,c::AttributeSeq({})).evaluate_constant(invalid);},"date field format");
    rejects([&]{(void)admitted_scalar_query(connection,query_for(call({})));},"arity");
    rejects([&]{(void)admitted_scalar_query(connection,query_for(call({text("a"),text("b")})));},"arity");
    rejects([&]{(void)admitted_scalar_query(connection,query_for(call({null_expression({LogicalTypeId::Blob})})));},"plain VARCHAR");
}
void right_lp_ingress(d::Connection &connection) {
    const LogicalType varchar{LogicalTypeId::Varchar},bigint{LogicalTypeId::BigInt};
    const auto text=[&](const std::string &value) -> Expression {
        BoundExpression literal{ExpressionKind::TextLiteral,varchar,false};literal.name=value;
        return std::make_shared<const BoundExpression>(std::move(literal));
    };
    const auto call=[&](std::vector<Expression> children) -> Expression {
        BoundExpression value{ExpressionKind::Scalar,varchar,true};value.name="right";value.children=std::move(children);
        return std::make_shared<const BoundExpression>(std::move(value));
    };
    const auto query_for=[](Expression expression) {
        NativeQuery query;query.native_root=1;query.relational=LogicalPlan{};query.native_blocks.emplace_back();
        test::query_outputs(query,{{"v",expression}});return decode_native_query(encode_native_query(query));
    };
    const auto value_of=[](const c::LogicalPlan::Ptr &plan) {
        return planning_cast<const c::Alias>(planning_cast<const c::Project>(plan)->project_list()[0])->child();
    };
    struct Case {Expression str,len;std::string sql;std::optional<std::string> expected;};
    const std::vector<Case> cases{
        {text("abc"),integer_expression(0),"right('abc',0)",""},
        {text("abc"),integer_expression(2),"right('abc',2)","bc"},
        {text("abc"),integer_expression(4),"right('abc',4)","abc"},
        {text("abc"),integer_expression(std::numeric_limits<int64_t>::max()),"right('abc',9223372036854775807::BIGINT)","abc"},
        {text("abc"),integer_expression(-1),"right('abc',-1)","bc"},
        {text("abc"),integer_expression(-3),"right('abc',-3)",""},
        {text("abc"),integer_expression(std::numeric_limits<int64_t>::min()),"right('abc',(-9223372036854775807::BIGINT - 1::BIGINT))",""},
        {text("🦆é界"),integer_expression(2),"right('🦆é界',2)","́界"},
        {text("🦆é界"),integer_expression(-1),"right('🦆é界',-1)","é界"},
        {text("abc"),text("2"),"right('abc','2')","bc"},
        {text("abc"),cast_expression(integer_expression(2),{LogicalTypeId::SmallInt}),"right('abc',2::SMALLINT)","bc"},
        {null_expression(varchar),integer_expression(2),"right(NULL::VARCHAR,2)",{}},
        {text("abc"),null_expression(bigint),"right('abc',NULL::BIGINT)",{}},
        {null_expression(varchar),text("bad"),"right(NULL::VARCHAR,'bad')",{}},
        {cast_expression(cast_expression(text("bad"),{LogicalTypeId::Date}),varchar),null_expression(bigint),"right(CAST(CAST('bad' AS DATE) AS VARCHAR),NULL::BIGINT)",{}}};
    for(const auto &item:cases) {
        const auto plan=admitted_scalar_query(connection,query_for(call({item.str,item.len})));const auto expression=value_of(plan);
        const auto left=planning_cast<const c::Right>(expression);const auto body=left?planning_cast<const c::ApplyFunctionExpression>(left->replacement()):c::PlanningBorrow<const c::ApplyFunctionExpression>{};
        check(left && left->binding_matches_input() && left->children().size()==2 && left->right()->data_type()==d::LogicalType::BIGINT && body &&
            left->tree_pattern_bits().contains_pattern(c::TreePattern::RUNTIME_REPLACEABLE),"RIGHT retains standard binary RuntimeReplaceable shape with native replacement");
        check(body->children()[0]->fast_equals(*left->left()) && body->children()[1]->fast_equals(*left->right()),"RIGHT replacement uses exactly the original prepared arguments");
        validate_native_optimizer_read_plan(connection,plan,c::OptimizerReadPhase::After);
        auto reference=connection.Query("SELECT "+item.sql);check(!reference->HasError(),"native RIGHT oracle binds");const auto chunk=reference->Fetch();
        check(chunk && chunk->size()==1,"native RIGHT oracle returns one row");
        const auto expected=chunk->GetValue(0,0),actual=CatalystExpressionCompiler(connection,c::AttributeSeq({})).evaluate_constant(expression);
        check(actual.type()==d::LogicalType::VARCHAR && actual.IsNull()==expected.IsNull() && actual.IsNull()==!item.expected &&
            (actual.IsNull() || (actual.GetValue<std::string>()==*item.expected && actual.GetValue<std::string>()==expected.GetValue<std::string>())),
            "RIGHT preserves independent codepoint/negative-length/literal/NULL expectations");
        const auto canonical=CatalystExpressionCompiler(connection,c::AttributeSeq({})).evaluate_constant(left->canonicalized());
        check(canonical.IsNull()==actual.IsNull() && (actual.IsNull() || canonical.GetValue<std::string>()==actual.GetValue<std::string>()),"RIGHT canonicalized native body preserves values");
    }
    const auto bad=value_of(admitted_scalar_query(connection,query_for(call({text("abc"),text("bad")}))));
    rejects([&]{(void)CatalystExpressionCompiler(connection,c::AttributeSeq({})).evaluate_constant(bad);},"convert");
    auto query=test::scan_query_fixture("right_source",TableDefinition({},{{1,"s",varchar,true},{2,"n",bigint,true},{3,"small",{LogicalTypeId::Integer},false}}));
    const auto source_call=call({test::query_column(query,1,"s"),test::query_column(query,1,"n")});test::query_outputs(query,{{"v",source_call}});
    const auto plan=admitted_scalar_query(connection,decode_native_query(encode_native_query(query)));const auto left=planning_cast<const c::Right>(value_of(plan));
    check(left && left->references().size()==2 && !left->foldable(),"RIGHT keeps both row inputs");
    const auto fields=planning_cast<const c::Project>(plan)->child()->output();const auto compiled=CatalystExpressionCompiler(connection,c::AttributeSeq(fields)).compile(left);
    const auto *function=dynamic_cast<const d::BoundFunctionExpression *>(compiled.get());
    check(function && function->GetChildren().size()==2,"RIGHT compiles to the authenticated native binary function");
    const auto *str_slot=dynamic_cast<const d::BoundReferenceExpression *>(function->GetChildren()[0].get());
    const auto *len_slot=dynamic_cast<const d::BoundReferenceExpression *>(function->GetChildren()[1].get());
    check(str_slot && len_slot && str_slot->Index()==0 && len_slot->Index()==1,"RIGHT replacement rebuilds with bound row slots instead of stale attributes");
    const auto replacement_plan=planning_node<c::ReplaceExpressions>()->apply(plan);
    check(bool(planning_cast<const c::ApplyFunctionExpression>(value_of(replacement_plan))),"existing ReplaceExpressions rule unwraps RIGHT to its authenticated native body");
    validate_native_analyzer_read_plan(connection,replacement_plan);validate_native_optimizer_read_plan(connection,post_optimizer_validation_projection(replacement_plan),c::OptimizerReadPhase::After);
    for(const auto *consumer:{"in","least"}) {
        auto combined_query=query;BoundExpression value{ExpressionKind::Scalar,varchar,true};value.name=consumer;value.children={source_call,text("ab")};
        if(value.name=="in")value.type={LogicalTypeId::Boolean};test::query_outputs(combined_query,{{"v",std::make_shared<const BoundExpression>(value)}});
        const auto combined_plan = admitted_scalar_query(connection, decode_native_query(encode_native_query(combined_query)));
        validate_native_optimizer_read_plan(connection, post_optimizer_validation_projection(combined_plan),
            c::OptimizerReadPhase::After);
    }
    const std::vector<c::AnnotatedType> types{{d::LogicalType::VARCHAR},{d::LogicalType::BIGINT}};
    for(const auto *name:{"right","left","right_grapheme"}) {
        const auto ordinary=bind_native_scalar_function(connection,"main",name,types);
        const auto forged=planning_node<c::Right>(left->left(),left->right(),ordinary);
        rejects([&]{(void)CatalystExpressionCompiler(connection,c::AttributeSeq(fields)).compile(forged);},"qualified native definition");
        const auto forged_plan=planning_node<c::Project>(c::Project::ProjectList{planning_node<c::Alias>(forged,"v")},planning_cast<const c::Project>(plan)->child());
        rejects([&]{validate_native_analyzer_read_plan(connection,forged_plan);},"qualified native definition");
        rejects([&]{validate_native_optimizer_read_plan(connection,post_optimizer_validation_projection(forged_plan),c::OptimizerReadPhase::After);},"qualified native definition");
        rejects([&]{(void)planning_node<c::ReplaceExpressions>()->apply(forged_plan);},"qualified native definition");
        rejects([&]{(void)forged->canonicalized();},"qualified native definition");
        const auto body=planning_node<c::ApplyFunctionExpression>(ordinary,c::Expression::Children{left->left(),left->right()});
        const auto unwrapped=planning_node<c::Project>(c::Project::ProjectList{planning_node<c::Alias>(body,"v")},planning_cast<const c::Project>(plan)->child());
        rejects([&]{validate_native_analyzer_read_plan(connection,unwrapped);},"expression family is not yet supported");
        rejects([&]{validate_native_optimizer_read_plan(connection,post_optimizer_validation_projection(unwrapped),c::OptimizerReadPhase::After);},"expression family is not yet supported");
    }
    const auto opposite=planning_node<c::Right>(left->left(),left->right(),bind_native_left_function(connection,types));
    rejects([&]{(void)opposite->replacement();},"qualified native definition");
    rejects([&]{(void)opposite->canonicalized();},"qualified native definition");
    const auto opposite_plan=planning_node<c::Project>(c::Project::ProjectList{planning_node<c::Alias>(opposite,"v")},planning_cast<const c::Project>(plan)->child());
    rejects([&]{(void)planning_node<c::ReplaceExpressions>()->apply(opposite_plan);},"qualified native definition");
    const auto changed=planning_cast<const c::Right>(left->with_new_children({planning_node<c::Literal>(d::Value("abc")),planning_node<c::Literal>(d::Value::BIGINT(-1))}));
    const auto changed_body=planning_cast<const c::ApplyFunctionExpression>(changed->replacement());
    check(changed->binding_matches_input() && changed_body->children()[0]->fast_equals(*changed->left()) && changed_body->children()[1]->fast_equals(*changed->right()) &&
        CatalystExpressionCompiler(connection,c::AttributeSeq({})).evaluate_constant(changed).GetValue<std::string>()=="bc","RIGHT copy rebuilds the real native replacement");
    const auto nul=changed->with_new_children({planning_node<c::Literal>(d::Value(std::string(1,'\0')+"ab")),planning_node<c::Literal>(d::Value::BIGINT(2))});
    check(CatalystExpressionCompiler(connection,c::AttributeSeq({})).evaluate_constant(nul).GetValue<std::string>()=="ab","RIGHT uses explicit lengths across NUL fields");
    const auto stale=left->with_new_children({left->left(),planning_node<c::Literal>(d::Value::INTEGER(2))});check(!stale->resolved(),"RIGHT changed count type requires rebinding");
    const auto unbound=planning_node<c::Right>(planning_node<c::Literal>(d::Value("abc")),planning_node<c::Literal>(d::Value::INTEGER(-1)));
    const auto fallback=planning_cast<const c::If>(unbound->replacement());
    const auto inner=fallback?planning_cast<const c::If>(fallback->false_value()):c::PlanningBorrow<const c::If>{};
    const auto suffix=inner?planning_cast<const c::Substring>(inner->false_value()):c::PlanningBorrow<const c::Substring>{};
    const auto negated=suffix?planning_cast<const c::UnaryMinus>(suffix->second()):c::PlanningBorrow<const c::UnaryMinus>{};
    check(!unbound->resolved() && fallback && planning_cast<const c::IsNull>(fallback->predicate()) && inner &&
        planning_cast<const c::LessThanOrEqual>(inner->predicate()) && negated && !negated->fail_on_error() &&
        planning_cast<const c::Literal>(suffix->third())->value().GetValue<int32_t>()==std::numeric_limits<int32_t>::max(),
        "unbound RIGHT retains Spark's NULL/nonpositive/legacy-negation Substring fallback graph");
    const auto unresolved=planning_node<c::Right>(planning_node<c::UnresolvedAttribute>(std::vector<std::string>{"s"}),planning_node<c::Literal>(d::Value::INTEGER(1)));
    check(!unresolved->resolved(),"RIGHT construction does not demand an unresolved source datatype");
    BoundExpression marker{ExpressionKind::Scalar,{LogicalTypeId::Integer},true};marker.name="__lemo_native_subquery";marker.integer=1;
    BoundExpression membership{ExpressionKind::Scalar,{LogicalTypeId::Boolean},true};membership.name="in";membership.children={call({text("abc"),std::make_shared<const BoundExpression>(marker)}),text("bc")};
    NativeQuery subquery;subquery.native_root=2;subquery.relational=LogicalPlan{};
    NativeQueryBlock root;root.subqueries={{NativeQuerySubqueryKind::Scalar,1,{}}};root.output_schema={{1,"v",{LogicalTypeId::Boolean},true}};root.projections={{"v",std::make_shared<const BoundExpression>(membership)}};
    NativeQueryBlock child;child.parent=2;child.output_schema={{1,"n",{LogicalTypeId::Integer},false}};child.projections={{"n",cast_expression(integer_expression(-1),{LogicalTypeId::Integer})}};subquery.native_blocks={child,root};
    const auto combined=admitted_scalar_query(connection,decode_native_query(encode_native_query(subquery)));
    check(value_of(combined)->exists([](const c::Expression::Ptr &node){return bool(planning_cast<const c::Right>(node));}) &&
        value_of(combined)->exists([](const c::Expression::Ptr &node){return bool(planning_cast<const c::ScalarSubquery>(node));}),"RIGHT type probes do not evaluate real scalar-subquery input");
    auto bad_column=query;test::query_outputs(bad_column,{{"v",call({text("abc"),test::query_column(query,1,"s")})}});
    rejects([&]{(void)admitted_scalar_query(connection,bad_column);},"native implicit BIGINT binding");
    rejects([&]{(void)admitted_scalar_query(connection,query_for(call({text("a")})));},"arity");
    rejects([&]{(void)admitted_scalar_query(connection,query_for(call({null_expression({LogicalTypeId::Blob}),integer_expression(2)})));},"plain VARCHAR");
}
void lpad_lp_ingress(d::Connection &connection) {
    const LogicalType varchar{LogicalTypeId::Varchar},integer{LogicalTypeId::Integer};
    const auto text=[&](const std::string &value) -> Expression {
        BoundExpression literal{ExpressionKind::TextLiteral,varchar,false};literal.name=value;
        return std::make_shared<const BoundExpression>(std::move(literal));
    };
    const auto call=[&](std::vector<Expression> children) -> Expression {
        BoundExpression value{ExpressionKind::Scalar,varchar,true};value.name="lpad";value.children=std::move(children);
        return std::make_shared<const BoundExpression>(std::move(value));
    };
    const auto query_for=[](Expression expression) {
        NativeQuery query;query.native_root=1;query.relational=LogicalPlan{};query.native_blocks.emplace_back();
        test::query_outputs(query,{{"v",expression}});return decode_native_query(encode_native_query(query));
    };
    const auto value_of=[](const c::LogicalPlan::Ptr &plan) {
        return planning_cast<const c::Alias>(planning_cast<const c::Project>(plan)->project_list()[0])->child();
    };
    struct Case {std::vector<Expression> args;std::string sql;std::optional<std::string> expected;};
    const std::vector<Case> cases{
        {{text("hi"),integer_expression(5)},"lpad('hi',5,' ')","   hi"},
        {{text("hi"),integer_expression(5),text("??")},"lpad('hi',5,'??')","???hi"},
        {{text("hi"),integer_expression(1),text("??")},"lpad('hi',1,'??')","h"},
        {{text("ab"),integer_expression(7),text("xy😀")},"lpad('ab',7,'xy😀')","xy😀xyab"},
        {{text("🦆a"),integer_expression(1),text("x")},"lpad('🦆a',1,'x')","🦆"},
        {{text("é"),integer_expression(1),text("x")},"lpad('é',1,'x')","e"},
        {{text("Base"),integer_expression(2),text("")},"lpad('Base',2,'')","Ba"},
        {{text("hi"),integer_expression(-1),text("x")},"lpad('hi',-1,'x')",""},
        {{text("hi"),integer_expression(0),text("")},"lpad('hi',0,'')",""},
        {{text("hi"),cast_expression(integer_expression(5),{LogicalTypeId::SmallInt}),text("x")},"lpad('hi',5::SMALLINT,'x')","xxxhi"},
        {{text("hi"),text("5"),text("x")},"lpad('hi',CAST('5' AS INTEGER),'x')","xxxhi"},
        {{null_expression(varchar),integer_expression(5),text("x")},"lpad(NULL::VARCHAR,5,'x')",{}},
        {{text("hi"),null_expression(integer),text("x")},"lpad('hi',NULL::INTEGER,'x')",{}},
        {{text("hi"),integer_expression(5),null_expression(varchar)},"lpad('hi',5,NULL::VARCHAR)",{}},
        {{text("hi"),null_expression(varchar),text("x")},"lpad('hi',CAST(NULL::VARCHAR AS INTEGER),'x')",{}},
        {{null_expression(varchar),text("bad"),text("x")},"lpad(NULL::VARCHAR,CAST('bad' AS INTEGER),'x')",{}},
        {{text("hi"),text("bad"),null_expression(varchar)},"lpad('hi',CAST('bad' AS INTEGER),NULL::VARCHAR)",{}}};
    for(const auto &item:cases) {
        const auto plan=admitted_scalar_query(connection,query_for(call(item.args)));const auto expression=value_of(plan);
        const auto lpad=planning_cast<const c::StringLPad>(expression);
        check(lpad && lpad->binding_matches_input() && lpad->children().size()==3 && lpad->second()->data_type()==d::LogicalType::INTEGER && lpad->throwable(),
            "LPAD retains standard ternary node, INTEGER binding and fallible native definition");
        if(item.args.size()==2)check(planning_cast<const c::Literal>(lpad->third())->value().GetValue<std::string>()==" ","two-argument LPAD injects the established explicit default space");
        validate_native_optimizer_read_plan(connection,plan,c::OptimizerReadPhase::After);
        auto reference = connection.Query("SELECT " + item.sql);
        if (reference->HasError()) throw std::runtime_error("native LPAD oracle failed for " + item.sql + ": " + reference->GetError());
        const auto chunk = reference->Fetch();
        check(chunk && chunk->size()==1,"native LPAD oracle returns one row");
        const auto expected=chunk->GetValue(0,0),actual=CatalystExpressionCompiler(connection,c::AttributeSeq({})).evaluate_constant(expression);
        check(actual.type()==d::LogicalType::VARCHAR && actual.IsNull()==expected.IsNull() && actual.IsNull()==!item.expected &&
            (actual.IsNull() || (actual.GetValue<std::string>()==*item.expected && actual.GetValue<std::string>()==expected.GetValue<std::string>())),
            "LPAD preserves independent default/Unicode/truncation/negative/NULL expectations");
    }
    const auto insufficient=value_of(admitted_scalar_query(connection,query_for(call({text("hi"),integer_expression(5),text("")}))));
    auto empty_pad_reference=connection.Query("SELECT lpad('hi',5,'')");check(empty_pad_reference->HasError(),"native LPAD empty padding errors when more characters are needed");
    rejects([&]{(void)CatalystExpressionCompiler(connection,c::AttributeSeq({})).evaluate_constant(insufficient);},"Insufficient padding");
    const auto bad_length=value_of(admitted_scalar_query(connection,query_for(call({text("hi"),text("bad"),text("x")}))));
    rejects([&]{(void)CatalystExpressionCompiler(connection,c::AttributeSeq({})).evaluate_constant(bad_length);},"convert");
    const auto oversized=value_of(admitted_scalar_query(connection,query_for(call({text(""),integer_expression(1100000000),text("😀")}))));
    auto size_reference=connection.Query("SELECT lpad('',1100000000,'😀')");check(size_reference->HasError(),"native LPAD size oracle rejects before allocation");
    rejects([&]{(void)CatalystExpressionCompiler(connection,c::AttributeSeq({})).evaluate_constant(oversized);},"maximum supported string size");
    auto query=test::scan_query_fixture("lpad_source",TableDefinition({},{{1,"s",varchar,true},{2,"n",integer,true},{3,"p",varchar,false},{4,"wide",{LogicalTypeId::BigInt},false}}));
    for(bool explicit_pad:{false,true}) {
        auto composite=query;std::vector<Expression> args{test::query_column(query,1,"s"),test::query_column(query,1,"n")};if(explicit_pad)args.push_back(test::query_column(query,1,"p"));
        const auto source_call=call(args);test::query_outputs(composite,{{"v",source_call}});
        const auto plan=admitted_scalar_query(connection,decode_native_query(encode_native_query(composite)));const auto lpad=planning_cast<const c::StringLPad>(value_of(plan));
        check(lpad && lpad->references().size()==args.size() && lpad->nullable() && !lpad->foldable(),"LPAD retains actual row inputs and explicit default ownership");
        const auto fields=planning_cast<const c::Project>(plan)->child()->output();
        check(CatalystExpressionCompiler(connection,c::AttributeSeq(fields)).compile(lpad)->GetReturnType()==d::LogicalType::VARCHAR,"LPAD row input uses existing native projection compiler");
        for(const auto *consumer:{"in","least"}) {
            auto combined_query=query;BoundExpression value{ExpressionKind::Scalar,varchar,true};value.name=consumer;value.children={source_call,text("xxxhi")};
            if(value.name=="in")value.type={LogicalTypeId::Boolean};test::query_outputs(combined_query,{{"v",std::make_shared<const BoundExpression>(value)}});
            const auto combined_plan = admitted_scalar_query(connection, decode_native_query(encode_native_query(combined_query)));
            validate_native_optimizer_read_plan(connection, post_optimizer_validation_projection(combined_plan),
                c::OptimizerReadPhase::After);
        }
        const std::vector<c::AnnotatedType> types{{d::LogicalType::VARCHAR},{d::LogicalType::INTEGER},{d::LogicalType::VARCHAR}};
        for(const auto *name:{"lpad","rpad"}) {
            const auto ordinary=bind_native_scalar_function(connection,"main",name,types);
            const auto forged=planning_node<c::StringLPad>(lpad->first(),lpad->second(),lpad->third(),ordinary);
            rejects([&]{(void)CatalystExpressionCompiler(connection,c::AttributeSeq(fields)).compile(forged);},"qualified native definition");
            const auto forged_plan=planning_node<c::Project>(c::Project::ProjectList{planning_node<c::Alias>(forged,"v")},planning_cast<const c::Project>(plan)->child());
            rejects([&]{validate_native_analyzer_read_plan(connection,forged_plan);},"qualified native definition");
            rejects([&]{validate_native_optimizer_read_plan(connection, post_optimizer_validation_projection(forged_plan), c::OptimizerReadPhase::After);},"qualified native definition");
        }
    }
    auto wrong_length=query;test::query_outputs(wrong_length,{{"v",call({text("hi"),test::query_column(query,1,"wide"),text("x")})}});
    auto wide_reference=connection.Query("SELECT lpad('hi',v,'x') FROM (VALUES(5::BIGINT)) t(v)");check(wide_reference->HasError(),"native LPAD rejects computed BIGINT narrowing");
    rejects([&]{(void)admitted_scalar_query(connection,wrong_length);},"native implicit INTEGER binding");
    rejects([&]{(void)admitted_scalar_query(connection,query_for(call({text("hi"),integer_expression(std::numeric_limits<int64_t>::max()),text("x")})));},"native implicit INTEGER binding");
    rejects([&]{(void)admitted_scalar_query(connection,query_for(call({text("hi"),null_expression({LogicalTypeId::BigInt}),text("x")})));},"native implicit INTEGER binding");
    auto text_column=query;test::query_outputs(text_column,{{"v",call({text("hi"),test::query_column(query,1,"p"),text("x")})}});
    rejects([&]{(void)admitted_scalar_query(connection,text_column);},"native implicit INTEGER binding");
    BoundExpression marker{ExpressionKind::Scalar,integer,true};marker.name="__lemo_native_subquery";marker.integer=1;
    BoundExpression membership{ExpressionKind::Scalar,{LogicalTypeId::Boolean},true};membership.name="in";
    membership.children={call({text("hi"),std::make_shared<const BoundExpression>(marker),text("x")}),text("xxxhi")};
    NativeQuery subquery;subquery.native_root=2;subquery.relational=LogicalPlan{};
    NativeQueryBlock root;root.subqueries={{NativeQuerySubqueryKind::Scalar,1,{}}};root.output_schema={{1,"v",{LogicalTypeId::Boolean},true}};root.projections={{"v",std::make_shared<const BoundExpression>(membership)}};
    NativeQueryBlock child;child.parent=2;child.output_schema={{1,"n",integer,false}};child.projections={{"n",cast_expression(integer_expression(5),integer)}};subquery.native_blocks={child,root};
    const auto combined=admitted_scalar_query(connection,decode_native_query(encode_native_query(subquery)));
    check(value_of(combined)->exists([](const c::Expression::Ptr &node){return bool(planning_cast<const c::StringLPad>(node));}) &&
        value_of(combined)->exists([](const c::Expression::Ptr &node){return bool(planning_cast<const c::ScalarSubquery>(node));}),"LPAD type probes do not compile the real scalar-subquery length input");
    const auto node=planning_cast<const c::StringLPad>(value_of(admitted_scalar_query(connection,query_for(call({text("a"),integer_expression(3),text("x")})))));
    const auto closed=node->with_new_children({planning_node<c::Literal>(d::Value("a")),planning_node<c::Literal>(d::Value::INTEGER(3)),planning_node<c::Literal>(d::Value(std::string(1,'\0')))});
    check(CatalystExpressionCompiler(connection,c::AttributeSeq({})).evaluate_constant(closed).GetValue<std::string>()==std::string(2,'\0')+"a","LPAD native padding preserves NUL characters");
    const auto stale=node->with_new_children({node->first(),planning_node<c::Literal>(d::Value::BIGINT(3)),node->third()});check(!stale->resolved(),"LPAD changed length type requires rebinding");
    rejects([&]{(void)admitted_scalar_query(connection,query_for(call({text("a")})));},"arity");
    rejects([&]{(void)admitted_scalar_query(connection,query_for(call({text("a"),integer_expression(3),null_expression({LogicalTypeId::Blob})})));},"plain VARCHAR");
}
void rpad_lp_ingress(d::Connection &connection) {
    const LogicalType varchar{LogicalTypeId::Varchar},integer{LogicalTypeId::Integer};
    const auto text=[&](const std::string &value) -> Expression {
        BoundExpression literal{ExpressionKind::TextLiteral,varchar,false};literal.name=value;
        return std::make_shared<const BoundExpression>(std::move(literal));
    };
    const auto call=[&](std::vector<Expression> children) -> Expression {
        BoundExpression value{ExpressionKind::Scalar,varchar,true};value.name="rpad";value.children=std::move(children);
        return std::make_shared<const BoundExpression>(std::move(value));
    };
    const auto query_for=[](Expression expression) {
        NativeQuery query;query.native_root=1;query.relational=LogicalPlan{};query.native_blocks.emplace_back();
        test::query_outputs(query,{{"v",expression}});return decode_native_query(encode_native_query(query));
    };
    const auto value_of=[](const c::LogicalPlan::Ptr &plan) {
        return planning_cast<const c::Alias>(planning_cast<const c::Project>(plan)->project_list()[0])->child();
    };
    struct Case {std::vector<Expression> args;std::string sql;std::optional<std::string> expected;};
    const std::vector<Case> cases{
        {{text("hi"),integer_expression(5)},"rpad('hi',5,' ')","hi   "},
        {{text("hi"),integer_expression(5),text("??")},"rpad('hi',5,'??')","hi???"},
        {{text("hi"),integer_expression(1),text("??")},"rpad('hi',1,'??')","h"},
        {{text("ab"),integer_expression(7),text("xy😀")},"rpad('ab',7,'xy😀')","abxy😀xy"},
        {{text("🦆a"),integer_expression(1),text("x")},"rpad('🦆a',1,'x')","🦆"},
        {{text("é"),integer_expression(1),text("x")},"rpad('é',1,'x')","e"},
        {{text("Base"),integer_expression(2),text("")},"rpad('Base',2,'')","Ba"},
        {{text("hi"),integer_expression(-1),text("x")},"rpad('hi',-1,'x')",""},
        {{text("hi"),integer_expression(0),text("")},"rpad('hi',0,'')",""},
        {{text("hi"),cast_expression(integer_expression(5),{LogicalTypeId::SmallInt}),text("x")},"rpad('hi',5::SMALLINT,'x')","hixxx"},
        {{text("hi"),text("5"),text("x")},"rpad('hi',CAST('5' AS INTEGER),'x')","hixxx"},
        {{null_expression(varchar),integer_expression(5),text("x")},"rpad(NULL::VARCHAR,5,'x')",{}},
        {{text("hi"),null_expression(integer),text("x")},"rpad('hi',NULL::INTEGER,'x')",{}},
        {{text("hi"),integer_expression(5),null_expression(varchar)},"rpad('hi',5,NULL::VARCHAR)",{}},
        {{text("hi"),null_expression(varchar),text("x")},"rpad('hi',CAST(NULL::VARCHAR AS INTEGER),'x')",{}},
        {{null_expression(varchar),text("bad"),text("x")},"rpad(NULL::VARCHAR,CAST('bad' AS INTEGER),'x')",{}},
        {{text("hi"),text("bad"),null_expression(varchar)},"rpad('hi',CAST('bad' AS INTEGER),NULL::VARCHAR)",{}}};
    for(const auto &item:cases) {
        const auto plan=admitted_scalar_query(connection,query_for(call(item.args)));const auto expression=value_of(plan);
        const auto lpad=planning_cast<const c::StringRPad>(expression);
        check(lpad && lpad->binding_matches_input() && lpad->children().size()==3 && lpad->second()->data_type()==d::LogicalType::INTEGER && lpad->throwable(),
            "RPAD retains standard ternary node, INTEGER binding and fallible native definition");
        if(item.args.size()==2)check(planning_cast<const c::Literal>(lpad->third())->value().GetValue<std::string>()==" ","two-argument RPAD injects the established explicit default space");
        validate_native_optimizer_read_plan(connection,plan,c::OptimizerReadPhase::After);
        auto reference = connection.Query("SELECT " + item.sql);
        if (reference->HasError()) throw std::runtime_error("native RPAD oracle failed for " + item.sql + ": " + reference->GetError());
        const auto chunk = reference->Fetch();
        check(chunk && chunk->size()==1,"native RPAD oracle returns one row");
        const auto expected=chunk->GetValue(0,0),actual=CatalystExpressionCompiler(connection,c::AttributeSeq({})).evaluate_constant(expression);
        check(actual.type()==d::LogicalType::VARCHAR && actual.IsNull()==expected.IsNull() && actual.IsNull()==!item.expected &&
            (actual.IsNull() || (actual.GetValue<std::string>()==*item.expected && actual.GetValue<std::string>()==expected.GetValue<std::string>())),
            "RPAD preserves independent default/Unicode/truncation/negative/NULL expectations");
    }
    const auto insufficient=value_of(admitted_scalar_query(connection,query_for(call({text("hi"),integer_expression(5),text("")}))));
    auto empty_pad_reference=connection.Query("SELECT rpad('hi',5,'')");check(empty_pad_reference->HasError(),"native RPAD empty padding errors when more characters are needed");
    rejects([&]{(void)CatalystExpressionCompiler(connection,c::AttributeSeq({})).evaluate_constant(insufficient);},"Insufficient padding");
    const auto bad_length=value_of(admitted_scalar_query(connection,query_for(call({text("hi"),text("bad"),text("x")}))));
    rejects([&]{(void)CatalystExpressionCompiler(connection,c::AttributeSeq({})).evaluate_constant(bad_length);},"convert");
    const auto oversized=value_of(admitted_scalar_query(connection,query_for(call({text(""),integer_expression(1100000000),text("😀")}))));
    auto size_reference=connection.Query("SELECT rpad('',1100000000,'😀')");check(size_reference->HasError(),"native RPAD size oracle rejects before allocation");
    rejects([&]{(void)CatalystExpressionCompiler(connection,c::AttributeSeq({})).evaluate_constant(oversized);},"maximum supported string size");
    auto query=test::scan_query_fixture("rpad_source",TableDefinition({},{{1,"s",varchar,true},{2,"n",integer,true},{3,"p",varchar,false},{4,"wide",{LogicalTypeId::BigInt},false}}));
    for(bool explicit_pad:{false,true}) {
        auto composite=query;std::vector<Expression> args{test::query_column(query,1,"s"),test::query_column(query,1,"n")};if(explicit_pad)args.push_back(test::query_column(query,1,"p"));
        const auto source_call=call(args);test::query_outputs(composite,{{"v",source_call}});
        const auto plan=admitted_scalar_query(connection,decode_native_query(encode_native_query(composite)));const auto lpad=planning_cast<const c::StringRPad>(value_of(plan));
        check(lpad && lpad->references().size()==args.size() && lpad->nullable() && !lpad->foldable(),"RPAD retains actual row inputs and explicit default ownership");
        const auto fields=planning_cast<const c::Project>(plan)->child()->output();
        check(CatalystExpressionCompiler(connection,c::AttributeSeq(fields)).compile(lpad)->GetReturnType()==d::LogicalType::VARCHAR,"RPAD row input uses existing native projection compiler");
        for(const auto *consumer:{"in","least"}) {
            auto combined_query=query;BoundExpression value{ExpressionKind::Scalar,varchar,true};value.name=consumer;value.children={source_call,text("hixxx")};
            if(value.name=="in")value.type={LogicalTypeId::Boolean};test::query_outputs(combined_query,{{"v",std::make_shared<const BoundExpression>(value)}});
            const auto combined_plan = admitted_scalar_query(connection, decode_native_query(encode_native_query(combined_query)));
            validate_native_optimizer_read_plan(connection, post_optimizer_validation_projection(combined_plan),
                c::OptimizerReadPhase::After);
        }
        const std::vector<c::AnnotatedType> types{{d::LogicalType::VARCHAR},{d::LogicalType::INTEGER},{d::LogicalType::VARCHAR}};
        for(const auto &ordinary:{bind_native_scalar_function(connection,"main","rpad",types),
                bind_native_scalar_function(connection,"main","lpad",types),bind_native_lpad_function(connection,types)}) {
            const auto forged=planning_node<c::StringRPad>(lpad->first(),lpad->second(),lpad->third(),ordinary);
            rejects([&]{(void)CatalystExpressionCompiler(connection,c::AttributeSeq(fields)).compile(forged);},"qualified native definition");
            const auto forged_plan=planning_node<c::Project>(c::Project::ProjectList{planning_node<c::Alias>(forged,"v")},planning_cast<const c::Project>(plan)->child());
            rejects([&]{validate_native_analyzer_read_plan(connection,forged_plan);},"qualified native definition");
            rejects([&]{validate_native_optimizer_read_plan(connection, post_optimizer_validation_projection(forged_plan), c::OptimizerReadPhase::After);},"qualified native definition");
        }
    }
    auto wrong_length=query;test::query_outputs(wrong_length,{{"v",call({text("hi"),test::query_column(query,1,"wide"),text("x")})}});
    auto wide_reference=connection.Query("SELECT rpad('hi',v,'x') FROM (VALUES(5::BIGINT)) t(v)");check(wide_reference->HasError(),"native RPAD rejects computed BIGINT narrowing");
    rejects([&]{(void)admitted_scalar_query(connection,wrong_length);},"native implicit INTEGER binding");
    rejects([&]{(void)admitted_scalar_query(connection,query_for(call({text("hi"),integer_expression(std::numeric_limits<int64_t>::max()),text("x")})));},"native implicit INTEGER binding");
    rejects([&]{(void)admitted_scalar_query(connection,query_for(call({text("hi"),null_expression({LogicalTypeId::BigInt}),text("x")})));},"native implicit INTEGER binding");
    auto text_column=query;test::query_outputs(text_column,{{"v",call({text("hi"),test::query_column(query,1,"p"),text("x")})}});
    rejects([&]{(void)admitted_scalar_query(connection,text_column);},"native implicit INTEGER binding");
    BoundExpression marker{ExpressionKind::Scalar,integer,true};marker.name="__lemo_native_subquery";marker.integer=1;
    BoundExpression membership{ExpressionKind::Scalar,{LogicalTypeId::Boolean},true};membership.name="in";
    membership.children={call({text("hi"),std::make_shared<const BoundExpression>(marker),text("x")}),text("hixxx")};
    NativeQuery subquery;subquery.native_root=2;subquery.relational=LogicalPlan{};
    NativeQueryBlock root;root.subqueries={{NativeQuerySubqueryKind::Scalar,1,{}}};root.output_schema={{1,"v",{LogicalTypeId::Boolean},true}};root.projections={{"v",std::make_shared<const BoundExpression>(membership)}};
    NativeQueryBlock child;child.parent=2;child.output_schema={{1,"n",integer,false}};child.projections={{"n",cast_expression(integer_expression(5),integer)}};subquery.native_blocks={child,root};
    const auto combined=admitted_scalar_query(connection,decode_native_query(encode_native_query(subquery)));
    check(value_of(combined)->exists([](const c::Expression::Ptr &node){return bool(planning_cast<const c::StringRPad>(node));}) &&
        value_of(combined)->exists([](const c::Expression::Ptr &node){return bool(planning_cast<const c::ScalarSubquery>(node));}),"RPAD type probes do not compile the real scalar-subquery length input");
    const auto node=planning_cast<const c::StringRPad>(value_of(admitted_scalar_query(connection,query_for(call({text("a"),integer_expression(3),text("x")})))));
    const auto closed=node->with_new_children({planning_node<c::Literal>(d::Value("a")),planning_node<c::Literal>(d::Value::INTEGER(3)),planning_node<c::Literal>(d::Value(std::string(1,'\0')))});
    check(CatalystExpressionCompiler(connection,c::AttributeSeq({})).evaluate_constant(closed).GetValue<std::string>()==std::string("a")+std::string(2,'\0'),"RPAD native padding preserves NUL characters");
    const auto unbound=planning_node<c::StringRPad>(planning_node<c::Literal>(d::Value("hi")),planning_node<c::Literal>(d::Value::INTEGER(5)));
    check(!unbound->resolved() && unbound->children().size()==3 && planning_cast<const c::Literal>(unbound->third())->value().GetValue<std::string>()==" ",
        "Spark StringRPad two-argument constructor keeps the explicit default space without inventing native qualification");
    const auto stale=node->with_new_children({node->first(),planning_node<c::Literal>(d::Value::BIGINT(3)),node->third()});check(!stale->resolved(),"RPAD changed length type requires rebinding");
    rejects([&]{(void)admitted_scalar_query(connection,query_for(call({text("a")})));},"arity");
    rejects([&]{(void)admitted_scalar_query(connection,query_for(call({text("a"),integer_expression(3),null_expression({LogicalTypeId::Blob})})));},"plain VARCHAR");
}
void trim_lp_ingress(d::Connection &connection) {
    const LogicalType varchar{LogicalTypeId::Varchar};
    const auto text=[&](const std::string &value) -> Expression {
        BoundExpression literal{ExpressionKind::TextLiteral,varchar,false};literal.name=value;
        return std::make_shared<const BoundExpression>(std::move(literal));
    };
    const auto call=[&](std::vector<Expression> children) -> Expression {
        BoundExpression value{ExpressionKind::Scalar,varchar,true};value.name="btrim";value.children=std::move(children);
        return std::make_shared<const BoundExpression>(std::move(value));
    };
    const auto query_for=[](Expression expression) {
        NativeQuery query;query.native_root=1;query.relational=LogicalPlan{};query.native_blocks.emplace_back();
        test::query_outputs(query,{{"v",expression}});return decode_native_query(encode_native_query(query));
    };
    const auto value_of=[](const c::LogicalPlan::Ptr &plan) {
        return planning_cast<const c::Alias>(planning_cast<const c::Project>(plan)->project_list()[0])->child();
    };
    struct Case {std::vector<Expression> args;std::string sql;std::optional<std::string> expected;};
    const std::vector<Case> cases{
        {{text(" aa  ")},"trim(' aa  ')","aa"},
        {{text(" x ")},"trim(' x ')","x"},
        {{text(" x ")},"trim(' x ')","x"},
        {{text("\t x \n")},"trim(chr(9)||' x '||chr(10))","\t x \n"},
        {{text(" x "),text(" ")},"trim(' x ',' ')"," x "},
        {{text(" a "),text("")},"trim(' a ','')"," a "},
        {{text("aabbXba"),text("ab")},"trim('aabbXba','ab')","X"},
        {{text("花花世界花花"),text("花 ")},"trim('花花世界花花','花 ')","世界"},
        {{text("éXeé"),text("é")},"trim('éXeé','é')","X"},
        {{text("AbA"),text("a")},"trim('AbA','a')","AbA"},
        {{text("")},"trim('')",""},
        {{text("   ")},"trim('   ')",""},
        {{null_expression(varchar)},"trim(NULL::VARCHAR)",{}},
        {{null_expression(varchar),text("a")},"trim(NULL::VARCHAR,'a')",{}},
        {{text("a"),null_expression(varchar)},"trim('a',NULL::VARCHAR)",{}},
        {{text(""),null_expression(varchar)},"trim('',NULL::VARCHAR)",{}}};
    for(const auto &item:cases) {
        const auto plan=admitted_scalar_query(connection,query_for(call(item.args)));const auto expression=value_of(plan);
        const auto trim=planning_cast<const c::StringTrim>(expression);
        check(trim && trim->binding_matches_input() && trim->children().size()==item.args.size() &&
            bool(trim->trim_str())==(item.args.size()==2) && trim->direction()=="BOTH","BTRIM retains standard source/optional trim shape");
        validate_native_optimizer_read_plan(connection,plan,c::OptimizerReadPhase::After);
        auto reference=connection.Query("SELECT "+item.sql);check(!reference->HasError(),"native TRIM oracle binds");
        const auto chunk=reference->Fetch();check(chunk && chunk->size()==1,"native TRIM oracle returns one row");
        const auto expected=chunk->GetValue(0,0),actual=CatalystExpressionCompiler(connection,c::AttributeSeq({})).evaluate_constant(expression);
        check(actual.type()==d::LogicalType::VARCHAR && actual.IsNull()==expected.IsNull() && actual.IsNull()==!item.expected &&
            (actual.IsNull() || (actual.GetValue<std::string>()==*item.expected && actual.GetValue<std::string>()==expected.GetValue<std::string>())),
            "TRIM preserves Unicode Zs default, explicit character set, empty/NULL distinctions");
    }
    const auto invalid=cast_expression(cast_expression(text("bad"),{LogicalTypeId::Date}),varchar);
    for(size_t error_slot=0;error_slot<2;++error_slot)for(bool with_null:{false,true}) {
        std::vector<Expression> args{text("a"),text("a")};args[error_slot]=invalid;
        std::vector<std::string> sql{"'a'","'a'"};sql[error_slot]="CAST(CAST('bad' AS DATE) AS VARCHAR)";
        if(with_null) {args[1-error_slot]=null_expression(varchar);sql[1-error_slot]="NULL::VARCHAR";}
        const auto expression=value_of(admitted_scalar_query(connection,query_for(call(args))));
        auto reference=connection.Query("SELECT trim("+sql[0]+","+sql[1]+")");
        check(reference->HasError()!=with_null,"native binary TRIM prunes conversion only with a NULL argument");
        if(with_null)check(CatalystExpressionCompiler(connection,c::AttributeSeq({})).evaluate_constant(expression).IsNull(),"TRIM preserves native NULL pruning in both argument positions");
        else rejects([&]{(void)CatalystExpressionCompiler(connection,c::AttributeSeq({})).evaluate_constant(expression);},"date");
    }
    auto query=test::scan_query_fixture("trim_source",TableDefinition({},{{1,"s",varchar,true},{2,"chars",varchar,false}}));
    for(bool explicit_chars:{false,true}) {
        auto composite=query;std::vector<Expression> args{test::query_column(query,1,"s")};if(explicit_chars)args.push_back(test::query_column(query,1,"chars"));
        const auto source_call=call(args);test::query_outputs(composite,{{"v",source_call}});
        const auto plan=admitted_scalar_query(connection,decode_native_query(encode_native_query(composite)));const auto trim=planning_cast<const c::StringTrim>(value_of(plan));
        check(trim && trim->references().size()==args.size() && trim->nullable() && !trim->foldable(),"row TRIM retains exact one/two source slots");
        const auto fields=planning_cast<const c::Project>(plan)->child()->output();
        check(CatalystExpressionCompiler(connection,c::AttributeSeq(fields)).compile(trim)->GetReturnType()==d::LogicalType::VARCHAR,"row TRIM uses existing native projection compiler");
        for(const auto *consumer:{"in","least"}) {
            auto combined_query=query;BoundExpression value{ExpressionKind::Scalar,varchar,true};value.name=consumer;value.children={source_call,text("X")};
            if(value.name=="in")value.type={LogicalTypeId::Boolean};test::query_outputs(combined_query,{{"v",std::make_shared<const BoundExpression>(value)}});
            const auto combined=admitted_scalar_query(connection,decode_native_query(encode_native_query(combined_query)));
            validate_native_optimizer_read_plan(connection,post_optimizer_validation_projection(combined),c::OptimizerReadPhase::After);
        }
        const std::vector<c::AnnotatedType> types(args.size(),c::AnnotatedType(d::LogicalType::VARCHAR));
        const auto ordinary=bind_native_scalar_function(connection,"main","trim",types);
        const auto forged=planning_node<c::StringTrim>(c::Expression::Children(trim->children().begin(),trim->children().end()),ordinary);
        rejects([&]{(void)CatalystExpressionCompiler(connection,c::AttributeSeq(fields)).compile(forged);},"qualified native definition");
        const auto forged_plan=planning_node<c::Project>(c::Project::ProjectList{planning_node<c::Alias>(forged,"v")},planning_cast<const c::Project>(plan)->child());
        rejects([&]{validate_native_analyzer_read_plan(connection,forged_plan);},"qualified native definition");
        rejects([&]{validate_native_optimizer_read_plan(connection,post_optimizer_validation_projection(forged_plan),c::OptimizerReadPhase::After);},"qualified native definition");
    }
    const auto trim=planning_cast<const c::StringTrim>(value_of(admitted_scalar_query(connection,query_for(call({text("aXb"),text("ab")})))));
    check(trim->sql()=="TRIM(BOTH 'ab' FROM 'aXb')","standard TRIM SQL printing keeps source/characters roles");
    const auto closed=trim->with_new_children({planning_node<c::Literal>(d::Value(std::string(1,'\0')+"X"+std::string(1,'\0'))),planning_node<c::Literal>(d::Value(std::string(1,'\0')))});
    check(CatalystExpressionCompiler(connection,c::AttributeSeq({})).evaluate_constant(closed).GetValue<std::string>()=="X","explicit TRIM set handles embedded NUL fields by byte lengths");
    const auto changed=planning_cast<const c::StringTrim>(trim->with_new_children({trim->src_str(),planning_node<c::Literal>(d::Value(""))}));
    check(changed && changed->binding_matches_input() && !changed->fast_equals(*trim) &&
        CatalystExpressionCompiler(connection,c::AttributeSeq({})).evaluate_constant(changed).GetValue<std::string>()=="aXb","TRIM same-type copy preserves explicit empty set rather than omission");
    const auto stale=trim->with_new_children({trim->src_str(),planning_node<c::Literal>(d::Value::INTEGER(1))});check(!stale->resolved(),"TRIM changed argument type requires rebinding");
    const auto unbound=planning_node<c::StringTrim>(c::Expression::Children{planning_node<c::Literal>(d::Value(" x "))});
    check(!unbound->resolved() && !unbound->trim_str(),"unbound unary StringTrim preserves omitted optional child");
    rejects([&]{(void)planning_node<c::StringTrim>(c::Expression::Children{});},"one or two children");
    BoundExpression marker{ExpressionKind::Scalar,varchar,true};marker.name="__lemo_native_subquery";marker.integer=1;
    BoundExpression membership{ExpressionKind::Scalar,{LogicalTypeId::Boolean},true};membership.name="in";
    membership.children={call({std::make_shared<const BoundExpression>(marker)}),text("x")};
    NativeQuery subquery;subquery.native_root=2;subquery.relational=LogicalPlan{};
    NativeQueryBlock root;root.subqueries={{NativeQuerySubqueryKind::Scalar,1,{}}};root.output_schema={{1,"v",{LogicalTypeId::Boolean},true}};root.projections={{"v",std::make_shared<const BoundExpression>(membership)}};
    NativeQueryBlock child;child.parent=2;child.output_schema={{1,"s",varchar,false}};child.projections={{"s",text(" x ")}};subquery.native_blocks={child,root};
    const auto combined=admitted_scalar_query(connection,decode_native_query(encode_native_query(subquery)));
    check(value_of(combined)->exists([](const c::Expression::Ptr &node){return bool(planning_cast<const c::StringTrim>(node));}) &&
        value_of(combined)->exists([](const c::Expression::Ptr &node){return bool(planning_cast<const c::ScalarSubquery>(node));}),"TRIM IN type probe preserves actual scalar-subquery source without compiling it");
    rejects([&]{(void)admitted_scalar_query(connection,query_for(call({text("a"),text("a"),text("a")})));},"arity");
    rejects([&]{(void)admitted_scalar_query(connection,query_for(call({text("a"),integer_expression(1)})));},"plain VARCHAR");
    d::DuckDB isolated(nullptr);d::Connection environment(isolated);
    const auto definition=bind_native_trim_function(environment,{{d::LogicalType::VARCHAR},{d::LogicalType::VARCHAR}});
    auto setting=environment.Query("SET default_collation='nocase'");check(!setting->HasError(),"change isolated TRIM default collation");
    rejects([&] { (void)restore_native_scalar_function(environment, *definition); },
        "TRIM callable binding environment changed");
    const auto rebound = bind_native_trim_function(environment, {{d::LogicalType::VARCHAR}, {d::LogicalType::VARCHAR}});
    const auto case_sensitive = planning_node<c::StringTrim>(c::Expression::Children{
        planning_node<c::Literal>(d::Value("AxA")), planning_node<c::Literal>(d::Value("a"))}, rebound);
    check(CatalystExpressionCompiler(environment,c::AttributeSeq({})).evaluate_constant(case_sensitive).GetValue<std::string>()=="AxA","plain explicit TRIM characters retain native case sensitivity under default nocase");
}
void ltrim_lp_ingress(d::Connection &connection) {
    const LogicalType varchar{LogicalTypeId::Varchar};
    const auto text=[&](const std::string &value) -> Expression {
        BoundExpression literal{ExpressionKind::TextLiteral,varchar,false};literal.name=value;
        return std::make_shared<const BoundExpression>(std::move(literal));
    };
    const auto call=[&](std::vector<Expression> children) -> Expression {
        BoundExpression value{ExpressionKind::Scalar,varchar,true};value.name="ltrim";value.children=std::move(children);
        return std::make_shared<const BoundExpression>(std::move(value));
    };
    const auto query_for=[](Expression expression) {
        NativeQuery query;query.native_root=1;query.relational=LogicalPlan{};query.native_blocks.emplace_back();
        test::query_outputs(query,{{"v",expression}});return decode_native_query(encode_native_query(query));
    };
    const auto value_of=[](const c::LogicalPlan::Ptr &plan) {
        return planning_cast<const c::Alias>(planning_cast<const c::Project>(plan)->project_list()[0])->child();
    };
    struct Case {std::vector<Expression> args;std::string sql;std::optional<std::string> expected;};
    const std::vector<Case> cases{
        {{text(" aa  ")},"ltrim(' aa  ')","aa  "},
        {{text(" x ")},"ltrim(' x ')","x "},
        {{text(" x ")},"ltrim(' x ')","x "},
        {{text("\t x \n")},"ltrim(chr(9)||' x '||chr(10))","\t x \n"},
        {{text(" x "),text(" ")},"ltrim(' x ',' ')"," x "},
        {{text(" a "),text("")},"ltrim(' a ','')"," a "},
        {{text("aabbXba"),text("ab")},"ltrim('aabbXba','ab')","Xba"},
        {{text("花花世界花花"),text("花 ")},"ltrim('花花世界花花','花 ')","世界花花"},
        {{text("éXeé"),text("é")},"ltrim('éXeé','é')","Xeé"},
        {{text("AbA"),text("a")},"ltrim('AbA','a')","AbA"},
        {{text("")},"ltrim('')",""},
        {{text("   ")},"ltrim('   ')",""},
        {{null_expression(varchar)},"ltrim(NULL::VARCHAR)",{}},
        {{null_expression(varchar),text("a")},"ltrim(NULL::VARCHAR,'a')",{}},
        {{text("a"),null_expression(varchar)},"ltrim('a',NULL::VARCHAR)",{}},
        {{text(""),null_expression(varchar)},"ltrim('',NULL::VARCHAR)",{}}};
    for(const auto &item:cases) {
        const auto plan=admitted_scalar_query(connection,query_for(call(item.args)));const auto expression=value_of(plan);
        const auto trim=planning_cast<const c::StringTrimLeft>(expression);
        check(trim && trim->binding_matches_input() && trim->children().size()==item.args.size() &&
            bool(trim->trim_str())==(item.args.size()==2) && trim->direction()=="LEADING","LTRIM retains standard source/optional trim shape");
        validate_native_optimizer_read_plan(connection,plan,c::OptimizerReadPhase::After);
        auto reference=connection.Query("SELECT "+item.sql);check(!reference->HasError(),"native TRIM oracle binds");
        const auto chunk=reference->Fetch();check(chunk && chunk->size()==1,"native TRIM oracle returns one row");
        const auto expected=chunk->GetValue(0,0),actual=CatalystExpressionCompiler(connection,c::AttributeSeq({})).evaluate_constant(expression);
        check(actual.type()==d::LogicalType::VARCHAR && actual.IsNull()==expected.IsNull() && actual.IsNull()==!item.expected &&
            (actual.IsNull() || (actual.GetValue<std::string>()==*item.expected && actual.GetValue<std::string>()==expected.GetValue<std::string>())),
            "TRIM preserves Unicode Zs default, explicit character set, empty/NULL distinctions");
    }
    const auto invalid=cast_expression(cast_expression(text("bad"),{LogicalTypeId::Date}),varchar);
    for(size_t error_slot=0;error_slot<2;++error_slot)for(bool with_null:{false,true}) {
        std::vector<Expression> args{text("a"),text("a")};args[error_slot]=invalid;
        std::vector<std::string> sql{"'a'","'a'"};sql[error_slot]="CAST(CAST('bad' AS DATE) AS VARCHAR)";
        if(with_null) {args[1-error_slot]=null_expression(varchar);sql[1-error_slot]="NULL::VARCHAR";}
        const auto expression=value_of(admitted_scalar_query(connection,query_for(call(args))));
        auto reference=connection.Query("SELECT ltrim("+sql[0]+","+sql[1]+")");
        check(reference->HasError()!=with_null,"native binary TRIM prunes conversion only with a NULL argument");
        if(with_null)check(CatalystExpressionCompiler(connection,c::AttributeSeq({})).evaluate_constant(expression).IsNull(),"TRIM preserves native NULL pruning in both argument positions");
        else rejects([&]{(void)CatalystExpressionCompiler(connection,c::AttributeSeq({})).evaluate_constant(expression);},"date");
    }
    auto query=test::scan_query_fixture("ltrim_source",TableDefinition({},{{1,"s",varchar,true},{2,"chars",varchar,false}}));
    for(bool explicit_chars:{false,true}) {
        auto composite=query;std::vector<Expression> args{test::query_column(query,1,"s")};if(explicit_chars)args.push_back(test::query_column(query,1,"chars"));
        const auto source_call=call(args);test::query_outputs(composite,{{"v",source_call}});
        const auto plan=admitted_scalar_query(connection,decode_native_query(encode_native_query(composite)));const auto trim=planning_cast<const c::StringTrimLeft>(value_of(plan));
        check(trim && trim->references().size()==args.size() && trim->nullable() && !trim->foldable(),"row TRIM retains exact one/two source slots");
        const auto fields=planning_cast<const c::Project>(plan)->child()->output();
        check(CatalystExpressionCompiler(connection,c::AttributeSeq(fields)).compile(trim)->GetReturnType()==d::LogicalType::VARCHAR,"row TRIM uses existing native projection compiler");
        for(const auto *consumer:{"in","least"}) {
            auto combined_query=query;BoundExpression value{ExpressionKind::Scalar,varchar,true};value.name=consumer;value.children={source_call,text("X")};
            if(value.name=="in")value.type={LogicalTypeId::Boolean};test::query_outputs(combined_query,{{"v",std::make_shared<const BoundExpression>(value)}});
            const auto combined=admitted_scalar_query(connection,decode_native_query(encode_native_query(combined_query)));
            validate_native_optimizer_read_plan(connection,post_optimizer_validation_projection(combined),c::OptimizerReadPhase::After);
        }
        const std::vector<c::AnnotatedType> types(args.size(),c::AnnotatedType(d::LogicalType::VARCHAR));
        const auto ordinary=bind_native_scalar_function(connection,"main","ltrim",types);
        for(const auto &unqualified:{ordinary,bind_native_trim_function(connection,types)}) {
            const auto forged=planning_node<c::StringTrimLeft>(c::Expression::Children(trim->children().begin(),trim->children().end()),unqualified);
            rejects([&]{(void)CatalystExpressionCompiler(connection,c::AttributeSeq(fields)).compile(forged);},"qualified native definition");
            const auto forged_plan=planning_node<c::Project>(c::Project::ProjectList{planning_node<c::Alias>(forged,"v")},planning_cast<const c::Project>(plan)->child());
            rejects([&]{validate_native_analyzer_read_plan(connection,forged_plan);},"qualified native definition");
            rejects([&]{validate_native_optimizer_read_plan(connection,post_optimizer_validation_projection(forged_plan),c::OptimizerReadPhase::After);},"qualified native definition");
        }
    }
    const auto trim=planning_cast<const c::StringTrimLeft>(value_of(admitted_scalar_query(connection,query_for(call({text("aXb"),text("ab")})))));
    check(trim->sql()=="TRIM(LEADING 'ab' FROM 'aXb')","standard TRIM SQL printing keeps source/characters roles");
    const auto closed=trim->with_new_children({planning_node<c::Literal>(d::Value(std::string(1,'\0')+"X"+std::string(1,'\0'))),planning_node<c::Literal>(d::Value(std::string(1,'\0')))});
    check(CatalystExpressionCompiler(connection,c::AttributeSeq({})).evaluate_constant(closed).GetValue<std::string>()==std::string("X")+std::string(1,'\0'),"explicit LTRIM set handles embedded NUL fields by byte lengths");
    const auto changed=planning_cast<const c::StringTrimLeft>(trim->with_new_children({trim->src_str(),planning_node<c::Literal>(d::Value(""))}));
    check(changed && changed->binding_matches_input() && !changed->fast_equals(*trim) &&
        CatalystExpressionCompiler(connection,c::AttributeSeq({})).evaluate_constant(changed).GetValue<std::string>()=="aXb","TRIM same-type copy preserves explicit empty set rather than omission");
    const auto stale=trim->with_new_children({trim->src_str(),planning_node<c::Literal>(d::Value::INTEGER(1))});check(!stale->resolved(),"TRIM changed argument type requires rebinding");
    const auto unbound=planning_node<c::StringTrimLeft>(c::Expression::Children{planning_node<c::Literal>(d::Value(" x "))});
    check(!unbound->resolved() && !unbound->trim_str(),"unbound unary StringTrimLeft preserves omitted optional child");
    rejects([&]{(void)planning_node<c::StringTrimLeft>(c::Expression::Children{});},"one or two children");
    BoundExpression marker{ExpressionKind::Scalar,varchar,true};marker.name="__lemo_native_subquery";marker.integer=1;
    BoundExpression membership{ExpressionKind::Scalar,{LogicalTypeId::Boolean},true};membership.name="in";
    membership.children={call({std::make_shared<const BoundExpression>(marker)}),text("x ")};
    NativeQuery subquery;subquery.native_root=2;subquery.relational=LogicalPlan{};
    NativeQueryBlock root;root.subqueries={{NativeQuerySubqueryKind::Scalar,1,{}}};root.output_schema={{1,"v",{LogicalTypeId::Boolean},true}};root.projections={{"v",std::make_shared<const BoundExpression>(membership)}};
    NativeQueryBlock child;child.parent=2;child.output_schema={{1,"s",varchar,false}};child.projections={{"s",text(" x ")}};subquery.native_blocks={child,root};
    const auto combined=admitted_scalar_query(connection,decode_native_query(encode_native_query(subquery)));
    check(value_of(combined)->exists([](const c::Expression::Ptr &node){return bool(planning_cast<const c::StringTrimLeft>(node));}) &&
        value_of(combined)->exists([](const c::Expression::Ptr &node){return bool(planning_cast<const c::ScalarSubquery>(node));}),"TRIM IN type probe preserves actual scalar-subquery source without compiling it");
    rejects([&]{(void)admitted_scalar_query(connection,query_for(call({text("a"),text("a"),text("a")})));},"arity");
    rejects([&]{(void)admitted_scalar_query(connection,query_for(call({text("a"),integer_expression(1)})));},"plain VARCHAR");
    d::DuckDB isolated(nullptr);d::Connection environment(isolated);
    const auto definition=bind_native_ltrim_function(environment,{{d::LogicalType::VARCHAR},{d::LogicalType::VARCHAR}});
    auto setting=environment.Query("SET default_collation='nocase'");check(!setting->HasError(),"change isolated TRIM default collation");
    rejects([&] { (void)restore_native_scalar_function(environment, *definition); },
        "LTRIM callable binding environment changed");
    const auto rebound = bind_native_ltrim_function(environment, {{d::LogicalType::VARCHAR}, {d::LogicalType::VARCHAR}});
    const auto case_sensitive = planning_node<c::StringTrimLeft>(c::Expression::Children{
        planning_node<c::Literal>(d::Value("AxA")), planning_node<c::Literal>(d::Value("a"))}, rebound);
    check(CatalystExpressionCompiler(environment,c::AttributeSeq({})).evaluate_constant(case_sensitive).GetValue<std::string>()=="AxA","plain explicit TRIM characters retain native case sensitivity under default nocase");
}
void rtrim_lp_ingress(d::Connection &connection) {
    const LogicalType varchar{LogicalTypeId::Varchar};
    const auto text=[&](const std::string &value) -> Expression {
        BoundExpression literal{ExpressionKind::TextLiteral,varchar,false};literal.name=value;
        return std::make_shared<const BoundExpression>(std::move(literal));
    };
    const auto call=[&](std::vector<Expression> children) -> Expression {
        BoundExpression value{ExpressionKind::Scalar,varchar,true};value.name="rtrim";value.children=std::move(children);
        return std::make_shared<const BoundExpression>(std::move(value));
    };
    const auto query_for=[](Expression expression) {
        NativeQuery query;query.native_root=1;query.relational=LogicalPlan{};query.native_blocks.emplace_back();
        test::query_outputs(query,{{"v",expression}});return decode_native_query(encode_native_query(query));
    };
    const auto value_of=[](const c::LogicalPlan::Ptr &plan) {
        return planning_cast<const c::Alias>(planning_cast<const c::Project>(plan)->project_list()[0])->child();
    };
    struct Case {std::vector<Expression> args;std::string sql;std::optional<std::string> expected;};
    const std::vector<Case> cases{
        {{text(" aa  ")},"rtrim(' aa  ')"," aa"},
        {{text(" x ")},"rtrim(' x ')"," x"},
        {{text(" x ")},"rtrim(' x ')"," x"},
        {{text("\t x \n")},"rtrim(chr(9)||' x '||chr(10))","\t x \n"},
        {{text(" x "),text(" ")},"rtrim(' x ',' ')"," x "},
        {{text(" a "),text("")},"rtrim(' a ','')"," a "},
        {{text("aabbXba"),text("ab")},"rtrim('aabbXba','ab')","aabbX"},
        {{text("花花世界花花"),text("花 ")},"rtrim('花花世界花花','花 ')","花花世界"},
        {{text("éXeé"),text("é")},"rtrim('éXeé','é')","éX"},
        {{text("AbA"),text("a")},"rtrim('AbA','a')","AbA"},
        {{text("")},"rtrim('')",""},
        {{text("   ")},"rtrim('   ')",""},
        {{null_expression(varchar)},"rtrim(NULL::VARCHAR)",{}},
        {{null_expression(varchar),text("a")},"rtrim(NULL::VARCHAR,'a')",{}},
        {{text("a"),null_expression(varchar)},"rtrim('a',NULL::VARCHAR)",{}},
        {{text(""),null_expression(varchar)},"rtrim('',NULL::VARCHAR)",{}}};
    for(const auto &item:cases) {
        const auto plan=admitted_scalar_query(connection,query_for(call(item.args)));const auto expression=value_of(plan);
        const auto trim=planning_cast<const c::StringTrimRight>(expression);
        check(trim && trim->binding_matches_input() && trim->children().size()==item.args.size() &&
            bool(trim->trim_str())==(item.args.size()==2) && trim->direction()=="TRAILING","RTRIM retains standard source/optional trim shape");
        validate_native_optimizer_read_plan(connection,plan,c::OptimizerReadPhase::After);
        auto reference=connection.Query("SELECT "+item.sql);check(!reference->HasError(),"native TRIM oracle binds");
        const auto chunk=reference->Fetch();check(chunk && chunk->size()==1,"native TRIM oracle returns one row");
        const auto expected=chunk->GetValue(0,0),actual=CatalystExpressionCompiler(connection,c::AttributeSeq({})).evaluate_constant(expression);
        check(actual.type()==d::LogicalType::VARCHAR && actual.IsNull()==expected.IsNull() && actual.IsNull()==!item.expected &&
            (actual.IsNull() || (actual.GetValue<std::string>()==*item.expected && actual.GetValue<std::string>()==expected.GetValue<std::string>())),
            "TRIM preserves Unicode Zs default, explicit character set, empty/NULL distinctions");
    }
    const auto invalid=cast_expression(cast_expression(text("bad"),{LogicalTypeId::Date}),varchar);
    for(size_t error_slot=0;error_slot<2;++error_slot)for(bool with_null:{false,true}) {
        std::vector<Expression> args{text("a"),text("a")};args[error_slot]=invalid;
        std::vector<std::string> sql{"'a'","'a'"};sql[error_slot]="CAST(CAST('bad' AS DATE) AS VARCHAR)";
        if(with_null) {args[1-error_slot]=null_expression(varchar);sql[1-error_slot]="NULL::VARCHAR";}
        const auto expression=value_of(admitted_scalar_query(connection,query_for(call(args))));
        auto reference=connection.Query("SELECT rtrim("+sql[0]+","+sql[1]+")");
        check(reference->HasError()!=with_null,"native binary TRIM prunes conversion only with a NULL argument");
        if(with_null)check(CatalystExpressionCompiler(connection,c::AttributeSeq({})).evaluate_constant(expression).IsNull(),"TRIM preserves native NULL pruning in both argument positions");
        else rejects([&]{(void)CatalystExpressionCompiler(connection,c::AttributeSeq({})).evaluate_constant(expression);},"date");
    }
    auto query=test::scan_query_fixture("rtrim_source",TableDefinition({},{{1,"s",varchar,true},{2,"chars",varchar,false}}));
    for(bool explicit_chars:{false,true}) {
        auto composite=query;std::vector<Expression> args{test::query_column(query,1,"s")};if(explicit_chars)args.push_back(test::query_column(query,1,"chars"));
        const auto source_call=call(args);test::query_outputs(composite,{{"v",source_call}});
        const auto plan=admitted_scalar_query(connection,decode_native_query(encode_native_query(composite)));const auto trim=planning_cast<const c::StringTrimRight>(value_of(plan));
        check(trim && trim->references().size()==args.size() && trim->nullable() && !trim->foldable(),"row TRIM retains exact one/two source slots");
        const auto fields=planning_cast<const c::Project>(plan)->child()->output();
        check(CatalystExpressionCompiler(connection,c::AttributeSeq(fields)).compile(trim)->GetReturnType()==d::LogicalType::VARCHAR,"row TRIM uses existing native projection compiler");
        for(const auto *consumer:{"in","least"}) {
            auto combined_query=query;BoundExpression value{ExpressionKind::Scalar,varchar,true};value.name=consumer;value.children={source_call,text("X")};
            if(value.name=="in")value.type={LogicalTypeId::Boolean};test::query_outputs(combined_query,{{"v",std::make_shared<const BoundExpression>(value)}});
            const auto combined=admitted_scalar_query(connection,decode_native_query(encode_native_query(combined_query)));
            validate_native_optimizer_read_plan(connection,post_optimizer_validation_projection(combined),c::OptimizerReadPhase::After);
        }
        const std::vector<c::AnnotatedType> types(args.size(),c::AnnotatedType(d::LogicalType::VARCHAR));
        const auto ordinary=bind_native_scalar_function(connection,"main","rtrim",types);
        for(const auto &unqualified:{ordinary,bind_native_trim_function(connection,types),bind_native_ltrim_function(connection,types)}) {
            const auto forged=planning_node<c::StringTrimRight>(c::Expression::Children(trim->children().begin(),trim->children().end()),unqualified);
            rejects([&]{(void)CatalystExpressionCompiler(connection,c::AttributeSeq(fields)).compile(forged);},"qualified native definition");
            const auto forged_plan=planning_node<c::Project>(c::Project::ProjectList{planning_node<c::Alias>(forged,"v")},planning_cast<const c::Project>(plan)->child());
            rejects([&]{validate_native_analyzer_read_plan(connection,forged_plan);},"qualified native definition");
            rejects([&]{validate_native_optimizer_read_plan(connection,post_optimizer_validation_projection(forged_plan),c::OptimizerReadPhase::After);},"qualified native definition");
        }
    }
    const auto trim=planning_cast<const c::StringTrimRight>(value_of(admitted_scalar_query(connection,query_for(call({text("aXb"),text("ab")})))));
    check(trim->sql()=="TRIM(TRAILING 'ab' FROM 'aXb')","standard TRIM SQL printing keeps source/characters roles");
    const auto closed=trim->with_new_children({planning_node<c::Literal>(d::Value(std::string(1,'\0')+"X"+std::string(1,'\0'))),planning_node<c::Literal>(d::Value(std::string(1,'\0')))});
    check(CatalystExpressionCompiler(connection,c::AttributeSeq({})).evaluate_constant(closed).GetValue<std::string>()==std::string(1,'\0')+std::string("X"),"explicit RTRIM set handles embedded NUL fields by byte lengths");
    const auto changed=planning_cast<const c::StringTrimRight>(trim->with_new_children({trim->src_str(),planning_node<c::Literal>(d::Value(""))}));
    check(changed && changed->binding_matches_input() && !changed->fast_equals(*trim) &&
        CatalystExpressionCompiler(connection,c::AttributeSeq({})).evaluate_constant(changed).GetValue<std::string>()=="aXb","TRIM same-type copy preserves explicit empty set rather than omission");
    const auto stale=trim->with_new_children({trim->src_str(),planning_node<c::Literal>(d::Value::INTEGER(1))});check(!stale->resolved(),"TRIM changed argument type requires rebinding");
    const auto unbound=planning_node<c::StringTrimRight>(c::Expression::Children{planning_node<c::Literal>(d::Value(" x "))});
    check(!unbound->resolved() && !unbound->trim_str(),"unbound unary StringTrimRight preserves omitted optional child");
    rejects([&]{(void)planning_node<c::StringTrimRight>(c::Expression::Children{});},"one or two children");
    BoundExpression marker{ExpressionKind::Scalar,varchar,true};marker.name="__lemo_native_subquery";marker.integer=1;
    BoundExpression membership{ExpressionKind::Scalar,{LogicalTypeId::Boolean},true};membership.name="in";
    membership.children={call({std::make_shared<const BoundExpression>(marker)}),text(" x")};
    NativeQuery subquery;subquery.native_root=2;subquery.relational=LogicalPlan{};
    NativeQueryBlock root;root.subqueries={{NativeQuerySubqueryKind::Scalar,1,{}}};root.output_schema={{1,"v",{LogicalTypeId::Boolean},true}};root.projections={{"v",std::make_shared<const BoundExpression>(membership)}};
    NativeQueryBlock child;child.parent=2;child.output_schema={{1,"s",varchar,false}};child.projections={{"s",text(" x ")}};subquery.native_blocks={child,root};
    const auto combined=admitted_scalar_query(connection,decode_native_query(encode_native_query(subquery)));
    check(value_of(combined)->exists([](const c::Expression::Ptr &node){return bool(planning_cast<const c::StringTrimRight>(node));}) &&
        value_of(combined)->exists([](const c::Expression::Ptr &node){return bool(planning_cast<const c::ScalarSubquery>(node));}),"TRIM IN type probe preserves actual scalar-subquery source without compiling it");
    rejects([&]{(void)admitted_scalar_query(connection,query_for(call({text("a"),text("a"),text("a")})));},"arity");
    rejects([&]{(void)admitted_scalar_query(connection,query_for(call({text("a"),integer_expression(1)})));},"plain VARCHAR");
    d::DuckDB isolated(nullptr);d::Connection environment(isolated);
    const auto definition=bind_native_rtrim_function(environment,{{d::LogicalType::VARCHAR},{d::LogicalType::VARCHAR}});
    auto setting=environment.Query("SET default_collation='nocase'");check(!setting->HasError(),"change isolated TRIM default collation");
    rejects([&] { (void)restore_native_scalar_function(environment, *definition); },
        "RTRIM callable binding environment changed");
    const auto rebound = bind_native_rtrim_function(environment, {{d::LogicalType::VARCHAR}, {d::LogicalType::VARCHAR}});
    const auto case_sensitive = planning_node<c::StringTrimRight>(c::Expression::Children{
        planning_node<c::Literal>(d::Value("AxA")), planning_node<c::Literal>(d::Value("a"))}, rebound);
    check(CatalystExpressionCompiler(environment,c::AttributeSeq({})).evaluate_constant(case_sensitive).GetValue<std::string>()=="AxA","plain explicit TRIM characters retain native case sensitivity under default nocase");
}
void replace_lp_ingress(d::Connection &connection) {
    const LogicalType varchar{LogicalTypeId::Varchar};
    const auto text=[&](const std::string &value) -> Expression {
        BoundExpression literal{ExpressionKind::TextLiteral,varchar,false};literal.name=value;
        return std::make_shared<const BoundExpression>(std::move(literal));
    };
    const auto call=[&](std::vector<Expression> children) -> Expression {
        BoundExpression value{ExpressionKind::Scalar,varchar,true};value.name="replace";value.children=std::move(children);
        return std::make_shared<const BoundExpression>(std::move(value));
    };
    const auto query_for=[](Expression expression) {
        NativeQuery query;query.native_root=1;query.relational=LogicalPlan{};query.native_blocks.emplace_back();
        test::query_outputs(query,{{"v",expression}});return decode_native_query(encode_native_query(query));
    };
    const auto value_of=[](const c::LogicalPlan::Ptr &plan) {
        return planning_cast<const c::Alias>(planning_cast<const c::Project>(plan)->project_list()[0])->child();
    };
    struct Case {std::vector<Expression> args;std::string sql;std::optional<std::string> expected;};
    const std::vector<Case> cases{
        {{text("replace"),text("pl"),text("123")},"replace('replace','pl','123')","re123ace"},
        {{text("replace"),text("pl"),text("")},"replace('replace','pl','')","reace"},
        {{text("replace"),text(""),text("123")},"replace('replace','','123')","replace"},
        {{text("aaaaa"),text("aa"),text("b")},"replace('aaaaa','aa','b')","bba"},
        {{text("aaa"),text("a"),text("aa")},"replace('aaa','a','aa')","aaaaaa"},
        {{text("AbA"),text("a"),text("x")},"replace('AbA','a','x')","AbA"},
        {{text("花花世界"),text("花世"),text("ab")},"replace('花花世界','花世','ab')","花ab界"},
        {{text("🦆a🦆"),text("🦆"),text("é")},"replace('🦆a🦆','🦆','é')","éaé"},
        {{text("é"),text("́"),text("")},"replace('é','́','')","e"},
        {{text(""),text("a"),text("b")},"replace('','a','b')",""},
        {{null_expression(varchar),text("a"),text("b")},"replace(NULL::VARCHAR,'a','b')",{}},
        {{text("a"),null_expression(varchar),text("b")},"replace('a',NULL::VARCHAR,'b')",{}},
        {{text("a"),text("a"),null_expression(varchar)},"replace('a','a',NULL::VARCHAR)",{}},
        {{text(""),null_expression(varchar),text("b")},"replace('',NULL::VARCHAR,'b')",{}},
        {{text("a"),text("absent"),null_expression(varchar)},"replace('a','absent',NULL::VARCHAR)",{}}};
    for(const auto &item:cases) {
        const auto plan=admitted_scalar_query(connection,query_for(call(item.args)));const auto expression=value_of(plan);
        const auto replace=planning_cast<const c::StringReplace>(expression);
        check(replace && replace->binding_matches_input() && replace->children().size()==3 && replace->data_type()==d::LogicalType::VARCHAR,
            "REPLACE keeps standard ternary node and qualified native result");
        validate_native_optimizer_read_plan(connection,plan,c::OptimizerReadPhase::After);
        auto reference=connection.Query("SELECT "+item.sql);check(!reference->HasError(),"native REPLACE oracle binds");
        const auto chunk=reference->Fetch();check(chunk && chunk->size()==1,"native REPLACE oracle returns one row");
        const auto expected=chunk->GetValue(0,0),actual=CatalystExpressionCompiler(connection,c::AttributeSeq({})).evaluate_constant(expression);
        check(actual.type()==d::LogicalType::VARCHAR && actual.IsNull()==expected.IsNull() && actual.IsNull()==!item.expected &&
            (actual.IsNull() || (actual.GetValue<std::string>()==*item.expected && actual.GetValue<std::string>()==expected.GetValue<std::string>())),
            "REPLACE preserves independent non-overlap/empty/Unicode/NULL expectations");
    }
    const auto invalid=cast_expression(cast_expression(text("bad"),{LogicalTypeId::Date}),varchar);
    for(size_t error_slot=0;error_slot<3;++error_slot)for(bool with_null:{false,true}) {
        std::vector<Expression> args{text("a"),text("a"),text("b")};args[error_slot]=invalid;
        std::vector<std::string> sql{"'a'","'a'","'b'"};sql[error_slot]="CAST(CAST('bad' AS DATE) AS VARCHAR)";
        if(with_null) {const auto null_slot=(error_slot+1)%3;args[null_slot]=null_expression(varchar);sql[null_slot]="NULL::VARCHAR";}
        const auto expression=value_of(admitted_scalar_query(connection,query_for(call(args))));
        auto reference=connection.Query("SELECT replace("+sql[0]+","+sql[1]+","+sql[2]+")");
        check(reference->HasError()!=with_null,"native REPLACE NULL rule suppresses conversion only with a NULL argument");
        if(with_null)check(CatalystExpressionCompiler(connection,c::AttributeSeq({})).evaluate_constant(expression).IsNull(),
            "REPLACE real-argument binding keeps native NULL pruning in all three positions");
        else rejects([&]{(void)CatalystExpressionCompiler(connection,c::AttributeSeq({})).evaluate_constant(expression);},"date");
    }
    auto query=test::scan_query_fixture("replace_source",TableDefinition({},{{1,"s",varchar,true},{2,"search",varchar,false},{3,"replacement",varchar,false}}));
    const auto source_call=call({test::query_column(query,1,"s"),test::query_column(query,1,"search"),test::query_column(query,1,"replacement")});
    test::query_outputs(query,{{"v",source_call}});
    const auto plan=admitted_scalar_query(connection,decode_native_query(encode_native_query(query)));const auto replace=planning_cast<const c::StringReplace>(value_of(plan));
    check(replace && replace->references().size()==3 && replace->nullable() && !replace->foldable(),"row REPLACE retains all three source inputs");
    const auto fields=planning_cast<const c::Project>(plan)->child()->output();
    check(CatalystExpressionCompiler(connection,c::AttributeSeq(fields)).compile(replace)->GetReturnType()==d::LogicalType::VARCHAR,
        "row REPLACE uses existing native projection expression consumer");
    for(const auto *consumer:{"in","least"}) {
        auto composite=query;BoundExpression value{ExpressionKind::Scalar,varchar,true};value.name=consumer;value.children={source_call,text("ho")};
        if(value.name=="in")value.type={LogicalTypeId::Boolean};test::query_outputs(composite,{{"v",std::make_shared<const BoundExpression>(value)}});
        const auto combined=admitted_scalar_query(connection,decode_native_query(encode_native_query(composite)));
        validate_native_optimizer_read_plan(connection,post_optimizer_validation_projection(combined),c::OptimizerReadPhase::After);
        check(value_of(combined)->data_type()==decode_duckdb_type(value.type),"REPLACE computed text participates in IN/LEAST consumers");
    }
    const auto closed=replace->with_new_children({planning_node<c::Literal>(d::Value(std::string(1,'\0')+"a"+std::string(1,'\0'))),
        planning_node<c::Literal>(d::Value(std::string(1,'\0'))),planning_node<c::Literal>(d::Value("X"))});
    check(CatalystExpressionCompiler(connection,c::AttributeSeq({})).evaluate_constant(closed).GetValue<std::string>()=="XaX",
        "REPLACE native fields use explicit byte lengths across embedded NUL");
    const auto unbound=planning_node<c::StringReplace>(planning_node<c::Literal>(d::Value("aba")),planning_node<c::Literal>(d::Value("a")));
    check(!unbound->resolved() && unbound->children().size()==3 && planning_cast<const c::Literal>(unbound->third())->value().GetValue<std::string>().empty(),
        "Spark two-argument StringReplace constructor retains explicit empty replacement child without qualification");
    const auto changed=planning_cast<const c::StringReplace>(replace->with_new_children({replace->first(),replace->second(),planning_node<c::Literal>(d::Value("q"))}));
    check(changed && changed->binding_matches_input() && !changed->fast_equals(*replace),"REPLACE copy preserves definition while retaining real replacement identity");
    const auto stale=replace->with_new_children({replace->first(),planning_node<c::Literal>(d::Value::INTEGER(2)),replace->third()});
    check(!stale->resolved(),"REPLACE changed input type requires rebinding");
    const std::vector<c::AnnotatedType> types{{d::LogicalType::VARCHAR},{d::LogicalType::VARCHAR},{d::LogicalType::VARCHAR}};
    const auto ordinary=bind_native_scalar_function(connection,"main","replace",types);
    const auto forged=planning_node<c::StringReplace>(replace->first(),replace->second(),replace->third(),ordinary);
    rejects([&]{(void)CatalystExpressionCompiler(connection,c::AttributeSeq(fields)).compile(forged);},"qualified native definition");
    const auto forged_plan=planning_node<c::Project>(c::Project::ProjectList{planning_node<c::Alias>(forged,"v")},planning_cast<const c::Project>(plan)->child());
    rejects([&]{validate_native_analyzer_read_plan(connection,forged_plan);},"qualified native definition");
    rejects([&]{validate_native_optimizer_read_plan(connection,post_optimizer_validation_projection(forged_plan),c::OptimizerReadPhase::After);},"qualified native definition");
    BoundExpression marker{ExpressionKind::Scalar,varchar,true};marker.name="__lemo_native_subquery";marker.integer=1;
    BoundExpression membership{ExpressionKind::Scalar,{LogicalTypeId::Boolean},true};membership.name="in";
    membership.children={call({std::make_shared<const BoundExpression>(marker),text("i"),text("o")}),text("ho")};
    NativeQuery subquery;subquery.native_root=2;subquery.relational=LogicalPlan{};
    NativeQueryBlock root;root.subqueries={{NativeQuerySubqueryKind::Scalar,1,{}}};root.output_schema={{1,"v",{LogicalTypeId::Boolean},true}};
    root.projections={{"v",std::make_shared<const BoundExpression>(membership)}};
    NativeQueryBlock child;child.parent=2;child.output_schema={{1,"s",varchar,false}};child.projections={{"s",text("hi")}};subquery.native_blocks={child,root};
    const auto combined=admitted_scalar_query(connection,decode_native_query(encode_native_query(subquery)));
    check(value_of(combined)->exists([](const c::Expression::Ptr &node){return bool(planning_cast<const c::StringReplace>(node));}) &&
        value_of(combined)->exists([](const c::Expression::Ptr &node){return bool(planning_cast<const c::ScalarSubquery>(node));}),
        "REPLACE IN type probe qualifies definition without compiling the scalar-subquery input");
    rejects([&]{(void)admitted_scalar_query(connection,query_for(call({text("a"),text("a")})));},"arity");
    rejects([&]{(void)admitted_scalar_query(connection,query_for(call({text("a"),integer_expression(1),text("b")})));},"plain VARCHAR");
    d::DuckDB isolated(nullptr);d::Connection environment(isolated);const auto definition=bind_native_replace_function(environment,types);
    auto setting=environment.Query("SET default_collation='nocase'");check(!setting->HasError(),"change isolated REPLACE default collation");
    rejects([&] { (void)restore_native_scalar_function(environment, *definition); },
        "REPLACE callable binding environment changed");
    const auto rebound = bind_native_replace_function(environment, types);
    const auto case_sensitive = planning_node<c::StringReplace>(planning_node<c::Literal>(d::Value("AbA")),
        planning_node<c::Literal>(d::Value("a")), planning_node<c::Literal>(d::Value("x")), rebound);
    const auto reference = environment.Query("SELECT replace('AbA', 'a', 'x')");
    check(!reference->HasError(), "REPLACE oracle binds after changing the default collation");
    const auto rows = reference->Fetch();
    check(rows && rows->size() == 1 && rows->GetValue(0, 0).GetValue<std::string>() == "AbA" &&
        CatalystExpressionCompiler(environment, c::AttributeSeq({})).evaluate_constant(case_sensitive)
            .GetValue<std::string>() == "AbA",
        "rebound REPLACE agrees with native SQL and preserves case-sensitive replacement");
}
void instr_lp_ingress(d::Connection &connection) {
    const LogicalType varchar{LogicalTypeId::Varchar},integer{LogicalTypeId::Integer};
    const auto text=[&](const std::string &value) -> Expression {
        BoundExpression literal{ExpressionKind::TextLiteral,varchar,false};literal.name=value;
        return std::make_shared<const BoundExpression>(std::move(literal));
    };
    const auto call=[&](std::vector<Expression> children) -> Expression {
        BoundExpression value{ExpressionKind::Scalar,integer,true};value.name="strpos";value.children=std::move(children);
        return std::make_shared<const BoundExpression>(std::move(value));
    };
    const auto query_for=[](Expression expression) {
        NativeQuery query;query.native_root=1;query.relational=LogicalPlan{};query.native_blocks.emplace_back();
        test::query_outputs(query,{{"v",expression}});return decode_native_query(encode_native_query(query));
    };
    const auto value_of=[](const c::LogicalPlan::Ptr &plan) {
        return planning_cast<const c::Alias>(planning_cast<const c::Project>(plan)->project_list()[0])->child();
    };
    struct Case {Expression str,substr;std::string sql;std::optional<int32_t> expected;};
    const std::vector<Case> cases{
        {text("aaads"),text("aa"),"strpos('aaads','aa')",1},
        {text("aaads"),text("de"),"strpos('aaads','de')",0},
        {text("花花世界"),text("世界"),"strpos('花花世界','世界')",3},
        {text("a🦆éx"),text("x"),"strpos('a🦆éx','x')",5},
        {text("a🦆éx"),text("́"),"strpos('a🦆éx','́')",4},
        {text("abc"),text(""),"strpos('abc','')",1},
        {text(""),text(""),"strpos('','')",1},
        {text(""),text("x"),"strpos('','x')",0},
        {text("aaaa"),text("aa"),"strpos('aaaa','aa')",1},
        {text("AbC"),text("a"),"strpos('AbC','a')",0},
        {null_expression(varchar),text("x"),"strpos(NULL::VARCHAR,'x')",{}},
        {text("x"),null_expression(varchar),"strpos('x',NULL::VARCHAR)",{}},
        {null_expression(varchar),null_expression(varchar),"strpos(NULL::VARCHAR,NULL::VARCHAR)",{}}};
    for(const auto &item:cases) {
        const auto plan=admitted_scalar_query(connection,query_for(call({item.str,item.substr})));const auto expression=value_of(plan);
        const auto boundary=planning_cast<const c::Cast>(expression);
        check(boundary && boundary->binding_matches_input() && boundary->data_type()==d::LogicalType::INTEGER,"STRPOS retains established explicit INTEGER alias boundary");
        const auto instr=planning_cast<const c::StringInstr>(boundary->child());
        check(instr && instr->binding_matches_input() && instr->data_type()==d::LogicalType::BIGINT && instr->children().size()==2,
            "STRPOS uses standard binary StringInstr with native BIGINT result");
        validate_native_optimizer_read_plan(connection,plan,c::OptimizerReadPhase::After);
        auto reference=connection.Query("SELECT CAST("+item.sql+" AS INTEGER)");check(!reference->HasError(),"native STRPOS oracle binds");
        const auto chunk=reference->Fetch();check(chunk && chunk->size()==1,"native STRPOS oracle returns one row");
        const auto actual=CatalystExpressionCompiler(connection,c::AttributeSeq({})).evaluate_constant(expression),expected=chunk->GetValue(0,0);
        check(actual.type()==d::LogicalType::INTEGER && actual.IsNull()==expected.IsNull() && actual.IsNull()==!item.expected &&
            (actual.IsNull() || (actual.GetValue<int32_t>()==*item.expected && actual.GetValue<int32_t>()==expected.GetValue<int32_t>())),
            "STRPOS preserves first codepoint position, zero miss, empty needle and NULL");
    }
    const auto invalid_text=cast_expression(cast_expression(text("bad"),{LogicalTypeId::Date}),varchar);
    for(bool null_first:{false,true}) {
        const auto expression=value_of(admitted_scalar_query(connection,query_for(call(null_first?
            std::vector<Expression>{null_expression(varchar),invalid_text}:std::vector<Expression>{invalid_text,null_expression(varchar)}))));
        const auto actual=CatalystExpressionCompiler(connection,c::AttributeSeq({})).evaluate_constant(expression);
        check(actual.IsNull(),"STRPOS native constant NULL pruning preserves both argument directions");
    }
    const auto invalid=value_of(admitted_scalar_query(connection,query_for(call({invalid_text,text("x")}))));
    auto invalid_reference=connection.Query("SELECT strpos(CAST(CAST('bad' AS DATE) AS VARCHAR),'x')");
    check(invalid_reference->HasError(),"STRPOS non-NULL invalid text expression oracle fails");
    rejects([&]{(void)CatalystExpressionCompiler(connection,c::AttributeSeq({})).evaluate_constant(invalid);},"date");
    auto query=test::scan_query_fixture("instr_source",TableDefinition({},{{1,"s",varchar,true},{2,"needle",varchar,false},{3,"b",{LogicalTypeId::BigInt},false}}));
    const auto source_call=call({test::query_column(query,1,"s"),test::query_column(query,1,"needle")});
    test::query_outputs(query,{{"v",source_call}});
    const auto plan=admitted_scalar_query(connection,decode_native_query(encode_native_query(query)));
    const auto boundary=planning_cast<const c::Cast>(value_of(plan));const auto instr=planning_cast<const c::StringInstr>(boundary->child());
    check(instr && instr->references().size()==2 && instr->nullable() && !instr->foldable(),"row STRPOS retains both source slots");
    const auto fields=planning_cast<const c::Project>(plan)->child()->output();
    check(CatalystExpressionCompiler(connection,c::AttributeSeq(fields)).compile(boundary)->GetReturnType()==d::LogicalType::INTEGER,
        "row STRPOS compiles through existing native projection consumer");
    for(const auto *consumer:{"in","least","greatest"}) {
        auto composite=query;BoundExpression value{ExpressionKind::Scalar,{LogicalTypeId::BigInt},true};value.name=consumer;
        value.children={source_call,test::query_column(query,1,"b")};if(value.name=="in")value.type={LogicalTypeId::Boolean};
        test::query_outputs(composite,{{"v",std::make_shared<const BoundExpression>(value)}});
        const auto combined=admitted_scalar_query(connection,decode_native_query(encode_native_query(composite)));
        validate_native_optimizer_read_plan(connection,post_optimizer_validation_projection(combined),c::OptimizerReadPhase::After);
        check(value_of(combined)->data_type()==decode_duckdb_type(value.type),"STRPOS computed INTEGER participates in native wider consumers");
    }
    const auto closed=instr->with_new_children({planning_node<c::Literal>(d::Value(std::string(1,'\0')+"a")),planning_node<c::Literal>(d::Value("a"))});
    check(CatalystExpressionCompiler(connection,c::AttributeSeq({})).evaluate_constant(closed).GetValue<int64_t>()==2,
        "native field containing NUL uses explicit byte lengths, not C string termination");
    const auto unbound=planning_node<c::StringInstr>(planning_node<c::Literal>(d::Value("a")),planning_node<c::Literal>(d::Value("a")));
    check(!unbound->resolved() && unbound->data_type()==d::LogicalType::INTEGER,"unbound StringInstr retains Spark result description without native qualification");
    const auto stale=instr->with_new_children({instr->left(),planning_node<c::Literal>(d::Value::INTEGER(2))});
    check(!stale->resolved(),"STRPOS changed input type requires rebinding");
    const auto ordinary=bind_native_scalar_function(connection,"main","strpos",{{d::LogicalType::VARCHAR},{d::LogicalType::VARCHAR}});
    const auto forged=planning_node<c::StringInstr>(instr->left(),instr->right(),ordinary);
    rejects([&]{(void)CatalystExpressionCompiler(connection,c::AttributeSeq(fields)).compile(forged);},"qualified native definition");
    const auto forged_plan=planning_node<c::Project>(c::Project::ProjectList{planning_node<c::Alias>(forged,"v")},planning_cast<const c::Project>(plan)->child());
    rejects([&]{validate_native_analyzer_read_plan(connection,forged_plan);},"qualified native definition");
    rejects([&]{validate_native_optimizer_read_plan(connection,post_optimizer_validation_projection(forged_plan),c::OptimizerReadPhase::After);},"qualified native definition");
    BoundExpression marker{ExpressionKind::Scalar,varchar,true};marker.name="__lemo_native_subquery";marker.integer=1;
    NativeQuery subquery;subquery.native_root=2;subquery.relational=LogicalPlan{};
    NativeQueryBlock root;root.subqueries={{NativeQuerySubqueryKind::Scalar,1,{}}};root.output_schema={{1,"v",integer,true}};
    root.projections={{"v",call({std::make_shared<const BoundExpression>(marker),text("i")})}};
    NativeQueryBlock child;child.parent=2;child.output_schema={{1,"s",varchar,false}};child.projections={{"s",text("hi")}};subquery.native_blocks={child,root};
    const auto combined=admitted_scalar_query(connection,decode_native_query(encode_native_query(subquery)));
    const auto internal=planning_cast<const c::StringInstr>(planning_cast<const c::Cast>(value_of(combined))->child());
    const auto target=find_native_in_common_type(connection,{internal,planning_node<c::Literal>(d::Value::BIGINT(2))});
    check(target && target->native_type==d::LogicalType::BIGINT && internal->exists([](const c::Expression::Ptr &node){return bool(planning_cast<const c::ScalarSubquery>(node));}),
        "StringInstr type probe authenticates its native computation without compiling the scalar-subquery input");
    rejects([&]{(void)admitted_scalar_query(connection,query_for(call({text("a")})));},"arity");
    rejects([&]{(void)admitted_scalar_query(connection,query_for(call({text("a"),integer_expression(1)})));},"plain VARCHAR");
    d::DuckDB isolated(nullptr);d::Connection environment(isolated);
    const auto definition=bind_native_instr_function(environment,{{d::LogicalType::VARCHAR},{d::LogicalType::VARCHAR}});
    auto changed=environment.Query("SET default_collation='nocase'");check(!changed->HasError(),"change isolated INSTR binding environment");
    rejects([&]{(void)restore_native_scalar_function(environment,*definition);},"default collation");
}
void repeat_lp_ingress(d::Connection &connection) {
    const LogicalType varchar{LogicalTypeId::Varchar},bigint{LogicalTypeId::BigInt};
    const auto text=[&](const std::string &value) -> Expression {
        BoundExpression literal{ExpressionKind::TextLiteral,varchar,false};literal.name=value;
        return std::make_shared<const BoundExpression>(std::move(literal));
    };
    const auto call=[&](std::vector<Expression> children) -> Expression {
        BoundExpression value{ExpressionKind::Scalar,varchar,true};value.name="repeat";value.children=std::move(children);
        return std::make_shared<const BoundExpression>(std::move(value));
    };
    const auto query_for=[](Expression expression) {
        NativeQuery query;query.native_root=1;query.relational=LogicalPlan{};query.native_blocks.emplace_back();
        test::query_outputs(query,{{"v",expression}});return decode_native_query(encode_native_query(query));
    };
    const auto value_of=[](const c::LogicalPlan::Ptr &plan) {
        return planning_cast<const c::Alias>(planning_cast<const c::Project>(plan)->project_list()[0])->child();
    };
    struct Case {Expression str,times;std::string sql;};
    const std::vector<Case> cases{
        {text("hi"),integer_expression(2),"repeat('hi',2::BIGINT)"},
        {text("Motör花🦆"),cast_expression(integer_expression(3),{LogicalTypeId::SmallInt}),"repeat('Motör花🦆',3::SMALLINT)"},
        {text("é"),integer_expression(2),"repeat('é',2)"},
        {text("hi"),integer_expression(0),"repeat('hi',0)"},
        {text("hi"),integer_expression(-4294967295LL),"repeat('hi',-4294967295::BIGINT)"},
        {text(""),integer_expression(std::numeric_limits<int64_t>::max()),"repeat('',9223372036854775807::BIGINT)"},
        {null_expression(varchar),integer_expression(3),"repeat(NULL::VARCHAR,3)"},
        {text("hi"),null_expression(bigint),"repeat('hi',NULL::BIGINT)"},
        {null_expression(varchar),null_expression(bigint),"repeat(NULL::VARCHAR,NULL::BIGINT)"},
        {text("hi"),cast_expression(text("bad"),bigint),"repeat('hi',CAST('bad' AS BIGINT))"},
        {null_expression(varchar),cast_expression(text("bad"),bigint),"repeat(NULL::VARCHAR,CAST('bad' AS BIGINT))"},
        {cast_expression(cast_expression(text("bad"),{LogicalTypeId::Date}),varchar),null_expression(bigint),"repeat(CAST(CAST('bad' AS DATE) AS VARCHAR),NULL::BIGINT)"}};
    for(const auto &item:cases) {
        const auto plan=admitted_scalar_query(connection,query_for(call({item.str,item.times})));const auto expression=value_of(plan);
        const auto repeat=planning_cast<const c::StringRepeat>(expression);
        check(repeat && repeat->binding_matches_input() && repeat->children().size()==2 && repeat->right()->data_type()==d::LogicalType::BIGINT &&
            repeat->data_type()==d::LogicalType::VARCHAR && repeat->throwable(),"REPEAT has standard binary shape and native fallible BIGINT binding");
        validate_native_optimizer_read_plan(connection,post_optimizer_validation_projection(plan),c::OptimizerReadPhase::After);
        auto reference=connection.Query("SELECT "+item.sql);
        if(reference->HasError())rejects([&]{(void)CatalystExpressionCompiler(connection,c::AttributeSeq({})).evaluate_constant(expression);},"convert");
        else {
            const auto chunk=reference->Fetch();check(chunk && chunk->size()==1,"REPEAT oracle returns one row");
            const auto expected=chunk->GetValue(0,0),actual=CatalystExpressionCompiler(connection,c::AttributeSeq({})).evaluate_constant(expression);
            check(actual.type()==expected.type() && actual.IsNull()==expected.IsNull() &&
                (actual.IsNull() || actual.GetValue<std::string>()==expected.GetValue<std::string>()),"REPEAT preserves native Unicode/zero/negative/NULL pruning semantics");
        }
    }
    // Multiplication overflows before allocation; no huge successful fixture.
    const auto oversized=value_of(admitted_scalar_query(connection,query_for(call({text("1234567890123456"),integer_expression(std::numeric_limits<int64_t>::max())}))));
    auto oversized_reference=connection.Query("SELECT repeat('1234567890123456',9223372036854775807::BIGINT)");
    check(oversized_reference->HasError(),"native REPEAT capacity oracle rejects multiplication overflow");
    rejects([&]{(void)CatalystExpressionCompiler(connection,c::AttributeSeq({})).evaluate_constant(oversized);},"Cannot create a string");
    auto query=test::scan_query_fixture("repeat_source",TableDefinition({},{{1,"s",varchar,true},{2,"n",{LogicalTypeId::Integer},false}}));
    test::query_outputs(query,{{"v",call({test::query_column(query,1,"s"),test::query_column(query,1,"n")})}});
    const auto plan=admitted_scalar_query(connection,decode_native_query(encode_native_query(query)));
    const auto repeat=planning_cast<const c::StringRepeat>(value_of(plan));
    check(repeat && repeat->references().size()==2 && repeat->nullable() && !repeat->foldable(),"REPEAT retains both row inputs");
    const auto fields=planning_cast<const c::Project>(plan)->child()->output();
    const auto compiled=CatalystExpressionCompiler(connection,c::AttributeSeq(fields)).compile(repeat);
    check(compiled->GetReturnType()==d::LogicalType::VARCHAR,"row REPEAT compiles through existing expression consumer");
    validate_native_optimizer_read_plan(connection,post_optimizer_validation_projection(plan),c::OptimizerReadPhase::After);
    for(const auto *consumer:{"in","least"}) {
        auto composite=query;
        BoundExpression value{ExpressionKind::Scalar,varchar,true};value.name=consumer;
        value.children={call({test::query_column(query,1,"s"),test::query_column(query,1,"n")}),text("hihi")};
        if(value.name=="in")value.type={LogicalTypeId::Boolean};
        test::query_outputs(composite,{{"v",std::make_shared<const BoundExpression>(value)}});
        const auto combined=admitted_scalar_query(connection,decode_native_query(encode_native_query(composite)));
        validate_native_optimizer_read_plan(connection,post_optimizer_validation_projection(combined),c::OptimizerReadPhase::After);
        check(value_of(combined)->data_type()==decode_duckdb_type(value.type),"REPEAT computed text participates in IN/LEAST consumers");
    }
    BoundExpression marker{ExpressionKind::Scalar,varchar,true};marker.name="__lemo_native_subquery";marker.integer=1;
    BoundExpression membership{ExpressionKind::Scalar,{LogicalTypeId::Boolean},true};membership.name="in";
    membership.children={call({std::make_shared<const BoundExpression>(marker),integer_expression(2)}),text("hihi")};
    NativeQuery subquery;subquery.native_root=2;subquery.relational=LogicalPlan{};
    NativeQueryBlock root;root.subqueries={{NativeQuerySubqueryKind::Scalar,1,{}}};
    root.output_schema={{1,"v",{LogicalTypeId::Boolean},true}};root.projections={{"v",std::make_shared<const BoundExpression>(membership)}};
    NativeQueryBlock child;child.parent=2;child.output_schema={{1,"s",varchar,false}};child.projections={{"s",text("hi")}};
    subquery.native_blocks={child,root};
    const auto combined=admitted_scalar_query(connection,decode_native_query(encode_native_query(subquery)));
    check(value_of(combined)->exists([](const c::Expression::Ptr &node){return bool(planning_cast<const c::ScalarSubquery>(node));}),
        "REPEAT IN type probe qualifies its definition without compiling the real scalar-subquery input");
    const auto unbound=planning_node<c::StringRepeat>(planning_node<c::Literal>(d::Value("x")),planning_node<c::Literal>(d::Value::INTEGER(2)));
    check(!unbound->resolved(),"unbound standard StringRepeat cannot pretend to have native qualification");
    const auto changed=planning_cast<const c::StringRepeat>(repeat->with_new_children({repeat->left(),planning_node<c::Literal>(d::Value::BIGINT(2))}));
    check(changed && changed->binding_matches_input() && !changed->fast_equals(*repeat),"REPEAT replacement retains qualified types and real count identity");
    const auto stale=repeat->with_new_children({repeat->left(),planning_node<c::Literal>(d::Value::INTEGER(2))});
    check(!stale->resolved(),"REPEAT changed count type requires rebinding");
    const auto ordinary=bind_native_scalar_function(connection,"main","repeat",{{d::LogicalType::VARCHAR},{d::LogicalType::BIGINT}});
    const auto forged=planning_node<c::StringRepeat>(repeat->left(),repeat->right(),ordinary);
    rejects([&]{(void)CatalystExpressionCompiler(connection,c::AttributeSeq(fields)).compile(forged);},"qualified native definition");
    const auto forged_plan=planning_node<c::Project>(c::Project::ProjectList{planning_node<c::Alias>(forged,"v")},planning_cast<const c::Project>(plan)->child());
    rejects([&]{validate_native_analyzer_read_plan(connection,forged_plan);},"qualified native definition");
    rejects([&]{validate_native_optimizer_read_plan(connection,post_optimizer_validation_projection(forged_plan),c::OptimizerReadPhase::After);},"qualified native definition");
    rejects([&]{(void)admitted_scalar_query(connection,query_for(call({text("a")})));},"arity");
    rejects([&]{(void)admitted_scalar_query(connection,query_for(call({null_expression({LogicalTypeId::Blob}),integer_expression(1)})));},"plain VARCHAR");
    rejects([&]{(void)admitted_scalar_query(connection,query_for(call({text("a"),cast_expression(integer_expression(1),{LogicalTypeId::Double})})));},"integral count");
}
d::unique_ptr<d::LogicalOperator> unoptimized_query_plan(d::Connection &connection, const std::string &sql) {
    auto statements = connection.ExtractStatements(sql);
    d::unique_ptr<d::LogicalOperator> plan;
    connection.context->RunFunctionInTransaction([&] {
        d::Planner planner(*connection.context);
        planner.CreatePlan(std::move(statements.at(0)));
        plan = std::move(planner.plan);
    });
    return plan;
}

void pg_in_list_binding(d::Connection &owner) {
    d::Connection connection(*owner.context->db);
    NativeQuery query;
    query.native_root = 1;
    query.relational = LogicalPlan{};
    query.dialect = NativeQueryDialect::Postgres174V1;
    query.native_blocks.emplace_back();
    configure_native_query_dialect(connection, query);
    using E = ExpressionKind;
    using T = LogicalTypeId;
    for (bool negate : {false, true}) {
        SCOPED_TRACE(negate);
        const auto build = [&](std::vector<Expression> inputs) {
            BoundExpression call{E::Scalar, {T::Boolean}, true};
            call.name = negate ? "not_in" : "in";
            call.children = std::move(inputs);
            test::query_outputs(query, {{"v", std::make_shared<const BoundExpression>(std::move(call))}});
            const auto plan = build_catalyst_query(connection, decode_native_query(encode_native_query(query)));
            const auto project = planning_cast<const c::Project>(plan);
            return planning_cast<const c::Alias>(project->project_list()[0])->child();
        };
        const auto verify = [&](std::vector<Expression> inputs, std::string lhs, std::string rhs) {
            const auto sql = "SELECT " + lhs + (negate ? " NOT IN (" : " IN (") + rhs + ")";
            SCOPED_TRACE(sql);
            // Compare the actual operator inputs before SQL constant folding.
            auto oracle = unoptimized_query_plan(connection, sql);
            const auto &projection = oracle->Cast<d::LogicalProjection>();
            // DuckDB's SQL parser spells NOT IN as NOT(IN(...)).
            const auto &root = projection.expressions.at(0)->Cast<d::BoundOperatorExpression>();
            if (negate) ASSERT_TRUE(root.GetExpressionType() == d::ExpressionType::OPERATOR_NOT);
            const auto &op = negate ? root.GetChildren().at(0)->Cast<d::BoundOperatorExpression>() : root;
            ASSERT_TRUE(op.GetExpressionType() == d::ExpressionType::COMPARE_IN);
            const auto result = build(std::move(inputs));
            if (negate) ASSERT_TRUE(planning_cast<const c::Not>(result));
            const auto core = negate ? planning_cast<const c::Not>(result)->child() : result;
            const auto in = planning_cast<const c::In>(core);
            ASSERT_TRUE(in && in->binding_matches_input());
            ASSERT_EQ(in->children().size(), op.GetChildren().size());
            for (size_t i = 0; i < in->children().size(); ++i)
                EXPECT_EQ(in->children()[i]->data_type().ToString(), op.GetChildren()[i]->GetReturnType().ToString());
            const auto actual = CatalystExpressionCompiler(connection, c::AttributeSeq({})).evaluate_constant(result);
            auto reference = connection.Query(sql);
            ASSERT_FALSE(reference->HasError());
            const auto expected = reference->Fetch()->GetValue(0, 0);
            EXPECT_TRUE(actual.type() == d::LogicalType::BOOLEAN);
            EXPECT_EQ(actual.IsNull(), expected.IsNull());
            if (!expected.IsNull()) EXPECT_TRUE(actual == expected);
        };
        const auto small = cast_expression(integer_expression(8), {T::SmallInt});
        const auto missing = null_expression({T::SmallInt});
        verify({integer_expression(7), small, missing}, "7::BIGINT", "8::SMALLINT, NULL::SMALLINT");
        verify({small, integer_expression(8), integer_expression(8)}, "8::SMALLINT", "8::BIGINT, 8::BIGINT");
        verify({decimal_expression("1.25"), decimal_expression("1.250"), decimal_expression("1234.5")},
               "1.25", "1.250, 1234.5");
        const auto text = std::make_shared<const BoundExpression>(BoundExpression{
            E::TextLiteral, {T::Varchar}, false, 0, 0, {}, "bad"});
        const auto bad = cast_expression(text, {T::BigInt});
        for (const auto &lhs : {integer_expression(7), null_expression({T::BigInt})})
            rejects([&] { build({lhs, integer_expression(7), bad}); }, "total deterministic candidates");
    }
}

void in_list_lp_ingress(d::Connection &connection) {
    const auto text=[](const std::string &value) -> Expression {
        BoundExpression literal{ExpressionKind::TextLiteral,{LogicalTypeId::Varchar},false};literal.name=value;
        return std::make_shared<const BoundExpression>(std::move(literal));
    };
    const auto call=[](std::vector<Expression> children,bool negate=false) -> Expression {
        BoundExpression value{ExpressionKind::Scalar,{LogicalTypeId::Boolean},true};
        value.name=negate?"not_in":"in";value.children=std::move(children);
        return std::make_shared<const BoundExpression>(std::move(value));
    };
    const auto query_for=[](Expression expression) {
        NativeQuery query;query.native_root=1;query.relational=LogicalPlan{};query.native_blocks.emplace_back();
        test::query_outputs(query,{{"v",expression}});return decode_native_query(encode_native_query(query));
    };
    const auto value_of=[](const c::LogicalPlan::Ptr &plan) {
        return planning_cast<const c::Alias>(planning_cast<const c::Project>(plan)->project_list()[0])->child();
    };
    struct Case {std::vector<Expression> args;std::string sql;};
    const std::vector<Case> cases{
        {{integer_expression(2),integer_expression(1),integer_expression(2),integer_expression(2)},"2::BIGINT IN (1::BIGINT,2::BIGINT,2::BIGINT)"},
        {{integer_expression(3),integer_expression(1),integer_expression(2)},"3::BIGINT IN (1::BIGINT,2::BIGINT)"},
        {{integer_expression(2),null_expression({LogicalTypeId::BigInt}),integer_expression(2)},"2::BIGINT IN (NULL::BIGINT,2::BIGINT)"},
        {{integer_expression(3),integer_expression(1),null_expression({LogicalTypeId::BigInt})},"3::BIGINT IN (1::BIGINT,NULL::BIGINT)"},
        {{null_expression({LogicalTypeId::BigInt}),integer_expression(1)},"NULL::BIGINT IN (1::BIGINT)"},
        {{null_expression({LogicalTypeId::Integer}),null_expression({LogicalTypeId::Integer})},"NULL::INTEGER IN (NULL::INTEGER)"},
        {{cast_expression(integer_expression(2),{LogicalTypeId::SmallInt}),cast_expression(integer_expression(2),{LogicalTypeId::BigInt})},"2::SMALLINT IN (2::BIGINT)"},
        {{text("花"),text("a"),text("花"),null_expression({LogicalTypeId::Varchar})},"'花' IN ('a','花',NULL::VARCHAR)"},
        {{cast_expression(text("2"),{LogicalTypeId::BigInt}),integer_expression(2)},"CAST('2' AS BIGINT) IN (2::BIGINT)"},
        {{integer_expression(1),cast_expression(text("1"),{LogicalTypeId::Varchar})},"1 IN ('1'::VARCHAR)"}};
    for(const auto &item:cases)for(bool negate:{false,true}) {
        const auto plan=admitted_scalar_query(connection,query_for(call(item.args,negate)));
        validate_native_optimizer_read_plan(connection,plan,c::OptimizerReadPhase::After);
        const auto expression=value_of(plan);
        auto core=expression;
        if(negate) {
            const auto inverted=planning_cast<const c::Not>(expression);
            check(bool(inverted),"NOT IN uses standard Not and retains UNKNOWN");core=inverted->child();
        }
        const auto in=planning_cast<const c::In>(core);
        check(in && in->binding_matches_input() && in->list().size()+1==item.args.size(),
            "IN list preserves standard node, candidate order and duplicates");
        const auto native=CatalystExpressionCompiler(connection,c::AttributeSeq({})).compile(in);
        check(native->GetExpressionType()==d::ExpressionType::COMPARE_IN,"qualified IN keeps native eager operator");
        auto reference=connection.Query("SELECT "+std::string(negate?"NOT (":"(")+item.sql+")");
        check(!reference->HasError(),"independent native IN oracle binds");const auto chunk=reference->Fetch();
        const auto expected=chunk->GetValue(0,0);
        const auto actual=CatalystExpressionCompiler(connection,c::AttributeSeq({})).evaluate_constant(expression);
        check(actual.type()==d::LogicalType::BOOLEAN && actual.IsNull()==expected.IsNull() &&
            (actual.IsNull() || actual.GetValue<bool>()==expected.GetValue<bool>()),"IN list preserves native NULL/match/negation truth table");
    }
    auto query=test::scan_query_fixture("in_source",TableDefinition({},{{1,"a",{LogicalTypeId::Integer},true},{2,"b",{LogicalTypeId::BigInt},false}}));
    test::query_outputs(query,{{"v",call({test::query_column(query,1,"a"),test::query_column(query,1,"b"),null_expression({LogicalTypeId::BigInt})})}});
    const auto plan=admitted_scalar_query(connection,decode_native_query(encode_native_query(query)));
    const auto node=planning_cast<const c::In>(value_of(plan));
    check(node && node->references().size()==2 && node->nullable() && !node->foldable() &&
        node->value()->data_type()==d::LogicalType::BIGINT,"IN actual row slots receive native common type");
    const auto compiled=CatalystExpressionCompiler(connection,c::AttributeSeq(planning_cast<const c::Project>(plan)->child()->output())).compile(node);
    check(compiled->GetExpressionType()==d::ExpressionType::COMPARE_IN,"row candidates also retain native eager IN");
    rejects([&]{(void)admitted_scalar_query(connection,query_for(call({integer_expression(1)})));},"arity");
    // Even a preceding match or NULL value cannot hide a fallible later cast.
    for(const auto &lhs:{integer_expression(1),null_expression({LogicalTypeId::BigInt})})
        rejects([&]{(void)admitted_scalar_query(connection,query_for(call({lhs,integer_expression(1),cast_expression(text("bad"),{LogicalTypeId::BigInt})})));},"total deterministic candidates");
    const auto incompatible = value_of(admitted_scalar_query(connection, query_for(call({
        cast_expression(integer_expression(1), {LogicalTypeId::BigInt}),
        cast_expression(text("2024-02-29"), {LogicalTypeId::Date})}))));
    // DuckDB's comparison binder selects a domain even when the left
    // conversion cannot execute. The invalid value must still report an error.
    rejects([&] {
        (void)CatalystExpressionCompiler(connection, c::AttributeSeq({})).evaluate_constant(incompatible);
    }, "Unimplemented type for cast");
}
void least_lp_ingress(d::Connection &connection) {
    const auto text=[](const std::string &value) -> Expression {
        BoundExpression literal{ExpressionKind::TextLiteral,{LogicalTypeId::Varchar},false};literal.name=value;
        return std::make_shared<const BoundExpression>(std::move(literal));
    };
    const auto call=[](std::vector<Expression> args,LogicalType type) -> Expression {
        BoundExpression value{ExpressionKind::Scalar,type,true};value.name="least";value.children=std::move(args);
        return std::make_shared<const BoundExpression>(std::move(value));
    };
    const auto query_for=[](Expression expression) {
        NativeQuery query;query.native_root=1;query.relational=LogicalPlan{};query.native_blocks.emplace_back();
        test::query_outputs(query,{{"v",expression}});return decode_native_query(encode_native_query(query));
    };
    const auto value_of=[](const c::LogicalPlan::Ptr &plan) {
        return planning_cast<const c::Alias>(planning_cast<const c::Project>(plan)->project_list()[0])->child();
    };
    struct Case {std::vector<Expression> args;LogicalType type;std::string sql;};
    const std::vector<Case> cases{
        {{integer_expression(7)},{LogicalTypeId::BigInt},"least(7::BIGINT)"},
        {{cast_expression(integer_expression(7),{LogicalTypeId::SmallInt}),integer_expression(3),null_expression({LogicalTypeId::BigInt})},{LogicalTypeId::BigInt},"least(7::SMALLINT,3::BIGINT,NULL::BIGINT)"},
        {{null_expression({LogicalTypeId::Integer}),null_expression({LogicalTypeId::Integer})},{LogicalTypeId::Integer},"least(NULL::INTEGER,NULL::INTEGER)"},
        {{cast_expression(text("NaN"),{LogicalTypeId::Double}),cast_expression(integer_expression(3),{LogicalTypeId::Double})},{LogicalTypeId::Double},"least('NaN'::DOUBLE,3::DOUBLE)"},
        {{cast_expression(integer_expression(7),{LogicalTypeId::Float}),cast_expression(text("3.5"),{LogicalTypeId::Double})},{LogicalTypeId::Double},"least(7::FLOAT,3.5::DOUBLE)"},
        {{cast_expression(integer_expression(7),{LogicalTypeId::Decimal,6,2}),cast_expression(integer_expression(3),{LogicalTypeId::Decimal,9,2})},{LogicalTypeId::Decimal,9,2},"least(7::DECIMAL(6,2),3::DECIMAL(9,2))"},
        {{text("7"),cast_expression(integer_expression(3),{LogicalTypeId::BigInt})},{LogicalTypeId::BigInt},"least('7',3::BIGINT)"},
        {{cast_expression(integer_expression(1),{LogicalTypeId::SmallInt}),call({integer_expression(7)},{LogicalTypeId::BigInt})},{LogicalTypeId::BigInt},"least(1::SMALLINT,least(7::BIGINT))"},
        {{text("🦆"),text("a"),text("花")},{LogicalTypeId::Varchar},"least('🦆','a','花')"},
        {{cast_expression(text("2024-02-29"),{LogicalTypeId::Date}),cast_expression(text("2000-01-01"),{LogicalTypeId::Date})},{LogicalTypeId::Date},"least(DATE '2024-02-29',DATE '2000-01-01')"},
        {{cast_expression(text("12:00:00"),{LogicalTypeId::Time}),cast_expression(text("10:00:00"),{LogicalTypeId::Time})},{LogicalTypeId::Time},"least(TIME '12:00:00',TIME '10:00:00')"},
        {{cast_expression(text("2024-02-29 12:00:00"),{LogicalTypeId::Timestamp}),cast_expression(text("2000-01-01 10:00:00"),{LogicalTypeId::Timestamp})},{LogicalTypeId::Timestamp},"least(TIMESTAMP '2024-02-29 12:00:00',TIMESTAMP '2000-01-01 10:00:00')"},
        {{cast_expression(text("00000000-0000-0000-0000-000000000002"),{LogicalTypeId::Uuid}),cast_expression(text("00000000-0000-0000-0000-000000000001"),{LogicalTypeId::Uuid})},{LogicalTypeId::Uuid},"least('00000000-0000-0000-0000-000000000002'::UUID,'00000000-0000-0000-0000-000000000001'::UUID)"},
        {{cast_expression(text("abc"),{LogicalTypeId::Blob}),cast_expression(text("a"),{LogicalTypeId::Blob})},{LogicalTypeId::Blob},"least('abc'::BLOB,'a'::BLOB)"}};
    for(const auto &item:cases) {
        const auto plan=admitted_scalar_query(connection,query_for(call(item.args,item.type)));const auto expression=value_of(plan);
        validate_native_optimizer_read_plan(connection,plan,c::OptimizerReadPhase::After);
        const auto node=planning_cast<const c::Least>(expression);
        check(item.args.size()==1?bool(planning_cast<const c::Cast>(expression)):bool(node && node->binding_matches_input()),"multi-argument LEAST uses the bound standard node; singleton preserves its computed type with a bound identity Cast");
        if(node)for(const auto &child:node->children())check(child->data_type()==decode_duckdb_type(item.type),"LEAST children carry the explicit native common type");
        auto reference=connection.Query("SELECT "+item.sql);check(!reference->HasError(),"LEAST independent oracle binds");const auto chunk=reference->Fetch();
        const auto actual=CatalystExpressionCompiler(connection,c::AttributeSeq({})).evaluate_constant(expression),expected=chunk->GetValue(0,0);
        check(actual.type()==expected.type() && actual.IsNull()==expected.IsNull() && (actual.IsNull() || actual.ToString()==expected.ToString()),
            "LEAST primitive domains preserve native values, NULL and return types");
    }
    auto query=test::scan_query_fixture("least_source",TableDefinition({},{{1,"a",{LogicalTypeId::Integer},true},{2,"b",{LogicalTypeId::BigInt},false}}));
    test::query_outputs(query,{{"v",call({test::query_column(query,1,"a"),test::query_column(query,1,"b")},{LogicalTypeId::BigInt})}});
    const auto plan=admitted_scalar_query(connection,query);const auto node=planning_cast<const c::Least>(value_of(plan));
    check(node && !node->nullable() && node->references().size()==2 && !node->foldable(),"LEAST skips NULL with actual row inputs");
    validate_native_optimizer_read_plan(connection, with_admitted_scan_fixture(plan), c::OptimizerReadPhase::After);
    const auto compiled=CatalystExpressionCompiler(connection,c::AttributeSeq(planning_cast<const c::Project>(plan)->child()->output())).compile(node);
    check(compiled->GetReturnType()==d::LogicalType::BIGINT,"LEAST row inputs use existing expression compiler");
    rejects([&]{(void)admitted_scalar_query(connection,query_for(call({},{LogicalTypeId::BigInt})));},"arity");
    rejects([&]{(void)admitted_scalar_query(connection,query_for(call({cast_expression(text("7"),{LogicalTypeId::Varchar}),integer_expression(3)},{LogicalTypeId::Varchar})));},"scalar type disagrees with PG descriptor");
    const auto computed_text=call({text("7")},{LogicalTypeId::Varchar});
    rejects([&]{(void)admitted_scalar_query(connection,query_for(call({computed_text,cast_expression(integer_expression(3),{LogicalTypeId::BigInt})},{LogicalTypeId::BigInt})));},"no native common type");
    auto coalesce=std::make_shared<BoundExpression>();coalesce->kind=ExpressionKind::Coalesce;coalesce->type={LogicalTypeId::BigInt};coalesce->nullable=true;
    coalesce->children={computed_text,cast_expression(integer_expression(3),{LogicalTypeId::BigInt})};
    rejects([&]{(void)admitted_scalar_query(connection,query_for(coalesce));},"no native common result type");
    auto rejected_reference=connection.Query("SELECT least(least('7'::VARCHAR),3::BIGINT),coalesce(least('7'::VARCHAR),3::BIGINT)");
    check(rejected_reference->HasError(),"computed singleton VARCHAR cannot become a string literal for outside type merging");
    d::DuckDB isolated(nullptr);d::Connection environment(isolated);
    const auto strings=bind_native_least(environment,planning_node<c::Least>(c::Expression::Children{planning_node<c::Literal>(d::Value("a")),planning_node<c::Literal>(d::Value("b"))}));
    auto changed=environment.Query("SET default_collation='nocase'");check(!changed->HasError(),"change isolated LEAST collation");
    rejects([&]{(void)restore_native_least(environment,*strings);},"default collation");
}
void greatest_lp_ingress(d::Connection &connection) {
    const auto text=[](const std::string &value) -> Expression {
        BoundExpression literal{ExpressionKind::TextLiteral,{LogicalTypeId::Varchar},false};literal.name=value;
        return std::make_shared<const BoundExpression>(std::move(literal));
    };
    const auto call=[](std::vector<Expression> args,LogicalType type) -> Expression {
        BoundExpression value{ExpressionKind::Scalar,type,true};value.name="greatest";value.children=std::move(args);
        return std::make_shared<const BoundExpression>(std::move(value));
    };
    const auto query_for=[](Expression expression) {
        NativeQuery query;query.native_root=1;query.relational=LogicalPlan{};query.native_blocks.emplace_back();
        test::query_outputs(query,{{"v",expression}});return decode_native_query(encode_native_query(query));
    };
    const auto value_of=[](const c::LogicalPlan::Ptr &plan) {
        return planning_cast<const c::Alias>(planning_cast<const c::Project>(plan)->project_list()[0])->child();
    };
    struct Case {std::vector<Expression> args;LogicalType type;std::string sql;};
    const std::vector<Case> cases{
        {{integer_expression(7)},{LogicalTypeId::BigInt},"greatest(7::BIGINT)"},
        {{cast_expression(integer_expression(7),{LogicalTypeId::SmallInt}),integer_expression(3),null_expression({LogicalTypeId::BigInt})},{LogicalTypeId::BigInt},"greatest(7::SMALLINT,3::BIGINT,NULL::BIGINT)"},
        {{null_expression({LogicalTypeId::Integer}),null_expression({LogicalTypeId::Integer})},{LogicalTypeId::Integer},"greatest(NULL::INTEGER,NULL::INTEGER)"},
        {{cast_expression(text("NaN"),{LogicalTypeId::Double}),cast_expression(integer_expression(3),{LogicalTypeId::Double})},{LogicalTypeId::Double},"greatest('NaN'::DOUBLE,3::DOUBLE)"},
        {{cast_expression(integer_expression(7),{LogicalTypeId::Float}),cast_expression(text("3.5"),{LogicalTypeId::Double})},{LogicalTypeId::Double},"greatest(7::FLOAT,3.5::DOUBLE)"},
        {{cast_expression(integer_expression(7),{LogicalTypeId::Decimal,6,2}),cast_expression(integer_expression(3),{LogicalTypeId::Decimal,9,2})},{LogicalTypeId::Decimal,9,2},"greatest(7::DECIMAL(6,2),3::DECIMAL(9,2))"},
        {{text("7"),cast_expression(integer_expression(3),{LogicalTypeId::BigInt})},{LogicalTypeId::BigInt},"greatest('7',3::BIGINT)"},
        {{cast_expression(integer_expression(1),{LogicalTypeId::SmallInt}),call({integer_expression(7)},{LogicalTypeId::BigInt})},{LogicalTypeId::BigInt},"greatest(1::SMALLINT,greatest(7::BIGINT))"},
        {{text("🦆"),text("a"),text("花")},{LogicalTypeId::Varchar},"greatest('🦆','a','花')"},
        {{cast_expression(text("2024-02-29"),{LogicalTypeId::Date}),cast_expression(text("2000-01-01"),{LogicalTypeId::Date})},{LogicalTypeId::Date},"greatest(DATE '2024-02-29',DATE '2000-01-01')"},
        {{cast_expression(text("12:00:00"),{LogicalTypeId::Time}),cast_expression(text("10:00:00"),{LogicalTypeId::Time})},{LogicalTypeId::Time},"greatest(TIME '12:00:00',TIME '10:00:00')"},
        {{cast_expression(text("2024-02-29 12:00:00"),{LogicalTypeId::Timestamp}),cast_expression(text("2000-01-01 10:00:00"),{LogicalTypeId::Timestamp})},{LogicalTypeId::Timestamp},"greatest(TIMESTAMP '2024-02-29 12:00:00',TIMESTAMP '2000-01-01 10:00:00')"},
        {{cast_expression(text("00000000-0000-0000-0000-000000000002"),{LogicalTypeId::Uuid}),cast_expression(text("00000000-0000-0000-0000-000000000001"),{LogicalTypeId::Uuid})},{LogicalTypeId::Uuid},"greatest('00000000-0000-0000-0000-000000000002'::UUID,'00000000-0000-0000-0000-000000000001'::UUID)"},
        {{cast_expression(text("abc"),{LogicalTypeId::Blob}),cast_expression(text("a"),{LogicalTypeId::Blob})},{LogicalTypeId::Blob},"greatest('abc'::BLOB,'a'::BLOB)"}};
    for(const auto &item:cases) {
        const auto plan=admitted_scalar_query(connection,query_for(call(item.args,item.type)));const auto expression=value_of(plan);
        validate_native_optimizer_read_plan(connection,plan,c::OptimizerReadPhase::After);
        const auto node=planning_cast<const c::Greatest>(expression);
        check(item.args.size()==1?bool(planning_cast<const c::Cast>(expression)):bool(node && node->binding_matches_input()),"multi-argument GREATEST uses the bound standard node; singleton preserves its computed type with a bound identity Cast");
        if(node)for(const auto &child:node->children())check(child->data_type()==decode_duckdb_type(item.type),"GREATEST children carry the explicit native common type");
        auto reference=connection.Query("SELECT "+item.sql);check(!reference->HasError(),"GREATEST independent oracle binds");const auto chunk=reference->Fetch();
        const auto actual=CatalystExpressionCompiler(connection,c::AttributeSeq({})).evaluate_constant(expression),expected=chunk->GetValue(0,0);
        check(actual.type()==expected.type() && actual.IsNull()==expected.IsNull() && (actual.IsNull() || actual.ToString()==expected.ToString()),
            "GREATEST primitive domains preserve native values, NULL and return types");
    }
    auto query=test::scan_query_fixture("greatest_source",TableDefinition({},{{1,"a",{LogicalTypeId::Integer},true},{2,"b",{LogicalTypeId::BigInt},false}}));
    test::query_outputs(query,{{"v",call({test::query_column(query,1,"a"),test::query_column(query,1,"b")},{LogicalTypeId::BigInt})}});
    const auto plan=admitted_scalar_query(connection,query);const auto node=planning_cast<const c::Greatest>(value_of(plan));
    check(node && !node->nullable() && node->references().size()==2 && !node->foldable(),"GREATEST skips NULL with actual row inputs");
    validate_native_optimizer_read_plan(connection, with_admitted_scan_fixture(plan), c::OptimizerReadPhase::After);
    const auto compiled=CatalystExpressionCompiler(connection,c::AttributeSeq(planning_cast<const c::Project>(plan)->child()->output())).compile(node);
    check(compiled->GetReturnType()==d::LogicalType::BIGINT,"GREATEST row inputs use existing expression compiler");
    rejects([&]{(void)admitted_scalar_query(connection,query_for(call({},{LogicalTypeId::BigInt})));},"arity");
    rejects([&]{(void)admitted_scalar_query(connection,query_for(call({cast_expression(text("7"),{LogicalTypeId::Varchar}),integer_expression(3)},{LogicalTypeId::Varchar})));},"scalar type disagrees with PG descriptor");
    const auto computed_text=call({text("7")},{LogicalTypeId::Varchar});
    rejects([&]{(void)admitted_scalar_query(connection,query_for(call({computed_text,cast_expression(integer_expression(3),{LogicalTypeId::BigInt})},{LogicalTypeId::BigInt})));},"no native common type");
    auto coalesce=std::make_shared<BoundExpression>();coalesce->kind=ExpressionKind::Coalesce;coalesce->type={LogicalTypeId::BigInt};coalesce->nullable=true;
    coalesce->children={computed_text,cast_expression(integer_expression(3),{LogicalTypeId::BigInt})};
    rejects([&]{(void)admitted_scalar_query(connection,query_for(coalesce));},"no native common result type");
    auto rejected_reference=connection.Query("SELECT greatest(greatest('7'::VARCHAR),3::BIGINT),coalesce(greatest('7'::VARCHAR),3::BIGINT)");
    check(rejected_reference->HasError(),"computed singleton VARCHAR cannot become a string literal for outside type merging");
    d::DuckDB isolated(nullptr);d::Connection environment(isolated);
    const auto strings=bind_native_greatest(environment,planning_node<c::Greatest>(c::Expression::Children{planning_node<c::Literal>(d::Value("a")),planning_node<c::Literal>(d::Value("b"))}));
    auto changed=environment.Query("SET default_collation='nocase'");check(!changed->HasError(),"change isolated GREATEST collation");
    rejects([&]{(void)restore_native_greatest(environment,*strings);},"default collation");
}
void nullif_lp_ingress(d::Connection &connection) {
    const auto text=[](const std::string &value) -> Expression {
        BoundExpression literal{ExpressionKind::TextLiteral,{LogicalTypeId::Varchar},false};literal.name=value;
        return std::make_shared<const BoundExpression>(std::move(literal));
    };
    const auto call=[](Expression left,Expression right) -> Expression {
        BoundExpression expression{ExpressionKind::Scalar,left->type,true};expression.name="null_if";expression.children={left,right};
        return std::make_shared<const BoundExpression>(std::move(expression));
    };
    const auto query_for=[](Expression expression) {
        NativeQuery query;query.native_root=1;query.relational=LogicalPlan{};query.native_blocks.emplace_back();
        test::query_outputs(query,{{"v",expression}});return decode_native_query(encode_native_query(query));
    };
    const auto value_of=[](const c::LogicalPlan::Ptr &plan) {
        return planning_cast<const c::Alias>(planning_cast<const c::Project>(plan)->project_list()[0])->child();
    };
    struct Case {Expression left,right;std::string sql;};
    const std::vector<Case> cases{
        {integer_expression(7),integer_expression(7),"nullif(7::BIGINT,7::BIGINT)"},
        {integer_expression(7),integer_expression(8),"nullif(7::BIGINT,8::BIGINT)"},
        {null_expression({LogicalTypeId::BigInt}),integer_expression(7),"nullif(NULL::BIGINT,7)"},
        {integer_expression(7),null_expression({LogicalTypeId::BigInt}),"nullif(7::BIGINT,NULL::BIGINT)"},
        {null_expression({LogicalTypeId::Varchar}),null_expression({LogicalTypeId::Varchar}),"nullif(NULL::VARCHAR,NULL::VARCHAR)"},
        {text("42"),integer_expression(42),"nullif('42'::VARCHAR,42::BIGINT)"},
        {text("43"),integer_expression(42),"nullif('43'::VARCHAR,42::BIGINT)"},
        {cast_expression(integer_expression(42),{LogicalTypeId::Integer}),cast_expression(text("42.5"),{LogicalTypeId::Double}),"nullif(42::INTEGER,42.5::DOUBLE)"},
        {text("🦆花"),text("🦆"),"nullif('🦆花','🦆')"},
        {cast_expression(text("NaN"),{LogicalTypeId::Double}),cast_expression(text("NaN"),{LogicalTypeId::Double}),"nullif('NaN'::DOUBLE,'NaN'::DOUBLE)"},
        {cast_expression(integer_expression(1),{LogicalTypeId::Decimal,6,2}),cast_expression(text("1.00"),{LogicalTypeId::Decimal,9,2}),"nullif(1::DECIMAL(6,2),1.00::DECIMAL(9,2))"}};
    for(const auto &item:cases) {
        const auto plan=admitted_scalar_query(connection,query_for(call(item.left,item.right)));const auto expression=value_of(plan);
        validate_native_optimizer_read_plan(connection,plan,c::OptimizerReadPhase::After);
        const auto nullif=planning_cast<const c::NullIf>(expression);check(bool(nullif),"NULLIF keeps its standard source wrapper");
        const auto replacement=planning_cast<const c::If>(nullif->replacement());
        check(nullif->children().size()==1 && nullif->parameters().size()==2 && replacement &&
            replacement->false_value()->fast_equals(*nullif->left()) && nullif->nullable() &&
            nullif->data_type()==decode_duckdb_type(item.left->type),"NULLIF replacement keeps original left result type and source parameters");
        const auto comparison=planning_cast<const c::EqualTo>(replacement->predicate());
        check(comparison && comparison->binding_matches_input(),"NULLIF comparison has a native equality definition");
        const auto copy=planning_cast<const c::NullIf>(nullif->clone());
        check(copy && copy->fast_equals(*nullif) && copy->left()->fast_equals(*nullif->left()) && copy->right()->fast_equals(*nullif->right()),
            "NULLIF clone retains parameters and replacement identity");
        auto reference=connection.Query("SELECT "+item.sql);check(!reference->HasError(),"NULLIF native oracle binds");const auto chunk=reference->Fetch();
        const auto actual=CatalystExpressionCompiler(connection,c::AttributeSeq({})).evaluate_constant(expression),expected=chunk->GetValue(0,0);
        check(actual.type()==expected.type() && actual.IsNull()==expected.IsNull() &&
            (actual.IsNull() || actual.ToString()==expected.ToString()),"NULLIF value, NULL and original left type match fixed DuckDB macro");
    }
    auto query=test::scan_query_fixture("nullif_source",TableDefinition({},{{1,"a",{LogicalTypeId::Integer},true},{2,"b",{LogicalTypeId::BigInt},true}}));
    test::query_outputs(query,{{"v",call(test::query_column(query,1,"a"),test::query_column(query,1,"b"))}});
    const auto plan=admitted_scalar_query(connection,query);const auto nullif=planning_cast<const c::NullIf>(value_of(plan));
    validate_native_optimizer_read_plan(connection, with_admitted_scan_fixture(plan), c::OptimizerReadPhase::After);
    const auto replacement=planning_cast<const c::If>(nullif->replacement());const auto comparison=planning_cast<const c::EqualTo>(replacement->predicate());
    check(nullif->references().size()==2 && nullif->data_type()==d::LogicalType::INTEGER && comparison->left()->data_type()==d::LogicalType::BIGINT &&
        planning_cast<const c::Cast>(comparison->left()) && replacement->false_value()->data_type()==d::LogicalType::INTEGER,
        "comparison-only widening cannot widen NULLIF return slot");
    const auto fields=planning_cast<const c::Project>(plan)->child()->output();
    const auto compiled=CatalystExpressionCompiler(connection,c::AttributeSeq(fields)).compile(nullif);
    check(compiled->GetReturnType()==d::LogicalType::INTEGER,"row NULLIF reuses existing native CASE compiler");
    // Replacement is the actual tree child; display parameters keep source identity.
    const auto alternate=planning_node<c::Literal>(d::Value::INTEGER(99));
    const auto changed=planning_cast<const c::NullIf>(nullif->with_new_children({alternate}));
    check(changed && changed->replacement()->fast_equals(*alternate) && changed->left()->fast_equals(*nullif->left()) &&
        !changed->fast_equals(*nullif),"withNewChild updates replacement while preserving original parameters");
    auto nested=std::make_shared<BoundExpression>();nested->kind=ExpressionKind::Coalesce;nested->type={LogicalTypeId::BigInt};nested->nullable=true;
    nested->children = {call(cast_expression(integer_expression(9), {LogicalTypeId::Integer}),
        cast_expression(integer_expression(8), {LogicalTypeId::Integer})),
        cast_expression(integer_expression(INT64_C(2147483648)), {LogicalTypeId::BigInt})};
    const auto nested_plan=admitted_scalar_query(connection,query_for(nested));
    check(value_of(nested_plan)->data_type()==d::LogicalType::BIGINT,"NULLIF participates in native conditional common-type probing");
    auto bad=std::make_shared<BoundExpression>(*call(integer_expression(1),integer_expression(2)));bad->children.pop_back();
    rejects([&]{(void)admitted_scalar_query(connection,query_for(bad));},"arity");
    auto invalid=query_for(call(text("not-a-number"),integer_expression(7)));
    const auto invalid_plan=admitted_scalar_query(connection,invalid);const auto invalid_expression=value_of(invalid_plan);
    auto reference=connection.Query("SELECT nullif('not-a-number'::VARCHAR,7::BIGINT)");check(reference->HasError(),"NULLIF reference conversion fails");
    rejects([&]{(void)CatalystExpressionCompiler(connection,c::AttributeSeq({})).evaluate_constant(invalid_expression);},"convert");
}
void substring_lp_ingress(d::Connection &connection) {
    const LogicalType varchar{LogicalTypeId::Varchar},bigint{LogicalTypeId::BigInt};
    const auto text=[&](const std::string &value) -> Expression {
        BoundExpression literal{ExpressionKind::TextLiteral,varchar,false};literal.name=value;
        return std::make_shared<const BoundExpression>(std::move(literal));
    };
    const auto number=[&](int64_t value,LogicalType type=LogicalType{LogicalTypeId::BigInt}) -> Expression {
        BoundExpression literal{ExpressionKind::Integer,type,false};literal.integer=value;
        return std::make_shared<const BoundExpression>(std::move(literal));
    };
    const auto call=[&](std::vector<Expression> children) -> Expression {
        BoundExpression expression{ExpressionKind::Scalar,varchar,true};expression.name="substring";expression.children=std::move(children);
        return std::make_shared<const BoundExpression>(std::move(expression));
    };
    const auto query_for=[&](Expression expression) {
        NativeQuery query;query.native_root=1;query.relational=LogicalPlan{};query.native_blocks.emplace_back();
        test::query_outputs(query,{{"v",expression}});return decode_native_query(encode_native_query(query));
    };
    const auto value_of=[](const c::LogicalPlan::Ptr &plan) {
        return planning_cast<const c::Alias>(planning_cast<const c::Project>(plan)->project_list()[0])->child();
    };
    struct Case {Expression input,pos;std::optional<Expression> len;std::string sql;};
    const std::vector<Case> cases{
        {text("example"),number(0),number(2),"substring('example',0,2)"},
        {text("example"),number(2,{LogicalTypeId::Integer}),number(3,{LogicalTypeId::SmallInt}),"substring('example',2,3)"},
        {text("example"),number(5),number(-3),"substring('example',5,-3)"},
        {text("example"),number(-3),{},"substring('example',-3)"},
        {text("example"),number(0),{},"substring('example',0)"},
        {text("twoñ🦆end"),number(-4),number(3),"substring('twoñ🦆end',-4,3)"},
        {text("abc"),number(1),number(0),"substring('abc',1,0)"},
        {text("abc"),number(100),number(5),"substring('abc',100,5)"},
        {null_expression(varchar),number(1),number(2),"substring(NULL::VARCHAR,1,2)"},
        {text("abc"),null_expression(bigint),number(2),"substring('abc',NULL::BIGINT,2)"},
        {text("abc"),number(1),null_expression(bigint),"substring('abc',1,NULL::BIGINT)"},
        {text("abc"),number(4294967296LL),number(1),"substring('abc',4294967296::BIGINT,1)"},
        {text("abc"),number(1),number(-4294967297LL),"substring('abc',1,-4294967297::BIGINT)"}};
    for(const auto &item:cases) {
        std::vector<Expression> inputs{item.input,item.pos};if(item.len)inputs.push_back(*item.len);
        const auto plan=admitted_scalar_query(connection,query_for(call(inputs)));const auto expression=value_of(plan);
        validate_native_optimizer_read_plan(connection,plan,c::OptimizerReadPhase::After);
        const auto substring=planning_cast<const c::Substring>(expression);
        check(substring && substring->binding_matches_input() && substring->children().size()==3 &&
            substring->second()->data_type()==d::LogicalType::BIGINT && substring->third()->data_type()==d::LogicalType::BIGINT &&
            substring->throwable(),"SUBSTRING keeps standard ternary shape and fallible native BIGINT binding");
        if(!item.len)check(planning_cast<const c::Literal>(substring->third())->value().GetValue<int64_t>()==4294967295LL,
            "omitted length follows fixed DuckDB binary executor, not Spark INT32_MAX");
        auto reference=connection.Query("SELECT "+item.sql);
        if(reference->HasError())rejects([&]{(void)CatalystExpressionCompiler(connection,c::AttributeSeq({})).evaluate_constant(expression);},"supported range");
        else {
            const auto chunk=reference->Fetch();check(chunk && chunk->size()==1,"SUBSTRING reference returns one row");
            const auto actual=CatalystExpressionCompiler(connection,c::AttributeSeq({})).evaluate_constant(expression),expected=chunk->GetValue(0,0);
            check(actual.IsNull()==expected.IsNull() && (actual.IsNull() || actual.GetValue<std::string>()==expected.GetValue<std::string>()),
                "SUBSTRING preserves DuckDB zero/negative/Unicode/NULL/error behavior");
        }
    }
    auto query=test::scan_query_fixture("substring_source",TableDefinition({},{{1,"s",varchar,true},{2,"p",bigint,true},{3,"n",bigint,true}}));
    test::query_outputs(query,{{"v",call({test::query_column(query,1,"s"),test::query_column(query,1,"p"),test::query_column(query,1,"n")})}});
    const auto plan=admitted_scalar_query(connection,query);const auto substring=planning_cast<const c::Substring>(value_of(plan));
    check(substring && substring->references().size()==3 && substring->nullable() && !substring->foldable(),"dynamic SUBSTRING retains three row inputs");
    validate_native_optimizer_read_plan(connection, with_admitted_scan_fixture(plan), c::OptimizerReadPhase::After);
    const auto compiled=CatalystExpressionCompiler(connection,c::AttributeSeq(planning_cast<const c::Project>(plan)->child()->output())).compile(substring);
    check(compiled->GetReturnType()==d::LogicalType::VARCHAR,"dynamic SUBSTRING compiles through existing expression path");
    const auto fields=planning_cast<const c::Project>(plan)->child()->output();
    for(const auto &row:std::vector<std::vector<d::Value>>{{d::Value("twoñ🦆end"),d::Value::BIGINT(-4),d::Value::BIGINT(3)},
            {d::Value("abc"),d::Value::BIGINT(0),d::Value::BIGINT(2)},
            {d::Value("abc"),d::Value(d::LogicalType::BIGINT),d::Value::BIGINT(2)}}) {
        auto closed=substring->transform([&](const c::Expression::Ptr &node)->std::optional<c::Expression::Ptr>{
            if(const auto attribute=planning_cast<const c::AttributeReference>(node))for(size_t i=0;i<fields.size();++i)
                if(attribute->expr_id()==fields[i]->expr_id())return c::Expression::Ptr(planning_node<c::Literal>(row[i]));
            return {};
        });
        auto reference=connection.Query("SELECT substring("+row[0].ToSQLString()+","+row[1].ToSQLString()+","+row[2].ToSQLString()+")");
        check(!reference->HasError(),"dynamic SUBSTRING oracle binds");const auto chunk=reference->Fetch();
        const auto actual=CatalystExpressionCompiler(connection,c::AttributeSeq({})).evaluate_constant(closed),expected=chunk->GetValue(0,0);
        check(actual.IsNull()==expected.IsNull() && (actual.IsNull() || actual.GetValue<std::string>()==expected.GetValue<std::string>()),
            "SUBSTRING row inputs retain native value and NULL semantics after tree replacement");
    }
    const std::vector<c::AnnotatedType> types{c::AnnotatedType(d::LogicalType::VARCHAR),c::AnnotatedType(d::LogicalType::BIGINT),c::AnnotatedType(d::LogicalType::BIGINT)};
    const auto ordinary=bind_native_scalar_function(connection,"main","substring",types);
    const auto forged=planning_node<c::Substring>(substring->first(),substring->second(),substring->third(),ordinary);
    check(!is_native_substring_function(*ordinary),"same-name generic binding cannot forge the intrinsic proof");
    rejects([&]{(void)CatalystExpressionCompiler(connection,c::AttributeSeq(planning_cast<const c::Project>(plan)->child()->output())).compile(forged);},"qualified native definition");
    const auto forged_plan=planning_node<c::Project>(c::Project::ProjectList{planning_node<c::Alias>(forged,"v")},planning_cast<const c::Project>(plan)->child());
    rejects([&]{validate_native_analyzer_read_plan(connection,forged_plan);},"qualified native definition");
    rejects([&]{validate_native_optimizer_read_plan(connection, with_admitted_scan_fixture(forged_plan), c::OptimizerReadPhase::After);},"qualified native definition");
    rejects([&]{(void)admitted_scalar_query(connection,query_for(call({text("abc")})));},"arity");
    rejects([&]{(void)admitted_scalar_query(connection,query_for(call({null_expression({LogicalTypeId::Blob}),number(1)})));},"plain VARCHAR");
    rejects([&]{(void)admitted_scalar_query(connection,query_for(call({text("abc"),text("regex")})));},"integral counts");
    d::DuckDB isolated(nullptr);d::Connection environment(isolated);
    const auto definition=bind_native_substring_function(environment,types);
    auto changed=environment.Query("SET default_collation='nocase'");check(!changed->HasError(),"change isolated SUBSTRING binding environment");
    rejects([&]{(void)restore_native_scalar_function(environment,*definition);},"default collation");
}
void like_lp_ingress(d::Connection &connection) {
    const LogicalType varchar{LogicalTypeId::Varchar};
    const auto text=[&](const std::string &value) -> Expression {
        BoundExpression literal{ExpressionKind::TextLiteral,varchar,false};literal.name=value;
        return std::make_shared<const BoundExpression>(std::move(literal));
    };
    const auto call=[](bool negate,Expression input,Expression pattern,std::optional<Expression> escape={}) -> Expression {
        BoundExpression value{ExpressionKind::Scalar,{LogicalTypeId::Boolean},true};value.name=negate?"not_like":"like";
        value.children={input,pattern};if(escape)value.children.push_back(*escape);
        return std::make_shared<const BoundExpression>(std::move(value));
    };
    const auto value_of=[](const c::LogicalPlan::Ptr &plan) {
        return planning_cast<const c::Alias>(planning_cast<const c::Project>(plan)->project_list()[0])->child();
    };
    struct Case {Expression input,pattern;std::optional<Expression> escape;std::string input_sql,pattern_sql,escape_sql;bool fixed;};
    const auto sql=[](const std::string &value){return d::Value(value).ToSQLString();};
    const std::vector<Case> cases{
        {text("a_b"),text("a\\_b"),{},sql("a_b"),sql("a\\_b"),sql("\\"),true},
        {text("花🦆"),text("__"),{},sql("花🦆"),sql("__"),sql("\\"),true},
        {text("a_b"),text("a!_b"),text("!"),sql("a_b"),sql("a!_b"),sql("!"),true},
        {text("a_b"),text("a_b"),text(""),sql("a_b"),sql("a_b"),sql(""),false},
        {text("abc"),text("%"),null_expression(varchar),sql("abc"),sql("%"),"NULL::VARCHAR",false},
        {null_expression(varchar),text("%"),{},"NULL::VARCHAR",sql("%"),sql("\\"),true},
        {text("abc"),text("abc#"),text("#"),sql("abc"),sql("abc#"),sql("#"),true},
        {text("xyz"),text("abc#"),text("#"),sql("xyz"),sql("abc#"),sql("#"),true},
        {text("abc"),text("%"),text("é"),sql("abc"),sql("%"),sql("é"),false},
        {text("abc"),text("%"),text("**"),sql("abc"),sql("%"),sql("**"),false}};
    for(bool negate:{false,true})for(const auto &item:cases) {
        NativeQuery query;query.native_root=1;query.relational=LogicalPlan{};query.native_blocks.emplace_back();
        test::query_outputs(query,{{"v",call(negate,item.input,item.pattern,item.escape)}});query=decode_native_query(encode_native_query(query));
        const auto plan=admitted_scalar_query(connection,query);validate_native_optimizer_read_plan(connection,plan,c::OptimizerReadPhase::After);
        auto expression=value_of(plan);const auto core=negate?planning_cast<const c::Not>(expression)->child():expression;
        if(item.fixed)check(bool(planning_cast<const c::Like>(core)),"default/ASCII constant ESCAPE uses the standard Like node");
        else {
            const auto function=planning_cast<const c::ApplyFunctionExpression>(core);
            check(function && function->children().size()==3 && is_native_like_function(*function->function()),
                "non-character ESCAPE keeps all three children in the qualified standard function expression");
        }
        auto reference=connection.Query(std::string("SELECT ")+(negate?"not_like_escape(":"like_escape(")+
            item.input_sql+","+item.pattern_sql+","+item.escape_sql+")");
        if(reference->HasError()) {
            rejects([&]{(void)CatalystExpressionCompiler(connection,c::AttributeSeq({})).evaluate_constant(expression);},"escape");
        } else {
            const auto chunk=reference->Fetch();check(chunk && chunk->size()==1,"LIKE reference returns one row");const auto expected=chunk->GetValue(0,0);
            const auto actual=CatalystExpressionCompiler(connection,c::AttributeSeq({})).evaluate_constant(expression);
            check(actual.type()==d::LogicalType::BOOLEAN && actual.IsNull()==expected.IsNull() &&
                (actual.IsNull() || actual.GetValue<bool>()==expected.GetValue<bool>()),"LIKE/NOT LIKE value, NULL and error behavior match DuckDB");
        }
    }
    auto query=test::scan_query_fixture("like_source",TableDefinition({},{{1,"s",varchar,true},{2,"p",varchar,true},{3,"e",varchar,true}}));
    const auto subject=test::query_column(query,1,"s"),pattern=test::query_column(query,1,"p"),escape=test::query_column(query,1,"e");
    test::query_outputs(query,{{"v",call(false,subject,pattern,escape)}});
    const auto plan=admitted_scalar_query(connection,query);validate_native_optimizer_read_plan(connection, with_admitted_scan_fixture(plan), c::OptimizerReadPhase::After);
    const auto function=planning_cast<const c::ApplyFunctionExpression>(value_of(plan));
    check(function && function->children().size()==3 && function->references().size()==3,"dynamic ESCAPE retains three actual input fields");
    const auto fields=planning_cast<const c::Project>(plan)->child()->output();
    struct Row {std::string subject,pattern,escape,sql_subject,sql_pattern,sql_escape;};
    const std::string nul(1,'\0');
    const std::vector<Row> rows{
        {"a_b","a!_b","!",sql("a_b"),sql("a!_b"),sql("!")},
        {"abc","%","",sql("abc"),sql("%"),sql("")},
        {"%",nul+"%",nul,sql("%"),"chr(0)||'%'","chr(0)"},
        {"%",nul+"%","",sql("%"),"chr(0)||'%'",sql("")},
        {nul+"abc",nul+"%","","chr(0)||'abc'","chr(0)||'%'",sql("")}};
    for(const auto &row:rows) {
        const std::vector<std::string> values{row.subject,row.pattern,row.escape};
        auto closed=function->transform([&](const c::Expression::Ptr &node)->std::optional<c::Expression::Ptr>{
            if(const auto attribute=planning_cast<const c::AttributeReference>(node))for(size_t i=0;i<fields.size();++i)
                if(attribute->expr_id()==fields[i]->expr_id())return c::Expression::Ptr(planning_node<c::Literal>(d::Value(values[i])));
            return {};
        });
        const auto actual=CatalystExpressionCompiler(connection,c::AttributeSeq({})).evaluate_constant(closed);
        auto reference=connection.Query("SELECT like_escape("+row.sql_subject+","+row.sql_pattern+","+row.sql_escape+")");
        check(!reference->HasError(),"dynamic LIKE reference binds");const auto chunk=reference->Fetch();
        check(chunk && chunk->size()==1 && actual.GetValue<bool>()==chunk->GetValue(0,0).GetValue<bool>(),
            "dynamic native escape preserves the distinction between an empty escape and a NUL byte");
    }
    const auto ordinary=bind_native_scalar_function(connection,"main","like_escape",std::vector<c::AnnotatedType>(3,c::AnnotatedType(d::LogicalType::VARCHAR)));
    check(ordinary->debug_name()==function->function()->debug_name() && !is_native_like_function(*ordinary),"a generic same-name callable does not acquire LIKE admission");
    const auto untrusted=planning_node<c::ApplyFunctionExpression>(ordinary,c::Expression::Children(function->children().begin(),function->children().end()));
    const auto forged=planning_node<c::Project>(c::Project::ProjectList{planning_node<c::Alias>(untrusted,"v")},planning_cast<const c::Project>(plan)->child());
    rejects([&]{validate_native_analyzer_read_plan(connection,forged);},"expression family is not yet supported");
    rejects([&]{validate_native_optimizer_read_plan(connection,forged,c::OptimizerReadPhase::Before);},"expression family is not yet supported");
    auto invalid=query;auto wrong=*call(false,subject,pattern);wrong.children.pop_back();
    test::query_outputs(invalid,{{"v",std::make_shared<const BoundExpression>(std::move(wrong))}});
    rejects([&]{build_readable_query(connection,invalid);},"native scalar function arity");
    test::query_outputs(invalid,{{"v",call(false,integer_expression(1),pattern,escape)}});
    rejects([&]{build_readable_query(connection,invalid);},"VARCHAR");
    d::DuckDB local_database(nullptr);d::Connection changed(local_database);
    const std::vector<c::AnnotatedType> types(3, c::AnnotatedType(d::LogicalType::VARCHAR));
    const auto qualified = bind_native_like_function(changed, types);
    auto setting=changed.Query("SET default_collation='nocase'");check(!setting->HasError(),"set isolated LIKE collation fixture");
    rejects([&] { (void)bind_native_like_function(changed, types); }, "empty default collation");
    rejects([&] { (void)restore_native_scalar_function(changed, *qualified); }, "empty default collation");
}
void concat_lp_ingress(d::Connection &connection) {
    const LogicalType varchar{LogicalTypeId::Varchar},blob{LogicalTypeId::Blob};
    const auto text=[&](const std::string &value) -> Expression {
        BoundExpression expression{ExpressionKind::TextLiteral,varchar,false};expression.name=value;
        return std::make_shared<const BoundExpression>(std::move(expression));
    };
    const auto call=[](bool operation,std::vector<Expression> children,LogicalType type) -> Expression {
        BoundExpression expression{ExpressionKind::Scalar,type,true};expression.name=operation?"concat_operator":"concat";
        expression.children=std::move(children);return std::make_shared<const BoundExpression>(std::move(expression));
    };
    const auto build=[&](Expression expression) {
        NativeQuery query;query.native_root=1;query.relational=LogicalPlan{};query.native_blocks.emplace_back();
        test::query_outputs(query,{{"v",expression}});query=decode_native_query(encode_native_query(query));
        return admitted_scalar_query(connection,query);
    };
    const auto value_of=[](const c::LogicalPlan::Ptr &plan) {
        return planning_cast<const c::Alias>(planning_cast<const c::Project>(plan)->project_list()[0])->child();
    };
    struct Pair {Expression expression;std::string sql;};
    const std::vector<Pair> inputs{{text(""),"''"},{text("花🦆"),d::Value("花🦆").ToSQLString()},
        {null_expression(varchar),"NULL::VARCHAR"},{integer_expression(7),"7::BIGINT"},
        {cast_expression(text("true"),{LogicalTypeId::Boolean}),"CAST('true' AS BOOLEAN)"},
        {cast_expression(text("2026-01-01"),{LogicalTypeId::Date}),"CAST('2026-01-01' AS DATE)"},
        {cast_expression(text("a\\x00\\xFF"),blob),"CAST('a\\x00\\xFF' AS BLOB)"}};
    for(bool operation:{false,true})for(const auto &a:inputs)for(const auto &b:inputs) {
        const auto result_type=operation && a.expression->type==blob && b.expression->type==blob?blob:varchar;
        const auto plan=build(call(operation,{a.expression,b.expression},result_type));
        validate_native_optimizer_read_plan(connection,plan,c::OptimizerReadPhase::After);
        const auto concat=planning_cast<const c::Concat>(value_of(plan));
        check(concat && concat->binding_matches_input() && concat->children().size()==2 &&
            concat->function()->kind()==(operation?c::NativeConcatKind::Operator:c::NativeConcatKind::Function),
            "bound function and operator retain distinct authenticated Concat kinds");
        const auto actual=CatalystExpressionCompiler(connection,c::AttributeSeq({})).evaluate_constant(concat);
        auto reference=connection.Query(operation?"SELECT "+a.sql+" || "+b.sql:"SELECT concat("+a.sql+","+b.sql+")");
        check(!reference->HasError(),"independent DuckDB concat reference binds");
        const auto chunk=reference->Fetch();check(chunk && chunk->size()==1,"concat oracle returns one row");
        const auto expected=chunk->GetValue(0,0);
        check(actual.type()==expected.type() && actual.IsNull()==expected.IsNull() &&
            (actual.IsNull() || actual.ToString()==expected.ToString()),"native concat preserves NULL policy, order, Unicode and BLOB result domain");
        if(!operation)check(!concat->nullable(),"concat function skips NULL and keeps a nonnull string result");
    }
    const auto many=build(call(false,{text("n="),integer_expression(7),text(":"),null_expression(varchar),text("🦆")},varchar));
    check(planning_cast<const c::Concat>(value_of(many))->children().size()==5,"variadic concat preserves every argument in source order");
    check(CatalystExpressionCompiler(connection,c::AttributeSeq({})).evaluate_constant(value_of(many)).ToString()=="n=7:🦆",
        "variadic concat retains argument order and skips NULL without erasing surrounding values");
    for(bool operation:{false,true}) {
        auto query=test::scan_query_fixture("concat_source",TableDefinition({},{{1,"s",varchar,true}}));
        const auto column=test::query_column(query,1,"s");const auto expression=call(operation,{column,text("!")},varchar);
        query.native_blocks[0].filter=comparison_expression("=",expression,text("a!"));query.native_blocks[0].order={{expression,false,true}};
        test::query_outputs(query,{{"v",expression},{"again",expression}});
        const auto plan=admitted_scalar_query(connection,query);
        validate_native_optimizer_read_plan(connection, with_admitted_scan_fixture(plan), c::OptimizerReadPhase::After);
        check(plan->output().size()==2 && plan->output()[0]->expr_id()!=plan->output()[1]->expr_id(),"concat consumers preserve distinct public projection occurrences");
        query.native_blocks[0].filter={};query.native_blocks[0].order.clear();
        test::query_outputs(query,{{"v",call(operation,{call(!operation,{column,text("x")},varchar),text("y")},varchar)}});
        const auto outer=planning_cast<const c::Concat>(value_of(admitted_scalar_query(connection,query)));
        const auto inner=outer?planning_cast<const c::Concat>(outer->children()[0]):execution::PlanningBorrow<const c::Concat>{};
        check(outer && inner && outer->function()->kind()!=inner->function()->kind(),"ingress does not flatten across NULL-skipping and NULL-propagating concatenation");
        rejects([&]{build(call(operation,{},varchar));},"native scalar function arity");
        if(operation)rejects([&]{build(call(true,{text("a"),text("b"),text("c")},varchar));},"native scalar function arity");
    }
    // Actual SUM type survives until the conversion required by concat.
    const LogicalType numeric{LogicalTypeId::Decimal,38,0};
    NativeQuery query;query.native_root=2;query.relational=LogicalPlan{};
    NativeQueryBlock child;child.parent=2;child.aggregation=true;child.aggregates={{"sum",numeric,{integer_expression(7)},false,{}}};
    BoundExpression aggregate{ExpressionKind::Scalar,numeric,true};aggregate.name="__lemo_native_aggregate";aggregate.integer=1;
    child.projections={{"n",std::make_shared<const BoundExpression>(aggregate)}};child.output_schema={{1,"n",numeric,true}};
    NativeQueryBlock root;root.subqueries={{NativeQuerySubqueryKind::Scalar,1,{}}};
    BoundExpression slot{ExpressionKind::Scalar,numeric,true};slot.name="__lemo_native_subquery";slot.integer=1;
    root.projections={{"v",call(false,{text("n="),std::make_shared<const BoundExpression>(slot)},varchar)}};root.output_schema={{1,"v",varchar,true}};
    query.native_blocks={child,root};const auto concat=planning_cast<const c::Concat>(value_of(admitted_scalar_query(connection,query)));
    const auto cast=concat?planning_cast<const c::Cast>(concat->children()[1]):execution::PlanningBorrow<const c::Cast>{};
    const auto sub=cast?planning_cast<const c::ScalarSubquery>(cast->child()):execution::PlanningBorrow<const c::ScalarSubquery>{};
    check(sub && sub->data_type()==d::LogicalType::HUGEINT && cast->binding_matches_input() && cast->data_type()==d::LogicalType::VARCHAR,
        "concat string preparation uses the actual scalar SUM type without compiling its subquery");
}
void text_length_lp_ingress(d::Connection &connection) {
    const LogicalType varchar{LogicalTypeId::Varchar},blob{LogicalTypeId::Blob},integer{LogicalTypeId::Integer};
    const auto text=[&](const std::string &value) -> Expression {
        BoundExpression expression{ExpressionKind::TextLiteral,varchar,false};expression.name=value;
        return std::make_shared<const BoundExpression>(std::move(expression));
    };
    const auto call=[&](const char *name,Expression child) -> Expression {
        BoundExpression expression{ExpressionKind::Scalar,integer,child->nullable};expression.name=name;expression.children={child};
        return std::make_shared<const BoundExpression>(std::move(expression));
    };
    const auto selected=[](const c::LogicalPlan::Ptr &plan) {
        const auto project=planning_cast<const c::Project>(plan);
        check(bool(project),"text length remains a standard Project");
        return planning_cast<const c::Alias>(project->project_list()[0])->child();
    };
    for(const auto *name:{"length","char_length","octet_length","bit_length"}) {
        std::vector<std::pair<Expression,std::string>> inputs;
        for(const auto &value:std::vector<std::string>{"","a花花c","🦆","S̈","trailing  ","$","¢","€","𐍈"})
            inputs.emplace_back(text(value),d::Value(value).ToSQLString());
        inputs.emplace_back(null_expression(varchar),"NULL::VARCHAR");
        if(std::string(name)!="char_length") {
            const auto bytes=std::string("a\\x00\\xFF");
            inputs.emplace_back(cast_expression(text(bytes),blob),"CAST("+d::Value(bytes).ToSQLString()+" AS BLOB)");
            inputs.emplace_back(null_expression(blob),"NULL::BLOB");
        }
        for(const auto &input:inputs) {
            NativeQuery query;query.native_root=1;query.relational=LogicalPlan{};query.native_blocks.emplace_back();
            test::query_outputs(query,{{"n",call(name,input.first)}});query=decode_native_query(encode_native_query(query));
            const auto plan=admitted_scalar_query(connection,query);
            validate_native_optimizer_read_plan(connection,plan,c::OptimizerReadPhase::After);
            const auto bridge=planning_cast<const c::Cast>(selected(plan));
            check(bridge && bridge->data_type()==d::LogicalType::INTEGER && bridge->child()->data_type()==d::LogicalType::BIGINT &&
                bridge->binding_matches_input() && !bridge->is_try_cast() && bridge->nullable(),
                "text-length PG aliases retain a checked INTEGER Cast around the actual native BIGINT result");
            if(std::string(name)=="octet_length") {
                const auto native=planning_cast<const c::OctetLength>(bridge->child());
                check(native && native->binding_matches_input() && native->nullable()==native->child()->nullable(),
                    "octet_length maps to standard OctetLength and preserves its actual input NULL facts");
            } else if(std::string(name)=="bit_length") {
                const auto native=planning_cast<const c::BitLength>(bridge->child());
                check(native && native->binding_matches_input() && native->nullable()==native->child()->nullable(),
                    "bit_length maps to standard BitLength and preserves actual input NULL facts");
            } else {
                const auto native=planning_cast<const c::Length>(bridge->child());
                check(native && native->binding_matches_input() && native->nullable()==native->child()->nullable(),
                    "length and char_length map to standard Length and preserve actual input NULL facts");
            }
            const auto actual=CatalystExpressionCompiler(connection,c::AttributeSeq({})).evaluate_constant(bridge);
            const auto function=input.first->type==blob?"octet_length":std::string(name)=="octet_length"?"strlen":"length";
            // Independently count bytes and multiply by eight, rather than
            // comparing BitLength against the same patched native overload.
            const auto reference_value=std::string(name)=="bit_length"?
                "8 * "+std::string(input.first->type==blob?"octet_length":"strlen")+"("+input.second+")":
                std::string(function)+"("+input.second+")";
            auto reference=connection.Query("SELECT CAST("+reference_value+" AS INTEGER)");
            check(!reference->HasError(),"independent native codepoint/byte length reference binds");
            const auto chunk=reference->Fetch();check(chunk && chunk->size()==1,"length reference returns one row");
            const auto expected=chunk->GetValue(0,0);
            check(actual.type()==expected.type() && actual.IsNull()==expected.IsNull() &&
                (actual.IsNull() || actual.GetValue<int32_t>()==expected.GetValue<int32_t>()),
                "length alias preserves native Unicode codepoints, bytes, NULL and empty input");
        }
        auto query=test::scan_query_fixture("length_source",TableDefinition({},{{1,"s",varchar,true}}));
        const auto column=test::query_column(query,1,"s"),value=call(name,column);
        query.native_blocks[0].filter=comparison_expression(">",value,integer_expression(0));
        query.native_blocks[0].order={{value,true,false}};
        test::query_outputs(query,{{"n",value},{"again",value}});
        const auto plan=admitted_scalar_query(connection,query);
        validate_native_optimizer_read_plan(connection, with_admitted_scan_fixture(plan), c::OptimizerReadPhase::After);
        check(plan->output().size()==2 && plan->output()[0]->expr_id()!=plan->output()[1]->expr_id(),
            "text length in Filter/Sort and repeated Project retains independent public output occurrences");
        query.native_blocks[0].filter={};query.native_blocks[0].order.clear();
        query.native_blocks[0].aggregation=true;query.native_blocks[0].groups={value};
        test::query_outputs(query,{{"n",value}});
        check(admitted_scalar_query(connection,query)->resolved(),"text length is built inside its actual grouping-key input scope");
        query.native_blocks[0].aggregation=false;query.native_blocks[0].groups.clear();
        test::query_outputs(query,{{"bad",call(name,integer_expression(7))}});
        rejects([&]{build_readable_query(connection,query);},"text length requires VARCHAR or an admitted BLOB overload");
        auto bad=*call(name,column);bad.children.push_back(column);
        test::query_outputs(query,{{"bad",std::make_shared<const BoundExpression>(std::move(bad))}});
        rejects([&]{build_readable_query(connection,query);},"native scalar function arity");
        auto empty=*call(name,column);empty.children.clear();
        test::query_outputs(query,{{"bad",std::make_shared<const BoundExpression>(std::move(empty))}});
        rejects([&]{build_readable_query(connection,query);},"native scalar function arity");
    }
    // The aliases keep the pre-existing INTEGER ABI even if a descriptor
    // advertises a wider result. An explicit outer user Cast remains valid.
    NativeQuery query;query.native_root=1;query.relational=LogicalPlan{};query.native_blocks.emplace_back();
    auto wrong=*call("length",text("abc"));wrong.type={LogicalTypeId::BigInt};
    test::query_outputs(query,{{"bad",std::make_shared<const BoundExpression>(wrong)}});
    rejects([&]{build_catalyst_query(connection,query);},"scalar type disagrees with PG descriptor");
    test::query_outputs(query,{{"bad",call("char_length",cast_expression(text("abc"),blob))}});
    rejects([&]{build_catalyst_query(connection,query);},"text length requires VARCHAR or an admitted BLOB overload");
    test::query_outputs(query,{{"wide",cast_expression(call("length",text("abc")),{LogicalTypeId::BigInt})}});
    check(admitted_scalar_query(connection,query)->output()[0]->data_type()==d::LogicalType::BIGINT,
        "an explicit outer BIGINT Cast retains the actual length alias INTEGER result as its child");
}
void case_conversion_lp_ingress(d::Connection &connection) {
    const LogicalType varchar{LogicalTypeId::Varchar};
    const auto text=[&](const std::string &value) -> Expression {
        BoundExpression expression{ExpressionKind::TextLiteral,varchar,false};expression.name=value;
        return std::make_shared<const BoundExpression>(std::move(expression));
    };
    const auto call=[&](const char *name,Expression child) -> Expression {
        BoundExpression expression{ExpressionKind::Scalar,varchar,child->nullable};expression.name=name;expression.children={child};
        return std::make_shared<const BoundExpression>(std::move(expression));
    };
    const auto value_of=[](const c::LogicalPlan::Ptr &plan) {
        const auto project=planning_cast<const c::Project>(plan);
        check(bool(project),"case conversion remains a standard Project");
        return planning_cast<const c::Alias>(project->project_list()[0])->child();
    };
    for(const auto *name:{"upper","lower"}) {
        for(const auto &input:std::vector<Expression>{text(""),text("MotörHead"),text("ΑαΣσςω"),text("İıS̈"),null_expression(varchar)}) {
            NativeQuery query;query.native_root=1;query.relational=LogicalPlan{};query.native_blocks.emplace_back();
            test::query_outputs(query,{{"converted",call(name,input)}});
            query=decode_native_query(encode_native_query(query));
            const auto plan=admitted_scalar_query(connection,query);const auto expression=value_of(plan);
            validate_native_optimizer_read_plan(connection,plan,c::OptimizerReadPhase::After);
            const auto converted=planning_cast<const c::CaseConversionExpression>(expression);
            check(converted && converted->binding_matches_input() && converted->nullable()==input->nullable &&
                converted->data_type()==d::LogicalType::VARCHAR &&
                (std::string(name)=="upper"?bool(planning_cast<const c::Upper>(expression)):bool(planning_cast<const c::Lower>(expression))),
                "bound text call maps to the exact standard node with actual native facts");
            const auto actual=CatalystExpressionCompiler(connection,c::AttributeSeq({})).evaluate_constant(expression);
            const auto literal=input->kind==ExpressionKind::Null?"NULL::VARCHAR":d::Value(input->name).ToSQLString();
            auto reference=connection.Query(std::string("SELECT ")+name+"("+literal+")");
            check(!reference->HasError(),"independent native case-conversion reference binds");
            const auto chunk=reference->Fetch();check(chunk && chunk->size()==1,"case-conversion reference returns one row");
            const auto expected=chunk->GetValue(0,0);
            check(actual.type()==expected.type() && actual.IsNull()==expected.IsNull() &&
                (actual.IsNull() || actual.ToString()==expected.ToString()),"Unicode/empty/NULL result matches DuckDB rather than an ASCII translation");
        }
        auto query=test::scan_query_fixture("case_source",TableDefinition({},{{1,"s",varchar,true}}));
        const auto column=test::query_column(query,1,"s");const auto converted=call(name,column);
        query.native_blocks[0].filter=comparison_expression("=",converted,text("MOTÖRHEAD"));
        query.native_blocks[0].order={{converted,false,true}};
        test::query_outputs(query,{{"converted",converted},{"again",converted}});
        const auto plan=admitted_scalar_query(connection,query);
        validate_native_optimizer_read_plan(connection, with_admitted_scan_fixture(plan), c::OptimizerReadPhase::After);
        check(plan->output().size()==2 && plan->output()[0]->expr_id()!=plan->output()[1]->expr_id(),
            "repeated case projections retain separate public output occurrences");
        bool actual_input=false;
        plan->foreach([&](const c::LogicalPlan::Ptr &node){for(const auto &expression:node->expressions())
            expression->foreach([&](const c::Expression::Ptr &child){if(const auto conversion=planning_cast<const c::CaseConversionExpression>(child))
                actual_input|=bool(planning_cast<const c::AttributeReference>(conversion->child()));});});
        check(actual_input,"case conversion retains actual scoped input fields in Filter/Sort/Project");
        query.native_blocks[0].filter={};query.native_blocks[0].order.clear();
        auto nested=call(name,call(std::string(name)=="upper"?"lower":"upper",column));test::query_outputs(query,{{"nested",nested}});
        const auto nested_value=planning_cast<const c::CaseConversionExpression>(value_of(admitted_scalar_query(connection,query)));
        check(nested_value && planning_cast<const c::CaseConversionExpression>(nested_value->child()),
            "bound ingress retains both Unicode conversion occurrences for the existing optimizer to qualify");
        // Scalar subquery contents stay deferred, with the native provider
        // authenticated at both read boundaries before relational lowering.
        NativeQuery scoped;scoped.native_root=2;scoped.relational=LogicalPlan{};
        NativeQueryBlock child;child.parent=2;child.projections={{"s",text("MotörHead")}};child.output_schema={{1,"s",varchar,false}};
        NativeQueryBlock root;root.subqueries={{NativeQuerySubqueryKind::Scalar,1,{}}};
        BoundExpression slot{ExpressionKind::Scalar,varchar,true};slot.name="__lemo_native_subquery";slot.integer=1;
        root.projections={{"s",call(name,std::make_shared<const BoundExpression>(slot))}};root.output_schema={{1,"s",varchar,true}};
        scoped.native_blocks={child,root};
        const auto subquery_value=planning_cast<const c::CaseConversionExpression>(value_of(admitted_scalar_query(connection,scoped)));
        check(subquery_value && subquery_value->binding_matches_input() && planning_cast<const c::ScalarSubquery>(subquery_value->child()),
            "case provider binds scalar-subquery metadata without compiling or executing its plan");
        auto invalid=query;test::query_outputs(invalid,{{"bad",call(name,integer_expression(7))}});
        rejects([&]{build_readable_query(connection,invalid);},"Case conversion binding requires a resolved VARCHAR child");
        auto extra=*call(name,column);extra.children.push_back(column);
        test::query_outputs(invalid,{{"bad",std::make_shared<const BoundExpression>(std::move(extra))}});
        rejects([&]{build_readable_query(connection,invalid);},"native scalar function arity");
    }
}
void conditional_result_types(d::Connection &connection) {
    // A literal advertised as BIGINT is still a DuckDB integer literal for
    // coercion. Preserve the explicit cast used by the SQL reference.
    const auto bigint = [](int64_t value) {
        return std::make_shared<const BoundExpression>(BoundExpression{
            ExpressionKind::Cast, {LogicalTypeId::BigInt}, false, 0, 0, {}, {}, 0, {integer_expression(value)}});
    };
    const auto conditional=[](bool is_case,Expression first,Expression fallback,LogicalType type,bool take_first=true) -> Expression {
        BoundExpression value{is_case?ExpressionKind::Case:ExpressionKind::Coalesce,type,true};
        if(is_case) {
            BoundExpression test{ExpressionKind::BooleanLiteral,{LogicalTypeId::Boolean},false};test.integer=take_first;
            value.children.push_back(std::make_shared<const BoundExpression>(test));
        }
        value.children.push_back(first);value.children.push_back(fallback);
        return std::make_shared<const BoundExpression>(std::move(value));
    };
    const auto text=[](const char *value) -> Expression {
        BoundExpression result{ExpressionKind::TextLiteral,{LogicalTypeId::Varchar},false};result.name=value;
        return std::make_shared<const BoundExpression>(std::move(result));
    };
    const auto build=[&](Expression value) {
        NativeQuery query;query.native_root=1;query.relational=LogicalPlan{};
        query.native_blocks.emplace_back();test::query_outputs(query,{{"result",value}});
        const auto plan = admitted_scalar_query(connection, query);
        const auto project = planning_cast<const c::Project>(plan);
        if (!project) throw std::runtime_error("conditional scalar expected Project, got " + plan->node_name());
        const auto alias = planning_cast<const c::Alias>(project->project_list()[0]);
        check(bool(alias), "conditional scalar result must retain its Alias");
        return alias->child();
    };
    const auto verify=[&](Expression value,const std::string &sql) {
        const auto expression=build(value);
        const auto actual=CatalystExpressionCompiler(connection,c::AttributeSeq({})).evaluate_constant(expression);
        const auto reference=connection.Query(sql);check(!reference->HasError(),"independent conditional SQL oracle binds");
        const auto chunk=reference->Fetch();check(chunk && chunk->size()==1,"conditional oracle returns one row");
        const auto expected=chunk->GetValue(0,0);
        check(actual.type()==expected.type() && actual.IsNull()==expected.IsNull() &&
            (actual.IsNull() || actual.ToString()==expected.ToString()),"conditional native types, values and NULL match independent SQL");
        return expression;
    };
    for(bool is_case:{false,true}) {
        const std::string head=is_case?"SELECT CASE WHEN TRUE THEN ":"SELECT COALESCE(";
        const std::string middle=is_case?" ELSE ":",";
        const std::string tail=is_case?" END":")";
        const auto expression=verify(conditional(is_case,cast_expression(integer_expression(7),{LogicalTypeId::Integer}),
            bigint(9),{LogicalTypeId::BigInt}),head+"7::INTEGER"+middle+"9::BIGINT"+tail);
        c::Expression::Ptr first;
        if (is_case) {
            const auto node = planning_cast<const c::CaseWhen>(expression);
            check(bool(node), "conditional integer CASE must retain its branch expression");
            first = node->branches()[0].second;
        } else {
            const auto node = planning_cast<const c::Coalesce>(expression);
            check(bool(node), "conditional integer COALESCE must retain its operands");
            first = node->children()[0];
        }
        const auto widened=planning_cast<const c::Cast>(first);
        check(widened && widened->data_type()==d::LogicalType::BIGINT && widened->binding_matches_input() &&
            planning_cast<const c::Cast>(widened->child()),"native widening retains the explicit user cast inside its conditional branch");
        verify(conditional(is_case,cast_expression(text("7.25"),{LogicalTypeId::Decimal,12,2}),
            cast_expression(integer_expression(9),{LogicalTypeId::Integer}),{LogicalTypeId::Decimal,12,2}),
            head+"7.25::DECIMAL(12,2)"+middle+"9::INTEGER"+tail);
        BoundExpression null{ExpressionKind::Null,{LogicalTypeId::Integer},true};
        verify(conditional(is_case,std::make_shared<const BoundExpression>(null),bigint(9),{LogicalTypeId::BigInt}),
            head+"NULL::INTEGER"+middle+"9::BIGINT"+tail);
        // Binding is type-only: an unchosen conversion must stay unevaluated.
        verify(conditional(is_case,bigint(7),cast_expression(text("bad"),{LogicalTypeId::Integer}),{LogicalTypeId::BigInt}),
            head+"7::BIGINT"+middle+"CAST('bad' AS INTEGER)"+tail);
        const auto varchar = std::make_shared<const BoundExpression>(BoundExpression{
            ExpressionKind::Cast, {LogicalTypeId::Varchar}, false, 0, 0, {}, {}, 0, {text("7")}});
        const auto incompatible = conditional(is_case, varchar, bigint(9), {LogicalTypeId::BigInt});
        rejects([&]{build(incompatible);},"no native common result type");
        rejects([&]{build(conditional(is_case,cast_expression(integer_expression(7),{LogicalTypeId::Integer}),
            bigint(9),{LogicalTypeId::Integer}));},"scalar type disagrees with PG descriptor");
    }
    // A scalar SUM is computed HUGEINT, never an INTEGER_LITERAL or a value
    // to execute during binding. Preserve its actual type until final export.
    const LogicalType numeric{LogicalTypeId::Decimal,38,0};
    for(bool is_case:{false,true}) {
        NativeQuery query;query.native_root=2;query.relational=LogicalPlan{};
        BoundExpression aggregate{ExpressionKind::Scalar,numeric,true};aggregate.name="__lemo_native_aggregate";aggregate.integer=1;
        NativeQueryBlock child;child.parent=2;child.aggregation=true;
        child.aggregates={{"sum",numeric,{integer_expression(7)},false,{}}};
        child.projections={{"total",std::make_shared<const BoundExpression>(aggregate)}};child.output_schema={{1,"total",numeric,true}};
        NativeQueryBlock root;root.subqueries={{NativeQuerySubqueryKind::Scalar,1,{}}};
        BoundExpression slot{ExpressionKind::Scalar,numeric,true};slot.name="__lemo_native_subquery";slot.integer=1;
        const auto value=conditional(is_case,std::make_shared<const BoundExpression>(slot),integer_expression(0),numeric);
        root.projections={{"result",value}};root.output_schema={{1,"result",numeric,true}};query.native_blocks={child,root};
        const auto plan = admitted_scalar_query(connection, query);
        const auto project = planning_cast<const c::Project>(plan);
        if (!project) throw std::runtime_error("conditional scalar SUM expected Project, got " + plan->node_name());
        const auto alias = planning_cast<const c::Alias>(project->project_list()[0]);
        check(bool(alias), "conditional scalar SUM result must retain its Alias");
        const auto bridge = planning_cast<const c::Cast>(alias->child());
        check(bridge && bridge->data_type()==d::LogicalType::DECIMAL(38,0) && bridge->child()->data_type()==d::LogicalType::HUGEINT,
            "conditional scalar SUM retains native HUGEINT and uses only the final public bridge");
        const auto native_project = planning_cast<const c::Project>(project->child());
        const auto native_output = planning_cast<const c::AttributeReference>(bridge->child());
        check(native_project && native_output && native_project->output().size() == 1 &&
            native_output->expr_id() == native_project->output()[0]->expr_id(),
            "the public conversion references the complete native conditional projection");
        const auto native_alias = planning_cast<const c::Alias>(native_project->project_list()[0]);
        check(bool(native_alias), "native conditional result retains its Alias");
        const auto result = native_alias->child();
        c::Expression::Ptr first;
        if (is_case) {
            const auto node = planning_cast<const c::CaseWhen>(result);
            check(bool(node), "scalar SUM CASE must retain its branch expression");
            first = node->branches()[0].second;
        } else {
            const auto node = planning_cast<const c::Coalesce>(result);
            check(bool(node), "scalar SUM COALESCE must retain its operands");
            first = node->children()[0];
        }
        check(bool(planning_cast<const c::ScalarSubquery>(first)),"conditional merge does not cast or evaluate the scalar SUM itself");
    }
}
void native_subquery_output_types(d::Connection &connection) {
    const LogicalType numeric{LogicalTypeId::Decimal,38,0};
    const auto slot=[](const char *name,LogicalType type,int64_t index=1,std::vector<Expression> children={}) -> Expression {
        BoundExpression marker{ExpressionKind::Scalar,type,true};marker.name=name;marker.integer=index;marker.children=std::move(children);
        return std::make_shared<const BoundExpression>(std::move(marker));
    };
    const auto output=[](NativeQueryBlock &block,const char *name,Expression expression) {
        block.projections={{name,expression}};block.output_schema={{1,name,expression->type,expression->nullable}};
    };
    const auto scalar_marker=slot("__lemo_native_subquery",numeric);
    const auto make_query=[&] {
        NativeQuery query;query.native_root=2;query.relational=LogicalPlan{};
        NativeQueryBlock child;child.parent=2;child.aggregation=true;
        child.aggregates={{"sum",numeric,{integer_expression(7)},false,{}}};
        output(child,"total",slot("__lemo_native_aggregate",numeric));
        NativeQueryBlock root;root.subqueries={{NativeQuerySubqueryKind::Scalar,1,{}}};output(root,"result",scalar_marker);
        query.native_blocks={child,root};return query;
    };
    const auto find_scalar=[](const c::LogicalPlan::Ptr &plan) {
        execution::PlanningBorrow<const c::ScalarSubquery> result;
        plan->foreach([&](const c::LogicalPlan::Ptr &node) {
            for(const auto &expression:node->expressions())expression->foreach([&](const c::Expression::Ptr &value) {
                if(const auto scalar=planning_cast<const c::ScalarSubquery>(value))result=scalar;
            });
        });
        check(bool(result),"native scalar subquery is retained in the actual plan");return result;
    };
    for(unsigned profile=0;profile<8;++profile) {
        auto query=make_query();auto &root=query.native_blocks.back();
        if(profile==1) {
            BoundExpression add{ExpressionKind::Add,numeric,true};add.children={scalar_marker,integer_expression(1)};
            output(root,"result",std::make_shared<const BoundExpression>(std::move(add)));
        } else if(profile==2)output(root,"result",cast_expression(scalar_marker,{LogicalTypeId::BigInt}));
        else if(profile==3) {query.native_blocks[0].has_slice=true;query.native_blocks[0].limit=0;}
        else if(profile==4)query.native_blocks[0].filter=std::make_shared<const BoundExpression>(
            BoundExpression{ExpressionKind::BooleanLiteral,{LogicalTypeId::Boolean},false});
        else if(profile==5) {
            BoundExpression nullif{ExpressionKind::Scalar,numeric,true};nullif.name="null_if";nullif.children={scalar_marker,integer_expression(0)};
            output(root,"result",std::make_shared<const BoundExpression>(std::move(nullif)));
        } else if(profile==6) {
            BoundExpression least{ExpressionKind::Scalar,numeric,true};least.name="least";least.children={scalar_marker,integer_expression(0)};
            output(root,"result",std::make_shared<const BoundExpression>(std::move(least)));
        } else if(profile==7) {
            BoundExpression greatest{ExpressionKind::Scalar,numeric,true};greatest.name="greatest";greatest.children={scalar_marker,integer_expression(0)};
            output(root,"result",std::make_shared<const BoundExpression>(std::move(greatest)));
        }
        c::LogicalPlan::Ptr plan;
        try {
            plan = admitted_scalar_query(connection, query);
        } catch (const std::exception &error) {
            throw std::runtime_error("scalar result profile " + std::to_string(profile) + ": " + error.what());
        }
        const auto scalar = find_scalar(plan);
        check(scalar->data_type()==d::LogicalType::HUGEINT && scalar->nullable() &&
            scalar->plan()->output()[0]->data_type()==d::LogicalType::HUGEINT &&
            scalar->type_annotations()==scalar->plan()->schema().fields.front().type_annotations,
            "ScalarSubquery inherits actual child type/annotations before any public conversion");
        const auto public_project=planning_cast<const c::Project>(plan);
        const auto public_value=planning_cast<const c::Alias>(public_project->project_list()[0])->child();
        if(profile==2) {
            const auto cast=planning_cast<const c::Cast>(public_value);
            check(cast && cast->child()==scalar && cast->data_type()==d::LogicalType::BIGINT && cast->binding_matches_input(),
                "an explicit scalar-subquery cast remains at its real consumer");
        } else {
            const auto bridge=planning_cast<const c::Cast>(public_value);
            check(bridge && bridge->child()->data_type()==d::LogicalType::HUGEINT &&
                plan->output()[0]->data_type()==d::LogicalType::DECIMAL(38,0),
                "public scalar SUM result uses the existing final NUMERIC bridge");
        }
        if(profile==1) {
            bool native_add=false;
            plan->foreach([&](const c::LogicalPlan::Ptr &node) {for(const auto &expression:node->expressions())
                expression->foreach([&](const c::Expression::Ptr &value) {if(const auto add=planning_cast<const c::Add>(value))
                    native_add|=add->binding_matches_input() && add->data_type()==d::LogicalType::HUGEINT;});});
            check(native_add,"scalar SUM arithmetic keeps its actual HUGEINT operand and result");
        }
        if(profile==3)check(scalar->plan()->max_rows()==0,"empty scalar subquery retains its nullable result and zero-row child");
    }
    auto exists=make_query();exists.native_blocks.back().subqueries[0].kind=NativeQuerySubqueryKind::Exists;
    output(exists.native_blocks.back(),"result",slot("__lemo_native_subquery",{LogicalTypeId::Boolean}));
    const auto exists_plan = [&] {
        try { return admitted_scalar_query(connection, exists); }
        catch (const std::exception &error) { throw std::runtime_error(std::string("EXISTS: ") + error.what()); }
    }();
    check(exists_plan->output()[0]->data_type()==d::LogicalType::BOOLEAN && !exists_plan->output()[0]->nullable(),
        "EXISTS retains BOOLEAN/non-NULL independently of its child's native numeric type");
    auto forged=make_query();output(forged.native_blocks.back(),"result",slot("__lemo_native_subquery",{LogicalTypeId::BigInt}));
    rejects([&]{build_catalyst_query(connection,forged);},"native subquery result signature");
    auto width=make_query();width.native_blocks[0].projections.push_back({"again",slot("__lemo_native_aggregate",numeric)});
    width.native_blocks[0].output_schema.push_back({2,"again",numeric,true});
    rejects([&]{build_catalyst_query(connection,width);},"native scalar subquery width");
    auto decimal=make_query();BoundExpression literal{ExpressionKind::DecimalLiteral,{LogicalTypeId::Decimal,7,2},false};literal.name="1.25";
    decimal.native_blocks[0].aggregates[0].arguments={std::make_shared<const BoundExpression>(literal)};
    rejects([&]{build_catalyst_query(connection,decimal);},"expression type disagrees with PG output");
    const LogicalType decimal_result{LogicalTypeId::Decimal, 38, 2};
    auto &decimal_child = decimal.native_blocks.front();
    decimal_child.aggregates[0].type = decimal_result;
    output(decimal_child, "total", slot("__lemo_native_aggregate", decimal_result));
    output(decimal.native_blocks.back(), "result",
        cast_expression(slot("__lemo_native_subquery", decimal_result), numeric));
    const auto decimal_plan = [&] {
        try { return admitted_scalar_query(connection, decimal); }
        catch (const std::exception &error) { throw std::runtime_error(std::string("explicit decimal scalar: ") + error.what()); }
    }();
    check(find_scalar(decimal_plan)->data_type()==d::LogicalType::DECIMAL(38,2),
        "explicit decimal conversion cannot narrow the scalar subquery's own result type");

    // A derived SUM is an actual HUGEINT outer field despite its PG NUMERIC
    // declaration. Capture that identity through two scalar-subquery levels.
    auto nested=make_query();auto sum=nested.native_blocks[0];sum.parent=4;
    const auto captured=bind_column(1,"derived",sum.output_schema,"total");
    const auto outer_marker=slot("__lemo_native_outer_ref",numeric,2,{captured});
    NativeQueryBlock leaf;leaf.parent=3;output(leaf,"captured",outer_marker);
    NativeQueryBlock middle;middle.parent=4;middle.subqueries={{NativeQuerySubqueryKind::Scalar,2,{}}};output(middle,"middle",scalar_marker);
    NativeQueryBlock root;NativeQueryInput input;input.query=1;input.alias="derived";input.schema=sum.output_schema;
    root.inputs={input};root.joins={{1,0,0,NativeJoinKind::Inner,{}}};root.join_root=1;
    root.subqueries={{NativeQuerySubqueryKind::Scalar,3,{}}};output(root,"result",scalar_marker);
    nested.native_blocks={sum,leaf,middle,root};nested.native_root=4;
    const auto nested_plan=admitted_scalar_query(connection,nested);const auto outer=find_scalar(nested_plan);
    const auto inner=find_scalar(outer->plan());const auto leaf_project=planning_cast<const c::Project>(inner->plan());
    const auto reference=planning_cast<const c::OuterReference>(planning_cast<const c::Alias>(leaf_project->project_list()[0])->child());
    const auto public_project=planning_cast<const c::Project>(nested_plan);
    const auto internal=planning_cast<const c::Project>(public_project->child());const auto actual=internal->child()->output()[0];
    check(reference && reference->expr_id()==actual->expr_id() && reference->data_type()==d::LogicalType::HUGEINT &&
        outer->data_type()==d::LogicalType::HUGEINT && inner->data_type()==d::LogicalType::HUGEINT,
        "nested OuterReference and ScalarSubquery preserve the actual owner field identity/type");
    const auto without_aliases = planning_node<c::EliminateSubqueryAliases>()->apply(nested_plan);
    rejects([&]{validate_native_optimizer_read_plan(connection,without_aliases,c::OptimizerReadPhase::After);},"unlowered correlated");
    auto invalid=std::make_shared<BoundExpression>(*outer_marker);invalid->integer=1;nested.native_blocks[1].projections[0].expression=invalid;
    rejects([&]{build_catalyst_query(connection,nested);},"native outer reference input");
    invalid = std::make_shared<BoundExpression>(*outer_marker);
    invalid->type = {LogicalTypeId::BigInt};
    nested.native_blocks[1].projections[0].expression = cast_expression(invalid, numeric);
    rejects([&]{build_catalyst_query(connection,nested);},"native outer reference signature");
    check(admitted_scalar_query(connection,make_query())->resolved(),"rejected subquery metadata does not alter subsequent native binding");
}
void nested_outer_scope_ingress(d::Connection &connection) {
    const LogicalSchema schema{{1,"key",{LogicalTypeId::BigInt},true}};
    auto query=test::scan_query_fixture("outer_source",TableDefinition({},schema));
    const auto key=test::query_column(query,1,"key");
    auto outer=std::make_shared<BoundExpression>();outer->kind=ExpressionKind::Scalar;outer->name="__lemo_native_outer_ref";
    outer->type=key->type;outer->nullable=true;outer->integer=2;outer->children={key};
    auto leaf=query.native_blocks.front();leaf.inputs.clear();leaf.joins.clear();leaf.join_root=0;leaf.parent=2;
    leaf.projections={{"key",outer}};
    auto derived=query.native_blocks.front();derived.parent=3;derived.inputs[0].source=0;derived.inputs[0].query=1;
    derived.inputs[0].schema=leaf.output_schema;
    auto root=query.native_blocks.front();root.subqueries={{NativeQuerySubqueryKind::Scalar,2,{}}};
    auto marker=std::make_shared<BoundExpression>();marker->kind=ExpressionKind::Scalar;marker->name="__lemo_native_subquery";
    marker->type=key->type;marker->nullable=true;marker->integer=1;
    root.projections={{"result",marker}};root.output_schema[0].name="result";
    query.native_blocks={leaf,derived,root};query.native_root=3;
    auto project=planning_cast<const c::Project>(build_catalyst_query(connection,query));
    auto scalar=planning_cast<const c::ScalarSubquery>(planning_cast<const c::Alias>(project->project_list()[0])->child());
    check(scalar && scalar->outer_attrs().size()==1 && scalar->outer_attrs()[0]->references().contains(*project->child()->output()[0]),
        "derived block retains the legal grandparent occurrence by lexical parent ID");
    auto forbidden=std::make_shared<BoundExpression>(*outer);forbidden->integer=1;
    query.native_blocks[0].projections[0].expression=forbidden;
    rejects([&]{build_catalyst_query(connection,query);},"LATERAL reference escapes its legal left prefix");
    // Set branches have their own parent IDs; both retain the same legal
    // grandparent, while allocating independent local plan identities.
    leaf.parent=3;leaf.projections={{"key",outer}};
    NativeQueryBlock united;united.kind=NativeQueryKind::UnionAll;united.left=1;united.right=2;
    united.parent=4;united.output_schema=leaf.output_schema;
    root.subqueries={{NativeQuerySubqueryKind::Scalar,3,{}}};
    query.native_blocks={leaf,leaf,united,root};query.native_root=4;
    project=planning_cast<const c::Project>(build_catalyst_query(connection,query));
    scalar=planning_cast<const c::ScalarSubquery>(planning_cast<const c::Alias>(project->project_list()[0])->child());
    check(scalar && !scalar->outer_attrs().empty(),"set branches retain legal lexical ancestors");
}
// DuckDB integer_literal_binding.test and ConstantExpression::FromValue.
// Compare both operand domains before optimization and the restored value.
void pg_decimal_avg_binding(d::Connection &owner) {
    using T = LogicalTypeId;
    d::Connection connection(*owner.context->db);
    auto query = test::scan_query_fixture("avg_inputs", TableDefinition({}, {{1, "v", {T::Decimal, 9, 2}, true}}));
    query.dialect = NativeQueryDialect::Postgres174V1;
    configure_native_query_dialect(connection, query);
    auto &block = query.native_blocks[0];
    block.aggregation = true;
    const auto value = test::query_column(query, 1, "v");
    test::query_outputs(query, {{"v", cast_expression(test::aggregate_reference(pg_numeric_family, 1), {T::Double})}});
    for (bool distinct : {false, true}) {
        SCOPED_TRACE(distinct);
        block.aggregates = {{"avg", pg_numeric_family, {value}, distinct, {}}};
        const auto plan = build_catalyst_query(connection, decode_native_query(encode_native_query(query)));
        ASSERT_TRUE(plan->resolved());
        execution::PlanningBorrow<const c::Divide> division;
        bool retained_avg = false;
        plan->foreach([&](const c::LogicalPlan::Ptr &node) {
            for (const auto &root : node->expressions()) root->foreach([&](const c::Expression::Ptr &expression) {
                if (const auto found = planning_cast<const c::Divide>(expression)) division = found;
                if (const auto agg = planning_cast<const c::NativeAggregateFunction>(expression))
                    retained_avg |= agg->definition()->name() == "avg";
            });
        });
        EXPECT_EQ(retained_avg, distinct);
        ASSERT_EQ(bool(division), !distinct);
        if (distinct) continue;
        ASSERT_TRUE(division->binding_matches_input());
        const auto sum = planning_cast<const c::Cast>(division->left());
        const auto count = planning_cast<const c::Cast>(division->right());
        ASSERT_TRUE(sum && count && sum->binding_matches_input() && count->binding_matches_input());
        EXPECT_EQ(sum->child()->data_type(), d::LogicalType::DECIMAL(38, 2));
        EXPECT_EQ(count->child()->data_type(), d::LogicalType::BIGINT);
        EXPECT_EQ(sum->data_type(), d::LogicalType::DOUBLE);
        EXPECT_EQ(count->data_type(), d::LogicalType::DOUBLE);
        EXPECT_EQ(restore_native_binary_arithmetic(connection, *division)->GetReturnType(), d::LogicalType::DOUBLE);
    }
}

void pg_arithmetic_binding(d::Connection &owner) {
    using E = ExpressionKind;
    using T = LogicalTypeId;
    NativeQuery query;
    query.native_root = 1;
    query.relational = LogicalPlan{};
    query.dialect = NativeQueryDialect::Postgres174V1;
    query.native_blocks.emplace_back();
    d::Connection connection(*owner.context->db), recovered(*owner.context->db);
    configure_native_query_dialect(connection, query);
    freeze_native_binding_environment(connection);
    adopt_native_binding_environment(recovered, capture_native_binding_environment(connection));
    const auto build = [&](const BoundExpression &call) {
        test::query_outputs(query, {{"result", std::make_shared<const BoundExpression>(call)}});
        const auto plan = build_catalyst_query(connection, decode_native_query(encode_native_query(query)));
        const auto project = planning_cast<const c::Project>(plan);
        return planning_cast<const c::Alias>(project->project_list()[0])->child();
    };
    const auto small = cast_expression(integer_expression(5), {T::SmallInt});
    const auto wide = integer_expression(7);
    const auto narrow = integer_control(7);
    CatalystExpressionCompiler compiler(recovered, c::AttributeSeq({}));
    for (const auto kind : {E::Add, E::Subtract, E::Multiply, E::Scalar}) {
        const std::string op = kind == E::Add ? "+" : kind == E::Subtract ? "-" : kind == E::Multiply ? "*" : "%";
        for (const bool reversed : {false, true}) {
            for (const bool typed : {false, true}) {
                const std::string literal = typed ? "7::BIGINT" : "7";
                const auto sql = "SELECT " + (reversed ? "5::SMALLINT" + op + literal : literal + op + "5::SMALLINT");
                SCOPED_TRACE(sql);
                const auto oracle = unoptimized_query_plan(connection, sql);
                const auto &root = *oracle->Cast<d::LogicalProjection>().expressions.at(0);
                const auto &arguments = root.Cast<d::BoundFunctionExpression>().GetChildren();
                BoundExpression call{kind, {typed ? T::BigInt : T::SmallInt}, true};
                if (kind == E::Scalar) call.name = "mod";
                call.children = {typed ? wide : narrow, small};
                if (reversed) std::swap(call.children[0], call.children[1]);
                const auto result = planning_cast<const c::BinaryArithmetic>(build(call));
                ASSERT_TRUE(result && result->binding_matches_input());
                EXPECT_EQ(result->data_type(), root.GetReturnType());
                EXPECT_EQ(result->left()->data_type(), arguments.at(0)->GetReturnType());
                EXPECT_EQ(result->right()->data_type(), arguments.at(1)->GetReturnType());
                const auto expected = connection.Query(sql);
                ASSERT_FALSE(expected->HasError());
                EXPECT_EQ(compiler.evaluate_constant(result), expected->Fetch()->GetValue(0, 0));
                if (!typed) {
                    const auto operand = reversed ? result->right() : result->left();
                    const auto frozen = planning_cast<const c::Literal>(operand);
                    ASSERT_TRUE(frozen && frozen->value() == d::Value::SMALLINT(7));
                    const auto changed = planning_node<c::Literal>(d::Value::SMALLINT(8));
                    auto children = c::Expression::Children{result->left(), result->right()};
                    children[reversed ? 1 : 0] = changed;
                    const auto stale = planning_cast<const c::BinaryArithmetic>(result->with_new_children(children));
                    EXPECT_FALSE(stale->binding_matches_input());
                }
                call.type = {typed ? T::SmallInt : T::BigInt};
                rejects([&] { (void)build(call); }, "scalar type disagrees with PG descriptor");
            }
        }
    }
    BoundExpression add{E::Add, {T::BigInt}, true};
    add.children = {cast_expression(narrow, {T::BigInt}), small};
    const auto explicit_cast = planning_cast<const c::Add>(build(add));
    ASSERT_TRUE(explicit_cast && planning_cast<const c::Cast>(explicit_cast->left()));
    EXPECT_EQ(compiler.evaluate_constant(explicit_cast), d::Value::BIGINT(12));

    // A typed BIGINT cannot borrow an integer literal's narrowing privilege.
    // Reject it before evaluating either the function or its argument.
    BoundExpression chr{E::Scalar, {T::Varchar}, true};
    chr.name = "chr";
    chr.children = {wide};
    rejects([&] { (void)build(chr); }, "cannot bind INTEGER");
    chr.children = {cast_expression(wide, {T::Integer})};
    EXPECT_EQ(compiler.evaluate_constant(build(chr)), d::Value(std::string(1, char(7))));
    chr.children = {small};
    const auto character = planning_cast<const c::Chr>(build(chr));
    ASSERT_TRUE(character && planning_cast<const c::Cast>(character->child()));
    EXPECT_EQ(character->child()->data_type(), d::LogicalType::INTEGER);

    BoundExpression trunc{E::Scalar, {T::BigInt}, true};
    trunc.name = "trunc";
    trunc.children = {wide, wide};
    rejects([&] { (void)build(trunc); }, "no native implicit INTEGER binding");
    trunc.children = {wide, narrow};
    EXPECT_EQ(compiler.evaluate_constant(build(trunc)), d::Value::BIGINT(7));
}

void pg_conditional_binding(d::Connection &owner) {
    d::Connection connection(*owner.context->db);
    NativeQuery query;
    query.native_root = 1;
    query.relational = LogicalPlan{};
    query.dialect = NativeQueryDialect::Postgres174V1;
    query.native_blocks.emplace_back();
    configure_native_query_dialect(connection, query);
    using E = ExpressionKind;
    using T = LogicalTypeId;
    const auto truth = std::make_shared<const BoundExpression>(BoundExpression{
        E::BooleanLiteral, {T::Boolean}, false, 0, 0, {}, {}, 1});
    const auto small = cast_expression(integer_expression(9), {T::SmallInt});
    const auto text = std::make_shared<const BoundExpression>(BoundExpression{
        E::TextLiteral, {T::Varchar}, false, 0, 0, {}, "bad"});
    const auto invalid = cast_expression(text, {T::SmallInt});
    for (const std::string name : {"case", "coalesce", "least", "greatest"}) {
        SCOPED_TRACE(name);
        const bool branch = name == "case";
        const auto build = [&](Expression left, Expression right) {
            BoundExpression call{branch ? E::Case : name == "coalesce" ? E::Coalesce : E::Scalar, {T::BigInt}, true};
            if (call.kind == E::Scalar) call.name = name;
            if (branch) call.children.push_back(truth);
            call.children.push_back(left);
            call.children.push_back(right);
            test::query_outputs(query, {{"v", std::make_shared<const BoundExpression>(std::move(call))}});
            const auto plan = build_catalyst_query(connection, decode_native_query(encode_native_query(query)));
            const auto project = planning_cast<const c::Project>(plan);
            return planning_cast<const c::Alias>(project->project_list()[0])->child();
        };
        // The small value still carries its declared BIGINT type in the parsed projection.
        const auto result = build(integer_expression(7), small);
        auto reference = connection.Query(branch ? "SELECT CASE WHEN true THEN 7::BIGINT ELSE 9::SMALLINT END"
                                                : "SELECT " + name + "(7::BIGINT, 9::SMALLINT)");
        check(!reference->HasError(), "PG conditional DuckDB oracle");
        const auto expected = reference->Fetch()->GetValue(0, 0);
        const auto evaluate = [&](const c::Expression::Ptr &expr) {
            return CatalystExpressionCompiler(connection, c::AttributeSeq({})).evaluate_constant(expr);
        };
        const auto actual = evaluate(result);
        check(actual.type() == expected.type() && actual == expected, "PG conditional type and value");
        const auto cast = planning_cast<const c::Cast>(result->children().back());
        check(cast && cast->binding_matches_input() && cast->data_type() == expected.type() &&
              cast->child()->data_type() == d::LogicalType::SMALLINT, "implicit cast retains the declared child");
        if (branch || name == "coalesce")
            check(evaluate(build(integer_expression(7), invalid)) == d::Value::BIGINT(7), "unchosen cast stays lazy");

        // An explicit VARCHAR cast loses the string literal privilege. The
        // failed binder must not affect the next use of this connection.
        const auto varchar = std::make_shared<const BoundExpression>(BoundExpression{
            E::Cast, {T::Varchar}, false, 0, 0, {}, {}, 0, {text}});
        rejects([&] { build(varchar, integer_expression(7)); }, "explicit cast is required");
        check(evaluate(build(small, integer_expression(7))).type() == expected.type(),
              "conditional binding recovers and accepts reversed operands");
    }
}

void pg_computation_result_types(d::Connection &owner) {
    d::Connection connection(*owner.context->db);
    NativeQuery query;
    query.native_root = 1;
    query.relational = LogicalPlan{};
    query.dialect = NativeQueryDialect::Postgres174V1;
    configure_native_query_dialect(connection, query);
    auto &block = query.native_blocks.emplace_back();
    const LogicalType target{LogicalTypeId::Decimal, 38, 0};
    // PG exports an explicit CAST even if the two PG declarations agree.
    // The inner computation can still have a different native type.
    const auto explicit_cast = [](const BoundExpression &call, LogicalType type) {
        return std::make_shared<const BoundExpression>(BoundExpression{
            ExpressionKind::Cast, type, true, 0, 0, {}, {}, 0, {std::make_shared<const BoundExpression>(call)}});
    };
    const auto build = [&](const BoundExpression &call) {
        test::query_outputs(query, {{"v", explicit_cast(call, target)}});
        return build_catalyst_query(connection, decode_native_query(encode_native_query(query)));
    };
    BoundExpression negated{ExpressionKind::Subtract, pg_numeric_family, true};
    negated.children = {decimal_expression("12.345")};
    auto plan = planning_cast<const c::Project>(build(negated));
    const auto output = planning_cast<const c::Alias>(plan->project_list()[0]);
    const auto cast = planning_cast<const c::Cast>(output->child());
    check(cast && cast->child()->data_type() == d::LogicalType::DECIMAL(5,3) &&
        cast->data_type() == d::LogicalType::DECIMAL(38,0), "PG negation must not round before CAST");
    negated.type = target;
    rejects([&]{ build(negated); }, "scalar type disagrees with PG descriptor");
    negated.type = pg_numeric_family;
    negated.children = {integer_expression(2)};
    rejects([&]{ build(negated); }, "expected a bound NUMERIC computation");

    const auto wide = planning_node<c::Literal>(d::Value::BIGINT(7));
    const auto alias = planning_node<c::Alias>(wide, "typed_count");
    check(!can_implicitly_cast_native_operand(connection, wide, d::LogicalType::INTEGER) &&
        !can_implicitly_cast_native_operand(connection, alias, d::LogicalType::INTEGER),
        "aliasing a typed BIGINT must not grant literal narrowing");
    const auto narrow = planning_node<c::Literal>(d::Value::SMALLINT(7));
    check(can_implicitly_cast_native_operand(connection, narrow, d::LogicalType::BIGINT),
        "native widening remains available");

    const auto string_value = [](const std::string &value) {
        return std::make_shared<const BoundExpression>(BoundExpression{
            ExpressionKind::TextLiteral, {LogicalTypeId::Varchar}, false, 0, 0, {}, value});
    };
    BoundExpression extract{ExpressionKind::Scalar, pg_numeric_family, true};
    extract.name = "date_extract";
    extract.children = {string_value("year"), cast_expression(string_value("2024-02-03"), {LogicalTypeId::Date})};
    // Generator arguments bypass PG's observation pass. A DATE field
    // keeps its bound type directly below the explicit integer CAST.
    auto series = test::row_project_set_query_fixture(NativeQueryProjectSetPhase::AfterWindow, {LogicalTypeId::Integer});
    series.dialect = query.dialect;
    auto &series_block = series.native_blocks[0];
    series_block.inputs[0].schema[0].type = {LogicalTypeId::Date};
    series.relational->relations[0].definition.schema = series_block.inputs[0].schema;
    auto day = extract;
    day.children = {string_value("day"), test::query_column(series, 1, "k")};
    series_block.project_set->generator.end = cast_expression(
        std::make_shared<const BoundExpression>(day), {LogicalTypeId::Integer});
    const auto generated = build_readable_query(connection, decode_native_query(encode_native_query(series)));
    execution::PlanningBorrow<const c::Generate> generate;
    generated->foreach([&](const c::LogicalPlan::Ptr &node) {
        if (auto current = planning_cast<const c::Generate>(node)) generate = current;
    });
    check(generated->resolved() && generate, "DATE EXTRACT without observation binds inside a series control");
    const auto end = generate->generator()->children()[1];
    const auto widened = planning_cast<const c::Cast>(end);
    check(widened && widened->data_type() == d::LogicalType::BIGINT, "series provider accepts BIGINT");
    const auto control = planning_cast<const c::Cast>(widened->child());
    check(control && control->data_type() == d::LogicalType::INTEGER &&
        planning_cast<const c::Extract>(control->child()) && control->child()->data_type() == d::LogicalType::BIGINT,
        "series DATE field binds BIGINT directly below the INTEGER control without a DECIMAL cast");
    BoundExpression magnitude{ExpressionKind::Scalar, pg_numeric_family, true};
    magnitude.name = "abs";
    magnitude.children = {std::make_shared<const BoundExpression>(day)};
    BoundExpression increment{ExpressionKind::Add, pg_numeric_family, true};
    increment.children = {std::make_shared<const BoundExpression>(magnitude), integer_control(1)};
    series_block.project_set->generator.end = explicit_cast(increment, {LogicalTypeId::Integer});
    const auto nested = build_readable_query(connection, decode_native_query(encode_native_query(series)));
    check(nested->exists([](const c::LogicalPlan::Ptr &node) {
        const auto generator = planning_cast<const c::Generate>(node);
        if (!generator) return false;
        const auto argument = generator->generator()->children()[1];
        return argument->exists([](const c::Expression::Ptr &part) {
            return planning_cast<const c::Add>(part) && part->data_type() == d::LogicalType::BIGINT;
        }) && !argument->exists([](const c::Expression::Ptr &part) {
            return part->data_type().id() == d::LogicalTypeId::DECIMAL;
        });
    }), "unobserved DATE, ABS and addition keep their native integer results");
    // Reuse the same descriptor as a sibling projection in this block.
    // The generator's exception for an unobserved result must have ended.
    series_block.projections.push_back({"ordinary", series_block.project_set->generator.end});
    series_block.output_schema.push_back({2, "ordinary", {LogicalTypeId::Integer}, true});
    rejects([&] {
        (void)build_readable_query(connection, decode_native_query(encode_native_query(series)));
    }, "native prepared result type");
    rejects([&] { (void)build(extract); }, "native prepared result type");
    extract.type = target;
    rejects([&] { (void)build(extract); }, "scalar type disagrees with PG descriptor");
    extract.type = {LogicalTypeId::BigInt};
    plan = planning_cast<const c::Project>(build(extract));
    const auto year = planning_cast<const c::Cast>(planning_cast<const c::Alias>(plan->project_list()[0])->child());
    check(year && year->child()->data_type() == d::LogicalType::BIGINT, "DATE year stays BIGINT below explicit CAST");
    extract.type = pg_numeric_family;
    extract.children = {string_value("epoch"), cast_expression(string_value("00:00:00.125"), {LogicalTypeId::Time})};
    rejects([&] { (void)build(extract); }, "native prepared result type");
    extract.type = {LogicalTypeId::Double};
    plan = planning_cast<const c::Project>(build(extract));
    const auto epoch = planning_cast<const c::Cast>(planning_cast<const c::Alias>(plan->project_list()[0])->child());
    check(epoch && epoch->child()->data_type() == d::LogicalType::DOUBLE, "TIME epoch keeps its fractional result type");

    // Each operation has its own native binder. A pending descriptor
    // preserves the actual width, and a concrete conflicting one fails.
    for (const std::string name : {"floor", "ceil", "ceiling", "trunc"}) {
        SCOPED_TRACE(name);
        BoundExpression call{ExpressionKind::Scalar, pg_numeric_family, true};
        call.name = name;
        call.children = {cast_expression(decimal_expression("12.345"), {LogicalTypeId::Decimal, 9, 3})};
        auto reference = connection.Query("SELECT " + name + "(12.345::DECIMAL(9,3))");
        check(!reference->HasError(), "native decimal unary reference");
        const auto projection = planning_cast<const c::Project>(build(call));
        const auto conversion = planning_cast<const c::Cast>(
            planning_cast<const c::Alias>(projection->project_list()[0])->child());
        check(conversion && conversion->data_type() == d::LogicalType::DECIMAL(38, 0) &&
            conversion->child()->data_type() == reference->GetTypes().at(0) &&
            conversion->child()->data_type() != conversion->data_type(),
            "declared outer CAST must preserve the bound unary result");
        call.type = target;
        rejects([&] { (void)build(call); }, "scalar type disagrees with PG descriptor");
    }
    BoundExpression sign{ExpressionKind::Scalar, {LogicalTypeId::SmallInt}, true};
    sign.name = "sign";
    sign.children = {integer_expression(-7)};
    rejects([&] { (void)build(sign); }, "scalar type disagrees with PG descriptor");
    const auto published = explicit_cast(sign, sign.type);
    test::query_outputs(query, {{"v", published}});
    const auto sign_plan = planning_cast<const c::Project>(
        build_catalyst_query(connection, decode_native_query(encode_native_query(query))));
    const auto sign_cast = planning_cast<const c::Cast>(
        planning_cast<const c::Alias>(sign_plan->project_list()[0])->child());
    check(sign_cast && sign_cast->data_type() == d::LogicalType::SMALLINT &&
        sign_cast->child()->data_type() == d::LogicalType::TINYINT, "SIGN has an immediate SMALLINT boundary");

    // ABS was absent from the old function-name exceptions for wide SUM.
    block.aggregation = true;
    block.aggregates = {{"sum", pg_numeric_family, {integer_expression(-7)}, false, {}}};
    const auto sum_slot = test::aggregate_reference(pg_numeric_family, 1);
    test::query_outputs(query, {{"v", sum_slot}});
    block.output_schema[0].type = target;
    block.order = {{sum_slot, false, false}};
    const auto ordered = planning_cast<const c::Project>(
        build_catalyst_query(connection, decode_native_query(encode_native_query(query))));
    check(ordered && ordered->resolved(), "wide result has a final projection");
    const auto sort = planning_cast<const c::Sort>(ordered->child());
    const auto exported = planning_cast<const c::Cast>(
        planning_cast<const c::Alias>(ordered->project_list()[0])->child());
    check(sort && sort->output()[0]->data_type() == d::LogicalType::HUGEINT &&
        exported && exported->native_binding() && exported->data_type() == d::LogicalType::DECIMAL(38, 0) &&
        exported->child()->data_type() == d::LogicalType::HUGEINT,
        "ORDER BY sees the native SUM and the final projection owns the checked cast");
    block.output_schema[0].type = {LogicalTypeId::Decimal, 37, 0};
    rejects([&] { (void)build_catalyst_query(connection, query); }, "expression type disagrees with PG output");
    block.order.clear();
    BoundExpression absolute{ExpressionKind::Scalar, pg_numeric_family, true};
    absolute.name = "abs";
    absolute.children = {test::aggregate_reference(pg_numeric_family, 1)};
    plan = planning_cast<const c::Project>(build(absolute));
    const auto result = planning_cast<const c::Alias>(plan->project_list()[0]);
    const auto boundary = planning_cast<const c::Cast>(result->child());
    check(boundary && boundary->child()->data_type() == d::LogicalType::HUGEINT &&
        boundary->child()->resolved(), "ABS must retain the native integer SUM until the CAST");

    const auto text = string_value("word");
    BoundExpression repeat{ExpressionKind::Scalar, {LogicalTypeId::Varchar}, true};
    repeat.name = "repeat";
    repeat.children = {text, test::aggregate_reference(pg_numeric_family, 1)};
    test::query_outputs(query, {{"v", std::make_shared<const BoundExpression>(repeat)}});
    rejects([&] { (void)build_catalyst_query(connection, query); }, "no compatible physical UDF");
    repeat.children[1] = cast_expression(repeat.children[1], {LogicalTypeId::BigInt});
    test::query_outputs(query, {{"v", std::make_shared<const BoundExpression>(repeat)}});
    check(build_catalyst_query(connection, query)->resolved(), "explicit BIGINT cast authorizes a wide SUM as REPEAT count");

    block.aggregates = {{"max", pg_numeric_family, {text}, false, {}}};
    const auto slot = test::aggregate_reference(pg_numeric_family, 1);
    test::query_outputs(query, {{"v", cast_expression(slot, {LogicalTypeId::Varchar})}});
    rejects([&]{ build_catalyst_query(connection, query); }, "NUMERIC slot has a nonnumeric bound result");

    block.aggregates.clear();
    block.aggregation = false;
    NativeQueryWindow first;
    first.function = "first_value";
    first.type = pg_numeric_family;
    first.arguments = {text};
    block.windows = {first};
    const auto window_slot = std::make_shared<const BoundExpression>(BoundExpression{
        ExpressionKind::Scalar, pg_numeric_family, true, 0, 0, {}, "__lemo_native_window", 1, {}});
    test::query_outputs(query, {{"v", cast_expression(window_slot, {LogicalTypeId::Varchar})}});
    rejects([&]{ build_catalyst_query(connection, query); }, "NUMERIC slot has a nonnumeric bound result");

    block.windows.front().function = "sum";
    block.windows.front().arguments = {integer_expression(1)};
    BoundExpression conditional{ExpressionKind::Case, pg_numeric_family, true};
    auto truth = std::make_shared<const BoundExpression>(BoundExpression{
        ExpressionKind::BooleanLiteral, {LogicalTypeId::Boolean}, false, 0, 0, {}, {}, 1});
    conditional.children = {truth, window_slot, integer_expression(0)};
    check(build(conditional)->resolved(), "window CASE uses the observed numeric family");
    conditional.type = {LogicalTypeId::BigInt};
    rejects([&]{ build(conditional); }, "scalar type disagrees with PG descriptor");

    block.windows.clear();
    block.aggregation = true;
    block.aggregates = {{"max", target, {decimal_expression("1.25")}, false, {}}};
    test::query_outputs(query, {{"v", test::aggregate_reference(target, 1)}});
    rejects([&]{ build_catalyst_query(connection, query); }, "NUMERIC slot disagrees with its declared precision");

    query.dialect = NativeQueryDialect::Unspecified;
    block.aggregates = {{"sum", target, {integer_expression(-7)}, false, {}}};
    absolute.type = target;
    absolute.children = {test::aggregate_reference(target, 1)};
    test::query_outputs(query, {{"v", std::make_shared<const BoundExpression>(absolute)}});
    rejects([&]{ build_catalyst_query(owner, query); }, "scalar type disagrees with PG descriptor");
}

// The unmarked query fixture uses a concrete public NUMERIC descriptor.
// DuckDB sum.cpp BindDecimalSum preserves input scale, integer SUM is HUGEINT.
void duckdb_aggregate_output_types(d::Connection &connection) {
    const auto verify = [&](const std::string &name, LogicalType input_type, LogicalType public_type, d::LogicalType native_type) {
        auto query=test::scan_query_fixture("numeric_aggregate",TableDefinition({},{{1,"v",input_type,true}}));
        auto &block=query.native_blocks[0];block.aggregation=true;
        block.aggregates={{name,{LogicalTypeId::Decimal,38,0},{test::query_column(query,1,"v")},false,{}}};
        const auto slot=test::aggregate_reference({LogicalTypeId::Decimal,38,0},1);
        test::query_outputs(query,{{"total",cast_expression(slot,public_type)}});
        const auto project=planning_cast<const c::Project>(build_catalyst_query(connection,query));
        auto aggregate_input=project->child();
        while (auto inner=planning_cast<const c::Project>(aggregate_input)) aggregate_input=inner->child();
        const auto aggregate=planning_cast<const c::Aggregate>(aggregate_input);
        const auto alias=planning_cast<const c::Alias>(aggregate->aggregate_expressions()[0]);
        const auto expression=planning_cast<const c::AggregateExpression>(alias->child());
        const auto function=planning_cast<const c::NativeAggregateFunction>(expression->aggregate_function());
        check(function && function->data_type()==native_type && aggregate->output()[0]->data_type()==native_type,
            "aggregate state/output retain the DuckDB bound result, before public conversion");
        const auto output=planning_cast<const c::Alias>(project->project_list()[0]);
        check(output && output->data_type()==decode_duckdb_type(public_type) && output->child()->resolved(),
            "PG public aggregate output has an explicit qualified conversion");
        auto forged=query;
        test::query_outputs(forged,{{"forged",test::aggregate_reference({LogicalTypeId::BigInt},1)}});
        rejects([&]{build_catalyst_query(connection,forged);},"aggregate reference scope/signature");
        if (native_type.id()==d::LogicalTypeId::DECIMAL) {
            const auto boundary=planning_cast<const c::Cast>(output->child());
            check(boundary && boundary->child()->data_type()==native_type,
                "Decimal aggregate reaches its final boundary without rounding through the PG placeholder");
            test::query_outputs(query,{{"unqualified",slot}});
            rejects([&]{build_catalyst_query(connection,query);},"output");
        }
    };
    verify("sum",{LogicalTypeId::Decimal,7,2},{LogicalTypeId::Decimal,38,2},d::LogicalType::DECIMAL(38,2));
    for (const auto &name:{"min","max"})
        verify(name,{LogicalTypeId::Decimal,7,2},{LogicalTypeId::Decimal,38,2},d::LogicalType::DECIMAL(7,2));
    verify("sum",{LogicalTypeId::BigInt},{LogicalTypeId::Decimal,38,0},d::LogicalType::HUGEINT);

    const LogicalType numeric{LogicalTypeId::Decimal,38,0};
    auto arithmetic_query=test::scan_query_fixture("numeric_aggregate",TableDefinition({},{{1,"v",{LogicalTypeId::BigInt},true}}));
    auto &block=arithmetic_query.native_blocks[0];
    block.aggregation=true;
    block.aggregates={{"sum",numeric,{test::query_column(arithmetic_query,1,"v")},false,{}}};
    BoundExpression add{ExpressionKind::Add,numeric,true};
    add.children={test::aggregate_reference(numeric,1),integer_expression(1)};
    test::query_outputs(arithmetic_query,{{"total",std::make_shared<const BoundExpression>(add)}});
    const auto public_result=planning_cast<const c::Project>(build_catalyst_query(connection,arithmetic_query));
    const auto native_result=planning_cast<const c::Project>(public_result->child());
    const auto native_add=planning_cast<const c::Add>(planning_cast<const c::Alias>(native_result->project_list()[0])->child());
    check(native_add && native_add->binding_matches_input() && planning_cast<const c::Literal>(native_add->right()) &&
        native_add->right()->data_type()==d::LogicalType::HUGEINT && native_add->data_type()==d::LogicalType::HUGEINT &&
        public_result->output()[0]->data_type()==d::LogicalType::DECIMAL(38,0),
        "integer SUM arithmetic freezes its widened literal and keeps native HUGEINT until the public result");
    add.type={LogicalTypeId::Decimal,37,0};
    test::query_outputs(arithmetic_query,{{"total",std::make_shared<const BoundExpression>(add)}});
    rejects([&]{build_catalyst_query(connection,arithmetic_query);},"scalar type disagrees with PG descriptor");

}
void pg_comparison_binding(d::Connection &owner) {
    d::Connection connection(*owner.context->db);
    NativeQuery query;
    query.native_root = 1;
    query.relational = LogicalPlan{};
    query.dialect = NativeQueryDialect::Postgres174V1;
    query.native_blocks.emplace_back();
    configure_native_query_dialect(connection, query);
    using E = ExpressionKind;
    using T = LogicalTypeId;
    const auto build = [&](const std::string &op, Expression lhs, Expression rhs) {
        const bool scalar = op == "null_if" || op == "distinct_from";
        BoundExpression call{scalar ? E::Scalar : E::Compare, {T::Boolean}, op != "distinct_from"};
        if (op == "null_if") call.type = lhs->type;
        call.name = op;
        call.children = {lhs, rhs};
        test::query_outputs(query, {{"v", std::make_shared<const BoundExpression>(std::move(call))}});
        const auto plan = build_catalyst_query(connection, decode_native_query(encode_native_query(query)));
        return planning_cast<const c::Alias>(planning_cast<const c::Project>(plan)->project_list()[0])->child();
    };
    const auto verify = [&](const std::string &op, Expression lhs, Expression rhs, const std::string &sql) {
        SCOPED_TRACE(sql);
        const auto plan = unoptimized_query_plan(connection, sql);
        const auto &root = *plan->Cast<d::LogicalProjection>().expressions.at(0);
        const auto &condition = op == "null_if" ? *root.Cast<d::BoundCaseExpression>().CaseChecks().at(0).when_expr : root;
        ASSERT_TRUE(d::BoundComparisonExpression::IsComparison(condition));
        const auto &comparison = condition.Cast<d::BoundFunctionExpression>();
        const auto result = build(op, lhs, rhs);
        size_t count = 0;
        result->foreach([&](const c::Expression::Ptr &node) {
            const auto predicate = planning_cast<const c::BinaryComparison>(node);
            if (!predicate) return;
            ++count;
            EXPECT_TRUE(predicate->binding_matches_input());
            EXPECT_EQ(predicate->left()->data_type().ToString(),
                      d::BoundComparisonExpression::Left(comparison).GetReturnType().ToString());
            EXPECT_EQ(predicate->right()->data_type().ToString(),
                      d::BoundComparisonExpression::Right(comparison).GetReturnType().ToString());
        });
        EXPECT_EQ(count, 1u);
        const auto actual = CatalystExpressionCompiler(connection, c::AttributeSeq({})).evaluate_constant(result);
        auto reference = connection.Query(sql);
        ASSERT_FALSE(reference->HasError());
        const auto expected = reference->Fetch()->GetValue(0, 0);
        EXPECT_TRUE(actual.type() == expected.type());
        EXPECT_EQ(actual.IsNull(), expected.IsNull());
        if (!expected.IsNull()) EXPECT_TRUE(actual == expected);
    };
    const auto small = cast_expression(integer_expression(8), {T::SmallInt});
    for (const std::string op : {"=", "<>", "<", "<=", ">", ">="})
        verify(op, integer_control(7), small, "SELECT 7 " + op + " 8::SMALLINT");
    verify("distinct_from", small, integer_control(8), "SELECT 8::SMALLINT IS DISTINCT FROM 8");
    verify("null_if", integer_control(7), small, "SELECT nullif(7, 8::SMALLINT)");
    verify("null_if", integer_control(8), small, "SELECT nullif(8, 8::SMALLINT)");
    verify("<", integer_control(40000), small, "SELECT 40000 < 8::SMALLINT");
    verify("<", cast_expression(integer_expression(7), {T::Integer}), small, "SELECT 7::INTEGER < 8::SMALLINT");
    BoundExpression sum{E::Add, {T::Integer}, false};
    sum.children = {integer_control(3), integer_control(4)};
    verify("<", std::make_shared<const BoundExpression>(sum), small, "SELECT (3+4) < 8::SMALLINT");
    verify("distinct_from", null_expression({T::SmallInt}), integer_control(8),
           "SELECT NULL::SMALLINT IS DISTINCT FROM 8");
    ASSERT_TRUE(connection.Query("SELECT 2::VARCHAR < 8::SMALLINT")->HasError());
    rejects([&] { build("<", cast_expression(integer_control(2), {T::Varchar}), small); }, "explicit cast");
    const auto text = std::make_shared<const BoundExpression>(BoundExpression{
        E::TextLiteral, {T::Varchar}, false, 0, 0, {}, "2"});
    verify("<", text, small, "SELECT '2' < 8::SMALLINT");
}

// Preserve heterogeneous operands exactly as the PG producer does. The older
// comparison_expression fixture already inserts casts and cannot expose this
// adapter boundary regression.
void duckdb_comparison_coercion(d::Connection &connection) {
    const auto raw = [](std::string op,Expression left,Expression right,bool distinct=false) -> Expression {
        auto value=std::make_shared<BoundExpression>();
        value->kind=distinct?ExpressionKind::Scalar:ExpressionKind::Compare;
        value->name=distinct?"distinct_from":std::move(op);
        value->type={LogicalTypeId::Boolean};value->nullable=!distinct;
        value->children={std::move(left),std::move(right)};
        return value;
    };
    const auto build = [&](Expression expression) {
        TableDefinition table({"must_not_be_opened.parquet"},LogicalSchema{{1,"k",{LogicalTypeId::BigInt},true}});
        auto query=test::scan_query_fixture("unused",table);
        query.relational->relations.clear();auto &block=query.native_blocks[0];
        block.inputs.clear();block.joins.clear();block.join_root=0;
        test::query_outputs(query,{{"result",std::move(expression)}});
        const auto project=planning_cast<const c::Project>(build_catalyst_query(connection,query));
        return planning_cast<const c::Alias>(project->project_list()[0])->child();
    };
    const auto verify = [&](Expression left,Expression right,const std::string &op,const std::string &sql,bool distinct=false) {
        auto expression=build(raw(op,std::move(left),std::move(right),distinct));
        expression->foreach([&](const c::Expression::Ptr &node) {
            if(auto comparison=planning_cast<const c::BinaryComparison>(node))
                check(comparison->left()->data_type().EqualsIncludingCollation(comparison->right()->data_type()) &&
                    comparison->binding_matches_input(),"DuckDB comparison domain must be explicit and qualified in the LP");
        });
        auto expected=connection.Query("SELECT "+sql);
        check(!expected->HasError(),"independent DuckDB comparison reference must bind");
        auto actual=CatalystExpressionCompiler(connection,c::AttributeSeq({})).evaluate_constant(expression);
        const auto chunk=expected->Fetch();
        check(chunk && chunk->size()==1,"DuckDB comparison oracle returns one row");
        const auto value=chunk->GetValue(0,0);
        check(actual.type()==value.type() && actual.IsNull()==value.IsNull() &&
            (actual.IsNull() || actual.GetValue<bool>()==value.GetValue<bool>()),
            "adapter comparison must agree with actual DuckDB SQL including NULL");
    };
    const auto text_value = [](const std::string &value) -> Expression {
        auto node=std::make_shared<BoundExpression>();node->kind=ExpressionKind::TextLiteral;
        node->type={LogicalTypeId::Varchar};node->name=value;node->nullable=false;return node;
    };
    verify(cast_expression(text_value("7.25"),{LogicalTypeId::Decimal,12,2}),
        cast_expression(text_value("7.2501"),{LogicalTypeId::Decimal,14,4}),"<",
        "'7.25'::DECIMAL(12,2) < '7.2501'::DECIMAL(14,4)");
    verify(cast_expression(text_value("2020-01-01"),{LogicalTypeId::Date}),
        cast_expression(text_value("2020-01-01 12:00:00"),{LogicalTypeId::Timestamp}),"<",
        "'2020-01-01'::DATE < '2020-01-01 12:00:00'::TIMESTAMP");
    verify(cast_expression(integer_expression(7),{LogicalTypeId::Integer}),integer_expression(7),"=","7::INTEGER = 7::BIGINT");
    verify(integer_expression(-7),cast_expression(integer_expression(8),{LogicalTypeId::Integer}),"<","(-7)::BIGINT < 8::INTEGER");
    verify(cast_expression(integer_expression(7),{LogicalTypeId::UBigInt}),integer_expression(-1),">","7::UBIGINT > (-1)::BIGINT");
    verify(null_expression({LogicalTypeId::Decimal,12,2}),null_expression({LogicalTypeId::Decimal,14,4}),"=",
        "NULL::DECIMAL(12,2) = NULL::DECIMAL(14,4)");
    verify(null_expression({LogicalTypeId::Date}),null_expression({LogicalTypeId::Timestamp}),"<=",
        "NULL::DATE <= NULL::TIMESTAMP");
    verify(null_expression({LogicalTypeId::Float}),null_expression({LogicalTypeId::Double}),"",
        "NULL::FLOAT IS DISTINCT FROM NULL::DOUBLE",true);
    auto text=std::make_shared<BoundExpression>();text->kind=ExpressionKind::TextLiteral;
    text->type={LogicalTypeId::Varchar};text->name="2";text->nullable=false;
    verify(text,integer_expression(2),"=","'2'::VARCHAR = 2::BIGINT");
    auto refusal=connection.Query("SELECT NULL::DATE < 2::BIGINT");
    check(refusal->HasError(),"reference unsupported ordering must remain unsupported");
    rejects([&]{build(raw("<",null_expression({LogicalTypeId::Date}),integer_expression(2)));},"Cannot");
    // A failed native bind must leave the query-local construction usable.
    verify(integer_expression(1),cast_expression(integer_expression(2),{LogicalTypeId::Integer}),"<>","1::BIGINT <> 2::INTEGER");
}
// Spark 4.0.1 SetOperation/Union/Intersect/Except retain the relational
// contract. DuckDB 2.0.0 bind_setop_node.cpp owns each native common type.
// Compare with real SQL binding, including ordinary non-return-bridge columns.
void duckdb_set_common_types(d::Connection &connection) {
    const auto query_for = [&](Expression left, Expression right, NativeQueryKind kind,
            const LogicalType &declared) {
        auto query=test::scan_query_fixture("unused_set_source",
            TableDefinition({},{{1,"v",{LogicalTypeId::BigInt},true}}));
        query.relational->relations.clear();

        const auto branch = [](Expression value) {
            NativeQueryBlock block;
            block.parent=3;
            block.projections={{"v",value}};
            block.output_schema={{1,"v",value->type,value->nullable}};
            return block;
        };
        NativeQueryBlock set;
        set.kind=kind;set.left=1;set.right=2;
        set.output_schema={{1,"v",declared,true}};
        query.native_blocks={branch(left),branch(right),set};query.native_root=3;
        return query;
    };
    struct Operand { Expression expression; std::string sql; };
    const std::vector<std::pair<Operand,Operand>> operands{
        {{cast_expression(integer_expression(7),{LogicalTypeId::Integer}),"7::INTEGER"},
            {integer_expression(8),"8::BIGINT"}},
        {{cast_expression(integer_expression(7),{LogicalTypeId::Decimal,12,2}),"7::DECIMAL(12,2)"},
            {cast_expression(integer_expression(8),{LogicalTypeId::Decimal,14,4}),"8::DECIMAL(14,4)"}},
        {{null_expression({LogicalTypeId::Date}),"NULL::DATE"},
            {null_expression({LogicalTypeId::Timestamp}),"NULL::TIMESTAMP"}},
        {{cast_expression(integer_expression(7),{LogicalTypeId::Float}),"7::FLOAT"},
            {cast_expression(integer_expression(8),{LogicalTypeId::Double}),"8::DOUBLE"}},
        {{null_expression({LogicalTypeId::BigInt}),"NULL::BIGINT"},
            {null_expression({LogicalTypeId::Integer}),"NULL::INTEGER"}}
    };
    const std::vector<std::pair<NativeQueryKind,std::string>> operations{
        {NativeQueryKind::UnionAll,"UNION ALL"},
        {NativeQueryKind::UnionDistinct,"UNION"},
        {NativeQueryKind::IntersectDistinct,"INTERSECT"},
        {NativeQueryKind::IntersectAll,"INTERSECT ALL"},
        {NativeQueryKind::ExceptDistinct,"EXCEPT"},
        {NativeQueryKind::ExceptAll,"EXCEPT ALL"}
    };
    for(const auto &operation:operations)for(const auto &pair:operands) {
        auto reference=connection.Query("SELECT "+pair.first.sql+" "+operation.second+" SELECT "+pair.second.sql);
        check(!reference->HasError() && reference->GetTypes().size()==1,
            "independent DuckDB set-operation reference must bind");
        const auto expected=reference->GetTypes()[0];
        const auto query=query_for(pair.first.expression,pair.second.expression,operation.first,
            encode_duckdb_type(expected));
        const auto plan=build_catalyst_query(connection,query);
        size_t sets=0;
        plan->foreach([&](const c::LogicalPlan::Ptr &node) {
            const auto united=planning_cast<const c::Union>(node);
            const auto intersected=planning_cast<const c::Intersect>(node);
            const auto excepted=planning_cast<const c::Except>(node);
            if(!united && !intersected && !excepted)return;
            ++sets;
            check(node->resolved() && node->output().size()==1 &&
                node->output()[0]->data_type().EqualsIncludingCollation(expected),
                "standard set node uses DuckDB's actual SQL common type");
            const auto left=node->children()[0]->output(),right=node->children()[1]->output();
            check(left[0]->data_type().EqualsIncludingCollation(expected) &&
                right[0]->data_type().EqualsIncludingCollation(expected) &&
                left[0]->expr_id()!=right[0]->expr_id(),
                "both aligned operands keep the native common type and independent identities");
            if(intersected)check(intersected->is_all()==(operation.first==NativeQueryKind::IntersectAll),
                "INTERSECT common-type preparation preserves ALL");
            if(excepted)check(excepted->is_all()==(operation.first==NativeQueryKind::ExceptAll),
                "EXCEPT common-type preparation preserves ALL");
        });
        check(sets==1,"native common-type preparation keeps exactly one standard set node");
    }
    // A provisional PG result type must not turn distinct BIGINTs into the
    // same DOUBLE before duplicate/equality processing. Keep the inconsistent
    // declaration inside a derived block so its native domain can be inspected.
    for(const auto &operation:operations) {
        auto query=query_for(integer_expression(9007199254740992LL),integer_expression(9007199254740993LL),
            operation.first,{LogicalTypeId::Double});
        rejects([&]{build_catalyst_query(connection,query);},"expression type disagrees with PG output");
        query.native_blocks[2].parent=4;
        NativeQueryBlock outer;
        outer.inputs={{0,3,"s",query.native_blocks[2].output_schema}};
        outer.joins={{1,0,0,NativeJoinKind::Inner,{}}};outer.join_root=1;
        outer.projections={{"constant",integer_expression(1)}};
        outer.output_schema={{1,"constant",{LogicalTypeId::BigInt},false}};
        query.native_blocks.push_back(outer);query.native_root=4;
        const auto plan=build_catalyst_query(connection,query);
        size_t sets=0;
        plan->foreach([&](const c::LogicalPlan::Ptr &node) {
            if(!planning_cast<const c::Union>(node) && !planning_cast<const c::Intersect>(node) &&
                    !planning_cast<const c::Except>(node))return;
            ++sets;
            check(node->output()[0]->data_type()==d::LogicalType::BIGINT,
                "derived set operations must retain native BIGINT equality despite PG DOUBLE metadata");
            for(const auto &child:node->children())check(child->output()[0]->data_type()==d::LogicalType::BIGINT,
                "ordinary branch values must not acquire a PG-selected floating conversion");
        });
        check(sets==1,"public type refusal must leave subsequent derived set binding usable");
    }
}
void union_native_return_bridge(d::Connection &connection) {
    const TableDefinition source({"union-native-must-not-open.parquet"},
        {{1,"grp",{LogicalTypeId::BigInt},true},{2,"key",{LogicalTypeId::BigInt},true},{3,"value",{LogicalTypeId::BigInt},true}});
    for(unsigned profile=0;profile<10;++profile) {
        auto query=test::union_native_bridge_query(source,profile);
        const auto plan=build_readable_query(connection,query);
        const auto expected=profile==6?d::LogicalType::DECIMAL(38,0):d::LogicalType::HUGEINT;
        size_t unions=0,narrowing=0;
        plan->foreach([&](const c::LogicalPlan::Ptr &node) {
            if(const auto united=planning_cast<const c::Union>(node)) {
                ++unions;check(united->output().size()==2 && united->output()[1]->data_type()==expected,
                    "UNION ALL must retain its actual native common return type");
                if(profile==7)check(united->output()[0]->data_type()==d::LogicalType::DOUBLE,
                    "ordinary UNION column must retain the DOUBLE type explicitly bound in both children");
                for(const auto &child:united->children())check(child->output()[1]->data_type()==expected,
                    "UNION ALL branch casts must bind the same actual common type");
            }
            for(const auto &expression:node->expressions())expression->foreach([&](const c::Expression::Ptr &value) {
                const auto cast=planning_cast<const c::Cast>(value);
                if(cast && cast->child()->data_type()==d::LogicalType::HUGEINT && cast->data_type()==d::LogicalType::DECIMAL(38,0)) {
                    ++narrowing;
                    if (!cast->native_binding() || (profile != 6 && node != plan))
                        throw std::runtime_error("public NUMERIC bridge at " + node->node_name() +
                            " below " + plan->node_name() + " in UNION profile " + std::to_string(profile));
                }
            });
        });
        check(unions==(profile==4?2u:1u) && narrowing==(profile==5?2u:1u),
            "native return bridge must preserve nested UNION occurrences and exact export/cast positions");
        const auto &schema=query.native_blocks[query.native_root-1].output_schema;
        for(size_t i=0;i<schema.size();++i)check(plan->output()[i]->data_type().EqualsIncludingCollation(decode_duckdb_type(schema[i].type)),
            "native UNION ALL must retain the original public output contract");
        validate_native_analyzer_read_plan(connection,plan);
        validate_native_optimizer_read_plan(connection,plan,c::OptimizerReadPhase::Before);
    }
    auto invalid=test::union_native_bridge_query(source,10);
    rejects([&]{build_catalyst_query(connection,invalid);},"invalid public return bridge");
    auto distinct = test::union_native_bridge_query(source, 0);
    auto &united = distinct.native_blocks[2];
    united.parent = 4;
    NativeQueryBlock owner;
    owner.distinct = true;
    owner.inputs = {{0, 3, "united", united.output_schema}};
    owner.joins = {{1, 0, 0, NativeJoinKind::Inner, {}}};
    owner.join_root = 1;
    owner.output_schema = united.output_schema;
    for (const auto &field : owner.output_schema)
        owner.projections.push_back({field.name, bind_column(1, "united", owner.output_schema, field.name)});
    distinct.native_blocks.push_back(std::move(owner));
    distinct.native_root = 4;
    const auto plan = build_catalyst_query(connection, distinct);
    rejects([&]{validate_native_analyzer_read_plan(connection,plan);},"DISTINCT requires its qualified direct scalar grouping tuple");
    // A refused bridge must not leave query-local type binding unusable.
    check(build_catalyst_query(connection,test::union_native_bridge_query(source,0))->output()[1]->data_type()==d::LogicalType::DECIMAL(38,0),
        "native UNION return binding must remain query-local after failure");
}
// Only LP construction is exercised here. Backend set/key eligibility is
// deliberately outside the standard set-node and type-alignment contract.
void set_native_return_bridge(d::Connection &connection) {
    const TableDefinition source({"set-native-must-not-open.parquet"},
        {{1,"grp",{LogicalTypeId::BigInt},true},{2,"key",{LogicalTypeId::BigInt},true},{3,"value",{LogicalTypeId::BigInt},true}});
    for(auto kind:{NativeQueryKind::UnionDistinct,NativeQueryKind::IntersectDistinct,NativeQueryKind::ExceptDistinct,
            NativeQueryKind::IntersectAll,NativeQueryKind::ExceptAll}) {
        for(unsigned profile=0;profile<10;++profile) {
            auto query=test::union_native_bridge_query(source,profile);
            if(profile==1 || profile==2) {
                auto &raw=query.native_blocks[profile==1?1:0];
                raw.projections.back().expression=integer_expression(7);raw.output_schema.back().nullable=false;
            }
            for(auto &block:query.native_blocks)if(block.kind==NativeQueryKind::UnionAll)block.kind=kind;
            const auto plan=build_catalyst_query(connection,query);
            const auto expected=profile==6?d::LogicalType::DECIMAL(38,0):d::LogicalType::HUGEINT;
            size_t sets=0,distincts=0,narrowing=0;
            plan->foreach([&](const c::LogicalPlan::Ptr &node) {
                for(const auto &expression:node->expressions())expression->foreach([&](const c::Expression::Ptr &value) {
                    const auto cast=planning_cast<const c::Cast>(value);
                    if(cast && cast->child()->data_type()==d::LogicalType::HUGEINT && cast->data_type()==d::LogicalType::DECIMAL(38,0)) {
                        ++narrowing;
                        if (!cast->native_binding() || (profile != 6 && node != plan))
                            throw std::runtime_error("set export bridge at " + node->node_name() +
                                " below " + plan->node_name() + " in profile " + std::to_string(profile) +
                                ", kind " + std::to_string(unsigned(kind)));
                    }
                });
                bool matched=false;
                if(const auto operation=planning_cast<const c::Intersect>(node)) {
                    check(kind==NativeQueryKind::IntersectDistinct || kind==NativeQueryKind::IntersectAll,"INTERSECT node kind");
                    check(operation->is_all()==(kind==NativeQueryKind::IntersectAll),"INTERSECT retains ALL flag");matched=true;
                } else if(const auto operation=planning_cast<const c::Except>(node)) {
                    check(kind==NativeQueryKind::ExceptDistinct || kind==NativeQueryKind::ExceptAll,"EXCEPT node kind");
                    check(operation->is_all()==(kind==NativeQueryKind::ExceptAll),"EXCEPT retains ALL flag");matched=true;
                } else if(planning_cast<const c::Union>(node)) {
                    check(kind==NativeQueryKind::UnionDistinct,"UNION DISTINCT keeps its standard Union child");matched=true;
                }
                distincts+=bool(planning_cast<const c::Distinct>(node));
                if(!matched)return;
                ++sets;check(node->resolved() && node->output()[1]->data_type()==expected,
                    "set LP retains its actual native common type and resolved identities");
                for(const auto &child:node->children())check(child->output()[1]->data_type()==expected,
                    "both set operands bind the same native common type");
                const auto left=node->children()[0]->output(),right=node->children()[1]->output();
                check(left[1]->expr_id()!=right[1]->expr_id(),"set occurrences have independent field identities");
                const bool nullable=kind==NativeQueryKind::UnionDistinct?(left[1]->nullable() || right[1]->nullable()):
                    ((kind==NativeQueryKind::IntersectDistinct || kind==NativeQueryKind::IntersectAll)?
                        (left[1]->nullable() && right[1]->nullable()):left[1]->nullable());
                check(node->output()[1]->nullable()==nullable,"set node retains standard output NULL contract");
                if(profile==7)check(node->output()[0]->data_type()==d::LogicalType::DOUBLE,
                    "ordinary set columns retain their explicitly bound DOUBLE type");
            });
            const size_t occurrences=profile==4?2:1;
            check(sets==occurrences && distincts==(kind==NativeQueryKind::UnionDistinct?occurrences:0),
                "set kind retains nested occurrences and UNION DISTINCT wrapper");
            check(narrowing==(profile==5?2u:1u),"set native/public casts stay at their required boundaries");
            const auto &schema=query.native_blocks[query.native_root-1].output_schema;
            for(size_t i=0;i<schema.size();++i)check(plan->output()[i]->data_type().EqualsIncludingCollation(decode_duckdb_type(schema[i].type)),
                "set public output contract is preserved after native computation");
        }
        auto invalid=test::union_native_bridge_query(source,10);invalid.native_blocks[2].kind=kind;
        rejects([&]{build_catalyst_query(connection,invalid);},"invalid public return bridge");
    }
}
void union_aggregate_consumers(d::Connection &connection) {
    const TableDefinition source({"union-aggregate-must-not-open.parquet"},
        {{1,"grp",{LogicalTypeId::BigInt},true},{2,"key",{LogicalTypeId::BigInt},true},{3,"value",{LogicalTypeId::BigInt},true}});
    for(unsigned profile=0;profile<11;++profile) {
        const auto query=test::union_aggregate_consumer_query(source,profile);
        const auto plan=build_readable_query(connection,query);
        size_t unions=0,aggregates=0,calls=0,exports=0,having=0;
        plan->foreach([&](const c::LogicalPlan::Ptr &node) {
            if(const auto united=planning_cast<const c::Union>(node)) {
                ++unions;check(united->output()[1]->data_type()==d::LogicalType::HUGEINT,
                    "outer aggregate must consume the actual native UNION payload");
            }
            if(const auto aggregate=planning_cast<const c::Aggregate>(node)) {
                ++aggregates;
                check(aggregate->grouping_expressions().size()==(profile==1 || profile==6?0u:1u),
                    "UNION consumer lost its original global/grouped domain");
                for(const auto &group:aggregate->grouping_expressions())check(group->data_type()==d::LogicalType::BIGINT,
                    "ordinary grouping must not turn the HUGEINT payload into a key");
            }
            if(const auto filter=planning_cast<const c::Filter>(node))
                if(planning_cast<const c::Aggregate>(filter->child())) {
                    ++having;check(filter->condition()->data_type()==d::LogicalType::BOOLEAN,
                        "HAVING must bind against actual aggregate result slots");
                }
            for(const auto &expression:node->expressions())expression->foreach([&](const c::Expression::Ptr &value) {
                if(const auto call=planning_cast<const c::AggregateExpression>(value); call && planning_cast<const c::Aggregate>(node)) {
                    ++calls;
                    for(const auto &argument:call->aggregate_function()->children())
                        check(argument->data_type()==d::LogicalType::HUGEINT,
                            "SUM/MAX/COUNT arguments must retain native UNION types before state binding");
                }
                if(const auto cast=planning_cast<const c::Cast>(value))
                    if(cast->child()->data_type()==d::LogicalType::HUGEINT && cast->data_type()==d::LogicalType::DECIMAL(38,0)) {
                        ++exports;
                        if (node != plan || !cast->native_binding())
                            throw std::runtime_error("aggregate export bridge at " + node->node_name() +
                                " below " + plan->node_name() + " in profile " + std::to_string(profile));
                    }
            });
        });
        check(unions==(profile==3?2u:1u) && aggregates==1 && calls==4 && exports==2 && having==1,
            "UNION Aggregate/HAVING must retain all native calls, occurrences and final bridges");
        const auto &schema=query.native_blocks.back().output_schema;
        for(size_t i=0;i<schema.size();++i)check(plan->output()[i]->data_type()==decode_duckdb_type(schema[i].type),
            "UNION aggregate changed its public result schema");
        validate_native_analyzer_read_plan(connection,plan);
        validate_native_optimizer_read_plan(connection,plan,c::OptimizerReadPhase::Before);
    }
}
void union_window_consumers(d::Connection &connection) {
    const TableDefinition source({"union-window-must-not-open.parquet"},
        {{1,"grp",{LogicalTypeId::BigInt},true},{2,"key",{LogicalTypeId::BigInt},true},{3,"value",{LogicalTypeId::BigInt},true}});
    for(unsigned profile=0;profile<12;++profile) {
        const auto query=test::union_window_consumer_query(source,profile);
        const auto plan=build_readable_query(connection,query);
        size_t unions=0,upper_windows=0,calls=0,exports=0;
        plan->foreach([&](const c::LogicalPlan::Ptr &node) {
            if(const auto united=planning_cast<const c::Union>(node)) {
                ++unions;check(united->output()[1]->data_type()==d::LogicalType::HUGEINT,
                    "upper Window must consume actual native UNION payloads");
            }
            if(const auto window=planning_cast<const c::Window>(node)) {
                bool above_union=false;
                window->child()->foreach([&](const c::LogicalPlan::Ptr &child){above_union|=bool(planning_cast<const c::Union>(child));});
                if(above_union) {
                    ++upper_windows;
                    for(const auto &key:window->partition_spec())check(key->data_type()==d::LogicalType::BIGINT,
                        "UNION Window must retain ordinary scalar partition keys");
                    for(const auto &key:window->order_spec())check(key->child()->data_type()==d::LogicalType::BIGINT,
                        "native payload eligibility must not widen ordering keys");
                    for(const auto &named:window->window_expressions())named->foreach([&](const c::Expression::Ptr &value) {
                        if(const auto aggregate=planning_cast<const c::AggregateExpression>(value)) {
                            ++calls;
                            for(const auto &argument:aggregate->aggregate_function()->children())
                                check(argument->data_type()==d::LogicalType::HUGEINT,
                                    "upper Window aggregate must bind its actual native UNION argument");
                        }
                        if(const auto expression=planning_cast<const c::WindowExpression>(value)) {
                            const auto frame=planning_cast<const c::SpecifiedWindowFrame>(expression->window_spec()->frame_specification());
                            const bool prefix=profile==8 || profile==10 ||
                                (profile==11 && !expression->window_spec()->order_spec().empty());
                            check(frame && frame->frame_type()==(profile==8?c::RangeFrame:c::RowFrame) &&
                                planning_cast<const c::UnboundedPreceding>(frame->lower()) &&
                                (prefix?bool(planning_cast<const c::CurrentRow>(frame->upper())):
                                    bool(planning_cast<const c::UnboundedFollowing>(frame->upper()))),
                                "UNION Window changed its original peer/ROWS frame or boundaries");
                        }
                    });
                }
            }
            for(const auto &expression:node->expressions())expression->foreach([&](const c::Expression::Ptr &value) {
                if(const auto cast=planning_cast<const c::Cast>(value))
                    if(cast->child()->data_type()==d::LogicalType::HUGEINT && cast->data_type()==d::LogicalType::DECIMAL(38,0)) {
                        ++exports;check(node==plan && cast->native_binding(),"public bridge must remain above all UNION Window computations");
                    }
            });
        });
        check(unions==(profile==3?2u:1u) && upper_windows==(profile==11?2u:1u) &&
            calls==(profile==10?0u:profile==11?2u:4u) && exports==(profile>=10?1u:3u),
            "UNION Window lost actual occurrences, bound aggregate calls or final public bridges");
        const auto &schema=query.native_blocks.back().output_schema;
        for(size_t i=0;i<schema.size();++i)check(plan->output()[i]->data_type()==decode_duckdb_type(schema[i].type),
            "UNION Window changed its declared public output");
        validate_native_analyzer_read_plan(connection,plan);
        validate_native_optimizer_read_plan(connection,plan,c::OptimizerReadPhase::Before);
    }
}
void union_join_consumers(d::Connection &connection) {
    const TableDefinition source({"union-join-must-not-open.parquet"},
        {{1,"grp",{LogicalTypeId::BigInt},false},{2,"key",{LogicalTypeId::BigInt},false},{3,"value",{LogicalTypeId::BigInt},true}});
    for(unsigned profile=0;profile<12;++profile)
    for(auto kind:{NativeJoinKind::Inner,NativeJoinKind::Left,NativeJoinKind::Right,NativeJoinKind::Full}) {
        const auto query=test::union_join_consumer_query(source,profile,kind);
        const auto plan=build_readable_query(connection,query);
        size_t unions=0,joins=0,exports=0;
        plan->foreach([&](const c::LogicalPlan::Ptr &node) {
            if(const auto united=planning_cast<const c::Union>(node)) {
                ++unions;check(united->output()[1]->data_type()==d::LogicalType::HUGEINT,
                    "Join must consume the actual UNION payload without the public bridge");
            }
            if(const auto join=planning_cast<const c::Join>(node)) {
                ++joins;check(join->left()->output().size()==3 && join->right()->output().size()==3,
                    "UNION Join must keep the full independent left/right layouts");
                for(const auto &l:join->left()->output())for(const auto &r:join->right()->output())
                    check(l->expr_id()!=r->expr_id(),"repeated UNION recipes must have independent Join input identities");
                const auto &outer=query.native_blocks.back();
                for(size_t side=0;side<2;++side) {
                    const auto attrs=side?join->right()->output():join->left()->output();
                    for(size_t i=0;i<attrs.size();++i) {
                        const auto &field=outer.inputs[side].schema[i];
                        check(attrs[i]->data_type()==(field.name=="w" && !((profile==1 && side==1) || (profile==2 && side==0))?
                            d::LogicalType::HUGEINT:decode_duckdb_type(field.type)),"Join changed its actual per-side native type");
                        const bool extended=kind==NativeJoinKind::Full || (side==0?kind==NativeJoinKind::Right:kind==NativeJoinKind::Left);
                        check(join->output()[side*3+i]->nullable()==(attrs[i]->nullable() || extended),
                            "UNION outer Join must preserve the original NULL extension boundary");
                    }
                }
            }
            for(const auto &expression:node->expressions())expression->foreach([&](const c::Expression::Ptr &value) {
                if(const auto cast=planning_cast<const c::Cast>(value))
                    if(cast->child()->data_type()==d::LogicalType::HUGEINT && cast->data_type()==d::LogicalType::DECIMAL(38,0)) {
                        ++exports;check(node==plan && cast->native_binding(),"public bridge must stay above UNION and Join/ON computation");
                    }
            });
        });
        check(joins==1 && unions==(profile==1 || profile==2?1u:profile==4?3u:2u) && exports==(profile==1 || profile==2?1u:2u),
            "UNION Join lost its independent occurrences or final public bridges");
        const auto &schema=query.native_blocks.back().output_schema;
        for(size_t i=0;i<schema.size();++i)check(plan->output()[i]->data_type()==decode_duckdb_type(schema[i].type) &&
            plan->output()[i]->nullable()==schema[i].nullable,"UNION Join changed its public type/nullability contract");
        validate_native_analyzer_read_plan(connection,plan);
        validate_native_optimizer_read_plan(connection,plan,c::OptimizerReadPhase::Before);
    }
}
void parallel_ordinal_input_lp_ingress(d::Connection &connection) {
    for(bool left:{false,true})for(bool lateral:{false,true}) {
        auto query=test::parallel_ordinal_input_query_fixture(left,lateral);
        const auto &schema=query.native_blocks[0].inputs[1].schema;
        auto ordinal = std::make_shared<BoundExpression>(*bind_column(2, "g", schema, "n"));
        ordinal->nullable = left;
        query.native_blocks[0].filter = comparison_expression(">", ordinal, integer_expression(1));
        const auto plan=admitted_scalar_query(connection,decode_native_query(encode_native_query(query)));
        size_t generators=0,full=0,coalesces=0,windows=0;execution::PlanningBorrow<const c::LateralJoin> join;
        std::function<void(const c::LogicalPlan::Ptr &)> scan;
        scan=[&](const c::LogicalPlan::Ptr &body){body->foreach([&](const c::LogicalPlan::Ptr &node){
            generators+=bool(planning_cast<const c::Generate>(node));windows+=bool(planning_cast<const c::Window>(node));
            if(auto ordinary=planning_cast<const c::Join>(node))full+=bool(planning_cast<const c::FullOuter>(ordinary->join_type()));
            if(auto value=planning_cast<const c::LateralJoin>(node)){join=value;scan(value->right()->plan());}
            for(const auto &expression:node->expressions())expression->foreach([&](const c::Expression::Ptr &value){coalesces+=bool(planning_cast<const c::Coalesce>(value));});
        });};scan(plan);
        check(generators==3 && full==2 && coalesces==2 && windows==0,"combined ordinal is the merged actual position, never a new ranking window");
        check(bool(join)==lateral && (!join || join->right()->outer_attrs().size()==1),"raw input captures only its actual current left prefix");
        check(plan->output().size()==5 && plan->output()[1]->data_type()==d::LogicalType::INTEGER && plan->output().back()->data_type()==d::LogicalType::BIGINT,"raw combined input preserves mixed value types and last ordinal position");
        check(plan->output().back()->nullable(),"combined ordinal retains standard Coalesce conservative NULL metadata");
        const auto filter=planning_cast<const c::Filter>(planning_cast<const c::Project>(plan)->child());
        check(filter && filter->condition()->references().size()==1,"ordinal filter remains outside numbering");
        rejects([&]{validate_native_optimizer_read_plan(connection,with_admitted_scan_fixture(plan),c::OptimizerReadPhase::After);},lateral?"unlowered LateralJoin":"unlowered integer series Generate");
    }
}
void scalar_project_set_lp_ingress(d::Connection &connection) {
    using Phase=NativeQueryProjectSetPhase;
    for(const auto name:{"abs","mod","length","ascii","nested","case","cast","text_cast"})
        for(auto phase:{Phase::BeforeGroup,Phase::BeforeWindow,Phase::AfterWindow,Phase::AfterOrder}){
            const auto query=test::scalar_project_set_query_fixture(name,phase);
            const auto plan=admitted_scalar_query(connection,decode_native_query(encode_native_query(query)));
            execution::PlanningBorrow<const c::Generate> generate;
            plan->foreach([&](const c::LogicalPlan::Ptr &node){if(auto value=planning_cast<const c::Generate>(node))generate=value;});
            check(plan->resolved() && generate && generate->generator()->references().subset_of(generate->child()->output_set()),"scalar generator argument binds only actual phase fields");
            check(generate->generator()->children()[1]->data_type()==d::LogicalType::BIGINT,"ordinary scalar result is converted at the existing provider boundary");
            check(plan->output()[0]->data_type()==decode_duckdb_type(query.native_blocks[0].project_set->generator.type),"scalar controls preserve declared integer series result");
            validate_native_optimizer_read_plan(connection, with_admitted_scan_fixture(generate), c::OptimizerReadPhase::After);
        }
    auto nested=test::layered_project_set_query_fixture(true);auto &later=nested.native_blocks[0].additional_project_sets[0].generator;
    later.end=scalar_expression("abs",{later.end});check(admitted_scalar_query(connection,nested)->resolved(),"ordinary scalar control consumes an earlier nullable zip slot");
}
void arithmetic_project_set_lp_ingress(d::Connection &connection) {
    using Phase=NativeQueryProjectSetPhase;
    for(auto kind:{ExpressionKind::Add,ExpressionKind::Subtract,ExpressionKind::Multiply})
        for(auto type:{LogicalType{LogicalTypeId::Integer},LogicalType{LogicalTypeId::BigInt}})
            for(auto phase:{Phase::BeforeGroup,Phase::BeforeWindow,Phase::AfterWindow,Phase::AfterOrder}){
                const auto query=test::arithmetic_project_set_query_fixture(kind,phase,type);
                const auto plan=admitted_scalar_query(connection,decode_native_query(encode_native_query(query)));
                execution::PlanningBorrow<const c::Generate> generate;
                plan->foreach([&](const c::LogicalPlan::Ptr &node){if(auto value=planning_cast<const c::Generate>(node))generate=value;});
                check(plan->resolved() && generate && generate->generator()->references().subset_of(generate->child()->output_set()),"arithmetic generator controls bind to actual phase inputs");
                c::Expression::Ptr argument=generate->generator()->children()[1];
                check(argument->data_type()==d::LogicalType::BIGINT,"provider receives a normalized BIGINT control");
                if(type.kind==LogicalTypeId::Integer){const auto cast=planning_cast<const c::Cast>(argument);check(bool(cast),"INTEGER arithmetic is widened after computation");argument=cast->child();}
                check(argument->data_type()==decode_duckdb_type(type) && bool(planning_cast<const c::BinaryArithmetic>(argument)),"arithmetic keeps its original checked integer result before the provider cast");
                validate_native_optimizer_read_plan(connection, with_admitted_scan_fixture(generate), c::OptimizerReadPhase::After);
            }
    for(auto kind:{ExpressionKind::Add,ExpressionKind::Subtract,ExpressionKind::Multiply}){
        auto query=test::layered_project_set_query_fixture(true);auto &later=query.native_blocks[0].additional_project_sets[0].generator;
        later.end=arithmetic_expression(kind,later.end,integer_expression(1));
        check(admitted_scalar_query(connection,query)->resolved(),"later arithmetic reads earlier padded SRF fields without re-expansion");
    }
}
void layered_project_set_lp_ingress(d::Connection &connection) {
    using Phase=NativeQueryProjectSetPhase;
    for(bool parallel:{false,true})for(auto type:{LogicalType{LogicalTypeId::Integer},LogicalType{LogicalTypeId::BigInt}}){
        auto query=test::layered_project_set_query_fixture(parallel,type);
        auto plan=admitted_scalar_query(connection,decode_native_query(encode_native_query(query)));
        check(plan->resolved() && plan->output().size()==size_t(parallel?2:1),"layered public projection resolves real generated fields");
        execution::PlanningBorrow<const c::Generate> outer;
        plan->foreach([&](const c::LogicalPlan::Ptr &node){if(const auto value=planning_cast<const c::Generate>(node))if(value->child()->exists([](const auto &child){return bool(planning_cast<const c::Generate>(child)) || bool(planning_cast<const c::LateralJoin>(child));}))outer=value;});
        check(bool(outer),"nested SRF has an outer Generate consuming the prior Generate/zip row domain");
        check(outer->generator()->references().subset_of(outer->child()->output_set()),"outer controls bind only actual preceding fields");
        if (parallel) {
            rejects([&] { validate_native_optimizer_read_plan(connection, plan, c::OptimizerReadPhase::After); },
                "unlowered LateralJoin");
        } else {
            validate_native_optimizer_read_plan(connection, plan, c::OptimizerReadPhase::After);
        }
    }
    for(auto phase:{Phase::BeforeWindow,Phase::AfterWindow,Phase::AfterOrder}){
        auto grouped=test::layered_project_set_query_fixture(false,{LogicalTypeId::BigInt},Phase::BeforeGroup,phase);
        auto &block=grouped.native_blocks[0];block.aggregation=true;block.groups={block.additional_project_sets[0].generator.end};
        if(phase==Phase::AfterOrder)block.order={{block.groups[0],false,false}};
        check(admitted_scalar_query(connection,grouped)->resolved(),"later SRF reads the real surviving group key");
        auto lost=grouped;lost.native_blocks[0].groups={integer_expression(7)};
        rejects([&]{(void)build_catalyst_query(connection,lost);},"actual input scope");
    }
}
void parallel_project_set_lp_ingress(d::Connection &connection) {
    for(auto phase:{NativeQueryProjectSetPhase::BeforeGroup,NativeQueryProjectSetPhase::BeforeWindow,NativeQueryProjectSetPhase::AfterWindow,NativeQueryProjectSetPhase::AfterOrder}) {
        auto query=test::parallel_project_set_query_fixture(phase);
        const auto plan=admitted_scalar_query(connection,decode_native_query(encode_native_query(query)));
        execution::PlanningBorrow<const c::LateralJoin> lateral;
        plan->foreach([&](const c::LogicalPlan::Ptr &node){if(auto value=planning_cast<const c::LateralJoin>(node))lateral=value;});
        check(lateral && lateral->right()->outer_attrs().size()==1,"parallel ProjectSet is correlated to its actual phase input");
        size_t generators=0,full=0,coalesces=0;
        lateral->right()->plan()->foreach([&](const c::LogicalPlan::Ptr &node){
            if(auto generate=planning_cast<const c::Generate>(node)){++generators;check(generate->generator_output().size()==2 && !generate->generator_output()[1]->nullable(),"each branch has its own native ordinal");}
            if(auto join=planning_cast<const c::Join>(node))full+=bool(planning_cast<const c::FullOuter>(join->join_type()));
            for(const auto &expression:node->expressions())expression->foreach([&](const c::Expression::Ptr &value){coalesces+=bool(planning_cast<const c::Coalesce>(value));});
        });
        check(generators==3 && full==2 && coalesces==2,"three SRFs use ordinal FullOuter joins and retain the merged ordinal after each step");
        check(plan->output().size()==3 && plan->output()[0]->data_type()==d::LogicalType::INTEGER,"parallel public slots retain their own native types");
        for(const auto &field:plan->output())check(field->nullable(),"FullOuter NULL padding reaches every public slot");
        rejects([&]{validate_native_optimizer_read_plan(connection,plan,c::OptimizerReadPhase::After);},"unlowered LateralJoin");
    }
    // Independent DuckDB result contract only; this does not execute the LP.
    const auto oracle=connection.Query("SELECT unnest(generate_series(1,2)),unnest(generate_series(10,12)),unnest(generate_series(100,103))");
    check(!oracle->HasError(),"native parallel iteration oracle must execute");
    const auto chunk=oracle->Fetch();
    check(chunk && chunk->size()==4 && chunk->GetValue(0,2).IsNull() && chunk->GetValue(1,3).IsNull() && chunk->GetValue(2,3).GetValue<int64_t>()==103,"native parallel iteration pads exhausted branches through the longest side");
    auto empty=test::parallel_project_set_query_fixture();empty.native_blocks[0].filter=comparison_expression("=",integer_expression(0),integer_expression(1));empty.native_blocks[0].project_set->additional_generators[0].step=integer_expression(0);
    check(build_readable_query(connection,empty)->resolved(),"parallel LP does not evaluate controls before input demand");
}
void ordinal_lateral_lp_ingress(d::Connection &connection) {
    for(bool parallel:{false,true})for(bool left:{false,true})for(auto type:{LogicalType{LogicalTypeId::Integer},LogicalType{LogicalTypeId::BigInt}}) {
        const auto query=test::ancestor_ordinal_query_fixture(parallel,left,type);
        const auto plan=admitted_scalar_query(connection,decode_native_query(encode_native_query(query)));
        execution::PlanningBorrow<const c::LateralJoin> outer,inner;
        plan->foreach([&](const c::LogicalPlan::Ptr &node){if(auto value=planning_cast<const c::LateralJoin>(node))outer=value;});
        check(outer && outer->right()->outer_attrs().size()==1 &&
            outer->right()->outer_attrs()[0]->references().contains(*outer->left()->output()[0]),
            "enclosing lateral captures the actual ancestor occurrence once");
        outer->right()->plan()->foreach([&](const c::LogicalPlan::Ptr &node){if(auto value=planning_cast<const c::LateralJoin>(node))inner=value;});
        check(inner && inner->right()->outer_attrs().size()==2,"ordinal RHS keeps independent current-prefix and ancestor captures");
        size_t ancestor=0;
        for(const auto &capture:inner->right()->outer_attrs())if(auto reference=planning_cast<const c::OuterReference>(capture)) {
            check(reference->expr_id()==outer->left()->output()[0]->expr_id(),"same-named local input cannot replace the real ancestor field");++ancestor;
        }
        check(ancestor==1 && plan->resolved(),"ancestor stays outer at the inner lateral boundary");
        rejects([&]{validate_native_optimizer_read_plan(connection,plan,c::OptimizerReadPhase::After);},"unlowered LateralJoin");
    }
    for(bool left:{false,true})for(auto type:{LogicalType{LogicalTypeId::Integer},LogicalType{LogicalTypeId::BigInt}}) {
        const auto query=test::ordinal_lateral_query_fixture(left,type);
        const auto plan=admitted_scalar_query(connection,decode_native_query(encode_native_query(query)));
        execution::PlanningBorrow<const c::Generate> generate;size_t lateral=0,captures=0;
        plan->foreach([&](const c::LogicalPlan::Ptr &node){lateral+=bool(planning_cast<const c::LateralJoin>(node));if(auto value=planning_cast<const c::Generate>(node))generate=value;if(auto join=planning_cast<const c::LateralJoin>(node))join->right()->plan()->foreach([&](const c::LogicalPlan::Ptr &rhs){if(auto value=planning_cast<const c::Generate>(rhs))generate=value;});});
        check(plan->resolved() && lateral==1 && generate && generate->generator_output().size()==2,"ordinal function uses standard LateralJoin and a two-field Generate");
        const auto fields = plan->output();
        const bool value_nullable = left || type.kind == LogicalTypeId::Integer;
        if (fields[1]->data_type() != decode_duckdb_type(type) || fields[2]->data_type() != d::LogicalType::BIGINT ||
                fields[1]->nullable() != value_nullable || fields[2]->nullable() != left)
            throw std::runtime_error(std::string(left ? "LEFT" : "INNER") + " generated value=" +
                fields[1]->data_type().ToString() + " nullable=" + std::to_string(fields[1]->nullable()) +
                ", ordinal=" + fields[2]->data_type().ToString() + " nullable=" + std::to_string(fields[2]->nullable()));
        check(generate->generator_output()[0]->expr_id()!=generate->generator_output()[1]->expr_id() && !generate->generator_output()[1]->nullable(),"ordinal is a distinct non-NULL generated BIGINT field");
        generate->generator()->foreach([&](const c::Expression::Ptr &value){captures+=bool(planning_cast<const c::OuterReference>(value));});check(captures==1,"ordinal generator captures its actual left field");
        const auto copied=generate->generator()->with_new_children(c::Expression::Children(generate->generator()->children().begin(),generate->generator()->children().end()));
        check(copied->fast_equals(*generate->generator()) && copied->semantic_hash()==generate->generator()->semantic_hash() && d::StructType::GetChildCount(planning_cast<const c::Generator>(copied)->element_schema())==2,"copy and semantic identity retain ordinal mode");
        rejects([&]{validate_native_optimizer_read_plan(connection,plan,c::OptimizerReadPhase::After);},"unlowered LateralJoin");
    }
    const c::Expression::Children args{planning_node<c::Literal>(d::Value::BIGINT(1)),planning_node<c::Literal>(d::Value::BIGINT(3)),planning_node<c::Literal>(d::Value::BIGINT(1))};
    const auto plain=catalyst_ingress_detail::bind_integer_series_generator(connection,args);
    const auto ordinal=catalyst_ingress_detail::bind_integer_series_generator(connection,args,true);
    check(!plain->fast_equals(*ordinal),"ordinal mode participates in private provider identity");
    auto empty=test::ordinal_lateral_query_fixture();empty.native_blocks[0].filter=comparison_expression("=",integer_expression(0),integer_expression(1));empty.native_blocks[0].inputs[1].generator->step=integer_expression(0);
    check(build_readable_query(connection,empty)->resolved(),"ordinal LP does not evaluate zero-step demand for an empty input");
}
void row_project_set_lp_ingress(d::Connection &connection) {
    using Phase=NativeQueryProjectSetPhase;
    const auto has_generator=[](const c::LogicalPlan::Ptr &plan) {
        bool found=false;plan->foreach([&](const c::LogicalPlan::Ptr &node){found=found || bool(planning_cast<const c::Generate>(node));});return found;
    };
    for(auto phase:{Phase::BeforeGroup,Phase::BeforeWindow,Phase::AfterWindow,Phase::AfterOrder})
        for(auto type:{LogicalType{LogicalTypeId::Integer},LogicalType{LogicalTypeId::BigInt}})for(bool grouped:{false,true}) {
            auto query=test::row_project_set_query_fixture(phase,type);auto &block=query.native_blocks[0];
            const auto key=test::query_column(query,1,"k"),series=block.projections[0].expression;
            if(grouped){block.aggregation=true;block.groups={phase==Phase::BeforeGroup?series:key};}
            NativeQueryWindow spec;spec.function="count_star";spec.type={LogicalTypeId::BigInt};spec.frame_unit=NativeWindowFrameUnit::Rows;spec.end=NativeWindowBoundary::UnboundedFollowing;block.windows={spec};
            if(phase==Phase::AfterOrder)block.order={{key,false,true}};
            // A late generator after grouping must order by the actual grouped key.
            block.has_slice=true;block.limit=3;
            const auto plan=admitted_scalar_query(connection,decode_native_query(encode_native_query(query)));
            execution::PlanningBorrow<const c::Generate> generate;execution::PlanningBorrow<const c::Aggregate> aggregate;execution::PlanningBorrow<const c::Window> window;
            plan->foreach([&](const c::LogicalPlan::Ptr &node){if(auto value=planning_cast<const c::Generate>(node))generate=value;if(auto value=planning_cast<const c::Aggregate>(node))aggregate=value;if(auto value=planning_cast<const c::Window>(node))window=value;});
            check(plan->resolved() && generate && window && generate->generator()->references().size()==1,"row generator retains a real scoped input reference");
            check(has_generator(window->child())==(phase==Phase::BeforeGroup || phase==Phase::BeforeWindow),"row arguments retain the requested Window insertion point");
            if(grouped)check(has_generator(aggregate->child())==(phase==Phase::BeforeGroup),"row arguments retain the requested Aggregate insertion point");
            check(plan->output()[0]->data_type()==decode_duckdb_type(type),"row generator preserves its public INTEGER/BIGINT domain");
            validate_native_optimizer_read_plan(connection, with_admitted_scan_fixture(generate), c::OptimizerReadPhase::After);
        }
    for(bool left:{false,true}) {
        const auto plan=build_readable_query(connection,test::lateral_row_project_set_query_fixture(left));
        size_t captures = 0, lateral_nodes = 0, generators = 0;
        const auto visit_generator = [&](const c::LogicalPlan::Ptr &node) {
            if (const auto generate = planning_cast<const c::Generate>(node)) {
                ++generators;
                generate->generator()->foreach([&](const c::Expression::Ptr &value) {
                    captures += bool(planning_cast<const c::OuterReference>(value));
                });
            }
        };
        plan->foreach([&](const c::LogicalPlan::Ptr &node) {
            visit_generator(node);
            if (const auto join = planning_cast<const c::LateralJoin>(node)) {
                ++lateral_nodes;
                join->right()->plan()->foreach(visit_generator);
            }
        });
        check(plan->resolved() && captures==1,"row generator keeps the real legal derived-LATERAL capture");
        check(lateral_nodes==1 && generators==1 && plan->output()[1]->nullable()==left,
            "function-LATERAL normal form uses standard LateralJoin/Generate and LEFT extends the output NULL domain");
        rejects([&]{validate_native_optimizer_read_plan(connection,plan,c::OptimizerReadPhase::After);},"unlowered LateralJoin");
    }
    auto invalid=test::row_project_set_query_fixture();invalid.native_blocks[0].aggregation=true;invalid.native_blocks[0].groups={integer_expression(1)};
    rejects([&]{build_readable_query(connection,invalid);},"escapes its input scope");
    auto zero=test::row_project_set_query_fixture();zero.native_blocks[0].project_set->generator.step=integer_expression(0);zero.native_blocks[0].filter=comparison_expression("=",integer_expression(0),integer_expression(1));
    check(build_readable_query(connection,zero)->resolved(),"row generator zero-step demand is not evaluated during LP construction");
}
void project_set_lp_ingress(d::Connection &connection) {
    using Phase=NativeQueryProjectSetPhase;
    const auto typed=[](int64_t value,LogicalType type) -> Expression {
        auto result=std::make_shared<BoundExpression>(*integer_expression(value));result->type=type;return result;
    };
    const auto marker=[](LogicalType type) -> Expression {
        BoundExpression value{ExpressionKind::Scalar,type,false};value.name="__lemo_native_series_value";value.integer=1;
        return std::make_shared<const BoundExpression>(value);
    };
    const auto fixture=[&](Phase phase,LogicalType type) {
        auto query=test::scan_query_fixture("project_set_input",TableDefinition({},{{1,"k",{LogicalTypeId::BigInt},false}}));
        auto &block=query.native_blocks[0];
        block.project_set=NativeQueryProjectSet{NativeQueryGenerator{type,typed(1,type),typed(2,type),typed(1,type),false},phase};
        const auto series=marker(type),key=test::query_column(query,1,"k");
        block.filter=comparison_expression(">",key,integer_expression(0));
        block.aggregation=true;block.groups={phase==Phase::BeforeGroup?series:key};
        block.aggregates={{"count_star",{LogicalTypeId::BigInt},{},false,{}}};
        const auto count=test::aggregate_reference({LogicalTypeId::BigInt},1);
        block.having=comparison_expression(">",count,integer_expression(0));
        NativeQueryWindow window;window.function="count_star";window.type={LogicalTypeId::BigInt};
        window.frame_unit=NativeWindowFrameUnit::Rows;window.end=NativeWindowBoundary::UnboundedFollowing;
        if(phase==Phase::BeforeGroup || phase==Phase::BeforeWindow)window.order={{series,false,false}};
        block.windows={window};
        Expression order=phase==Phase::AfterWindow?series:phase==Phase::BeforeGroup?series:
            arithmetic_expression(ExpressionKind::Add,count,integer_expression(1));
        block.order={{order,false,false}};
        test::query_outputs(query,{{"s",series},{"s_again",series},{"n",count},{"w",window_slot(1)}});
        return query;
    };
    const auto has_generator=[](const c::LogicalPlan::Ptr &plan) {
        return plan->exists([](const c::LogicalPlan::Ptr &node){return bool(planning_cast<const c::Generate>(node));});
    };
    for(auto phase:{Phase::BeforeGroup,Phase::BeforeWindow,Phase::AfterWindow,Phase::AfterOrder})
        for(auto type:{LogicalType{LogicalTypeId::Integer},LogicalType{LogicalTypeId::BigInt}}){
            auto query=fixture(phase,type);
            const auto plan=admitted_scalar_query(connection,decode_native_query(encode_native_query(query)));
            execution::PlanningBorrow<const c::Generate> generate;
            execution::PlanningBorrow<const c::Aggregate> aggregate;
            execution::PlanningBorrow<const c::Window> window;
            c::AttributePtr first,second;size_t generators=0,integer_casts=0;
            plan->foreach([&](const c::LogicalPlan::Ptr &node) {
                if(const auto value=planning_cast<const c::Generate>(node)){generate=value;++generators;}
                if(const auto value=planning_cast<const c::Aggregate>(node))aggregate=value;
                if(const auto value=planning_cast<const c::Window>(node))for(const auto &named:value->window_expressions()) {
                    const auto expression=planning_cast<const c::WindowExpression>(planning_cast<const c::Alias>(named)->child());
                    if(planning_cast<const c::AggregateExpression>(expression->window_function()))window=value;
                }
                if(const auto project=planning_cast<const c::Project>(node))for(const auto &named:project->project_list()) {
                    const auto alias=planning_cast<const c::Alias>(named);if(!alias)continue;
                    if(alias->name()=="s")first=planning_cast<const c::AttributeReference>(alias->child());
                    if(alias->name()=="s_again")second=planning_cast<const c::AttributeReference>(alias->child());
                    if(const auto cast=planning_cast<const c::Cast>(alias->child());cast && cast->data_type()==d::LogicalType::INTEGER &&
                        cast->child()->data_type()==d::LogicalType::BIGINT)++integer_casts;
                }
            });
            check(generators==1 && generate && aggregate && window && plan->resolved() && plan->missing_input().empty(),
                "all four ProjectSet phases use one standard resolved Generate with complete input identities");
            check(has_generator(aggregate->child())==(phase==Phase::BeforeGroup) &&
                has_generator(window->child())==(phase==Phase::BeforeGroup || phase==Phase::BeforeWindow),
                "ProjectSet preserves its actual relation to Aggregate/HAVING and Window");
            check(first && second && first->expr_id()==second->expr_id() && first->data_type()==decode_duckdb_type(type) &&
                plan->output()[0]->expr_id()!=plan->output()[1]->expr_id(),"repeated series markers reuse one real typed field with independent public aliases");
            check(generate->generator_output()[0]->data_type()==d::LogicalType::BIGINT && integer_casts==size_t(type.kind==LogicalTypeId::Integer),
                "INTEGER ProjectSet uses a real native result Cast while Generate retains its BIGINT element schema");
            for(const auto &argument:generate->generator()->children())check(argument->data_type()==d::LogicalType::BIGINT,
                "native series arguments are normalized on the real expression children");
            validate_native_optimizer_read_plan(connection, with_admitted_scan_fixture(generate), c::OptimizerReadPhase::After);
        }
    auto rollup=fixture(Phase::BeforeGroup,{LogicalTypeId::BigInt});rollup.native_blocks[0].grouping_sets={{0},{}};
    const auto grouped=build_readable_query(connection,decode_native_query(encode_native_query(rollup)));
    const auto lowered = lower_native_grouping_sets(connection, grouped);
    check(lowered->resolved() && lowered->output()[0]->nullable(),
        "grouping sets resolve series markers through the real nullable grouped output");
    check(grouped->exists([](const c::LogicalPlan::Ptr &node) {
        const auto aggregate = planning_cast<const c::Aggregate>(node);
        return aggregate && aggregate->grouping_expressions().size() == 1 &&
            planning_cast<const c::GroupingSets>(aggregate->grouping_expressions()[0]);
    }), "ProjectSet ingress retains the grouping-set placeholder for Analyzer resolution");
    for(auto phase:{Phase::BeforeGroup,Phase::BeforeWindow,Phase::AfterWindow,Phase::AfterOrder}) {
        auto zero=fixture(phase,{LogicalTypeId::Integer});zero.native_blocks[0].project_set->generator.step=typed(0,{LogicalTypeId::Integer});
        zero.native_blocks[0].filter=comparison_expression("=",integer_expression(0),integer_expression(1));
        check(build_readable_query(connection,zero)->resolved(),"empty-input ProjectSet retains zero-step demand instead of evaluating it in adaptation");
        auto null=fixture(phase,{LogicalTypeId::BigInt});null.native_blocks[0].project_set->generator.start=null_expression({LogicalTypeId::BigInt});
        check(build_readable_query(connection,null)->resolved(),"NULL ProjectSet arguments remain in the standard provider without eager row estimation");
    }
    const auto late=[&]() {
        auto query=test::scan_query_fixture("late_project_set",TableDefinition({},{{1,"k",{LogicalTypeId::BigInt},true}}));
        auto &block=query.native_blocks[0];block.project_set=NativeQueryProjectSet{
            NativeQueryGenerator{{LogicalTypeId::BigInt},integer_expression(1),integer_expression(2),integer_expression(1),false},Phase::AfterOrder};
        const auto key=arithmetic_expression(ExpressionKind::Add,test::query_column(query,1,"k"),integer_expression(1));
        block.order={{key,false,true}};test::query_outputs(query,{{"s",marker({LogicalTypeId::BigInt})},{"key",key}});return query;
    };
    for(bool distinct_on:{false,true})for(bool ties:{false,true}) {
        auto query=late();auto &block=query.native_blocks[0];
        if(distinct_on)block.distinct_on={block.order[0].expression};
        block.has_slice=true;block.offset=1;block.limit=2;block.with_ties=ties;
        const auto plan=admitted_scalar_query(connection,decode_native_query(encode_native_query(query)));
        execution::PlanningBorrow<const c::Generate> generate;size_t adds=0,seed_ranks=0,expanded_ranks=0;
        plan->foreach([&](const c::LogicalPlan::Ptr &node) {
            if(const auto value=planning_cast<const c::Generate>(node))generate=value;
            for(const auto &expression:node->expressions())expression->foreach([&](const c::Expression::Ptr &value){if(planning_cast<const c::Add>(value))++adds;});
            if(planning_cast<const c::Window>(node)){if(has_generator(node))++expanded_ranks;else ++seed_ranks;}
            if(planning_cast<const c::Offset>(node) || planning_cast<const c::GlobalLimit>(node) || planning_cast<const c::LocalLimit>(node))
                check(has_generator(node),"ordinary slicing consumes expanded rows rather than truncating the seed");
        });
        check(generate && adds==1,"AfterOrder sort/selection and public projection reuse one materialized arithmetic key");
        check(seed_ranks==size_t(distinct_on) && (ties?expanded_ranks>=1:expanded_ranks==0),
            "DISTINCT ON selects seed representatives, while WITH TIES ranks expanded rows");
        check(generate->child()->exists([](const c::LogicalPlan::Ptr &node){return bool(planning_cast<const c::Sort>(node));}),
            "AfterOrder Generate retains the seed's real pre-expansion Sort");
        c::Expression::Children keys;
        for(const auto &field:generate->child()->output())if(field->name().find("__native_projectset_key_")==0)
            keys.push_back(field);
        check(keys.size()==1,"hidden ordering key identity survives seed representative selection");
        plan->foreach([&](const c::LogicalPlan::Ptr &node){if(const auto sort=planning_cast<const c::Sort>(node))
            for(const auto &order:sort->order())check(order->child()->references().subset_of(sort->child()->output_set()),"each Sort uses its actual materialized input fields");});
    }
    auto subquery=late();auto root=subquery.native_blocks[0];NativeQueryBlock rhs;rhs.parent=2;
    rhs.projections={{"probe",integer_expression(9)}};rhs.output_schema={{1,"probe",{LogicalTypeId::BigInt},false}};
    root.subqueries={{NativeQuerySubqueryKind::Scalar,1,{}}};
    BoundExpression probe{ExpressionKind::Scalar,{LogicalTypeId::BigInt},true};probe.name="__lemo_native_subquery";probe.integer=1;
    const auto probe_expression=std::make_shared<const BoundExpression>(probe);root.order={{probe_expression,false,false}};
    root.projections[1].expression=probe_expression;subquery.native_blocks={rhs,root};subquery.native_root=2;
    const auto probed=admitted_scalar_query(connection,decode_native_query(encode_native_query(subquery)));size_t probes=0;
    probed->foreach([&](const c::LogicalPlan::Ptr &node){for(const auto &expression:node->expressions())expression->foreach(
        [&](const c::Expression::Ptr &value){if(planning_cast<const c::ScalarSubquery>(value))++probes;});});
    check(probes==1,"AfterOrder reuses the exact materialized scalar-subquery key instead of constructing another occurrence");
    auto distinct=fixture(Phase::AfterWindow,{LogicalTypeId::BigInt});distinct.native_blocks[0].distinct=true;
    check(admitted_scalar_query(connection,distinct)->resolved(),"ordinary DISTINCT consumes projected generated values in its existing phase");
    auto ordinal=late();ordinal.native_blocks[0].project_set->generator.ordinality=true;
    rejects([&]{(void)build_catalyst_query(connection,ordinal);},"ProjectSet");
    auto invalid=late();invalid.native_blocks[0].order={{marker({LogicalTypeId::BigInt}),false,false}};
    rejects([&]{(void)build_catalyst_query(connection,invalid);},"ProjectSet output marker");
    auto argument=late();argument.native_blocks[0].project_set->generator.end=test::query_column(argument,1,"k");
    check(admitted_scalar_query(connection,argument)->resolved(),"AfterOrder admits a legal row argument in the current description");
    // Independent fixed table-function SQL illustrates each stage's row domain;
    // it does not execute the newly constructed Catalyst LP or PP.
    const std::string seed="WITH seed(k) AS (VALUES (1),(1),(2)),g AS (SELECT * FROM generate_series(1::BIGINT,2::BIGINT)) ";
    for(const auto &item:std::vector<std::pair<std::string,int64_t>>{
            {"SELECT count(*) OVER () FROM seed CROSS JOIN g",6},
            {"SELECT count(*) OVER () FROM (SELECT k,count(*) n FROM seed GROUP BY k) a CROSS JOIN g",4},
            {"SELECT w FROM (SELECT count(*) OVER () w FROM (SELECT k,count(*) n FROM seed GROUP BY k) a) a CROSS JOIN g",2}}) {
        auto result=connection.Query(seed+item.first);check(!result->HasError(),"independent staged series SQL binds");
        auto rows=result->Fetch();check(rows && rows->size()>0 && rows->GetValue(0,0)==d::Value::BIGINT(item.second),"native windows retain the phase-specific expanded row domain");
    }
}
void integer_series_generator_lp_contract(d::Connection &connection) {
    namespace series=catalyst_ingress_detail;
    const auto literal=[](int64_t value)->c::Expression::Ptr{return planning_node<c::Literal>(d::Value::BIGINT(value));};
    const auto output=[](){return planning_node<c::AttributeReference>("series",d::LogicalType::BIGINT,false);};
    const auto unit=planning_node<c::OneRowRelation>();
    for(const auto &arguments:std::vector<c::Expression::Children>{
            {literal(1),literal(3),literal(1)},{literal(3),literal(1),literal(-1)},
            {literal(1),literal(3),literal(0)},
            {planning_node<c::Literal>(d::Value(d::LogicalType::BIGINT)),literal(3),literal(0)},
            {literal(INT64_MIN),literal(INT64_MAX),literal(1)}}) {
        const auto generator=series::bind_integer_series_generator(connection,arguments);
        const auto schema=generator->element_schema();
        check(series::is_integer_series_generator(*generator) && generator->resolved() && !generator->foldable() &&
            !generator->nullable() && generator->throwable() && !generator->stateful() && generator->children().size()==3,
            "private series provider retains Generator traits and demand errors without evaluating any arguments");
        check(d::StructType::GetChildCount(schema)==1 && d::StructType::GetChildType(schema,0)==d::LogicalType::BIGINT &&
            !generator->element_schema_annotations()->fields()[0].nullable,"series provider owns a non-NULL native BIGINT element schema");
        for(size_t i=0;i<3;++i)check(generator->children()[i]==arguments[i],"series provider preserves the exact argument occurrences");
        const auto generated=output();
        const auto plan=planning_node<c::Generate>(generator,std::vector<int32_t>{},false,std::optional<std::string>{},c::LogicalPlan::Attributes{generated},unit);
        check(plan->resolved() && plan->output()[0]->expr_id()==generated->expr_id() && !plan->max_rows(),
            "standard Generate allocates no replacement output identity or guessed row count");
        validate_native_analyzer_read_plan(connection,plan);
        validate_native_optimizer_read_plan(connection,plan,c::OptimizerReadPhase::Before);
        rejects([&]{validate_native_optimizer_read_plan(connection,plan,c::OptimizerReadPhase::After);},"unlowered integer series Generate");
        const auto changed=generator->with_new_children({arguments[0],arguments[1],literal(2)});
        const auto other=planning_cast<const c::Generator>(changed);
        check(other && series::is_integer_series_generator(*other) && other->resolved() &&
            other->children()[2]!=arguments[2],"standard child replacement retains the private provider family");
    }
    const auto seed=planning_node<c::Project>(c::Project::ProjectList{planning_node<c::Alias>(literal(7),"seed")},unit);
    const auto input=seed->output()[0];
    const auto generator=series::bind_integer_series_generator(connection,{input,literal(10),literal(1)});
    const auto value=output();
    const auto make=[&](c::AttributePtr result,bool outer=false) {
        return planning_node<c::Generate>(generator,std::vector<int32_t>{0},outer,std::optional<std::string>{"g"},c::LogicalPlan::Attributes{result},seed);
    };
    const auto plan=make(value);
    check(plan->required_child_output().empty() && plan->generator()->references().contains(*input) &&
        plan->output().size()==1 && plan->output()[0]->expr_id()==value->expr_id() && plan->output()[0]->qualifier()==std::vector<std::string>{"g"},
        "Generate retains real seed arguments while pruning passthrough columns and qualifying its own output");
    validate_native_analyzer_read_plan(connection,plan);
    validate_native_optimizer_read_plan(connection,plan,c::OptimizerReadPhase::Before);
    rejects([&]{validate_native_analyzer_read_plan(connection,make(input));},"output identity overlaps");
    rejects([&]{validate_native_analyzer_read_plan(connection,make(value,true));},"inner provider schema");
    rejects([&]{validate_native_analyzer_read_plan(connection,make(planning_node<c::AttributeReference>("bad",d::LogicalType::INTEGER,false)));},"BIGINT output");
    rejects([&]{validate_native_analyzer_read_plan(connection,make(planning_node<c::AttributeReference>("bad",d::LogicalType::BIGINT,true)));},"non-NULL BIGINT output");
    const auto escape=planning_node<c::Generate>(generator,std::vector<int32_t>{},false,std::optional<std::string>{},c::LogicalPlan::Attributes{output()},unit);
    rejects([&]{validate_native_analyzer_read_plan(connection,escape);},"escapes its input scope");
    rejects([&]{(void)series::bind_integer_series_generator(connection,{});},"three BIGINT arguments");
    rejects([&]{(void)series::bind_integer_series_generator(connection,{literal(1),literal(2),c::Expression::Ptr{}});},"null integer series");
    rejects([&]{(void)series::bind_integer_series_generator(connection,{literal(1),literal(2),planning_node<c::Literal>(d::Value::INTEGER(1))});},"plain BIGINT arguments");
    const auto wrong=generator->with_new_children({input,literal(10),planning_node<c::Literal>(d::Value::INTEGER(1))});
    check(!wrong->resolved() && wrong->check_input_data_types().is_failure(),"wrong-type rewrites remain representable but cannot pass qualification");
    const auto ordinary=planning_node<c::ReplicateRows>(c::Expression::Children{literal(2),literal(3)});
    check(!series::is_integer_series_generator(*ordinary),"another standard Generator cannot impersonate the private native series provider");
    // These independent kernel queries describe inclusive/NULL/demand behavior;
    // they do not execute the newly constructed Generate LP or its arguments.
    for(const auto &item:std::vector<std::pair<std::string,std::vector<int64_t>>>{
            {"SELECT * FROM generate_series(1::BIGINT,3::BIGINT,1::BIGINT)",{1,2,3}},
            {"SELECT * FROM generate_series(3::BIGINT,1::BIGINT,-1::BIGINT)",{3,2,1}}}) {
        auto result=connection.Query(item.first);check(!result->HasError(),"native series oracle binds");
        const auto rows=result->Fetch();check(rows && rows->size()==3,"fixed native table series has three rows");
        for(size_t i=0;i<item.second.size();++i)
            check(rows->GetValue(0,i)==d::Value::BIGINT(item.second[i]),"fixed native table series retains inclusive endpoints and negative steps");
    }
    auto null=connection.Query("SELECT * FROM generate_series(NULL::BIGINT,3::BIGINT,0::BIGINT)");
    check(!null->HasError() && null->RowCount()==0,"fixed native NULL arguments suppress rows before checking zero step");
    auto zero=connection.Query("SELECT * FROM generate_series(1::BIGINT,3::BIGINT,0::BIGINT)");
    check(zero->HasError(),"native table query reports zero-step failure while LP metadata construction remains unevaluated");
}
void range_expression_lp_construction(d::Connection &connection) {
    const auto literal=[](int64_t value){return planning_node<c::Literal>(d::Value::BIGINT(value));};
    const auto range=[&](c::Expression::Children arguments) {
        const auto result=planning_cast<const c::Range>(build_catalyst_range(connection,arguments));
        check(result && result->resolved() && result->children().empty() && result->output().size()==1 &&
            !result->output()[0]->nullable() && result->output()[0]->data_type()==d::LogicalType::BIGINT &&
            result->expressions().size()==1,"expression constructor returns the standard numeric Range with only its output expression");
        return result;
    };
    const auto one=range({literal(10)});
    check(one->start()==0 && one->end()==10 && one->step()==1 && !one->num_slices(),"one-argument Range retains standard defaults and absent parallelism");
    const auto two=range({literal(3),literal(15)});
    check(two->start()==3 && two->end()==15 && two->step()==1 && !two->num_slices(),"two-argument Range defaults only step");
    const auto three=range({literal(-3),literal(-8),literal(-2)});
    check(three->num_elements()==3 && !three->num_slices() && three->output_ordering()[0]->direction()==c::SortDirection::descending(),
        "three-argument Range retains negative step and exclusive endpoint");
    const auto computed=bind_native_binary_arithmetic(connection,planning_node<c::Add>(literal(1),literal(2)));
    const auto integer=planning_node<c::Literal>(d::Value::SMALLINT(3));
    const auto four=range({computed,literal(15),integer,literal(2)});
    check(four->start()==3 && four->end()==15 && four->step()==3 && four->num_slices()==2 && four->num_elements()==4,
        "native foldable arithmetic, SMALLINT widening and fitting integer-literal narrowing prepare source fields");
    const auto numeric=planning_node<c::Range>(3,15,3,2);
    check(four->same_result(*numeric) && four->output()[0]->expr_id()!=numeric->output()[0]->expr_id(),
        "expression and numeric constructors yield equal standard plans with independent output identities");
    const auto text=planning_node<c::Literal>(d::Value("7"));
    check(range({text})->end()==7,"native string-literal implicit conversion is delegated to DuckDB");
    CatalystExpressionCompiler compiler(connection,c::AttributeSeq({}));
    const auto explicit_bigint=compiler.bind_cast(planning_node<c::Cast>(planning_node<c::Literal>(d::Value::DOUBLE(3.5)),d::LogicalType::BIGINT));
    check(range({explicit_bigint})->end()==4,"explicit native casts retain their actual conversion semantics before Range construction");
    const auto extreme=range({literal(INT64_MIN),literal(INT64_MAX)});
    check(extreme->num_elements()==c::BigInt("18446744073709551615") && !extreme->max_rows(),"expression constructor preserves full signed endpoints and BigInt count");
    for(int64_t slices:{int64_t(0),int64_t(-1),int64_t(INT32_MAX)})
        check(range({literal(0),literal(10),literal(1),literal(slices)})->num_slices()==slices,
            "LP construction keeps source INTEGER slices without importing downstream positive-partition validation");
    rejects([&]{(void)build_catalyst_range(connection,{});},"one to four");
    rejects([&]{(void)build_catalyst_range(connection,{literal(0),literal(1),literal(1),literal(1),literal(1)});},"one to four");
    const auto field=planning_node<c::AttributeReference>("field",d::LogicalType::BIGINT);
    rejects([&]{(void)build_catalyst_range(connection,{field});},"NON_FOLDABLE_ARGUMENT: end");
    rejects([&]{(void)build_catalyst_range(connection,{c::Expression::Ptr{}});},"must not be null");
    for(size_t i=0;i<4;++i) {
        c::Expression::Children arguments{literal(0),literal(10),literal(1),literal(2)};
        arguments[i]=planning_node<c::Literal>(d::Value(i==3?d::LogicalType::INTEGER:d::LogicalType::BIGINT));
        rejects([&]{(void)build_catalyst_range(connection,arguments);},"UNEXPECTED_INPUT_TYPE");
    }
    rejects([&]{(void)build_catalyst_range(connection,{literal(0),literal(10),literal(0)});},"step cannot be 0");
    rejects([&]{(void)build_catalyst_range(connection,{planning_node<c::Literal>(d::Value::DOUBLE(3.5))});},"UNEXPECTED_INPUT_TYPE");
    rejects([&]{(void)build_catalyst_range(connection,{literal(0),literal(10),literal(1),literal(INT64_MAX)});},"UNEXPECTED_INPUT_TYPE");
    const auto bad=compiler.bind_cast(planning_node<c::Cast>(planning_node<c::Literal>(d::Value("bad")),d::LogicalType::BIGINT));
    rejects([&]{(void)build_catalyst_range(connection,{field,bad});},"NON_FOLDABLE_ARGUMENT: start");
    const auto bad_slices=compiler.bind_cast(planning_node<c::Cast>(planning_node<c::Literal>(d::Value("bad")),d::LogicalType::INTEGER));
    rejects([&]{(void)build_catalyst_range(connection,{literal(0),literal(10),literal(0),bad_slices});},"Could not convert");
    rejects([&]{(void)build_catalyst_range(connection,{bad});},"Could not convert");
    const auto overflow=bind_native_binary_arithmetic(connection,planning_node<c::Add>(literal(INT64_MAX),literal(1)));
    rejects([&]{(void)build_catalyst_range(connection,{overflow});},"Overflow");
}
void source_free(d::Connection &connection) {
    TableDefinition table({},LogicalSchema{{1,"dummy",{LogicalTypeId::BigInt},true}});auto query=test::scan_query_fixture("unused",table);query.relational->relations.clear();auto &block=query.native_blocks[0];block.inputs.clear();block.joins.clear();block.join_root=0;
    test::query_outputs(query,{{"constant",integer_expression(42)},{"missing",null_expression({LogicalTypeId::BigInt})}});
    auto project=planning_cast<const c::Project>(build_catalyst_query(connection,query));check(project && project->child()->node_name()=="OneRowRelation" && !project->output()[0]->nullable() && project->output()[1]->nullable(),"source-free query uses permanent OneRowRelation and typed literals");
    auto alias=planning_cast<const c::Alias>(project->project_list()[0]);auto native=CatalystExpressionCompiler(connection,c::AttributeSeq({})).compile(alias->child());check(native->GetReturnType()==d::LogicalType::BIGINT,"source-free literal consumed by native compiler");
    const auto missing=planning_cast<const c::Alias>(project->project_list()[1]);
    const auto constant_literal=planning_cast<const c::Literal>(alias->child());
    const auto null_literal=planning_cast<const c::Literal>(missing->child());
    check(constant_literal && constant_literal->value()==d::Value::BIGINT(42),"source-free query preserves the fixed constant value");
    check(null_literal && null_literal->value().type()==d::LogicalType::BIGINT && null_literal->value().IsNull(),"source-free query preserves the typed NULL literal");
}
}

namespace {
struct IngressFixture {
    d::DuckDB database{nullptr};
    d::Connection connection{database};
    execution::PlanningHeapHost host;

    IngressFixture() {
        lemo::initialize_builtin_identities(connection);
    }
};

class CatalystIngressCase : public testing::Test {
public:
    using Scenario = std::function<void(IngressFixture &)>;

    explicit CatalystIngressCase(Scenario scenario) : scenario_(std::move(scenario)) {}

    static void SetUpTestSuite() {
        sql::internal::SQLConf::set_runtime(std::make_shared<ConfigurationRuntime>());
        fixture_ = std::make_unique<IngressFixture>();
    }

    static void TearDownTestSuite() {
        auto fixture = std::move(fixture_);
        if (fixture) {
            fixture->host.close();
        }
    }

private:
    void TestBody() override {
        scenario_(*fixture_);
    }

    Scenario scenario_;
    static inline std::unique_ptr<IngressFixture> fixture_;
};

void register_ingress(const char *name, CatalystIngressCase::Scenario scenario) {
    testing::RegisterTest("CatalystQueryIngress", name, nullptr, nullptr, __FILE__, __LINE__,
        [scenario]() -> CatalystIngressCase * { return new CatalystIngressCase(scenario); });
}

template<void (*Scenario)(d::Connection &)>
void run_on_owner(IngressFixture &fixture) {
    fixture.host.invoke([&](Access &) { Scenario(fixture.connection); });
}

template<class Verify>
void register_scalar_query(const std::string &name, NativeQuery query, Verify verify) {
    for (const auto &profile : dialect_profiles) {
        query.dialect = static_cast<NativeQueryDialect>(profile.id);
        // Preserve existing case selectors. New profiles use their unique wire marker.
        std::string prefix;
        if (profile.id == SqlDialect::Spark) prefix = "spark_";
        else if (profile.id == SqlDialect::Postgres) prefix = "pg_";
        else if (!profile.marker.empty()) prefix = std::string(profile.marker) + "_";
        const auto case_name = prefix + name;
        register_ingress(case_name.c_str(), [query, verify, profile](IngressFixture &fixture) {
            fixture.host.invoke([&](Access &) {
                const auto decoded = decode_native_query(encode_native_query(query));
                ASSERT_EQ(decoded.dialect, query.dialect);
                d::Connection connection(fixture.database);
                configure_native_query_dialect(connection, decoded);
                freeze_native_binding_environment(connection);
                using Mode = d::DialectCompatibilityMode;
                ASSERT_EQ(static_cast<Mode>(native_expression_dialect(connection)),
                    profile.backend == DialectBackend::Spark ? Mode::SPARK : Mode::NONE);
                ASSERT_EQ(binding_dialect(connection), profile.id);
                const auto plan = admitted_scalar_query(connection, decoded);
                const auto project = planning_cast<const c::Project>(plan);
                ASSERT_TRUE(project && project->project_list().size() == 1);
                const auto alias = planning_cast<const c::Alias>(project->project_list()[0]);
                ASSERT_TRUE(alias);
                verify(connection, *project, alias->child());
            });
        });
    }
}

NativeQuery scalar_constant_query(const Expression &value) {
    NativeQuery query;
    query.native_root = 1;
    query.relational = LogicalPlan{};
    query.native_blocks.emplace_back();
    test::query_outputs(query, {{"v", value}});
    return query;
}

void register_scalar_sample(const std::string &name, test::scalar_cases::Sample sample) {
    const auto value = test::scalar_cases::call(sample.name, sample.arguments, encode_duckdb_type(sample.expected.type()));
    register_scalar_query(name, scalar_constant_query(value),
        [sample = std::move(sample)](d::Connection &connection, const c::Project &, const c::Expression::Ptr &expression) {
            if (binding_policy(connection).profile.text_length == TextLengthPolicy::CharLength &&
                (std::string_view(sample.name) == "length" || std::string_view(sample.name) == "char_length") &&
                sample.arguments.at(0)->type.kind == LogicalTypeId::Varchar) {
                namespace cases = lemo::test::scalar_cases;
                cases::wrapped<c::Cast>(cases::bound<c::Length>("LENGTH", "main.char_length"))(*expression);
            } else {
                sample.inspect(*expression);
            }
            CatalystExpressionCompiler compiler(connection, c::AttributeSeq({}));
            const auto actual = compiler.evaluate_constant(expression);
            EXPECT_EQ(actual.type(), sample.expected.type());
            EXPECT_TRUE(d::Value::NotDistinctFrom(actual, sample.expected))
                << "expected " << sample.expected.ToString() << ", got " << actual.ToString();
        });
}

void register_runtime_precision(const char *name, const char *logical, const char *native,
                                double positive, double negative) {
    namespace cases = lemo::test::scalar_cases;
    const LogicalType dbl{LogicalTypeId::Double}, integer{LogicalTypeId::Integer};
    auto query = test::scan_query_fixture("precision_source",
        TableDefinition({}, {{1, "x", dbl, true}, {2, "p", integer, true}}));
    const auto value = cases::call(name, {test::query_column(query, 1, "x"), test::query_column(query, 1, "p")}, dbl);
    test::query_outputs(query, {{"v", value}});
    register_scalar_query(std::string("scalar_runtime_precision_") + name, query,
        [=](d::Connection &connection, const c::Project &project, const c::Expression::Ptr &expression) {
            cases::bound<c::ApplyFunctionExpression>(logical, native, NativeScalarKernel::RuntimePrecision)(*expression);
            ASSERT_EQ(expression->data_type(), d::LogicalType::DOUBLE);
            CatalystExpressionCompiler compiler(connection, c::AttributeSeq(project.child()->output()));
            auto compiled = compiler.compile(expression);
            d::DataChunk input;
            input.Initialize(d::Allocator::DefaultAllocator(), {d::LogicalType::DOUBLE, d::LogicalType::INTEGER});
            input.SetChildCardinality(4);
            using V = d::Value;
            const V numbers[] = {V::DOUBLE(125.75), V::DOUBLE(-125.75), V(d::LogicalType::DOUBLE), V::DOUBLE(125.75)};
            const V scales[] = {V::INTEGER(0), V::INTEGER(-1), V::INTEGER(1), V(d::LogicalType::INTEGER)};
            for (size_t i = 0; i < input.size(); ++i) {
                input.data[0].SetValue(i, numbers[i]);
                input.data[1].SetValue(i, scales[i]);
            }
            d::Vector output(d::LogicalType::DOUBLE);
            connection.context->RunFunctionInTransaction([&] {
                d::ExpressionExecutor executor(*connection.context, *compiled);
                executor.ExecuteExpression(input, output);
            });
            EXPECT_EQ(output.GetValue(0), d::Value::DOUBLE(positive));
            EXPECT_EQ(output.GetValue(1), d::Value::DOUBLE(negative));
            EXPECT_TRUE(output.GetValue(2).IsNull());
            EXPECT_TRUE(output.GetValue(3).IsNull());
        });
}

template<class Node>
void register_trim_restore(const char *name, const char *sql, const char *logical, const char *native,
        const char *space_only, const char *unicode_spaces) {
    namespace cases = lemo::test::scalar_cases;
    register_ingress(name, [=](IngressFixture &fixture) {
        fixture.host.invoke([&](Access &) {
            using Kernel = NativeScalarKernel;
            const LogicalType text{LogicalTypeId::Varchar};
            const auto source = cases::text(" \u00a0x\u2003 ");
            for (const auto &profile : dialect_profiles) {
                const auto dialect = static_cast<NativeQueryDialect>(profile.id);
                SCOPED_TRACE(static_cast<int>(dialect));
                const bool ascii_space = profile.trim == TrimPolicy::AsciiSpace;
                d::Connection origin(fixture.database), recovered(fixture.database);
                NativeQuery policy;
                policy.dialect = dialect;
                configure_native_query_dialect(origin, policy);
                freeze_native_binding_environment(origin);
                adopt_native_binding_environment(recovered, capture_native_binding_environment(origin));
                const auto verify = [&](std::vector<Expression> args, const char *expected) {
                    const auto arity = args.size();
                    const bool fixed_space = ascii_space && arity == 1;
                    auto query = scalar_constant_query(cases::call(sql, std::move(args), text));
                    query.dialect = dialect;
                    const auto plan = admitted_scalar_query(origin, decode_native_query(encode_native_query(query)));
                    const auto project = planning_cast<const c::Project>(plan);
                    ASSERT_TRUE(project && project->project_list().size() == 1);
                    const auto alias = planning_cast<const c::Alias>(project->project_list()[0]);
                    ASSERT_TRUE(alias);
                    const auto trim = planning_cast<const Node>(alias->child());
                    ASSERT_TRUE(trim && trim->binding_matches_input());
                    EXPECT_EQ(trim->children().size(), arity);
                    EXPECT_EQ(trim->function()->input_types().size(), arity);
                    cases::bound<Node>(logical, native,
                        fixed_space ? Kernel::Expression : Kernel::Template)(*trim);
                    d::unique_ptr<d::Expression> physical = restore_native_scalar_function(recovered, *trim->function());
                    const auto &inputs = physical->Cast<d::BoundFunctionExpression>().GetChildren();
                    ASSERT_EQ(inputs.size(), fixed_space ? 2u : arity);
                    if (fixed_space) {
                        const auto *set = dynamic_cast<const d::BoundConstantExpression *>(inputs[1].get());
                        ASSERT_TRUE(set);
                        EXPECT_EQ(set->GetValue().GetValue<std::string>(), " ");
                    } else if (arity == 2) {
                        EXPECT_NE(dynamic_cast<const d::BoundReferenceExpression *>(inputs[1].get()), nullptr);
                    }
                    CatalystExpressionCompiler compiler(recovered, c::AttributeSeq({}));
                    const auto value = compiler.evaluate_constant(alias->child());
                    ASSERT_EQ(value.IsNull(), expected == nullptr);
                    if (expected) EXPECT_EQ(value.GetValue<std::string>(), expected);
                    if (profile.id != SqlDialect::Default) {
                        d::Connection unmarked(fixture.database);
                        rejects([&] { (void)restore_native_scalar_function(unmarked, *trim->function()); },
                            std::string(logical) + " callable binding environment changed");
                    }
                };
                verify({source}, ascii_space ? space_only : unicode_spaces);
                verify({source, cases::text(" \u00a0\u2003")}, unicode_spaces);
                verify({source, cases::text("")}, " \u00a0x\u2003 ");
                verify({source, cases::text(" ")}, space_only);
                verify({source, null_expression(text)}, nullptr);
                verify({null_expression(text)}, nullptr);
            }
        });
    });
}

void register_scalar_contract_cases() {
    namespace cases = lemo::test::scalar_cases;
    register_ingress("scalar_registry_coverage", [](IngressFixture &) { cases::check_coverage(); });
    register_ingress("scalar_argument_mapping", [](IngressFixture &fixture) {
        fixture.host.invoke([&](Access &) {
            using namespace lemo::binding_detail;
            static constexpr ScalarArgument layout[] = {InputSlot{1}, FixedText{"abc"}, InputSlot{0}};
            constexpr auto mapping = ScalarArgumentMap::from<layout>();
            static_assert(mapping.valid_for(2) && !mapping.valid_for(1));
            ScalarInputs inputs;
            for (size_t i = 0; i < 2; ++i)
                inputs.push_back(d::make_uniq<d::BoundReferenceExpression>(d::LogicalType::VARCHAR, i));
            EXPECT_TRUE(ScalarArgumentMap{}.matches(inputs, 2));
            auto slots = mapping.apply(std::move(inputs));
            ASSERT_EQ(slots.size(), 3u);
            EXPECT_TRUE(mapping.matches(slots, 2));
            std::swap(slots[0], slots[2]);
            EXPECT_TRUE(!mapping.matches(slots, 2));
            std::swap(slots[0], slots[2]);
            slots[1] = d::make_uniq<d::BoundConstantExpression>(d::Value("abc "));
            EXPECT_TRUE(!mapping.matches(slots, 2));
            slots[1] = d::make_uniq<d::BoundConstantExpression>(d::Value(d::LogicalType::VARCHAR));
            EXPECT_TRUE(!mapping.matches(slots, 2));

            d::Connection connection(fixture.database);
            ScalarInputs values;
            for (auto text : {"X", "abc-abc"})
                values.push_back(d::make_uniq<d::BoundConstantExpression>(d::Value(text)));
            auto expression = bind_native_scalar(connection, "main", "replace", mapping.apply(std::move(values)));
            EXPECT_EQ(evaluate_native_constant(connection, *expression).GetValue<std::string>(), "X-X");
        });
    });
    register_ingress("scalar_argument_mapping_rejections", [](IngressFixture &fixture) {
        fixture.host.invoke([&](Access &) {
            using namespace lemo::binding_detail;
            static constexpr ScalarArgument repeated[] = {InputSlot{0}, InputSlot{0}};
            static constexpr ScalarArgument omitted[] = {InputSlot{0}, FixedText{" "}};
            static constexpr ScalarArgument outside[] = {InputSlot{0}, InputSlot{2}};
            static_assert(!ScalarArgumentMap::from<repeated>().valid_for(2));
            static_assert(!ScalarArgumentMap::from<omitted>().valid_for(2));
            static_assert(!ScalarArgumentMap::from<outside>().valid_for(2));
            d::Connection connection(fixture.database);
            const auto arguments = [&] {
                ScalarInputs inputs;
                inputs.push_back(d::make_uniq<d::BoundConstantExpression>(d::Value("x")));
                inputs.push_back(bind_native_error(connection,
                    d::make_uniq<d::BoundConstantExpression>(d::Value("must not evaluate"))));
                return inputs;
            };
            rejects([&] { (void)ScalarArgumentMap::from<repeated>().apply(arguments()); },
                "invalid scalar argument mapping");
            static constexpr ScalarArgument swapped[] = {InputSlot{1}, InputSlot{0}};
            rejects([&] { (void)ScalarArgumentMap::from<swapped>().apply(arguments()); },
                "cannot reorder observable scalar arguments");
            EXPECT_EQ(ScalarArgumentMap{}.apply(arguments()).size(), 2u);
        });
    });
    register_ingress("scalar_behavior_qualification", [](IngressFixture &fixture) {
        fixture.host.invoke([&](Access &) {
            using namespace lemo::binding_detail;
            using Nulls = d::FunctionNullHandling;
            using Stability = d::FunctionStability;
            using Errors = d::FunctionErrors;
            constexpr ScalarBehavior strict{Nulls::DEFAULT_NULL_HANDLING, Stability::CONSISTENT,
                Errors::CANNOT_ERROR, ScalarFolding::ConstantInputs};
            constexpr ScalarBehavior unsafe{Nulls::DEFAULT_NULL_HANDLING, Stability::VOLATILE,
                Errors::CANNOT_ERROR, ScalarFolding::ConstantInputs};
            static_assert(strict.valid() && !unsafe.valid());
            d::Connection connection(fixture.database);
            auto definition = bind_native_trim_function(connection, {{d::LogicalType::VARCHAR}});
            auto restored = restore_native_scalar_function(connection, *definition);
            const auto &function = restored->Cast<d::BoundFunctionExpression>();
            strict.qualify(function);
            EXPECT_TRUE(!function.IsFoldable());
            EXPECT_TRUE(definition->allows_constant_folding() && definition->propagates_null_arguments());
            const auto reject = [&](ScalarBehavior changed) {
                rejects([&] { changed.qualify(function); }, "behavior differs");
            };
            auto changed = strict;
            changed.nulls = Nulls::SPECIAL_HANDLING;
            reject(changed);
            changed = strict;
            changed.errors = Errors::CAN_THROW_RUNTIME_ERROR;
            reject(changed);
            changed = strict;
            changed.stability = Stability::VOLATILE;
            changed.folding = ScalarFolding::Disabled;
            ASSERT_TRUE(changed.valid());
            reject(changed);
        });
    });
    register_ingress("scalar_behavior_null_propagation", [](IngressFixture &fixture) {
        fixture.host.invoke([&](Access &) {
            d::Connection connection(fixture.database);
            const LogicalType text{LogicalTypeId::Varchar};
            const auto project = [&](const Expression &value) {
                return admitted_scalar_query(connection, scalar_constant_query(value));
            };
            const auto output = [](const c::LogicalPlan::Ptr &plan) {
                const auto p = planning_cast<const c::Project>(plan);
                return planning_cast<const c::Alias>(p->project_list()[0])->child();
            };
            auto rule = planning_node<c::NullPropagation>();
            auto hex = project(cases::call("hex", {null_expression(text)}, text));
            ASSERT_TRUE(output(hex)->null_intolerant() && output(hex)->deterministic() && !output(hex)->throwable());
            auto literal = planning_cast<const c::Literal>(output(rule->apply(hex)));
            ASSERT_TRUE(literal && literal->value().IsNull());
            EXPECT_EQ(literal->data_type(), d::LogicalType::VARCHAR);
            auto repeat = project(cases::call("repeat", {null_expression(text), integer_expression(2)}, text));
            ASSERT_TRUE(output(repeat)->null_intolerant() && output(repeat)->throwable());
            EXPECT_TRUE(planning_cast<const c::StringRepeat>(output(rule->apply(repeat))));
            const auto bad = cast_expression(cast_expression(cases::text("bad"), {LogicalTypeId::Date}), text);
            auto trim = project(cases::call("btrim", {bad, null_expression(text)}, text));
            const auto node = planning_cast<const c::StringTrim>(output(trim));
            ASSERT_TRUE(node && !node->function()->throwable() && node->throwable());
            EXPECT_TRUE(planning_cast<const c::StringTrim>(output(rule->apply(trim))));
            CatalystExpressionCompiler compiler(connection, c::AttributeSeq({}));
            EXPECT_TRUE(compiler.evaluate_constant(node).IsNull());
        });
    });
    register_ingress("scalar_behavior_constant_folding", [](IngressFixture &fixture) {
        fixture.host.invoke([&](Access &access) {
            const auto owner = NativePlanningConnection::create(std::make_unique<d::Connection>(fixture.database));
            using Captures = std::tuple<c::QualifiedNative<NativePlanningConnection>>;
            auto evaluator = c::ConstantEvaluator::make(access, Captures{c::qualify_native(owner)},
                [](Access &, const Captures &fields, const c::Expression::Ptr &input) {
                    return CatalystExpressionCompiler(*std::get<0>(fields).get().get(), c::AttributeSeq({}))
                        .evaluate_for_folding(input);
                });
            auto rule = planning_node<c::ConstantFolding>(evaluator);
            const auto call = [&](int64_t count) {
                const auto query = scalar_constant_query(cases::call("repeat",
                    {cases::text("0123456789abcdef"), integer_expression(count)}, {LogicalTypeId::Varchar}));
                return admitted_scalar_query(*owner.get(), query);
            };
            const auto output = [](const c::LogicalPlan::Ptr &plan) {
                const auto project = planning_cast<const c::Project>(plan);
                return planning_cast<const c::Alias>(project->project_list()[0])->child();
            };
            auto plan = call(2);
            auto valid = output(plan);
            ASSERT_TRUE(valid->deterministic() && valid->throwable() && valid->foldable());
            auto folded = planning_cast<const c::Literal>(output(rule->apply(plan)));
            ASSERT_TRUE(folded);
            EXPECT_EQ(folded->value(), d::Value("0123456789abcdef0123456789abcdef"));
            auto overflow = call(std::numeric_limits<int64_t>::max());
            rejects([&] { (void)rule->apply(overflow); }, "Cannot create a string");

            auto flag = planning_node<c::AttributeReference>("flag", d::LogicalType::BOOLEAN, false);
            auto input = planning_node<c::LocalRelation>(c::LogicalPlan::Attributes{flag});
            auto conditional = output(call(std::numeric_limits<int64_t>::max()));
            auto branch = planning_node<c::If>(flag, conditional, planning_node<c::Literal>(d::Value("safe")));
            auto project = planning_node<c::Project>(c::Project::ProjectList{planning_node<c::Alias>(branch, "v")}, input);
            ASSERT_TRUE(project->resolved() && !branch->foldable());
            auto retained = planning_cast<const c::If>(output(rule->apply(project)));
            ASSERT_TRUE(retained && retained->true_value() == conditional);
            EXPECT_TRUE(conditional->get_tag_value(c::ConstantFolding::FAILED_TO_EVALUATE).has_value());
        });
    });
    register_ingress("scalar_overload_priority", [](IngressFixture &fixture) {
        fixture.host.invoke([&](Access &) {
            d::Connection connection(fixture.database);
            const LogicalType text{LogicalTypeId::Varchar};
            NativeQuery pg;
            pg.dialect = NativeQueryDialect::Postgres174V1;
            configure_native_query_dialect(connection, pg);
            freeze_native_binding_environment(connection);
            const auto count = cast_expression(integer_expression(2), {LogicalTypeId::SmallInt});
            for (const std::string name : {"repeat", "substring", "left", "right", "lpad", "rpad"}) {
                SCOPED_TRACE(name);
                std::vector<Expression> args{cases::text("abc"), count};
                const std::string tail = name == "substring" ? ", 2" :
                    (name == "lpad" || name == "rpad") ? ", 'x'" : "";
                if (name == "substring") args.push_back(integer_control(2));
                else if (!tail.empty()) args.push_back(cases::text("x"));
                const auto sql = "SELECT " + name + "('abc', 2::SMALLINT" + tail + ")";
                const auto oracle = unoptimized_query_plan(connection, sql);
                const auto &root = *oracle->Cast<d::LogicalProjection>().expressions.at(0);
                const auto &slots = root.Cast<d::BoundFunctionExpression>().GetChildren();
                auto query = scalar_constant_query(cases::call(name.c_str(), args, text));
                query.dialect = pg.dialect;
                const auto plan = admitted_scalar_query(connection, decode_native_query(encode_native_query(query)));
                const auto project = planning_cast<const c::Project>(plan);
                const auto call = planning_cast<const c::Alias>(project->project_list()[0])->child();
                ASSERT_EQ(call->children().size(), slots.size());
                EXPECT_EQ(call->data_type(), root.GetReturnType());
                for (size_t i = 0; i < slots.size(); ++i)
                    EXPECT_EQ(call->children()[i]->data_type(), slots[i]->GetReturnType()) << i;
                auto rows = connection.Query(sql);
                ASSERT_FALSE(rows->HasError());
                CatalystExpressionCompiler compiler(connection, c::AttributeSeq({}));
                EXPECT_EQ(compiler.evaluate_constant(call), rows->Fetch()->GetValue(0, 0));
            }
        });
    });
    register_ingress("scalar_overload_conflicts", [](IngressFixture &fixture) {
        fixture.host.invoke([&](Access &) {
            d::Connection connection(fixture.database);
            // An overload existing in DuckDB does not expose it in a PG operation.
            auto native = connection.Query("SELECT repeat('a'::BLOB, 2), hex(42::HUGEINT)");
            ASSERT_FALSE(native->HasError());
            EXPECT_EQ(native->GetTypes().at(0), d::LogicalType::BLOB);
            rejects([&] { (void)bind_native_repeat_function(connection,
                {{d::LogicalType::BLOB}, {d::LogicalType::BIGINT}}); }, "plain VARCHAR");
            rejects([&] { (void)bind_native_query_builtin(connection, "HEX", {{d::LogicalType::HUGEINT}}); },
                "HEX no compatible physical UDF");
            auto valid = bind_native_query_builtin(connection, "HEX", {{d::LogicalType::BLOB}});
            EXPECT_EQ(valid->result_type().native_type, d::LogicalType::VARCHAR);
        });
    });
    register_ingress("scalar_variadic_signature", [](IngressFixture &fixture) {
        fixture.host.invoke([&](Access &) {
            using namespace lemo::binding_detail;
            d::Connection connection(fixture.database);
            const c::AnnotatedType text{d::LogicalType::VARCHAR}, number{d::LogicalType::BIGINT};
            std::vector<c::AnnotatedType> inputs(63, text);
            inputs.push_back(number);
            const auto targets = mapped_scalar_inputs(connection, ScalarId::ConcatWs, inputs, {});
            ASSERT_EQ(targets.size(), inputs.size());
            for (const auto &type : targets) EXPECT_EQ(type, d::LogicalType::VARCHAR);
            rejects([&] { (void)bind_native_concat_ws_function(connection, inputs); }, "plain VARCHAR");
            inputs.pop_back();
            inputs.emplace_back(d::LogicalType::LIST(d::LogicalType::VARCHAR));
            rejects([&] { (void)mapped_scalar_inputs(connection, ScalarId::ConcatWs, inputs, {}); },
                "no compatible physical UDF");
            rejects([&] { (void)mapped_scalar_inputs(connection, ScalarId::ConcatWs, {number, text}, {}); },
                "plain VARCHAR");
        });
    });
    register_ingress("scalar_variadic_restore", [](IngressFixture &fixture) {
        fixture.host.invoke([&](Access &) {
            const LogicalType text{LogicalTypeId::Varchar};
            const auto start = cast_expression(integer_expression(2), {LogicalTypeId::Integer});
            const auto substring = cases::call("substring", {cases::text("abc"), start}, text);
            const auto joined = cases::call("concat_ws", {cases::text("|"), substring,
                null_expression(text), integer_expression(42), cases::text(""), cases::text("tail")}, text);
            for (const auto &profile : dialect_profiles) {
                const auto dialect = static_cast<NativeQueryDialect>(profile.id);
                SCOPED_TRACE(std::string(profile.marker));
                auto query = scalar_constant_query(joined);
                query.dialect = dialect;
                d::Connection origin(fixture.database), recovered(fixture.database);
                configure_native_query_dialect(origin, query);
                freeze_native_binding_environment(origin);
                adopt_native_binding_environment(recovered, capture_native_binding_environment(origin));
                auto plan = admitted_scalar_query(origin, decode_native_query(encode_native_query(query)));
                auto project = planning_cast<const c::Project>(plan);
                auto root = planning_cast<const c::Alias>(project->project_list()[0])->child();
                auto concat = planning_cast<const c::ConcatWs>(root);
                ASSERT_TRUE(concat && concat->foldable() && !concat->null_intolerant() && !concat->nullable());
                ASSERT_EQ(concat->children().size(), 6u);
                auto slice = planning_cast<const c::Substring>(concat->children()[1]);
                ASSERT_TRUE(slice && slice->null_intolerant() && slice->function()->throwable());
                EXPECT_EQ(slice->second()->data_type(), d::LogicalType::BIGINT);
                auto length = planning_cast<const c::Literal>(slice->third());
                ASSERT_TRUE(length);
                EXPECT_EQ(length->value(), d::Value::BIGINT(std::numeric_limits<uint32_t>::max()));
                EXPECT_TRUE(planning_cast<const c::Cast>(concat->children()[3]));
                auto original = restore_native_scalar_function(origin, *concat->function());
                auto restored = restore_native_scalar_function(recovered, *concat->function());
                const auto &a = original->Cast<d::BoundFunctionExpression>();
                const auto &b = restored->Cast<d::BoundFunctionExpression>();
                ASSERT_TRUE(a.BindInfo() && b.BindInfo() && a.BindInfo()->Equals(*b.BindInfo()));
                ASSERT_EQ(b.GetChildren().size(), 6u);
                for (const auto &child : b.GetChildren()) EXPECT_EQ(child->GetReturnType(), d::LogicalType::VARCHAR);
                CatalystExpressionCompiler compiler(recovered, c::AttributeSeq({}));
                EXPECT_EQ(compiler.evaluate_constant(root), d::Value("bc|42||tail"));
                rejects([&] { (void)bind_native_concat_ws_function(recovered,
                    {{d::LogicalType::VARCHAR}, {d::LogicalType::VARCHAR}, {d::LogicalType::VARCHAR}, {d::LogicalType::BIGINT}});
                }, "plain VARCHAR");
            }
        });
    });
    register_ingress("scalar_pattern_behavior", [](IngressFixture &fixture) {
        fixture.host.invoke([&](Access &) {
            d::Connection origin(fixture.database), recovered(fixture.database);
            freeze_native_binding_environment(origin);
            adopt_native_binding_environment(recovered, capture_native_binding_environment(origin));
            const LogicalType text{LogicalTypeId::Varchar};
            const auto like = [&](Expression subject, Expression escape) {
                auto query = scalar_constant_query(cases::call("like",
                    {subject, cases::text("a!_b"), escape}, {LogicalTypeId::Boolean}));
                return admitted_scalar_query(origin, decode_native_query(encode_native_query(query)));
            };
            const auto output = [](const c::LogicalPlan::Ptr &plan) {
                auto project = planning_cast<const c::Project>(plan);
                return planning_cast<const c::Alias>(project->project_list()[0])->child();
            };
            auto escape = cases::call("substring", {cases::text("x!"), integer_expression(2)}, text);
            auto fixed = planning_cast<const c::Like>(output(like(cases::text("a_b"), cases::text("!"))));
            auto dynamic = planning_cast<const c::ApplyFunctionExpression>(output(like(cases::text("a_b"), escape)));
            ASSERT_TRUE(fixed && dynamic);
            EXPECT_TRUE(fixed->null_intolerant() && fixed->function()->throwable() && fixed->foldable());
            EXPECT_TRUE(dynamic->null_intolerant() && dynamic->function()->throwable() && dynamic->foldable());
            auto restored = restore_native_scalar_function(recovered, *dynamic->function());
            EXPECT_EQ(restored->GetReturnType(), d::LogicalType::BOOLEAN);
            CatalystExpressionCompiler compiler(recovered, c::AttributeSeq({}));
            EXPECT_EQ(compiler.evaluate_constant(fixed), d::Value::BOOLEAN(true));
            EXPECT_EQ(compiler.evaluate_constant(dynamic), d::Value::BOOLEAN(true));
            auto invalid = output(like(cases::text("a_b"), cases::text("**")));
            rejects([&] { (void)compiler.evaluate_constant(invalid); }, "escape");
            auto nullable = like(null_expression(text), cases::text(""));
            auto rule = planning_node<c::NullPropagation>();
            EXPECT_TRUE(planning_cast<const c::ApplyFunctionExpression>(output(rule->apply(nullable))));
        });
    });
    register_ingress("scalar_native_length_selection", [](IngressFixture &fixture) {
        fixture.host.invoke([&](Access &) {
            d::Connection connection(fixture.database);
            NativeQuery pg;
            pg.dialect = NativeQueryDialect::Postgres174V1;
            configure_native_query_dialect(connection, pg);
            freeze_native_binding_environment(connection);
            const LogicalType text{LogicalTypeId::Varchar};
            const auto bind = [&](const std::string &name, Expression count) {
                auto query = scalar_constant_query(cases::call(name.c_str(), {cases::text("a"), count}, text));
                query.dialect = pg.dialect;
                return admitted_scalar_query(connection, decode_native_query(encode_native_query(query)));
            };
            for (const std::string name : {"lpad", "rpad"}) {
                SCOPED_TRACE(name);
                auto sql = connection.Query("SELECT " + name + "('a', 3::BIGINT, ' ')");
                ASSERT_TRUE(sql->HasError());
                rejects([&] { (void)bind(name, integer_expression(3)); }, "native implicit INTEGER binding");
                const auto plan = bind(name, cast_expression(integer_expression(3), {LogicalTypeId::Integer}));
                const auto project = planning_cast<const c::Project>(plan);
                const auto call = planning_cast<const c::Alias>(project->project_list()[0])->child();
                ASSERT_EQ(call->children().size(), 3u);
                EXPECT_EQ(call->children()[1]->data_type(), d::LogicalType::INTEGER);
                EXPECT_EQ(call->children()[2]->data_type(), d::LogicalType::VARCHAR);
            }
        });
    });
    register_ingress("pg_scalar_adapted_calls_restore", [](IngressFixture &fixture) {
        fixture.host.invoke([&](Access &) {
            const LogicalType text{LogicalTypeId::Varchar}, integer{LogicalTypeId::Integer};
            const auto verify = [&](const Expression &call, const d::Value &expected) {
                SCOPED_TRACE(call->name);
                auto query = scalar_constant_query(call);
                query.dialect = NativeQueryDialect::Postgres174V1;
                d::Connection origin(fixture.database), recovered(fixture.database);
                configure_native_query_dialect(origin, query);
                freeze_native_binding_environment(origin);
                adopt_native_binding_environment(recovered, capture_native_binding_environment(origin));
                auto plan = admitted_scalar_query(origin, decode_native_query(encode_native_query(query)));
                auto project = planning_cast<const c::Project>(plan);
                ASSERT_TRUE(project && project->project_list().size() == 1);
                auto alias = planning_cast<const c::Alias>(project->project_list()[0]);
                ASSERT_TRUE(alias);
                CatalystExpressionCompiler compiler(recovered, c::AttributeSeq({}));
                const auto actual = compiler.evaluate_constant(alias->child());
                EXPECT_EQ(actual.type(), expected.type());
                EXPECT_TRUE(d::Value::NotDistinctFrom(actual, expected)) << actual.ToString();
            };
            const auto upper = cases::call("upper", {cases::text("a")}, text);
            const auto point = cases::call("ascii", {upper}, integer);
            const auto letter = cases::call("lower", {cases::call("chr", {point}, text)}, text);
            const auto joined = cases::call("concat", {letter, null_expression(text), cases::text("花")}, text);
            verify(joined, d::Value("a花"));
            verify(cases::call("concat_operator", {letter, null_expression(text)}, text), d::Value(d::LogicalType::VARCHAR));
            verify(cases::call("concat_operator", {joined, upper}, text), d::Value("a花A"));
            for (auto name : {"length", "char_length"})
                verify(cases::call(name, {joined}, integer), d::Value::INTEGER(2));
            verify(cases::call("octet_length", {joined}, integer), d::Value::INTEGER(4));
            verify(cases::call("bit_length", {joined}, integer), d::Value::INTEGER(32));
            const auto date = cast_expression(cases::text("2024-02-03"), {LogicalTypeId::Date});
            const auto time = cast_expression(cases::text("00:00:00.125"), {LogicalTypeId::Time});
            verify(cases::call("date_extract", {cases::text("year"), date}, {LogicalTypeId::BigInt}), d::Value::BIGINT(2024));
            verify(cases::call("date_extract", {cases::text("epoch"), time}, {LogicalTypeId::Double}), d::Value::DOUBLE(0.125));
        });
    });
    register_ingress("pg_scalar_numeric_alias_restore", [](IngressFixture &fixture) {
        fixture.host.invoke([&](Access &) {
            const LogicalType dbl{LogicalTypeId::Double}, bigint{LogicalTypeId::BigInt};
            const auto mod = cases::call("mod", {integer_expression(-10), integer_expression(4)}, bigint);
            const auto magnitude = cases::call("abs", {mod}, bigint);
            const auto power = cases::call("power", {cases::real("10"), magnitude}, dbl);
            const auto decimal_log = cases::call("log", {power}, dbl);
            const auto base_log = cases::call("log", {cases::real("10"), power}, dbl);
            const auto truncated = cases::call("trunc", {cases::real("2.56"), integer_control(1)}, dbl);
            const auto verify = [&](const Expression &call, cases::Inspect inspect, double expected) {
                SCOPED_TRACE(call->name);
                auto query = scalar_constant_query(call);
                query.dialect = NativeQueryDialect::Postgres174V1;
                d::Connection origin(fixture.database), recovered(fixture.database);
                configure_native_query_dialect(origin, query);
                freeze_native_binding_environment(origin);
                adopt_native_binding_environment(recovered, capture_native_binding_environment(origin));
                auto plan = admitted_scalar_query(origin, decode_native_query(encode_native_query(query)));
                auto project = planning_cast<const c::Project>(plan);
                ASSERT_TRUE(project && project->project_list().size() == 1);
                auto alias = planning_cast<const c::Alias>(project->project_list()[0]);
                ASSERT_TRUE(alias);
                inspect(*alias->child());
                CatalystExpressionCompiler compiler(recovered, c::AttributeSeq({}));
                auto result = compiler.evaluate_constant(alias->child());
                ASSERT_EQ(result.type(), d::LogicalType::DOUBLE);
                EXPECT_DOUBLE_EQ(result.GetValue<double>(), expected);
            };
            verify(power, cases::bound<c::Pow>("POW", "main.pow"), 100);
            verify(decimal_log, cases::bound<c::Log10>("LOG10", "main.log10"), 2);
            verify(base_log, cases::bound<c::Logarithm>("LOGARITHM", "main.log"), 2);
            verify(cases::call("round_even", {truncated}, dbl), cases::bound<c::BRound>("BROUND", "main.round_even"), 2);
            verify(cases::call("round", {truncated}, dbl), cases::bound<c::Round>("ROUND", "main.round"), 3);
        });
    });
    register_ingress("scalar_text_family_restore", [](IngressFixture &fixture) {
        fixture.host.invoke([&](Access &) {
            const LogicalType text{LogicalTypeId::Varchar};
            const auto width = cast_expression(integer_expression(2), {LogicalTypeId::Integer});
            const auto left = cases::call("left", {cases::text("ABCD"), width}, text);
            const auto right = cases::call("right", {cases::text("ABCD"), width}, text);
            const auto pad_width = cast_expression(integer_expression(4), {LogicalTypeId::SmallInt});
            const auto lpad = cases::call("lpad", {left, pad_width}, text);
            const auto rpad = cases::call("rpad", {right, pad_width, cases::text("x")}, text);
            const auto reverse = cases::call("reverse", {lpad}, text);
            const auto replace = cases::call("replace", {reverse, cases::text("  "), rpad}, text);
            for (const auto &profile : dialect_profiles) {
                const auto dialect = static_cast<NativeQueryDialect>(profile.id);
                SCOPED_TRACE(std::string(profile.marker));
                auto query = scalar_constant_query(replace);
                query.dialect = dialect;
                d::Connection origin(fixture.database), recovered(fixture.database);
                configure_native_query_dialect(origin, query);
                freeze_native_binding_environment(origin);
                adopt_native_binding_environment(recovered, capture_native_binding_environment(origin));
                auto plan = admitted_scalar_query(origin, decode_native_query(encode_native_query(query)));
                auto project = planning_cast<const c::Project>(plan);
                auto root = planning_cast<const c::Alias>(project->project_list()[0])->child();
                auto change = planning_cast<const c::StringReplace>(root);
                ASSERT_TRUE(change && change->foldable() && change->null_intolerant() && change->throwable());
                auto flip = planning_cast<const c::Reverse>(change->first());
                auto suffix = planning_cast<const c::StringRPad>(change->third());
                ASSERT_TRUE(flip && suffix);
                auto prefix = planning_cast<const c::StringLPad>(flip->child());
                ASSERT_TRUE(prefix);
                auto head = planning_cast<const c::Left>(prefix->first());
                auto tail = planning_cast<const c::Right>(suffix->first());
                ASSERT_TRUE(head && tail);
                EXPECT_TRUE(planning_cast<const c::Cast>(head->right()));
                for (const auto &length : {prefix->second(), suffix->second()}) {
                    const auto cast = planning_cast<const c::Cast>(length);
                    ASSERT_TRUE(cast);
                    EXPECT_EQ(cast->data_type(), d::LogicalType::INTEGER);
                    EXPECT_EQ(cast->child()->data_type(), d::LogicalType::SMALLINT);
                }
                auto fill = planning_cast<const c::Literal>(prefix->third());
                ASSERT_TRUE(fill);
                EXPECT_EQ(fill->value(), d::Value(" "));
                const auto verify = [&](const auto &node, bool fallible) {
                    auto definition = node->function();
                    auto binding = native_string_binding(*node);
                    ASSERT_TRUE(binding);
                    EXPECT_EQ(&*binding.function, &*definition);
                    EXPECT_TRUE(definition->deterministic() && definition->allows_constant_folding());
                    EXPECT_TRUE(definition->propagates_null_arguments() && node->null_intolerant());
                    EXPECT_EQ(definition->throwable(), fallible);
                    auto native = restore_native_scalar_function(recovered, *definition);
                    const auto &slots = native->template Cast<d::BoundFunctionExpression>().GetChildren();
                    ASSERT_EQ(slots.size(), node->children().size());
                    for (size_t i = 0; i < slots.size(); ++i)
                        EXPECT_EQ(slots[i]->GetReturnType(), node->children()[i]->data_type());
                };
                verify(head, true);
                verify(tail, true);
                verify(prefix, true);
                verify(suffix, true);
                verify(flip, false);
                verify(change, false);
                CatalystExpressionCompiler compiler(recovered, c::AttributeSeq({}));
                EXPECT_EQ(compiler.evaluate_constant(root), d::Value("BACDxx"));
            }
        });
    });
    register_ingress("scalar_registry_explain_coverage", [](IngressFixture &fixture) {
        fixture.host.invoke([&](Access &) {
            const auto check = [&](d::Connection &origin, NativeQueryDialect dialect, const cases::Sample &sample) {
                SCOPED_TRACE(sample.name);
                const std::string_view name(sample.name);
                auto query = scalar_constant_query(cases::call(sample.name, sample.arguments,
                    encode_duckdb_type(sample.expected.type())));
                query.dialect = dialect;
                std::string summary;
                admitted_scalar_query(origin, decode_native_query(encode_native_query(query)), &summary);
                // These five spellings lower to Catalyst operators with no UDF.
                if (name == "not" || name == "in" || name == "not_in" || name == "null_if" || name == "distinct_from") {
                    EXPECT_TRUE(summary.empty()) << summary;
                    return;
                }
                // Require the outer operation, even when the sample also
                // contains another function such as ENCODE_UTF8.
                static const std::map<std::string_view, std::string> aliases{
                    {"base64_chunked", "BASE64"}, {"btrim", "TRIM"}, {"ceiling", "CEIL"},
                    {"char_length", "LENGTH"}, {"concat_operator", "||"}, {"log", "LOG10"},
                    {"is_fixed_point_text", "REGEXP_FULL_MATCH"}, {"is_integer_text", "REGEXP_FULL_MATCH"},
                    {"is_floating_point_text", "REGEXP_FULL_MATCH"}, {"mod", "REMAINDER"},
                    {"not_like", "LIKE"}, {"power", "POW"}, {"round_even", "BROUND"},
                    {"sign", "SIGNUM"}, {"strpos", "INSTR"}, {"substring", "Substring"}};
                const auto alias = aliases.find(name);
                const auto logical = alias == aliases.end() ? d::StringUtil::Upper(std::string(name)) : alias->second;
                EXPECT_NE(summary.find("udf logical=" + logical + " physical="), std::string::npos) << summary;
                const auto expect = [&](const char *line) { EXPECT_NE(summary.find(line), std::string::npos) << summary; };
                if (name == "like" || name == "not_like") expect("logical=LIKE physical=main.like_escape kernel=Template");
                if (name == "substring") expect("logical=Substring physical=main.substring kernel=Template");
                if (name == "replace") expect("logical=REPLACE physical=main.replace kernel=Template");
                if (name == "last_day") expect("logical=LAST_DAY physical=main.last_day kernel=Catalog");
                if (name == "base64") expect("logical=BASE64 physical=main.to_base64 kernel=Catalog");
                if (name == "base64_chunked") expect("logical=BASE64 physical=main.to_base64 kernel=Expression");
                if (name == "find_in_set") expect("logical=FIND_IN_SET physical=main.string_split+main.list_position kernel=Expression");
                if (name == "least") expect("logical=LEAST physical=main.least kernel=Catalog");
                if (name == "greatest") expect("logical=GREATEST physical=main.greatest kernel=Catalog");
            };
            for (const auto &profile : dialect_profiles) {
                SCOPED_TRACE(std::string(profile.marker));
                d::Connection origin(fixture.database);
                NativeQuery policy;
                policy.dialect = static_cast<NativeQueryDialect>(profile.id);
                configure_native_query_dialect(origin, policy);
                freeze_native_binding_environment(origin);
                for (const auto &sample : cases::samples()) check(origin, policy.dialect, sample);
            }
        });
    });
    register_ingress("scalar_length_dialect_and_input_restore", [](IngressFixture &fixture) {
        fixture.host.invoke([&](Access &) {
            const auto text = cases::text("花");
            const auto blob = cases::call("encode_utf8", {text}, {LogicalTypeId::Blob});
            for (const auto &profile : dialect_profiles) {
                const auto dialect = static_cast<NativeQueryDialect>(profile.id);
                SCOPED_TRACE(std::string(profile.marker));
                d::Connection origin(fixture.database), recovered(fixture.database);
                auto query = scalar_constant_query(text);
                query.dialect = dialect;
                configure_native_query_dialect(origin, query);
                freeze_native_binding_environment(origin);
                adopt_native_binding_environment(recovered, capture_native_binding_environment(origin));
                CatalystExpressionCompiler compiler(recovered, c::AttributeSeq({}));
                const auto check = [&](const char *name, const Expression &arg, const char *physical, int expected) {
                    SCOPED_TRACE(name);
                    auto input = scalar_constant_query(cases::call(name, {arg}, {LogicalTypeId::Integer}));
                    input.dialect = dialect;
                    std::string summary;
                    const auto plan = admitted_scalar_query(origin, decode_native_query(encode_native_query(input)), &summary);
                    EXPECT_NE(summary.find(std::string("physical=main.") + physical + " kernel=Catalog inputs=" +
                        (arg == text ? "VARCHAR" : "BLOB")), std::string::npos) << summary;
                    const auto project = planning_cast<const c::Project>(plan);
                    const auto root = planning_cast<const c::Alias>(project->project_list()[0])->child();
                    EXPECT_EQ(root->data_type(), d::LogicalType::INTEGER);
                    EXPECT_EQ(compiler.evaluate_constant(root), d::Value::INTEGER(expected));
                };
                check("length", text, profile.text_length == TextLengthPolicy::CharLength ? "char_length" : "length", 1);
                check("length", blob, "octet_length", 3);
                check("octet_length", text, "strlen", 3);
                check("octet_length", blob, "octet_length", 3);
                check("bit_length", text, "bit_length", 24);
                check("bit_length", blob, "bit_length", 24);
            }
        });
    });
    register_ingress("scalar_catalog_date_and_pattern_restore", [](IngressFixture &fixture) {
        fixture.host.invoke([&](Access &) {
            using Apply = c::ApplyFunctionExpression;
            const auto leap_day = cases::call("make_date",
                {integer_expression(2024), integer_expression(2), integer_expression(29)}, {LogicalTypeId::Date});
            const auto exponent = cases::call("is_floating_point_text", {cases::text("-2.3e4")}, {LogicalTypeId::Boolean});
            for (const auto &profile : dialect_profiles) {
                const auto dialect = static_cast<NativeQueryDialect>(profile.id);
                SCOPED_TRACE(std::string(profile.marker));
                d::Connection origin(fixture.database), recovered(fixture.database);
                auto query = scalar_constant_query(leap_day);
                query.dialect = dialect;
                configure_native_query_dialect(origin, query);
                freeze_native_binding_environment(origin);
                adopt_native_binding_environment(recovered, capture_native_binding_environment(origin));
                CatalystExpressionCompiler compiler(recovered, c::AttributeSeq({}));
                const auto verify = [&](const NativeQuery &input, const char *logical, const char *physical,
                        size_t arity, const d::LogicalType &slot, const d::Value &expected, bool strict, bool bind_data) {
                    auto plan = admitted_scalar_query(origin, decode_native_query(encode_native_query(input)));
                    auto project = planning_cast<const c::Project>(plan);
                    auto root = planning_cast<const c::Alias>(project->project_list()[0])->child();
                    auto call = planning_cast<const Apply>(root);
                    ASSERT_TRUE(call);
                    cases::bound<Apply>(logical, physical, NativeScalarKernel::Catalog)(*call);
                    ASSERT_EQ(call->children().size(), arity);
                    EXPECT_EQ(call->null_intolerant(), strict);
                    EXPECT_TRUE(call->foldable() && call->deterministic() && call->function()->throwable());
                    auto restored = restore_native_scalar_function(recovered, *call->function());
                    const auto &native = restored->Cast<d::BoundFunctionExpression>();
                    EXPECT_EQ(native.GetReturnType(), expected.type());
                    ASSERT_EQ(native.GetChildren().size(), arity);
                    for (const auto &child : native.GetChildren()) EXPECT_EQ(child->GetReturnType(), slot);
                    ASSERT_EQ(bool(native.BindInfo()), bind_data);
                    if (bind_data) {
                        auto original = restore_native_scalar_function(origin, *call->function());
                        const auto &bound = original->Cast<d::BoundFunctionExpression>();
                        ASSERT_TRUE(bound.BindInfo() && bound.BindInfo()->Equals(*native.BindInfo()));
                    }
                    EXPECT_EQ(compiler.evaluate_constant(root), expected);
                };
                verify(query, "MAKE_DATE", "main.make_date", 3, d::LogicalType::BIGINT, d::Value::DATE(2024, 2, 29), true, false);
                auto pattern = scalar_constant_query(exponent);
                pattern.dialect = dialect;
                verify(pattern, "REGEXP_FULL_MATCH", "main.regexp_full_match", 2,
                    d::LogicalType::VARCHAR, d::Value::BOOLEAN(true), false, true);
            }
        });
    });
    register_ingress("scalar_catalog_date_and_pattern_boundaries", [](IngressFixture &fixture) {
        fixture.host.invoke([&](Access &) {
            d::Connection connection(fixture.database);
            freeze_native_binding_environment(connection);
            const c::AnnotatedType number{d::LogicalType::BIGINT}, integer{d::LogicalType::INTEGER},
                text{d::LogicalType::VARCHAR};
            rejects([&] { (void)bind_native_query_builtin(connection, "MAKE_DATE", {integer}); },
                "MAKE_DATE invalid UDF argument count");
            rejects([&] { (void)bind_native_query_builtin(connection, "MAKE_DATE", {number, integer, number}); },
                "MAKE_DATE no compatible physical UDF");
            rejects([&] { (void)bind_native_query_builtin(connection, "REGEXP_FULL_MATCH", {text, text, text}); },
                "REGEXP_FULL_MATCH invalid UDF argument count");
            rejects([&] { (void)bind_native_query_builtin(connection, "REGEXP_FULL_MATCH", {text, number}); },
                "REGEXP_FULL_MATCH no compatible physical UDF");
            auto date = bind_native_scalar_function(connection, "main", "make_date", {number, number, number});
            auto match = bind_native_scalar_function(connection, "main", "regexp_full_match", {text, text});
            EXPECT_FALSE(is_native_make_date_function(*date));
            EXPECT_FALSE(is_native_full_match_function(*match));
        });
    });
    register_ingress("scalar_binary_restore", [](IngressFixture &fixture) {
        fixture.host.invoke([&](Access &) {
            const LogicalType text{LogicalTypeId::Varchar}, bytes{LogicalTypeId::Blob};
            const auto encode = cases::call("encode_utf8", {cases::text("花")}, bytes);
            const auto hex = cases::call("hex", {encode}, text);
            const auto unhex = cases::call("unhex", {hex}, bytes);
            const auto decode = cases::call("decode_utf8", {unhex}, text);
            for (const auto &profile : dialect_profiles) {
                const auto dialect = static_cast<NativeQueryDialect>(profile.id);
                SCOPED_TRACE(std::string(profile.marker));
                d::Connection origin(fixture.database), recovered(fixture.database);
                auto query = scalar_constant_query(decode);
                query.dialect = dialect;
                configure_native_query_dialect(origin, query);
                freeze_native_binding_environment(origin);
                adopt_native_binding_environment(recovered, capture_native_binding_environment(origin));
                const auto output = [&](const NativeQuery &input) {
                    const auto plan = admitted_scalar_query(origin, decode_native_query(encode_native_query(input)));
                    auto project = planning_cast<const c::Project>(plan);
                    return planning_cast<const c::Alias>(project->project_list()[0])->child();
                };
                using Apply = c::ApplyFunctionExpression;
                const auto verify = [&](const c::Expression::Ptr &node, const char *name, const char *physical,
                        const d::LogicalType &input, const d::LogicalType &result, bool fallible) {
                    auto call = planning_cast<const Apply>(node);
                    ASSERT_TRUE(call);
                    cases::bound<Apply>(name, physical, NativeScalarKernel::Catalog)(*call);
                    auto definition = call->function();
                    EXPECT_TRUE(definition->deterministic() && definition->allows_constant_folding());
                    EXPECT_TRUE(definition->propagates_null_arguments() && call->null_intolerant());
                    EXPECT_EQ(definition->throwable(), fallible);
                    auto restored = restore_native_scalar_function(recovered, *definition);
                    EXPECT_EQ(restored->GetReturnType(), result);
                    const auto &slots = restored->Cast<d::BoundFunctionExpression>().GetChildren();
                    ASSERT_EQ(slots.size(), 1u);
                    EXPECT_EQ(slots[0]->GetReturnType(), input);
                };
                const auto root = output(query);
                const auto &str = d::LogicalType::VARCHAR;
                const auto &blob = d::LogicalType::BLOB;
                verify(root, "DECODE_UTF8", "main.decode", blob, str, true);
                ASSERT_EQ(root->children().size(), 1u);
                auto guard = planning_cast<const c::If>(root->children()[0]);
                ASSERT_TRUE(guard);
                verify(guard->true_value(), "UNHEX", "main.unhex", str, blob, true);
                ASSERT_EQ(guard->true_value()->children().size(), 1u);
                auto to_hex = guard->true_value()->children()[0];
                ASSERT_EQ(to_hex->children().size(), 1u);
                auto encoded = to_hex->children()[0];
                verify(encoded, "ENCODE_UTF8", "main.encode", str, blob, false);
                CatalystExpressionCompiler compiler(recovered, c::AttributeSeq({}));
                EXPECT_EQ(compiler.evaluate_constant(root), d::Value("花"));
                auto binary = scalar_constant_query(cases::call("bin", {integer_expression(13)}, text));
                binary.dialect = dialect;
                auto bin = output(binary);
                verify(bin, "BIN", "main.bin", d::LogicalType::BIGINT, str, false);
                EXPECT_EQ(compiler.evaluate_constant(bin), d::Value("1101"));
            }
        });
    });
    register_ingress("scalar_binary_boundaries", [](IngressFixture &fixture) {
        fixture.host.invoke([&](Access &) {
            d::Connection connection(fixture.database);
            freeze_native_binding_environment(connection);
            const c::AnnotatedType str{d::LogicalType::VARCHAR}, blob{d::LogicalType::BLOB};
            rejects([&] { (void)bind_native_query_builtin(connection, "BIN", {str}); }, "BIN no compatible physical UDF");
            rejects([&] { (void)bind_native_query_builtin(connection, "UNHEX", {blob}); }, "UNHEX no compatible physical UDF");
            rejects([&] { (void)bind_native_query_builtin(connection, "ENCODE_UTF8", {blob}); }, "ENCODE_UTF8 no compatible");
            rejects([&] { (void)bind_native_query_builtin(connection, "DECODE_UTF8", {str}); }, "DECODE_UTF8 no compatible");
            rejects([&] { (void)bind_native_query_builtin(connection, "DECODE_UTF8", {blob, str}); },
                "DECODE_UTF8 invalid UDF argument count");
            auto generic = bind_native_scalar_function(connection, "main", "bin", {{d::LogicalType::BIGINT}});
            EXPECT_FALSE(is_native_bin_function(*generic));
            const LogicalType text{LogicalTypeId::Varchar}, bytes{LogicalTypeId::Blob};
            const auto unhex = [&](const char *s) { return cases::call("unhex", {cases::text(s)}, bytes); };
            CatalystExpressionCompiler compiler(connection, c::AttributeSeq({}));
            const auto evaluate = [&](const Expression &input) {
                const auto plan = admitted_scalar_query(connection, scalar_constant_query(input));
                auto project = planning_cast<const c::Project>(plan);
                return compiler.evaluate_constant(planning_cast<const c::Alias>(project->project_list()[0])->child());
            };
            EXPECT_EQ(evaluate(cases::call("hex", {unhex("123")}, text)), d::Value("0123"));
            auto malformed = evaluate(unhex("GG"));
            EXPECT_TRUE(malformed.IsNull());
            EXPECT_EQ(malformed.type(), d::LogicalType::BLOB);
            EXPECT_TRUE(evaluate(cases::call("encode_utf8", {null_expression(text)}, bytes)).IsNull());
            const auto invalid = cases::call("decode_utf8", {unhex("FF")}, text);
            rejects([&] { (void)evaluate(cases::call("unhex", {invalid}, bytes)); }, "invalid UTF8");
        });
    });
    register_ingress("scalar_hex_overload_restore", [](IngressFixture &fixture) {
        fixture.host.invoke([&](Access &) {
            d::Connection origin(fixture.database), recovered(fixture.database);
            freeze_native_binding_environment(origin);
            adopt_native_binding_environment(recovered, capture_native_binding_environment(origin));
            const auto verify = [&](Expression input, const d::LogicalType &type, const char *expected) {
                auto query = scalar_constant_query(cases::call("hex", {input}, {LogicalTypeId::Varchar}));
                const auto plan = admitted_scalar_query(origin, decode_native_query(encode_native_query(query)));
                const auto project = planning_cast<const c::Project>(plan);
                ASSERT_TRUE(project && project->project_list().size() == 1);
                const auto alias = planning_cast<const c::Alias>(project->project_list()[0]);
                ASSERT_TRUE(alias);
                const auto hex = planning_cast<const c::ApplyFunctionExpression>(alias->child());
                ASSERT_TRUE(hex && is_native_hex_function(*hex->function()));
                cases::bound<c::ApplyFunctionExpression>("HEX", "main.hex", NativeScalarKernel::Catalog)(*hex);
                auto restored = restore_native_scalar_function(recovered, *hex->function());
                const auto &inputs = restored->Cast<d::BoundFunctionExpression>().GetChildren();
                ASSERT_EQ(inputs.size(), 1u);
                EXPECT_EQ(inputs[0]->GetReturnType(), type);
                CatalystExpressionCompiler compiler(recovered, c::AttributeSeq({}));
                const auto value = compiler.evaluate_constant(alias->child());
                ASSERT_EQ(value.IsNull(), expected == nullptr);
                if (expected) EXPECT_EQ(value.GetValue<std::string>(), expected);
            };
            verify(cases::text("17"), d::LogicalType::VARCHAR, "3137");
            verify(cases::call("encode_utf8", {cases::text("é")}, {LogicalTypeId::Blob}), d::LogicalType::BLOB, "C3A9");
            verify(null_expression({LogicalTypeId::Blob}), d::LogicalType::BLOB, nullptr);
            rejects([&] { (void)bind_native_query_builtin(origin, "HEX", {{d::LogicalType::INTEGER}}); },
                "HEX no compatible physical UDF for (INTEGER)");
            verify(integer_expression(17), d::LogicalType::BIGINT, "11");
        });
    });
    register_ingress("scalar_type_adaptation_restore", [](IngressFixture &fixture) {
        fixture.host.invoke([&](Access &) {
            const auto position = cases::call("strpos", {cases::text("a花"), cases::text("花")}, {LogicalTypeId::Integer});
            const auto repeat = cases::call("repeat", {cases::text("X"), position}, {LogicalTypeId::Varchar});
            for (const auto &profile : dialect_profiles) {
                const auto dialect = static_cast<NativeQueryDialect>(profile.id);
                SCOPED_TRACE(std::string(profile.marker));
                auto query = scalar_constant_query(repeat);
                query.dialect = dialect;
                d::Connection origin(fixture.database), recovered(fixture.database);
                configure_native_query_dialect(origin, query);
                freeze_native_binding_environment(origin);
                adopt_native_binding_environment(recovered, capture_native_binding_environment(origin));
                const auto plan = admitted_scalar_query(origin, decode_native_query(encode_native_query(query)));
                const auto project = planning_cast<const c::Project>(plan);
                ASSERT_TRUE(project && project->project_list().size() == 1);
                const auto alias = planning_cast<const c::Alias>(project->project_list()[0]);
                ASSERT_TRUE(alias);
                const auto outer = planning_cast<const c::StringRepeat>(alias->child());
                ASSERT_TRUE(outer && outer->binding_matches_input());
                const auto count = planning_cast<const c::Cast>(outer->right());
                ASSERT_TRUE(count && count->binding_matches_input());
                EXPECT_EQ(count->data_type(), d::LogicalType::BIGINT);
                const auto exposed = planning_cast<const c::Cast>(count->child());
                ASSERT_TRUE(exposed && exposed->binding_matches_input());
                EXPECT_EQ(exposed->data_type(), d::LogicalType::INTEGER);
                const auto inner = planning_cast<const c::StringInstr>(exposed->child());
                ASSERT_TRUE(inner && inner->binding_matches_input());
                auto restored = restore_native_scalar_function(recovered, *inner->function());
                EXPECT_EQ(restored->GetReturnType(), d::LogicalType::BIGINT);
                restored = restore_native_scalar_function(recovered, *outer->function());
                const auto &inputs = restored->Cast<d::BoundFunctionExpression>().GetChildren();
                ASSERT_EQ(inputs.size(), 2u);
                EXPECT_EQ(inputs[0]->GetReturnType(), d::LogicalType::VARCHAR);
                EXPECT_EQ(inputs[1]->GetReturnType(), d::LogicalType::BIGINT);
                CatalystExpressionCompiler compiler(recovered, c::AttributeSeq({}));
                EXPECT_EQ(compiler.evaluate_constant(alias->child()), d::Value("XX"));
            }
        });
    });
    register_ingress("scalar_type_adaptation_rejections", [](IngressFixture &fixture) {
        fixture.host.invoke([&](Access &) {
            d::Connection connection(fixture.database);
            // Only ingress may introduce a conversion. Restoring or compiling
            // a physical definition with an unadapted slot must fail.
            rejects([&] { (void)bind_native_repeat_function(connection,
                {{d::LogicalType::VARCHAR}, {d::LogicalType::INTEGER}}); }, "plain BIGINT");
            rejects([&] { (void)bind_native_instr_function(connection,
                {{d::LogicalType::VARCHAR}, {d::LogicalType::BLOB}}); }, "plain VARCHAR");
            rejects([&] { (void)bind_native_left_function(connection,
                {{d::LogicalType::VARCHAR}, {d::LogicalType::INTEGER}}); }, "plain BIGINT");
            rejects([&] { (void)bind_native_lpad_function(connection,
                {{d::LogicalType::VARCHAR}, {d::LogicalType::BIGINT}, {d::LogicalType::VARCHAR}}); },
                "plain INTEGER");
            auto pad = bind_native_rpad_function(connection,
                {{d::LogicalType::VARCHAR}, {d::LogicalType::INTEGER}, {d::LogicalType::VARCHAR}});
            std::vector<d::unique_ptr<d::Expression>> args;
            args.push_back(d::make_uniq<d::BoundConstantExpression>(d::Value(d::LogicalType::VARCHAR)));
            args.push_back(d::make_uniq<d::BoundConstantExpression>(d::Value::INTEGER(3)));
            args.push_back(d::make_uniq<d::BoundConstantExpression>(d::Value::INTEGER(1)));
            rejects([&] { (void)compile_native_rpad_function(connection, *pad, std::move(args)); },
                "argument type changed");
            auto repeat = bind_native_repeat_function(connection,
                {{d::LogicalType::VARCHAR}, {d::LogicalType::BIGINT}});
            std::vector<d::unique_ptr<d::Expression>> inputs;
            inputs.push_back(d::make_uniq<d::BoundConstantExpression>(d::Value("x")));
            inputs.push_back(d::make_uniq<d::BoundConstantExpression>(d::Value::INTEGER(2)));
            rejects([&] { (void)compile_native_repeat_function(connection, *repeat, std::move(inputs)); },
                "argument type changed");
            auto restored = restore_native_scalar_function(connection, *repeat);
            EXPECT_EQ(restored->GetReturnType(), d::LogicalType::VARCHAR);
        });
    });
    register_trim_restore<c::StringTrim>("trim_dialect_restore", "btrim", "TRIM", "main.trim",
        "\u00a0x\u2003", "x");
    register_trim_restore<c::StringTrimLeft>("ltrim_dialect_restore", "ltrim", "LTRIM", "main.ltrim",
        "\u00a0x\u2003 ", "x\u2003 ");
    register_trim_restore<c::StringTrimRight>("rtrim_dialect_restore", "rtrim", "RTRIM", "main.rtrim",
        " \u00a0x\u2003", " \u00a0x");
    register_ingress("pg_division_checks_result_after_overload_selection", [](IngressFixture &fixture) {
        fixture.host.invoke([&](Access &) {
            auto divide = [](Expression left, Expression right, LogicalTypeId hint) {
                BoundExpression value{ExpressionKind::Divide, {hint}, true};
                value.children = {left, right};
                return std::make_shared<const BoundExpression>(std::move(value));
            };
            auto pg = [](Expression value) {
                auto query = scalar_constant_query(value);
                query.dialect = NativeQueryDialect::Postgres174V1;
                return query;
            };
            const auto mixed = divide(decimal_expression("7.00"), integer_expression(2), LogicalTypeId::Double);
            auto query = pg(mixed);
            d::Connection origin(fixture.database), recovered(fixture.database);
            configure_native_query_dialect(origin, query);
            freeze_native_binding_environment(origin);
            adopt_native_binding_environment(recovered, capture_native_binding_environment(origin));
            const auto project = planning_cast<const c::Project>(admitted_scalar_query(origin, query));
            ASSERT_TRUE(project && project->project_list().size() == 1);
            const auto alias = planning_cast<const c::Alias>(project->project_list()[0]);
            ASSERT_TRUE(alias);
            const auto bound = planning_cast<const c::Divide>(alias->child());
            ASSERT_TRUE(bound && bound->binding_matches_input());
            EXPECT_EQ(bound->left()->data_type(), d::LogicalType::DOUBLE);
            EXPECT_EQ(bound->right()->data_type(), d::LogicalType::DOUBLE);
            CatalystExpressionCompiler compiler(recovered, c::AttributeSeq({}));
            EXPECT_EQ(compiler.evaluate_constant(bound), d::Value::DOUBLE(3.5));
            for (auto hint : {LogicalTypeId::Float, LogicalTypeId::Integer}) {
                const auto wrong = pg(divide(integer_expression(7), integer_expression(2), hint));
                rejects([&] { (void)build_readable_query(origin, wrong); }, "bound DOUBLE");
            }
            const auto narrowed = pg(cast_expression(mixed, {LogicalTypeId::Float}));
            EXPECT_TRUE(admitted_scalar_query(origin, narrowed)->resolved());
        });
    });
    register_ingress("division_policy_restore", [](IngressFixture &fixture) {
        fixture.host.invoke([&](Access &) {
            using K = NativeScalarKernel;
            BoundExpression divide{ExpressionKind::Divide, {LogicalTypeId::Double}, true};
            divide.children = {cases::real("7"), cases::real("-0.0")};
            auto query = scalar_constant_query(std::make_shared<const BoundExpression>(divide));
            for (const auto &profile : dialect_profiles) {
                SCOPED_TRACE(std::string(profile.marker));
                query.dialect = static_cast<NativeQueryDialect>(profile.id);
                query.spark_ansi.reset();
                if (profile.supports_spark_ansi()) query.spark_ansi = false;
                d::Connection origin(fixture.database), recovered(fixture.database);
                configure_native_query_dialect(origin, query);
                freeze_native_binding_environment(origin);
                adopt_native_binding_environment(recovered, capture_native_binding_environment(origin));
                const auto plan = admitted_scalar_query(origin, query);
                const auto project = planning_cast<const c::Project>(plan);
                ASSERT_TRUE(project && project->project_list().size() == 1);
                const auto alias = planning_cast<const c::Alias>(project->project_list()[0]);
                ASSERT_TRUE(alias);
                const auto expected = profile.arithmetic == DialectArithmetic::Checked ? K::GuardedFloatingError :
                    profile.supports_spark_ansi() ? K::GuardedFloatingNull : K::FloatingIEEE;
                cases::bound<c::Divide>("DIVIDE", "main./", expected)(*alias->child());
                CatalystExpressionCompiler compiler(recovered, c::AttributeSeq({}));
                if (profile.arithmetic == DialectArithmetic::Checked) {
                    rejects([&] { (void)compiler.evaluate_constant(alias->child()); }, "zero");
                } else {
                    const auto value = compiler.evaluate_constant(alias->child());
                    if (profile.supports_spark_ansi()) EXPECT_TRUE(value.IsNull());
                    else EXPECT_EQ(value.GetValue<double>(), -std::numeric_limits<double>::infinity());
                }
            }
        });
    });
    for (const auto &sample : cases::samples())
        register_scalar_sample(std::string("scalar_registry_") + sample.name, sample);
    // The unary LOG alias and fixed-point example alone cannot distinguish
    // the binary logarithm or a floating-point regex accepting exponents.
    register_scalar_sample("scalar_registry_binary_log", {"log", cases::Scope::Common,
        {cases::real("2"), cases::real("2")}, d::Value::DOUBLE(1),
        cases::bound<c::Logarithm>("LOGARITHM", "main.log")});
    register_scalar_sample("scalar_registry_fixed_rejects_exponent", {"is_fixed_point_text", cases::Scope::NativeOnly,
        {cases::text("2e3")}, d::Value::BOOLEAN(false),
        cases::bound<c::ApplyFunctionExpression>("REGEXP_FULL_MATCH", "main.regexp_full_match")});

    using K = NativeScalarKernel;
    using V = d::Value;
    using Apply = c::ApplyFunctionExpression;
    register_scalar_sample("scalar_default_substring_tail", {"substring", cases::Scope::Common,
        {cases::text("a花b"), integer_control(2)}, V("花b"),
        cases::bound<c::Substring>("Substring", "main.substring")});
    register_scalar_sample("scalar_default_lpad_space", {"lpad", cases::Scope::Common,
        {cases::text("a"), integer_control(3)}, V("  a"),
        cases::bound<c::StringLPad>("LPAD", "main.lpad")});
    register_scalar_sample("scalar_default_rpad_space", {"rpad", cases::Scope::Common,
        {cases::text("a"), integer_control(3)}, V("a  "),
        cases::bound<c::StringRPad>("RPAD", "main.rpad")});
    register_scalar_sample("scalar_default_concat_ws_null", {"concat_ws", cases::Scope::Common,
        {cases::text("/")}, V(""), cases::bound<c::ConcatWs>("CONCAT_WS", "main.concat_ws")});
    register_runtime_precision("round", "ROUND", "main.round", 126, -130);
    register_runtime_precision("trunc", "TRUNC", "main.trunc", 125, -120);
    const auto decimal = decimal_expression("123.59");
    register_scalar_sample("scalar_round_decimal", {"round", cases::Scope::Common,
        {decimal, integer_control(1)}, V::DECIMAL(int32_t(1236), 5, 1),
        cases::bound<c::Round>("ROUND", "main.round", K::FrozenPrecision)});
    register_scalar_sample("scalar_trunc_decimal", {"trunc", cases::Scope::Common,
        {decimal, integer_control(1)}, V::DECIMAL(int32_t(1235), 5, 1),
        cases::bound<Apply>("TRUNC", "main.trunc", K::FrozenPrecision)});
    const auto blob = cases::call("encode_utf8", {cases::text("花")}, {LogicalTypeId::Blob});
    register_scalar_sample("scalar_length_blob", {"length", cases::Scope::Common, {blob}, V::INTEGER(3),
        cases::wrapped<c::Cast>(cases::bound<c::Length>("LENGTH", "main.octet_length"))});
    register_scalar_sample("scalar_length_null", {"length", cases::Scope::Common,
        {null_expression({LogicalTypeId::Varchar})}, V(d::LogicalType::INTEGER),
        cases::wrapped<c::Cast>(cases::bound<c::Length>("LENGTH", "main.length"))});
    register_scalar_sample("scalar_last_day_non_leap", {"last_day", cases::Scope::NativeOnly,
        {cast_expression(cases::text("2023-02-01"), {LogicalTypeId::Date})}, V::DATE(2023, 2, 28), cases::shape<c::LastDay>});
    register_scalar_sample("scalar_make_date_null", {"make_date", cases::Scope::NativeOnly,
        {integer_expression(2024), null_expression({LogicalTypeId::BigInt}), integer_expression(29)},
        V(d::LogicalType::DATE), cases::bound<Apply>("MAKE_DATE", "main.make_date")});
    const auto invalid = cases::call("make_date",
        {integer_expression(2023), integer_expression(2), integer_expression(29)}, {LogicalTypeId::Date});
    register_scalar_query("scalar_make_date_invalid", scalar_constant_query(invalid),
        [](d::Connection &connection, const c::Project &, const c::Expression::Ptr &expression) {
            cases::bound<Apply>("MAKE_DATE", "main.make_date")(*expression);
            CatalystExpressionCompiler compiler(connection, c::AttributeSeq({}));
            rejects([&] { compiler.evaluate_constant(expression); }, "Date out of range");
        });
}

void register_ingress_cases() {
    register_scalar_contract_cases();
    register_ingress("type_range_expression_lp_construction", run_on_owner<range_expression_lp_construction>);
    register_ingress("type_pg_navigation_default_binding", run_on_owner<pg_navigation_default_binding>);
    register_ingress("type_pg_decimal_avg_binding", run_on_owner<pg_decimal_avg_binding>);
    register_ingress("type_pg_arithmetic_binding", run_on_owner<pg_arithmetic_binding>);
    register_ingress("type_pg_conditional_binding", run_on_owner<pg_conditional_binding>);
    register_ingress("type_pg_computation_result_types", run_on_owner<pg_computation_result_types>);
    register_ingress("type_duckdb_aggregate_output_types", run_on_owner<duckdb_aggregate_output_types>);
    register_ingress("type_pg_values_division_binding", run_on_owner<pg_values_division_binding>);
    register_ingress("type_pg_comparison_binding", run_on_owner<pg_comparison_binding>);
    register_ingress("type_duckdb_comparison_coercion", run_on_owner<duckdb_comparison_coercion>);
    register_ingress("type_duckdb_set_common_types", run_on_owner<duckdb_set_common_types>);
    register_ingress("type_pg_quantified_binding", run_on_owner<pg_quantified_binding>);
    register_ingress("type_duckdb_subquery_comparison_coercion", run_on_owner<duckdb_subquery_comparison_coercion>);
    register_ingress("type_quantified_predicate_lp_ingress", run_on_owner<quantified_predicate_lp_ingress>);
    register_ingress("type_ordered_quantified_lp_ingress", run_on_owner<ordered_quantified_lp_ingress>);
    register_ingress("type_total_leaf_quantified_lp_ingress", run_on_owner<total_leaf_quantified_lp_ingress>);
    register_ingress("type_conditional_result_types", run_on_owner<conditional_result_types>);
    register_ingress("type_pg_in_list_binding", run_on_owner<pg_in_list_binding>);
    register_ingress("type_in_list_lp_ingress", run_on_owner<in_list_lp_ingress>);
    register_ingress("type_repeat_lp_ingress", run_on_owner<repeat_lp_ingress>);
    register_ingress("type_instr_lp_ingress", run_on_owner<instr_lp_ingress>);
    register_ingress("type_replace_lp_ingress", run_on_owner<replace_lp_ingress>);
    register_ingress("type_trim_lp_ingress", run_on_owner<trim_lp_ingress>);
    register_ingress("type_ltrim_lp_ingress", run_on_owner<ltrim_lp_ingress>);
    register_ingress("type_rtrim_lp_ingress", run_on_owner<rtrim_lp_ingress>);
    register_ingress("type_lpad_lp_ingress", run_on_owner<lpad_lp_ingress>);
    register_ingress("type_rpad_lp_ingress", run_on_owner<rpad_lp_ingress>);
    register_ingress("type_left_lp_ingress", run_on_owner<left_lp_ingress>);
    register_ingress("type_right_lp_ingress", run_on_owner<right_lp_ingress>);
    register_ingress("type_reverse_lp_ingress", run_on_owner<reverse_lp_ingress>);
    register_ingress("type_concat_ws_lp_ingress", run_on_owner<concat_ws_lp_ingress>);
    register_ingress("type_date_extract_lp_ingress", run_on_owner<date_extract_lp_ingress>);
    register_ingress("type_interval_extract_lp_binding", run_on_owner<interval_extract_lp_binding>);
    register_ingress("type_trunc_lp_ingress", run_on_owner<trunc_lp_ingress>);
    register_ingress("type_remainder_lp_ingress", run_on_owner<remainder_lp_ingress>);
    register_ingress("type_case_conversion_lp_ingress", run_on_owner<case_conversion_lp_ingress>);
    register_ingress("type_text_length_lp_ingress", run_on_owner<text_length_lp_ingress>);
    register_ingress("type_concat_lp_ingress", run_on_owner<concat_lp_ingress>);
    register_ingress("type_like_lp_ingress", run_on_owner<like_lp_ingress>);
    register_ingress("type_substring_lp_ingress", run_on_owner<substring_lp_ingress>);
    register_ingress("type_nullif_lp_ingress", run_on_owner<nullif_lp_ingress>);
    register_ingress("type_least_lp_ingress", run_on_owner<least_lp_ingress>);
    register_ingress("type_greatest_lp_ingress", run_on_owner<greatest_lp_ingress>);
    register_ingress("type_ascii_lp_ingress", run_on_owner<ascii_lp_ingress>);
    register_ingress("type_chr_lp_ingress", run_on_owner<chr_lp_ingress>);
    register_ingress("type_floor_lp_ingress", run_on_owner<floor_lp_ingress>);
    register_ingress("type_ceil_lp_ingress", run_on_owner<ceil_lp_ingress>);
    register_ingress("type_sign_lp_ingress", run_on_owner<sign_lp_ingress>);
    register_ingress("type_sqrt_lp_ingress", run_on_owner<sqrt_lp_ingress>);
    register_ingress("type_cbrt_lp_ingress", run_on_owner<cbrt_lp_ingress>);
    register_ingress("type_exp_lp_ingress", run_on_owner<exp_lp_ingress>);
    register_ingress("type_round_lp_ingress", run_on_owner<round_lp_ingress>);
    register_ingress("type_round_control_lp_ingress", run_on_owner<round_control_lp_ingress>);
    register_ingress("type_ln_lp_ingress", run_on_owner<ln_lp_ingress>);
    register_ingress("type_log10_lp_ingress", run_on_owner<log10_lp_ingress>);
    register_ingress("type_logarithm_lp_ingress", run_on_owner<logarithm_lp_ingress>);
    register_ingress("type_power_lp_ingress", run_on_owner<power_lp_ingress>);

    register_ingress("ordinal_series_lp_ingress", [](IngressFixture &fixture) {
        fixture.host.invoke([&](Access &) {
            ordinal_series_lp_ingress(
                NativePlanningConnection::create(std::make_unique<d::Connection>(fixture.database)));
        });
    });
    register_ingress("integer_series_generator_lp_contract", run_on_owner<integer_series_generator_lp_contract>);
    register_ingress("project_set_lp_ingress", run_on_owner<project_set_lp_ingress>);
    register_ingress("row_project_set_lp_ingress", run_on_owner<row_project_set_lp_ingress>);
    register_ingress("ordinal_lateral_lp_ingress", run_on_owner<ordinal_lateral_lp_ingress>);
    register_ingress("scalar_project_set_lp_ingress", run_on_owner<scalar_project_set_lp_ingress>);
    register_ingress("arithmetic_project_set_lp_ingress", run_on_owner<arithmetic_project_set_lp_ingress>);
    register_ingress("layered_project_set_lp_ingress", run_on_owner<layered_project_set_lp_ingress>);
    register_ingress("parallel_project_set_lp_ingress", run_on_owner<parallel_project_set_lp_ingress>);
    register_ingress("parallel_ordinal_input_lp_ingress", run_on_owner<parallel_ordinal_input_lp_ingress>);
    register_ingress("grouping_lp_ingress", run_on_owner<grouping_lp_ingress>);
    register_ingress("values_lp_ingress", run_on_owner<values_lp_ingress>);
    register_ingress("dialect_admission", run_on_owner<dialect_admission>);
    register_ingress("zero_column_project", run_on_owner<zero_column_project>);
    register_ingress("prepared_fixed_projection_closure", run_on_owner<prepared_fixed_projection_closure>);
    register_ingress("scan_filter_project", run_on_owner<scan_filter_project>);
    register_ingress("materialized_cte_lp_ingress", run_on_owner<materialized_cte_lp_ingress>);
    register_ingress("recursive_cte_lp_ingress", run_on_owner<recursive_cte_lp_ingress>);
    register_ingress("sample_lp_ingress", run_on_owner<sample_lp_ingress>);
    register_ingress("selection_lp_ingress", run_on_owner<selection_lp_ingress>);
    register_ingress("terminal_clauses", run_on_owner<terminal_clauses>);
    register_ingress("frozen_slice_counts", run_on_owner<frozen_slice_counts>);
    register_ingress("expression_slice_counts", run_on_owner<expression_slice_counts>);
    register_ingress("arithmetic_terminal_order", run_on_owner<arithmetic_terminal_order>);
    register_ingress("arithmetic_project", run_on_owner<arithmetic_project>);
    register_ingress("arithmetic_filter", run_on_owner<arithmetic_filter>);
    register_ingress("arithmetic_filter_scope", run_on_owner<arithmetic_filter_scope>);
    register_ingress("typed_scalar_closure", run_on_owner<typed_scalar_closure>);
    register_ingress("arithmetic_sort_preparation", run_on_owner<arithmetic_sort_preparation>);
    register_ingress("hidden_terminal_order", run_on_owner<hidden_terminal_order>);
    register_ingress("joins", run_on_owner<joins>);
    register_ingress("merged_join_columns", run_on_owner<merged_join_columns>);
    register_ingress("aggregates", run_on_owner<aggregates>);
    register_ingress("window_terminal_ingress", run_on_owner<window_terminal_ingress>);
    register_ingress("window_child_ingress", run_on_owner<window_child_ingress>);
    register_ingress("ranking_window_ingress", run_on_owner<ranking_window_ingress>);
    register_ingress("navigation_constant_frame_lp_ingress", run_on_owner<navigation_constant_frame_lp_ingress>);
    register_ingress("controlled_value_window_lp_ingress", run_on_owner<controlled_value_window_lp_ingress>);
    register_ingress("first_last_value_lp_ingress", run_on_owner<first_last_value_lp_ingress>);
    register_ingress("window_function_lp_ingress", run_on_owner<window_function_lp_ingress>);
    register_ingress("excluded_window_lp_ingress", run_on_owner<excluded_window_lp_ingress>);
    register_ingress("static_rows_window_lp_ingress", run_on_owner<static_rows_window_lp_ingress>);
    register_ingress("typed_rows_window_lp_ingress", run_on_owner<typed_rows_window_lp_ingress>);
    register_ingress("total_constant_frame_lp_ingress", run_on_owner<total_constant_frame_lp_ingress>);
    register_ingress("groups_window_lp_ingress", run_on_owner<groups_window_lp_ingress>);
    register_ingress("groups_null_offsets", run_on_owner<groups_null_offsets>);
    register_ingress("frozen_range_window_lp_ingress", run_on_owner<frozen_range_window_lp_ingress>);
    register_ingress("typed_range_window_lp_ingress", run_on_owner<typed_range_window_lp_ingress>);
    register_ingress("total_constant_range_lp_ingress", run_on_owner<total_constant_range_lp_ingress>);
    register_ingress("calendar_range_window_lp_ingress", run_on_owner<calendar_range_window_lp_ingress>);
    register_ingress("null_range_window_lp_ingress", run_on_owner<null_range_window_lp_ingress>);
    register_ingress("window_scope_lp_ingress", run_on_owner<window_scope_lp_ingress>);
    register_ingress("rtrim_window_key_ingress", run_on_owner<rtrim_window_key_ingress>);
    register_ingress("partitioned_ranking_window_ingress", run_on_owner<partitioned_ranking_window_ingress>);
    register_ingress("expression_subquery_ingress", run_on_owner<expression_subquery_ingress>);
    register_ingress("native_subquery_output_types", run_on_owner<native_subquery_output_types>);
    register_ingress("lateral_lp_ingress", run_on_owner<lateral_lp_ingress>);
    register_ingress("lateral_values_lp_ingress", run_on_owner<lateral_values_lp_ingress>);
    register_ingress("nested_outer_scope_ingress", run_on_owner<nested_outer_scope_ingress>);
    register_ingress("set_native_return_bridge", run_on_owner<set_native_return_bridge>);
    register_ingress("union_native_return_bridge", run_on_owner<union_native_return_bridge>);
    register_ingress("union_aggregate_consumers", run_on_owner<union_aggregate_consumers>);
    register_ingress("union_window_consumers", run_on_owner<union_window_consumers>);
    register_ingress("union_join_consumers", run_on_owner<union_join_consumers>);
    register_ingress("source_free", run_on_owner<source_free>);

    register_ingress("read_provider", [](IngressFixture &fixture) {
        read_provider(fixture.host, fixture.connection);
    });
}
} // namespace

int main(int argc, char **argv) {
    register_ingress_cases();
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
