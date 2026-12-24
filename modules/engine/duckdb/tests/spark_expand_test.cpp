#include <duckdb/parser/statement/select_statement.hpp>
#include "lemo/catalyst/expressions/monotonically_increasing_id.hpp"
#include "lemo/native_planning/offset.hpp"
#include "lemo/execution/datasources/v2/merge_rows_exec.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/catalyst/analysis/stack_type_coercion.hpp"
#include <limits>
#include "lemo/native_planning/state.hpp"
#include "lemo/spark_task/generate.hpp"
#include "lemo/catalyst/expressions/generators.hpp"
#include "lemo/spark_task/replicate_rows.hpp"
#include <duckdb/planner/operator/logical_get.hpp>
#include <duckdb.hpp>
#include "lemo/native_planning/fragment_compilation.hpp"
#include "lemo/native_planning/task.hpp"
#include <duckdb/planner/expression/bound_constant_expression.hpp>
#include "../../../../tests/planning_fixture.hpp"
#include "../../../query/execution/tests/managed_physical_fixture.hpp"
#include "../../../query/catalyst/tests/planner_conf_fixture.hpp"
#include "lemo/native_planning/planning_connection.hpp"
#include "lemo/spark_task/expand.hpp"
#include "lemo/spark_task/region.hpp"
#include "lemo/execution/spark_planner.hpp"
#include "lemo/execution/exchange/ensure_requirements.hpp"
#include "lemo/execution/exchange/validate_requirements.hpp"
#include "lemo/execution/basic_physical_operators.hpp"
#include "lemo/native_planning/catalyst_aggregate.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include "lemo/native_planning/catalyst_callable.hpp"
#include "lemo/catalyst/expressions/apply_function_expression.hpp"
#include "lemo/catalyst/expressions/cast.hpp"
#include "lemo/catalyst/optimizer/rewrite_distinct_aggregates.hpp"
#include "lemo/catalyst/expressions/null_expressions.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include <duckdb/parser/statement/logical_plan_statement.hpp>
#include <duckdb/planner/planner.hpp>
#include <duckdb/main/client_context.hpp>
#include <duckdb/planner/binder.hpp>
#include <duckdb/planner/expression/bound_function_expression.hpp>
#include <duckdb/planner/expression/bound_unnest_expression.hpp>
#include <duckdb/planner/operator/logical_projection.hpp>
#include <duckdb/function/scalar/struct_utils.hpp>
#include "lemo/native_planning/row_domain_binding.hpp"
#include <iostream>
namespace {
namespace c=lemo::catalyst;namespace e=lemo::execution;namespace d=duckdb;
using lemo::test::planning_node;using lemo::test::planning_cast;
void check(bool value,const char *message){if(!value)throw std::runtime_error(message);}
template<class F>void rejects(F action,const char *text){try{action();}catch(const std::exception &error){if(std::string(error.what()).find(text)!=std::string::npos)return;throw;}throw std::runtime_error("expected rejection");}
std::vector<lemo::NativeFragmentInput> fragment_input(
    d::Connection &connection, const lemo::NativeFragmentSource &source, const std::string &sql) {
    auto statements = connection.ExtractStatements(sql);
    check(statements.size() == 1, "expected one fragment input query");
    std::vector<lemo::NativeFragmentInput> inputs;
    inputs.push_back({source, std::move(statements.front()->Cast<d::SelectStatement>().node), {}});
    return inputs;
}
class Input final:public e::LeafExecNode{
    using Output=c::FieldCodec<Attributes>::Stored;using Order=c::FieldCodec<c::SortOrder::Ordering>::Stored;
    struct GCArgs{GCBase base;std::tuple<Output,cppgc::Member<const c::Partitioning>,Order> fields;};friend struct c::NodeFactory<Input>;
    static GCArgs prepare(e::PlanningOwnerAccess &access,Attributes output,c::PartitioningPtr partitioning,c::SortOrder::Ordering order={}){return {{capture_origin(),prepare_children(access,{})},{c::FieldCodec<Attributes>::store(access,std::move(output)),access.member(partitioning),c::FieldCodec<c::SortOrder::Ordering>::store(access,std::move(order))}};}
public:
    Input(e::PlanningOwnerAccess &access,GCArgs &&args)noexcept:LeafExecNode(access,std::move(args.base)),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *visitor)const override{LeafExecNode::Trace(visitor);fields_.Trace(visitor);}
    Attributes output()const override{auto access=c::CurrentAccess::get();return c::FieldRead<Output>::read(access,fields_.get<0>());}
    c::PartitioningPtr output_partitioning()const override{auto access=c::CurrentAccess::get();return access.local(fields_.get<1>());}
    c::SortOrder::Ordering output_ordering()const override{auto access=c::CurrentAccess::get();return c::FieldRead<Order>::read(access,fields_.get<2>());}
    std::string node_name()const override{return "NativeInputFixture";}
    std::string arg_string(int32_t)const override{return {};}
    std::string code_arguments()const override{return {};}
    JsonFields json_fields()const override{return {};}
protected:
    Expressions expression_arguments()const override{return {};}
    Ptr copy_with_children(Children children)const override{check(children.empty(),"leaf has no children");return planning_node<Input>(output(),output_partitioning(),output_ordering());}
    Ptr copy_with_expressions(Expressions expressions)const override{check(expressions.empty(),"leaf has no expressions");return copy_with_children({});}
    bool same_parameters(const e::SparkPlan &other)const override{return output()==static_cast<const Input&>(other).output();}
    size_t parameter_hash()const override{return output().size();}
    e::PlanningRDD::Ptr do_execute()const override{throw std::logic_error("fixture source is supplied as a native tree");}
private:c::PlanningFields<Output,cppgc::Member<const c::Partitioning>,Order> fields_;
};
class InputStrategy final:public e::SparkStrategy {
    struct GCArgs{std::tuple<cppgc::Member<const c::LogicalPlan>,cppgc::Member<const e::SparkPlan>> fields;};friend struct c::NodeFactory<InputStrategy>;
    static GCArgs prepare(e::PlanningOwnerAccess &access,c::LogicalPlan::Ptr logical,e::SparkPlan::Ptr physical){return {{access.member(logical),access.member(physical)}};}
public:
    InputStrategy(e::PlanningOwnerAccess &access,GCArgs &&args)noexcept:SparkStrategy(access),fields_(std::move(args.fields)){}
    Candidates apply(const c::LogicalPlan::Ptr &logical)const override{auto access=c::CurrentAccess::get();return logical==access.local(fields_.get<0>())?Candidates{access.local(fields_.get<1>())}:Candidates{};}
    void Trace(cppgc::Visitor *visitor)const override{SparkStrategy::Trace(visitor);fields_.Trace(visitor);}
private:c::PlanningFields<cppgc::Member<const c::LogicalPlan>,cppgc::Member<const e::SparkPlan>> fields_;
};
class Planner final:public e::SparkPlanner {
    using Stored=c::FieldCodec<std::vector<StrategyPtr>>::Stored;
    struct GCArgs{std::tuple<Stored> fields;};friend struct c::NodeFactory<Planner>;
    static GCArgs prepare(e::PlanningOwnerAccess &access){return {{c::FieldCodec<std::vector<StrategyPtr>>::store(access,{})}};}
public:
    Planner(e::PlanningOwnerAccess &access,GCArgs &&args)noexcept:SparkPlanner(access),fields_(std::move(args.fields)){}
    void configure(std::vector<StrategyPtr> values)const{auto access=c::CurrentAccess::get();fields_.get<0>()=c::FieldCodec<std::vector<StrategyPtr>>::store(access,std::move(values));}
    std::vector<StrategyPtr> strategies()const override{auto access=c::CurrentAccess::get();return c::FieldRead<Stored>::read(access,fields_.get<0>());}
    void Trace(cppgc::Visitor *visitor)const override{SparkPlanner::Trace(visitor);fields_.Trace(visitor);}
private:mutable c::PlanningFields<Stored> fields_;
};
using Native=c::QualifiedNative<lemo::NativePlanningConnection>;
class Backend final:public e::SparkPlannerBackend {
    struct GCArgs{std::tuple<Native> fields;};friend struct c::NodeFactory<Backend>;
    static GCArgs prepare(e::PlanningOwnerAccess &,lemo::NativePlanningConnection owner){return {{c::qualify_native(std::move(owner))}};}
public:
    Backend(e::PlanningOwnerAccess &access,GCArgs &&args)noexcept:SparkPlannerBackend(access),fields_(std::move(args.fields)){}
    e::SparkPlan::Ptr make_aggregate(e::aggregate::AggregateExecRequest request)const override{
        auto support=lemo::qualify_native_hash_aggregate(*fields_.get<0>().get().get(),request);
        return planning_node<e::aggregate::HashAggregateExec>(request.required_child_distribution_expressions,request.is_streaming,request.num_shuffle_partitions,request.grouping_expressions,request.aggregate_expressions,request.aggregate_attributes,request.initial_input_buffer_offset,request.result_expressions,request.child,std::move(support));
    }
    c::Expression::Ptr normalize_key(const c::Expression::Ptr &key)const override{return key;}
    e::PlanningBorrow<const c::Literal> default_literal(const c::Expression::Ptr &)const override{throw std::logic_error("unused fixture default");}
    bool hash_key_supported(const c::Expression::Ptr &)const override{throw std::logic_error("unused fixture hash");}
    bool orderable_keys(const c::Expression::Children &)const override{throw std::logic_error("unused fixture ordering");}
    e::PlanningBorrow<const c::HintErrorHandler> hint_error_handler()const override{throw std::logic_error("unused fixture hints");}
    void Trace(cppgc::Visitor *visitor)const override{SparkPlannerBackend::Trace(visitor);fields_.Trace(visitor);}
private:c::PlanningFields<Native> fields_;
};
auto attribute(const char *name){return planning_node<c::AttributeReference>(name,d::LogicalType::INTEGER);}
auto input(d::Connection &con,const std::string &sql){
    auto statements=con.ExtractStatements(sql);d::unique_ptr<d::LogicalOperator> result;
    con.context->RunFunctionInTransaction([&]{d::Planner planner(*con.context);planner.CreatePlan(std::move(statements.at(0)));result=std::move(planner.plan);});return result;
}
auto execute(d::Connection &con,d::unique_ptr<d::LogicalOperator> plan){plan->ResolveOperatorTypes();auto result=con.Query(d::make_uniq<d::LogicalPlanStatement>(std::move(plan)));result->Complete();if(result->HasError())result->ThrowError();return result;}
lemo::StorageSchema named_task_output(lemo::StorageSchema schema, const lemo::NativeLogicalPlan &plan) {
    check(schema.size() == plan.names.size(), "compiled output schema width differs");
    for (size_t i = 0; i < schema.size(); ++i) schema[i].name = plan.names[i].GetIdentifierName();
    return schema;
}
void replicate_rows_contract() {
    for (bool wide : {false, true}) {
        d::DuckDB database(nullptr); d::Connection sender(database);
        auto count = planning_node<c::AttributeReference>("n", wide ? d::LogicalType::HUGEINT : d::LogicalType::BIGINT);
        auto value = attribute("v");
        auto leaf = planning_node<Input>(e::SparkPlan::Attributes{count, value}, planning_node<c::UnknownPartitioning>(2));
        auto replicate = planning_node<e::ReplicateRowsExec>(e::SparkPlan::Expressions{count, value},
            e::SparkPlan::Attributes{value}, leaf);
        lemo::NativeFragmentSource source{1,"set-replicate-input",{"n","v"},
            {count->data_type(),d::LogicalType::INTEGER}};
        lemo::register_native_fragment_source(sender, source);
        const auto build = [&] {
            uint64_t next = 20000;
            lemo::NativeTaskRegionOptions options; options.allocate_index = [&] { return d::TableIndex(next++); };
            lemo::NativeTaskInputBinding binding{leaf, [](d::Connection &connection, const lemo::NativeTaskIndexAllocator &) {
                return input(connection, "SELECT * FROM " + lemo::native_source_function(1) + "()");
            }};
            lemo::NativeLogicalPlan plan;
            plan.root = lemo::compile_native_task_region(sender, replicate, {binding}, options);
            plan.types = plan.root->types; plan.names.emplace_back("v"); return plan;
        };
        auto plan = build();
        const auto fragment = lemo::serialize_native_replicate_rows_fragment(sender, plan);
        auto input_schema = lemo::native_intermediate_schema(
            {lemo::native_boundary_vector_type(count->data_type()), d::LogicalType::INTEGER});
        for (size_t i = 0; i < input_schema.size(); ++i) input_schema[i].name = source.names[i];
        const auto task_source = lemo::NativeTaskSource{1, source.identity, std::move(input_schema)};
        const auto task = lemo::native_task_fragment(fragment, {task_source}, named_task_output(lemo::native_intermediate_schema(plan.types), plan));
        const uint32_t required = wide ? lemo::replicate_rows_wide_multiplier_validation_class : 105;
        check(task.format_version == 94 && lemo::native_task_validation_class(task) == required && task.generators &&
            task.state_codec == wide && task.partitioning.scope == lemo::NativePartitionScope::RowLocal,
            "ReplicateRows lost its exact streaming Worker qualification");
        if (wide) {
            lemo::TaskSpec spec;
            spec.identity = {"replicate-rows", 0, 0, 0};
            spec.output_directory = "/tmp/replicate-rows";
            spec.native_fragment = task;
            spec.inputs.resize(1);
            spec.inputs[0].empty = true;
            spec.input_ports = {{1, {0}}};
            spec.output_ports = {{0, lemo::OutputLayout::Single, 1, 0, 0}};
            const auto wire = lemo::encode_task_spec(spec);
            check(!lemo::task_protocol_compatible(spec, lemo::current_task_protocol + 1) &&
                lemo::task_protocol_compatible(spec, lemo::current_task_protocol) &&
                lemo::encode_task_spec(lemo::decode_task_spec(wire)) == wire,
                "wide ReplicateRows bypassed its Worker capability");
            auto downgrade = wire;
            const auto header = std::string("LEMO_TASK ") + std::to_string(lemo::current_task_protocol);
            downgrade.replace(0, header.size(), "LEMO_TASK 0");
            rejects([&] { (void)lemo::decode_task_spec(downgrade); }, "unsupported Task format");
            spec.computation_base = lemo::make_native_region_base(
                {{{1, task, {{1, 0, 1, {}}}}}, {{0, 1}}}, {task_source});
            spec.native_fragment.reset();
            const auto region_wire = lemo::encode_task_spec(spec);
            check(spec.computation_base->validation_class() == required &&
                !lemo::task_protocol_compatible(spec, lemo::current_task_protocol + 1) &&
                lemo::encode_task_spec(lemo::decode_task_spec(region_wire)) == region_wire,
                "ReplicateRows Region lost its Worker capability");
            spec.result_port = 0;
            const auto result_wire = lemo::encode_task_spec(spec);
            check(!lemo::task_protocol_compatible(spec, lemo::current_task_protocol + 1) &&
                lemo::encode_task_spec(lemo::decode_task_spec(result_wire)) == result_wire,
                "ReplicateRows Result wrapper lost its Worker capability");
        }
        const auto type = wide ? "HUGEINT" : "BIGINT";
        const auto rows = std::string("SELECT * FROM (VALUES (3::") + type +
            ",10::INTEGER),(2,NULL),(0,30),(-1,40),(1,10))t(n,v)";
        d::DuckDB database2(nullptr); d::Connection receiver(database2);
        lemo::register_native_fragment_source(receiver, source);
        if (wide) {
            (void)lemo::restore_native_task_plan(receiver, task);
            auto downgraded = task;
            downgraded.state_codec = false;
            rejects([&] { (void)lemo::restore_native_task_plan(receiver, downgraded); },
                "native aggregate state format mismatch");
        }
        auto result = execute(receiver, lemo::restore_native_fragment(receiver, fragment, fragment_input(receiver, source, rows)));
        check(result->RowCount() == 6, "ReplicateRows changed positive/zero/negative multiplier cardinality");
        size_t nulls = 0;
        for (size_t i = 0; i < result->RowCount(); ++i) {
            const auto value = result->Collection().GetValue(0,i);
            if (value.IsNull()) ++nulls; else check(value.GetValue<int>() == 10, "ReplicateRows changed its captured payload");
        }
        check(nulls == 2, "ReplicateRows lost NULL payload duplicates");
        auto empty = execute(receiver, lemo::restore_native_fragment(receiver, fragment,
            fragment_input(receiver, source, std::string("SELECT NULL::") + type + " n,NULL::INTEGER v WHERE false")));
        check(empty->RowCount() == 0, "ReplicateRows manufactured rows for empty input");
        auto batched = execute(receiver, lemo::restore_native_fragment(receiver, fragment,
            fragment_input(receiver, source, std::string("SELECT 5000::") + type + " n,NULL::INTEGER v")));
        check(batched->RowCount() == 5000, "ReplicateRows lost native multi-batch output");
        if (wide) rejects([&] {
            execute(receiver, lemo::restore_native_fragment(receiver, fragment,
                fragment_input(receiver, source, "SELECT 9223372036854775808::HUGEINT n,10::INTEGER v")));
        }, "out of range");
        auto changed = build();
        auto &seed = *changed.root->children[0]->children[0]->children[0];
        seed.expressions[2] = d::make_uniq<d::BoundConstantExpression>(d::Value::BIGINT(2));
        rejects([&] { lemo::serialize_native_replicate_rows_fragment(sender,changed); }, "endpoint differs");
        auto downgraded = task; downgraded.format_version = 82;
        rejects([&] { lemo::validate_native_task_fragment(downgraded); }, "one source");
        downgraded = task; downgraded.format_version = 95;
        rejects([&] { lemo::validate_native_task_fragment(downgraded); }, "Full BNLJ phase requires");
    }
}
void array_generate_contract() {
    for (bool positional : {false, true}) for (bool outer : {false, true}) {
        d::DuckDB database(nullptr); d::Connection sender(database);
        const auto id = attribute("id");
        const auto array = planning_node<c::AttributeReference>("items", d::LogicalType::LIST(d::LogicalType::INTEGER));
        const auto leaf = planning_node<Input>(e::SparkPlan::Attributes{id, array}, planning_node<c::UnknownPartitioning>(2));
        c::PlanningBorrow<const c::Generator> generator;
        if (positional) generator = planning_node<c::PosExplode>(array);
        else generator = planning_node<c::Explode>(array);
        auto access = c::CurrentAccess::get();
        auto generated = c::LocalRelation::from_schema(access, c::PlanSchema{generator->element_schema_annotations()->fields()})->output();
        if (outer) for (auto &field : generated) field = field->with_nullability(true);
        const auto node = planning_node<e::GenerateExec>(generator, e::SparkPlan::Attributes{id, array}, outer, generated, leaf);
        lemo::NativeFragmentSource source{1, "array-generate-input", {"id", "items"}, {id->data_type(), array->data_type()}};
        lemo::register_native_fragment_source(sender, source);
        uint64_t next = 30000;
        lemo::NativeTaskRegionOptions options; options.allocate_index = [&] { return d::TableIndex(next++); };
        lemo::NativeTaskInputBinding binding{leaf, [](d::Connection &connection, const lemo::NativeTaskIndexAllocator &) {
            return input(connection, "SELECT * FROM " + lemo::native_source_function(1) + "()");
        }};
        lemo::NativeLogicalPlan plan;
        plan.root = lemo::compile_native_task_region(sender, node, {binding}, options);
        plan.types = plan.root->types;
        for (auto field : node->output()) plan.names.emplace_back(field->name());
        const auto fragment = lemo::serialize_native_seeded_generator_fragment(sender, plan);
        check(fragment.seeded_generator && fragment.generators && !fragment.expand && !fragment.replicate_rows &&
            fragment.partitioning && fragment.partitioning->scope == lemo::NativePartitionScope::RowLocal,
            "array Generate must reuse the existing exact streaming-series capability");
        const lemo::NativeTaskSource task_source{1, source.identity, lemo::native_intermediate_schema(d::vector<d::LogicalType>(source.types.begin(), source.types.end()))};
        const auto task = lemo::native_task_fragment(fragment, {task_source}, named_task_output(lemo::native_intermediate_schema(plan.types), plan));
        check(task.format_version == 42 && task.state_codec, "array Generate lost the existing typed nested-input Generator format");
        d::DuckDB independent(nullptr); d::Connection receiver(independent);
        lemo::register_native_fragment_source(receiver, source);
        const std::string rows = "SELECT * FROM (VALUES (1::INTEGER,[10,NULL,10]::INTEGER[]),"
            "(2,[]::INTEGER[]),(3,NULL::INTEGER[]),(4,[99]::INTEGER[]))t(id,items)";
        auto result = execute(receiver, lemo::restore_native_fragment(receiver, fragment, fragment_input(receiver, source, rows)));
        check(result->RowCount() == (outer ? 6 : 4), "array Generate changed NULL/empty/duplicate cardinality");
        size_t null_elements = 0, outer_rows = 0;
        for (size_t i = 0; i < result->RowCount(); ++i) {
            const auto key = result->Collection().GetValue(0, i).GetValue<int>();
            const auto value = result->Collection().GetValue(positional ? 3 : 2, i);
            if (value.IsNull()) ++null_elements;
            if (key == 2 || key == 3) {
                ++outer_rows;
                check(outer && value.IsNull(), "outer Generate did not preserve the empty input occurrence");
                if (positional) check(result->Collection().GetValue(2, i).IsNull(), "outer position must be NULL, not zero");
            } else if (positional) {
                const auto position = result->Collection().GetValue(2, i);
                check(!position.IsNull() && position.type() == d::LogicalType::INTEGER,
                    "array position must retain its non-NULL zero-based Int identity");
                const auto ordinal = position.GetValue<int>();
                check((key == 1 && ordinal >= 0 && ordinal < 3 && (ordinal == 1 ? value.IsNull() : value == d::Value::INTEGER(10))) ||
                    (key == 4 && ordinal == 0 && value == d::Value::INTEGER(99)), "array position/value association changed");
            }
            if (key == 1) check(result->Collection().GetValue(1, i).type() == array->data_type(),
                "Generate lost its retained array payload type");
        }
        check(outer_rows == (outer ? 2 : 0) && null_elements == (outer ? 3 : 1),
            "array Generate confused a NULL element with a NULL/empty array");
        auto empty = execute(receiver, lemo::restore_native_fragment(receiver, fragment,
            fragment_input(receiver, source, "SELECT NULL::INTEGER id,NULL::INTEGER[] items WHERE false")));
        check(empty->RowCount() == 0, "outer Generate manufactured rows for an empty input relation");
        auto batched = execute(receiver, lemo::restore_native_fragment(receiver, fragment,
            fragment_input(receiver, source, "SELECT 1::INTEGER id,range(0,5000)::INTEGER[] items")));
        check(batched->RowCount() == 5000, "array Generate lost rows across native vector batches");
    }
    for (bool null_array : {false, true}) {
        d::DuckDB database(nullptr); d::Connection connection(database);
        const auto fixed = planning_node<c::AttributeReference>("items", d::LogicalType::ARRAY(d::LogicalType::INTEGER, 2));
        const auto leaf = planning_node<Input>(e::SparkPlan::Attributes{fixed}, planning_node<c::SinglePartition>());
        const auto generator = planning_node<c::PosExplode>(fixed);
        auto access = c::CurrentAccess::get();
        auto output = c::LocalRelation::from_schema(access, c::PlanSchema{generator->element_schema_annotations()->fields()})->output();
        for (auto &field : output) field = field->with_nullability(true);
        const auto node = planning_node<e::GenerateExec>(generator, e::SparkPlan::Attributes{}, true, output, leaf);
        auto result = execute(connection, lemo::compile_native_collection_generate(connection, *node,
            input(connection, null_array ? "SELECT NULL::INTEGER[2] items" : "SELECT [10,20]::INTEGER[2] items"),
            d::TableIndex(40000), d::TableIndex(40001), d::TableIndex(40002), d::TableIndex(40003)));
        check(result->RowCount() == (null_array ? 1 : 2), "fixed native ARRAY lost outer/length semantics");
        if (null_array) check(result->Collection().GetValue(0, 0).IsNull() && result->Collection().GetValue(1, 0).IsNull(),
            "NULL fixed native ARRAY must yield a fully NULL outer tuple");
    }
    const auto array = planning_node<c::AttributeReference>("items", d::LogicalType::LIST(d::LogicalType::INTEGER));
    const auto leaf = planning_node<Input>(e::SparkPlan::Attributes{array}, planning_node<c::UnknownPartitioning>(1));
    const auto generator = planning_node<c::Explode>(array);
    auto wrong = planning_node<c::AttributeReference>("element", d::LogicalType::INTEGER, false);
    auto invalid = planning_node<e::GenerateExec>(generator, e::SparkPlan::Attributes{}, true, e::SparkPlan::Attributes{wrong}, leaf);
    rejects([&] { lemo::validate_native_collection_generate(*invalid); }, "NULL contract");
    auto access = c::CurrentAccess::get();
    auto valid_fields = c::LocalRelation::from_schema(access,
        c::PlanSchema{generator->element_schema_annotations()->fields()})->output();
    auto overlapping_fields = valid_fields;
    overlapping_fields[0] = overlapping_fields[0]->with_expr_id(array->expr_id());
    auto overlapping = planning_node<e::GenerateExec>(generator, e::SparkPlan::Attributes{}, false, overlapping_fields, leaf);
    rejects([&] { lemo::validate_native_collection_generate(*overlapping); }, "identities overlap");
    auto foreign_parent = planning_node<e::GenerateExec>(generator,
        e::SparkPlan::Attributes{array->with_expr_id(c::ExprId::new_expr_id())}, false, valid_fields, leaf);
    rejects([&] { lemo::validate_native_collection_generate(*foreign_parent); }, "actual compatible child slot");
    const auto map = planning_node<c::AttributeReference>("map", d::LogicalType::MAP(d::LogicalType::INTEGER, d::LogicalType::INTEGER));
    const auto map_generator = planning_node<c::Explode>(map);
    auto fields = c::LocalRelation::from_schema(access, c::PlanSchema{map_generator->element_schema_annotations()->fields()})->output();
    auto map_node = planning_node<e::GenerateExec>(map_generator, e::SparkPlan::Attributes{}, false, fields,
        planning_node<Input>(e::SparkPlan::Attributes{map}, planning_node<c::UnknownPartitioning>(1)));
    lemo::validate_native_collection_generate(*map_node);
    auto invalid_inline = planning_node<e::GenerateExec>(planning_node<c::Inline>(array), e::SparkPlan::Attributes{},
        false, e::SparkPlan::Attributes{}, leaf);
    rejects([&] { lemo::validate_native_collection_generate(*invalid_inline); }, "resolved deterministic");
}
void map_generate_contract() {
    for (bool positional : {false, true}) for (bool outer : {false, true}) {
        d::DuckDB database(nullptr); d::Connection sender(database);
        const auto id = attribute("id");
        const auto map = planning_node<c::AttributeReference>("items", d::LogicalType::MAP(d::LogicalType::VARCHAR, d::LogicalType::INTEGER));
        const auto leaf = planning_node<Input>(e::SparkPlan::Attributes{id, map}, planning_node<c::UnknownPartitioning>(2));
        c::PlanningBorrow<const c::Generator> generator;
        if (positional) generator = planning_node<c::PosExplode>(map);
        else generator = planning_node<c::Explode>(map);
        auto access = c::CurrentAccess::get();
        auto generated = c::LocalRelation::from_schema(access, c::PlanSchema{generator->element_schema_annotations()->fields()})->output();
        check(!generated[positional ? 1 : 0]->nullable(), "Map generator key is non-NULL before outer refinement");
        if (outer) for (auto &field : generated) field = field->with_nullability(true);
        const auto node = planning_node<e::GenerateExec>(generator, e::SparkPlan::Attributes{id, map}, outer, generated, leaf);
        lemo::NativeFragmentSource source{1, "map-generate-input", {"id", "items"}, {id->data_type(), map->data_type()}};
        lemo::register_native_fragment_source(sender, source);
        uint64_t next = 50000;
        lemo::NativeTaskRegionOptions options; options.allocate_index = [&] { return d::TableIndex(next++); };
        lemo::NativeTaskInputBinding binding{leaf, [](d::Connection &connection, const lemo::NativeTaskIndexAllocator &) {
            return input(connection, "SELECT * FROM " + lemo::native_source_function(1) + "()");
        }};
        lemo::NativeLogicalPlan plan;
        plan.root = lemo::compile_native_task_region(sender, node, {binding}, options);
        plan.types = plan.root->types;
        for (auto field : node->output()) plan.names.emplace_back(field->name());
        const auto fragment = lemo::serialize_native_seeded_generator_fragment(sender, plan);
        const auto storage_schema = [](const auto &types) {
            d::vector<d::LogicalType> storage;
            for (const auto &type : types) storage.push_back(lemo::native_boundary_vector_type(type));
            return lemo::native_intermediate_schema(d::vector<d::LogicalType>(storage.begin(), storage.end()));
        };
        const lemo::NativeTaskSource task_source{1, source.identity, storage_schema(source.types)};
        const auto task = lemo::native_task_fragment(fragment, {task_source}, named_task_output(storage_schema(plan.types), plan));
        check(task.format_version == 42 && task.state_codec && task.generators &&
            task.partitioning.scope == lemo::NativePartitionScope::RowLocal,
            "Map Generate must retain the existing typed streaming Generator format");
        d::DuckDB independent(nullptr); d::Connection receiver(independent);
        lemo::register_native_fragment_source(receiver, source);
        const std::string rows = "SELECT * FROM (VALUES (1::INTEGER,map(['z','a','q'],[7,NULL,7])),"
            "(2,map([]::VARCHAR[],[]::INTEGER[])),(3,NULL::MAP(VARCHAR,INTEGER)),"
            "(4,map(['first'],[9])))t(id,items)";
        auto result = execute(receiver, lemo::restore_native_fragment(receiver, fragment, fragment_input(receiver, source, rows)));
        check(result->RowCount() == (outer ? 6 : 4), "Map Generate changed empty/NULL cardinality");
        size_t outer_rows = 0, null_values = 0;
        for (size_t i = 0; i < result->RowCount(); ++i) {
            const auto id_value = result->Collection().GetValue(0, i).GetValue<int>();
            const auto key = result->Collection().GetValue(positional ? 3 : 2, i);
            const auto value = result->Collection().GetValue(positional ? 4 : 3, i);
            if (value.IsNull()) ++null_values;
            if (id_value == 2 || id_value == 3) {
                ++outer_rows;
                check(outer && key.IsNull() && value.IsNull(), "outer Map entry must have NULL key and value");
                if (positional) check(result->Collection().GetValue(2, i).IsNull(), "outer Map position must be NULL");
            } else {
                check(!key.IsNull(), "nonempty Map Generate produced a NULL key");
                const auto name = key.GetValue<std::string>();
                check((id_value == 1 && ((name == "a" && value.IsNull()) ||
                    ((name == "z" || name == "q") && value == d::Value::INTEGER(7)))) ||
                    (id_value == 4 && name == "first" && value == d::Value::INTEGER(9)), "Map key/value pairing changed");
                if (positional) {
                    const auto position = result->Collection().GetValue(2, i);
                    check(!position.IsNull() && position.type() == d::LogicalType::INTEGER &&
                        position.GetValue<int>() == (name == "a" ? 1 : name == "q" ? 2 : 0),
                        "Map PosExplode sorted keys or changed entry positions");
                }
            }
            check(result->Collection().GetValue(1, i).type() == map->data_type(), "Generate lost its retained Map type");
        }
        check(outer_rows == (outer ? 2 : 0) && null_values == (outer ? 3 : 1), "Map Generate confused NULL values and missing entries");
        auto empty = execute(receiver, lemo::restore_native_fragment(receiver, fragment,
            fragment_input(receiver, source, "SELECT NULL::INTEGER id,NULL::MAP(VARCHAR,INTEGER) items WHERE false")));
        check(empty->RowCount() == 0, "Map outer manufactured a row without an input occurrence");
        auto batched = execute(receiver, lemo::restore_native_fragment(receiver, fragment,
            fragment_input(receiver, source, "SELECT 1::INTEGER id,map(range(0,5000)::VARCHAR[],range(0,5000)::INTEGER[]) items")));
        check(batched->RowCount() == 5000, "Map Generate lost entries across native vector batches");
    }
    d::DuckDB database(nullptr); d::Connection connection(database);
    const auto map = planning_node<c::AttributeReference>("items", d::LogicalType::MAP(
        d::LogicalType::INTEGER, d::LogicalType::LIST(d::LogicalType::VARCHAR)));
    const auto leaf = planning_node<Input>(e::SparkPlan::Attributes{map}, planning_node<c::SinglePartition>());
    const auto generator = planning_node<c::PosExplode>(map);
    auto access = c::CurrentAccess::get();
    auto fields = c::LocalRelation::from_schema(access, c::PlanSchema{generator->element_schema_annotations()->fields()})->output();
    const auto node = planning_node<e::GenerateExec>(generator, e::SparkPlan::Attributes{}, false, fields, leaf);
    auto result = execute(connection, lemo::compile_native_collection_generate(connection, *node,
        input(connection, "SELECT map([2,1],[['x',NULL],[]]::VARCHAR[][]) items"),
        d::TableIndex(60000), d::TableIndex(60001), d::TableIndex(60002), d::TableIndex(60003)));
    check(result->RowCount() == 2 && result->Collection().GetValue(1, 0) == d::Value::INTEGER(2) &&
        result->Collection().GetValue(1, 1) == d::Value::INTEGER(1) &&
        result->Collection().GetValue(2, 0) == d::Value::LIST(d::LogicalType::VARCHAR, {d::Value("x"), d::Value(d::LogicalType::VARCHAR)}) &&
        result->Collection().GetValue(2, 1) == d::Value::LIST(d::LogicalType::VARCHAR, {}),
        "Map Generate lost nested value type/NULLs or entry pairing");
}
void inline_generate_contract() {
    for (bool outer : {false, true}) {
        d::DuckDB database(nullptr); d::Connection sender(database);
        const auto id = attribute("id");
        const auto list = d::LogicalType::LIST(d::LogicalType::INTEGER);
        const auto record = d::LogicalType::STRUCT({{"second", d::LogicalType::INTEGER}, {"first", list}});
        const auto type = d::LogicalType::LIST(record);
        const auto metadata = c::MetadataBuilder().put("kept", true).build();
        const auto fields_annotation = c::TypeAnnotations::struct_type(record, {
            {"second", d::LogicalType::INTEGER, false, metadata, {}},
            {"first", list, true, {}, c::TypeAnnotations::collection(list, true, {})}});
        const auto items = planning_node<c::AttributeReference>("items", type, true, c::Metadata{}, c::ExprId::new_expr_id(),
            std::vector<std::string>{}, c::TypeAnnotations::collection(type, true, fields_annotation));
        const auto leaf = planning_node<Input>(e::SparkPlan::Attributes{id, items}, planning_node<c::UnknownPartitioning>(2));
        const auto generator = planning_node<c::Inline>(items);
        auto access = c::CurrentAccess::get();
        auto fields = c::LocalRelation::from_schema(access, c::PlanSchema{generator->element_schema_annotations()->fields()})->output();
        check(fields.size() == 2 && fields[0]->nullable() && fields[0]->metadata().contains("kept") &&
            fields[1]->type_annotations()->contains_null().value_or(false), "Inline lost recursive NULL refinement/metadata");
        fields[0] = fields[0]->with_name("first")->with_qualifier({"out"});
        fields[1] = fields[1]->with_name("second")->with_qualifier({"out"});
        if (outer) for (auto &field : fields) field = field->with_nullability(true);
        const auto node = planning_node<e::GenerateExec>(generator, e::SparkPlan::Attributes{id, items}, outer, fields, leaf);
        lemo::NativeFragmentSource source{1, "inline-generate-input", {"id", "items"}, {id->data_type(), type}};
        lemo::register_native_fragment_source(sender, source);
        uint64_t next = 70000;
        lemo::NativeTaskRegionOptions options; options.allocate_index = [&] { return d::TableIndex(next++); };
        lemo::NativeTaskInputBinding binding{leaf, [](d::Connection &connection, const lemo::NativeTaskIndexAllocator &) {
            return input(connection, "SELECT * FROM " + lemo::native_source_function(1) + "()");
        }};
        lemo::NativeLogicalPlan plan;
        plan.root = lemo::compile_native_task_region(sender, node, {binding}, options);
        plan.types = plan.root->types;
        for (auto field : node->output()) plan.names.emplace_back(field->name());
        const auto fragment = lemo::serialize_native_seeded_generator_fragment(sender, plan);
        const auto storage_schema = [](const auto &types) {
            d::vector<d::LogicalType> storage;
            for (const auto &type : types) storage.push_back(lemo::native_boundary_vector_type(type));
            return lemo::native_intermediate_schema(d::vector<d::LogicalType>(storage.begin(), storage.end()));
        };
        const lemo::NativeTaskSource task_source{1, source.identity, storage_schema(source.types)};
        const auto task = lemo::native_task_fragment(fragment, {task_source}, named_task_output(storage_schema(plan.types), plan));
        check(task.format_version == 42 && task.generators && task.state_codec, "Inline introduced another native Generator format");
        d::DuckDB independent(nullptr); d::Connection receiver(independent);
        lemo::register_native_fragment_source(receiver, source);
        const std::string rows = "SELECT * FROM (VALUES (1::INTEGER,[struct_pack(second:=7,first:=[1,NULL]::INTEGER[]),"
            "NULL::STRUCT(second INTEGER,first INTEGER[]),struct_pack(second:=7,first:=[]::INTEGER[])]),"
            "(2,[]::STRUCT(second INTEGER,first INTEGER[])[]),(3,NULL::STRUCT(second INTEGER,first INTEGER[])[]),"
            "(4,[struct_pack(second:=NULL::INTEGER,first:=NULL::INTEGER[])]))t(id,items)";
        auto result = execute(receiver, lemo::restore_native_fragment(receiver, fragment, fragment_input(receiver, source, rows)));
        check(result->RowCount() == (outer ? 6 : 4), "Inline lost NULL struct elements or outer cardinality");
        size_t null_records = 0, populated = 0, empty_lists = 0;
        for (size_t i = 0; i < result->RowCount(); ++i) {
            const auto count = result->Collection().GetValue(2, i);
            const auto payload = result->Collection().GetValue(3, i);
            if (count.IsNull()) {
                ++null_records; check(payload.IsNull(), "NULL Inline record leaked a child field");
            } else {
                check(count == d::Value::INTEGER(7) && payload.type() == list, "Inline bound fields by alias name instead of ordinal");
                if (payload == d::Value::LIST(d::LogicalType::INTEGER, {})) ++empty_lists;
                else { ++populated; check(d::Value::NotDistinctFrom(payload, d::Value::LIST(d::LogicalType::INTEGER, {d::Value::INTEGER(1),d::Value(d::LogicalType::INTEGER)})),
                    "Inline changed nested value/NULL semantics"); }
            }
        }
        check(null_records == (outer ? 4 : 2) && populated == 1 && empty_lists == 1,
            "Inline confused NULL fields/struct elements with NULL or empty arrays");
        auto empty = execute(receiver, lemo::restore_native_fragment(receiver, fragment,
            fragment_input(receiver, source, "SELECT NULL::INTEGER id,NULL::STRUCT(second INTEGER,first INTEGER[])[] items WHERE false")));
        check(empty->RowCount() == 0, "Inline outer manufactured an input row");
        auto batched = execute(receiver, lemo::restore_native_fragment(receiver, fragment,
            fragment_input(receiver, source, "SELECT 1::INTEGER id,list_transform(range(0,5000),lambda x: struct_pack(second:=x::INTEGER,first:=[x::INTEGER])) items")));
        check(batched->RowCount() == 5000, "Inline lost rows across native vector batches");
        auto invalid_fields = fields;
        invalid_fields[0] = fields[0]->with_nullability(false);
        const auto invalid = planning_node<e::GenerateExec>(generator, e::SparkPlan::Attributes{}, outer, invalid_fields, leaf);
        rejects([&] { lemo::validate_native_collection_generate(*invalid); }, "NULL contract");
    }
    // Native unnamed records use numeric struct_extract; fixed ARRAYs retain
    // their normal nullability and are normalized by the same native cast.
    for (bool fixed : {false, true}) {
        d::DuckDB database(nullptr); d::Connection connection(database);
        const auto record = d::LogicalType::TUPLE({d::LogicalType::INTEGER, d::LogicalType::VARCHAR});
        const auto type = fixed ? d::LogicalType::ARRAY(record, 3) : d::LogicalType::LIST(record);
        const auto items = planning_node<c::AttributeReference>("items", type);
        const auto leaf = planning_node<Input>(e::SparkPlan::Attributes{items}, planning_node<c::SinglePartition>());
        const auto generator = planning_node<c::Inline>(items);
        auto access = c::CurrentAccess::get();
        auto fields = c::LocalRelation::from_schema(access, c::PlanSchema{generator->element_schema_annotations()->fields()})->output();
        const auto node = planning_node<e::GenerateExec>(generator, e::SparkPlan::Attributes{}, false, fields, leaf);
        d::vector<d::Value> records{
            d::Value::STRUCT(record, {d::Value::INTEGER(7), d::Value("a")}),
            d::Value(record),
            d::Value::STRUCT(record, {d::Value::INTEGER(8), d::Value(d::LogicalType::VARCHAR)})};
        auto collection = fixed ? d::Value::ARRAY(record, std::move(records)) :
            d::Value::LIST(record, std::move(records));
        auto values = input(connection, "SELECT NULL AS items");
        values->expressions.at(0) = d::make_uniq<d::BoundConstantExpression>(std::move(collection));
        values->ResolveOperatorTypes();
        auto result = execute(connection, lemo::compile_native_collection_generate(connection, *node, std::move(values),
            d::TableIndex(80000), d::TableIndex(80001), d::TableIndex(80002), d::TableIndex(80003)));
        const d::vector<d::vector<d::Value>> expected{{d::Value::INTEGER(7), d::Value("a")},
            {d::Value(d::LogicalType::INTEGER), d::Value(d::LogicalType::VARCHAR)},
            {d::Value::INTEGER(8), d::Value(d::LogicalType::VARCHAR)}};
        check(result->RowCount() == expected.size(), "Inline changed unnamed record cardinality");
        for (size_t row = 0; row < expected.size(); ++row) for (size_t column = 0; column < expected[row].size(); ++column) {
            check(d::Value::NotDistinctFrom(result->Collection().GetValue(column, row), expected[row][column]),
                "Inline changed unnamed/fixed record field ordinals or NULLs");
        }
    }
}
void stack_generate_contract() {
    for (bool outer : {false, true}) {
        d::DuckDB database(nullptr); d::Connection sender(database);
        const auto id = attribute("id"), a = attribute("a"), b = attribute("b");
        const auto text = planning_node<c::AttributeReference>("s", d::LogicalType::VARCHAR);
        const auto leaf = planning_node<Input>(e::SparkPlan::Attributes{id,a,b,text}, planning_node<c::UnknownPartitioning>(2));
        lemo::CatalystExpressionCompiler compiler(sender, c::AttributeSeq(leaf->output()));
        const auto count = compiler.bind_cast(planning_node<c::Cast>(planning_node<c::Literal>(d::Value("2")),d::LogicalType::INTEGER));
        const auto generator = compiler.bind_stack(planning_node<c::Stack>(c::Expression::Children{count,a,text,b}));
        auto access = c::CurrentAccess::get();
        auto fields = c::LocalRelation::from_schema(access, c::PlanSchema{generator->element_schema_annotations()->fields()})->output();
        fields[0] = fields[0]->with_name("i"); fields[1] = fields[1]->with_name("s");
        // Exercise the real resolved LP -> BasicOperators -> GenerateExec path.
        auto logical_input = planning_node<c::LocalRelation>(c::LogicalPlan::Attributes{id,a,b,text});
        auto logical = planning_node<c::Generate>(generator, std::vector<int32_t>{1,2,3}, outer,
            std::optional<std::string>("stacked"), fields, logical_input);
        auto planner = planning_node<Planner>();
        planner->configure({planning_node<InputStrategy>(logical_input,leaf),planning_node<e::BasicOperators>()});
        const auto node = planner->plan(logical).next();
        check(bool(planning_cast<const e::GenerateExec>(node)) && node->output().size() == 3,
            "Stack LP did not preserve the GenerateExec/retained-child layout");
        lemo::NativeFragmentSource source{1, "stack-input", {"id","a","b","s"},
            {d::LogicalType::INTEGER,d::LogicalType::INTEGER,d::LogicalType::INTEGER,d::LogicalType::VARCHAR}};
        lemo::register_native_fragment_source(sender,source);
        const auto build = [&](e::SparkPlan::Ptr root) {
            uint64_t next = 90000;
            lemo::NativeTaskRegionOptions options; options.allocate_index = [&] { return d::TableIndex(next++); };
            lemo::NativeTaskInputBinding binding{leaf, [](d::Connection &connection, const lemo::NativeTaskIndexAllocator &) {
                return input(connection,"SELECT * FROM " + lemo::native_source_function(1) + "()");
            }};
            lemo::NativeLogicalPlan plan;
            plan.root = lemo::compile_native_task_region(sender,root,{binding},options);
            plan.types = plan.root->types;
            for (auto field : root->output()) plan.names.emplace_back(field->name());
            return plan;
        };
        auto plan = build(node);
        const auto fragment = lemo::serialize_native_seeded_generator_fragment(sender,plan);
        const lemo::NativeTaskSource task_source{1,source.identity,lemo::native_intermediate_schema(d::vector<d::LogicalType>(source.types.begin(), source.types.end()))};
        const auto task = lemo::native_task_fragment(fragment, {task_source}, named_task_output(lemo::native_intermediate_schema(plan.types), plan));
        check(task.format_version == 41 && task.generators && task.partitioning.scope == lemo::NativePartitionScope::RowLocal,
            "scalar Stack must reuse the existing streaming Generator format");
        d::DuckDB independent(nullptr); d::Connection receiver(independent);
        lemo::register_native_fragment_source(receiver,source);
        const std::string rows = "SELECT * FROM (VALUES (1::INTEGER,10::INTEGER,20::INTEGER,'x'::VARCHAR),"
            "(1,10,20,'x'),(2,NULL,20,'z'),(3,10,NULL,NULL))t(id,a,b,s)";
        auto result = execute(receiver,lemo::restore_native_fragment(receiver,fragment,fragment_input(receiver, source, rows)));
        check(result->RowCount() == 8,"Stack changed N rows per actual input occurrence");
        size_t counts[3] = {};
        for (size_t i = 0; i < result->RowCount(); ++i) {
            const auto key = result->Collection().GetValue(0,i).GetValue<int>();
            check(key >= 1 && key <= 3,"Stack changed its retained parent id"); ++counts[key-1];
            const auto value = result->Collection().GetValue(1,i), text_value = result->Collection().GetValue(2,i);
            const auto is_ten = d::Value::NotDistinctFrom(value, d::Value::INTEGER(10));
            const auto is_twenty = d::Value::NotDistinctFrom(value, d::Value::INTEGER(20));
            check((key == 1 && ((is_ten && d::Value::NotDistinctFrom(text_value, d::Value("x"))) ||
                (is_twenty && text_value.IsNull()))) ||
                (key == 2 && ((value.IsNull() && d::Value::NotDistinctFrom(text_value, d::Value("z"))) ||
                (is_twenty && text_value.IsNull()))) ||
                (key == 3 && (is_ten || value.IsNull()) && text_value.IsNull()),
                "Stack changed row-major field placement, column type or NULL padding");
        }
        check(counts[0] == 4 && counts[1] == 2 && counts[2] == 2,"Stack lost duplicate input occurrences");
        auto empty = execute(receiver,lemo::restore_native_fragment(receiver,fragment,
            fragment_input(receiver, source, "SELECT NULL::INTEGER id,NULL::INTEGER a,NULL::INTEGER b,NULL::VARCHAR s WHERE false")));
        check(empty->RowCount() == 0,"Stack outer manufactured an input row");
        const auto large_count = planning_node<c::Literal>(d::Value::INTEGER(5000));
        const auto large = compiler.bind_stack(planning_node<c::Stack>(c::Expression::Children{large_count,a}));
        auto large_fields = c::LocalRelation::from_schema(access,c::PlanSchema{large->element_schema_annotations()->fields()})->output();
        auto large_node = planning_node<e::GenerateExec>(large,e::SparkPlan::Attributes{id},outer,large_fields,leaf);
        auto large_plan = build(large_node);
        auto large_fragment = lemo::serialize_native_seeded_generator_fragment(sender,large_plan);
        auto batched = execute(receiver,lemo::restore_native_fragment(receiver,large_fragment,
            fragment_input(receiver, source, "SELECT 1::INTEGER id,10::INTEGER a,20::INTEGER b,'x'::VARCHAR s")));
        check(batched->RowCount() == 5000,"Stack imported the JVM codegen 50-row limit or lost vector batches");
        size_t nonnull = 0;
        for (size_t i = 0; i < batched->RowCount(); ++i) if (!batched->Collection().GetValue(1,i).IsNull()) ++nonnull;
        check(nonnull == 1,"Stack replicated a supplied value instead of padding exhausted rows with NULL");
        const auto huge_count = planning_node<c::Literal>(d::Value::INTEGER(std::numeric_limits<int32_t>::max()));
        const auto huge = compiler.bind_stack(planning_node<c::Stack>(c::Expression::Children{huge_count,a}));
        auto huge_fields = c::LocalRelation::from_schema(access,c::PlanSchema{huge->element_schema_annotations()->fields()})->output();
        auto huge_plan = build(planning_node<e::GenerateExec>(huge,e::SparkPlan::Attributes{},false,huge_fields,leaf));
        const auto *series = huge_plan.root.get();
        while (series->type == d::LogicalOperatorType::LOGICAL_PROJECTION && series->children.size() == 1)
            series = series->children.front().get();
        check(series->type == d::LogicalOperatorType::LOGICAL_GET && series->children.size() == 1,
            "Stack lost its streaming generator");
        const auto &seed = *series->children.front();
        check(seed.expressions.size() == 4 && seed.expressions[1]->Cast<d::BoundConstantExpression>()
            .GetValue().GetValue<int64_t>() == int64_t(std::numeric_limits<int32_t>::max())-1,
            "Stack expanded the requested row count into planning objects"); // Never execute this enormous result.
        const auto forged = planning_node<c::Stack>(c::Expression::Children{count,a},c::NativeStackBinding{count,3});
        auto forged_fields = c::LocalRelation::from_schema(access,c::PlanSchema{forged->element_schema_annotations()->fields()})->output();
        rejects([&] { build(planning_node<e::GenerateExec>(forged,e::SparkPlan::Attributes{},false,forged_fields,leaf)); },
            "row-count binding differs");
        auto mixed = compiler.bind_stack(planning_node<c::Stack>(c::Expression::Children{count,a,text}));
        check(!mixed->resolved() && mixed->check_input_data_types().message == "STACK_COLUMN_DIFF_TYPES",
            "Stack silently widened different types in the same output column");
        rejects([&] { lemo::validate_native_collection_generate(*planning_node<e::GenerateExec>(mixed,e::SparkPlan::Attributes{},false,e::SparkPlan::Attributes{},leaf)); },"resolved deterministic");
        auto dynamic_count = compiler.bind_stack(planning_node<c::Stack>(c::Expression::Children{a,b}));
        check(!dynamic_count->resolved() && dynamic_count->check_input_data_types().message == "NON_FOLDABLE_INPUT",
            "Stack accepted a per-input dynamic row-count expression");
        auto nullable = compiler.bind_stack(planning_node<c::Stack>(c::Expression::Children{
            count,planning_node<c::Literal>(d::Value(d::LogicalType::SQLNULL)),a}));
        auto coerced = planning_cast<const c::Stack>(planning_node<c::StackTypeCoercion>()->apply(nullable));
        check(coerced && coerced->resolved(),"Stack did not retain source NULL literal coercion before execution");
        auto coerced_fields = c::LocalRelation::from_schema(access,c::PlanSchema{coerced->element_schema_annotations()->fields()})->output();
        auto coerced_plan = build(planning_node<e::GenerateExec>(coerced,e::SparkPlan::Attributes{},false,coerced_fields,leaf));
        auto coerced_fragment = lemo::serialize_native_seeded_generator_fragment(sender,coerced_plan);
        auto null_rows = execute(receiver,lemo::restore_native_fragment(receiver,coerced_fragment,
            fragment_input(receiver, source, "SELECT 1::INTEGER id,10::INTEGER a,20::INTEGER b,'x'::VARCHAR s")));
        check(null_rows->RowCount() == 2 && null_rows->Collection().GetValue(0,0).IsNull() &&
            d::Value::NotDistinctFrom(null_rows->Collection().GetValue(0,1), d::Value::INTEGER(10)),"Stack changed a coerced NULL argument");
        for (const auto &value : d::vector<d::Value>{d::Value::INTEGER(0),d::Value::INTEGER(-1),d::Value(d::LogicalType::INTEGER)}) {
            auto invalid = compiler.bind_stack(planning_node<c::Stack>(c::Expression::Children{planning_node<c::Literal>(value),a}));
            check(!invalid->resolved(),"invalid Stack control became resolved");
            rejects([&] { lemo::validate_native_collection_generate(*planning_node<e::GenerateExec>(invalid,e::SparkPlan::Attributes{},false,e::SparkPlan::Attributes{},leaf)); },"resolved deterministic");
        }
    }
    d::DuckDB database(nullptr); d::Connection connection(database);
    const auto type = d::LogicalType::LIST(d::LogicalType::INTEGER);
    const auto items = planning_node<c::AttributeReference>("items",type);
    const auto leaf = planning_node<Input>(e::SparkPlan::Attributes{items},planning_node<c::SinglePartition>());
    lemo::CatalystExpressionCompiler compiler(connection,c::AttributeSeq(leaf->output()));
    const auto generator = compiler.bind_stack(planning_node<c::Stack>(c::Expression::Children{
        planning_node<c::Literal>(d::Value::INTEGER(3)),items,items}));
    auto access = c::CurrentAccess::get();
    auto fields = c::LocalRelation::from_schema(access,c::PlanSchema{generator->element_schema_annotations()->fields()})->output();
    auto node = planning_node<e::GenerateExec>(generator,e::SparkPlan::Attributes{},false,fields,leaf);
    auto result = execute(connection,lemo::compile_native_collection_generate(connection,*node,
        input(connection,"SELECT [1,NULL]::INTEGER[] items"),d::TableIndex(95000),d::TableIndex(95001),d::TableIndex(95002),d::TableIndex(95003)));
    const auto value = d::Value::LIST(d::LogicalType::INTEGER,{d::Value::INTEGER(1),d::Value(d::LogicalType::INTEGER)});
    check(result->RowCount() == 3 && d::Value::NotDistinctFrom(result->Collection().GetValue(0,0), value) &&
        d::Value::NotDistinctFrom(result->Collection().GetValue(0,1), value) &&
        result->Collection().GetValue(0,2).IsNull() && result->Collection().GetValue(0,2).type() == type,
        "Stack lost repeated nested values or their typed NULL padding");
}
void merge_target_id_codec_contract() {
    const auto value = planning_node<c::AttributeReference>("value", d::LogicalType::INTEGER, false);
    const auto leaf = planning_node<Input>(e::SparkPlan::Attributes{value}, planning_node<c::SinglePartition>());
    const auto row_id = planning_node<c::Alias>(planning_node<c::MonotonicallyIncreasingID>(), c::MergeRows::row_id);
    const auto marker = planning_node<c::Alias>(c::Literal::true_literal(), "__row_from_target");
    const auto project = planning_node<e::ProjectExec>(e::ProjectExec::NamedList{row_id, value, marker}, leaf);

    d::DuckDB database(nullptr);
    d::Connection sender(database);
    lemo::NativeFragmentSource source;
    source.port = 1;
    source.identity = "merge-target-input";
    source.names = {"value"};
    source.types = {d::LogicalType::INTEGER};
    lemo::register_native_fragment_source(sender, source);
    uint64_t next = 10000;
    lemo::NativeTaskRegionOptions options;
    options.allocate_index = [&] { return d::TableIndex(next++); };
    lemo::NativeTaskInputBinding binding{leaf, [](d::Connection &connection, const lemo::NativeTaskIndexAllocator &) {
        return input(connection, "SELECT * FROM " + lemo::native_source_function(1) + "()");
    }};
    lemo::NativeLogicalPlan plan;
    plan.root = lemo::compile_native_task_region(sender, project, {binding}, options);
    plan.types = plan.root->types;
    for (const auto &attribute : project->output()) plan.names.emplace_back(attribute->name());
    const auto fragment = lemo::serialize_native_merge_target_id_fragment(sender, plan);
    check(fragment.merge_target_id && fragment.partitioning->scope == lemo::NativePartitionScope::RowLocal,
        "MERGE target ID proves partition-local numbering");

    d::DuckDB independent(nullptr);
    d::Connection receiver(independent);
    lemo::register_native_fragment_source(receiver, source);
    for (const uint32_t partition : {0u, 1u}) {
        auto restored = lemo::restore_native_fragment(receiver, fragment,
            fragment_input(receiver, source, "SELECT * FROM (VALUES (7::INTEGER), (8)) t(value)"));
        lemo::bind_native_task_partition(*restored, partition);
        auto rows = execute(receiver, std::move(restored));
        const auto base = static_cast<int64_t>(partition) << 33;
        check(rows->RowCount() == 2 && rows->Collection().GetValue(0, 0).GetValue<int64_t>() == base &&
            rows->Collection().GetValue(0, 1).GetValue<int64_t>() == base + 1,
            "MERGE target IDs use actual partition bits and a zero-based native row ordinal");
    }
}

void merge_rows_codec_contract() {
    using Merge = e::datasources::v2::MergeRowsExec;
    const auto id = planning_node<c::AttributeReference>("__row_id", d::LogicalType::BIGINT, false);
    const auto value = planning_node<c::AttributeReference>("value", d::LogicalType::INTEGER, false);
    const auto output = planning_node<c::AttributeReference>("out", d::LogicalType::INTEGER, false);
    const auto leaf = planning_node<Input>(e::SparkPlan::Attributes{id, value}, planning_node<c::SinglePartition>());
    const auto truth = c::Literal::true_literal();
    const auto ten = planning_node<c::Literal>(d::Value::INTEGER(10));
    const auto split = planning_node<c::MergeRows::Split>(truth,
        c::Expression::Children{value}, c::Expression::Children{ten});
    const auto discard = planning_node<c::MergeRows::Discard>(truth);
    const auto keep = planning_node<c::MergeRows::Keep>(truth, c::Expression::Children{value});

    d::DuckDB database(nullptr);
    d::Connection sender(database);
    lemo::NativeFragmentSource source;
    source.port = 1;
    source.identity = "merge-input";
    source.names = {"__row_id", "value"};
    source.types = {d::LogicalType::BIGINT, d::LogicalType::INTEGER};
    lemo::register_native_fragment_source(sender, source);
    const auto build = [&](Merge::Instructions matched, bool cardinality) {
        const auto merge = planning_node<Merge>(truth, truth, std::move(matched),
            Merge::Instructions{}, Merge::Instructions{}, cardinality, e::SparkPlan::Attributes{output}, leaf);
        uint64_t next = 10000;
        lemo::NativeTaskRegionOptions options;
        options.allocate_index = [&] { return d::TableIndex(next++); };
        lemo::NativeTaskInputBinding binding{leaf, [](d::Connection &connection, const lemo::NativeTaskIndexAllocator &) {
            return input(connection, "SELECT * FROM " + lemo::native_source_function(1) + "()");
        }};
        lemo::NativeLogicalPlan plan;
        plan.root = lemo::compile_native_task_region(sender, merge, {binding}, options);
        plan.types = plan.root->types;
        plan.names.emplace_back(output->name());
        return lemo::serialize_native_merge_rows_fragment(sender, plan);
    };
    d::DuckDB independent(nullptr);
    d::Connection receiver(independent);
    lemo::register_native_fragment_source(receiver, source);
    const std::string one = "SELECT 1::BIGINT __row_id, 7::INTEGER value";
    const auto fragment = build({split, keep}, false);
    auto result = execute(receiver, lemo::restore_native_fragment(receiver, fragment, fragment_input(receiver, source, one)));
    check(result->RowCount() == 2 && result->Collection().GetValue(0, 0).GetValue<int32_t>() == 7 &&
        result->Collection().GetValue(0, 1).GetValue<int32_t>() == 10, "MERGE Split emits both rows before later actions");
    const auto checked = build({discard, keep}, true);
    auto discarded = execute(receiver, lemo::restore_native_fragment(receiver, checked, fragment_input(receiver, source, one)));
    check(discarded->RowCount() == 0, "MERGE Discard stops later matching actions");
    const std::string duplicate = "SELECT * FROM (VALUES (1::BIGINT,7::INTEGER),(1,8)) t(__row_id,value)";
    rejects([&] { execute(receiver, lemo::restore_native_fragment(receiver, checked, fragment_input(receiver, source, duplicate))); },
        "MERGE_CARDINALITY_VIOLATION");
}
void expand_codec_contract(const e::SparkPlan::Ptr &leaf, const e::SparkPlan::Ptr &expand) {
    d::DuckDB database(nullptr);d::Connection sender(database);
    lemo::NativeFragmentSource source;
    source.port=1;source.identity="expand-input";source.names={"a","b"};
    source.types={d::LogicalType::INTEGER,d::LogicalType::INTEGER};
    lemo::register_native_fragment_source(sender,source);
    const auto build=[&] {
        uint64_t next=10000;
        lemo::NativeTaskRegionOptions options;options.allocate_index=[&]{return d::TableIndex(next++);};
        lemo::NativeTaskInputBinding binding{leaf,[](d::Connection &connection,const lemo::NativeTaskIndexAllocator &) {
            return input(connection,"SELECT * FROM "+lemo::native_source_function(1)+"()");
        }};
        lemo::NativeLogicalPlan plan;
        plan.root=lemo::compile_native_task_region(sender,expand,{binding},options);
        plan.types=plan.root->types;
        for(const auto &attribute:expand->output())plan.names.emplace_back(attribute->name());
        return plan;
    };
    auto plan=build();
    rejects([&]{lemo::serialize_native_fragment(sender,plan);},"UNNEST requires");
    const auto fragment=lemo::serialize_native_expand_fragment(sender,plan);
    check(fragment.expand && fragment.partitioning &&
        fragment.partitioning->scope==lemo::NativePartitionScope::RowLocal && fragment.output_lineage.empty(),
        "Expand codec must prove an independent row-local capability without inherited values");
    d::DuckDB independent(nullptr);d::Connection receiver(independent);
    lemo::register_native_fragment_source(receiver,source);
    const std::string rows="SELECT * FROM (VALUES (1::INTEGER,10::INTEGER),(2,20),(NULL,30))t(a,b)";
    auto restored=execute(receiver,lemo::restore_native_fragment(receiver,fragment,fragment_input(receiver, source, rows)));
    check(restored->RowCount()==6,"Expand codec changed native generated row cardinality across engines");
    int inactive_a=0,inactive_b=0;
    for(size_t i=0;i<restored->RowCount();++i) {
        const auto group=restored->Collection().GetValue(2,i).GetValue<int>();
        if(group==0){++inactive_b;check(restored->Collection().GetValue(1,i).IsNull(),"restored Expand lost NULL b");}
        else {++inactive_a;check(group==1 && restored->Collection().GetValue(0,i).IsNull(),"restored Expand lost NULL a/group");}
    }
    check(inactive_a==3 && inactive_b==3,"Expand codec lost a projection domain");
    auto empty=execute(receiver,lemo::restore_native_fragment(receiver,fragment,
        fragment_input(receiver, source, "SELECT NULL::INTEGER a,NULL::INTEGER b WHERE false")));
    check(empty->RowCount()==0,"Expand manufactured rows for an empty native input");
    auto downgraded=fragment;downgraded.expand=false;
    rejects([&]{lemo::restore_native_fragment(receiver,downgraded,fragment_input(receiver, source, rows));},"UNNEST requires");
    auto malformed=build();
    malformed.root->expressions[0]=d::make_uniq<d::BoundConstantExpression>(d::Value::INTEGER(1));
    rejects([&]{lemo::serialize_native_expand_fragment(sender,malformed);},"sealed output");
    auto fallible=build();
    auto &unnest=fallible.root->children[0]->children[0]->expressions[0]->Cast<d::BoundUnnestExpression>();
    auto &list=unnest.Child()->Cast<d::BoundFunctionExpression>();
    auto &pack=list.GetChildren()[0]->Cast<d::BoundFunctionExpression>();
    pack.GetChildrenMutable()[0]=lemo::bind_native_cast(sender,
        d::make_uniq<d::BoundConstantExpression>(d::Value("invalid-expand-integer")),d::LogicalType::INTEGER,false);
    rejects([&]{lemo::serialize_native_expand_fragment(sender,fallible);},"nonthrowing native projection fields");
    auto stale_binding=build();
    auto &extract=stale_binding.root->children[0]->expressions[0]->Cast<d::BoundFunctionExpression>();
    extract.BindInfoMutable()=d::make_uniq<d::StructExtractBindData>(1);
    rejects([&]{lemo::serialize_native_expand_fragment(sender,stale_binding);},"private builtin binding differs");
}
void expand_row_witness_contract(const e::SparkPlan::Ptr &leaf) {
    d::DuckDB database(nullptr);d::Connection sender(database);
    lemo::NativeFragmentSource source;
    source.port=1;source.identity="expand-witness-input";source.names={"a","b"};
    source.types={d::LogicalType::INTEGER,d::LogicalType::INTEGER};
    lemo::register_native_fragment_source(sender,source);
    const auto zero=planning_node<e::ExpandExec>(e::ExpandExec::Projections{{},{},{}},e::SparkPlan::Attributes{},leaf);
    const auto build=[&] {
        lemo::NativeLogicalPlan plan;
        plan.root=lemo::compile_native_expand_row_witness(sender,*zero,
            input(sender,"SELECT * FROM "+lemo::native_source_function(1)+"()"),
            d::TableIndex(10000),d::TableIndex(10001),d::TableIndex(10002));
        plan.types=plan.root->types;plan.names={"__private_expand_witness"};return plan;
    };
    auto plan=build();
    check(plan.types==d::vector<d::LogicalType>{d::LogicalType::BIGINT} &&
        plan.root->type==d::LogicalOperatorType::LOGICAL_PROJECTION &&
        plan.root->children[0]->type==d::LogicalOperatorType::LOGICAL_PROJECTION &&
        plan.root->children[0]->children[0]->type==d::LogicalOperatorType::LOGICAL_UNNEST,
        "zero-business Expand witness must use the sealed ordinary format82 graph");
    const auto fragment=lemo::serialize_native_expand_fragment(sender,plan);
    check(fragment.expand && fragment.partitioning->scope==lemo::NativePartitionScope::RowLocal &&
        fragment.output_lineage.empty() && zero->output().empty(),
        "storage witness cannot invent business attributes or inherit seed identity");
    auto ordinary_proof_root=build();auto binder=d::Binder::CreateBinder(*sender.context);
    const auto proof=lemo::retain_native_row_domains(ordinary_proof_root.root,*binder);
    check(!proof.carries_zero_column_rows(),
        "a nonzero storage witness is not a native zero-business row-domain certificate");
    d::DuckDB independent(nullptr);d::Connection receiver(independent);
    lemo::register_native_fragment_source(receiver,source);
    auto rows=execute(receiver,lemo::restore_native_fragment(receiver,fragment,
        fragment_input(receiver, source, "SELECT * FROM (VALUES (NULL::INTEGER,NULL::INTEGER),(1,2),(1,2))t(a,b)")));
    check(rows->RowCount()==9 && rows->ColumnCount()==1,
        "row witness must preserve N times G including all-NULL inputs and duplicates");
    for(size_t row=0;row<rows->RowCount();++row)
        check(rows->Collection().GetValue(0,row)==d::Value::BIGINT(1),"row witness changed its private marker");
    auto empty=execute(receiver,lemo::restore_native_fragment(receiver,fragment,
        fragment_input(receiver, source, "SELECT NULL::INTEGER a,NULL::INTEGER b WHERE false")));
    check(empty->RowCount()==0,"row witness cannot manufacture rows for empty input");
    auto business=planning_node<e::ExpandExec>(e::ExpandExec::Projections{{leaf->output()[0]}},
        e::SparkPlan::Attributes{leaf->output()[0]},leaf);
    rejects([&]{lemo::compile_native_expand_row_witness(sender,*business,input(sender,"SELECT 1::INTEGER a,2::INTEGER b"),
        d::TableIndex(10000),d::TableIndex(10001),d::TableIndex(10002));},"zero-business projection domain");
    rejects([&]{lemo::compile_native_expand_row_witness(sender,*zero,input(sender,"SELECT 1::BIGINT a,2::INTEGER b"),
        d::TableIndex(10000),d::TableIndex(10001),d::TableIndex(10002));},"input type differs");
    rejects([&]{lemo::compile_native_expand_row_witness(sender,*zero,input(sender,"SELECT 1::INTEGER a"),
        d::TableIndex(10000),d::TableIndex(10001),d::TableIndex(10002));},"input width differs");
    rejects([&]{lemo::compile_native_expand_row_witness(sender,*zero,input(sender,"SELECT 1::INTEGER a,2::INTEGER b"),
        d::TableIndex(10000),d::TableIndex(10001),d::TableIndex(10000));},"indexes must be distinct");
    auto malformed=build();
    malformed.root->expressions[0]=d::make_uniq<d::BoundConstantExpression>(d::Value::BIGINT(1));
    rejects([&]{lemo::serialize_native_expand_fragment(sender,malformed);},"sealed output");
    auto wrong_shape=build();
    auto &generated=*wrong_shape.root->children[0]->children[0];
    generated.expressions.push_back(generated.expressions[0]->Copy());
    rejects([&]{lemo::serialize_native_expand_fragment(sender,wrong_shape);},"exactly one native UNNEST");
    auto wrong_ordinal=build();
    auto &extract=wrong_ordinal.root->children[0]->expressions[0]->Cast<d::BoundFunctionExpression>();
    extract.GetChildrenMutable()[1]=d::make_uniq<d::BoundConstantExpression>(d::Value::BIGINT(2));
    rejects([&]{lemo::serialize_native_expand_fragment(sender,wrong_ordinal);},"field ordinal/type differs");
}
void run(){
    d::DuckDB db(nullptr);auto owner=lemo::NativePlanningConnection::create(std::make_unique<d::Connection>(db));auto &con=*owner.get();auto a=attribute("a"),b=attribute("b");
    auto leaf=planning_node<Input>(e::SparkPlan::Attributes{a,b},planning_node<c::SinglePartition>());
    auto x=attribute("x"),y=attribute("y"),gid=attribute("gid");
    const auto null=[](){return planning_node<c::Literal>(d::Value(d::LogicalType::INTEGER));};
    auto expand=planning_node<e::ExpandExec>(e::ExpandExec::Projections{
        {a,null(),planning_node<c::Literal>(d::Value::INTEGER(0))},
        {null(),b,planning_node<c::Literal>(d::Value::INTEGER(1))}},e::SparkPlan::Attributes{x,y,gid},leaf);
    const std::string rows="SELECT * FROM (VALUES (1::INTEGER,10::INTEGER),(2,20),(NULL,30)) t(a,b)";
    expand_codec_contract(leaf,expand);
    expand_row_witness_contract(leaf);
    auto result=execute(con,lemo::compile_native_expand(con,*expand,input(con,rows),d::TableIndex(1000),d::TableIndex(1001)));
    check(result->RowCount()==6 && expand->output_partitioning()->num_partitions()==0 && expand->output_ordering().empty(),
        "native Expand generates every projection per input and declares source unknown partitioning");
    int first=0,second=0;
    for(size_t row=0;row<result->RowCount();++row){const auto group=result->Collection().GetValue(2,row).GetValue<int>();
        if(group==0){++first;check(result->Collection().GetValue(1,row).IsNull(),"inactive distinct input is native NULL");}
        else {++second;check(group==1 && result->Collection().GetValue(0,row).IsNull(),"other inactive input is native NULL");}}
    check(first==3 && second==3 && expand->references().contains(*a) && expand->references().contains(*b) && !expand->references().contains(*x),
        "references exclude produced output attributes and both projection domains preserve multiplicity");
    check(expand->clone()->fast_equals(*expand),"Expand copy retains nested projection shape and output identities");
    auto empty=execute(con,lemo::compile_native_expand(con,*expand,input(con,"SELECT NULL::INTEGER a,NULL::INTEGER b WHERE false"),d::TableIndex(1000),d::TableIndex(1001)));
    check(empty->RowCount()==0,"empty input does not generate Expand rows");
    auto zero=planning_node<e::ExpandExec>(e::ExpandExec::Projections{{},{},{}},e::SparkPlan::Attributes{},leaf);
    auto count=lemo::bind_native_count_star(con)->to_aggregate_expression();
    e::aggregate::AggregateExecRequest complete;complete.child=zero;complete.aggregate_expressions={count};complete.aggregate_attributes={count->result_attribute()};complete.result_expressions={count->result_attribute()};
    auto expanded=lemo::compile_native_expand(con,*zero,input(con,rows),d::TableIndex(1000),d::TableIndex(1001));
    auto counted=execute(con,lemo::compile_native_aggregate_phase(con,complete,std::move(expanded),
        {d::TableIndex(1010),d::TableIndex(1011),d::TableIndex(1012),d::TableIndex(1013)},lemo::NativeAggregateDistinctInput::NoDistinct));
    check(counted->Collection().GetValue(0,0).GetValue<int64_t>()==9,"zero-column Expand preserves generated row bag for native CountStar");
    auto no_projections=planning_node<e::ExpandExec>(e::ExpandExec::Projections{},e::SparkPlan::Attributes{x},leaf);
    rejects([&]{lemo::compile_native_expand(con,*no_projections,input(con,rows),d::TableIndex(1000),d::TableIndex(1001));},"at least one projection");
    auto only_null=planning_node<e::ExpandExec>(e::ExpandExec::Projections{{null()}},e::SparkPlan::Attributes{x},leaf);
    auto null_rows=execute(con,lemo::compile_native_expand(con,*only_null,input(con,rows),d::TableIndex(1000),d::TableIndex(1001)));
    check(null_rows->RowCount()==3 && null_rows->Collection().GetValue(0,0).IsNull(),"all-NULL projection still produces one row per input");
    auto random=planning_node<c::ApplyFunctionExpression>(lemo::bind_native_scalar_function(con,"main","random",{}),c::Expression::Children{});
    auto random_output=planning_node<c::AttributeReference>("random",d::LogicalType::DOUBLE);
    auto nondeterministic=planning_node<e::ExpandExec>(e::ExpandExec::Projections{{random}},e::SparkPlan::Attributes{random_output},leaf);
    rejects([&]{lemo::compile_native_expand(con,*nondeterministic,input(con,rows),d::TableIndex(1000),d::TableIndex(1001));},"deterministic nonthrowing");
    lemo::CatalystExpressionCompiler expand_compiler(con,c::AttributeSeq(leaf->output()));
    auto failed_cast=expand_compiler.bind_cast(planning_node<c::Cast>(planning_node<c::Literal>(d::Value("invalid-expand-integer")),d::LogicalType::INTEGER));
    auto throwing=planning_node<e::ExpandExec>(e::ExpandExec::Projections{{failed_cast}},e::SparkPlan::Attributes{x},leaf);
    rejects([&]{lemo::compile_native_expand(con,*throwing,input(con,rows),d::TableIndex(1000),d::TableIndex(1001));},"deterministic nonthrowing");
    auto string_attribute=planning_node<c::AttributeReference>("s",d::LogicalType::VARCHAR_COLLATION("nocase"));
    auto strings=planning_node<Input>(e::SparkPlan::Attributes{string_attribute},planning_node<c::SinglePartition>());
    auto callable=lemo::bind_native_grouping_callable(con,c::AnnotatedType(string_attribute->data_type()));
    check(bool(callable),"fixture collation requires a native prepared key");
    auto prepared=planning_node<c::Alias>(planning_node<c::ApplyFunctionExpression>(*callable,c::Expression::Children{string_attribute}),"prepared");
    auto keys=planning_node<e::ProjectExec>(e::ProjectExec::NamedList{prepared,string_attribute},strings);
    auto key=prepared->to_attribute();
    auto good=planning_node<e::ExpandExec>(e::ExpandExec::Projections{{key},{planning_node<c::Literal>(d::Value(key->data_type()))}},e::SparkPlan::Attributes{key},keys);
    e::aggregate::AggregateExecRequest qualification;qualification.grouping_expressions={key};qualification.child=good;
    check(lemo::qualify_native_hash_aggregate(con,qualification).supported,"Expand carries prepared key facts only when every output projection is prepared or NULL");
    auto mixed=planning_node<e::ExpandExec>(e::ExpandExec::Projections{{key},{string_attribute}},e::SparkPlan::Attributes{key},keys);
    qualification.child=mixed;
    rejects([&]{lemo::qualify_native_hash_aggregate(con,qualification);},"prepared grouping keys");
    const auto logical_input=planning_node<c::LocalRelation>(c::LogicalPlan::Attributes{a,b});
    auto filtered=planning_node<c::Filter>(planning_node<c::IsNotNull>(a),logical_input);
    auto alias=planning_node<c::Alias>(b,"value");
    auto projected=planning_node<c::Project>(c::Project::ProjectList{alias},filtered);
    lemo::CatalystExpressionCompiler compiler(con,c::AttributeSeq(projected->output()));
    auto order=compiler.bind_order(planning_node<c::SortOrder>(alias->to_attribute(),c::SortDirection::descending()));
    auto logical_sort=planning_node<c::Sort>(c::SortOrder::Ordering{order},true,projected);
    auto planner=planning_node<Planner>();auto basic=planning_node<e::BasicOperators>();
    planner->configure({planning_node<InputStrategy>(logical_input,leaf),basic});
    auto physical=planner->plan(logical_sort).next();
    uint64_t next=1000;lemo::NativeTaskRegionOptions options;options.allocate_index=[&]{return d::TableIndex(next++);};
    lemo::NativeTaskInputBinding binding{leaf,[&](d::Connection &connection,const lemo::NativeTaskIndexAllocator &){return input(connection,rows);}};
    auto planned=execute(con,lemo::compile_native_task_region(con,physical,{binding},options));
    check(planned->RowCount()==2 && planned->Collection().GetValue(0,0).GetValue<int>()==20,
        "source BasicOperators plans LP Sort/Project/Filter into an executable permanent region");
    rejects([&]{basic->apply(planning_node<c::Distinct>(logical_input));},"optimizer lowering");
    c::RewriteDistinctAggregateBindings bindings;
    auto access=c::CurrentAccess::get();auto native=c::qualify_native(owner);
    bindings.max=decltype(bindings.max)::make(access,native,[](e::PlanningOwnerAccess &,const Native &connection,const c::Expression::Ptr &child)->c::RewriteDistinctAggregateBindings::Function{return lemo::bind_native_max(*connection.get().get(),child);});
    bindings.first=decltype(bindings.first)::make(access,native,[](e::PlanningOwnerAccess &,const Native &connection,const c::Expression::Ptr &child,bool ignore)->c::RewriteDistinctAggregateBindings::Function{return lemo::bind_native_first(*connection.get().get(),child,ignore);});
    using Equality=std::tuple<Native,c::LogicalPlan::Attributes>;
    bindings.equality=decltype(bindings.equality)::make(access,Equality{native,logical_input->output()},[](e::PlanningOwnerAccess &,const Equality &values,const c::Expression::Ptr &left,const c::Expression::Ptr &right)->e::PlanningBorrow<const c::EqualTo>{lemo::CatalystExpressionCompiler equality(*std::get<0>(values).get().get(),c::AttributeSeq(std::get<1>(values)));return planning_cast<const c::EqualTo>(equality.bind_equality(planning_node<c::EqualTo>(left,right)));});
    auto da=lemo::bind_native_count(con,a)->to_aggregate_expression(true), distinct_b=lemo::bind_native_sum(con,b)->to_aggregate_expression(true);
    auto aggregate=planning_node<c::Aggregate>(c::Expression::Children{},c::Aggregate::AggregateList{
        planning_node<c::Alias>(da,"da"),planning_node<c::Alias>(distinct_b,"db"),planning_node<c::Alias>(count,"n")},logical_input);
    auto rewritten=planning_node<c::RewriteDistinctAggregates>(bindings)->apply(aggregate);
    auto aggregation=planning_node<e::Aggregation>(planning_node<Backend>(owner));
    planner->configure({aggregation,planning_node<InputStrategy>(logical_input,leaf),basic});
    auto distinct_physical=planner->plan(rewritten).next();
    auto expanded_node=distinct_physical->find([](const e::SparkPlan::Ptr &node){return dynamic_cast<const e::ExpandExec *>(&*node)!=nullptr;});
    check(bool(expanded_node),"real DISTINCT rewrite reaches BasicOperators ExpandExec through SparkPlanner");
    auto expanded_rows=execute(con,lemo::compile_native_task_region(con,expanded_node,{binding},options));
    check(expanded_rows->RowCount()==9,"native Expand executes all real multiple-DISTINCT projection domains");
    rejects([&]{lemo::compile_native_task_region(con,distinct_physical,{binding},options);},"unmet physical");
    e::exchange::EnsureRequirementsOptions preparation;
    preparation.num_shuffle_partitions=7;preparation.default_num_shuffle_partitions=7;
    auto distinct_prepared=planning_node<e::exchange::EnsureRequirements>(true,e::exchange::EnsureRequirements::DistributionPtr{},preparation)->apply(distinct_physical);
    check(e::exchange::ValidateRequirements::validate(*distinct_prepared),"real multi-DISTINCT physical tree has distinct_prepared distribution and ordering");
    size_t keyed_shuffles=0,necessary_single=0;
    distinct_prepared->foreach([&](const e::SparkPlan::Ptr &node){
        if(auto shuffle=planning_cast<const e::exchange::ShuffleExchangeExec>(node)){
            if(dynamic_cast<const c::SinglePartition *>(&*shuffle->output_partitioning()))++necessary_single;
            else {++keyed_shuffles;check(shuffle->output_partitioning()->num_partitions()==7,"keyed DISTINCT shuffle retains configured parallelism");}
        }
    });
    check(keyed_shuffles>0 && necessary_single==1,"multi-DISTINCT uses keyed parallel shuffle and only final global aggregate gathers");
    rejects([&]{lemo::compile_native_task_region(con,distinct_prepared,{binding},options);},"Unsupported physical node Exchange");

}
}
int main(){try{lemo::test::initialize_planner_conf();lemo::test::physical::owner_run([]{run();merge_target_id_codec_contract();merge_rows_codec_contract();replicate_rows_contract();array_generate_contract();map_generate_contract();
    try { inline_generate_contract(); } catch (const std::exception &error) { throw std::runtime_error(std::string("Inline contract: ") + error.what()); }
    try { stack_generate_contract(); } catch (const std::exception &error) { throw std::runtime_error(std::string("Stack contract: ") + error.what()); }});std::cout<<"Native Expand and BasicOperators passed\n";return 0;}catch(const std::exception &error){std::cerr<<error.what()<<'\n';return 1;}}
