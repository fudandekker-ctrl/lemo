#include "gtest_runner.hpp"
#include "lemo/execution/spark_plan.hpp"
#include "lemo/catalyst/expressions/codegen/code_and_comment.hpp"
#include "lemo/execution/codegen_support.hpp"
#include "lemo/execution/generate_predicate_helper.hpp"
#include "lemo/execution/joins/join_codegen_support.hpp"
#include "lemo/execution/blocking_operator_with_codegen.hpp"
#include "lemo/execution/input_rdd_codegen.hpp"
#include "lemo/execution/input_adapter.hpp"
#include "lemo/execution/whole_stage_codegen_exec.hpp"
#include "../../catalyst/tests/planner_conf_fixture.hpp"
#include "lemo/execution/sample_exec.hpp"
#include <cmath>
#include <limits>
#include "lemo/catalyst/plans/expression_fields.hpp"
#include "lemo/execution/script_transformation_io_schema.hpp"
#include "lemo/execution/spark_script_transformation_exec.hpp"
#include "lemo/execution/spark_strategies.hpp"
#include "lemo/catalyst/plans/logical/script_transformation.hpp"
#include "lemo/execution/hive/hive_script_transformation_exec.hpp"
#include "lemo/execution/objects.hpp"
#include "lemo/execution/append_columns_exec.hpp"
#include "lemo/execution/append_columns_with_object_exec.hpp"
#include "lemo/execution/map_partitions_exec.hpp"
#include "lemo/execution/serialize_from_object_exec.hpp"
#include "lemo/execution/co_group_exec.hpp"
#include "lemo/execution/map_groups_exec.hpp"
#include "lemo/execution/object_consumer_exec.hpp"
#include "lemo/execution/datasources/v2/supports_v1_write.hpp"
#include "lemo/execution/datasources/v2/merge_rows_exec.hpp"
#include "lemo/sql/internal/sql_conf.hpp"
#include "lemo/catalyst/planning_sql_conf.hpp"
#include "lemo/execution/multi_result_exec.hpp"
#include "lemo/execution/datasources/v2/explain_only_spark_plan.hpp"
#include "lemo/execution/python/attach_distributed_sequence_exec.hpp"
#include "lemo/execution/basic_physical_operators.hpp"
#include "lemo/execution/sort_exec.hpp"
#include "lemo/execution/columnar.hpp"
#include "lemo/execution/debug/set_accumulator.hpp"
#include "lemo/rdd/task_context.hpp"
#include "lemo/execution/empty_relation_exec.hpp"
#include "lemo/execution/subquery.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include <atomic>
#include <iostream>
#include <future>
#include <type_traits>
#include "managed_physical_fixture.hpp"

namespace {
namespace c = lemo::catalyst;
namespace e = lemo::execution;
using lemo::test::physical::make;
using lemo::test::physical::cast;
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
template<class F> void rejects(F f) { try { f(); } catch (const std::exception &) { return; } throw std::runtime_error("expected physical plan failure"); }
class State final : public e::PlanningHeapObject {
    struct GCArgs {};
    friend struct c::NodeFactory<State>;
    static GCArgs prepare(e::PlanningOwnerAccess &) { return {}; }
public:
    using Ptr = e::PlanningBorrow<const State>;
    State(e::PlanningOwnerAccess &access, GCArgs &&) noexcept : PlanningHeapObject(access), fields_(std::make_tuple(0,0,0,0,0,0,0,0,false,false)) {}
    int &prepares() const { return fields_.get<0>(); }
    int &rows() const { return fields_.get<1>(); }
    int &columnar() const { return fields_.get<2>(); }
    int &broadcast() const { return fields_.get<3>(); }
    int &cleanups() const { return fields_.get<4>(); }
    int &updates() const { return fields_.get<5>(); }
    int &fail_prepare() const { return fields_.get<6>(); }
    int &fail_update() const { return fields_.get<7>(); }
    bool &fail_execute() const { return fields_.get<8>(); }
    bool &fatal_once() const { return fields_.get<9>(); }
private:
    mutable c::PlanningFields<int,int,int,int,int,int,int,int,bool,bool> fields_;
};
// Lifecycle probe only: returning an empty RDD pointer proves no data execution.
// No fake RDD implementation, row codec, or old graph lowering is used.
class Probe final : public e::SparkPlan {
    using StoredChildren = c::FieldCodec<Children>::Stored;
    using StoredExpressions = c::FieldCodec<Expressions>::Stored;
    struct GCArgs { PreparedOrigin origin; std::tuple<cppgc::Member<const State>, std::string, StoredChildren, StoredExpressions> fields; };
    friend struct c::NodeFactory<Probe>;
    static GCArgs prepare(e::PlanningOwnerAccess &access, std::string label, Children children = {}, Expressions expressions = {}, State::Ptr state = {}) {
        if (!state) state = make<State>();
        return {capture_origin(), {access.member(state), std::move(label), c::FieldCodec<Children>::store(access, children), c::FieldCodec<Expressions>::store(access, expressions)}};
    }
public:
    using SparkPlan::prepare;
    Probe(e::PlanningOwnerAccess &access, GCArgs &&args) noexcept : SparkPlan(access, std::move(args.origin)), fields_(std::move(args.fields)) {}
    c::PlanningChildrenView<const e::SparkPlan> children() const override { return member_view(fields_.get<2>()); }
    Attributes output() const override { return {}; }
    std::string node_name() const override { return fields_.get<1>(); }
    std::string arg_string(int32_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
    void cleanup_resources() const override { ++state()->cleanups(); SparkPlan::cleanup_resources(); }
    State::Ptr state() const { return c::CurrentAccess::get().local(fields_.get<0>()); }
    void Trace(cppgc::Visitor *visitor) const override { SparkPlan::Trace(visitor); fields_.Trace(visitor); }
protected:
    Expressions expression_arguments() const override { auto access = c::CurrentAccess::get(); return c::FieldRead<StoredExpressions>::read(access, fields_.get<3>()); }
    Ptr copy_with_children(Children children) const override { return make<Probe>(node_name(), children, expression_arguments(), state()); }
    Ptr copy_with_expressions(Expressions expressions) const override { return make<Probe>(node_name(), Children(children().begin(), children().end()), expressions, state()); }
    bool same_parameters(const SparkPlan &other) const override {
        const auto &p = static_cast<const Probe &>(other); const auto es = expression_arguments(), theirs = p.expression_arguments();
        if (node_name() != p.node_name() || es.size() != theirs.size()) return false;
        for (size_t i = 0; i < es.size(); ++i) if (!es[i]->fast_equals(*theirs[i])) return false;
        return true;
    }
    size_t parameter_hash() const override { return std::hash<std::string>{}(node_name()); }
    void do_prepare() const override { ++state()->prepares(); if (state()->fail_prepare() > 0) { --state()->fail_prepare(); throw std::runtime_error("prepare fixture failure"); } }
    e::PlanningRDD::Ptr do_execute() const override {
        ++state()->rows();
        if (std::exchange(state()->fatal_once(), false)) throw std::bad_alloc();
        if (state()->fail_execute()) throw std::runtime_error("execute fixture failure");
        return {};
    }
    e::PlanningRDD::Ptr do_execute_columnar() const override { ++state()->columnar(); return {}; }
    std::any do_execute_broadcast() const override { ++state()->broadcast(); return std::shared_ptr<lemo::broadcast::Broadcast<int>>{}; }
private:
    c::PlanningFields<cppgc::Member<const State>, std::string, StoredChildren, StoredExpressions> fields_;
};
class SubqueryProbe final : public e::BaseSubqueryExec {
    struct GCArgs { PreparedOrigin origin; std::tuple<std::vector<cppgc::Member<const e::SparkPlan>>, cppgc::Member<const State>> fields; };
    friend struct c::NodeFactory<SubqueryProbe>;
    static GCArgs prepare(e::PlanningOwnerAccess &access, Ptr child, State::Ptr state = {}) {
        if (!state) state = make<State>();
        return {capture_origin(), {c::FieldCodec<Children>::store(access, Children{child}), access.member(state)}};
    }
public:
    SubqueryProbe(e::PlanningOwnerAccess &access, GCArgs &&args) noexcept : BaseSubqueryExec(access, std::move(args.origin)), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *visitor) const override { BaseSubqueryExec::Trace(visitor); fields_.Trace(visitor); }
    const std::string &name() const override { static const std::string name = "subquery"; return name; }
    Ptr child() const override { return c::CurrentAccess::get().local(fields_.get<0>().at(0)); }
    c::PlanningChildrenView<const e::SparkPlan> children() const override { return member_view(fields_.get<0>()); }
    std::string node_name() const override { return "SubqueryProbe"; }
    std::string arg_string(int32_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children children) const override { return make<SubqueryProbe>(children.at(0), state()); }
    Ptr copy_with_expressions(Expressions expressions) const override {
        check(expressions.empty(), "no subquery expression fields"); return make<SubqueryProbe>(child(), state());
    }
    bool same_parameters(const SparkPlan &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
    void do_prepare() const override { ++state()->prepares(); }
    e::PlanningRDD::Ptr do_execute() const override { ++state()->rows(); return {}; }
private:
    State::Ptr state() const { return c::CurrentAccess::get().local(fields_.get<1>()); }
    c::PlanningFields<std::vector<cppgc::Member<const e::SparkPlan>>, cppgc::Member<const State>> fields_;
};
class SubqueryExpression final : public c::LeafLike<e::ExecSubqueryExpression> {
    struct GCArgs { PreparedOrigin origin; PreparedChildren children; std::tuple<cppgc::Member<const e::BaseSubqueryExec>, cppgc::Member<const State>, c::ExprId> fields; };
    friend struct c::NodeFactory<SubqueryExpression>;
    static GCArgs prepare(e::PlanningOwnerAccess &access, PlanPtr plan, State::Ptr state, c::ExprId id = c::ExprId::new_expr_id()) { return {capture_origin(), prepare_children(access, {}), {access.member(plan), access.member(state), id}}; }
public:
    SubqueryExpression(e::PlanningOwnerAccess &access, GCArgs &&args) noexcept : LeafLike(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *visitor) const override { LeafLike::Trace(visitor); fields_.Trace(visitor); }
    PlanPtr plan() const override { return c::CurrentAccess::get().local(fields_.get<0>()); }
    c::ExprId expr_id() const override { return fields_.get<2>(); }
    e::PlanningBorrow<const c::PlanExpression<e::BaseSubqueryExec>> with_new_plan(PlanPtr plan) const override {
        return make<SubqueryExpression>(std::move(plan), state(), expr_id());
    }
    void update_result() const override { ++state()->updates(); if (state()->fail_update() > 0) { --state()->fail_update(); throw std::runtime_error("subquery update fixture failure"); } }
    duckdb::LogicalType data_type() const override { return duckdb::LogicalType::INTEGER; }
    bool nullable() const override { return true; }
    std::string node_name() const override { return "SubqueryExpression"; }
    std::string arg_string(int32_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    Ptr copy_with_children(Children children) const override {
        check(children.empty(), "subquery expression is leaf"); return make<SubqueryExpression>(plan(), state(), expr_id());
    }
    bool same_parameters(const c::Expression &other) const override {
        const auto &p = static_cast<const SubqueryExpression &>(other);
        return expr_id() == p.expr_id() && plan()->fast_equals(*p.plan());
    }
    size_t parameter_hash() const override { return expr_id().hash_code(); }

private:
    State::Ptr state() const { return c::CurrentAccess::get().local(fields_.get<1>()); }
    c::PlanningFields<cppgc::Member<const e::BaseSubqueryExec>, cppgc::Member<const State>, c::ExprId> fields_;
};
class EmptyExec final : public e::LeafExecNode {
    struct GCArgs { GCBase base; };
    friend struct c::NodeFactory<EmptyExec>;
    static GCArgs prepare(e::PlanningOwnerAccess &access) { return {prepare_base(access)}; }
public:
    EmptyExec(e::PlanningOwnerAccess &access, GCArgs &&args) noexcept : LeafExecNode(access, std::move(args.base)) {}
    Attributes output() const override { return {}; }
    std::string node_name() const override { return "EmptyExec"; }
    std::string arg_string(int32_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children children) const override { check(children.empty(), "empty leaf"); return make<EmptyExec>(); }
    Ptr copy_with_expressions(Expressions expressions) const override { check(expressions.empty(), "empty leaf fields"); return make<EmptyExec>(); }
    bool same_parameters(const SparkPlan &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
    e::PlanningRDD::Ptr do_execute() const override { return {}; }
};
void multi_result_definition() {
    // Spark 4.0.1 MultiResultExec.scala: output is lastOption.output or Nil;
    // withNewChildrenInternal copies the same ordered children field.
    auto empty = make<e::MultiResultExec>(e::SparkPlan::Children{});
    check(empty->children().empty() && empty->output().empty(), "MultiResult empty children retain empty output");
    auto first_attribute = make<c::AttributeReference>("first", duckdb::LogicalType::INTEGER);
    auto last_attribute = make<c::AttributeReference>("last", duckdb::LogicalType::BIGINT, false);
    auto first = make<e::EmptyRelationExec>(make<c::LocalRelation>(e::SparkPlan::Attributes{first_attribute}));
    auto last = make<e::EmptyRelationExec>(make<c::LocalRelation>(e::SparkPlan::Attributes{last_attribute, last_attribute}));
    auto plan = make<e::MultiResultExec>(e::SparkPlan::Children{first, last});
    const auto output = plan->output();
    check(output.size() == 2 && output[0]->expr_id() == last_attribute->expr_id() &&
        output[1]->expr_id() == last_attribute->expr_id() && output[0]->data_type() == duckdb::LogicalType::BIGINT &&
        !output[0]->nullable(), "MultiResult takes the last output without merging or deduplicating slots");
    check(plan->expressions().empty() && plan->children().size() == 2,
        "MultiResult has only its ordered children field");
    auto replaced = plan->with_new_children({last, first});
    check(bool(cast<e::MultiResultExec>(replaced)) && replaced->output().size() == 1 &&
        replaced->output()[0]->expr_id() == first_attribute->expr_id(), "MultiResult child replacement changes the selected output");
    check(plan->clone()->fast_equals(*plan), "MultiResult clone preserves its structural definition");
    rejects([&] { make<e::MultiResultExec>(e::SparkPlan::Children{e::SparkPlan::Ptr{}}); });
    auto earlier = make<Probe>("multi-result-earlier");
    auto selected = make<Probe>("multi-result-selected");
    auto executable = make<e::MultiResultExec>(e::SparkPlan::Children{earlier, selected});
    check(executable->execute() == selected->execute() &&
        earlier->state()->rows() == 0 && selected->state()->rows() == 1,
        "MultiResult executes only the final child and reuses its result");
    rejects([&] { empty->execute(); }); // This fixture has no native backend for the empty RDD.
}
void explain_only_definition() {
    namespace v2 = e::datasources::v2;
    // Spark ExplainOnlySparkPlan.scala: a LogicalPlan payload, not a physical
    // child or output schema; simpleString forwards its actual maxFields.
    auto attribute = make<c::AttributeReference>("explain_value", duckdb::LogicalType::INTEGER);
    auto logical = make<c::LocalRelation>(e::SparkPlan::Attributes{attribute});
    auto plan = make<v2::ExplainOnlySparkPlan>(logical);
    check(plan->children().empty() && plan->inner_children().empty() && plan->expressions().empty(),
        "ExplainOnly keeps the logical payload outside its physical children and expression fields");
    check(plan->output().empty() && !logical->output().empty(), "ExplainOnly never exposes the logical output as a result schema");
    check(plan->simple_string(0) == logical->simple_string(0) && plan->simple_string(1) == logical->simple_string(1),
        "ExplainOnly forwards maxFields to the logical plan");
    check(!cast<e::LeafExecNode>(plan), "ExplainOnly uses SparkPlan with LeafLike, not LeafExecNode");
    auto copied = cast<v2::ExplainOnlySparkPlan>(plan->clone());
    check(copied && copied->to_explain()->fast_equals(*logical) && copied->fast_equals(*plan) &&
        copied->hash_code() == plan->hash_code(), "ExplainOnly copy preserves its logical field and structural identity");
    auto different = make<v2::ExplainOnlySparkPlan>(make<c::LocalRelation>(e::SparkPlan::Attributes{}));
    check(!different->fast_equals(*plan), "ExplainOnly equality includes its logical field even though output is always empty");
    rejects([&] { plan->with_new_children({make<EmptyExec>()}); });
    rejects([&] { make<v2::ExplainOnlySparkPlan>(c::LogicalPlan::Ptr{}); });
    bool unsupported = false;
    try { plan->execute(); }
    catch (const std::logic_error &error) {
        unsupported = std::string(error.what()).find("ExplainOnlySparkPlan cannot execute") != std::string::npos;
    }
    check(unsupported, "ExplainOnly preserves the source unconditional execution rejection");
}
void attach_distributed_sequence_definition() {
    using Sequence = e::python::AttachDistributedSequenceExec;
    auto payload = make<c::AttributeReference>("payload", duckdb::LogicalType::INTEGER);
    auto sequence = make<c::AttributeReference>("sequence", duckdb::LogicalType::BIGINT, false);
    auto leaf = make<e::EmptyRelationExec>(make<c::LocalRelation>(e::SparkPlan::Attributes{payload, payload}));
    auto grouped = make<e::CoalesceExec>(1, leaf);
    auto ordered = make<e::SortExec>(c::SortOrder::Ordering{make<c::SortOrder>(payload, c::SortDirection::ascending())}, false, grouped);
    auto plan = make<Sequence>(sequence, ordered);
    const auto output = plan->output();
    check(output.size() == 3 && output[0]->expr_id() == sequence->expr_id() &&
        output[1]->expr_id() == payload->expr_id() && output[2]->expr_id() == payload->expr_id(),
        "distributed sequence prepends its attribute and preserves all child output occurrences");
    check(plan->produced_attributes() == c::AttributeSet(sequence) && plan->references().empty() && plan->expressions().size() == 1,
        "distributed sequence produces its attribute instead of requiring it from the child");
    check(bool(cast<c::SinglePartition>(plan->output_partitioning())) &&
        !ordered->output_ordering().empty() && plan->output_ordering().empty(),
        "distributed sequence forwards partitioning but makes no child ordering guarantee");
    auto replacement = make<Probe>("sequence-new-child");
    auto changed = cast<Sequence>(plan->with_new_children({replacement}));
    check(changed && changed->sequence_attr()->expr_id() == sequence->expr_id() && changed->output().size() == 1 &&
        bool(cast<c::UnknownPartitioning>(changed->output_partitioning())),
        "distributed sequence copy recomputes output for the new child and retains the sequence field");
    check(plan->clone()->fast_equals(*plan), "distributed sequence clone retains the declared parameters");
    check(plan->simple_string(0) == "AttachDistributedSequence[... 3 more fields] Index: " + sequence->simple_string() &&
        plan->simple_string(1).find("... 2 more fields") != std::string::npos,
        "distributed sequence preserves source zero/one-field diagnostic truncation");
    check(plan->simple_string(INT32_MIN) == plan->simple_string(0) &&
        plan->simple_string(-1) == plan->simple_string(0) &&
        plan->simple_string(INT32_MAX).find("more fields") == std::string::npos,
        "source truncatedString takes zero for negative Int budgets without unsigned wrap");
    auto cleanup_child = make<Probe>("sequence-cleanup");
    auto cleanup_plan = make<Sequence>(sequence, cleanup_child);
    cleanup_plan->cleanup_resources();
    check(cleanup_child->state()->cleanups() == 1, "mock sequence execution still delegates child resource cleanup");
    bool unsupported = false;
    try { cleanup_plan->execute(); }
    catch (const std::logic_error &error) {
        unsupported = std::string(error.what()).find("AttachDistributedSequenceExec execution is not implemented") != std::string::npos;
    }
    check(unsupported && cleanup_child->state()->rows() == 0, "mock sequence execution does not execute a child or fabricate IDs");
}
void columnar_to_row_definition() {
    using Convert = e::ColumnarToRowExec;
    static_assert(std::is_abstract_v<e::ColumnarToRowTransition>);
    static_assert(std::is_base_of_v<e::UnaryExecNode, e::ColumnarToRowTransition>);
    static_assert(!std::is_base_of_v<e::CodegenSupport, e::ColumnarToRowTransition>);
    static_assert(std::is_base_of_v<e::ColumnarToRowTransition, Convert> && std::is_base_of_v<e::CodegenSupport, Convert>);
    static_assert(std::is_convertible_v<const Convert *, const e::SparkPlan *>);
    check(!lemo::TaskContext::get(), "ColumnarToRow driver fixture has no current Task");
    auto row = make<Probe>("columnar-to-row-input");
    rejects([&] { make<Convert>(row); });
    auto attribute = make<c::AttributeReference>("columnar_to_row_value", duckdb::LogicalType::BIGINT, false);
    auto leaf = make<e::EmptyRelationExec>(make<c::LocalRelation>(e::SparkPlan::Attributes{attribute, attribute}));
    auto ordered = make<e::SortExec>(c::SortOrder::Ordering{make<c::SortOrder>(attribute, c::SortDirection::ascending())}, false, make<e::CoalesceExec>(1, leaf));
    auto columns = make<e::RowToColumnarExec>(ordered);
    auto plan = make<Convert>(columns);
    check(plan->supports_row_based() && !plan->supports_columnar() && cast<e::CodegenSupport>(plan)->support_codegen(),
        "ColumnarToRow preserves row output defaults and actual CodegenSupport role");
    const auto output = plan->output();
    check(output.size() == 2 && output[0]->expr_id() == attribute->expr_id() && output[1]->expr_id() == attribute->expr_id() &&
        !output[0]->nullable() && output[0]->data_type() == duckdb::LogicalType::BIGINT &&
        bool(cast<c::SinglePartition>(plan->output_partitioning())) && plan->output_ordering()[0]->fast_equals(*ordered->output_ordering()[0]),
        "ColumnarToRow delegates duplicate output slots, identities, partitioning and ordering");
    check(plan->expressions().empty() && plan->produced_attributes().empty() && plan->used_inputs().empty() &&
        plan->children().size() == 1 && plan->child() == columns, "ColumnarToRow has exactly the child case field and default expression contracts");
    auto copy = cast<Convert>(plan->clone());
    check(copy != plan && copy->fast_equals(*plan) && copy->hash_code() == plan->hash_code(), "ColumnarToRow child-key copy retains both roles");
    rejects([&] { plan->do_execute(); });
    rejects([&] { plan->execute(); });
    // A real TaskContext permits the source driver-only guard to short circuit.
    // Probe has no CodegenSupport and returns null only as a lifecycle fixture.
    struct TaskScope {
        lemo::TaskContext *previous;
        explicit TaskScope(lemo::TaskContext *value) : previous(lemo::TaskContext::get()) { lemo::TaskContext::set_task_context(value); }
        ~TaskScope() { lemo::TaskContext::set_task_context(previous); }
    };
    lemo::TaskContextImpl context(1, 0, 0, 1, 0, 1, {}, std::make_shared<lemo::LocalProperties>(), {}, {}, 1);
    e::PlanningBorrow<const Convert> task_plan;
    {
        TaskScope scope(&context);
        task_plan = make<Convert>(row);
        check(bool(cast<e::CodegenSupport>(task_plan)), "Task construction accepts a non-columnar non-codegen child as source guard requires");
    }
    auto inputs = task_plan->input_rdds();
    check(inputs.size() == 1 && !inputs[0] && row->state()->columnar() == 1 && row->state()->rows() == 0,
        "inputRDDs invokes actual child executeColumnar once and retains the singleton reference, with no codegen cast or row conversion");
    rejects([&] { task_plan->clone(); });
}

void row_to_columnar_definition() {
    static_assert(std::is_base_of_v<e::UnaryExecNode, e::RowToColumnarTransition>);
    static_assert(std::is_abstract_v<e::RowToColumnarTransition>);
    auto attribute = make<c::AttributeReference>("columnar_value", duckdb::LogicalType::BIGINT, false);
    auto leaf = make<e::EmptyRelationExec>(make<c::LocalRelation>(e::SparkPlan::Attributes{attribute, attribute}));
    auto grouped = make<e::CoalesceExec>(1, leaf);
    auto ordered = make<e::SortExec>(c::SortOrder::Ordering{make<c::SortOrder>(attribute, c::SortDirection::ascending())}, false, grouped);
    auto plan = make<e::RowToColumnarExec>(ordered);
    check(bool(cast<e::RowToColumnarTransition>(plan)) && plan->supports_columnar() && !plan->supports_row_based(),
        "RowToColumnar retains its source transition tag and columnar capability defaults");
    const auto output = plan->output();
    check(output.size() == 2 && output[0]->expr_id() == attribute->expr_id() &&
        output[1]->expr_id() == attribute->expr_id() && !output[0]->nullable() &&
        output[0]->data_type() == duckdb::LogicalType::BIGINT,
        "RowToColumnar transparently preserves duplicate output slots, identity, type and nullability");
    check(bool(cast<c::SinglePartition>(plan->output_partitioning())) &&
        plan->output_ordering().size() == 1 && plan->output_ordering()[0]->fast_equals(*ordered->output_ordering()[0]),
        "RowToColumnar preserves child partitioning and ordering");
    auto empty = make<Probe>("row-to-columnar-empty");
    auto replaced = cast<e::RowToColumnarExec>(plan->with_new_children({empty}));
    check(replaced && replaced->output().empty() && replaced->output_ordering().empty() &&
        bool(cast<c::UnknownPartitioning>(replaced->output_partitioning())),
        "RowToColumnar child replacement uses the new child's attributes and properties");
    check(plan->clone()->fast_equals(*plan) && plan->expressions().empty() && plan->produced_attributes().empty(),
        "RowToColumnar has only its child parameter and does not produce new attributes");
    auto transition = make<e::RowToColumnarExec>(empty);
    check(transition->execute() == empty->execute() && empty->state()->rows() == 1,
        "RowToColumnar row entry delegates to the cached child execution");
    const auto value = transition->execute_broadcast_value();
    check(value.type() == typeid(std::shared_ptr<lemo::broadcast::Broadcast<int>>) &&
        empty->state()->broadcast() == 1, "RowToColumnar preserves the child broadcast value");
    rejects([&] { transition->execute_columnar(); });
    rejects([&] { transition->metrics(); });
    check(empty->state()->columnar() == 0, "unimplemented conversion does not execute the child");
}
// Abstract-trait probe only. Its leaf shape belongs to the fixture, not to
// ObjectProducerExec; the real unary consumer below uses the same trait.
class ObjectProducerProbe final : public e::ObjectProducingExecNode<e::LeafExecNode> {
    using Shape = e::ObjectProducingExecNode<e::LeafExecNode>;
    struct GCArgs { GCBase base; std::tuple<cppgc::Member<const c::Attribute>, cppgc::Member<const State>, bool> fields; };
    friend struct c::NodeFactory<ObjectProducerProbe>;
    static GCArgs prepare(e::PlanningOwnerAccess &access, c::AttributePtr attribute, State::Ptr state, bool hide_output = false) {
        if (!attribute || !state) throw std::invalid_argument("object producer probe requires its attribute and state");
        return {e::LeafExecNode::prepare_base(access), {access.member(attribute), access.member(state), hide_output}};
    }
public:
    ObjectProducerProbe(e::PlanningOwnerAccess &access, GCArgs &&args) noexcept : Shape(access, std::move(args.base)), fields_(std::move(args.fields)) {}
    // Source output is nonfinal: overriding it must not change the independent
    // default producedAttributes or outputObjectType implementations.
    Attributes output() const override { return fields_.get<2>() ? Attributes{} : Shape::output(); }
    std::string node_name() const override { return "ObjectProducerProbe"; }
    std::string arg_string(int32_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
    void Trace(cppgc::Visitor *visitor) const override { Shape::Trace(visitor); fields_.Trace(visitor); }
protected:
    c::AttributePtr output_obj_attr() const override { return c::CurrentAccess::get().local(fields_.get<0>()); }
    Expressions expression_arguments() const override { return {output_obj_attr()}; }
    Ptr copy_with_children(Children children) const override {
        if (!children.empty()) throw std::invalid_argument("object producer probe is a leaf");
        return make<ObjectProducerProbe>(output_obj_attr(), state(), fields_.get<2>());
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        if (expressions.size() != 1) throw std::invalid_argument("object producer probe expression arity");
        auto attribute = c::CurrentAccess::get().cast<const c::Attribute>(expressions[0]);
        if (!attribute) throw std::invalid_argument("object producer probe requires an attribute");
        return make<ObjectProducerProbe>(attribute, state(), fields_.get<2>());
    }
    bool same_parameters(const SparkPlan &other) const override {
        const auto &plan = static_cast<const ObjectProducerProbe &>(other);
        return output_obj_attr()->fast_equals(*plan.output_obj_attr()) && fields_.get<2>() == plan.fields_.get<2>();
    }
    size_t parameter_hash() const override { return output_obj_attr()->hash_code() * 31 + fields_.get<2>(); }
    e::PlanningRDD::Ptr do_execute() const override {
        ++state()->rows();
        throw std::logic_error("ObjectProducerProbe execution is not implemented (definition-only fixture)");
    }
private:
    State::Ptr state() const { return c::CurrentAccess::get().local(fields_.get<1>()); }
    c::PlanningFields<cppgc::Member<const c::Attribute>, cppgc::Member<const State>, bool> fields_;
};
void object_producer_definition() {
    using Producer = e::ObjectProducerExec;
    using Deserialize = e::DeserializeToObjectExec;
    static_assert(std::is_abstract_v<Producer>);
    static_assert(std::is_base_of_v<Producer, ObjectProducerProbe> && std::is_base_of_v<e::LeafExecNode, ObjectProducerProbe>);
    static_assert(std::is_base_of_v<Producer, Deserialize> && std::is_base_of_v<e::UnaryExecNode, Deserialize>);
    static_assert(std::is_convertible_v<const Deserialize *, const e::SparkPlan *>);
    static_assert(std::is_same_v<decltype(std::declval<const Producer &>().output_object_type()), c::AnnotatedType>);
    const auto native_type = duckdb::LogicalType::LIST(duckdb::LogicalType::INTEGER);
    const auto annotations = c::TypeAnnotations::collection(native_type, false);
    auto object = make<c::AttributeReference>("object", native_type, true, c::Metadata{}, c::ExprId::new_expr_id(),
        std::vector<std::string>{"scope"}, annotations);
    auto state = make<State>();
    auto probe = make<ObjectProducerProbe>(object, state);
    check(probe->output().size() == 1 && probe->output()[0] == object && probe->output()[0]->nullable() &&
        probe->output()[0]->qualifier() == std::vector<std::string>{"scope"} &&
        probe->produced_attributes() == c::AttributeSet(object) && probe->references().empty(),
        "ObjectProducer defaults preserve the exact single output attribute and declare it produced");
    check(probe->output_object_type() == c::AnnotatedType(native_type, annotations) && state->rows() == 0,
        "ObjectProducer type getter retains native type and nested annotations without executing");
    auto hidden = make<ObjectProducerProbe>(object, state, true);
    check(hidden->output().empty() && hidden->produced_attributes() == c::AttributeSet(object) &&
        hidden->output_object_type() == probe->output_object_type(),
        "source producedAttributes and outputObjectType read outputObjAttr independently of overridable output");
    check(probe->children().empty() && bool(cast<c::UnknownPartitioning>(probe->output_partitioning())) &&
        probe->output_ordering().empty() && probe->clone()->fast_equals(*probe),
        "ObjectProducer adds no child shape, distribution, ordering or execution mechanism to its actual base");
    auto input = make<c::AttributeReference>("input", native_type, true, c::Metadata{}, c::ExprId::new_expr_id(),
        std::vector<std::string>{}, annotations);
    auto leaf = make<e::EmptyRelationExec>(make<c::LocalRelation>(e::SparkPlan::Attributes{input}));
    auto child = make<e::CoalesceExec>(1, leaf);
    auto plan = make<Deserialize>(input, object, child);
    const auto *role = dynamic_cast<const Producer *>(&*plan);
    check(role && role->output() == e::SparkPlan::Attributes{object} && role->produced_attributes() == c::AttributeSet(object) &&
        role->output_object_type() == c::AnnotatedType(native_type, annotations) && plan->output_obj_attr() == object &&
        plan->references() == c::AttributeSet(input) && plan->child() == child &&
        bool(cast<c::SinglePartition>(plan->output_partitioning())),
        "DeserializeToObject retains its public case field, unary shape, child properties and source producer role");
    auto copied = cast<Deserialize>(plan->clone());
    check(copied && copied->output_obj_attr() == object && copied->output_object_type() == role->output_object_type() &&
        copied->fast_equals(*plan) && copied->hash_code() == plan->hash_code(), "actual object node clone preserves the trait's source defaults");
    bool unsupported = false;
    try { probe->execute(); }
    catch (const std::logic_error &error) { unsupported = std::string(error.what()).find("ObjectProducerProbe execution is not implemented") != std::string::npos; }
    check(unsupported && state->rows() == 1, "ObjectProducer supplies no executor or fabricated result for its fixture");
}
// Source-style consumer + producer composition; this fixture defines no
// MapPartitions callback and performs no object/row conversion.
class ObjectConsumerProbe final : public e::ObjectProducingExecNode<e::ObjectConsumerExec> {
    using Shape = e::ObjectProducingExecNode<e::ObjectConsumerExec>;
    struct GCArgs { GCBase base; std::tuple<cppgc::Member<const c::Attribute>, cppgc::Member<const State>> fields; };
    friend struct c::NodeFactory<ObjectConsumerProbe>;
    static GCArgs prepare(e::PlanningOwnerAccess &access, c::AttributePtr output, Ptr child, State::Ptr state) {
        if (!output || !state) throw std::invalid_argument("object consumer probe requires output and state");
        return {e::ObjectConsumerExec::prepare_base(access, child), {access.member(output), access.member(state)}};
    }
public:
    ObjectConsumerProbe(e::PlanningOwnerAccess &access, GCArgs &&args) noexcept : Shape(access, std::move(args.base)), fields_(std::move(args.fields)) {}
    std::string node_name() const override { return "ObjectConsumerProbe"; }
    std::string arg_string(int32_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
    void Trace(cppgc::Visitor *visitor) const override { Shape::Trace(visitor); fields_.Trace(visitor); }
protected:
    c::AttributePtr output_obj_attr() const override { return c::CurrentAccess::get().local(fields_.get<0>()); }
    Expressions expression_arguments() const override { return {output_obj_attr()}; }
    Ptr copy_with_children(Children children) const override {
        if (children.size() != 1) throw std::invalid_argument("object consumer probe requires one child");
        return make<ObjectConsumerProbe>(output_obj_attr(), children[0], state());
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        if (expressions.size() != 1) throw std::invalid_argument("object consumer probe expression arity");
        auto output = c::CurrentAccess::get().cast<const c::Attribute>(expressions[0]);
        if (!output) throw std::invalid_argument("object consumer probe requires output attribute");
        return make<ObjectConsumerProbe>(output, child(), state());
    }
    bool same_parameters(const SparkPlan &other) const override {
        return output_obj_attr()->fast_equals(*static_cast<const ObjectConsumerProbe &>(other).output_obj_attr());
    }
    size_t parameter_hash() const override { return output_obj_attr()->hash_code(); }
    e::PlanningRDD::Ptr do_execute() const override {
        ++state()->rows();
        throw std::logic_error("ObjectConsumerProbe execution is not implemented (definition-only fixture)");
    }
private:
    State::Ptr state() const { return c::CurrentAccess::get().local(fields_.get<1>()); }
    c::PlanningFields<cppgc::Member<const c::Attribute>, cppgc::Member<const State>> fields_;
};
void object_consumer_definition() {
    using Consumer = e::ObjectConsumerExec;
    static_assert(std::is_abstract_v<Consumer>);
    static_assert(std::is_base_of_v<e::UnaryExecNode, Consumer>);
    static_assert(std::is_base_of_v<c::ReferenceAllColumns<e::UnaryExecNode>, Consumer>);
    static_assert(std::is_base_of_v<e::ObjectProducerExec, ObjectConsumerProbe>);
    static_assert(std::is_convertible_v<const ObjectConsumerProbe *, const e::SparkPlan *>);
    static_assert(std::is_same_v<decltype(std::declval<const Consumer &>().input_object_type()), c::AnnotatedType>);
    const auto native_type = duckdb::LogicalType::LIST(duckdb::LogicalType::INTEGER);
    auto annotations = c::TypeAnnotations::collection(native_type, false);
    auto input = make<c::AttributeReference>("input_object", native_type, true, c::Metadata{}, c::ExprId::new_expr_id(),
        std::vector<std::string>{}, annotations);
    auto output = make<c::AttributeReference>("output_object", duckdb::LogicalType::BIGINT, false);
    auto input_state = make<State>(), consumer_state = make<State>();
    auto child = make<ObjectProducerProbe>(input, input_state);
    auto plan = make<ObjectConsumerProbe>(output, child, consumer_state);
    check(plan->child() == child && plan->children().size() == 1 && plan->input_object_type() == c::AnnotatedType(native_type, annotations) &&
        plan->output_object_type() == c::AnnotatedType(duckdb::LogicalType::BIGINT) && plan->output() == e::SparkPlan::Attributes{output},
        "ObjectConsumer reads its child's native type and annotations independently of the produced object type");
    check(plan->references() == c::AttributeSet(input) && plan->produced_attributes() == c::AttributeSet(output) &&
        plan->expressions().size() == 1 && plan->missing_input().empty(),
        "ReferenceAllColumns consumes the single child object even though expression fields only describe the output object");
    auto copied = cast<ObjectConsumerProbe>(plan->clone());
    check(copied && copied->child() != child && copied->child()->fast_equals(*child) &&
        copied->references() == plan->references() && copied->input_object_type() == plan->input_object_type() &&
        copied->fast_equals(*plan) && copied->hash_code() == plan->hash_code(), "consumer clone preserves source input/output roles and checked child shape");
    auto other_input = make<c::AttributeReference>("new_input", duckdb::LogicalType::VARCHAR, false);
    auto replacement = make<ObjectProducerProbe>(other_input, input_state);
    auto changed = cast<ObjectConsumerProbe>(plan->with_new_children({replacement}));
    check(changed && changed->input_object_type() == c::AnnotatedType(duckdb::LogicalType::VARCHAR) &&
        changed->references() == c::AttributeSet(other_input) && changed->output() == plan->output(),
        "child replacement rechecks the single object field and gets fresh input type and lazy references");
    auto single_child = make<e::CoalesceExec>(1, child);
    auto over_single = make<ObjectConsumerProbe>(output, single_child, consumer_state);
    check(bool(cast<c::SinglePartition>(single_child->output_partitioning())) &&
        bool(cast<c::UnknownPartitioning>(over_single->output_partitioning())),
        "ObjectConsumer keeps SparkPlan's unknown partitioning default instead of introducing child delegation");
    auto empty = make<Probe>("consumer_empty");
    auto duplicate = make<e::EmptyRelationExec>(make<c::LocalRelation>(e::SparkPlan::Attributes{input, input}));
    auto multiple = make<e::EmptyRelationExec>(make<c::LocalRelation>(e::SparkPlan::Attributes{input, other_input}));
    rejects([&] { make<ObjectConsumerProbe>(output, empty, consumer_state); });
    rejects([&] { make<ObjectConsumerProbe>(output, duplicate, consumer_state); });
    rejects([&] { make<ObjectConsumerProbe>(output, multiple, consumer_state); });
    rejects([&] { make<ObjectConsumerProbe>(output, e::SparkPlan::Ptr{}, consumer_state); });
    rejects([&] { plan->with_new_children({empty}); });
    rejects([&] { plan->with_new_children({duplicate}); });
    rejects([&] { plan->with_new_children({}); });
    rejects([&] { plan->with_new_children({child, child}); });
    check(input_state->rows() == 0 && input_state->prepares() == 0 && consumer_state->rows() == 0 && empty->state()->rows() == 0 &&
        bool(cast<c::UnknownPartitioning>(plan->output_partitioning())) && plan->output_ordering().empty(),
        "input shape/type/reference checks do not execute children or add object-consumer partition/order guarantees");
    bool unsupported = false;
    try { plan->execute(); }
    catch (const std::logic_error &error) { unsupported = std::string(error.what()).find("ObjectConsumerProbe execution is not implemented") != std::string::npos; }
    check(unsupported && consumer_state->rows() == 1 && input_state->rows() == 0, "abstract consumer supplies no execution or conversion body");
}
// Definition-only trait probe: the leaf shape and logical-plan storage belong
// to this fixture, not to SupportsV1Write. No Dataset or provider is fabricated.
class V1WriteProbe final : public e::datasources::v2::SupportsV1WriteNode<e::LeafExecNode> {
    using Shape = e::datasources::v2::SupportsV1WriteNode<e::LeafExecNode>;
    struct GCArgs { GCBase base; std::tuple<cppgc::Member<const c::LogicalPlan>> fields; };
    friend struct c::NodeFactory<V1WriteProbe>;
    static GCArgs prepare(e::PlanningOwnerAccess &access, c::LogicalPlan::Ptr plan) {
        if (!plan) throw std::invalid_argument("V1WriteProbe requires its logical plan");
        return {e::LeafExecNode::prepare_base(access), {access.member(plan)}};
    }
public:
    V1WriteProbe(e::PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Shape(access, std::move(args.base)), fields_(std::move(args.fields)) {}
    c::LogicalPlan::Ptr plan() const override { return c::CurrentAccess::get().local(fields_.get<0>()); }
    void attempt_write() const { write_with_v1({}); }
    Attributes output() const override { return {}; }
    std::string node_name() const override { return "V1WriteProbe"; }
    std::string arg_string(int32_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
    void Trace(cppgc::Visitor *visitor) const override { Shape::Trace(visitor); fields_.Trace(visitor); }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children children) const override {
        if (!children.empty()) throw std::invalid_argument("V1WriteProbe is a leaf");
        return make<V1WriteProbe>(plan());
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        if (!expressions.empty()) throw std::invalid_argument("V1WriteProbe has no expression fields");
        return copy_with_children({});
    }
    bool same_parameters(const SparkPlan &other) const override {
        return plan()->fast_equals(*static_cast<const V1WriteProbe &>(other).plan());
    }
    size_t parameter_hash() const override { return plan()->hash_code(); }
    e::PlanningRDD::Ptr do_execute() const override {
        throw std::logic_error("V1WriteProbe execution is not implemented (definition-only fixture)");
    }
private:
    c::PlanningFields<cppgc::Member<const c::LogicalPlan>> fields_;
};
// Compile-time override probe stays abstract; it neither constructs nor defines
// the opaque relation. The source protected method is non-final.
class V1WriteOverrideProbe : public e::datasources::v2::SupportsV1WriteNode<e::LeafExecNode> {
protected:
    void write_with_v1(e::PlanningBorrow<const lemo::sql::sources::InsertableRelation>) const override {}
};
void supports_v1_write_definition() {
    using Role = e::datasources::v2::SupportsV1Write;
    static_assert(std::is_abstract_v<Role> && !std::is_default_constructible_v<Role>);
    static_assert(std::is_base_of_v<Role, V1WriteProbe> && std::is_base_of_v<e::LeafExecNode, V1WriteProbe>);
    static_assert(std::is_convertible_v<const V1WriteProbe *, const e::SparkPlan *>);
    static_assert(std::is_same_v<decltype(std::declval<const Role &>().plan()), c::LogicalPlan::Ptr>);
    auto attribute = make<c::AttributeReference>("input", duckdb::LogicalType::INTEGER);
    auto logical = make<c::LocalRelation>(e::SparkPlan::Attributes{attribute});
    auto probe = make<V1WriteProbe>(logical);
    const auto *role = dynamic_cast<const Role *>(&*probe);
    check(role && role->plan() == logical && probe->children().empty() && probe->expressions().empty(),
        "SupportsV1Write exposes the original logical plan without treating it as a physical child or expression");
    check(probe->metrics().empty() && probe->output_ordering().empty() &&
        bool(cast<c::UnknownPartitioning>(probe->output_partitioning())),
        "SupportsV1Write adds no output, metrics, partitioning, ordering or execution defaults to its actual node family");
    auto copied = cast<V1WriteProbe>(probe->clone());
    check(copied && copied->plan() == logical && copied->fast_equals(*probe) && copied->hash_code() == probe->hash_code(),
        "the concrete fixture retains the managed logical-plan reference through clone");
    bool unsupported = false;
    try { probe->attempt_write(); }
    catch (const std::logic_error &error) {
        unsupported = std::string(error.what()) ==
            "SupportsV1Write.writeWithV1 execution is not implemented (definition-only translation)";
    }
    check(unsupported && role->plan() == logical, "default V1 write explicitly rejects before constructing a Dataset or invoking a provider");
}
class MergeDefinitionSession final : public e::QueryExecutionSession {
    using GCArgs = std::tuple<c::QualifiedNative<c::NativeSQLConfLease>>;
    friend struct c::NodeFactory<MergeDefinitionSession>;
    static GCArgs prepare(e::PlanningOwnerAccess &) { return {c::qualify_native(c::NativeSQLConfLease::create())}; }
public:
    MergeDefinitionSession(e::PlanningOwnerAccess &access, GCArgs &&args) noexcept : QueryExecutionSession(access), fields_(std::move(args)) {}
    std::shared_ptr<const lemo::sql::internal::SQLConf> sql_conf() const override { return fields_.get<0>().get().get(); }
    void case_sensitive(bool value) const { fields_.get<0>().get().get()->set_conf_string("spark.sql.caseSensitive", value ? "true" : "false"); }
    struct Scope final : ActiveScope {
        explicit Scope(std::shared_ptr<lemo::sql::internal::SQLConf> conf) : scope(std::move(conf)) {}
        lemo::sql::internal::SQLConf::ExistingScope scope;
    };
    std::unique_ptr<ActiveScope> activate() const override { return std::make_unique<Scope>(fields_.get<0>().get().get()); }
    e::PlanningBorrow<const c::Analyzer> analyzer() const override { throw std::logic_error("merge definition fixture has no Analyzer"); }
    e::PlanningBorrow<const c::Optimizer> optimizer() const override { throw std::logic_error("merge definition fixture has no Optimizer"); }
    e::PlanningBorrow<const e::SparkPlanner> planner() const override { throw std::logic_error("merge definition fixture has no planner"); }
    LogicalRules plan_normalization_rules() const override { return {}; }
    bool unsupported_operation_check_enabled() const override { return false; }
    void check_for_batch(LogicalPtr) const override {}
    void analysis_error(e::QueryExecution::Ptr, c::PlanningFailure::Ptr) const override { throw std::logic_error("merge definition fixture has no analysis"); }
    void Trace(cppgc::Visitor *visitor) const override { QueryExecutionSession::Trace(visitor); fields_.Trace(visitor); }
private:
    c::PlanningFields<c::QualifiedNative<c::NativeSQLConfLease>> fields_;
};
void merge_rows_definition() {
    using Merge = e::datasources::v2::MergeRowsExec;
    using Instructions = Merge::Instructions;
    using Attributes = e::SparkPlan::Attributes;
    static_assert(std::is_base_of_v<e::UnaryExecNode, Merge>);
    auto conf = lemo::sql::internal::SQLConf::create_native_safe();
    lemo::sql::internal::SQLConf::ExistingScope scope(conf);
    check(!e::QueryExecutionSession::active_session(), "merge definition fixture uses SQLConf fallback without a fabricated Session");
    conf->set_conf_string("spark.sql.caseSensitive", "false");
    auto source = make<c::AttributeReference>("source", duckdb::LogicalType::BOOLEAN);
    auto target = make<c::AttributeReference>("target", duckdb::LogicalType::BOOLEAN);
    auto payload = make<c::AttributeReference>("payload", duckdb::LogicalType::INTEGER);
    auto produced = make<c::AttributeReference>("produced", duckdb::LogicalType::INTEGER);
    auto row_upper = make<c::AttributeReference>("__ROW_ID", duckdb::LogicalType::BIGINT);
    auto row_lower = make<c::AttributeReference>("__row_id", duckdb::LogicalType::BIGINT);
    auto leaf = make<e::EmptyRelationExec>(make<c::LocalRelation>(Attributes{source, target, payload, row_upper, row_lower}));
    auto keep = make<c::MergeRows::Keep>(source, c::Expression::Children{payload, produced});
    auto discard = make<c::MergeRows::Discard>(target);
    auto split = make<c::MergeRows::Split>(source, c::Expression::Children{payload}, c::Expression::Children{produced});
    auto plan = make<Merge>(source, target, Instructions{keep, keep}, Instructions{discard}, Instructions{split},
        true, Attributes{payload, produced, produced}, leaf);
    check(plan->is_source_row_present() == source && plan->is_target_row_present() == target && plan->child() == leaf &&
        plan->check_cardinality() && plan->matched_instructions() == Instructions{keep, keep} &&
        plan->not_matched_instructions() == Instructions{discard} && plan->not_matched_by_source_instructions() == Instructions{split} &&
        plan->output() == Attributes{payload, produced, produced}, "MergeRows retains all eight fields, instruction groups, order and duplicate slots");
    auto expressions = plan->expressions();
    check(expressions.size() == 9 && expressions[0] == source && expressions[1] == target && expressions[2] == keep &&
        expressions[3] == keep && expressions[4] == discard && expressions[5] == split && expressions[6] == payload,
        "source Product expression traversal retains group order before output attributes");
    auto refs = plan->references();
    check(refs == c::AttributeSet(source).added(target).added(payload).added(row_upper) &&
        plan->produced_attributes() == c::AttributeSet(produced),
        "references add the first resolver-matched ROW_ID and subtract produced output from all presence/instruction/output expressions");
    const auto distribution = cast<c::ClusteredDistribution>(plan->required_child_distribution()[0]);
    check(distribution && distribution->clustering() == c::Expression::Children{row_upper},
        "checked MergeRows co-locates all matches of the same resolver-selected target row ID");
    check(plan->metrics().empty() && plan->output_ordering().empty() &&
        bool(cast<c::UnknownPartitioning>(plan->output_partitioning())) &&
        plan->required_child_ordering().size() == 1 && plan->required_child_ordering()[0].empty(),
        "MergeRows claims no output ordering or distribution from the cardinality requirement");
    auto property_plan = cast<Merge>(plan->with_new_children({make<e::CoalesceExec>(1, leaf)}));
    check(bool(cast<c::UnknownPartitioning>(property_plan->output_partitioning())), "SinglePartition child is not promoted into an unsupported MergeRows output guarantee");
    auto copied = cast<Merge>(plan->clone());
    check(copied && copied->fast_equals(*plan) && copied->hash_code() == plan->hash_code(), "clone preserves source identity and ordered group boundaries");
    auto regrouped = make<Merge>(source, target, Instructions{keep}, Instructions{keep, discard}, Instructions{split},
        true, Attributes{payload, produced, produced}, leaf);
    auto toggled = make<Merge>(source, target, Instructions{keep, keep}, Instructions{discard}, Instructions{split},
        false, Attributes{payload, produced, produced}, leaf);
    check(!regrouped->fast_equals(*plan) && !toggled->fast_equals(*plan),
        "equal flat expressions cannot erase source group boundaries or checkCardinality");
    auto changed = cast<Merge>(plan->map_expressions([&](const c::Expression::Ptr &expression) -> c::Expression::Ptr {
        return expression == produced ? c::Expression::Ptr(payload) : expression;
    }));
    check(changed && changed->output() == Attributes{payload, payload, payload} && changed->produced_attributes().empty(),
        "output expression rewrite rebuilds derived attributes rather than retaining a previous cache");
    rejects([&] { plan->map_expressions([&](const c::Expression::Ptr &expression) -> c::Expression::Ptr {
        return expression == keep ? c::Expression::Ptr(source) : expression;
    }); });
    rejects([&] { plan->map_expressions([&](const c::Expression::Ptr &expression) -> c::Expression::Ptr {
        return expression == produced ? c::Expression::Ptr(c::Literal::true_literal()) : expression;
    }); });
    auto no_row = make<e::EmptyRelationExec>(make<c::LocalRelation>(Attributes{source, target, payload}));
    auto missing = cast<Merge>(plan->with_new_children({no_row}));
    check(missing && missing->output() == plan->output(), "missing row ID does not reject construction or output inspection");
    rejects([&] { missing->references(); });
    auto unchecked = make<Merge>(source, target, Instructions{}, Instructions{}, Instructions{}, false, Attributes{payload}, no_row);
    check(unchecked->references() == c::AttributeSet(source).added(target).added(payload), "disabled cardinality does not require ROW_ID");
    auto remapped = cast<Merge>(plan->with_new_children({make<e::EmptyRelationExec>(make<c::LocalRelation>(Attributes{produced, row_lower}))}));
    check(remapped->produced_attributes() == c::AttributeSet(payload) && remapped->references().contains(*row_lower) &&
        !remapped->references().contains(*row_upper), "child copy reconstructs both source transient lazy caches");
    conf->set_conf_string("spark.sql.caseSensitive", "true");
    check(plan->references().contains(*row_upper), "successful lazy references remain cached after SQLConf changes");
    auto cold = cast<Merge>(plan->clone());
    check(cold->references().contains(*row_lower) && !cold->references().contains(*row_upper) && cold->fast_equals(*plan),
        "clone starts with cold references and uses current resolver while SQLConf stays outside source case identity");
    auto upper_only = make<e::EmptyRelationExec>(make<c::LocalRelation>(Attributes{row_upper}));
    auto retry = make<Merge>(source, target, Instructions{}, Instructions{}, Instructions{}, true, Attributes{}, upper_only);
    rejects([&] { retry->references(); });
    conf->set_conf_string("spark.sql.caseSensitive", "false");
    check(retry->references().contains(*row_upper), "failed lazy reference initialization is retried without publishing partial cache");
    for (const auto &name : std::vector<std::string>{"__row_İd", "__row_ıd"}) {
        auto unicode = make<c::AttributeReference>(name, duckdb::LogicalType::BIGINT);
        auto unicode_leaf = make<e::EmptyRelationExec>(make<c::LocalRelation>(Attributes{unicode}));
        auto unicode_plan = make<Merge>(source, target, Instructions{}, Instructions{}, Instructions{}, true, Attributes{}, unicode_leaf);
        check(unicode_plan->references().contains(*unicode), "ROW_ID resolver retains Java dotted/dotless-I equivalence");
        conf->set_conf_string("spark.sql.caseSensitive", "true");
        rejects([&] { unicode_plan->clone()->references(); });
        conf->set_conf_string("spark.sql.caseSensitive", "false");
    }
    auto original_session = make<MergeDefinitionSession>();
    original_session->case_sensitive(false);
    e::PlanningBorrow<const Merge> captured;
    {
        auto active = original_session->activate_query();
        captured = make<Merge>(source, target, Instructions{}, Instructions{}, Instructions{}, true, Attributes{}, leaf);
    }
    auto other_session = make<MergeDefinitionSession>();
    other_session->case_sensitive(true);
    e::PlanningBorrow<const Merge> adopted;
    auto without_session = make<Merge>(source, target, Instructions{}, Instructions{}, Instructions{}, true, Attributes{}, leaf);
    {
        auto active = other_session->activate_query();
        check(captured->references().contains(*row_upper) && captured->make_copy({leaf})->references().contains(*row_upper),
            "public makeCopy activates the original construction Session");
        check(captured->clone()->references().contains(*row_lower),
            "clone bypasses the public makeCopy override and captures current Session");
        auto different_child = make<e::CoalesceExec>(1, leaf);
        check(captured->with_new_children({different_child})->references().contains(*row_lower),
            "case-class child replacement captures current Session");
        adopted = cast<Merge>(without_session->clone());
    }
    check(adopted->references().contains(*row_lower), "copy of a null-Session source captures the current Session as source makeCopy does");
    original_session->case_sensitive(true);
    check(captured->make_copy({leaf})->references().contains(*row_lower), "public makeCopy reads original Session SQLConf live, not as a frozen constructor Boolean");
    auto empty = make<Merge>(c::Literal::true_literal(), c::Literal::true_literal(), Instructions{}, Instructions{}, Instructions{}, false, Attributes{}, no_row);
    check(empty->simple_string() == "MergeRowsExec[]" && empty->references().empty() && empty->produced_attributes().empty(),
        "empty groups and output are valid and source simpleString preserves the explicit Exec suffix");
    rejects([&] { make<Merge>(source, target, Instructions{e::PlanningBorrow<const c::MergeRows::Instruction>{}}, Instructions{}, Instructions{}, false, Attributes{}, no_row); });
    bool unsupported = false;
    try { empty->execute(); }
    catch (const std::logic_error &error) {
        unsupported = std::string(error.what()) == "SparkPlan native RDD backend unavailable";
    }
    check(unsupported, "MergeRows requires its installed native RDD backend before executing the child");
}
// Any is transient at the callback boundary. This fixture stores only traced
// graph captures and a Boolean, never an erased value or an evaluator closure.
class AnyIdentityFunction final : public e::AnyFunction1 {
    using GCArgs = std::tuple<cppgc::Member<const State>, bool>;
    friend struct c::NodeFactory<AnyIdentityFunction>;
    static GCArgs prepare(e::PlanningOwnerAccess &access, State::Ptr state, bool fail = false) { return {access.member(state), fail}; }
public:
    AnyIdentityFunction(e::PlanningOwnerAccess &access, GCArgs &&args) noexcept : AnyFunction1(access), fields_(std::move(args)) {}
    State::Ptr capture() const { return c::CurrentAccess::get().local(fields_.get<0>()); }
    std::any apply(const std::any &value) const override {
        ++capture()->updates();
        if (fields_.get<1>()) throw std::runtime_error("Any function definition fixture failure");
        return value;
    }
    void Trace(cppgc::Visitor *visitor) const override { AnyFunction1::Trace(visitor); fields_.Trace(visitor); }
private:
    c::PlanningFields<cppgc::Member<const State>, bool> fields_;
};
void append_columns_definition() {
    using Append = e::AppendColumnsExec;
    using Serializer = Append::Serializer;
    using Attributes = e::SparkPlan::Attributes;
    static_assert(std::is_base_of_v<e::UnaryExecNode, Append> && !std::is_base_of_v<e::ObjectConsumerExec, Append>);
    static_assert(!std::is_base_of_v<e::ObjectProducerExec, Append> && !std::is_base_of_v<e::SparkPlan, e::AnyFunction1>);
    static_assert(std::is_same_v<decltype(std::declval<const e::AnyFunction1 &>().apply(std::declval<const std::any &>())), std::any>);
    static_assert(!c::PlanningFieldTraits<std::any>::allowed, "erased call values must not become persistent planning fields");
    auto state = make<State>();
    auto function = make<AnyIdentityFunction>(state);
    auto same_capture = make<AnyIdentityFunction>(state);
    auto input = make<c::AttributeReference>("input", duckdb::LogicalType::INTEGER, true);
    auto unused = make<c::AttributeReference>("unused", duckdb::LogicalType::VARCHAR, false);
    auto added = make<c::Alias>(input, "added");
    auto copied_name = make<c::Alias>(input, "copy");
    auto leaf = make<e::EmptyRelationExec>(make<c::LocalRelation>(Attributes{input, unused, input}));
    auto grouped = make<e::CoalesceExec>(1, leaf);
    auto ordered = make<e::SortExec>(c::SortOrder::Ordering{make<c::SortOrder>(unused, c::SortDirection::ascending())}, false, grouped);
    auto plan = make<Append>(function, input, Serializer{added, added, copied_name}, ordered);
    check(plan->func() == function && plan->deserializer() == input && plan->serializer() == Serializer{added, added, copied_name} &&
        plan->child() == ordered && function->capture() == state && function->to_string() == "<function1>",
        "AppendColumns keeps four source fields with the generic function value, not an LP class/schema or typed scalar callable");
    auto output = plan->output();
    check(output.size() == 6 && output[0] == input && output[1] == unused && output[2] == input &&
        output[3]->expr_id() == added->expr_id() && output[4]->expr_id() == added->expr_id() && output[5]->expr_id() == copied_name->expr_id() &&
        output[3]->name() == "added" && output[3]->nullable(), "output appends serializer attributes to child slots with original order, identities and duplicates");
    check(plan->references() == c::AttributeSet(input) && plan->produced_attributes().empty() && plan->metrics().empty(),
        "source default references visit only deserializer/serializers; no all-input or produced-attribute override is invented");
    auto expressions = plan->expressions();
    check(expressions.size() == 4 && expressions[0] == input && expressions[1] == added && expressions[2] == added && expressions[3] == copied_name,
        "Product expression traversal excludes the function value and physical child and preserves serializer order");
    check(bool(cast<c::SinglePartition>(plan->output_partitioning())) && plan->output_ordering().empty() &&
        bool(cast<c::UnspecifiedDistribution>(plan->required_child_distribution()[0])) && plan->required_child_ordering()[0].empty(),
        "AppendColumns delegates partitioning but keeps default empty output ordering and unspecified input requirements");
    auto copied = cast<Append>(plan->clone());
    check(copied && copied->func() == function && copied->fast_equals(*plan) && copied->hash_code() == plan->hash_code() &&
        copied->output()[3]->expr_id() == added->expr_id(), "clone preserves the source function identity, expressions and alias output ids");
    auto another_function = make<Append>(same_capture, input, plan->serializer(), ordered);
    auto another_order = make<Append>(function, input, Serializer{copied_name, added, added}, ordered);
    check(!another_function->fast_equals(*plan) && !another_order->fast_equals(*plan), "function identity and serializer ordering remain structural fields");
    auto empty_leaf = make<e::EmptyRelationExec>(make<c::LocalRelation>(Attributes{}));
    auto changed_child = cast<Append>(plan->with_new_children({empty_leaf}));
    check(changed_child && changed_child->output().size() == 3 && changed_child->func() == function &&
        bool(cast<c::UnknownPartitioning>(changed_child->output_partitioning())), "child replacement rebuilds output/partitioning without a single-object child restriction");
    auto changed = cast<Append>(plan->map_expressions([&](const c::Expression::Ptr &expression) -> c::Expression::Ptr {
        return expression == added ? c::Expression::Ptr(copied_name) : expression;
    }));
    check(changed && changed->serializer() == Serializer{copied_name, copied_name, copied_name} && changed->func() == function &&
        changed->output()[3]->expr_id() == copied_name->expr_id(), "serializer rewrite retains NamedExpression type and rebuilds appended output");
    rejects([&] { plan->map_expressions([&](const c::Expression::Ptr &expression) -> c::Expression::Ptr {
        return expression == added ? c::Expression::Ptr(c::Literal::true_literal()) : expression;
    }); });
    auto empty = make<Append>(function, c::Literal::true_literal(), Serializer{}, empty_leaf);
    check(empty->output().empty() && empty->expressions().size() == 1 && empty->references().empty(),
        "empty serializers and zero-column child are valid definition fields without parser/encoder restrictions");
    auto child_state = make<State>();
    auto probe = make<ObjectProducerProbe>(input, child_state);
    auto mock = make<Append>(function, input, Serializer{added}, probe);
    bool unsupported = false;
    try { mock->execute(); } catch (const std::logic_error &error) {
        unsupported = std::string(error.what()) == "AppendColumnsExec execution is not implemented (definition-only translation)";
    }
    check(unsupported && child_state->rows() == 0 && state->updates() == 0,
        "mock does not execute the child, invoke the callback, project/serialize an object or join rows");
    check(std::any_cast<int32_t>(function->apply(std::any(int32_t(7)))) == 7 &&
        std::any_cast<std::string>(function->apply(std::any(std::string("object")))) == "object" && !function->apply(std::any{}).has_value(),
        "transient Any callback protocol is not narrowed to one native scalar class and does not retain the erased payload");
    auto failing = make<AnyIdentityFunction>(state, true);
    rejects([&] { failing->apply(std::any{}); });
    rejects([&] { make<Append>(e::AnyFunction1::Ptr{}, input, Serializer{}, empty_leaf); });
}
void append_columns_with_object_definition() {
    using Append = e::AppendColumnsWithObjectExec;
    using Serializer = Append::Serializer;
    using Attributes = e::SparkPlan::Attributes;
    static_assert(std::is_base_of_v<e::ObjectConsumerExec, Append> && std::is_base_of_v<e::UnaryExecNode, Append>);
    static_assert(!std::is_base_of_v<e::ObjectProducerExec, Append>);
    auto function_state = make<State>();
    auto function = make<AnyIdentityFunction>(function_state);
    auto another_function = make<AnyIdentityFunction>(function_state);
    auto input = make<c::AttributeReference>("object", duckdb::LogicalType::INTEGER, true);
    auto foreign = make<c::AttributeReference>("other_expression_input", duckdb::LogicalType::VARCHAR, false);
    auto original = make<c::Alias>(input, "decoded");
    auto added = make<c::Alias>(foreign, "added");
    auto child_state = make<State>();
    auto leaf = make<ObjectProducerProbe>(input, child_state);
    auto grouped = make<e::CoalesceExec>(1, leaf);
    auto ordered = make<e::SortExec>(c::SortOrder::Ordering{make<c::SortOrder>(input, c::SortDirection::ascending())}, false, grouped);
    auto plan = make<Append>(function, Serializer{original, original}, Serializer{added}, ordered);
    check(plan->func() == function && plan->input_serializer() == Serializer{original, original} &&
        plan->new_columns_serializer() == Serializer{added} && plan->child() == ordered,
        "AppendColumnsWithObject retains four fields, both serializer sequences and generic function identity");
    const auto output = plan->output();
    check(output.size() == 3 && output[0]->expr_id() == original->expr_id() && output[1]->expr_id() == original->expr_id() &&
        output[2]->expr_id() == added->expr_id() && output[0]->expr_id() != input->expr_id() && output[0]->nullable() &&
        output[2]->data_type() == duckdb::LogicalType::VARCHAR, "output concatenates serializer attributes only with original order, duplicates, ids and types");
    check(plan->input_object_type() == c::AnnotatedType(duckdb::LogicalType::INTEGER) && plan->references() == c::AttributeSet(input) &&
        plan->produced_attributes().empty(), "ObjectConsumer derives input type and references solely from the child's one output, independently of serializer references");
    const auto expressions = plan->expressions();
    check(expressions.size() == 3 && expressions[0] == original && expressions[1] == original && expressions[2] == added,
        "expression fields traverse input serializers followed by new-column serializers, excluding function and child");
    check(bool(cast<c::SinglePartition>(plan->output_partitioning())) && plan->output_ordering().empty() && plan->metrics().empty() &&
        bool(cast<c::UnspecifiedDistribution>(plan->required_child_distribution()[0])) && plan->required_child_ordering()[0].empty(),
        "source partitioning passthrough does not invent ordering, metrics or input requirements");
    auto copied = cast<Append>(plan->clone());
    check(copied && copied->fast_equals(*plan) && copied->hash_code() == plan->hash_code() && copied->func() == function &&
        copied->output()[0]->expr_id() == original->expr_id(), "clone preserves function, groups and alias attribute identities");
    auto regrouped = make<Append>(function, Serializer{original}, Serializer{original, added}, ordered);
    auto other_function = make<Append>(another_function, plan->input_serializer(), plan->new_columns_serializer(), ordered);
    check(!regrouped->fast_equals(*plan) && !other_function->fast_equals(*plan),
        "equal flattened expressions cannot erase serializer group boundaries or function identity");
    auto remapped = cast<Append>(plan->map_expressions([&](const c::Expression::Ptr &expression) -> c::Expression::Ptr {
        return expression == original ? c::Expression::Ptr(added) : expression;
    }));
    check(remapped && remapped->input_serializer() == Serializer{added, added} && remapped->new_columns_serializer() == Serializer{added} &&
        remapped->output()[0]->expr_id() == added->expr_id() && remapped->references() == c::AttributeSet(input),
        "serializer rewrite preserves source groups and named types while ReferenceAllColumns keeps actual child references");
    rejects([&] { plan->map_expressions([&](const c::Expression::Ptr &expression) -> c::Expression::Ptr {
        return expression == original ? c::Expression::Ptr(c::Literal::true_literal()) : expression;
    }); });
    auto new_input = make<c::AttributeReference>("new_object", duckdb::LogicalType::VARCHAR, false);
    auto replacement = make<ObjectProducerProbe>(new_input, child_state);
    auto changed = cast<Append>(plan->with_new_children({replacement}));
    check(changed && changed->input_object_type() == c::AnnotatedType(duckdb::LogicalType::VARCHAR) && changed->references() == c::AttributeSet(new_input) &&
        changed->output()[0]->expr_id() == original->expr_id() && bool(cast<c::UnknownPartitioning>(changed->output_partitioning())),
        "child replacement rechecks one-object shape and rebuilds input type, reference cache and partitioning without replacing serializers");
    auto empty_serializers = make<Append>(function, Serializer{}, Serializer{}, leaf);
    auto only_input = make<Append>(function, Serializer{original}, Serializer{}, leaf);
    auto only_new = make<Append>(function, Serializer{}, Serializer{added}, leaf);
    check(empty_serializers->output().empty() && empty_serializers->expressions().empty() && empty_serializers->references() == c::AttributeSet(input) &&
        only_input->output().size() == 1 && only_new->output()[0]->expr_id() == added->expr_id(),
        "either or both serializer groups may be empty; all-child references survive even with empty expression/output fields");
    auto zero = make<e::EmptyRelationExec>(make<c::LocalRelation>(Attributes{}));
    auto duplicate = make<e::EmptyRelationExec>(make<c::LocalRelation>(Attributes{input, input}));
    auto multiple = make<e::EmptyRelationExec>(make<c::LocalRelation>(Attributes{input, foreign}));
    rejects([&] { make<Append>(function, Serializer{}, Serializer{}, zero); });
    rejects([&] { make<Append>(function, Serializer{}, Serializer{}, duplicate); });
    rejects([&] { make<Append>(function, Serializer{}, Serializer{}, multiple); });
    rejects([&] { plan->with_new_children({zero}); });
    rejects([&] { make<Append>(function, Serializer{e::PlanningBorrow<const c::NamedExpression>{}}, Serializer{}, leaf); });
    rejects([&] { make<Append>(e::AnyFunction1::Ptr{}, Serializer{}, Serializer{}, leaf); });
    auto mock = make<Append>(function, Serializer{original}, Serializer{added}, leaf);
    bool unsupported = false;
    try { mock->execute(); } catch (const std::logic_error &error) {
        unsupported = std::string(error.what()) == "AppendColumnsWithObjectExec execution is not implemented (definition-only translation)";
    }
    check(unsupported && child_state->rows() == 0 && function_state->updates() == 0,
        "mock does not execute the child, unwrap its object, invoke func, serialize either group or combine rows");
}
class IteratorFunctionProbe final : public e::ObjectIteratorFunction1 {
    using GCArgs = std::tuple<cppgc::Member<const State>>;
    friend struct c::NodeFactory<IteratorFunctionProbe>;
    static GCArgs prepare(e::PlanningOwnerAccess &access, State::Ptr capture) { return {access.member(capture)}; }
public:
    IteratorFunctionProbe(e::PlanningOwnerAccess &access, GCArgs &&args) noexcept : ObjectIteratorFunction1(access), fields_(std::move(args)) {}
    State::Ptr capture() const { return c::CurrentAccess::get().local(fields_.get<0>()); }
    IteratorPtr apply(IteratorPtr value) const override { ++capture()->updates(); return value; }
    void Trace(cppgc::Visitor *visitor) const override { ObjectIteratorFunction1::Trace(visitor); fields_.Trace(visitor); }
private:
    c::PlanningFields<cppgc::Member<const State>> fields_;
};
void map_partitions_definition() {
    using Map = e::MapPartitionsExec;
    using Callback = e::ObjectIteratorFunction1;
    using Attributes = e::SparkPlan::Attributes;
    static_assert(std::is_base_of_v<e::ObjectConsumerExec, Map> && std::is_base_of_v<e::ObjectProducerExec, Map>);
    static_assert(std::is_convertible_v<const Map *, const e::SparkPlan *>);
    static_assert(std::is_same_v<decltype(std::declval<const Callback &>().apply(std::declval<Callback::IteratorPtr>())), Callback::IteratorPtr>);
    static_assert(!c::PlanningFieldTraits<Callback::IteratorPtr>::allowed, "opaque execution iterators must not become persistent PP fields");
    auto function_state = make<State>();
    auto function = make<IteratorFunctionProbe>(function_state);
    auto another_function = make<IteratorFunctionProbe>(function_state);
    auto input = make<c::AttributeReference>("input_object", duckdb::LogicalType::INTEGER, true);
    auto output = make<c::AttributeReference>("output_object", duckdb::LogicalType::VARCHAR, false,
        c::Metadata{}, c::ExprId::new_expr_id(), std::vector<std::string>{"scope"});
    auto child_state = make<State>();
    auto leaf = make<ObjectProducerProbe>(input, child_state);
    auto grouped = make<e::CoalesceExec>(1, leaf);
    auto ordered = make<e::SortExec>(c::SortOrder::Ordering{make<c::SortOrder>(input, c::SortDirection::ascending())}, false, grouped);
    auto plan = make<Map>(function, output, ordered);
    check(plan->func() == function && plan->output_obj_attr() == output && plan->child() == ordered &&
        function->capture() == function_state && function->to_string() == "<function1>", "MapPartitions keeps three raw fields and a typed iterator callback value");
    check(plan->output() == Attributes{output} && plan->produced_attributes() == c::AttributeSet(output) &&
        plan->references() == c::AttributeSet(input) && plan->input_object_type() == c::AnnotatedType(duckdb::LogicalType::INTEGER) &&
        plan->output_object_type() == c::AnnotatedType(duckdb::LogicalType::VARCHAR) && !plan->output()[0]->nullable() &&
        plan->output()[0]->qualifier() == std::vector<std::string>{"scope"}, "source producer/consumer roles preserve independent object attributes/types and all-child references");
    check(plan->expressions().size() == 1 && plan->expressions()[0] == output && plan->output_ordering().empty() &&
        bool(cast<c::SinglePartition>(plan->output_partitioning())) && plan->metrics().empty() &&
        bool(cast<c::UnspecifiedDistribution>(plan->required_child_distribution()[0])) && plan->required_child_ordering()[0].empty(),
        "only outputObjAttr is an expression field; source partition passthrough does not add ordering, metrics or input requirements");
    auto copied = cast<Map>(plan->clone());
    check(copied && copied->fast_equals(*plan) && copied->hash_code() == plan->hash_code() && copied->func() == function &&
        copied->output_obj_attr() == output && copied->references() == c::AttributeSet(input), "clone preserves raw identity and source roles");
    auto other_callback = make<Map>(another_function, output, ordered);
    auto other_output = make<Map>(function, input, ordered);
    check(!other_callback->fast_equals(*plan) && !other_output->fast_equals(*plan) &&
        other_output->produced_attributes() == c::AttributeSet(input) && other_output->references() == c::AttributeSet(input),
        "callback/output fields affect identity; ReferenceAllColumns does not subtract even an overlapping produced attribute");
    auto rewritten = cast<Map>(plan->map_expressions([&](const c::Expression::Ptr &) -> c::Expression::Ptr { return input; }));
    check(rewritten && rewritten->output_obj_attr() == input && rewritten->func() == function &&
        rewritten->output_object_type() == rewritten->input_object_type(), "output attribute rewrite rebuilds producer properties without changing the callback");
    rejects([&] { plan->map_expressions([&](const c::Expression::Ptr &) -> c::Expression::Ptr { return make<c::Alias>(input, "not_an_attribute"); }); });
    auto new_input = make<c::AttributeReference>("new_input", duckdb::LogicalType::BOOLEAN, false);
    auto replacement = make<ObjectProducerProbe>(new_input, child_state);
    auto changed = cast<Map>(plan->with_new_children({replacement}));
    check(changed && changed->references() == c::AttributeSet(new_input) && changed->input_object_type() == c::AnnotatedType(duckdb::LogicalType::BOOLEAN) &&
        changed->output_obj_attr() == output && bool(cast<c::UnknownPartitioning>(changed->output_partitioning())),
        "new child revalidates one output slot and reconstructs reference/input-type/partition properties");
    auto zero = make<e::EmptyRelationExec>(make<c::LocalRelation>(Attributes{}));
    auto duplicate = make<e::EmptyRelationExec>(make<c::LocalRelation>(Attributes{input, input}));
    auto multiple = make<e::EmptyRelationExec>(make<c::LocalRelation>(Attributes{input, output}));
    rejects([&] { make<Map>(function, output, zero); });
    rejects([&] { make<Map>(function, output, duplicate); });
    rejects([&] { make<Map>(function, output, multiple); });
    rejects([&] { plan->with_new_children({zero}); });
    rejects([&] { make<Map>(Callback::Ptr{}, output, leaf); });
    rejects([&] { make<Map>(function, c::AttributePtr{}, leaf); });
    auto mock = make<Map>(function, output, leaf);
    bool unsupported = false;
    try { mock->execute(); } catch (const std::logic_error &error) {
        unsupported = std::string(error.what()) == "MapPartitionsExec execution is not implemented (definition-only translation)";
    }
    check(unsupported && child_state->rows() == 0 && function_state->updates() == 0,
        "mock does not execute the child, construct/consume an object iterator, invoke the callback or wrap output rows");
    // Signature-only null handle probe. No iterator implementation or data
    // iteration is supplied or claimed by this fixture.
    check(!function->apply(Callback::IteratorPtr{}) && function_state->updates() == 1, "typed callback accepts/returns its opaque iterator handle without a fake data iterator");
}
class CoGroupFunctionProbe final : public e::CoGroupFunction3 {
    using GCArgs = std::tuple<cppgc::Member<const State>>;
    friend struct c::NodeFactory<CoGroupFunctionProbe>;
    static GCArgs prepare(e::PlanningOwnerAccess &access, State::Ptr state) { return {access.member(state)}; }
public:
    CoGroupFunctionProbe(e::PlanningOwnerAccess &access, GCArgs &&args) noexcept : CoGroupFunction3(access), fields_(std::move(args)) {}
    Result apply(const std::any &, IteratorPtr left, IteratorPtr) const override {
        ++c::CurrentAccess::get().local(fields_.get<0>())->updates();
        return left;
    }
    void Trace(cppgc::Visitor *visitor) const override { CoGroupFunction3::Trace(visitor); fields_.Trace(visitor); }
private:
    c::PlanningFields<cppgc::Member<const State>> fields_;
};
void co_group_definition() {
    using CoGroup = e::CoGroupExec;
    using Callback = e::CoGroupFunction3;
    using Attributes = e::SparkPlan::Attributes;
    using Ordering = c::SortOrder::Ordering;
    static_assert(std::is_base_of_v<e::BinaryExecNode, CoGroup> && std::is_base_of_v<e::ObjectProducerExec, CoGroup>);
    static_assert(!std::is_base_of_v<e::ObjectConsumerExec, CoGroup> && std::is_convertible_v<const CoGroup *, const e::SparkPlan *>);
    static_assert(std::is_base_of_v<e::AnyIterableOnce, e::AnyIterator> && std::is_abstract_v<e::AnyIterableOnce> && std::is_abstract_v<e::AnyIterator>);
    static_assert(std::is_convertible_v<Callback::IteratorPtr, Callback::Result>);
    static_assert(std::is_same_v<decltype(std::declval<const Callback &>().apply(std::declval<const std::any &>(),
        std::declval<Callback::IteratorPtr>(), std::declval<Callback::IteratorPtr>())), Callback::Result>);
    static_assert(!c::PlanningFieldTraits<Callback::Result>::allowed && !c::PlanningFieldTraits<Callback::IteratorPtr>::allowed);
    auto conf = lemo::sql::internal::SQLConf::create_native_safe();
    lemo::sql::internal::SQLConf::ExistingScope scope(conf);
    conf->set_conf_string("spark.sql.requireAllClusterKeysForDistribution", "false");
    auto function_state = make<State>();
    auto function = make<CoGroupFunctionProbe>(function_state);
    auto another_function = make<CoGroupFunctionProbe>(function_state);
    auto lk = make<c::AttributeReference>("left_key", duckdb::LogicalType::INTEGER);
    auto rk = make<c::AttributeReference>("right_key", duckdb::LogicalType::INTEGER);
    auto lv = make<c::AttributeReference>("left_value", duckdb::LogicalType::VARCHAR);
    auto rv = make<c::AttributeReference>("right_value", duckdb::LogicalType::VARCHAR);
    auto unused = make<c::AttributeReference>("unused", duckdb::LogicalType::BOOLEAN);
    auto output = make<c::AttributeReference>("output_object", duckdb::LogicalType::VARCHAR, false);
    auto left = make<e::CoalesceExec>(1, make<e::EmptyRelationExec>(make<c::LocalRelation>(Attributes{lk, lv, unused})));
    auto right = make<e::CoalesceExec>(1, make<e::EmptyRelationExec>(make<c::LocalRelation>(Attributes{rk, rv, unused})));
    auto lo = make<c::SortOrder>(lv, c::SortDirection::descending());
    auto ro = make<c::SortOrder>(rv, c::SortDirection::ascending());
    auto plan = make<CoGroup>(function, lk, lv, rv, Attributes{lk, lk}, Attributes{rk}, Attributes{lv}, Attributes{rv},
        Ordering{lo}, Ordering{ro}, output, left, right);
    check(plan->func() == function && plan->key_deserializer() == lk && plan->left_deserializer() == lv && plan->right_deserializer() == rv &&
        plan->left_group() == Attributes{lk, lk} && plan->right_group() == Attributes{rk} && plan->left_attr() == Attributes{lv} &&
        plan->right_attr() == Attributes{rv} && plan->left_order() == Ordering{lo} && plan->right_order() == Ordering{ro} &&
        plan->output_obj_attr() == output && plan->left() == left && plan->right() == right, "CoGroup retains all thirteen source fields and sequence boundaries");
    check(plan->output() == Attributes{output} && plan->produced_attributes() == c::AttributeSet(output) &&
        plan->references() == c::AttributeSet(lk).added(rk).added(lv).added(rv) && plan->expressions().size() == 11 &&
        !plan->references().contains(*unused), "producer output and default expression references do not invent all-child references");
    check(bool(cast<c::UnknownPartitioning>(plan->output_partitioning())) && plan->output_ordering().empty() && plan->metrics().empty(),
        "CoGroup preserves default unknown output partitioning even with SinglePartition children");
    auto distributions = plan->required_child_distribution();
    auto ld = cast<c::ClusteredDistribution>(distributions[0]), rd = cast<c::ClusteredDistribution>(distributions[1]);
    check(ld && rd && ld->clustering().size() == 2 && rd->clustering().size() == 1 && !ld->require_all_cluster_keys() &&
        !rd->require_all_cluster_keys() && !ld->required_num_partitions() && !rd->required_num_partitions(), "both sides request source ClusteredDistribution with no forced partition count");
    auto orders = plan->required_child_ordering();
    check(orders.size() == 2 && orders[0].size() == 3 && orders[1].size() == 2 && orders[0][0]->child() == lk &&
        orders[0][1]->child() == lk && orders[0][0]->direction().is_ascending() && orders[0][0]->null_ordering().is_nulls_first() &&
        orders[0][2] == lo && orders[1][0]->child() == rk && orders[1][1] == ro, "ordering prefixes preserve repeated keys ASC NULLS FIRST before each side's original order");
    const auto hash = plan->hash_code();
    conf->set_conf_string("spark.sql.requireAllClusterKeysForDistribution", "true");
    check(cast<c::ClusteredDistribution>(plan->required_child_distribution()[0])->require_all_cluster_keys() && plan->hash_code() == hash,
        "source ClusteredDistribution default reads current SQLConf without adding a case field");
    auto copied = cast<CoGroup>(plan->clone());
    check(copied && copied->fast_equals(*plan) && copied->hash_code() == hash && copied->func() == function,
        "clone preserves callback, source fields and output attribute identity");
    auto regrouped = make<CoGroup>(function, lk, lv, rv, Attributes{lk}, Attributes{lk, rk}, Attributes{lv}, Attributes{rv},
        Ordering{lo}, Ordering{ro}, output, left, right);
    auto different_function = make<CoGroup>(another_function, lk, lv, rv, plan->left_group(), plan->right_group(), plan->left_attr(), plan->right_attr(),
        plan->left_order(), plan->right_order(), output, left, right);
    check(!regrouped->fast_equals(*plan) && !different_function->fast_equals(*plan), "flat expression equality does not erase group boundaries or function identity");
    auto swapped = cast<CoGroup>(plan->with_new_children({right, left}));
    check(swapped && swapped->left() == right && swapped->right() == left && swapped->output_obj_attr() == output && !swapped->fast_equals(*plan),
        "binary child replacement keeps its source order independently of deserializer/group fields");
    auto new_output = make<c::AttributeReference>("changed", duckdb::LogicalType::BOOLEAN);
    auto changed = cast<CoGroup>(plan->map_expressions([&](const c::Expression::Ptr &expression) -> c::Expression::Ptr {
        return expression == output ? c::Expression::Ptr(new_output) : expression;
    }));
    check(changed && changed->output() == Attributes{new_output} && changed->func() == function && changed->left_order() == Ordering{lo},
        "typed expression rewrite rebuilds producer fields while preserving all other sequence domains");
    rejects([&] { plan->map_expressions([&](const c::Expression::Ptr &expression) -> c::Expression::Ptr {
        return expression == lk ? c::Expression::Ptr(c::Literal::true_literal()) : expression;
    }); });
    rejects([&] { plan->map_expressions([&](const c::Expression::Ptr &expression) -> c::Expression::Ptr {
        return expression == lo ? c::Expression::Ptr(lv) : expression;
    }); });
    auto child_state = make<State>();
    auto empty_left = make<Probe>("co-left", e::SparkPlan::Children{}, e::SparkPlan::Expressions{}, child_state);
    auto empty_right = make<Probe>("co-right", e::SparkPlan::Children{}, e::SparkPlan::Expressions{}, child_state);
    auto empty = make<CoGroup>(function, lk, lv, rv, Attributes{}, Attributes{}, Attributes{}, Attributes{}, Ordering{}, Ordering{}, output, empty_left, empty_right);
    check(empty->required_child_ordering()[0].empty(), "raw empty grouping/order fields are not rejected in construction");
    rejects([&] { empty->required_child_distribution(); });
    bool unsupported = false;
    try { empty->execute(); } catch (const std::logic_error &error) {
        unsupported = std::string(error.what()) == "CoGroupExec execution is not implemented (definition-only translation)";
    }
    check(unsupported && child_state->rows() == 0 && function_state->updates() == 0,
        "mock does not execute either child, form groups/iterators, invoke the function or flatten result objects");
    check(function->to_string() == "<function3>" && !function->apply(std::any(int32_t(1)), {}, {}) && function_state->updates() == 1,
        "signature-only null handles retain key/left/right/IterableOnce domains without constructing data iterators");
}
class MapGroupsFunctionProbe final : public e::MapGroupsFunction2 {
    using GCArgs = std::tuple<cppgc::Member<const State>>;
    friend struct c::NodeFactory<MapGroupsFunctionProbe>;
    static GCArgs prepare(e::PlanningOwnerAccess &access, State::Ptr state) { return {access.member(state)}; }
public:
    MapGroupsFunctionProbe(e::PlanningOwnerAccess &access, GCArgs &&args) noexcept : MapGroupsFunction2(access), fields_(std::move(args)) {}
    Result apply(const std::any &, IteratorPtr values) const override {
        ++c::CurrentAccess::get().local(fields_.get<0>())->updates();
        return values;
    }
    void Trace(cppgc::Visitor *visitor) const override { MapGroupsFunction2::Trace(visitor); fields_.Trace(visitor); }
private:
    c::PlanningFields<cppgc::Member<const State>> fields_;
};
class StatefulMapGroupsFunctionProbe final : public e::StatefulMapGroupsFunction3 {
    using GCArgs = std::tuple<cppgc::Member<const State>>;
    friend struct c::NodeFactory<StatefulMapGroupsFunctionProbe>;
    static GCArgs prepare(e::PlanningOwnerAccess &access, State::Ptr state) { return {access.member(state)}; }
public:
    StatefulMapGroupsFunctionProbe(e::PlanningOwnerAccess &access, GCArgs &&args) noexcept : StatefulMapGroupsFunction3(access), fields_(std::move(args)) {}
    Result apply(const std::any &, IteratorPtr values, StatePtr) const override {
        ++c::CurrentAccess::get().local(fields_.get<0>())->updates();
        return values;
    }
    void Trace(cppgc::Visitor *visitor) const override { StatefulMapGroupsFunction3::Trace(visitor); fields_.Trace(visitor); }
private:
    c::PlanningFields<cppgc::Member<const State>> fields_;
};
void map_groups_definition() {
    using Map = e::MapGroupsExec;
    using Attributes = e::SparkPlan::Attributes;
    using Ordering = c::SortOrder::Ordering;
    using Timeout = lemo::sql::streaming::GroupStateTimeout;
    static_assert(std::is_base_of_v<e::UnaryExecNode, Map> && std::is_base_of_v<e::ObjectProducerExec, Map>);
    static_assert(!std::is_base_of_v<e::ObjectConsumerExec, Map> && std::is_convertible_v<const Map *, const e::SparkPlan *>);
    static_assert(std::is_same_v<decltype(std::declval<const e::MapGroupsFunction2 &>().apply(std::declval<const std::any &>(),
        std::declval<e::MapGroupsFunction2::IteratorPtr>())), e::MapGroupsFunction2::Result>);
    static_assert(std::is_same_v<e::StatefulMapGroupsFunction3::StatePtr, std::shared_ptr<c::LogicalGroupState<std::any>>>);
    static_assert(!c::PlanningFieldTraits<e::StatefulMapGroupsFunction3::StatePtr>::allowed);
    auto conf = lemo::sql::internal::SQLConf::create_native_safe();
    lemo::sql::internal::SQLConf::ExistingScope scope(conf);
    conf->set_conf_string("spark.sql.requireAllClusterKeysForDistribution", "false");
    auto state = make<State>(); auto function = make<MapGroupsFunctionProbe>(state);
    auto key = make<c::AttributeReference>("group", duckdb::LogicalType::INTEGER);
    auto value = make<c::AttributeReference>("value", duckdb::LogicalType::VARCHAR);
    auto unused = make<c::AttributeReference>("unused", duckdb::LogicalType::BOOLEAN);
    auto output = make<c::AttributeReference>("object", duckdb::LogicalType::BIGINT, false);
    auto sort = make<c::SortOrder>(value, c::SortDirection::descending());
    auto child = make<e::SortExec>(Ordering{sort}, false, make<e::CoalesceExec>(1,
        make<e::EmptyRelationExec>(make<c::LocalRelation>(Attributes{key, value, unused}))));
    auto plan = make<Map>(function, key, value, Attributes{key, key}, Attributes{value}, Ordering{sort, sort}, output, child);
    check(plan->func() == function && plan->key_deserializer() == key && plan->value_deserializer() == value &&
        plan->grouping_attributes() == Attributes{key, key} && plan->data_attributes() == Attributes{value} &&
        plan->data_order() == Ordering{sort, sort} && plan->output_obj_attr() == output && plan->child() == child,
        "MapGroups retains eight fields without collapsing repeated attributes/order or deserializers");
    check(plan->output() == Attributes{output} && plan->produced_attributes() == c::AttributeSet(output) &&
        plan->references() == c::AttributeSet(key).added(value) && !plan->references().contains(*unused) &&
        plan->expressions().size() == 8 && bool(cast<c::SinglePartition>(plan->output_partitioning())) &&
        plan->output_ordering().empty() && plan->metrics().empty(), "MapGroups uses raw field references, producer output and child partitioning, but default empty ordering/metrics");
    auto distribution = cast<c::ClusteredDistribution>(plan->required_child_distribution()[0]);
    auto order = plan->required_child_ordering()[0];
    check(distribution && distribution->clustering().size() == 2 && !distribution->require_all_cluster_keys() &&
        !distribution->required_num_partitions() && order.size() == 4 && order[0]->child() == key && order[1]->child() == key &&
        order[0]->direction().is_ascending() && order[0]->null_ordering().is_nulls_first() && order[2] == sort && order[3] == sort,
        "group keys ASC NULLS FIRST prefix the exact data order; distribution is Clustered without fixed partition count");
    const auto hash = plan->hash_code();
    conf->set_conf_string("spark.sql.requireAllClusterKeysForDistribution", "true");
    check(cast<c::ClusteredDistribution>(plan->required_child_distribution()[0])->require_all_cluster_keys() && plan->hash_code() == hash,
        "distribution reads SQLConf on access without creating a new case field");
    auto copied = cast<Map>(plan->clone());
    check(copied && copied->fast_equals(*plan) && copied->hash_code() == hash && copied->func() == function, "clone retains function identity and all raw fields");
    auto regrouped = make<Map>(function, key, value, Attributes{key}, Attributes{key, value}, plan->data_order(), output, child);
    auto changed_function = make<Map>(make<MapGroupsFunctionProbe>(state), key, value, plan->grouping_attributes(), plan->data_attributes(), plan->data_order(), output, child);
    check(!regrouped->fast_equals(*plan) && !changed_function->fast_equals(*plan), "flat expressions do not erase grouping/data boundaries or function identity");
    auto replacement = make<Probe>("map-replacement");
    auto replaced = cast<Map>(plan->with_new_children({replacement}));
    check(replaced && replaced->child() == replacement && replaced->func() == function && bool(cast<c::UnknownPartitioning>(replaced->output_partitioning())), "child copy updates partitioning without changing object fields");
    auto changed = cast<Map>(plan->map_expressions([&](const c::Expression::Ptr &expression) -> c::Expression::Ptr {
        return expression == output ? c::Expression::Ptr(unused) : expression;
    }));
    check(changed && changed->output() == Attributes{unused} && changed->data_order() == plan->data_order(), "typed output rewrite rebuilds only the requested field");
    rejects([&] { plan->map_expressions([&](const c::Expression::Ptr &expression) -> c::Expression::Ptr { return expression == key ? c::Expression::Ptr(c::Literal::true_literal()) : expression; }); });
    rejects([&] { plan->map_expressions([&](const c::Expression::Ptr &expression) -> c::Expression::Ptr { return expression == sort ? c::Expression::Ptr(value) : expression; }); });
    auto empty = make<Map>(function, key, value, Attributes{}, Attributes{}, Ordering{}, output, replacement);
    check(empty->required_child_ordering()[0].empty(), "empty grouping is retained at construction");
    rejects([&] { empty->required_child_distribution(); });
    bool unsupported = false;
    try { empty->execute(); } catch (const std::logic_error &error) { unsupported = std::string(error.what()) == "MapGroupsExec execution is not implemented (definition-only translation)"; }
    check(unsupported && state->updates() == 0 && replacement->state()->rows() == 0, "execution mock does not execute child or group/callback computation");
    auto no_timeout = Timeout::no_timeout(); auto processing = Timeout::processing_time_timeout(); auto event = Timeout::event_time_timeout();
    check(no_timeout == Timeout::no_timeout() && processing == Timeout::processing_time_timeout() && event == Timeout::event_time_timeout() &&
        no_timeout != processing && processing != event && bool(cast<c::NoTimeout>(no_timeout)) && bool(cast<c::ProcessingTimeTimeout>(processing)) &&
        bool(cast<c::EventTimeTimeout>(event)), "three source timeout case-object identities remain separate and owner-local");
    auto stateful = make<StatefulMapGroupsFunctionProbe>(state);
    // Source checks metadata presence, not the type/value of that metadata entry.
    auto marked = key->with_metadata(c::MetadataBuilder().put("spark.watermarkDelayMs", false).build());
    auto marked_child = make<e::EmptyRelationExec>(make<c::LocalRelation>(Attributes{unused, marked}));
    auto batch = Map::apply(stateful, key, value, Attributes{key}, Attributes{value}, Ordering{}, output, event, marked_child);
    auto adapted = cast<e::BatchMapGroupsFunction2>(batch->func());
    check(adapted && adapted->func() == stateful && adapted->timeout_conf() == event && adapted->watermark_present(), "batch companion captures function, timeout and eager metadata-presence snapshot");
    auto batch_replaced = cast<Map>(batch->with_new_children({replacement}));
    check(batch_replaced->func() == batch->func() && cast<e::BatchMapGroupsFunction2>(batch_replaced->func())->watermark_present(), "case-class copy retains closure snapshot even when replacement child has no watermark");
    auto unmarked = Map::apply(stateful, key, value, Attributes{key}, Attributes{value}, Ordering{}, output, {}, replacement);
    check(!cast<e::BatchMapGroupsFunction2>(unmarked->func())->watermark_present() && !cast<e::BatchMapGroupsFunction2>(unmarked->func())->timeout_conf(), "companion keeps nullable timeout and false presence without executing state validation");
    bool state_mock = false;
    try { adapted->apply(std::any(int32_t(1)), {}); } catch (const std::logic_error &error) { state_mock = std::string(error.what()) == "MapGroupsExec batch GroupState creation is not implemented (definition-only translation)"; }
    check(state_mock && state->updates() == 0 && function->to_string() == "<function2>" && stateful->to_string() == "<function3>", "state mock fails at callback invocation before calling user function or inventing state/clock data");
}
// Definition fixture only: no generated code, fake RDD or codegen context.
class CodegenDefinitionProbe final : public e::CodegenSupportNode<e::SparkPlan> {
    using Shape = e::CodegenSupportNode<e::SparkPlan>;
    using StoredChildren = c::FieldCodec<Children>::Stored;
    using StoredOutput = c::FieldCodec<Attributes>::Stored;
    using Fields = c::PlanningFields<StoredChildren, StoredOutput, std::optional<bool>, std::optional<std::vector<std::string>>, int, int>;
    struct GCArgs { PreparedOrigin origin; Fields fields; };
    friend struct c::NodeFactory<CodegenDefinitionProbe>;
    static GCArgs prepare(e::PlanningOwnerAccess &access, Children children = {}, Attributes output = {},
            std::optional<bool> stop = {}, std::optional<std::vector<std::string>> checks = {}) {
        return {capture_origin(), Fields(std::make_tuple(c::FieldCodec<Children>::store(access, children),
            c::FieldCodec<Attributes>::store(access, output), stop, std::move(checks), 0, 0))};
    }
public:
    CodegenDefinitionProbe(e::PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Shape(access, std::move(args.origin)), fields_(std::move(args.fields)) {}
    c::PlanningChildrenView<const e::SparkPlan> children() const override { return member_view(fields_.get<0>()); }
    Attributes output() const override { auto access = c::CurrentAccess::get(); return c::FieldRead<StoredOutput>::read(access, fields_.get<1>()); }
    std::string node_name() const override { return "CodegenDefinitionProbe"; }
    std::string arg_string(int32_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
    e::CodegenSupport::InputRDDs input_rdds() const override { ++fields_.get<5>(); return {}; }
    bool need_stop_check() const override { return fields_.get<2>() ? *fields_.get<2>() : CodegenSupport::need_stop_check(); }
    std::vector<std::string> limit_not_reached_checks() const override {
        ++fields_.get<4>();
        return fields_.get<3>() ? *fields_.get<3>() : CodegenSupport::limit_not_reached_checks();
    }
    int check_reads() const { return fields_.get<4>(); }
    int input_rdd_reads() const { return fields_.get<5>(); }
    void attach(e::CodegenSupport::Ptr value) const { set_parent(value); }
    e::CodegenSupport::Ptr attached() const { return parent(); }
    bool may_check_limit() const { return can_check_limit_not_reached(); }
    using CodegenSupport::evaluate_variables;
    using CodegenSupport::evaluate_required_variables;
    using CodegenSupport::evaluate_nondeterministic_variables;
    void Trace(cppgc::Visitor *visitor) const override { Shape::Trace(visitor); fields_.Trace(visitor); }
protected:
    Expressions expression_arguments() const override { return c::collect_expression_arguments(output()); }
    Ptr copy_with_children(Children children) const override {
        return make<CodegenDefinitionProbe>(std::move(children), output(), fields_.get<2>(), fields_.get<3>());
    }
    Ptr copy_with_expressions(Expressions replacement) const override {
        c::ExpressionFieldRewriter rewrite(replacement); auto attributes = rewrite.rewrite(output()); rewrite.require_consumed();
        return make<CodegenDefinitionProbe>(Children(children().begin(), children().end()), std::move(attributes), fields_.get<2>(), fields_.get<3>());
    }
    bool same_parameters(const e::SparkPlan &other) const override {
        const auto &probe = static_cast<const CodegenDefinitionProbe &>(other);
        const auto ours = output(), theirs = probe.output();
        if (fields_.get<2>() != probe.fields_.get<2>() || fields_.get<3>() != probe.fields_.get<3>() || ours.size() != theirs.size()) return false;
        for (size_t i = 0; i < ours.size(); ++i) if (!ours[i]->fast_equals(*theirs[i])) return false;
        return true;
    }
    size_t parameter_hash() const override { return output().size(); }
    std::string do_produce(Context &) const override { throw std::logic_error("definition fixture does not generate code"); }
    e::PlanningRDD::Ptr do_execute() const override { throw std::logic_error("definition fixture does not execute"); }
private:
    mutable Fields fields_;
};
void codegen_support_definition() {
    using Role = e::CodegenSupport;
    using Fixture = CodegenDefinitionProbe;
    class TestingHost final : public lemo::sql::internal::SQLConfRuntime {
    public:
        bool is_scheduler_event_loop_thread() const override { return false; }
        bool is_testing() const override { return true; }
    };
    lemo::sql::internal::SQLConf::set_runtime(std::make_shared<TestingHost>());
    static_assert(std::is_abstract_v<Role> && !std::is_default_constructible_v<Role> && !std::is_copy_constructible_v<Role>);
    static_assert(std::is_base_of_v<cppgc::GarbageCollectedMixin, Role> && !std::is_base_of_v<e::PlanningHeapObject, Role>);
    static_assert(std::is_convertible_v<const Fixture *, const e::SparkPlan *> && std::is_convertible_v<const Fixture *, const e::PlanningHeapObject *>);
    static_assert(std::is_same_v<decltype(std::declval<const Role &>().produce(std::declval<Role::Context &>(), Role::Ptr{})), std::string>);
    static_assert(std::is_same_v<decltype(std::declval<const Role &>().consume(std::declval<Role::Context &>(), Role::ExprCodes{})), std::string>);
    static_assert(std::is_same_v<decltype(std::declval<const Fixture &>().evaluate_variables(Role::ExprCodes{})), std::string>);
    static_assert(std::is_same_v<decltype(std::declval<const Role &>().input_rdds()), Role::InputRDDs>);
    Role::ExprCodes absent;
    Role::ExprCodes empty = std::vector<Role::ExprCode>{};
    check(!absent && empty && empty->empty(), "null ExprCode Seq remains distinct from empty Seq without constructing an ExprCode or context");
    auto input = make<c::AttributeReference>("codegen input", duckdb::LogicalType::INTEGER);
    auto leaf = make<Fixture>(e::SparkPlan::Children{}, e::SparkPlan::Attributes{input});
    auto access = e::CurrentAccess::get(); auto leaf_role = access.cast<const Role>(leaf);
    check(leaf_role && !leaf->attached() && leaf_role->support_codegen() && !leaf_role->need_copy_result() && leaf->may_check_limit() &&
        leaf_role->used_inputs() == leaf->references() && leaf_role->used_inputs() == c::AttributeSet(input),
        "source role defaults to true codegen, null parent, no leaf copy and actual references/leaf limit predicate");
    leaf->attach(leaf_role); check(leaf->attached() == leaf_role, "source first operator may use itself as parent without a second owner"); leaf->attach({});
    auto unary = make<Fixture>(e::SparkPlan::Children{leaf});
    check(!unary->need_copy_result() && !unary->may_check_limit(), "unary copy default delegates to actual CodegenSupport child; limit eligibility remains leaf only");
    auto plain = make<Probe>("non-codegen child");
    rejects([&] { make<Fixture>(e::SparkPlan::Children{plain})->need_copy_result(); });
    rejects([&] { make<Fixture>(e::SparkPlan::Children{leaf, leaf})->need_copy_result(); });
    rejects([&] { leaf_role->need_stop_check(); });
    rejects([&] { leaf_role->limit_not_reached_checks(); });
    const std::vector<std::string> checks{"left_limit", "", "left_limit"};
    auto root = make<Fixture>(e::SparkPlan::Children{}, e::SparkPlan::Attributes{}, true, std::optional<std::vector<std::string>>(checks));
    auto root_role = access.cast<const Role>(root); leaf->attach(root_role);
    {
        unary->attach(root_role); const auto before = root->check_reads();
        bool rejected = false;
        try { unary->limit_not_reached_cond(); } catch (const std::logic_error &error) {
            rejected = std::string(error.what()) == "INTERNAL_ERROR: Only leaf nodes and blocking nodes need to call 'limitNotReachedCond' in its data producing loop.";
        }
        check(rejected && root->check_reads() == before, "testing mode rejects non-leaf eligibility before reading parent checks");
    }
    const auto reads = root->check_reads();
    check(leaf_role->need_stop_check() && leaf_role->should_stop_check_code() == "if (shouldStop()) return;" &&
        leaf_role->limit_not_reached_cond() == "left_limit &&  && left_limit &&" && root->check_reads() == reads + 2,
        "parent defaults preserve exact stop string, ordered/duplicate/empty limit checks and source two reads for nonempty checks");
    auto no_stop = make<Fixture>(e::SparkPlan::Children{}, e::SparkPlan::Attributes{}, false, std::optional<std::vector<std::string>>(std::vector<std::string>{}));
    leaf->attach(access.cast<const Role>(no_stop)); const auto empty_reads = no_stop->check_reads();
    check(leaf_role->should_stop_check_code() == "// shouldStop check is eliminated" && leaf_role->limit_not_reached_cond().empty() &&
        no_stop->check_reads() == empty_reads + 1, "false stop and empty-check defaults preserve source exact values and one read");
    auto copy = cast<Fixture>(leaf->clone());
    check(copy && !copy->attached() && copy->fast_equals(*leaf) && copy->hash_code() == leaf->hash_code(),
        "parent is mutable non-case state: fresh copies reset null, and parent does not change structural equality/hash");
    leaf->attach({}); check(!leaf->attached(), "protected mutable parent can reset to null without changing the plan");
}

class BlockingDefinitionProbe final : public e::BlockingOperatorWithCodegenNode<e::UnaryExecNode> {
    using Shape = e::BlockingOperatorWithCodegenNode<e::UnaryExecNode>;
    using GCArgs = GCBase;
    friend struct c::NodeFactory<BlockingDefinitionProbe>;
    static GCArgs prepare(e::PlanningOwnerAccess &access, Ptr child) { return e::UnaryExecNode::prepare_base(access, child); }
public:
    BlockingDefinitionProbe(e::PlanningOwnerAccess &access, GCArgs &&args) noexcept : Shape(access, std::move(args)) {}
    Attributes output() const override { return child()->output(); }
    std::string node_name() const override { return "BlockingDefinitionProbe"; }
    std::string arg_string(int32_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
    InputRDDs input_rdds() const override { return {}; }
    bool may_check_limit() const { return can_check_limit_not_reached(); }
    e::CodegenSupport::Ptr parent_role() const { return parent(); }
    void attach_parent(e::CodegenSupport::Ptr value) const { set_parent(value); }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children children) const override {
        if (children.size() != 1) throw std::invalid_argument("blocking fixture requires one child");
        return make<BlockingDefinitionProbe>(children[0]);
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        if (!expressions.empty()) throw std::invalid_argument("blocking fixture has no expression fields");
        return copy_with_children({child()});
    }
    bool same_parameters(const e::SparkPlan &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
    std::string do_produce(Context &) const override { throw std::logic_error("blocking definition fixture does not generate code"); }
    e::PlanningRDD::Ptr do_execute() const override { throw std::logic_error("blocking definition fixture does not execute"); }
};
void blocking_codegen_definition() {
    using Role = e::BlockingOperatorWithCodegen;
    using Fixture = BlockingDefinitionProbe;
    static_assert(std::is_base_of_v<e::CodegenSupport, Role> && std::is_abstract_v<Role> && !std::is_default_constructible_v<Role>);
    static_assert(std::is_convertible_v<const Fixture *, const e::SparkPlan *> && std::is_convertible_v<const Fixture *, const e::PlanningHeapObject *>);
    auto plain = make<Probe>("non-codegen blocking child");
    auto blocking = make<Fixture>(plain); auto access = e::CurrentAccess::get();
    auto role = access.cast<const Role>(blocking); auto codegen = access.cast<const e::CodegenSupport>(blocking);
    check(role && codegen && access.same_identity(role, codegen) && access.same_identity(role, blocking) && !blocking->parent_role(),
        "actual source blocking trait extends CodegenSupport with one root/parent chain and null initial parent");
    check(!role->need_copy_result() && !role->need_stop_check() && role->limit_not_reached_checks().empty() && blocking->may_check_limit() &&
        role->should_stop_check_code() == "// shouldStop check is eliminated",
        "four blocking defaults do not read a missing parent, cast/inspect non-codegen child or allocate a buffer");
    auto upstream = make<CodegenDefinitionProbe>();
    blocking = cast<Fixture>(blocking->with_new_children({upstream}));
    role = access.cast<const Role>(blocking); codegen = access.cast<const e::CodegenSupport>(blocking);
    const std::vector<std::string> checks{"downstream_limit", "downstream_limit"};
    auto downstream = make<CodegenDefinitionProbe>(e::SparkPlan::Children{}, e::SparkPlan::Attributes{}, true,
        std::optional<std::vector<std::string>>(checks));
    blocking->attach_parent(access.cast<const e::CodegenSupport>(downstream));
    const auto before = downstream->check_reads();
    check(role->limit_not_reached_checks().empty() && downstream->check_reads() == before,
        "blocking operator hides downstream limits from its upstream operators without consulting the parent");
    check(role->limit_not_reached_cond() == "downstream_limit && downstream_limit &&" && downstream->check_reads() == before + 2,
        "blocking node's own output loop remains eligible and reads actual downstream checks; it does not use its own Nil override");
    upstream->attach(codegen);
    check(!upstream->need_stop_check() && upstream->limit_not_reached_cond().empty() && downstream->check_reads() == before + 2,
        "upstream producer sees false stop/Nil limits and consumes all input before blocking output, without parent-limit leakage");
    auto requiring_copy = make<e::SampleExec>(0.0, 1.0, true, int64_t(3), upstream);
    check(requiring_copy->need_copy_result() && !make<Fixture>(requiring_copy)->need_copy_result(),
        "blocking copy override remains false even when actual child CodegenSupport requires copying");
    auto copied = cast<Fixture>(blocking->clone());
    check(copied && !copied->parent_role() && copied->fast_equals(*blocking) && copied->hash_code() == blocking->hash_code(),
        "copy retains original concrete family/child while inherited non-case parent state resets null");
}

// Nominal default-interface fixture only. A null return below tests the
// source List construction shape; it is not a fake or executable RDD.
class InputRDDDefinitionProbe final : public e::InputRDDCodegenNode<e::LeafExecNode> {
    using Shape = e::InputRDDCodegenNode<e::LeafExecNode>;
    using Fields = c::PlanningFields<bool, bool, int, int>;
    struct GCArgs { GCBase base; Fields fields; };
    friend struct c::NodeFactory<InputRDDDefinitionProbe>;
    static GCArgs prepare(e::PlanningOwnerAccess &access, bool projection, bool fail_input = false) {
        return {e::LeafExecNode::prepare_base(access), Fields(std::make_tuple(projection, fail_input, 0, 0))};
    }
public:
    InputRDDDefinitionProbe(e::PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Shape(access, std::move(args.base)), fields_(std::move(args.fields)) {}
    Attributes output() const override { return {}; }
    std::string node_name() const override { return "InputRDDDefinitionProbe"; }
    std::string arg_string(int32_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
    e::PlanningRDD::Ptr input_rdd() const override {
        ++fields_.get<2>();
        if (fields_.get<1>()) throw std::logic_error("fixture inputRDD failure");
        return {};
    }
    int input_reads() const { return fields_.get<2>(); }
    int projection_reads() const { return fields_.get<3>(); }
    bool projection_value() const { return create_unsafe_projection(); }
    e::CodegenSupport::Ptr parent_role() const { return parent(); }
    void attach_parent(e::CodegenSupport::Ptr value) const { set_parent(value); }
    void Trace(cppgc::Visitor *visitor) const override { Shape::Trace(visitor); fields_.Trace(visitor); }
protected:
    bool create_unsafe_projection() const override { ++fields_.get<3>(); return fields_.get<0>(); }
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children children) const override {
        if (!children.empty()) throw std::invalid_argument("inputRDD fixture is a leaf");
        return make<InputRDDDefinitionProbe>(fields_.get<0>(), fields_.get<1>());
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        if (!expressions.empty()) throw std::invalid_argument("inputRDD fixture has no expressions");
        return copy_with_children({});
    }
    bool same_parameters(const e::SparkPlan &other) const override {
        const auto &probe = static_cast<const InputRDDDefinitionProbe &>(other);
        return fields_.get<0>() == probe.fields_.get<0>() && fields_.get<1>() == probe.fields_.get<1>();
    }
    size_t parameter_hash() const override { return (fields_.get<0>() ? 1U : 0U) + (fields_.get<1>() ? 2U : 0U); }
    e::PlanningRDD::Ptr do_execute() const override { throw std::logic_error("inputRDD definition fixture does not execute"); }
private:
    mutable Fields fields_;
};
class InputRDDSignatureAccess : public e::InputRDDCodegen {
public:
    using InputRDDCodegen::create_unsafe_projection;
};
void input_rdd_codegen_definition() {
    using Role = e::InputRDDCodegen;
    using Fixture = InputRDDDefinitionProbe;
    static_assert(std::is_base_of_v<e::CodegenSupport, Role> && std::is_abstract_v<Role> && !std::is_default_constructible_v<Role>);
    static_assert(std::is_convertible_v<const Role *, const e::CodegenSupport *> && !std::is_base_of_v<e::PlanningHeapObject, Role>);
    static_assert(std::is_convertible_v<const Fixture *, const e::SparkPlan *> && std::is_convertible_v<const Fixture *, const e::PlanningHeapObject *>);
    static_assert(std::is_same_v<decltype(std::declval<const Role &>().input_rdd()), e::PlanningRDD::Ptr>);
    static_assert(std::is_same_v<decltype(std::declval<const Role &>().do_produce(std::declval<Role::Context &>())), std::string>);
    static_assert(std::is_same_v<decltype(std::declval<const InputRDDSignatureAccess &>().create_unsafe_projection()), bool>);
    auto access = e::CurrentAccess::get();
    for (bool projection : {false, true}) {
        auto probe = make<Fixture>(projection);
        auto role = access.cast<const Role>(probe); auto codegen = access.cast<const e::CodegenSupport>(probe);
        check(role && codegen && access.same_identity(role, codegen) && access.same_identity(role, probe) && !probe->parent_role() && probe->support_codegen(),
            "actual InputRDDCodegen extends CodegenSupport with one role chain/root and inherited null parent/default codegen support");
        const auto first = role->input_rdds(), second = role->input_rdds();
        check(first.size() == 1 && second.size() == 1 && !first[0] && !second[0] && probe->input_reads() == 2 && probe->projection_reads() == 0,
            "source inputRDD :: Nil reads the getter once per call and retains a nullable reference slot without evaluating projection or caching");
        check(probe->projection_value() == projection && probe->projection_value() == projection,
            "protected abstract val has no trait default; each concrete fixture retains its immutable true/false value");
        probe->attach_parent(codegen);
        auto copy = cast<Fixture>(probe->clone());
        check(copy && !copy->parent_role() && copy->input_reads() == 0 && copy->projection_value() == projection && copy->fast_equals(*probe),
            "copy keeps source implementation's immutable val while inherited mutable parent starts null and remains outside key");
        auto failing = make<Fixture>(projection, true);
        bool propagated = false;
        try { failing->input_rdds(); } catch (const std::logic_error &error) { propagated = std::string(error.what()) == "fixture inputRDD failure"; }
        check(propagated && failing->input_reads() == 1 && failing->projection_reads() == 0,
            "default inputRDDs propagates getter failure without dropping input, producing Nil or evaluating projection");
    }
}

// Actual metadata + failure-only execution observer. No RDD or Broadcast
// result is fabricated, and no callback/native pointer is persisted in a plan.
class AdapterChildProbe final : public e::LeafExecNode {
    using Metadata = std::tuple<Attributes, c::PartitioningPtr, c::SortOrder::Ordering,
        std::optional<std::vector<std::string>>, bool, State::Ptr>;
    using Stored = c::FieldCodec<Metadata>::Stored;
    using Render = std::tuple<int32_t, int32_t, int32_t, bool, bool, bool, std::string>;
    using Fields = c::PlanningFields<Stored, int, Render>;
    struct GCArgs { GCBase base; Fields fields; };
    friend struct c::NodeFactory<AdapterChildProbe>;
    static GCArgs prepare(e::PlanningOwnerAccess &access, Attributes output, c::PartitioningPtr partitioning,
            c::SortOrder::Ordering ordering, std::optional<std::vector<std::string>> vectors, bool columnar) {
        auto state = make<State>();
        return {e::LeafExecNode::prepare_base(access), Fields(std::make_tuple(
            c::FieldCodec<Metadata>::store(access, Metadata(std::move(output), partitioning, std::move(ordering),
                std::move(vectors), columnar, state)), 0, Render{}))};
    }
    Metadata metadata() const { auto access = c::CurrentAccess::get(); return c::FieldRead<Stored>::read(access, fields_.get<0>()); }
public:
    AdapterChildProbe(e::PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : LeafExecNode(access, std::move(args.base)), fields_(std::move(args.fields)) {}
    Attributes output() const override { ++fields_.get<1>(); return std::get<0>(metadata()); }
    c::PartitioningPtr output_partitioning() const override { ++fields_.get<1>(); return std::get<1>(metadata()); }
    c::SortOrder::Ordering output_ordering() const override { ++fields_.get<1>(); return std::get<2>(metadata()); }
    std::optional<std::vector<std::string>> vector_types() const override { ++fields_.get<1>(); return std::get<3>(metadata()); }
    bool supports_columnar() const override { ++fields_.get<1>(); return std::get<4>(metadata()); }
    bool supports_row_based() const override { return true; } // Deliberately supports both modes.
    int metadata_reads() const { return fields_.get<1>(); }
    State::Ptr state() const { return std::get<5>(metadata()); }
    Render last_render() const { return fields_.get<2>(); }
    e::metric::SQLMetricMap metrics() const override {
        return {{"child-only", e::metric::SQLMetric::create_native("sum")}};
    }
    std::string node_name() const override { return "AdapterChild"; }
    std::string arg_string(int32_t fields) const override { return std::to_string(fields); }
    std::string verbose_string(int32_t fields) const override { return "child verbose " + std::to_string(fields); }
    std::string verbose_string_with_suffix(int32_t fields) const override { return "child suffix " + std::to_string(fields); }
    std::string simple_string_with_node_id() const override { return "child (id)"; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
    using LeafExecNode::generate_tree_string;
    void generate_tree_string(int32_t depth, LastChildren last, TreeStringAppend append,
            bool verbose, std::string prefix, bool suffix, int32_t fields, bool print_id, int32_t indent = 0) const override {
        fields_.get<2>() = Render(depth, fields, indent, verbose, suffix, print_id, prefix);
        LeafExecNode::generate_tree_string(depth, std::move(last), std::move(append), verbose,
            std::move(prefix), suffix, fields, print_id, indent);
    }
    void cleanup_resources() const override { ++state()->cleanups(); LeafExecNode::cleanup_resources(); }
    void Trace(cppgc::Visitor *visitor) const override { LeafExecNode::Trace(visitor); fields_.Trace(visitor); }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children children) const override {
        if (!children.empty()) throw std::invalid_argument("AdapterChild is a leaf");
        const auto m = metadata();
        return make<AdapterChildProbe>(std::get<0>(m), std::get<1>(m), std::get<2>(m), std::get<3>(m), std::get<4>(m));
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        if (!expressions.empty()) throw std::invalid_argument("AdapterChild has no expression fields");
        return copy_with_children({});
    }
    bool same_parameters(const e::SparkPlan &other) const override {
        const auto a = metadata(), b = static_cast<const AdapterChildProbe &>(other).metadata();
        if (std::get<3>(a) != std::get<3>(b) || std::get<4>(a) != std::get<4>(b) ||
            std::get<0>(a).size() != std::get<0>(b).size() || std::get<2>(a).size() != std::get<2>(b).size() ||
            !(*std::get<1>(a) == *std::get<1>(b))) return false;
        for (size_t i = 0; i < std::get<0>(a).size(); ++i)
            if (!std::get<0>(a)[i]->fast_equals(*std::get<0>(b)[i])) return false;
        for (size_t i = 0; i < std::get<2>(a).size(); ++i)
            if (!std::get<2>(a)[i]->fast_equals(*std::get<2>(b)[i])) return false;
        return true;
    }
    size_t parameter_hash() const override { const auto m = metadata(); return std::get<0>(m).size() * 31 + size_t(std::get<4>(m)); }
    void do_prepare() const override { ++state()->prepares(); }
    e::PlanningRDD::Ptr do_execute() const override { ++state()->rows(); throw std::logic_error("adapter child row failure"); }
    e::PlanningRDD::Ptr do_execute_columnar() const override { ++state()->columnar(); throw std::logic_error("adapter child columnar failure"); }
    std::any do_execute_broadcast() const override { ++state()->broadcast(); throw std::logic_error("adapter child raw broadcast failure"); }
private:
    mutable Fields fields_;
};
template<class T, class = void> struct HasPublicUnsafeProjection : std::false_type {};
template<class T> struct HasPublicUnsafeProjection<T, std::void_t<decltype(std::declval<const T &>().create_unsafe_projection())>> : std::true_type {};

void input_adapter_definition() {
    using Adapter = e::InputAdapter;
    using Attrs = e::SparkPlan::Attributes;
    using Order = c::SortOrder::Ordering;
    using Vectors = std::optional<std::vector<std::string>>;
    static_assert(std::is_base_of_v<e::UnaryExecNode, Adapter> && std::is_base_of_v<e::InputRDDCodegen, Adapter> &&
        std::is_convertible_v<const Adapter *, const e::SparkPlan *> && std::is_convertible_v<const Adapter *, const e::CodegenSupport *> &&
        std::is_convertible_v<const Adapter *, const e::PlanningHeapObject *> && !std::is_base_of_v<e::LeafExecNode, Adapter>);
    static_assert(!std::is_abstract_v<Adapter> && !std::is_abstract_v<AdapterChildProbe>);
    static_assert(!HasPublicUnsafeProjection<Adapter>::value && !std::is_base_of_v<e::CodegenSupport, AdapterChildProbe>);
    static_assert(std::is_same_v<decltype(std::declval<const Adapter &>().do_execute()), e::PlanningRDD::Ptr> &&
        std::is_same_v<decltype(std::declval<const Adapter &>().do_execute_columnar()), e::PlanningRDD::Ptr> &&
        std::is_same_v<decltype(std::declval<const Adapter &>().do_execute_broadcast()), std::any> &&
        std::is_same_v<decltype(std::declval<const Adapter &>().template do_execute_broadcast<int>()), std::shared_ptr<lemo::broadcast::Broadcast<int>>>);
    auto access = e::CurrentAccess::get();
    auto a = make<c::AttributeReference>("adapter_a", duckdb::LogicalType::INTEGER, false);
    auto b = make<c::AttributeReference>("adapter_b", duckdb::LogicalType::BIGINT, true);
    auto partitioning = make<c::HashPartitioning>(e::SparkPlan::Expressions{a}, 3);
    const Attrs attrs{b, a, b};
    const Order ordering{make<c::SortOrder>(b, c::SortDirection::descending()), make<c::SortOrder>(a, c::SortDirection::ascending())};
    for (const Vectors &vectors : {Vectors{}, Vectors(std::vector<std::string>{}), Vectors(std::vector<std::string>{"V", "V", ""})}) {
        for (bool columnar : {false, true}) {
            auto child = make<AdapterChildProbe>(attrs, partitioning, ordering, vectors, columnar);
            auto adapter = make<Adapter>(child);
            check(child->metadata_reads() == 0, "InputAdapter construction stores only child and does not evaluate delegated properties");
            auto role = access.cast<const e::InputRDDCodegen>(adapter);
            check(role && access.same_identity(role, adapter) && adapter->children().size() == 1 && adapter->child() == child &&
                adapter->output() == attrs && adapter->output_partitioning() == partitioning && adapter->output_ordering() == ordering &&
                adapter->vector_types() == vectors && adapter->supports_columnar() == columnar && adapter->supports_row_based() == !columnar,
                "InputAdapter preserves exact child references, attribute order/duplicates, properties, optional vectors and source mode default");
            check(child->supports_row_based() && adapter->produced_attributes().empty() && adapter->references().empty() &&
                adapter->metrics().empty() && !child->metrics().empty() && role->support_codegen() && !role->need_copy_result(),
                "only source-specified properties delegate; row support, produced attributes, references and metrics retain wrapper defaults");
            auto distribution = adapter->required_child_distribution();
            check(distribution.size() == 1 && cast<c::UnspecifiedDistribution>(distribution[0]) &&
                adapter->required_child_ordering() == std::vector<Order>{Order{}}, "source inherited unary child requirements stay unspecified");
            bool leaf_checks = false;
            try { role->limit_not_reached_cond(); }
            catch (const std::logic_error &error) { leaf_checks = std::string(error.what()) == "CodegenSupport.parent is null"; }
            check(leaf_checks, "source canCheckLimitNotReached=true reaches parent observation despite a real unary child");
            auto clone = cast<Adapter>(adapter->clone());
            check(clone && clone != adapter && clone->child() != child && clone->child()->fast_equals(*child) &&
                clone->fast_equals(*adapter) && clone->hash_code() == adapter->hash_code() && clone->id() != adapter->id() &&
                cast<e::InputRDDCodegen>(clone), "case child and source role survive fresh recursive clone, while plan id remains outside equality");
            auto case_copy = adapter->copy();
            check(case_copy != adapter && case_copy->child() == child && case_copy->fast_equals(*adapter),
                "source case copy defaults to the same child without recursively cloning it");
            check(adapter->with_new_children({child}) == adapter, "unchanged child returns original tree node");
            auto replacement = make<AdapterChildProbe>(Attrs{}, make<c::UnknownPartitioning>(0), Order{}, Vectors{}, false);
            auto changed = cast<Adapter>(adapter->with_new_children({replacement}));
            check(adapter->copy(replacement)->child() == replacement, "typed source case copy accepts the replacement child");
            check(changed && changed->child() == replacement && changed->output().empty() && changed->output_ordering().empty() &&
                !changed->fast_equals(*adapter) && !changed->need_copy_result(), "case copy recomputes all delegated values for replacement child");
            rejects([&] { adapter->with_new_children({}); });
            rejects([&] { adapter->make_copy({}); });
            rejects([&] { adapter->make_copy({child, child}); });
            rejects([&] { make<Adapter>(e::SparkPlan::Ptr{}); });
            check(adapter->simple_string() == "InputAdapter" && adapter->to_json().find("\"child\":0") != std::string::npos &&
                adapter->node_numbered(0) == adapter && adapter->node_numbered(1) == child,
                "rendering does not erase actual adapter identity, ordinary child, JSON field or numbered-node traversal");
            check(adapter->tree_string(false, false, -7) == "AdapterChild -7\n", "public tree facade hides only InputAdapter and preserves signed fields");
            auto last = std::make_shared<c::TreeStringLastChildren>(); last->add(true);
            std::string text;
            c::AnyTreeNode::TreeStringAppend append = [&](const std::string &part) {
                text += part;
                if (part == "   ") last->set(0, false);
            };
            e::SparkPlan::Ptr view = adapter;
            view->generate_tree_string(1, last, append, true, "discard", true, INT32_MIN, true, 1);
            check(text == "   :- child verbose -2147483648\n" && last->size() == 1 && last->get(0) == false &&
                child->last_render() == std::make_tuple(int32_t{1}, int32_t{INT32_MIN}, int32_t{1}, true, false, true, std::string{}),
                "source renderer forwards same depth/list/callback/flags and indent, forcing empty prefix and suffix false");
            text.clear(); view->generate_tree_string(0, {}, [&](const std::string &part) { text += part; }, false, "discard", true, 7, true);
            check(text == "child (id)\n", "InputAdapter preserves printNodeId and depth-zero leaf null-list behavior");
            bool render_failure = false;
            try { adapter->generate_tree_string(0, {}, [](const std::string &) { throw std::domain_error("render failure"); }, false, "", false, 1, false); }
            catch (const std::domain_error &error) { render_failure = std::string(error.what()) == "render failure"; }
            check(render_failure, "child render callback failure is not swallowed or wrapped");
        }
    }
    auto child = make<AdapterChildProbe>(attrs, partitioning, ordering, Vectors{}, true);
    auto adapter = make<Adapter>(child);
    auto state = child->state();
    auto fails = [&](auto action, const char *message) {
        bool propagated = false;
        try { action(); } catch (const std::logic_error &error) { propagated = std::string(error.what()) == message; }
        check(propagated, "InputAdapter preserves actual child failure payload");
    };
    fails([&] { adapter->do_execute_broadcast(); }, "adapter child raw broadcast failure");
    fails([&] { adapter->do_execute_broadcast<int>(); }, "adapter child raw broadcast failure");
    check(state->broadcast() == 2 && state->prepares() == 0, "public raw broadcast bypasses child's prepare/query/cache");
    fails([&] { child->execute_broadcast_value(); }, "adapter child raw broadcast failure");
    fails([&] { child->execute_broadcast_value(); }, "adapter child raw broadcast failure");
    check(state->broadcast() == 3 && state->prepares() == 1, "control observes child's real public broadcast failure cache");
    fails([&] { adapter->do_execute_broadcast(); }, "adapter child raw broadcast failure");
    check(state->broadcast() == 4, "adapter raw broadcast still calls child hook after its public cache is populated");
    fails([&] { adapter->execute_broadcast_value(); }, "adapter child raw broadcast failure");
    fails([&] { adapter->execute_broadcast_value(); }, "adapter child raw broadcast failure");
    check(state->broadcast() == 5 && state->prepares() == 1, "wrapper public broadcast retains its own inherited source cache");
    fails([&] { adapter->do_execute(); }, "adapter child row failure");
    fails([&] { adapter->input_rdd(); }, "adapter child row failure");
    fails([&] { adapter->input_rdds(); }, "adapter child row failure");
    check(state->rows() == 1, "public row and inputRDD/default inputRDDs all use actual child.execute cache");
    fails([&] { adapter->do_execute_columnar(); }, "adapter child columnar failure");
    fails([&] { adapter->do_execute_columnar(); }, "adapter child columnar failure");
    check(state->columnar() == 1 && state->rows() == 1, "columnar delegation is independent of row/inputRDD cache");
    adapter->cleanup_resources();
    check(state->cleanups() == 1, "source inherited cleanup visits the actual unary child");
}

void input_adapter_lifetimes() {
    e::PlanningHeapHost heap;
    auto root = heap.export_root([](e::PlanningOwnerAccess &access) {
        auto value = make<c::AttributeReference>("retained_adapter_value", duckdb::LogicalType::INTEGER);
        auto child = make<AdapterChildProbe>(e::SparkPlan::Attributes{value},
            make<c::HashPartitioning>(e::SparkPlan::Expressions{value}, 2),
            c::SortOrder::Ordering{make<c::SortOrder>(value, c::SortDirection::ascending())},
            std::optional<std::vector<std::string>>(std::vector<std::string>{"retained"}), true);
        return access.cast<const e::InputRDDCodegen>(make<e::InputAdapter>(child));
    });
    heap.collect();
    heap.invoke([&](e::PlanningOwnerAccess &access) {
        auto role = access.borrow(root);
        auto adapter = access.cast<const e::InputAdapter>(role);
        auto child = access.cast<const AdapterChildProbe>(adapter->child());
        check(adapter && child && adapter->output()[0]->name() == "retained_adapter_value" &&
            adapter->vector_types() == std::optional<std::vector<std::string>>(std::vector<std::string>{"retained"}) &&
            adapter->supports_columnar() && adapter->output_ordering().size() == 1 &&
            cast<c::HashPartitioning>(adapter->output_partitioning())->num_partitions() == 2,
            "exported source role retains the single root, actual child and its metadata across frames and GC");
        adapter->cleanup_resources();
        check(child->state()->cleanups() == 1, "retained adapter still reaches actual child's cleanup state");
    });
    root.reset(); heap.collect(); heap.close();
}

void whole_stage_codegen_definition() {
    using Stage = e::WholeStageCodegenExec;
    using Attrs = e::SparkPlan::Attributes;
    using Order = c::SortOrder::Ordering;
    using Code = Stage::Code;
    static_assert(!std::is_abstract_v<Stage> && std::is_base_of_v<e::UnaryExecNode, Stage> &&
        std::is_base_of_v<e::CodegenSupport, Stage> && !std::is_base_of_v<e::InputRDDCodegen, Stage> &&
        std::is_convertible_v<const Stage *, const e::SparkPlan *> && std::is_convertible_v<const Stage *, const e::PlanningHeapObject *>);
    static_assert(std::is_same_v<decltype(std::declval<const Stage &>().do_code_gen()), Stage::CodegenResult> &&
        std::is_same_v<decltype(std::declval<const Stage &>().do_produce(std::declval<Stage::Context &>())), std::string> &&
        std::is_same_v<decltype(std::declval<const Stage &>().do_consume(std::declval<Stage::Context &>(),
            std::declval<const Stage::ExprCodes &>(), std::declval<Stage::ExprCode>())), std::string> &&
        std::is_same_v<decltype(std::declval<const Stage &>().do_execute_columnar()), e::PlanningRDD::Ptr>);
    auto conf = lemo::sql::internal::SQLConf::create_native_safe();
    lemo::sql::internal::SQLConf::with_existing_conf(conf, [&] {
        check(!e::QueryExecutionSession::active_session(), "stage field fixture constructs without an active Session");
        check(conf->whole_stage_use_id_in_class_name() && conf->whole_stage_max_num_fields() == 100 &&
            conf->broadcast_cleaned_source_threshold() == -1, "fixed source defaults are true/100/-1, without eager plan snapshots");
        auto attribute = make<c::AttributeReference>("stage_value", duckdb::LogicalType::BIGINT);
        auto partitioning = make<c::HashPartitioning>(e::SparkPlan::Expressions{attribute}, 2);
        const Attrs attrs{attribute, attribute};
        const Order order{make<c::SortOrder>(attribute, c::SortDirection::ascending())};
        auto child = make<AdapterChildProbe>(attrs, partitioning, order,
            std::optional<std::vector<std::string>>(std::vector<std::string>{"child-vector"}), true);
        auto reference = make<Stage>(child, int32_t{0});
        check(child->metadata_reads() == 0, "stage construction stores child/ID/environment without reading delegated properties");
        for (int32_t id : {INT32_MIN, -1, 0, 19, INT32_MAX}) {
            auto stage = make<Stage>(child, id);
            check(stage->codegen_stage_id() == id && stage->child() == child && stage->children().size() == 1 &&
                stage->fast_equals(*reference) && stage->hash_code() == reference->hash_code(),
                "second-list stage ID preserves full Int domain but is excluded from case equality/hash");
            check(stage->to_json().find("\"codegenStageId\":" + std::to_string(id)) != std::string::npos &&
                ((stage->to_json() == reference->to_json()) == (id == 0)),
                "TreeNode JSON includes second-list ID through source productIterator ++ otherCopyArgs, independently of case equality");
            check(stage->node_name() == "WholeStageCodegen (" + std::to_string(id) + ")" && stage->arg_string(0).empty() &&
                stage->code_arguments() == child->as_code() && stage->output() == attrs && stage->output_partitioning() == partitioning &&
                stage->output_ordering() == order && stage->supports_columnar() && !stage->supports_row_based() && !stage->vector_types(),
                "source output/properties/columnar delegate, vectorTypes and row-mode stay inherited, and ID only formats nodeName");
            check(stage->generated_class_name() == "GeneratedIteratorForCodegenStage" + std::to_string(id) &&
                stage->need_stop_check() && stage->limit_not_reached_checks().empty(), "source class-name/stop/default checks need no parent");
            auto clone = cast<Stage>(stage->clone());
            check(clone && clone->codegen_stage_id() == id && clone->child() != child && clone->fast_equals(*stage),
                "tree clone preserves otherCopyArgs stage ID and recursively copies child");
            auto same_child_copy = stage->copy(id);
            check(same_child_copy != stage && same_child_copy->child() == child && same_child_copy->codegen_stage_id() == id,
                "case copy defaults only child and still requires explicit second-list ID");
            check(stage->copy(child, 27)->codegen_stage_id() == 27 && stage->copy(child, 27)->fast_equals(*stage),
                "explicit case copy may change non-case stage ID without changing equality");
            auto replacement = make<Probe>("replacement-stage-child");
            auto changed = cast<Stage>(stage->with_new_children({replacement}));
            check(changed && changed->child() == replacement && changed->codegen_stage_id() == id && !changed->fast_equals(*stage),
                "withNewChild keeps the second-list ID while replacing the sole actual child");
            rejects([&] { stage->make_copy({}); });
            rejects([&] { stage->make_copy({child, child}); });
            check(stage->tree_string(false, false, -3) == "*(" + std::to_string(id) + ") AdapterChild -3\n" &&
                stage->tree_string(false, true, 3, true) == "* child (id)\n", "source renderer replaces prefix and clears suffix with correct ID/printNodeId alternatives");
            auto last = std::make_shared<c::TreeStringLastChildren>(); last->add(true);
            std::string text;
            stage->generate_tree_string(1, last, [&](const std::string &part) { text += part; }, true, "discard", true, -9, false, 1);
            check(text == "   +- *(" + std::to_string(id) + ") child verbose -9\n" && last->size() == 1 && last->get(0) == true,
                "stage renderer delegates at original depth/indent without inventing a wrapper tree level");
            rejects([&] { stage->metrics(); });
            rejects([&] { stage->metrics(); });
            bool unsupported = false;
            try { stage->input_rdds(); } catch (const std::logic_error &error) { unsupported = std::string(error.what()) == "WholeStageCodegenExec.inputRDDs is unsupported by source"; }
            check(unsupported, "inputRDDs is source unsupported, rather than empty input or a child fallback");
            bool mock = false;
            try { stage->do_execute(); } catch (const std::logic_error &error) { mock = std::string(error.what()) == "WholeStageCodegenExec.doCodeGen is definition-only"; }
            check(mock && child->state()->rows() == 0, "row execution starts at explicit generation mock and never silently falls back to child rows");
        }
        check(reference->vector_types() == std::nullopt && reference->produced_attributes().empty(), "source unmodified wrapper defaults remain empty");
        bool inherited_copy_cast = false;
        try { reference->need_copy_result(); } catch (const std::bad_cast &) { inherited_copy_cast = true; }
        check(inherited_copy_cast, "WholeStage retains the source CodegenSupport child cast for needCopyResult");
        for (int i = 0; i < 2; ++i) {
            bool columnar_error = false;
            try { reference->do_execute_columnar(); } catch (const std::logic_error &error) {
                columnar_error = std::string(error.what()) == "adapter child columnar failure";
            }
            check(columnar_error, "source interpreted columnar entry propagates actual child's execution failure");
        }
        check(child->state()->columnar() == 1 && child->state()->rows() == 0,
            "columnar delegation uses the child's real independent cache without row/codegen fallback");
        conf->set_conf_string("spark.sql.codegen.useIdInClassName", "false");
        check(reference->generated_class_name() == "GeneratedIterator", "class-name flag is read at call time");
        conf->set_conf_string("spark.sql.codegen.useIdInClassName", "true");
        auto comments = std::make_shared<Code::CommentMap>();
        (*comments)[u"k"] = u"v";
        auto code = std::make_shared<Code>(Code::Text(u"ab"), comments); // Source UTF16 total = 4.
        check(std::get<Stage::CodePtr>(reference->try_broadcast_cleaned_source(code)) == code &&
            !std::get<Stage::CodePtr>(reference->try_broadcast_cleaned_source({})), "disabled default returns identical Right code/null without dereferencing it");
        conf->set_conf_string("spark.sql.codegen.broadcastCleanedSourceThreshold", "4");
        check(std::get<Stage::CodePtr>(reference->try_broadcast_cleaned_source(code)) == code,
            "source strict greater-than threshold retains direct code at equality");
        conf->set_conf_string("spark.sql.codegen.broadcastCleanedSourceThreshold", "3");
        bool broadcast_mock = false;
        try { reference->try_broadcast_cleaned_source(code); } catch (const std::logic_error &error) {
            broadcast_mock = std::string(error.what()) == "WholeStageCodegenExec cleaned-source broadcast is definition-only";
        }
        check(broadcast_mock, "above-threshold left branch rejects before creating a fake broadcast");
        conf->set_conf_string("spark.sql.codegen.broadcastCleanedSourceThreshold", "0");
        auto empty = std::make_shared<Code>(Code::Text(u""), std::make_shared<Code::CommentMap>());
        check(std::get<Stage::CodePtr>(reference->try_broadcast_cleaned_source(empty)) == empty, "zero-size code at zero threshold remains Right");
        rejects([&] { reference->try_broadcast_cleaned_source({}); });
        rejects([&] { reference->try_broadcast_cleaned_source(std::make_shared<Code>(Code::Text{}, comments)); });
        rejects([&] { reference->try_broadcast_cleaned_source(std::make_shared<Code>(Code::Text(u"x"), Code::Comments{})); });
        auto null_text = std::make_shared<Code::CommentMap>(); (*null_text)[std::nullopt] = u"x";
        rejects([&] { reference->try_broadcast_cleaned_source(std::make_shared<Code>(Code::Text(u"x"), null_text)); });
        null_text->clear(); (*null_text)[u"k"] = std::nullopt;
        rejects([&] { reference->try_broadcast_cleaned_source(std::make_shared<Code>(Code::Text(u"x"), null_text)); });
        auto surrogate = std::make_shared<Code>(Code::Text(u"\U0001f600"), std::make_shared<Code::CommentMap>());
        conf->set_conf_string("spark.sql.codegen.broadcastCleanedSourceThreshold", "2");
        check(std::get<Stage::CodePtr>(reference->try_broadcast_cleaned_source(surrogate)) == surrogate,
            "threshold counts source UTF16 code units rather than UTF8 bytes");
        (*comments)[u"k"] = u"changed";
        conf->set_conf_string("spark.sql.codegen.broadcastCleanedSourceThreshold", "4");
        rejects([&] { reference->try_broadcast_cleaned_source(code); });
        conf->set_conf_string("spark.sql.codegen.broadcastCleanedSourceThreshold", "-2147483648");
        check(std::get<Stage::CodePtr>(reference->try_broadcast_cleaned_source(code)) == code, "all negative thresholds disable the branch without clamping");
        const auto primitive = duckdb::LogicalType::INTEGER;
        const auto nested = duckdb::LogicalType::STRUCT({{"x", primitive}, {"xs", duckdb::LogicalType::LIST(primitive)},
            {"m", duckdb::LogicalType::MAP(primitive, duckdb::LogicalType::STRUCT({{"a", primitive}, {"b", primitive}}))}}); // 1 + 1 + 1 + 2 = 5.
        conf->set_conf_string("spark.sql.codegen.maxFields", "5");
        check(!Stage::is_too_many_fields(*conf, nested), "nested field count matches struct/list/map source recurrence at equality");
        conf->set_conf_string("spark.sql.codegen.maxFields", "4");
        check(Stage::is_too_many_fields(*conf, nested) && !Stage::is_too_many_fields(*conf, duckdb::LogicalType::ARRAY(primitive, 12)),
            "source field count ignores collection cardinality and uses strict threshold comparison");
        conf->set_conf_string("spark.sql.codegen.maxFields", "-1");
        check(Stage::is_too_many_fields(*conf, duckdb::LogicalType::STRUCT({})), "empty struct has zero fields even at negative threshold");
    });
    using StageTime = Stage;
    struct ResetCodeGenTime {
        ~ResetCodeGenTime() { StageTime::reset_code_gen_time(); }
    } reset_code_gen_time;
    StageTime::reset_code_gen_time();
    StageTime::increase_code_gen_time(INT64_MAX); StageTime::increase_code_gen_time(1);
    check(StageTime::code_gen_time() == INT64_MIN, "AtomicLong diagnostic counter has source signed wrap");
    StageTime::reset_code_gen_time();
    std::vector<std::future<void>> increments;
    for (int i = 0; i < 8; ++i) increments.push_back(std::async(std::launch::async, [] { for (int j = 0; j < 100; ++j) StageTime::increase_code_gen_time(1); }));
    for (auto &increment : increments) increment.get();
    check(StageTime::code_gen_time() == 800, "source companion accumulation is atomic and independent of plan owner frames");
    StageTime::reset_code_gen_time();
}

void sort_codegen_definition() {
    using Sort = e::SortExec;
    using Attributes = e::SparkPlan::Attributes;
    using Ordering = c::SortOrder::Ordering;
    static_assert(std::is_base_of_v<e::BlockingOperatorWithCodegen, Sort> && std::is_base_of_v<e::CodegenSupport, Sort> &&
        std::is_convertible_v<const Sort *, const e::UnaryExecNode *> && std::is_convertible_v<const Sort *, const e::PlanningHeapObject *>);
    static_assert(std::is_same_v<decltype(std::declval<const Sort &>().do_consume(std::declval<e::CodegenSupport::Context &>(), {}, {})), std::string>);
    auto input = make<c::AttributeReference>("sort codegen input", duckdb::LogicalType::BIGINT, false);
    auto order = make<c::SortOrder>(input, c::SortDirection::ascending());
    auto child = make<CodegenDefinitionProbe>(e::SparkPlan::Children{}, Attributes{input});
    auto plan = make<Sort>(Ordering{order, order}, false, child, int32_t(-3));
    auto access = e::CurrentAccess::get(); auto role = access.cast<const e::BlockingOperatorWithCodegen>(plan);
    check(role && access.same_identity(role, plan) && plan->sort_order() == Ordering{order, order} && !plan->global() &&
        plan->child() == child && plan->test_spill_frequency() == -3 && plan->output() == Attributes{input},
        "Sort keeps its original four case fields/default domains and unary family with actual single-root blocking/codegen role");
    check(plan->used_inputs().empty() && plan->support_codegen() && !plan->need_copy_result() && !plan->need_stop_check() &&
        plan->limit_not_reached_checks().empty() && plan->should_stop_check_code() == "// shouldStop check is eliminated",
        "Sort now implements source blocking defaults and its own empty usedInputs, without a parent or new buffer");
    const auto reads = child->input_rdd_reads();
    check(plan->input_rdds().empty() && child->input_rdd_reads() == reads + 1, "Sort inputRDDs forwards the actual child codegen getter");
    auto copied = cast<Sort>(plan->clone());
    check(copied && cast<e::BlockingOperatorWithCodegen>(copied) && copied->fast_equals(*plan) && copied->hash_code() == plan->hash_code(),
        "clone retains four-field identity and new source roles");
    check(!make<Sort>(Ordering{order}, false, child, -3)->fast_equals(*plan) &&
        !make<Sort>(plan->sort_order(), true, child, -3)->fast_equals(*plan) &&
        !make<Sort>(plan->sort_order(), false, child, 0)->fast_equals(*plan), "existing order/global/spill-frequency structural keys remain independent");
    auto plain = make<ObjectProducerProbe>(input, make<State>());
    auto replaced = cast<Sort>(plan->with_new_children({plain}));
    check(replaced && cast<e::BlockingOperatorWithCodegen>(replaced) && !replaced->need_copy_result() &&
        replaced->output_ordering() == plan->sort_order(), "replacement preserves source role/defaults and copy override does not cast non-codegen children");
    bool cast_failed = false;
    try { replaced->input_rdds(); } catch (const std::bad_cast &) { cast_failed = true; }
    check(cast_failed, "inputRDDs still performs the source child cast and cannot invent a successful input sequence");
    auto other = make<c::AttributeReference>("other sort field", duckdb::LogicalType::BIGINT, true);
    auto new_order = make<c::SortOrder>(other, c::SortDirection::ascending());
    auto mapped = cast<Sort>(plan->map_expressions([&](const c::Expression::Ptr &expression) -> c::Expression::Ptr {
        return expression == order ? c::Expression::Ptr(new_order) : expression;
    }));
    check(mapped && cast<e::BlockingOperatorWithCodegen>(mapped) && mapped->sort_order() == Ordering{new_order, new_order} &&
        mapped->used_inputs().empty() && mapped->test_spill_frequency() == -3, "typed order rewrite retains source roles and primitive fields");
    auto copying = make<e::SampleExec>(0.0, 1.0, true, int64_t(4), child);
    check(copying->need_copy_result() && !make<Sort>(Ordering{}, false, copying)->need_copy_result(),
        "Sort suppresses child copy requirements even with empty ordering; constructor does not create a sorter");
}

void deserialize_codegen_definition() {
    using Deserialize = e::DeserializeToObjectExec;
    using Attributes = e::SparkPlan::Attributes;
    static_assert(std::is_base_of_v<e::UnaryExecNode, Deserialize> && std::is_base_of_v<e::ObjectProducerExec, Deserialize> &&
        std::is_base_of_v<e::CodegenSupport, Deserialize> && !std::is_base_of_v<e::ObjectConsumerExec, Deserialize>);
    static_assert(std::is_convertible_v<const Deserialize *, const e::SparkPlan *> && std::is_convertible_v<const Deserialize *, const e::PlanningHeapObject *>);
    static_assert(std::is_same_v<decltype(std::declval<const Deserialize &>().do_consume(std::declval<e::CodegenSupport::Context &>(), {}, {})), std::string>);
    auto input = make<c::AttributeReference>("deserializer input", duckdb::LogicalType::BIGINT, false);
    auto unused = make<c::AttributeReference>("unused", duckdb::LogicalType::VARCHAR, true);
    auto object = make<c::AttributeReference>("deserialized object", duckdb::LogicalType::BOOLEAN, true);
    auto child = make<CodegenDefinitionProbe>(e::SparkPlan::Children{}, Attributes{input, unused});
    auto plan = make<Deserialize>(input, object, child); auto access = e::CurrentAccess::get();
    auto codegen = access.cast<const e::CodegenSupport>(plan);
    check(codegen && access.same_identity(codegen, plan) && plan->deserializer() == input && plan->output_obj_attr() == object &&
        plan->child() == child && plan->output() == Attributes{object} && plan->produced_attributes() == c::AttributeSet(object),
        "existing three fields and producer/unary family remain intact with the actual CodegenSupport role and single root");
    check(plan->references() == c::AttributeSet(input) && plan->used_inputs() == c::AttributeSet(input) && plan->support_codegen() &&
        plan->expressions().size() == 2 && plan->metrics().empty(),
        "default usedInputs follows true expression references and does not become ReferenceAllColumns or a single-input consumer");
    const auto reads = child->input_rdd_reads();
    check(plan->input_rdds().empty() && child->input_rdd_reads() == reads + 1 && !plan->need_copy_result(),
        "new inputRDDs actually delegates to the child codegen role and inherited copy requirement remains unary delegation");
    auto copying = make<e::SampleExec>(0.0, 1.0, true, int64_t(5), child);
    check(make<Deserialize>(input, object, copying)->need_copy_result(), "deserialization does not override child's true copy requirement");
    auto copy = cast<Deserialize>(plan->clone());
    check(copy && copy->fast_equals(*plan) && copy->hash_code() == plan->hash_code() && cast<e::CodegenSupport>(copy) &&
        copy->used_inputs() == c::AttributeSet(input), "copy keeps all source fields/roles and source default codegen references");
    check(!make<Deserialize>(unused, object, child)->fast_equals(*plan) &&
        !make<Deserialize>(input, input, child)->fast_equals(*plan) &&
        !make<Deserialize>(input, object, copying)->fast_equals(*plan), "three original fields remain independent structural keys");
    auto empty = make<e::EmptyRelationExec>(make<c::LocalRelation>(Attributes{}));
    auto over_empty = make<Deserialize>(c::Literal::true_literal(), object, empty);
    check(over_empty->output() == Attributes{object} && over_empty->used_inputs().empty(),
        "DeserializeToObject allows zero/multiple input columns; it does not inherit ObjectConsumer's assertion");
    auto ordered = make<e::SortExec>(c::SortOrder::Ordering{make<c::SortOrder>(input, c::SortDirection::ascending())}, false,
        make<e::CoalesceExec>(1, make<e::EmptyRelationExec>(make<c::LocalRelation>(Attributes{input, unused}))));
    auto replaced = cast<Deserialize>(plan->with_new_children({ordered}));
    check(replaced && cast<e::CodegenSupport>(replaced) && replaced->deserializer() == input && replaced->output_obj_attr() == object &&
        bool(cast<c::SinglePartition>(replaced->output_partitioning())) && replaced->output_ordering().empty(),
        "child replacement preserves new role and source partition-only delegation with no invented ordering");
    bool cast_failed = false;
    auto no_codegen = make<Deserialize>(input, object, make<ObjectProducerProbe>(input, make<State>()));
    try { no_codegen->input_rdds(); } catch (const std::bad_cast &) { cast_failed = true; }
    check(cast_failed, "explicit non-codegen child fails source cast instead of returning fake inputs");
    auto mapped = cast<Deserialize>(plan->map_expressions([&](const c::Expression::Ptr &expression) -> c::Expression::Ptr {
        return expression == input ? c::Expression::Ptr(unused) : expression;
    }));
    check(mapped && mapped->used_inputs() == c::AttributeSet(unused) && mapped->output_obj_attr() == object && cast<e::CodegenSupport>(mapped),
        "expression rewrite retains concrete roles and refreshes codegen usedInputs from rewritten deserializer");
}

void serialize_from_object_definition() {
    using Serialize = e::SerializeFromObjectExec;
    using Serializer = Serialize::Serializer;
    using Attributes = e::SparkPlan::Attributes;
    static_assert(std::is_base_of_v<e::ObjectConsumerExec, Serialize> && std::is_base_of_v<e::CodegenSupport, Serialize>);
    static_assert(!std::is_base_of_v<e::ObjectProducerExec, Serialize> && std::is_convertible_v<const Serialize *, const e::SparkPlan *>);
    static_assert(std::is_convertible_v<const Serialize *, const e::PlanningHeapObject *>);
    auto input = make<c::AttributeReference>("input object", duckdb::LogicalType::BIGINT, false);
    auto alias = make<c::Alias>(input, "serialized");
    auto constant = make<c::Alias>(c::Literal::true_literal(), "constant");
    auto state = make<State>(); auto producer = make<ObjectProducerProbe>(input, state);
    auto grouped = make<e::CoalesceExec>(1, producer);
    auto ordered = make<e::SortExec>(c::SortOrder::Ordering{make<c::SortOrder>(input, c::SortDirection::ascending())}, false, grouped);
    const Serializer fields{alias, constant, alias};
    auto plan = make<Serialize>(fields, ordered);
    check(plan->serializer() == fields && plan->child() == ordered && plan->input_object_type() == c::AnnotatedType(duckdb::LogicalType::BIGINT),
        "SerializeFromObject retains the serializer sequence and actual single-field child without inventing another object type restriction");
    const auto output = plan->output();
    check(output.size() == 3 && output[0]->expr_id() == alias->expr_id() && output[2]->expr_id() == alias->expr_id() &&
        output[0]->name() == "serialized" && output[0]->data_type() == duckdb::LogicalType::BIGINT && !output[0]->nullable() &&
        output[1]->expr_id() == constant->expr_id() && output[1]->data_type() == duckdb::LogicalType::BOOLEAN,
        "serializer toAttribute preserves declared order, duplicate output ids, types and NULL metadata");
    check(plan->expressions().size() == 3 && plan->expressions()[0] == alias && plan->expressions()[1] == constant && plan->expressions()[2] == alias &&
        plan->references() == c::AttributeSet(input) && plan->used_inputs() == c::AttributeSet(input) && plan->produced_attributes().empty() && plan->metrics().empty(),
        "serializer is the expression field; ReferenceAllColumns consumes the input object independently of serializer expressions");
    check(bool(cast<c::SinglePartition>(plan->output_partitioning())) && plan->output_ordering().empty() &&
        bool(cast<c::UnspecifiedDistribution>(plan->required_child_distribution()[0])) && plan->required_child_ordering()[0].empty() && plan->support_codegen(),
        "SerializeFromObject forwards partitioning, not ordering, and retains CodegenSupport/unary defaults");
    auto copied = cast<Serialize>(plan->clone());
    check(copied && copied->fast_equals(*plan) && copied->hash_code() == plan->hash_code() && copied->output()[0]->expr_id() == alias->expr_id(),
        "copy preserves concrete type, serializer key and output identity");
    check(!make<Serialize>(Serializer{constant, alias, alias}, ordered)->fast_equals(*plan) &&
        !make<Serialize>(fields, producer)->fast_equals(*plan), "serializer sequence and child independently participate in structural identity");
    auto other = make<c::AttributeReference>("other input", duckdb::LogicalType::VARCHAR, true);
    auto replacement = make<e::EmptyRelationExec>(make<c::LocalRelation>(Attributes{other}));
    auto replaced = cast<Serialize>(plan->with_new_children({replacement}));
    check(replaced && replaced->serializer() == fields && replaced->references() == c::AttributeSet(other) &&
        replaced->input_object_type() == c::AnnotatedType(duckdb::LogicalType::VARCHAR) && bool(cast<c::UnknownPartitioning>(replaced->output_partitioning())),
        "child replacement rechecks arity and refreshes lazy input references/type/properties without rewriting serializer");
    auto mapped = cast<Serialize>(plan->map_expressions([&](const c::Expression::Ptr &expression) -> c::Expression::Ptr {
        return expression == alias ? c::Expression::Ptr(constant) : expression;
    }));
    check(mapped && mapped->serializer() == Serializer{constant, constant, constant} && mapped->output()[2]->expr_id() == constant->expr_id() &&
        mapped->references() == c::AttributeSet(input), "typed serializer rewrite rebuilds output without weakening final all-input references");
    rejects([&] { plan->map_expressions([&](const c::Expression::Ptr &) -> c::Expression::Ptr { return c::Literal::true_literal(); }); });
    auto empty = make<Serialize>(Serializer{}, producer);
    check(empty->output().empty() && empty->expressions().empty() && empty->references() == c::AttributeSet(input) && empty->used_inputs() == c::AttributeSet(input),
        "empty serializer is a valid zero-column definition and still consumes the sole input object");
    auto missing = make<e::EmptyRelationExec>(make<c::LocalRelation>(Attributes{}));
    auto duplicate = make<e::EmptyRelationExec>(make<c::LocalRelation>(Attributes{input, input}));
    rejects([&] { make<Serialize>(fields, missing); }); rejects([&] { make<Serialize>(fields, duplicate); });
    rejects([&] { plan->with_new_children({missing}); }); rejects([&] { plan->with_new_children({duplicate}); });
    rejects([&] { make<Serialize>(fields, e::SparkPlan::Ptr{}); });
    auto codegen_child = make<CodegenDefinitionProbe>(e::SparkPlan::Children{}, Attributes{input});
    auto over_codegen = make<Serialize>(fields, codegen_child); const auto reads = codegen_child->input_rdd_reads();
    check(over_codegen->input_rdds().empty() && codegen_child->input_rdd_reads() == reads + 1 && !over_codegen->need_copy_result(),
        "inputRDDs delegates to the actual child role and copy requirement uses inherited unary CodegenSupport behavior");
    auto needs_copy = make<e::SampleExec>(0.0, 1.0, true, int64_t(7), codegen_child);
    check(make<Serialize>(fields, needs_copy)->need_copy_result(), "serialization does not invent a false copy override when child requires true");
    rejects([&] { empty->input_rdds(); });
    for (int attempt = 0; attempt < 2; ++attempt) {
        bool unsupported = false;
        try { empty->execute(); } catch (const std::logic_error &error) {
            unsupported = std::string(error.what()) == "SerializeFromObjectExec execution is not implemented (definition-only translation)";
        }
        check(unsupported && state->rows() == 0, "execution rejects before child.execute, projection/partition initialization, object access or row serialization");
    }
}

void sample_definition() {
    using Sample = e::SampleExec;
    using Attributes = e::SparkPlan::Attributes;
    static_assert(std::is_base_of_v<e::UnaryExecNode, Sample> && std::is_base_of_v<e::CodegenSupport, Sample>);
    static_assert(std::is_convertible_v<const Sample *, const e::SparkPlan *> && std::is_convertible_v<const Sample *, const e::PlanningHeapObject *>);
    static_assert(std::is_same_v<decltype(std::declval<const Sample &>().lower_bound()), double> &&
        std::is_same_v<decltype(std::declval<const Sample &>().seed()), int64_t>);
    auto input = make<c::AttributeReference>("sample input", duckdb::LogicalType::BIGINT, false);
    auto leaf = make<e::EmptyRelationExec>(make<c::LocalRelation>(Attributes{input, input}));
    auto grouped = make<e::CoalesceExec>(1, leaf);
    auto ordered = make<e::SortExec>(c::SortOrder::Ordering{make<c::SortOrder>(input, c::SortDirection::ascending())}, false, grouped);
    auto plan = make<Sample>(0.125, 0.75, false, std::numeric_limits<int64_t>::min(), ordered);
    check(plan->lower_bound() == 0.125 && plan->upper_bound() == 0.75 && !plan->with_replacement() &&
        plan->seed() == std::numeric_limits<int64_t>::min() && plan->child() == ordered && plan->output() == Attributes{input, input},
        "five Sample fields preserve Double/Boolean/Long domains and original child output slots");
    check(bool(cast<c::SinglePartition>(plan->output_partitioning())) && plan->output_ordering().empty() &&
        plan->expressions().empty() && plan->references().empty() && plan->produced_attributes().empty() && plan->used_inputs().empty() &&
        bool(cast<c::UnspecifiedDistribution>(plan->required_child_distribution()[0])) && plan->required_child_ordering()[0].empty() && plan->support_codegen(),
        "Sample forwards partitioning only, defers input evaluation and preserves CodegenSupport/default unary properties");
    auto copy = cast<Sample>(plan->clone());
    check(copy && copy->fast_equals(*plan) && copy->hash_code() == plan->hash_code(), "copy preserves concrete type and five source fields");
    check(!make<Sample>(0.25, 0.75, false, plan->seed(), ordered)->fast_equals(*plan) &&
        !make<Sample>(0.125, 0.5, false, plan->seed(), ordered)->fast_equals(*plan) &&
        !make<Sample>(0.125, 0.75, true, plan->seed(), ordered)->fast_equals(*plan) &&
        !make<Sample>(0.125, 0.75, false, int64_t(0), ordered)->fast_equals(*plan) &&
        !make<Sample>(0.125, 0.75, false, plan->seed(), leaf)->fast_equals(*plan), "each field independently participates in structural equality");
    auto replaced = cast<Sample>(plan->with_new_children({leaf}));
    check(replaced && replaced->child() == leaf && replaced->seed() == plan->seed() && replaced->lower_bound() == plan->lower_bound() &&
        bool(cast<c::UnknownPartitioning>(replaced->output_partitioning())), "child copy updates properties and retains all scalar fields");
    check(plan->map_expressions([](const c::Expression::Ptr &value) { return value; })->fast_equals(*plan), "no scalar Sample field becomes a Catalyst expression");
    auto unusual = make<Sample>(2.0, -1.0, true, std::numeric_limits<int64_t>::max(), leaf);
    auto infinity = make<Sample>(-std::numeric_limits<double>::infinity(), std::numeric_limits<double>::infinity(), false, int64_t(0), leaf);
    auto nan = make<Sample>(std::numeric_limits<double>::quiet_NaN(), 0.5, false, int64_t(0), leaf);
    check(unusual->lower_bound() == 2.0 && unusual->upper_bound() == -1.0 && std::isinf(infinity->lower_bound()) && std::isnan(nan->lower_bound()),
        "physical Sample adds no constructor probability check or scalar normalization");
    auto positive_zero = make<Sample>(0.0, 0.5, false, int64_t(0), leaf);
    auto negative_zero = make<Sample>(-0.0, 0.5, false, int64_t(0), leaf);
    check(std::signbit(negative_zero->lower_bound()) && positive_zero->fast_equals(*negative_zero) && positive_zero->hash_code() == negative_zero->hash_code() &&
        nan->fast_equals(*nan) && !nan->clone()->fast_equals(*nan), "Scala primitive Double case equality keeps signed-zero equality and NaN reference-only fast equality");
    auto codegen_child = make<CodegenDefinitionProbe>(e::SparkPlan::Children{}, Attributes{input});
    auto no_replace = make<Sample>(0.0, 1.0, false, int64_t(7), codegen_child);
    auto replace = make<Sample>(0.0, 1.0, true, int64_t(7), codegen_child);
    const auto reads = codegen_child->input_rdd_reads();
    check(no_replace->input_rdds().empty() && codegen_child->input_rdd_reads() == reads + 1 && !no_replace->need_copy_result() && replace->need_copy_result(),
        "inputRDDs actually delegates; replacement adds copy requirement after reading child requirement");
    check(make<Sample>(0.0, 1.0, false, int64_t(7), replace)->need_copy_result(), "without-replacement still propagates child's true copy requirement");
    auto plain = make<Probe>("non-codegen sample child");
    for (bool replacement : {false, true}) {
        auto invalid = make<Sample>(0.0, 1.0, replacement, int64_t(7), plain);
        bool cast_failed = false;
        try { invalid->need_copy_result(); } catch (const std::bad_cast &) { cast_failed = true; }
        check(cast_failed, "source child cast occurs even when withReplacement=true; no reverse short circuit");
        rejects([&] { invalid->input_rdds(); });
    }
    for (double probability : {0.0, 0.5, 1.0})
        make<Sample>(0.0, probability, false, int64_t(7), plain)->validate_native_parameters(2);
    for (auto invalid : std::vector<e::SparkPlan::Ptr>{
            make<Sample>(0.1,0.5,false,int64_t(7),plain), make<Sample>(0.0,0.5,true,int64_t(7),plain),
            make<Sample>(0.0,0.5,false,int64_t(-1),plain), make<Sample>(0.0,0.5,false,INT64_MAX,plain)})
        rejects([&] { c::CurrentAccess::get().cast<const Sample>(invalid)->validate_native_parameters(2); });
    auto state = make<State>(); auto probe = make<Probe>("sample execution child", e::SparkPlan::Children{}, e::SparkPlan::Expressions{}, state);
    for (bool replacement : {false, true}) {
        auto mock = make<Sample>(-2.0, 3.0, replacement, int64_t(-9), probe);
        for (int attempt = 0; attempt < 2; ++attempt) {
            bool unsupported = false;
            try { mock->execute(); } catch (const std::logic_error &error) {
                unsupported = std::string(error.what()).find("native Sample requires lower=0") != std::string::npos;
            }
            check(unsupported && state->rows() == 0, "unqualified Sample parameters reject before child execution, RNG or sampler creation");
        }
    }
}

// Source protected helper signatures remain visible to subclasses. This is
// an abstract access declaration, not a runtime writer/process implementation.
class ScriptHelperSignatureProbe : public e::BaseScriptTransformationExec {
public:
    using BaseScriptTransformationExec::input_expressions_without_serde;
    using BaseScriptTransformationExec::init_proc;
    using BaseScriptTransformationExec::create_output_iterator_without_serde;
    using BaseScriptTransformationExec::check_failure_and_propagate;
};
void script_transformation_definition() {
    using Script = e::SparkScriptTransformationExec;
    using Base = e::BaseScriptTransformationExec;
    using Attributes = e::SparkPlan::Attributes;
    static_assert(std::is_abstract_v<Base> && std::is_final_v<Script> && std::is_base_of_v<e::UnaryExecNode, Base>);
    static_assert(std::is_base_of_v<Base, Script> && std::is_convertible_v<const Script *, const e::SparkPlan *>);
    static_assert(std::is_same_v<decltype(std::declval<const ScriptHelperSignatureProbe &>().input_expressions_without_serde()), e::SparkPlan::Expressions>);
    static_assert(std::is_same_v<decltype(std::declval<const ScriptHelperSignatureProbe &>().init_proc()), Base::ProcessStreams>);
    static_assert(std::is_same_v<decltype(std::declval<const Script &>().process_iterator({}, {})), Base::RowIterator>);
    static_assert(std::is_same_v<decltype(std::declval<const Base &>().do_execute()), e::PlanningRDD::Ptr>);
    auto input = make<c::AttributeReference>("input", duckdb::LogicalType::INTEGER, false);
    auto added = make<c::AttributeReference>("added", duckdb::LogicalType::VARCHAR, true);
    auto leaf = make<e::EmptyRelationExec>(make<c::LocalRelation>(Attributes{input}));
    auto grouped = make<e::CoalesceExec>(1, leaf);
    auto ordered = make<e::SortExec>(c::SortOrder::Ordering{make<c::SortOrder>(input, c::SortDirection::ascending())}, false, grouped);
    const auto schema = e::ScriptTransformationIOSchema::default_io_schema();
    const Attributes output{added, input, added};
    const std::string script("raw\0script", 10);
    auto plan = make<Script>(script, output, ordered, schema);
    check(plan->script() == script && plan->output() == output && plan->child() == ordered && plan->ioschema() == schema,
        "script retains four source fields, raw script bytes and duplicate output identities without eager parsing or execution");
    check(plan->expressions().size() == 3 && plan->expressions()[0] == added && plan->expressions()[1] == input && plan->expressions()[2] == added &&
        plan->produced_attributes() == c::AttributeSet(added) && plan->references() == c::AttributeSet(input),
        "output attributes are expression fields; producedAttributes subtracts child input by ExprId and references retain overlap");
    check(bool(cast<c::SinglePartition>(plan->output_partitioning())) && plan->output_ordering().empty() &&
        bool(cast<c::UnspecifiedDistribution>(plan->required_child_distribution()[0])) && plan->required_child_ordering()[0].empty() && plan->metrics().empty(),
        "source forwards partitioning only, with default ordering, requirements and metrics");
    auto copy = cast<Script>(plan->clone());
    check(copy && copy->fast_equals(*plan) && copy->hash_code() == plan->hash_code() && copy->ioschema() == schema,
        "clone retains concrete type and four-field structural identity");
    auto changed_logical_schema = c::ScriptInputOutputSchema{}; changed_logical_schema.schema_less = true;
    const auto logical_input = make<c::LocalRelation>(Attributes{input});
    const auto logical_script = make<c::ScriptTransformation>(script, output, logical_input, changed_logical_schema);
    const auto planned = cast<Script>(make<e::BasicOperators>()->apply(logical_script).at(0));
    check(planned && planned->script() == script && planned->output() == output &&
        planned->ioschema() == e::ScriptTransformationIOSchema::apply(changed_logical_schema),
        "script planning preserves raw bytes, output identity and the declared I/O schema");
    const auto deferred = cast<e::PlanLater>(planned->child());
    check(deferred && deferred->plan() == logical_input, "script planning defers its actual logical input");
    check(!make<Script>("other", output, ordered, schema)->fast_equals(*plan) &&
        !make<Script>(script, Attributes{input, added, added}, ordered, schema)->fast_equals(*plan) &&
        !make<Script>(script, output, leaf, schema)->fast_equals(*plan) &&
        !make<Script>(script, output, ordered, e::ScriptTransformationIOSchema::apply(changed_logical_schema))->fast_equals(*plan),
        "each of script/output/child/ioschema independently participates in equality");
    auto replaced = cast<Script>(plan->with_new_children({leaf}));
    check(replaced && replaced->child() == leaf && replaced->script() == script && replaced->output() == output && replaced->ioschema() == schema &&
        bool(cast<c::UnknownPartitioning>(replaced->output_partitioning())), "child replacement rebuilds inherited properties and retains other fields");
    auto mapped = cast<Script>(plan->map_expressions([&](const c::Expression::Ptr &expression) -> c::Expression::Ptr {
        return expression == added ? c::Expression::Ptr(input) : expression;
    }));
    check(mapped && mapped->output() == Attributes{input, input, input} && mapped->produced_attributes().empty() && mapped->script() == script,
        "attribute expression rewriting preserves slot order and rebuilds produced attributes");
    rejects([&] { plan->map_expressions([&](const c::Expression::Ptr &) -> c::Expression::Ptr { return c::Literal::true_literal(); }); });
    auto empty = make<Script>("", Attributes{}, leaf, schema);
    check(empty->script().empty() && empty->output().empty() && empty->expressions().empty(), "empty script and output remain valid definition values");
    auto state = make<State>(); auto probe = make<Probe>("script child", e::SparkPlan::Children{}, e::SparkPlan::Expressions{}, state);
    auto mock = make<Script>("must not launch", Attributes{}, probe, schema);
    for (int attempt = 0; attempt < 2; ++attempt) {
        bool execution_mock = false;
        try { mock->execute(); } catch (const std::logic_error &error) {
            execution_mock = std::string(error.what()) == "BaseScriptTransformationExec execution is not implemented (definition-only translation)";
        }
        check(execution_mock && state->rows() == 0, "execution rejects before child execution, configuration/iterator/process creation or row serde");
        bool iterator_mock = false;
        try { mock->process_iterator({}, {}); } catch (const std::logic_error &error) {
            iterator_mock = std::string(error.what()) == "SparkScriptTransformationExec processIterator is not implemented (definition-only translation)";
        }
        check(iterator_mock, "public override rejects without constructing fake runtime domains or returning a successful empty iterator");
    }
}
// Fixed debug/package.scala: value is the live synchronized set; copy owns a
// different set; merge accepts the typed accumulator interface, not just self.
class OtherStringSetAccumulator final : public lemo::util::AccumulatorV2<std::string,
        e::debug::SetAccumulator<std::string>::Value> {
public:
    using Value = e::debug::SetAccumulator<std::string>::Value;
    bool is_zero() const override { return underlying_.is_zero(); }
    Ptr copy() const override {
        auto result = std::make_shared<OtherStringSetAccumulator>(); result->merge(*this); return result;
    }
    void reset() override { underlying_.reset(); }
    void add(std::string value) override { underlying_.add(std::move(value)); }
    void merge(const lemo::util::AccumulatorV2<std::string, Value> &other) override { underlying_.merge(other); }
    Value value() const override { return underlying_.value(); }
private:
    e::debug::SetAccumulator<std::string> underlying_;
};
void debug_set_accumulator_definition() {
    using Acc = e::debug::SetAccumulator<std::string>;
    using Base = lemo::util::AccumulatorV2<std::string, Acc::Value>;
    static_assert(std::is_base_of_v<Base, Acc> && !std::is_abstract_v<Acc>);
    auto acc = std::make_shared<Acc>();
    check(acc->is_zero() && !acc->is_registered(), "SetAccumulator starts empty and does not register itself");
    auto live = acc->value();
    check(live && live == acc->value() && live == std::any_cast<Acc::Value>(acc->value_any()),
        "typed/erased value access retains one live set identity");
    acc->add("string"); acc->add("string");
    check(!acc->is_zero() && live->size() == 1 && live->contains("string"), "add deduplicates in the same exposed set");
    live->add("long");
    check(acc->value()->size() == 2 && acc->value()->contains("long"), "mutating returned source set updates accumulator value");
    auto copied = acc->copy(); auto copy_set = copied->value();
    check(copy_set != live && copy_set->snapshot() == live->snapshot() && !copied->is_registered(),
        "copy duplicates membership into a fresh set and does not transfer registration metadata");
    live->remove("long"); copy_set->add("copy-only");
    check(!live->contains("copy-only") && copy_set->contains("long"), "copy and source membership are independent");
    acc->reset();
    check(acc->is_zero() && live == acc->value() && live->is_empty() && !copied->is_zero(),
        "reset clears the existing set rather than replacing public aliases");
    auto other = std::make_shared<OtherStringSetAccumulator>(); other->add("foreign"); other->add("foreign");
    acc->merge(*other); acc->merge(*copied); acc->merge(*acc);
    check(live->size() == 4 && live->contains("foreign") && live->contains("string") && live->contains("long") && live->contains("copy-only"),
        "merge uses the typed other.value across classes, unions duplicates and permits self merge");
    auto reset_copy = acc->copy_and_reset();
    check(reset_copy->is_zero() && reset_copy->value() != live && live->size() == 4,
        "inherited copyAndReset preserves source membership and gives independent empty set");
    using Nullable = e::debug::SetAccumulator<std::optional<std::string>>;
    Nullable nullable;
    nullable.add(std::nullopt); nullable.add(std::nullopt); nullable.add(std::string{});
    check(nullable.value()->size() == 2 && nullable.value()->contains(std::nullopt) && nullable.value()->contains(std::string{}),
        "explicit nullable element domain preserves HashSet null membership separately from empty string");
}

void hive_script_transformation_definition() {
    using Script = lemo::hive::execution::HiveScriptTransformationExec;
    using Base = e::BaseScriptTransformationExec;
    using Attributes = e::SparkPlan::Attributes;
    static_assert(std::is_abstract_v<Base> && std::is_final_v<Script> && std::is_base_of_v<e::UnaryExecNode, Base>);
    static_assert(std::is_base_of_v<Base, Script> && std::is_convertible_v<const Script *, const e::SparkPlan *>);
    static_assert(std::is_same_v<decltype(std::declval<const ScriptHelperSignatureProbe &>().input_expressions_without_serde()), e::SparkPlan::Expressions>);
    static_assert(std::is_same_v<decltype(std::declval<const ScriptHelperSignatureProbe &>().init_proc()), Base::ProcessStreams>);
    static_assert(std::is_same_v<decltype(std::declval<const Script &>().process_iterator({}, {})), Base::RowIterator>);
    static_assert(std::is_same_v<decltype(std::declval<const Base &>().do_execute()), e::PlanningRDD::Ptr>);
    auto input = make<c::AttributeReference>("input", duckdb::LogicalType::INTEGER, false);
    auto added = make<c::AttributeReference>("added", duckdb::LogicalType::VARCHAR, true);
    auto leaf = make<e::EmptyRelationExec>(make<c::LocalRelation>(Attributes{input}));
    auto grouped = make<e::CoalesceExec>(1, leaf);
    auto ordered = make<e::SortExec>(c::SortOrder::Ordering{make<c::SortOrder>(input, c::SortDirection::ascending())}, false, grouped);
    const auto schema = e::ScriptTransformationIOSchema::default_io_schema();
    auto hive_schema_fields = c::ScriptInputOutputSchema{};
    hive_schema_fields.input_serde_class = "missing.hive.InputSerDe";
    hive_schema_fields.output_serde_class = "missing.hive.OutputSerDe";
    hive_schema_fields.record_reader_class = "missing.hive.Reader";
    hive_schema_fields.record_writer_class = "missing.hive.Writer";
    hive_schema_fields.input_serde_props = {{"k", "first"}, {"k", "last"}};
    const auto hive_schema = e::ScriptTransformationIOSchema::apply(hive_schema_fields);
    auto metadata_only = make<Script>("", Attributes{}, leaf, hive_schema);
    check(metadata_only->ioschema() == hive_schema && metadata_only->ioschema().input_serde_props().size() == 2,
        "Hive constructor retains SerDe/reader/writer names and raw duplicate properties without loading or validating runtime classes");
    auto native_script = make<e::SparkScriptTransformationExec>("", Attributes{}, leaf, hive_schema);
    check(!metadata_only->fast_equals(*native_script), "Hive and Spark script nodes remain distinct concrete PP types with identical fields");
    const Attributes output{added, input, added};
    const std::string script("raw\0script", 10);
    auto plan = make<Script>(script, output, ordered, schema);
    check(plan->script() == script && plan->output() == output && plan->child() == ordered && plan->ioschema() == schema,
        "Hive script retains four source fields, raw script bytes and duplicate output identities without eager parsing or execution");
    check(plan->expressions().size() == 3 && plan->expressions()[0] == added && plan->expressions()[1] == input && plan->expressions()[2] == added &&
        plan->produced_attributes() == c::AttributeSet(added) && plan->references() == c::AttributeSet(input),
        "output attributes are expression fields; producedAttributes subtracts child input by ExprId and references retain overlap");
    check(bool(cast<c::SinglePartition>(plan->output_partitioning())) && plan->output_ordering().empty() &&
        bool(cast<c::UnspecifiedDistribution>(plan->required_child_distribution()[0])) && plan->required_child_ordering()[0].empty() && plan->metrics().empty(),
        "source forwards partitioning only, with default ordering, requirements and metrics");
    auto copy = cast<Script>(plan->clone());
    check(copy && copy->fast_equals(*plan) && copy->hash_code() == plan->hash_code() && copy->ioschema() == schema,
        "clone retains concrete type and four-field structural identity");
    auto changed_logical_schema = c::ScriptInputOutputSchema{}; changed_logical_schema.schema_less = true;
    check(!make<Script>("other", output, ordered, schema)->fast_equals(*plan) &&
        !make<Script>(script, Attributes{input, added, added}, ordered, schema)->fast_equals(*plan) &&
        !make<Script>(script, output, leaf, schema)->fast_equals(*plan) &&
        !make<Script>(script, output, ordered, e::ScriptTransformationIOSchema::apply(changed_logical_schema))->fast_equals(*plan),
        "each of script/output/child/ioschema independently participates in equality");
    auto replaced = cast<Script>(plan->with_new_children({leaf}));
    check(replaced && replaced->child() == leaf && replaced->script() == script && replaced->output() == output && replaced->ioschema() == schema &&
        bool(cast<c::UnknownPartitioning>(replaced->output_partitioning())), "child replacement rebuilds inherited properties and retains other fields");
    auto mapped = cast<Script>(plan->map_expressions([&](const c::Expression::Ptr &expression) -> c::Expression::Ptr {
        return expression == added ? c::Expression::Ptr(input) : expression;
    }));
    check(mapped && mapped->output() == Attributes{input, input, input} && mapped->produced_attributes().empty() && mapped->script() == script,
        "attribute expression rewriting preserves slot order and rebuilds produced attributes");
    rejects([&] { plan->map_expressions([&](const c::Expression::Ptr &) -> c::Expression::Ptr { return c::Literal::true_literal(); }); });
    auto empty = make<Script>("", Attributes{}, leaf, schema);
    check(empty->script().empty() && empty->output().empty() && empty->expressions().empty(), "empty script and output remain valid definition values");
    auto state = make<State>(); auto probe = make<Probe>("script child", e::SparkPlan::Children{}, e::SparkPlan::Expressions{}, state);
    auto mock = make<Script>("must not launch", Attributes{}, probe, schema);
    for (int attempt = 0; attempt < 2; ++attempt) {
        bool execution_mock = false;
        try { mock->execute(); } catch (const std::logic_error &error) {
            execution_mock = std::string(error.what()) == "BaseScriptTransformationExec execution is not implemented (definition-only translation)";
        }
        check(execution_mock && state->rows() == 0, "execution rejects before child execution, configuration/iterator/process creation or row serde");
        bool iterator_mock = false;
        try { mock->process_iterator({}, {}); } catch (const std::logic_error &error) {
            iterator_mock = std::string(error.what()) == "HiveScriptTransformationExec processIterator is not implemented (definition-only translation)";
        }
        check(iterator_mock, "public override rejects without constructing fake runtime domains or returning a successful empty iterator");
    }
}

void script_io_schema_definition() {
    using Schema = e::ScriptTransformationIOSchema;
    using Properties = Schema::Properties;
    static_assert(!std::is_same_v<Schema, c::ScriptInputOutputSchema> && !std::is_default_constructible_v<Schema>);
    static_assert(std::is_copy_constructible_v<Schema> && std::is_final_v<Schema>);
    static_assert(c::PlanningFieldTraits<c::QualifiedNative<Schema>>::allowed &&
        c::PlanningFieldTraits<c::QualifiedNative<Schema>>::graph_free);
    const auto &defaults = Schema::default_io_schema();
    check(&defaults == &Schema::default_io_schema() && defaults.input_row_format().empty() && defaults.output_row_format().empty() &&
        !defaults.input_serde_class() && !defaults.output_serde_class() && defaults.input_serde_props().empty() && defaults.output_serde_props().empty() &&
        !defaults.record_reader_class() && !defaults.record_writer_class() && !defaults.schema_less(), "defaultIOSchema has nine exact source defaults and stable value identity");
    const auto &format = Schema::default_format();
    check(format.size() == 3 && format.at("TOK_TABLEROWFORMATFIELD") == std::string(1, '\1') &&
        format.at("TOK_TABLEROWFORMATLINES") == "\n" && format.at("TOK_TABLEROWFORMATNULL") == "\\N",
        "source default format bytes are control-A, newline and backslash-N");
    const auto &input_defaults = defaults.input_row_format_map();
    check(input_defaults.entries().empty() && defaults.output_row_format_map().entries().empty() &&
        input_defaults.apply("TOK_TABLEROWFORMATFIELD") == std::string(1, '\1') && !input_defaults.get("TOK_TABLEROWFORMATFIELD") &&
        !input_defaults.contains("TOK_TABLEROWFORMATFIELD") && input_defaults.entries().empty(),
        "withDefault affects apply only and does not insert fallback entries or change get/contains/iteration");
    rejects([&] { input_defaults.apply("unknown"); });
    c::ScriptInputOutputSchema logical;
    logical.input_row_format = {{"TOK_TABLEROWFORMATFIELD", ","}, {"TOK_TABLEROWFORMATFIELD", "|"}, {"custom", "x"}};
    logical.output_row_format = {{"TOK_TABLEROWFORMATNULL", ""}};
    logical.input_serde_class = "input.Serde"; logical.output_serde_class = std::string();
    logical.input_serde_props = {{"key", "first"}, {"key", "second"}};
    logical.output_serde_props = {{"key", "output"}};
    logical.record_reader_class = "Reader"; logical.record_writer_class = "Writer"; logical.schema_less = true;
    auto schema = Schema::apply(logical);
    check(schema.input_row_format() == logical.input_row_format && schema.output_row_format() == logical.output_row_format &&
        schema.input_serde_class() == logical.input_serde_class && schema.output_serde_class() == logical.output_serde_class &&
        schema.input_serde_props() == logical.input_serde_props && schema.output_serde_props() == logical.output_serde_props &&
        schema.record_reader_class() == logical.record_reader_class && schema.record_writer_class() == logical.record_writer_class && schema.schema_less(),
        "logical-to-physical companion keeps all nine fields, duplicate sequences and Some(empty) metadata");
    check(schema.input_row_format_map().entries().size() == 2 && schema.input_row_format_map().apply("TOK_TABLEROWFORMATFIELD") == "|" &&
        schema.input_row_format_map().get("custom") == std::optional<std::string>("x") && schema.input_row_format_map().apply("custom") == "x" &&
        schema.input_row_format_map().apply("TOK_TABLEROWFORMATLINES") == "\n" && schema.output_row_format_map().get("TOK_TABLEROWFORMATNULL") == std::optional<std::string>("") &&
        schema.output_row_format_map().apply("TOK_TABLEROWFORMATNULL").empty(), "toMap is right biased, preserves explicit unknown keys and does not replace empty values with defaults");
    auto copied = schema;
    auto qualified = c::qualify_native(schema);
    check(copied == schema && copied.hash_code() == schema.hash_code() && qualified.get() == schema &&
        copied.input_row_format_map() == schema.input_row_format_map(), "copy/qualification retain raw-field equality and derived-map behavior");
    auto collapsed_logical = logical;
    collapsed_logical.input_row_format.erase(collapsed_logical.input_row_format.begin());
    auto collapsed = Schema::apply(collapsed_logical);
    check(collapsed.input_row_format_map() == schema.input_row_format_map() && collapsed != schema,
        "equal derived maps do not erase source sequence duplicates from case-class identity");
    auto verify_changed = [&](c::ScriptInputOutputSchema changed) { check(Schema::apply(changed) != schema, "each of the nine raw source fields participates in structural identity"); };
    auto changed = logical; changed.input_row_format.push_back({"extra", "input"}); verify_changed(changed);
    changed = logical; changed.output_row_format.push_back({"extra", "output"}); verify_changed(changed);
    changed = logical; changed.input_serde_class.reset(); verify_changed(changed);
    changed = logical; changed.output_serde_class.reset(); verify_changed(changed);
    changed = logical; changed.input_serde_props.clear(); verify_changed(changed);
    changed = logical; changed.output_serde_props.clear(); verify_changed(changed);
    changed = logical; changed.record_reader_class.reset(); verify_changed(changed);
    changed = logical; changed.record_writer_class.reset(); verify_changed(changed);
    changed = logical; changed.schema_less = false; verify_changed(changed);
    logical.input_row_format[1].second = "mutated"; logical.input_serde_props.clear();
    check(schema.input_row_format()[1].second == "|" && schema.input_serde_props().size() == 2 &&
        schema.input_row_format_map().apply("TOK_TABLEROWFORMATFIELD") == "|", "physical schema owns its input snapshot and is not an alias of the mutable native logical descriptor");
}
// Fixed JoinCodegenSupport.scala supplies these protected method types. Context
// and ExprCode are nominal runtime domains; never fabricate a null context to
// invoke mock code-generation bodies in a definition test.
class JoinCodegenDefinitionProbe : public e::joins::JoinCodegenSupportNode<e::joins::BaseJoinExec> {
public:
    using JoinCodegenSupport::get_join_condition;
    using JoinCodegenSupport::gen_one_side_join_vars;
};
void join_codegen_support_definition() {
    using Role = e::joins::JoinCodegenSupport;
    using Node = e::joins::JoinCodegenSupportNode<e::joins::BaseJoinExec>;
    using Probe = JoinCodegenDefinitionProbe;
    using Context = e::CodegenSupport::Context;
    using Codes = e::CodegenSupport::ExprCodes;
    using Plan = e::SparkPlan::Ptr;
    static_assert(std::is_abstract_v<Role> && std::is_abstract_v<Node>);
    static_assert(std::is_base_of_v<e::CodegenSupport, Role> && std::is_base_of_v<e::joins::BaseJoinExec, Node>);
    static_assert(std::is_convertible_v<const Node *, const e::SparkPlan *> &&
        std::is_convertible_v<const Node *, const e::PlanningHeapObject *> &&
        std::is_convertible_v<const Node *, const e::CodegenSupport *>);
    static_assert(!std::is_constructible_v<Role> && !std::is_copy_constructible_v<Role>);
    static_assert(std::is_same_v<decltype(std::declval<const Probe &>().get_join_condition(
        std::declval<Context &>(), std::declval<const Codes &>(), std::declval<Plan>(), std::declval<Plan>())),
        std::tuple<std::string, std::string, Codes>>);
    static_assert(std::is_same_v<decltype(std::declval<const Probe &>().get_join_condition(
        std::declval<Context &>(), std::declval<const Codes &>(), std::declval<Plan>(), std::declval<Plan>(),
        std::declval<std::optional<std::string>>())), std::tuple<std::string, std::string, Codes>>);
    static_assert(std::is_same_v<decltype(std::declval<const Probe &>().gen_one_side_join_vars(
        std::declval<Context &>(), std::declval<const std::string &>(), std::declval<Plan>(), bool{})), Codes>);
}

// Source GeneratePredicateHelper has a self type, not CodegenSupport inheritance.
// These checks expose only protected signatures; no codegen context/rows exist.
class PredicateCodegenDefinitionProbe : public e::GeneratePredicateHelperNode<e::CodegenSupportNode<e::UnaryExecNode>> {
public:
    using GeneratePredicateHelper::generate_predicate_code;
};
void generate_predicate_helper_definition() {
    using Role = e::GeneratePredicateHelper;
    using Node = e::GeneratePredicateHelperNode<e::CodegenSupportNode<e::UnaryExecNode>>;
    using Probe = PredicateCodegenDefinitionProbe;
    using Context = e::CodegenSupport::Context;
    using Codes = e::CodegenSupport::ExprCodes;
    using Attrs = e::SparkPlan::Attributes;
    using Exprs = e::SparkPlan::Expressions;
    using Ids = std::vector<c::ExprId>;
    static_assert(std::is_base_of_v<c::PredicateHelper, Role> && !std::is_base_of_v<e::CodegenSupport, Role>);
    static_assert(!std::is_base_of_v<e::SparkPlan, Role> && !std::is_copy_constructible_v<Role> && !std::is_constructible_v<Role>);
    static_assert(std::is_abstract_v<Node> && std::is_convertible_v<const Node *, const e::SparkPlan *> &&
        std::is_convertible_v<const Node *, const e::PlanningHeapObject *> &&
        std::is_convertible_v<const Node *, const e::CodegenSupport *> &&
        std::is_convertible_v<const Node *, const c::PredicateHelper *>);
    static_assert(std::is_same_v<decltype(std::declval<const Probe &>().generate_predicate_code(
        std::declval<Context &>(), std::declval<c::Expression::Ptr>(), std::declval<const Attrs &>(),
        std::declval<const Codes &>())), std::string>);
    static_assert(std::is_same_v<decltype(std::declval<const Probe &>().generate_predicate_code(
        std::declval<Context &>(), std::declval<const Attrs &>(), std::declval<const Codes &>(),
        std::declval<const Attrs &>(), std::declval<const Exprs &>(), std::declval<const Exprs &>(),
        std::declval<const Ids &>())), std::string>);
}

// Source CodeAndComment is not a case class: comments are retained by reference
// but deliberately excluded from equality/hash. Hash literals use Java 17's
// documented polynomial, including UTF-16 and 32-bit overflow boundaries.
void code_and_comment_definition() {
    using Code = c::codegen::CodeAndComment;
    using Text = Code::Text;
    static_assert(!std::is_final_v<Code> && !std::is_base_of_v<e::PlanningHeapObject, Code>);
    static_assert(std::is_same_v<decltype(std::declval<const Code &>().hash_code()), int32_t>);
    auto comments = std::make_shared<Code::CommentMap>();
    (*comments)[Text(u"key")] = Text(u"one");
    Code first(Text(u"abc"), comments), equal(Text(u"abc"), std::make_shared<Code::CommentMap>()),
        different(Text(u"abd"), comments), no_comments(Text(u"abc"), nullptr);
    check(first.equals(equal) && equal.equals(first) && first.equals(no_comments) && !first.equals(different) &&
        first.hash_code() == 96354 && first.hash_code() == equal.hash_code(), "code equality/hash use body alone, not comment identity or values");
    auto view = first.comment();
    (*comments)[Text(u"key")] = Text(u"two"); (*comments)[std::nullopt] = std::nullopt;
    check(view == comments && view->at(Text(u"key")) == Text(u"two") && !view->at(std::nullopt) &&
        !no_comments.comment() && first.equals(equal) && first.hash_code() == 96354,
        "readonly map view preserves live alias, nullable entries and null-map versus empty distinction");
    check(!first.equals(nullptr) && !first.equals(42) && !first.equals(u"abc"), "source default rejects null/non-code observations");
    struct View { virtual ~View() = default; };
    struct Derived final : Code, View { using Code::CodeAndComment; };
    auto derived = std::make_shared<Derived>(Text(u"abc"), nullptr);
    std::shared_ptr<View> observed = derived;
    check(first.equals(*derived) && first.equals(derived) && first.equals(observed) && first.equals(std::cref(*derived)),
        "source type-test default recognizes derived code through typed/polymorphic observations");
    const std::vector<std::pair<std::u16string, int32_t>> hashes{
        {u"", 0}, {u"a", 97}, {u"abc", 96354}, {u"Aa", 2112}, {u"BB", 2112},
        {u"zzzzzz", -685785664}, {u"\U0001F600", 1772899}, {std::u16string{char16_t(0xd800)}, 55296},
        {std::u16string{char16_t(0), u'a'}, 97}};
    for (const auto &entry : hashes) {
        Code code(Text(entry.first), nullptr);
        check(code.hash_code() == entry.second, "Java hash literal covers empty/ASCII/collision/overflow/surrogate/NUL code-unit cases");
    }
    Code null_body(std::nullopt, nullptr), another_null(std::nullopt, comments), empty_body(Text(u""), nullptr);
    check(null_body.equals(another_null) && !null_body.equals(empty_body), "null body is preserved and compared null-safely");
    rejects([&] { null_body.hash_code(); });
    // The source non-final val getter can be overridden by a subtype.
    struct OverrideBody final : Code {
        OverrideBody() : Code(Text(u"base"), nullptr) {}
        const Text &body() const override { return visible; }
        const Text visible = Text(u"abc");
    } override_body;
    check(first.equals(override_body) && override_body.hash_code() == 96354,
        "default equality/hash observe the source virtual body property");
}

void run() {
    code_and_comment_definition();
    generate_predicate_helper_definition();
    join_codegen_support_definition();
    sort_codegen_definition();
    deserialize_codegen_definition();
    serialize_from_object_definition();
    blocking_codegen_definition();
    input_rdd_codegen_definition();
    input_adapter_definition();
    whole_stage_codegen_definition();
    sample_definition();
    script_transformation_definition();
    hive_script_transformation_definition();
    debug_set_accumulator_definition();
    script_io_schema_definition();
    multi_result_definition();
    explain_only_definition();
    attach_distributed_sequence_definition();
    columnar_to_row_definition();
    row_to_columnar_definition();
    object_producer_definition();
    object_consumer_definition();
    supports_v1_write_definition();
    merge_rows_definition();
    append_columns_definition();
    append_columns_with_object_definition();
    map_partitions_definition();
    co_group_definition();
    map_groups_definition();
    auto child = make<Probe>("child"); auto root = make<Probe>("root", e::SparkPlan::Children{child});
    check(root->supports_row_based() && !root->supports_columnar() && !root->vector_types(), "fixed source mode defaults");
    check(bool(cast<c::UnknownPartitioning>(root->output_partitioning())) && root->output_partitioning()->num_partitions() == 0, "unknown partition count stays source zero, never SinglePartition");
    check(root->required_child_distribution().size() == 1 && bool(cast<c::UnspecifiedDistribution>(root->required_child_distribution()[0])) && root->required_child_ordering()[0].empty(), "source per-child unspecified requirements");
    root->prepare(); root->prepare(); root->execute(); root->execute();
    check(root->state()->prepares() == 1 && child->state()->prepares() == 1 && root->state()->rows() == 1, "idempotent preparation and cached doExecute");
    root->execute_columnar(); root->execute_columnar(); root->execute_broadcast<int>(); root->execute_broadcast<int>();
    check(root->state()->columnar() == 1 && root->state()->broadcast() == 1, "execution modes have independent LazyTry caches");
    rejects([&] { root->execute_broadcast<double>(); });
    auto failing = make<Probe>("failed"); failing->state()->fail_execute() = true;
    rejects([&] { failing->execute(); }); failing->state()->fail_execute() = false; rejects([&] { failing->execute(); });
    check(failing->state()->rows() == 1, "application execution failure is cached, not silently retried");
    auto fatal = make<Probe>("fatal"); fatal->state()->fatal_once() = true;
    rejects([&] { fatal->execute(); }); fatal->execute(); check(fatal->state()->rows() == 2, "allocation failure remains retryable under LazyTry contract");
    auto retry = make<Probe>("retry"); retry->state()->fail_prepare() = 1;
    rejects([&] { retry->execute(); }); retry->execute(); check(retry->state()->prepares() == 2 && retry->state()->rows() == 1, "prepare failure does not complete prepared state or execution cache");
    auto canonical = make<Probe>("canonical"); auto normalized = canonical->canonicalized();
    rejects([&] { normalized->execute(); }); rejects([&] { normalized->execute_columnar(); }); rejects([&] { normalized->execute_broadcast<int>(); });
    check(canonical->state()->rows() == 0 && canonical->state()->columnar() == 0 && canonical->state()->broadcast() == 0, "SPARK-21619 canonicalized plans never invoke execution callbacks");
    auto copied = root->clone(); copied->execute(); check(copied->id() != root->id() && root->state()->rows() == 2, "copy receives a fresh id and fresh execution cache");
    auto logical_root = make<c::OneRowRelation>(), logical_subtree = make<c::OneRowRelation>();
    auto grandchild = make<Probe>("grandchild"); auto boundary = make<Probe>("boundary", e::SparkPlan::Children{grandchild});
    auto sibling = make<Probe>("sibling"); auto ancestor = make<Probe>("ancestor", e::SparkPlan::Children{boundary, sibling});
    boundary->set_logical_link(logical_subtree); ancestor->set_logical_link(logical_root);
    check(ancestor->logical_link() == logical_root && sibling->logical_link() == logical_root && boundary->logical_link() == logical_subtree && grandchild->logical_link() == logical_subtree, "explicit logical subtree boundary stops inherited tag propagation");
    check(ancestor->clone()->logical_link() == logical_root, "ordinary copies retain logical-link tags");
    ancestor->cleanup_resources(); check(grandchild->state()->cleanups() == 1 && sibling->state()->cleanups() == 1, "default resource cleanup traverses children");
    auto sub_state = make<State>(); auto sub = make<SubqueryProbe>(make<Probe>("sub-input"), sub_state);
    auto expression = make<SubqueryExpression>(sub, sub_state);
    auto hosting = make<Probe>("host", e::SparkPlan::Children{}, e::SparkPlan::Expressions{expression});
    check(e::ExecSubqueryExpression::has_subquery(expression) && !e::ExecSubqueryExpression::has_subquery(c::Literal::true_literal()), "physical subquery type recognition");
    check(hosting->subqueries().size() == 1 && hosting->subqueries()[0] == sub, "QueryPlan discovers subtype PlanExpression<BaseSubqueryExec> in SparkPlan family");
    hosting->execute(); hosting->execute(); check(sub_state->prepares() == 1 && sub_state->updates() == 1 && hosting->state()->rows() == 1, "prepareSubqueries -> waitForSubqueries -> cached query; successful waits clear list");
    auto rewrite = hosting->transform_up_with_subqueries([&](const e::SparkPlan::Ptr &p) -> std::optional<e::SparkPlan::Ptr> {
        if (p->node_name() == "sub-input") return make<Probe>("rewritten"); return {};
    });
    check(rewrite->subqueries()[0]->children()[0]->node_name() == "rewritten", "subtype plan is rewritten through common QueryPlan traversal");
    rejects([&] { expression->with_new_plan_node(make<Probe>("wrong subtype")); });
    auto update_state = make<State>(); update_state->fail_update() = 1;
    auto update_sub = make<SubqueryProbe>(make<Probe>("update-input"), update_state);
    auto update = make<Probe>("update-host", e::SparkPlan::Children{}, e::SparkPlan::Expressions{make<SubqueryExpression>(update_sub, update_state)});
    rejects([&] { update->execute(); }); check(update->state()->rows() == 0, "subquery failure precedes doExecute cache");
    update->execute(); check(update_state->updates() == 2 && update->state()->rows() == 1, "failed wait retains pending list and can retry");
    auto prep_state = make<State>(); auto prep_sub = make<SubqueryProbe>(make<Probe>("prepare-input"), prep_state);
    auto prep = make<Probe>("prepare-host", e::SparkPlan::Children{}, e::SparkPlan::Expressions{make<SubqueryExpression>(prep_sub, prep_state)});
    prep->state()->fail_prepare() = 1; rejects([&] { prep->execute(); }); prep->execute();
    check(prep_state->prepares() == 1 && prep_state->updates() == 2, "source prepare failure retains and then appends subquery occurrences on retry");
    check(e::UnaryExecNode::unapply(root).has_value() && !e::UnaryExecNode::unapply(ancestor) && !e::UnaryExecNode::unapply(logical_root), "unary extractor is structural, not restricted to UnaryExecNode inheritance");
    auto empty = make<EmptyExec>();
    check(empty->produced_attributes().empty() && empty->required_child_distribution().empty() && empty->verbose_string_with_operator_id().find("Output: []") != std::string::npos, "leaf family source properties and formatted output");
}
void concurrent_lifecycle() {
    e::PlanningHeapHost host;
    auto concurrent = host.export_root([](e::PlanningOwnerAccess &) { return make<Probe>("concurrent"); });
    std::vector<std::future<void>> executions;
    for (int i = 0; i < 12; ++i) executions.push_back(std::async(std::launch::async, [&] { host.invoke([&](e::PlanningOwnerAccess &access) { access.borrow(concurrent)->execute(); }); }));
    for (auto &execution : executions) execution.get();
    host.invoke([&](e::PlanningOwnerAccess &access) {
        auto plan = access.borrow(concurrent);
        check(plan->state()->prepares() == 1 && plan->state()->rows() == 1, "concurrent preparation and execution initialize once");
    });
    concurrent.reset(); host.collect(); host.close();
}

}

TEST(SparkPlan, TreeAndExecution) {
    lemo::test::physical::owner_run(run);
}

TEST(SparkPlan, CodegenSupport) {
    lemo::test::physical::owner_run(codegen_support_definition);
}

TEST(SparkPlan, InputAdapterLifetimes) {
    input_adapter_lifetimes();
}

TEST(SparkPlan, ConcurrentLifecycle) {
    concurrent_lifecycle();
}

TEST(SparkPlan, InputAdapterDefinition) {
    lemo::test::physical::owner_run(input_adapter_definition);
}

int main(int argc, char **argv) {
    lemo::test::initialize_planner_conf();
    lemo::test::initialize_googletest(argc, argv);
    if (argc == 2) {
        const std::string mode = argv[1];
        if (mode == "--broadcast-cache") {
            testing::GTEST_FLAG(filter) = "SparkPlan.InputAdapterDefinition:SparkPlan.InputAdapterLifetimes";
        } else {
            return 1;
        }
    } else if (argc != 1) {
        return 1;
    } else if (testing::GTEST_FLAG(filter) == "*") {
        testing::GTEST_FLAG(filter) = "*-SparkPlan.InputAdapterDefinition";
    }
    return RUN_ALL_TESTS();
}
