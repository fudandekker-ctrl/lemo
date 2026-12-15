#include "gtest_runner.hpp"
#include "../../../../tests/planning_fixture.hpp"
#include "../../../query/execution/tests/managed_physical_fixture.hpp"
#include "../../../query/catalyst/tests/planner_conf_fixture.hpp"
#include "lemo/spark_task/empty_relation.hpp"
#include "lemo/spark_task/region.hpp"
#include <duckdb.hpp>
#include "lemo/native_planning/fragment_compilation.hpp"
#include "lemo/execution/spark_planner.hpp"
#include "lemo/execution/basic_physical_operators.hpp"
#include "lemo/execution/limit.hpp"
#include "lemo/execution/exchange/ensure_requirements.hpp"
#include "lemo/execution/exchange/validate_requirements.hpp"
#include "lemo/execution/adaptive/logical_query_stage.hpp"
#include "lemo/catalyst/plans/logical/empty_relation.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include "lemo/catalyst/analysis/unresolved_attribute.hpp"
#include "lemo/catalyst/expressions/scalar_subquery.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/expressions/null_expressions.hpp"
#include <duckdb/parser/statement/logical_plan_statement.hpp>
#include <duckdb/planner/operator/logical_empty_result.hpp>
#include <iostream>

// Fixed Spark 4.0.1 / 29434ea766b0fc3c3bf6eaadb43a8f931133649e:
// EmptyRelation.scala, EmptyRelationExec.scala, SparkStrategies.scala:1015,
// AdaptiveQueryExecSuite empty-relation cases (inspected, not executed).
// DuckDB 2.0.0 LogicalEmptyResult -> PhysicalEmptyResult owns empty execution.
// No AQE transition, emptyRDD partition expansion or driver collection is faked.
namespace {
namespace c = lemo::catalyst;
namespace e = lemo::execution;
namespace d = duckdb;
using lemo::test::planning_node;
using lemo::test::planning_cast;
using LP = c::LogicalPlan::Ptr;
using PP = e::SparkPlan::Ptr;
using Attrs = c::LogicalPlan::Attributes;
void check(bool ok, const char *message) { if (!ok) throw std::runtime_error(message); }
template<class F> void rejects(F action, const char *text) {
    try { action(); } catch (const std::exception &error) {
        if (std::string(error.what()).find(text) != std::string::npos) return;
        throw;
    }
    throw std::runtime_error("expected explicit empty-relation rejection");
}
// Mutable metadata is deliberately confined to this fixture to distinguish the
// source def output delegation from val outputOrdering/isStreaming snapshots
// and the physical output frozen at construction. It never reads or computes data.
class MetadataState final:public e::PlanningHeapObject {
    using Output=c::FieldCodec<Attrs>::Stored;
    using Order=c::FieldCodec<c::SortOrder::Ordering>::Stored;
    struct GCArgs{std::tuple<Output,Order> fields;};friend struct c::NodeFactory<MetadataState>;
    static GCArgs prepare(e::PlanningOwnerAccess &access){return {{c::FieldCodec<Attrs>::store(access,{}),c::FieldCodec<c::SortOrder::Ordering>::store(access,{})}};}
public:
    MetadataState(e::PlanningOwnerAccess &access,GCArgs &&args)noexcept:PlanningHeapObject(access),fields_(std::move(args.fields)){}
    Attrs output()const{auto access=c::CurrentAccess::get();return c::FieldRead<Output>::read(access,fields_.get<0>());}
    c::SortOrder::Ordering ordering()const{auto access=c::CurrentAccess::get();return c::FieldRead<Order>::read(access,fields_.get<1>());}
    void set_output(Attrs values)const{auto access=c::CurrentAccess::get();fields_.get<0>()=c::FieldCodec<Attrs>::store(access,std::move(values));}
    void set_ordering(c::SortOrder::Ordering values)const{auto access=c::CurrentAccess::get();fields_.get<1>()=c::FieldCodec<c::SortOrder::Ordering>::store(access,std::move(values));}
    mutable bool streaming=false;
    mutable int output_reads=0,stats_reads=0;
    void Trace(cppgc::Visitor *visitor)const override{PlanningHeapObject::Trace(visitor);fields_.Trace(visitor);}
private:mutable c::PlanningFields<Output,Order> fields_;
};
class Original final : public c::LeafNode {
    struct GCArgs{PreparedOrigin origin;PreparedChildren children;std::tuple<cppgc::Member<const MetadataState>,int> fields;};friend struct c::NodeFactory<Original>;
    static GCArgs prepare(e::PlanningOwnerAccess &access,e::PlanningBorrow<const MetadataState> state,int label){return {capture_origin(),prepare_children(access,{}),{access.member(state),label}};}
    auto state()const{auto access=c::CurrentAccess::get();return access.local(fields_.get<0>());}
    int label()const{return fields_.get<1>();}
public:
    Original(e::PlanningOwnerAccess &access,GCArgs &&args)noexcept:LeafNode(access,std::move(args.origin),std::move(args.children)),fields_(std::move(args.fields)){}
    Attributes output() const override { ++state()->output_reads; return state()->output(); }
    bool is_streaming() const override { return state()->streaming; }
    c::SortOrder::Ordering output_ordering() const override { return state()->ordering(); }
    c::Statistics compute_stats(const c::StatisticsOptions &) const override { ++state()->stats_reads; throw std::logic_error("eliminated plan statistics must not be consulted"); }
    std::string node_name() const override { return "EliminatedMetadataFixture"; }
    std::string arg_string(int32_t) const override { return std::to_string(label()); }
    std::string code_arguments() const override { return std::to_string(label()); }
    JsonFields json_fields() const override { return {}; }
    void Trace(cppgc::Visitor *visitor)const override{LeafNode::Trace(visitor);fields_.Trace(visitor);}
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children children) const override { check(children.empty(), "metadata fixture is a leaf"); return planning_node<Original>(state(),label()); }
    Ptr copy_with_expressions(Expressions expressions) const override { check(expressions.empty(), "metadata fixture has no expression fields"); return copy_with_children({}); }
    bool same_parameters(const LogicalPlan &plan) const override { return label() == static_cast<const Original &>(plan).label(); }
    size_t parameter_hash() const override { return std::hash<int>{}(label()); }
private:c::PlanningFields<cppgc::Member<const MetadataState>,int> fields_;
};
class Planner final : public e::SparkPlanner {
    struct GCArgs{};friend struct c::NodeFactory<Planner>;static GCArgs prepare(e::PlanningOwnerAccess &){return {};}
public:
    Planner(e::PlanningOwnerAccess &access,GCArgs &&)noexcept:SparkPlanner(access){}
    std::vector<StrategyPtr> strategies() const override { return {planning_node<e::BasicOperators>()}; }
};
auto attribute(const std::string &name, d::LogicalType type = d::LogicalType::INTEGER) {
    return planning_node<c::AttributeReference>(name,type);
}
auto execute(d::Connection &connection, d::unique_ptr<d::LogicalOperator> plan) {
    plan->ResolveOperatorTypes(); auto result = connection.Query(d::make_uniq<d::LogicalPlanStatement>(std::move(plan)));
    result->Complete(); if (result->HasError()) result->ThrowError(); return result;
}
void metadata_and_planning() {
    auto a = attribute("a"); auto b = attribute("b",d::LogicalType::VARCHAR);
    auto state = planning_node<MetadataState>(); state->set_output({a,b}); state->streaming = true;
    auto order = planning_node<c::SortOrder>(a,c::SortDirection::descending()); state->set_ordering({order});
    auto original = planning_node<Original>(state,1);
    auto logical = planning_node<c::EmptyRelation>(original);
    check(logical->logical() == original && logical->children().empty() && logical->expressions().empty() &&
        logical->output() == state->output() && logical->output_ordering() == state->ordering() && logical->is_streaming(), "EmptyRelation keeps provenance outside children/expressions and snapshots ordering/streaming");
    const auto stats = logical->stats({});
    check(stats.size_in_bytes == 0 && stats.row_count == c::BigInt(0) && logical->max_rows() == 0 && logical->max_rows_per_partition() == 0 &&
        state->stats_reads == 0,"empty logical bounds/statistics are exact zero without consulting retained LP");
    auto planner = planning_node<Planner>();
    check(planning_node<e::BasicOperators>()->apply(original).empty(),"original metadata LP deliberately has no planning strategy");
    auto physical = planning_cast<const e::EmptyRelationExec>(planner->plan(logical).next());
    check(physical && physical->logical() == original && physical->logical_link() == logical && physical->output() == Attrs({a,b}) &&
        physical->children().empty() && physical->expressions().empty(),"real BasicOperators plans EmptyRelation directly without planning provenance");
    check(dynamic_cast<const c::UnknownPartitioning *>(&*physical->output_partitioning()) && physical->output_partitioning()->num_partitions() == 0 &&
        physical->output_ordering().empty() && physical->required_child_distribution().empty() &&
        planning_node<e::exchange::EnsureRequirements>()->apply(physical) == physical && e::exchange::ValidateRequirements::validate(*physical),"physical empty node remains Unknown0 with no sort/Gather promise");
    auto logical_copy = planning_cast<const c::EmptyRelation>(logical->clone());
    auto copy = planning_cast<const e::EmptyRelationExec>(physical->clone());
    check(logical_copy && logical_copy->logical() == original && logical_copy->fast_equals(*logical) && logical_copy->hash_code() == logical->hash_code(),"logical clone retains non-child provenance");
    check(copy && copy->logical() == original && copy->fast_equals(*physical) && copy->hash_code() == physical->hash_code() && copy->id() != physical->id(),"physical clone retains source fields with a fresh lifecycle");
    auto other_original = planning_node<Original>(state,2); auto other = planning_node<e::EmptyRelationExec>(other_original);
    check(!physical->fast_equals(*other) && physical->same_result(*other),"canonical empty identity drops eliminated provenance but retains output schema");
    auto canonical = planning_cast<const e::EmptyRelationExec>(physical->canonicalized());
    check(canonical && dynamic_cast<const c::LocalRelation *>(&*canonical->logical()),"canonical provenance becomes a normalized empty LocalRelation");
    auto changed_type = planning_node<e::EmptyRelationExec>(planning_node<c::LocalRelation>(Attrs{attribute("different",d::LogicalType::BIGINT)}));
    check(!physical->same_result(*changed_type),"canonical empty identity retains output width and native types");
    state->set_output({b}); state->set_ordering({}); state->streaming = false;
    check(logical->output() == Attrs{b} && logical->output_ordering() == c::SortOrder::Ordering{order} && logical->is_streaming() &&
        physical->output() == Attrs({a,b}),"logical output delegates dynamically while original ordering/streaming and physical output remain frozen");
    const auto before_reads = state->output_reads;
    auto native = lemo::compile_native_empty_relation(*physical,d::TableIndex(100));
    check(state->output_reads == before_reads && native->children.empty() && native->types.size() == 2 &&
        native->types[0] == d::LogicalType::INTEGER && native->types[1] == d::LogicalType::VARCHAR,
        "native compiler consumes frozen PP schema without rereading original logical output");
    rejects([&] { physical->execute(); },"native RDD backend unavailable");
    rejects([&] { physical->execute_columnar(); },"native RDD backend unavailable");
}
void native_empty_and_failures() {
    d::DuckDB db(nullptr); d::Connection connection(db);
    auto a = attribute("a"); auto v = attribute("v",d::LogicalType::VARCHAR);
    auto original = planning_node<c::LocalRelation>(Attrs{a,v}); auto empty = planning_node<c::EmptyRelation>(original);
    auto planner = planning_node<Planner>();
    auto physical = planning_cast<const e::EmptyRelationExec>(planner->plan(empty).next());
    auto native = lemo::compile_native_empty_relation(*physical,d::TableIndex(51));
    auto *empty_native = dynamic_cast<d::LogicalEmptyResult *>(native.get());
    check(empty_native && empty_native->GetColumnBindings() == d::vector<d::ColumnBinding>{
        {d::TableIndex(51),d::ProjectionIndex(0)},{d::TableIndex(51),d::ProjectionIndex(1)}},"typed native empty columns use supplied Task table index and exact positions");
    auto result = execute(connection,std::move(native));
    check(result->RowCount() == 0 && result->ColumnCount() == 2 && result->GetTypes()[0] == d::LogicalType::INTEGER && result->GetTypes()[1] == d::LogicalType::VARCHAR,"real DuckDB empty source returns typed zero rows");
    lemo::NativeLogicalPlan encoded;
    encoded.root=lemo::compile_native_empty_relation(*physical,d::TableIndex(53));
    encoded.names={"a","v"};encoded.types={d::LogicalType::INTEGER,d::LogicalType::VARCHAR};
    auto fragment=lemo::serialize_native_fragment(connection,encoded);
    check(fragment.partitioning && fragment.partitioning->scope==lemo::NativePartitionScope::RowLocal,
        "intrinsic empty source incorrectly requires a complete Single Task");
    auto restored=execute(connection,lemo::restore_native_fragment(connection,fragment,{}));
    check(restored->RowCount()==0 && restored->ColumnCount()==2,
        "empty fragment restore lost its partition-independent zero-row contract");
    auto zero_columns=planning_node<e::EmptyRelationExec>(planning_node<c::LocalRelation>(Attrs{}));
    auto zero = execute(connection,lemo::compile_native_empty_relation(*zero_columns,d::TableIndex(52)));
    check(zero->RowCount() == 0 && zero->ColumnCount() == 0,"native empty result supports zero columns without introducing a dummy field or phantom row");
    auto alias = planning_node<c::Alias>(v,"renamed");
    auto project = planning_node<c::Project>(c::Project::ProjectList{alias,a},empty);
    auto filter = planning_node<c::Filter>(planning_node<c::IsNotNull>(alias->to_attribute()),project);
    auto limit = planning_node<c::LocalLimit>(planning_node<c::Literal>(d::Value::INTEGER(3)),filter);
    auto consumer = planner->plan(limit).next();
    e::PlanningBorrow<const e::EmptyRelationExec> boundary;
    consumer->foreach([&](const PP &node) { if (auto found=planning_cast<const e::EmptyRelationExec>(node)) boundary=found; });
    uint64_t index=1000; int builds=0;
    lemo::NativeTaskRegionOptions options; options.allocate_index=[&] { return d::TableIndex(index++); };
    lemo::NativeTaskInputBinding binding{boundary,[&](d::Connection &,const lemo::NativeTaskIndexAllocator &allocate) { ++builds; return lemo::compile_native_empty_relation(*boundary,allocate()); }};
    auto tree = lemo::compile_native_task_region(connection,consumer,{binding},options);
    auto *cursor=tree.get();
    for (auto kind : {d::LogicalOperatorType::LOGICAL_PROJECTION,d::LogicalOperatorType::LOGICAL_LIMIT,
            d::LogicalOperatorType::LOGICAL_FILTER,d::LogicalOperatorType::LOGICAL_PROJECTION}) {
        check(cursor->type==kind && cursor->children.size()==1,"empty Project/Filter/LocalLimit remains a continuous native Task tree");cursor=cursor->children[0].get();
    }
    check(cursor->type==d::LogicalOperatorType::LOGICAL_EMPTY_RESULT && builds==1,"native region builds one selected empty source");
    auto consumed=execute(connection,std::move(tree));check(consumed->RowCount()==0 && consumed->ColumnCount()==2,"DuckDB evaluates complete empty consumer pipeline without input reads");
    // EmptyResult inherits an empty GetTableIndex(), even though it retains
    // real column bindings. External binder indexes must still be registered.
    lemo::NativeTaskInputBinding external{physical,[&](d::Connection &,const lemo::NativeTaskIndexAllocator &) {
        return lemo::compile_native_empty_relation(*physical,d::TableIndex(71));
    }};
    lemo::NativeTaskRegionOptions external_options;
    external_options.allocate_index=[] { return d::TableIndex(71); };
    rejects([&] { lemo::compile_native_task_region(connection,physical,{external},external_options); },"colliding index");
    external_options.allocate_index=[] { return d::TableIndex(72); };
    auto admitted=execute(connection,lemo::compile_native_task_region(connection,physical,{external},external_options));
    check(admitted->RowCount()==0 && admitted->ColumnCount()==2,"fresh external EmptyResult bindings are admitted without treating repeated columns as duplicate indexes");
    auto collision_options=options;
    collision_options.allocate_index=[] { return d::TableIndex(71); };
    rejects([&] { lemo::compile_native_task_region(connection,physical,{external},collision_options); },"colliding index");
    auto state = planning_node<MetadataState>(); state->set_output({c::UnresolvedAttribute::quoted("missing")});
    auto unresolved=planning_node<e::EmptyRelationExec>(planning_node<Original>(state,3));
    rejects([&] { lemo::compile_native_empty_relation(*unresolved,d::TableIndex(100)); },"resolved output");
    state=planning_node<MetadataState>();state->set_output({c::AttributePtr{}});
    auto null_attribute=planning_node<e::EmptyRelationExec>(planning_node<Original>(state,4));
    rejects([&] { lemo::compile_native_empty_relation(*null_attribute,d::TableIndex(100)); },"resolved output");
    rejects([&] { auto invalid=planning_node<e::EmptyRelationExec>(LP{}); },"eliminated logical plan");
    rejects([&] { auto invalid=planning_node<c::EmptyRelation>(LP{}); },"logical plan");
}
void hidden_stage_guard() {
    auto a=attribute("a");auto source=planning_node<c::LocalRelation>(Attrs{a});
    auto physical=planning_node<e::EmptyRelationExec>(source);
    physical->set_logical_link(source);
    auto stage=planning_node<e::adaptive::LogicalQueryStage>(source,physical);
    auto wrapped=planning_node<c::EmptyRelation>(planning_node<c::EmptyRelation>(stage));
    for (LP candidate : std::vector<LP>{stage,wrapped}) {
        rejects([&] { physical->set_logical_link(candidate); },"AQE query ownership adapter");
        check(physical->logical_link()==source,"guard rejects before modifying logical tags");
    }
    auto scalar=planning_node<c::ScalarSubquery>(wrapped);
    auto expression_parent=planning_node<c::Project>(c::Project::ProjectList{planning_node<c::Alias>(scalar,"hidden")},source);
    rejects([&] { physical->set_logical_link(expression_parent); },"AQE query ownership adapter");
    check(physical->logical_link()==source,"stage hidden in scalar subquery and nested EmptyRelation cannot bypass lifecycle guard");
    auto planner=planning_node<Planner>();
    rejects([&] { planner->plan(wrapped).next(); },"AQE query ownership adapter");
}
} // namespace

TEST(SparkNativeEmptyRelation, MetadataAndPlanning) {
    lemo::test::physical::owner_run([] {
        metadata_and_planning();
    });
}

TEST(SparkNativeEmptyRelation, NativeEmptyAndFailures) {
    lemo::test::physical::owner_run([] {
        native_empty_and_failures();
    });
}

TEST(SparkNativeEmptyRelation, HiddenStageGuard) {
    lemo::test::physical::owner_run([] {
        hidden_stage_guard();
    });
}

int main(int argc, char **argv) {
    lemo::test::initialize_planner_conf();
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
