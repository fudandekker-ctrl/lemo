#include "cspark/spark_task/empty_relation.hpp"
#include "cspark/spark_task/region.hpp"
#include "cspark/execution/spark_planner.hpp"
#include "cspark/execution/basic_physical_operators.hpp"
#include "cspark/execution/limit.hpp"
#include "cspark/execution/exchange/ensure_requirements.hpp"
#include "cspark/execution/exchange/validate_requirements.hpp"
#include "cspark/execution/adaptive/logical_query_stage.hpp"
#include "cspark/catalyst/plans/logical/empty_relation.hpp"
#include "cspark/catalyst/plans/logical/local_relation.hpp"
#include "cspark/catalyst/analysis/unresolved_attribute.hpp"
#include "cspark/catalyst/expressions/scalar_subquery.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include "cspark/catalyst/expressions/null_expressions.hpp"
#include <duckdb/parser/statement/logical_plan_statement.hpp>
#include <duckdb/planner/operator/logical_empty_result.hpp>
#include <iostream>

// Fixed Spark 4.0.1 / 29434ea766b0fc3c3bf6eaadb43a8f931133649e:
// EmptyRelation.scala, EmptyRelationExec.scala, SparkStrategies.scala:1015,
// AdaptiveQueryExecSuite empty-relation cases (inspected, not executed).
// DuckDB 2.0.0 LogicalEmptyResult -> PhysicalEmptyResult owns empty execution.
// No AQE transition, emptyRDD partition expansion or driver collection is faked.
namespace {
namespace c = cspark::catalyst;
namespace e = cspark::execution;
namespace d = duckdb;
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
struct MetadataState {
    Attrs output;
    c::SortOrder::Ordering ordering;
    bool streaming = false;
    int output_reads = 0, stats_reads = 0;
};
class Original final : public c::LeafNode {
public:
    Original(std::shared_ptr<MetadataState> state, int label) : state_(std::move(state)), label_(label) {}
    Attributes output() const override { ++state_->output_reads; return state_->output; }
    bool is_streaming() const override { return state_->streaming; }
    c::SortOrder::Ordering output_ordering() const override { return state_->ordering; }
    c::Statistics compute_stats(const c::StatisticsOptions &) const override { ++state_->stats_reads; throw std::logic_error("eliminated plan statistics must not be consulted"); }
    std::string node_name() const override { return "EliminatedMetadataFixture"; }
    std::string arg_string(size_t) const override { return std::to_string(label_); }
    std::string code_arguments() const override { return std::to_string(label_); }
    JsonFields json_fields() const override { return {}; }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children children) const override { check(children.empty(), "metadata fixture is a leaf"); return std::make_shared<Original>(state_,label_); }
    Ptr copy_with_expressions(Expressions expressions) const override { check(expressions.empty(), "metadata fixture has no expression fields"); return copy_with_children({}); }
    bool same_parameters(const LogicalPlan &plan) const override { return label_ == static_cast<const Original &>(plan).label_; }
    size_t parameter_hash() const override { return std::hash<int>{}(label_); }
private:
    const std::shared_ptr<MetadataState> state_;
    const int label_;
};
class Planner final : public e::SparkPlanner {
public:
    std::vector<StrategyPtr> strategies() const override { return {std::make_shared<e::BasicOperators>()}; }
};
auto attribute(const std::string &name, d::LogicalType type = d::LogicalType::INTEGER) {
    return std::make_shared<c::AttributeReference>(name,type);
}
auto execute(d::Connection &connection, d::unique_ptr<d::LogicalOperator> plan) {
    plan->ResolveOperatorTypes(); auto result = connection.Query(d::make_uniq<d::LogicalPlanStatement>(std::move(plan)));
    result->Complete(); if (result->HasError()) result->ThrowError(); return result;
}
void metadata_and_planning() {
    auto a = attribute("a"); auto b = attribute("b",d::LogicalType::VARCHAR);
    auto state = std::make_shared<MetadataState>(); state->output = {a,b}; state->streaming = true;
    auto order = std::make_shared<c::SortOrder>(a,c::SortDirection::descending()); state->ordering = {order};
    auto original = std::make_shared<Original>(state,1);
    auto logical = std::make_shared<c::EmptyRelation>(original);
    check(logical->logical() == original && logical->children().empty() && logical->expressions().empty() &&
        logical->output() == state->output && logical->output_ordering() == state->ordering && logical->is_streaming(), "EmptyRelation keeps provenance outside children/expressions and snapshots ordering/streaming");
    const auto stats = logical->stats({});
    check(stats.size_in_bytes == 0 && stats.row_count == c::BigInt(0) && logical->max_rows() == 0 && logical->max_rows_per_partition() == 0 &&
        state->stats_reads == 0,"empty logical bounds/statistics are exact zero without consulting retained LP");
    auto planner = std::make_shared<Planner>();
    check(e::BasicOperators().apply(original).empty(),"original metadata LP deliberately has no planning strategy");
    auto physical = std::dynamic_pointer_cast<const e::EmptyRelationExec>(planner->plan(logical).next());
    check(physical && physical->logical() == original && physical->logical_link() == logical && physical->output() == Attrs({a,b}) &&
        physical->children().empty() && physical->expressions().empty(),"real BasicOperators plans EmptyRelation directly without planning provenance");
    check(dynamic_cast<const c::UnknownPartitioning *>(physical->output_partitioning().get()) && physical->output_partitioning()->num_partitions() == 0 &&
        physical->output_ordering().empty() && physical->required_child_distribution().empty() &&
        e::exchange::EnsureRequirements().apply(physical) == physical && e::exchange::ValidateRequirements::validate(*physical),"physical empty node remains Unknown0 with no sort/Gather promise");
    auto logical_copy = std::dynamic_pointer_cast<const c::EmptyRelation>(logical->clone());
    auto copy = std::dynamic_pointer_cast<const e::EmptyRelationExec>(physical->clone());
    check(logical_copy && logical_copy->logical() == original && logical_copy->fast_equals(*logical) && logical_copy->hash_code() == logical->hash_code(),"logical clone retains non-child provenance");
    check(copy && copy->logical() == original && copy->fast_equals(*physical) && copy->hash_code() == physical->hash_code() && copy->id() != physical->id(),"physical clone retains source fields with a fresh lifecycle");
    auto other_original = std::make_shared<Original>(state,2); auto other = std::make_shared<e::EmptyRelationExec>(other_original);
    check(!physical->fast_equals(*other) && physical->same_result(*other),"canonical empty identity drops eliminated provenance but retains output schema");
    auto canonical = std::dynamic_pointer_cast<const e::EmptyRelationExec>(physical->canonicalized());
    check(canonical && dynamic_cast<const c::LocalRelation *>(canonical->logical().get()),"canonical provenance becomes a normalized empty LocalRelation");
    auto changed_type = std::make_shared<e::EmptyRelationExec>(std::make_shared<c::LocalRelation>(Attrs{attribute("different",d::LogicalType::BIGINT)}));
    check(!physical->same_result(*changed_type),"canonical empty identity retains output width and native types");
    state->output = {b}; state->ordering.clear(); state->streaming = false;
    check(logical->output() == Attrs{b} && logical->output_ordering() == c::SortOrder::Ordering{order} && logical->is_streaming() &&
        physical->output() == Attrs({a,b}),"logical output delegates dynamically while original ordering/streaming and physical output remain frozen");
    const auto before_reads = state->output_reads;
    auto native = cspark::compile_native_empty_relation(*physical,d::TableIndex(100));
    check(state->output_reads == before_reads && native->children.empty() && native->types.size() == 2 &&
        native->types[0] == d::LogicalType::INTEGER && native->types[1] == d::LogicalType::VARCHAR,
        "native compiler consumes frozen PP schema without rereading original logical output");
    rejects([&] { physical->execute(); },"distributed empty RDD");
    rejects([&] { physical->execute_columnar(); },"distributed empty RDD");
}
void native_empty_and_failures() {
    d::DuckDB db(nullptr); d::Connection connection(db);
    auto a = attribute("a"); auto v = attribute("v",d::LogicalType::VARCHAR);
    auto original = std::make_shared<c::LocalRelation>(Attrs{a,v}); auto empty = std::make_shared<c::EmptyRelation>(original);
    auto planner = std::make_shared<Planner>();
    auto physical = std::dynamic_pointer_cast<const e::EmptyRelationExec>(planner->plan(empty).next());
    auto native = cspark::compile_native_empty_relation(*physical,d::TableIndex(51));
    auto *empty_native = dynamic_cast<d::LogicalEmptyResult *>(native.get());
    check(empty_native && empty_native->GetColumnBindings() == d::vector<d::ColumnBinding>{
        {d::TableIndex(51),d::ProjectionIndex(0)},{d::TableIndex(51),d::ProjectionIndex(1)}},"typed native empty columns use supplied Task table index and exact positions");
    auto result = execute(connection,std::move(native));
    check(result->RowCount() == 0 && result->ColumnCount() == 2 && result->GetTypes()[0] == d::LogicalType::INTEGER && result->GetTypes()[1] == d::LogicalType::VARCHAR,"real DuckDB empty source returns typed zero rows");
    e::EmptyRelationExec zero_columns(std::make_shared<c::LocalRelation>(Attrs{}));
    auto zero = execute(connection,cspark::compile_native_empty_relation(zero_columns,d::TableIndex(52)));
    check(zero->RowCount() == 0 && zero->ColumnCount() == 0,"native empty result supports zero columns without introducing a dummy field or phantom row");
    auto alias = std::make_shared<c::Alias>(v,"renamed");
    auto project = std::make_shared<c::Project>(c::Project::ProjectList{alias,a},empty);
    auto filter = std::make_shared<c::Filter>(std::make_shared<c::IsNotNull>(alias->to_attribute()),project);
    auto limit = std::make_shared<c::LocalLimit>(std::make_shared<c::Literal>(d::Value::INTEGER(3)),filter);
    auto consumer = planner->plan(limit).next();
    std::shared_ptr<const e::EmptyRelationExec> boundary;
    consumer->foreach([&](const PP &node) { if (auto found=std::dynamic_pointer_cast<const e::EmptyRelationExec>(node)) boundary=found; });
    uint64_t index=1000; int builds=0;
    cspark::NativeTaskRegionOptions options; options.allocate_index=[&] { return d::TableIndex(index++); };
    cspark::NativeTaskInputBinding binding{boundary,[&](d::Connection &,const cspark::NativeTaskIndexAllocator &allocate) { ++builds; return cspark::compile_native_empty_relation(*boundary,allocate()); }};
    auto tree = cspark::compile_native_task_region(connection,consumer,{binding},options);
    auto *cursor=tree.get();
    for (auto kind : {d::LogicalOperatorType::LOGICAL_PROJECTION,d::LogicalOperatorType::LOGICAL_LIMIT,
            d::LogicalOperatorType::LOGICAL_FILTER,d::LogicalOperatorType::LOGICAL_PROJECTION}) {
        check(cursor->type==kind && cursor->children.size()==1,"empty Project/Filter/LocalLimit remains a continuous native Task tree");cursor=cursor->children[0].get();
    }
    check(cursor->type==d::LogicalOperatorType::LOGICAL_EMPTY_RESULT && builds==1,"native region builds one selected empty source");
    auto consumed=execute(connection,std::move(tree));check(consumed->RowCount()==0 && consumed->ColumnCount()==2,"DuckDB evaluates complete empty consumer pipeline without input reads");
    // EmptyResult inherits an empty GetTableIndex(), even though it retains
    // real column bindings. External binder indexes must still be registered.
    cspark::NativeTaskInputBinding external{physical,[&](d::Connection &,const cspark::NativeTaskIndexAllocator &) {
        return cspark::compile_native_empty_relation(*physical,d::TableIndex(71));
    }};
    cspark::NativeTaskRegionOptions external_options;
    external_options.allocate_index=[] { return d::TableIndex(71); };
    rejects([&] { cspark::compile_native_task_region(connection,physical,{external},external_options); },"colliding index");
    external_options.allocate_index=[] { return d::TableIndex(72); };
    auto admitted=execute(connection,cspark::compile_native_task_region(connection,physical,{external},external_options));
    check(admitted->RowCount()==0 && admitted->ColumnCount()==2,"fresh external EmptyResult bindings are admitted without treating repeated columns as duplicate indexes");
    auto collision_options=options;
    collision_options.allocate_index=[] { return d::TableIndex(71); };
    rejects([&] { cspark::compile_native_task_region(connection,physical,{external},collision_options); },"colliding index");
    auto state = std::make_shared<MetadataState>(); state->output={c::UnresolvedAttribute::quoted("missing")};
    e::EmptyRelationExec unresolved(std::make_shared<Original>(state,3));
    rejects([&] { cspark::compile_native_empty_relation(unresolved,d::TableIndex(100)); },"resolved output");
    state=std::make_shared<MetadataState>();state->output={c::AttributePtr{}};
    e::EmptyRelationExec null_attribute(std::make_shared<Original>(state,4));
    rejects([&] { cspark::compile_native_empty_relation(null_attribute,d::TableIndex(100)); },"resolved output");
    rejects([&] { e::EmptyRelationExec invalid(nullptr); },"eliminated logical plan");
    rejects([&] { c::EmptyRelation invalid(nullptr); },"logical plan");
}
void hidden_stage_guard() {
    auto a=attribute("a");auto source=std::make_shared<c::LocalRelation>(Attrs{a});
    auto physical=std::make_shared<e::EmptyRelationExec>(source);
    physical->set_logical_link(source);
    auto stage=std::make_shared<e::adaptive::LogicalQueryStage>(source,physical);
    auto wrapped=std::make_shared<c::EmptyRelation>(std::make_shared<c::EmptyRelation>(stage));
    for (LP candidate : std::vector<LP>{stage,wrapped}) {
        rejects([&] { physical->set_logical_link(candidate); },"AQE query ownership adapter");
        check(physical->logical_link()==source,"guard rejects before modifying logical tags");
    }
    auto scalar=std::make_shared<c::ScalarSubquery>(wrapped);
    auto expression_parent=std::make_shared<c::Project>(c::Project::ProjectList{std::make_shared<c::Alias>(scalar,"hidden")},source);
    rejects([&] { physical->set_logical_link(expression_parent); },"AQE query ownership adapter");
    check(physical->logical_link()==source,"stage hidden in scalar subquery and nested EmptyRelation cannot bypass lifecycle guard");
    auto planner=std::make_shared<Planner>();
    rejects([&] { planner->plan(wrapped).next(); },"AQE query ownership adapter");
}
} // namespace
int main() {
    try { metadata_and_planning(); native_empty_and_failures(); hidden_stage_guard(); std::cout<<"Native EmptyRelation planning/schema contracts passed\n";return 0; }
    catch (const std::exception &error) { std::cerr<<error.what()<<'\n';return 1; }
}
