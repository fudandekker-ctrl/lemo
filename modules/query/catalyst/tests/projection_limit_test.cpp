#include "gtest_runner.hpp"
#include "lemo/catalyst/optimizer/push_projection_through_limit.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/rules/rule_executor.hpp"
#include <iostream>

// Spark 4.0.1 / 29434ea766b0fc3c3bf6eaadb43a8f931133649e:
// PushProjectionThroughLimit.scala:27-38 and its Suite:35-88.
// Test expression below describes nondeterminism, never evaluates rows.
namespace {
using namespace lemo::catalyst;
using LP = LogicalPlan::Ptr;
void check(bool condition, const char *message) {
    if (!condition) throw std::runtime_error(message);
}
template<class T,class... Args>auto make(Args &&...args){auto access=CurrentAccess::get();return NodeFactory<T>::make(access,std::forward<Args>(args)...);}
template<class Node> auto as(const LP &plan) {
    auto access=CurrentAccess::get();auto node=access.cast<const Node>(plan);
    check(bool(node), "unexpected logical node");
    return node;
}
class Volatile final : public UnevaluableExpression<UnaryExpression> {
    using Base=UnevaluableExpression<UnaryExpression>;
    struct GCArgs{PreparedOrigin origin;PreparedChildren children;};friend struct NodeFactory<Volatile>;
    static GCArgs prepare(PlanningOwnerAccess &access,Ptr input){return {capture_origin(),prepare_children(access,Children{input})};}
public:
    Volatile(PlanningOwnerAccess &access,GCArgs &&args)noexcept:Base(access,std::move(args.origin),std::move(args.children)){}
    bool deterministic() const override { return false; }
    duckdb::LogicalType data_type() const override { return child()->data_type(); }
    bool nullable() const override { return child()->nullable(); }
    std::string node_name() const override { return "VolatileFixture"; }
    std::string arg_string(int32_t fields) const override { return child()->simple_string(fields); }
    std::string code_arguments() const override { return arg_string(25); }
    JsonFields json_fields() const override { return {}; }
protected:
    Ptr copy_with_children(Children children) const override { return make<Volatile>(children.at(0)); }
    bool same_parameters(const Expression &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
};
class Executor final : public RuleExecutor<LogicalPlan> {
    struct GCArgs{std::tuple<>fields;};friend struct NodeFactory<Executor>;
    static GCArgs prepare(PlanningOwnerAccess &){return {{}};}
public:
    Executor(PlanningOwnerAccess &access,GCArgs &&args)noexcept:RuleExecutor<LogicalPlan>(access),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{RuleExecutor<LogicalPlan>::Trace(v);fields_.Trace(v);}
private:PlanningFields<>fields_;
protected:
    std::string name() const override { return "ProjectionLimitFixture"; }
    std::vector<Batch> batches() const override {
        return {{"projection limit", fixed_point(10), {make<PushProjectionThroughLimit>()}}};
    }
};
LP pair(const Expression::Ptr &count, LP child) {
    return make<GlobalLimit>(count, make<LocalLimit>(count, std::move(child)));
}
void contracts() {
    auto a = make<AttributeReference>("a", duckdb::LogicalType::INTEGER);
    auto b = make<AttributeReference>("b", duckdb::LogicalType::INTEGER);
    LP relation = make<LocalRelation>(LogicalPlan::Attributes{a,b});
    auto ten = make<Literal>(duckdb::Value::INTEGER(10));
    auto fifteen = make<Literal>(duckdb::Value::INTEGER(15));
    auto alias = make<Alias>(b, "renamed");
    Project::ProjectList columns{alias,a};
    auto rule=make<PushProjectionThroughLimit>();
    TreeNodeTag<std::string> tag{"projection-limit-test"};
    for (bool global : {false,true}) {
        auto local = make<LocalLimit>(ten, relation, AliasProjectionOptions{17,true});
        local->set_tag_value(tag, std::string("local"));
        LP input_limit = global ? make<GlobalLimit>(fifteen,local) : LP(local);
        input_limit->set_tag_value(tag, global ? std::string("global") : std::string("local"));
        auto input = make<Project>(columns,input_limit,AliasProjectionOptions{23,true});
        input->set_tag_value(tag,std::string("project"));
        auto output = rule->apply(input);
        auto result_local = as<LocalLimit>(global ? as<GlobalLimit>(output)->child() : output);
        auto result_project = as<Project>(result_local->child());
        check(result_local->limit_expr() == ten, "local count expression identity preserved");
        if (global) check(as<GlobalLimit>(output)->limit_expr() == fifteen, "global count not replaced by local count");
        check(result_project->child() == relation && result_project->project_list().to_vector() == columns,
            "projection retains exact expressions and input relation");
        check(result_project->output()[0]->expr_id() == alias->expr_id() && output->output()[1]->expr_id() == a->expr_id(),
            "output order and alias identity preserved");
        check(result_project->get_tag_value(tag) == "project" && result_local->get_tag_value(tag) == "local" &&
            output->get_tag_value(tag) == (global ? "global" : "local"), "copies retain each node's tags");
        check(result_project->projection_options().candidate_limit == 23 &&
            !result_project->projection_options().empty_to_null_ordering_compatible,
            "query candidate snapshot retained while child-bound ordering proof invalidated");
        check(rule->apply(output) == output, "completed rewrite stable by identity");
        check(input->child() == input_limit && local->child() == relation, "original plan remains unchanged");
        auto volatile_alias = make<Alias>(make<Volatile>(a), "random");
        auto volatile_plan = make<Project>(Project::ProjectList{volatile_alias},input_limit);
        check(rule->apply(volatile_plan) == volatile_plan, "nondeterministic projection stays above both limit forms");
        local->set_tag_value(PushProjectionThroughLimit::preserve_evaluation_boundary_tag,std::monostate{});
        check(rule->apply(input) == input, "projection stays above a limit that owns an evaluation boundary");
    }
    auto standalone = make<Project>(columns,make<GlobalLimit>(ten,relation));
    check(rule->apply(standalone) == standalone, "standalone GlobalLimit is not matched by source");
    auto plain = make<Project>(columns,relation);
    check(rule->apply(plain) == plain && rule->apply(relation) == relation, "unmatched trees unchanged");
    auto empty = make<Project>(Project::ProjectList{},pair(ten,relation));
    check(as<Project>(as<LocalLimit>(as<GlobalLimit>(rule->apply(empty))->child())->child())->project_list().empty(),
        "empty projection satisfies forall determinism");
    // Source Suite uses a sorted input and repeated limit/project layers.
    // EliminateLimits is deliberately absent: preserve every limit here.
    LP sort = make<Sort>(SortOrder::Ordering{make<SortOrder>(a,SortDirection::ascending())},true,relation);
    auto inner = make<Project>(Project::ProjectList{a,b},pair(ten,sort));
    auto outer = make<Project>(Project::ProjectList{a},pair(fifteen,inner));
    auto executor=make<Executor>();
    auto actual = executor->execute(outer);
    auto expected = pair(fifteen,pair(ten,make<Project>(Project::ProjectList{a},
        make<Project>(Project::ProjectList{a,b},sort))));
    check(actual->fast_equals(*expected), "real FixedPoint reaches source projection order across nested limits and Sort");
    check(executor->execute(actual)->fast_equals(*actual), "real batch remains stable after convergence");
    bool rejected = false;
    try { rule->apply({}); } catch (const std::invalid_argument &) { rejected = true; }
    check(rejected, "null native plan rejected");
}
}

TEST(CatalystProjectionLimit, ProjectionAndLimitOutputsAndBounds) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](PlanningOwnerAccess &){contracts();});
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
