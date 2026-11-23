#include "cspark/catalyst/optimizer/push_projection_through_limit.hpp"
#include "cspark/catalyst/plans/logical/local_relation.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include "cspark/catalyst/rules/rule_executor.hpp"
#include <iostream>

// Spark 4.0.1 / 29434ea766b0fc3c3bf6eaadb43a8f931133649e:
// PushProjectionThroughLimit.scala:27-38 and its Suite:35-88.
// Test expression below describes nondeterminism, never evaluates rows.
namespace {
using namespace cspark::catalyst;
using LP = LogicalPlan::Ptr;
void check(bool condition, const char *message) {
    if (!condition) throw std::runtime_error(message);
}
template<class Node> auto as(const LP &plan) {
    auto node = std::dynamic_pointer_cast<const Node>(plan);
    check(bool(node), "unexpected logical node");
    return node;
}
class Volatile final : public UnevaluableExpression<UnaryExpression> {
public:
    explicit Volatile(Ptr input) : UnevaluableExpression(std::move(input)) {}
    bool deterministic() const override { return false; }
    duckdb::LogicalType data_type() const override { return child()->data_type(); }
    bool nullable() const override { return child()->nullable(); }
    std::string node_name() const override { return "VolatileFixture"; }
    std::string arg_string(size_t fields) const override { return child()->simple_string(fields); }
    std::string code_arguments() const override { return arg_string(25); }
    JsonFields json_fields() const override { return {}; }
protected:
    Ptr copy_with_children(Children children) const override { return std::make_shared<Volatile>(children.at(0)); }
    bool same_parameters(const Expression &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
};
class Executor final : public RuleExecutor<LogicalPlan> {
protected:
    std::string name() const override { return "ProjectionLimitFixture"; }
    std::vector<Batch> batches() const override {
        return {{"projection limit", fixed_point(10), {std::make_shared<PushProjectionThroughLimit>()}}};
    }
};
LP pair(const Expression::Ptr &count, LP child) {
    return std::make_shared<GlobalLimit>(count, std::make_shared<LocalLimit>(count, std::move(child)));
}
void contracts() {
    auto a = std::make_shared<AttributeReference>("a", duckdb::LogicalType::INTEGER);
    auto b = std::make_shared<AttributeReference>("b", duckdb::LogicalType::INTEGER);
    LP relation = std::make_shared<LocalRelation>(LogicalPlan::Attributes{a,b});
    auto ten = std::make_shared<Literal>(duckdb::Value::INTEGER(10));
    auto fifteen = std::make_shared<Literal>(duckdb::Value::INTEGER(15));
    auto alias = std::make_shared<Alias>(b, "renamed");
    Project::ProjectList columns{alias,a};
    PushProjectionThroughLimit rule;
    TreeNodeTag<std::string> tag{"projection-limit-test"};
    for (bool global : {false,true}) {
        auto local = std::make_shared<LocalLimit>(ten, relation, AliasProjectionOptions{17,true});
        local->set_tag_value(tag, std::string("local"));
        LP input_limit = global ? std::make_shared<GlobalLimit>(fifteen,local) : LP(local);
        input_limit->set_tag_value(tag, global ? std::string("global") : std::string("local"));
        auto input = std::make_shared<Project>(columns,input_limit,AliasProjectionOptions{23,true});
        input->set_tag_value(tag,std::string("project"));
        auto output = rule.apply(input);
        auto result_local = as<LocalLimit>(global ? as<GlobalLimit>(output)->child() : output);
        auto result_project = as<Project>(result_local->child());
        check(result_local->limit_expr() == ten, "local count expression identity preserved");
        if (global) check(as<GlobalLimit>(output)->limit_expr() == fifteen, "global count not replaced by local count");
        check(result_project->child() == relation && result_project->project_list() == columns,
            "projection retains exact expressions and input relation");
        check(result_project->output()[0]->expr_id() == alias->expr_id() && output->output()[1]->expr_id() == a->expr_id(),
            "output order and alias identity preserved");
        check(result_project->get_tag_value(tag) == "project" && result_local->get_tag_value(tag) == "local" &&
            output->get_tag_value(tag) == (global ? "global" : "local"), "copies retain each node's tags");
        check(result_project->projection_options().candidate_limit == 23 &&
            !result_project->projection_options().empty_to_null_ordering_compatible,
            "query candidate snapshot retained while child-bound ordering proof invalidated");
        check(rule.apply(output) == output, "completed rewrite stable by identity");
        check(input->child() == input_limit && local->child() == relation, "original plan remains unchanged");
        auto volatile_alias = std::make_shared<Alias>(std::make_shared<Volatile>(a), "random");
        auto volatile_plan = std::make_shared<Project>(Project::ProjectList{volatile_alias},input_limit);
        check(rule.apply(volatile_plan) == volatile_plan, "nondeterministic projection stays above both limit forms");
    }
    auto standalone = std::make_shared<Project>(columns,std::make_shared<GlobalLimit>(ten,relation));
    check(rule.apply(standalone) == standalone, "standalone GlobalLimit is not matched by source");
    auto plain = std::make_shared<Project>(columns,relation);
    check(rule.apply(plain) == plain && rule.apply(relation) == relation, "unmatched trees unchanged");
    auto empty = std::make_shared<Project>(Project::ProjectList{},pair(ten,relation));
    check(as<Project>(as<LocalLimit>(as<GlobalLimit>(rule.apply(empty))->child())->child())->project_list().empty(),
        "empty projection satisfies forall determinism");
    // Source Suite uses a sorted input and repeated limit/project layers.
    // EliminateLimits is deliberately absent: preserve every limit here.
    LP sort = std::make_shared<Sort>(SortOrder::Ordering{std::make_shared<SortOrder>(a,SortDirection::ascending())},true,relation);
    auto inner = std::make_shared<Project>(Project::ProjectList{a,b},pair(ten,sort));
    auto outer = std::make_shared<Project>(Project::ProjectList{a},pair(fifteen,inner));
    Executor executor;
    auto actual = executor.execute(outer);
    auto expected = pair(fifteen,pair(ten,std::make_shared<Project>(Project::ProjectList{a},
        std::make_shared<Project>(Project::ProjectList{a,b},sort))));
    check(actual->fast_equals(*expected), "real FixedPoint reaches source projection order across nested limits and Sort");
    check(executor.execute(actual)->fast_equals(*actual), "real batch remains stable after convergence");
    bool rejected = false;
    try { rule.apply({}); } catch (const std::invalid_argument &) { rejected = true; }
    check(rejected, "null native plan rejected");
}
}
int main() {
    try { contracts(); std::cout << "Projection/Limit structural contracts passed\n"; return 0; }
    catch (const std::exception &error) { std::cerr << error.what() << '\n'; return 1; }
}
