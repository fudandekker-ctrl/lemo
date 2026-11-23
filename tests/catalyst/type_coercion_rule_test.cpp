#include "cspark/catalyst/analysis/type_coercion_rule.hpp"
#include "cspark/catalyst/analysis/collation_type_casts.hpp"
#include "cspark/catalyst/analysis/resolve_aliases.hpp"
#include "cspark/catalyst/analysis/alias_resolution.hpp"
#include "cspark/catalyst/analysis/unresolved_attribute.hpp"
#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"
#include "cspark/catalyst/plans/logical/local_relation.hpp"
#include "cspark/catalyst/expressions/scalar_subquery.hpp"
#include "cspark/catalyst/expressions/null_expressions.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include <iostream>

namespace {
using namespace cspark::catalyst;
namespace d = duckdb;
void check(bool condition, const char *message) { if (!condition) throw std::runtime_error(message); }
template<class Function> void rejects(Function function) {
    try { function(); } catch (const std::exception &) { return; }
    throw std::runtime_error("expected coercion contract rejection");
}
// Distinct fixtures need distinct rule identities: a shared tree may retain
// ineffective bits from earlier assertions. These names allocate registry IDs
// only; fixtures do not implement the corresponding upstream type rules.
std::string fixture_name() {
    static const std::vector<std::string> names{
        "org.apache.spark.sql.catalyst.analysis.TypeCoercionBase$CaseWhenCoercion",
        "org.apache.spark.sql.catalyst.analysis.TypeCoercionBase$ConcatCoercion",
        "org.apache.spark.sql.catalyst.analysis.TypeCoercionBase$Division",
        "org.apache.spark.sql.catalyst.analysis.TypeCoercionBase$EltCoercion",
        "org.apache.spark.sql.catalyst.analysis.TypeCoercionBase$FunctionArgumentConversion",
        "org.apache.spark.sql.catalyst.analysis.TypeCoercionBase$IfCoercion",
        "org.apache.spark.sql.catalyst.analysis.TypeCoercionBase$ImplicitTypeCasts",
        "org.apache.spark.sql.catalyst.analysis.TypeCoercionBase$InConversion",
        "org.apache.spark.sql.catalyst.analysis.TypeCoercionBase$IntegralDivision",
        "org.apache.spark.sql.catalyst.analysis.TypeCoercionBase$MapZipWithCoercion",
        "org.apache.spark.sql.catalyst.analysis.TypeCoercionBase$StackCoercion",
        "org.apache.spark.sql.catalyst.analysis.TypeCoercionBase$StringLiteralCoercion",
        "org.apache.spark.sql.catalyst.analysis.TypeCoercionBase$WindowFrameCoercion",
        "org.apache.spark.sql.catalyst.analysis.TypeCoercion$PromoteStrings",
        "org.apache.spark.sql.catalyst.analysis.TypeCoercion$BooleanEquality",
        "org.apache.spark.sql.catalyst.analysis.TypeCoercion$DateTimeOperations",
        "org.apache.spark.sql.catalyst.analysis.AnsiTypeCoercion$DateTimeOperations",
        "org.apache.spark.sql.catalyst.analysis.AnsiTypeCoercion$GetDateFieldOperations",
        "org.apache.spark.sql.catalyst.analysis.AnsiTypeCoercion$PromoteStringLiterals",
        "org.apache.spark.sql.catalyst.analysis.DecimalPrecision"};
    static size_t index = 0;
    return names.at(index++);
}
// Fixed structural substitutions only. No C++ cast/type-promotion kernel.
class TransformRule final : public TypeCoercionRule {
public:
    explicit TransformRule(Expression::Rule function,
        std::string name = fixture_name())
        : TypeCoercionRule(std::move(name), true), function_(std::move(function)) {}
    Expression::Rule transform() const override { ++transform_reads; return function_; }
    Ptr apply(const Ptr &plan) const override { ++plan_calls; return TypeCoercionRule::apply(plan); }
    mutable size_t transform_reads = 0, plan_calls = 0;
private:
    const Expression::Rule function_;
};
std::shared_ptr<const TransformRule> replacing(Expression::Ptr before, Expression::Ptr after) {
    return std::make_shared<TransformRule>([before = std::move(before), after = std::move(after)](const Expression::Ptr &e) -> std::optional<Expression::Ptr> {
        return e == before ? std::optional<Expression::Ptr>(after) : std::nullopt;
    });
}
void run() {
    auto leaf = std::make_shared<OneRowRelation>();
    auto one = std::make_shared<Literal>(d::Value(1));
    auto wide = std::make_shared<Literal>(d::Value::BIGINT(1));
    auto named = std::make_shared<Alias>(one, "v");
    auto old = named->to_attribute();
    auto child = std::make_shared<Project>(Project::ProjectList{named}, leaf);
    auto filter = std::make_shared<Filter>(std::make_shared<IsNotNull>(old), child);
    auto root = std::make_shared<Project>(Project::ProjectList{old}, filter);
    const TreeNodeTag<std::string> tag{"coercion-test"}; root->set_tag_value(tag, std::string("keep"));
    auto rule = replacing(one, wide);
    auto result = std::dynamic_pointer_cast<const Project>(rule->apply(root));
    check(result->output()[0]->data_type() == d::LogicalType::BIGINT && result->output()[0]->expr_id() == old->expr_id(), "type changes propagate through multiple parents with stable ExprId");
    auto rewritten_filter = std::dynamic_pointer_cast<const Filter>(result->child());
    check(rewritten_filter->condition()->children()[0]->data_type() == d::LogicalType::BIGINT && result->missing_input().empty(), "parent expression references updated before local coercion");
    check(result->get_tag_value(tag) == "keep" && rule->transform_reads == 1, "before/after traversal preserves tags and captures transform once");
    auto null_literal = std::make_shared<Literal>(d::Value(d::LogicalType::INTEGER));
    auto nullable_root = std::make_shared<Project>(Project::ProjectList{old}, child);
    auto nullable_result = replacing(one, null_literal)->apply(nullable_root);
    check(nullable_result->output()[0]->nullable() && nullable_result->output()[0]->data_type() == d::LogicalType::INTEGER, "nullability changes alone propagate");
    auto unchanged = std::make_shared<TransformRule>([](const Expression::Ptr &) -> std::optional<Expression::Ptr> { return {}; });
    auto stale = old->with_data_type(d::LogicalType::BIGINT);
    auto stale_root = std::make_shared<Project>(Project::ProjectList{stale}, child);
    check(unchanged->apply(stale_root) == stale_root && stale_root->output()[0] == stale, "unchanged child does not trigger unsolicited type repair");
    auto renamed = std::make_shared<Alias>(one, "renamed", named->expr_id(), std::vector<std::string>{}, MetadataBuilder().put("root", true).build());
    auto rename_root = std::make_shared<Project>(Project::ProjectList{old}, child);
    auto rename_result = std::dynamic_pointer_cast<const Project>(replacing(named, renamed)->apply(rename_root));
    check(rename_result->project_list()[0] == old && rename_result->child()->output()[0]->name() == "renamed", "name and root metadata alone do not trigger type propagation");
    auto struct_type = d::LogicalType::STRUCT({{"n", d::LogicalType::INTEGER}});
    auto before_facts = TypeAnnotations::struct_type(struct_type, {{"n", d::LogicalType::INTEGER, true, {}, {}}});
    auto after_facts = TypeAnnotations::struct_type(struct_type, {{"n", d::LogicalType::INTEGER, false, MetadataBuilder().put("nested", true).build(), {}}});
    auto object = std::make_shared<AttributeReference>("s", struct_type, false, Metadata{}, ExprId::new_expr_id(), std::vector<std::string>{}, before_facts);
    auto object_leaf = std::make_shared<LocalRelation>(LogicalPlan::Attributes{object});
    auto object_alias = std::make_shared<Alias>(object, "obj");
    auto object_child = std::make_shared<Project>(Project::ProjectList{object_alias}, object_leaf);
    auto object_root = std::make_shared<Project>(Project::ProjectList{object_alias->to_attribute()}, object_child);
    auto replacement_object = object->with_type_annotations(after_facts);
    auto replacement_alias = std::make_shared<Alias>(replacement_object, object_alias->name(), object_alias->expr_id());
    auto object_result = replacing(object_alias, replacement_alias)->apply(object_root);
    check(same_type_annotations(object_result->output()[0]->type_annotations(), after_facts), "nested schema facts participate in full type comparison");
    auto foreign_id = old->expr_id(); foreign_id.process_id[0] ^= 1;
    auto foreign = std::make_shared<AttributeReference>("foreign", d::LogicalType::INTEGER, false, Metadata{}, foreign_id);
    auto foreign_root = std::make_shared<Project>(Project::ProjectList{foreign}, child);
    auto foreign_result = std::dynamic_pointer_cast<const Project>(replacing(one, wide)->apply(foreign_root));
    check(foreign_result->project_list()[0] == foreign, "numeric ExprId collision across UUIDs does not propagate");
    auto unknown = UnresolvedAttribute::quoted("unknown");
    auto mixed_root = std::make_shared<Project>(Project::ProjectList{old, unknown}, child);
    auto mixed_result = std::dynamic_pointer_cast<const Project>(replacing(one, wide)->apply(mixed_root));
    check(mixed_result->project_list()[1] == unknown && mixed_result->project_list()[0]->data_type() == d::LogicalType::BIGINT, "unresolved references ignored without reading their unavailable types");
    auto blocked_child = std::make_shared<Project>(Project::ProjectList{unknown}, leaf);
    auto blocked_root = std::make_shared<Project>(Project::ProjectList{std::make_shared<Alias>(one, "blocked")}, blocked_child);
    check(replacing(one, wide)->apply(blocked_root) == blocked_root, "unresolved plan children block current operator transforms");
    auto analyzed = std::make_shared<Project>(Project::ProjectList{std::make_shared<Alias>(one, "done")}, leaf);
    analyzed->set_analyzed();
    check(replacing(one, wide)->apply(analyzed) == analyzed, "analyzed subtree skipped");
    auto subquery = std::make_shared<ScalarSubquery>(child);
    auto subquery_root = std::make_shared<Project>(Project::ProjectList{std::make_shared<Alias>(subquery, "sq")}, leaf);
    auto subquery_result = replacing(one, wide)->apply(subquery_root);
    check(subquery_result == subquery_root && subquery->plan() == child, "ordinary coercion traversal does not enter subquery LP");
    int calls = 0;
    auto no_change = std::make_shared<TransformRule>([&](const Expression::Ptr &) -> std::optional<Expression::Ptr> { ++calls; return {}; });
    auto stable = std::make_shared<Project>(Project::ProjectList{std::make_shared<Alias>(one, "stable")}, leaf);
    no_change->apply(stable); const auto first_calls = calls; no_change->apply(stable);
    check(first_calls > 0 && calls == first_calls, "known RuleId retains ineffective subtree pruning");
    auto two = std::make_shared<Literal>(d::Value(2)); auto three = std::make_shared<Literal>(d::Value(3));
    std::vector<int> order;
    auto first = std::make_shared<TransformRule>([&](const Expression::Ptr &e) -> std::optional<Expression::Ptr> { order.push_back(1); return e == one ? std::optional<Expression::Ptr>(two) : std::nullopt; });
    auto second = std::make_shared<TransformRule>([&](const Expression::Ptr &e) -> std::optional<Expression::Ptr> { order.push_back(2); return e == two ? std::optional<Expression::Ptr>(three) : std::nullopt; }, "org.apache.spark.sql.catalyst.analysis.TypeCoercionBase$ImplicitTypeCasts");
    CombinedTypeCoercionRule combined({first, second});
    auto combined_input = std::make_shared<Project>(Project::ProjectList{std::make_shared<Alias>(one, "combined")}, leaf);
    auto combined_result = std::dynamic_pointer_cast<const Project>(combined.apply(combined_input));
    check(std::dynamic_pointer_cast<const Alias>(combined_result->project_list()[0])->child() == three, "combined transforms see preceding result within one expression visit");
    check(first->plan_calls == 0 && second->plan_calls == 0 && first->transform_reads == 1 && second->transform_reads == 1, "combined captures transforms once instead of invoking each plan rule");
    for (size_t i = 0; i < order.size(); i += 2) check(order.at(i) == 1 && order.at(i + 1) == 2, "per-expression transform order");
    check(!CombinedTypeCoercionRule({}).transform()(one), "empty train returns undefined transform");
    auto clone_rule = std::make_shared<TransformRule>([](const Expression::Ptr &e) -> std::optional<Expression::Ptr> { return e->clone(); });
    auto cloned = CombinedTypeCoercionRule({clone_rule}).transform()(one);
    check(cloned && *cloned != one && (*cloned)->fast_equals(*one), "combined unlift uses reference identity, not structural equality");
    Expression::Rule retained;
    std::weak_ptr<const TransformRule> retained_owner;
    {
        auto owned = replacing(one, two);
        retained_owner = owned;
        retained = CombinedTypeCoercionRule({owned}).transform();
    }
    check(!retained_owner.expired() && retained(one).value() == two, "combined callable retains source rule owners after temporary train destruction");
    retained = {};
    check(retained_owner.expired(), "releasing combined callable releases its rule owners");
    auto null_transform = std::make_shared<TransformRule>([](const Expression::Ptr &) -> std::optional<Expression::Ptr> { return Expression::Ptr{}; });
    rejects([&] { CombinedTypeCoercionRule({null_transform}).transform()(one); });
    {
        AnalysisHelperContext::TestingScope testing(true);
        auto guarded_input = std::make_shared<Project>(Project::ProjectList{std::make_shared<Alias>(one, "guarded")}, leaf);
        auto guarded_rule = replacing(one, wide);
        auto guarded = AnalysisHelperContext::mark_in_analyzer([&] { return guarded_rule->apply(guarded_input); });
        check(guarded->output()[0]->data_type() == d::LogicalType::BIGINT, "source before/after traversal remains legal in Analyzer transform guard");
    }
    std::vector<Expression::Ptr> native_inputs;
    CollationTypeCasts casts([&](const Expression::Ptr &e) { native_inputs.push_back(e); return e; });
    auto unready = std::make_shared<IsNotNull>(unknown);
    auto gate_plan = std::make_shared<Project>(Project::ProjectList{std::make_shared<Alias>(unready, "gate")}, leaf);
    casts.apply(gate_plan);
    check(std::find(native_inputs.begin(), native_inputs.end(), unready) == native_inputs.end() &&
        std::find(native_inputs.begin(), native_inputs.end(), unknown) != native_inputs.end(), "collation gate checks childrenResolved rather than expression resolved");
    rejects([&] { CollationTypeCasts missing({}); });
    rejects([&] { CollationTypeCasts([](const Expression::Ptr &) -> Expression::Ptr { return {}; }).apply(child); });
    rejects([&] { CombinedTypeCoercionRule invalid({nullptr}); });
    rejects([&] { TransformRule missing({}); missing.apply(child); });
    auto text = std::make_shared<Literal>(d::Value("native-name"));
    auto prepass_default = std::make_shared<TransformRule>([](const Expression::Ptr &) -> std::optional<Expression::Ptr> { return {}; });
    auto prepass_casts = std::make_shared<CollationTypeCasts>([&](const Expression::Ptr &e) -> Expression::Ptr { return e == one ? text : e; });
    auto runner = std::make_shared<CollationRulesRunner>(prepass_default, prepass_casts);
    auto alias_input = std::make_shared<Project>(Project::ProjectList{std::make_shared<UnresolvedAlias>(one)}, leaf);
    auto alias_result = ResolveAliases(runner).apply(alias_input);
    check(alias_result->output()[0]->name() == "native-name", "concrete CollationTypeCasts prepass runs before actual alias naming");
}
}
int main() {
    try { run(); std::cout << "Type coercion traversal contracts passed\n"; return 0; }
    catch (const std::exception &error) { std::cerr << error.what() << '\n'; return 1; }
}
