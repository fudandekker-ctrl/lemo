#include "cspark/catalyst/optimizer/collapse_project.hpp"
#include "cspark/catalyst/expressions/coalesce.hpp"
#include "cspark/catalyst/expressions/complex_type_extractors.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include "cspark/catalyst/expressions/scalar_subquery.hpp"
#include "cspark/catalyst/plans/logical/local_relation.hpp"
#include "cspark/catalyst/rules/rule_executor.hpp"
#include "cspark/native_planning/catalyst_expression.hpp"
#include <duckdb/execution/expression_executor.hpp>
#include <duckdb/main/client_context.hpp>
#include <iostream>
namespace {
namespace c = cspark::catalyst; namespace d = duckdb;
using Expr = c::Expression::Ptr; using Plan = c::LogicalPlan::Ptr; using Names = c::CollapseProject::NamedList;
void check(bool b, const char *message) { if (!b) throw std::runtime_error(message); }
Expr number(int n) { return std::make_shared<c::Literal>(d::Value::INTEGER(n)); }
Expr cost(Expr e) { return std::make_shared<c::Coalesce>(c::Expression::Children{e, number(1)}); }
class Volatile final : public c::UnaryExpression {
public:
    explicit Volatile(Expr e) : UnaryExpression(std::move(e)) {}
    bool deterministic() const override { return false; }
    d::LogicalType data_type() const override { return child()->data_type(); }
    std::string node_name() const override { return "CollapseVolatileFixture"; }
    std::string arg_string(size_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    bool same_parameters(const c::Expression &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
    Expr copy_with_children(Children children) const override { return std::make_shared<Volatile>(children.at(0)); }
};
class Executor final : public c::RuleExecutor<c::LogicalPlan> {
public:
    Executor(c::CollapseProjectOptions options, bool enabled = true) : options_(std::move(options)), enabled_(enabled) {}
protected:
    std::string name() const override { return "CollapseProjectBatchFixture"; }
    std::vector<Batch> batches() const override {
        std::vector<std::shared_ptr<const c::Rule<c::LogicalPlan>>> rules;
        if (enabled_) rules.push_back(std::make_shared<c::CollapseProject>(options_));
        return {{"CollapseProject", once, std::move(rules)}};
    }
private:
    c::CollapseProjectOptions options_; bool enabled_;
};
c::CollapseProjectOptions services(cspark::CatalystExpressionCompiler &compiler) {
    c::CollapseProjectOptions options;
    options.constant_evaluator = [&](const Expr &e) { return compiler.evaluate_for_folding(e); };
    options.equality = [&](const Expr &l, const Expr &r) { return std::dynamic_pointer_cast<const c::EqualTo>(compiler.bind_comparison(std::make_shared<c::EqualTo>(l, r))); };
    options.null_safe_equality = [&](const Expr &l, const Expr &r) { return std::dynamic_pointer_cast<const c::EqualNullSafe>(compiler.bind_comparison(std::make_shared<c::EqualNullSafe>(l, r))); };
    options.map_keys = [&](const c::CreateMap &map, const Expr &key) { return compiler.map_lookup_rewrite_keys_safe(map, key); };
    return options;
}
std::shared_ptr<const c::Project> project(Names names, Plan child, c::AliasProjectionOptions options = {}) { return std::make_shared<c::Project>(std::move(names), child, options); }
void run() {
    d::DuckDB database(nullptr); d::Connection connection(database);
    auto a = std::make_shared<c::AttributeReference>("a", d::LogicalType::INTEGER);
    auto b = std::make_shared<c::AttributeReference>("b", d::LogicalType::INTEGER);
    auto source = std::make_shared<c::LocalRelation>(c::LogicalPlan::Attributes{a, b});
    cspark::CatalystExpressionCompiler compiler(connection, c::AttributeSeq({a, b}));
    auto options = services(compiler); c::CollapseProject rule(options);
    auto alias = std::make_shared<c::Alias>(cost(a), "x"); auto x = alias->to_attribute();
    auto lower = project({alias, b}, source, c::AliasProjectionOptions{7, true});
    auto upper = project({std::make_shared<c::Alias>(cost(x), "y"), b}, lower);
    auto collapsed = std::dynamic_pointer_cast<const c::Project>(Executor(options).execute(upper));
    check(collapsed && collapsed->child() == source && collapsed->missing_input().empty() && collapsed->same_output(*upper), "dependent deterministic projects collapse with stable output and input scope");
    check(collapsed->projection_options().candidate_limit == 7 && !collapsed->projection_options().empty_to_null_ordering_compatible, "lower source options retained and changed-expression backend proof invalidated");
    check(Executor(options, false).execute(upper) == upper && rule.apply(collapsed) == collapsed, "optional exclusion and idempotence");
    check(!rule.can_collapse_expressions({x, x}, Names{alias}, false), "all duplicate references are counted, not an AttributeSet");
    check(rule.can_collapse_expressions({x, x}, Names{alias}, true), "alwaysInline overrides cost but not determinism");
    auto alternate = x->with_nullability(!x->nullable());
    check(rule.can_collapse_expressions({x, alternate}, Names{alias}, false), "same ExprId but structurally distinct Attributes retain source groupBy(identity) semantics");
    auto volatile_alias = std::make_shared<c::Alias>(std::make_shared<Volatile>(a), "v");
    auto v = volatile_alias->to_attribute();
    check(!rule.can_collapse_expressions({v}, Names{volatile_alias}, true), "nondeterminism is a gate even for single-use and forced inline");
    auto unused_volatile = project({volatile_alias, a}, source);
    auto independent = project({std::make_shared<c::Alias>(cost(a), "out")}, unused_volatile);
    check(std::dynamic_pointer_cast<const c::Project>(rule.apply(independent))->child() == source, "unreferenced nondeterministic producer does not block source-independent collapse");
    auto duplicated = project({std::make_shared<c::Alias>(std::make_shared<c::CreateArray>(c::Expression::Children{x, x}), "twice")}, lower);
    check(rule.apply(duplicated) == duplicated && std::dynamic_pointer_cast<const c::Project>(rule.apply(project(duplicated->project_list(), lower), true))->child() == source, "source rule rejects repeated noncheap producer and supports explicit override");
    auto metadata = c::MetadataBuilder().put("keep", true).build();
    auto annotated_alias = std::make_shared<c::Alias>(a, "original", c::ExprId::new_expr_id(), std::vector<std::string>{}, metadata);
    auto metadata_lower = project({annotated_alias}, source);
    auto renamed_attribute = metadata_lower->output()[0]->with_name("UPPER");
    auto renamed = std::dynamic_pointer_cast<const c::Project>(rule.apply(project({renamed_attribute}, metadata_lower)));
    check(renamed->output()[0]->name() == "UPPER" && renamed->output()[0]->metadata().contains("keep"), "source top-level Attribute rename and metadata survive alias replacement");
    auto aggregate = std::make_shared<c::Aggregate>(c::Expression::Children{a, b}, Names{alias, b}, source);
    auto aggregate_upper = project({std::make_shared<c::Alias>(cost(x), "y"), b}, aggregate);
    auto aggregate_collapsed = std::dynamic_pointer_cast<const c::Aggregate>(rule.apply(aggregate_upper));
    check(aggregate_collapsed && aggregate_collapsed->grouping_expressions() == aggregate->grouping_expressions() &&
        aggregate_collapsed->hint() == aggregate->hint() && aggregate_collapsed->same_output(*aggregate_upper), "project collapses into Aggregate and preserves group/hint/output contracts");
    auto correlated = std::make_shared<c::ScalarSubquery>(project({std::make_shared<c::Alias>(number(1), "one")}, std::make_shared<c::OneRowRelation>()), c::Expression::Children{a});
    auto correlated_upper = project({std::make_shared<c::Alias>(correlated, "s")}, aggregate);
    check(rule.apply(correlated_upper) == correlated_upper, "correlated subquery remains outside Aggregate");
    // Four exact source renaming shapes. Wrappers remain in the same order.
    auto renaming_lower = project({std::make_shared<c::Alias>(a, "x")}, source);
    auto output = renaming_lower->output()[0];
    std::vector<Plan> wrappers{
        std::make_shared<c::LocalLimit>(number(1), renaming_lower),
        std::make_shared<c::GlobalLimit>(number(1), std::make_shared<c::LocalLimit>(number(1), renaming_lower)),
        std::make_shared<c::Repartition>(3, true, renaming_lower),
        std::make_shared<c::Sample>(0.0, 0.6, false, 11, renaming_lower)};
    for (const auto &wrapper : wrappers) {
        auto before = project({std::make_shared<c::Alias>(output, "renamed")}, wrapper);
        auto after = rule.apply(before); auto walk = after;
        check(after->node_name() == wrapper->node_name() && after->output()[0]->name() == "renamed", "source wrapper root remains while outer rename project disappears");
        while (!std::dynamic_pointer_cast<const c::Project>(walk)) walk = walk->children().at(0);
        check(std::dynamic_pointer_cast<const c::Project>(walk)->child() == source, "renaming reaches original lower project only");
        auto computation = project({std::make_shared<c::Alias>(cost(output), "computed")}, wrapper);
        check(rule.apply(computation) == computation, "non-renaming expression does not cross source wrapper");
    }
    // Real nested simplification decides collection costs; no mocked cheapness callback.
    auto named = compiler.bind_named_struct(std::make_shared<c::CreateNamedStruct>(c::Expression::Children{
        std::make_shared<c::Literal>(d::Value("cheap")), a,
        std::make_shared<c::Literal>(d::Value("expensive")), cost(a),
        std::make_shared<c::Literal>(d::Value("other")), cost(b)}));
    auto collection = std::make_shared<c::Alias>(named, "struct"); auto s = collection->to_attribute();
    auto cheap = std::make_shared<c::GetStructField>(s, 0), expensive = std::make_shared<c::GetStructField>(s, 1), other = std::make_shared<c::GetStructField>(s, 2);
    check(rule.can_collapse_expressions({cheap, expensive}, Names{collection}, false), "one noncheap extraction is permitted after actual simplification");
    check(!rule.can_collapse_expressions({expensive, expensive}, Names{collection}, false), "second noncheap extraction of same field is rejected");
    check(!rule.can_collapse_expressions({expensive, other}, Names{collection}, false), "source distinct-expensive-access TODO remains conservative");
    check(rule.can_collapse_expressions({s, cheap}, Names{collection}, false) &&
        !rule.can_collapse_expressions({s, expensive}, Names{collection}, false), "direct collection access shares noncheap visitor state across consumers");
    check(c::CollapseProject::is_cheap(a) && c::CollapseProject::is_cheap(number(1)) && !c::CollapseProject::is_cheap(cost(a)), "source cheapness does not classify generic nonfoldable native functions as PythonUDF");
    // Genuine DuckDB two-step and collapsed projection execution.
    d::DataChunk input; input.Initialize(d::Allocator::DefaultAllocator(), {d::LogicalType::INTEGER, d::LogicalType::INTEGER}); input.SetChildCardinality(3);
    input.data[0].SetValue(0, d::Value::INTEGER(10)); input.data[0].SetValue(1, d::Value(d::LogicalType::INTEGER)); input.data[0].SetValue(2, d::Value::INTEGER(30));
    for (d::idx_t i = 0; i < 3; ++i) input.data[1].SetValue(i, d::Value::INTEGER(static_cast<int>(i)));
    auto evaluate = [&](const c::Project &p, const c::LogicalPlan::Attributes &attrs, d::DataChunk &rows) {
        cspark::CatalystExpressionCompiler local(connection, c::AttributeSeq(attrs));
        d::vector<d::unique_ptr<d::Expression>> native; d::vector<d::LogicalType> types;
        for (const auto &e : p.project_list()) { native.push_back(local.compile(e)); types.push_back(e->data_type()); }
        auto output_chunk = d::make_uniq<d::DataChunk>(); output_chunk->Initialize(d::Allocator::DefaultAllocator(), types);
        connection.context->RunFunctionInTransaction([&] { d::ExpressionExecutor executor(*connection.context, native); executor.Execute(rows, *output_chunk); });
        return output_chunk;
    };
    auto intermediate = evaluate(*lower, source->output(), input), before = evaluate(*upper, lower->output(), *intermediate), after = evaluate(*collapsed, source->output(), input);
    check(before->size() == 3 && after->size() == 3, "native projection cardinality retained");
    for (d::idx_t i = 0; i < 3; ++i) for (d::idx_t column = 0; column < 2; ++column)
        check(d::Value::NotDistinctFrom(before->GetValue(column, i), after->GetValue(column, i)), "native projection values/NULL/order differ after collapse");
}
}
int main() { try { run(); std::cout << "CollapseProject source cost/reference/renaming and native projections passed\n"; }
catch (const std::exception &e) { std::cerr << e.what() << '\n'; return 1; } }
