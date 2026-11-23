#include "planner_conf_fixture.hpp"
#include "cspark/catalyst/optimizer/optimize_one_row_relation_subquery.hpp"
#include "cspark/catalyst/optimizer/pull_out_nested_data_outer_ref_expressions.hpp"
#include "cspark/catalyst/optimizer/optimizer_services.hpp"
#include "cspark/catalyst/optimizer/column_pruning.hpp"
#include "cspark/catalyst/analysis/cleanup_aliases.hpp"
#include "cspark/catalyst/expressions/scalar_subquery.hpp"
#include "cspark/catalyst/expressions/lateral_subquery.hpp"
#include "cspark/catalyst/expressions/sub_expr_utils.hpp"
#include "cspark/catalyst/expressions/generators.hpp"
#include "cspark/catalyst/plans/logical/local_relation.hpp"
#include "cspark/catalyst/plans/logical/domain_join.hpp"
#include "cspark/native_planning/catalyst_arithmetic.hpp"
#include "cspark/native_planning/catalyst_expression.hpp"
#include <duckdb/execution/expression_executor.hpp>
#include <duckdb/main/client_context.hpp>
#include <iostream>
namespace {
using namespace cspark::catalyst;
namespace d = duckdb;
using LP = LogicalPlan::Ptr;
using Expr = Expression::Ptr;
using Names = Project::ProjectList;
void check(bool v, const char *message) { if (!v) throw std::runtime_error(message); }
template<class T, class U> auto as(const std::shared_ptr<U> &value) {
    auto result = std::dynamic_pointer_cast<const T>(value); check(bool(result), "unexpected subquery preparation shape"); return result;
}
template<class F> void rejects(F action, const char *part) {
    try { action(); } catch (const std::exception &e) { if (std::string(e.what()).find(part) != std::string::npos) return; throw; }
    throw std::runtime_error("expected rejection: " + std::string(part));
}
auto attribute(const char *name) { return std::make_shared<AttributeReference>(name, d::LogicalType::INTEGER); }
auto literal(int n) { return std::make_shared<Literal>(d::Value::INTEGER(n)); }
auto alias(Expr e, const char *name) { return std::make_shared<Alias>(std::move(e), name); }
auto outer(const AttributePtr &a) { return std::make_shared<OuterReference>(a); }
auto row() { return std::make_shared<OneRowRelation>(); }
auto project(Names list, LP child) { return std::make_shared<Project>(std::move(list), std::move(child)); }
Expr output(const LP &p) { return as<Alias>(as<Project>(p)->project_list()[0])->child(); }
class Volatile final : public UnaryExpression {
public:
    explicit Volatile(Ptr child) : UnaryExpression(std::move(child)) {}
    d::LogicalType data_type() const override { return child()->data_type(); }
    bool nullable() const override { return true; }
    bool deterministic() const override { return false; }
    bool foldable() const override { return false; }
    std::string node_name() const override { return "VolatilePlanningFixture"; }
    std::string arg_string(size_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    Ptr copy_with_children(Children c) const override { return std::make_shared<Volatile>(c.at(0)); }
    bool same_parameters(const Expression &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
};
class Host final : public Optimizer {
public:
    Host(std::shared_ptr<const OptimizerServices> services, bool recurse = false) : Optimizer(nullptr, settings(std::move(services))), recurse_(recurse) {}
    using Optimizer::pullup_correlated_expressions_batch;
    using Optimizer::subquery_batch;
    std::vector<Batch> default_batches() const override {
        if (recurse_) return {pullup_correlated_expressions_batch(), subquery_batch()};
        return {pullup_correlated_expressions_batch()};
    }
private:
    static OptimizerSettings settings(std::shared_ptr<const OptimizerServices> services) { OptimizerSettings s; s.services = std::move(services); return s; }
    const bool recurse_;
};
class SourceBatch final : public RuleExecutor<LogicalPlan> {
protected:
    std::string name() const override { return "SourceOneRowSubquery"; }
    std::vector<Batch> batches() const override {
        return {{"Subquery", once, {std::make_shared<OptimizeOneRowRelationSubquery>(), std::make_shared<PullupCorrelatedPredicates>(DecorrelateInnerQueryServices{})}},
            {"Cleanup", fixed_point(10), {std::make_shared<CleanupAliases>()}}};
    }
};
struct Fixture {
    d::DuckDB db{nullptr}; d::Connection connection{db};
    AttributePtr a = attribute("a"), b = attribute("b");
    LP left = std::make_shared<LocalRelation>(LogicalPlan::Attributes{a, b});
    cspark::CatalystExpressionCompiler compiler{connection, AttributeSeq({a,b})};
    auto add(Expr a, Expr b) { return cspark::bind_native_binary_arithmetic(connection, std::make_shared<Add>(a,b,EvalMode::Ansi)); }
    auto scalar(LP plan, Expression::Children attrs = {}) { return std::make_shared<ScalarSubquery>(std::move(plan), std::move(attrs)); }
    auto host(Expr value) { return project({alias(value, "result")}, left); }
    auto services() {
        auto s = std::make_shared<OptimizerServices>();
        s->decorrelation.domain.bind_comparison = [&](auto e) { return compiler.bind_comparison(e); };
        return s;
    }
};
void one_row_contracts() {
    Fixture f; OptimizeOneRowRelationSubquery rule;
    auto sub = f.scalar(project({alias(outer(f.a), "inner")}, row()), {f.a});
    auto p = f.host(sub); auto optimized = SourceBatch().execute(p);
    check(output(optimized)->fast_equals(*f.a) && as<Project>(optimized)->child() == f.left, "source scalar plus CleanupAliases inlines outer reference");
    auto aliased = f.scalar(std::make_shared<SubqueryAlias>("s", sub->plan()), {f.a});
    check(!SubqueryExpression<LogicalPlan>::has_subquery(*output(rule.apply(f.host(aliased)))), "SubqueryAlias stripped by original extractor");
    auto a1 = alias(outer(f.a), "a1"), b1 = alias(outer(f.b), "b1");
    auto inner = project({alias(f.add(a1->to_attribute(), b1->to_attribute()), "sum")}, project({a1,b1}, row()));
    auto nested = f.host(f.scalar(inner, {f.a,f.b}));
    auto inlined = rule.apply(nested);
    check(!SubqueryExpression<LogicalPlan>::has_subquery(*output(inlined)) && !SubExprUtils::contains_outer(*output(inlined)), "multiple project extraction preserves native Add after stripping outer references");
    const auto repeated = [&] {
        auto expensive = alias(f.add(outer(f.a),outer(f.b)), "expensive");
        return f.host(f.scalar(project({alias(f.add(expensive->to_attribute(),expensive->to_attribute()),"twice")}, project({expensive},row())),{f.a,f.b}));
    };
    OptimizeOneRowRelationSubqueryOptions no_duplication; no_duplication.always_inline = false;
    auto conservative = repeated();
    check(OptimizeOneRowRelationSubquery(no_duplication).apply(conservative) == conservative, "alwaysInline=false retains duplicated noncheap expression on query-owned tree");
    auto permissive = repeated();
    check(!SubqueryExpression<LogicalPlan>::has_subquery(*output(rule.apply(permissive))), "alwaysInline=true permits duplicate producer on independent query tree");
    auto nested_sub = f.scalar(project({alias(outer(a1->to_attribute()), "s")}, row()), {a1->to_attribute()});
    auto recursive = f.host(f.scalar(project({alias(nested_sub, "nested")}, project({a1}, row())), {f.a}));
    check(!SubqueryExpression<LogicalPlan>::has_subquery(*output(rule.apply(recursive))), "explicit held-plan traversal eliminates nested correlated one-row projections");
    OptimizeOneRowRelationSubqueryOptions disabled; disabled.enabled = false;
    check(OptimizeOneRowRelationSubquery(disabled).apply(p) == p, "query rule disabled returns same tree");
    auto condition = f.compiler.bind_comparison(std::make_shared<EqualTo>(outer(f.a), literal(1)));
    auto filtered = project({alias(outer(f.a), "v")}, std::make_shared<Filter>(condition, row()));
    auto blocked = f.host(f.scalar(filtered, {f.a})); check(rule.apply(blocked) == blocked, "Filter is not a one-row projection shape");
    auto nested_blocked = f.scalar(project({alias(f.scalar(filtered,{f.a}), "nested_bad")}, row()), {f.a});
    auto nested_blocked_host = f.host(nested_blocked);
    check(rule.apply(nested_blocked_host) == nested_blocked_host,
        "nonoptimizable nested correlated scalar prevents otherwise eligible outer projection inline");
    auto lateral_nested = std::make_shared<LateralSubquery>(nested_blocked->plan(),Expression::Children{f.a});
    auto lateral_blocked = std::make_shared<LateralJoin>(f.left,lateral_nested,std::make_shared<Inner>(),std::nullopt);
    check(rule.apply(lateral_blocked) == lateral_blocked,"nested correlated lateral guard uses original right plan");
    auto volatile_alias = alias(std::make_shared<Volatile>(outer(f.a)), "r");
    auto volatile_plan = project({volatile_alias->to_attribute()}, project({volatile_alias}, row()));
    auto volatile_host = f.host(f.scalar(volatile_plan, {f.a}));
    check(rule.apply(volatile_host) == volatile_host, "non-deterministic producer prevents CollapseProject, not a name-based random check");
    auto joined_sub = std::make_shared<ScalarSubquery>(sub->plan(), Expression::Children{f.a}, ExprId::new_expr_id(), Expression::Children{Literal::true_literal()});
    auto joined = f.host(joined_sub); check(rule.apply(joined) == joined, "nonempty scalar joinCond blocks inline");
    auto invalid = f.host(f.scalar(project({alias(literal(1), "one"), alias(literal(2), "two")}, row())));
    rejects([&] { rule.apply(invalid); }, "exactly one");
    for (const auto &kind : std::vector<JoinType::Ptr>{std::make_shared<Inner>(), std::make_shared<LeftOuter>(), std::make_shared<Cross>()}) {
        auto right = std::make_shared<LateralSubquery>(project({alias(outer(f.a), "x"), alias(outer(f.b), "y")}, row()), Expression::Children{f.a,f.b});
        auto lateral = std::make_shared<LateralJoin>(f.left, right, kind, std::nullopt);
        auto result = as<Project>(rule.apply(lateral));
        check(result->child() == f.left && result->project_list().size() == 4 && !SubExprUtils::has_outer_references(*result), "all original lateral join kinds become left projection");
        auto conditional = std::make_shared<LateralJoin>(f.left, right, kind, Literal::true_literal());
        check(rule.apply(conditional) == conditional, "explicit lateral ON prevents inline");
    }
    auto right_conditions = std::make_shared<LateralSubquery>(sub->plan(),Expression::Children{f.a},ExprId::new_expr_id(),Expression::Children{Literal::true_literal()});
    auto join_conditions = std::make_shared<LateralJoin>(f.left,right_conditions,std::make_shared<Inner>(),std::nullopt);
    check(rule.apply(join_conditions) == join_conditions,"right subquery joinCond independently prevents lateral inline");
    auto arr = std::make_shared<AttributeReference>("arr", d::LogicalType::LIST(d::LogicalType::INTEGER));
    auto left = std::make_shared<LocalRelation>(LogicalPlan::Attributes{arr});
    auto generator = std::make_shared<Explode>(outer(arr)); auto col = attribute("element");
    auto generate = std::make_shared<Generate>(generator, std::vector<int32_t>{}, false, "g", LogicalPlan::Attributes{col}, row());
    for (bool with_project : {false,true}) {
        LP right_plan = with_project ? LP(project({alias(col, "renamed")}, generate)) : LP(generate);
        auto right = std::make_shared<LateralSubquery>(right_plan, Expression::Children{arr});
        auto lateral = std::make_shared<LateralJoin>(left, right, std::make_shared<Inner>(), std::nullopt);
        auto result = rule.apply(lateral); auto found = as<Generate>(result->find([](const LP &p) { return dynamic_cast<const Generate *>(p.get()); }));
        check(found->child() == left && found->generator_output()[0]->expr_id() == col->expr_id() && !SubExprUtils::has_outer_references(*found), "source bare/projected lateral Generate moves onto left input");
        if (with_project) check(as<Project>(result)->project_list().size() == 2, "projected Generate retains original left outputs");
    }
    auto services = f.services(); Host batches(services);
    auto pullup = batches.pullup_correlated_expressions_batch(), recursive_batch = batches.subquery_batch();
    check(pullup.name == "Pullup Correlated Expressions" && pullup.rules.size() == 3 && pullup.strategy.kind == Host::Strategy::Kind::Once &&
        recursive_batch.name == "Subquery" && recursive_batch.rules.size() == 2 && recursive_batch.strategy.kind == Host::Strategy::Kind::FixedPoint && recursive_batch.strategy.max_iterations == 1,
        "real default batches retain original Once versus FixedPoint(1)");
    const std::string prefix = "org.apache.spark.sql.catalyst.optimizer.";
    check(pullup.rules[0]->rule_name() == prefix+"OptimizeOneRowRelationSubquery" && pullup.rules[1]->rule_name() == prefix+"PullOutNestedDataOuterRefExpressions" &&
        pullup.rules[2]->rule_name() == prefix+"PullupCorrelatedPredicates" && recursive_batch.rules[0]->rule_name().find("OptimizeSubqueries") != std::string::npos,
        "source default rule order");
    check(!SubqueryExpression<LogicalPlan>::has_subquery(*output(Host(services,true).execute(nested))), "same-owner recursive default batch component consumes scalar tree");
    rejects([&] { rule.apply(nullptr); }, "null plan");
}
void map_contracts() {
    Fixture f;
    AttributePtr map = std::make_shared<AttributeReference>("m", d::LogicalType::MAP(d::LogicalType::INTEGER,d::LogicalType::INTEGER));
    auto key = attribute("key"); auto c = attribute("c");
    LP left = std::make_shared<LocalRelation>(LogicalPlan::Attributes{map,key});
    LP right = std::make_shared<LocalRelation>(LogicalPlan::Attributes{c});
    auto lookup = std::make_shared<GetMapValue>(outer(map), literal(7));
    auto condition = f.compiler.bind_comparison(std::make_shared<GreaterThan>(lookup,c));
    auto inner = project({c},std::make_shared<Filter>(condition,right));
    auto s1 = f.scalar(inner,{map}), s2 = f.scalar(inner,{map});
    auto source = project({alias(s1,"s1"),alias(s2,"s2")},left);
    PullOutNestedDataOuterRefExpressions rule;
    auto result = as<Project>(rule.apply(source)); auto middle = as<Project>(result->child()); auto lower = as<Project>(middle->child());
    check(lower->project_list().size() == 3 && result->output()[0]->expr_id() == source->output()[0]->expr_id(), "one shared lookup projection across two subqueries; original outer output restored");
    auto extracted = as<Alias>(lower->project_list().back());
    check(as<GetMapValue>(extracted->child())->child()->fast_equals(*map), "outer wrappers stripped only into new outer projection");
    for (const auto &value : middle->project_list()) {
        auto sub = as<ScalarSubquery>(as<Alias>(value)->child());
        check(sub->outer_attrs().size() == 1 && sub->outer_attrs()[0]->references().contains(*extracted) && sub->references().contains(*extracted), "outer attrs recomputed to protect extracted alias from column pruning");
        check(!sub->plan()->exists([](const LP &p) { return std::any_of(p->expressions().begin(),p->expressions().end(),[](const Expr &e) {
            return e->exists([](const Expr &x) { return dynamic_cast<const GetMapValue *>(x.get()); }); }); }), "inner references extracted scalar instead of MAP value lookup");
    }
    auto same_name = map->new_instance()->to_attribute();
    auto second_lookup = std::make_shared<GetMapValue>(outer(same_name),literal(7));
    auto second_inner = project({alias(second_lookup,"v")},row());
    auto identities = project({alias(s1,"first"),alias(f.scalar(second_inner,{same_name}),"second")},
        std::make_shared<LocalRelation>(LogicalPlan::Attributes{map,same_name,key}));
    auto identities_result = as<Project>(rule.apply(identities));
    auto identities_lower = as<Project>(as<Project>(identities_result->child())->child());
    check(identities_lower->project_list().size() == 5,"same-name MAP attributes with distinct full ExprIds never share an extracted alias");
    auto pruned = ColumnPruning().apply(result);
    check(pruned->exists([&](const LP &p) { return p->output_set().contains(*extracted); }),"real ColumnPruning retains extracted correlation value");
    check(s1->outer_attrs()[0] == map && result->output().size() == source->output().size(), "original scalar and output arity immutable");
    check(rule.apply(result)->fast_equals(*result), "pullout idempotence");
    check(PullOutNestedDataOuterRefExpressions(false).apply(source) == source, "native configuration off preserves original");
    auto local_key = std::make_shared<GetMapValue>(outer(map), c);
    auto local_inner = project({alias(local_key,"v")},right);
    auto local = project({alias(f.scalar(local_inner,{map}),"sub")},left);
    check(rule.apply(local) == local, "inner key reference forbids outer-only extraction");
    auto outer_key = std::make_shared<GetMapValue>(outer(map), outer(key));
    auto outer_host = project({alias(f.scalar(project({alias(outer_key,"v")},row()),{map,key}),"sub")},left);
    auto outer_result = as<Project>(rule.apply(outer_host));
    check(as<Project>(as<Project>(outer_result->child())->child())->project_list().size() == 3, "outer key is allowed and strip handles both outer operands");
    auto join = std::make_shared<Join>(left,right,std::make_shared<Inner>(),f.compiler.bind_comparison(std::make_shared<EqualTo>(s1,c)));
    check(rule.apply(join) == join, "binary Join unsupported as outer host by original rule");
    auto services = f.services();
    auto pulled = Host(services).execute(source);
    auto consumer = pulled->find([](const LP &p) { return std::any_of(p->expressions().begin(),p->expressions().end(),[](const Expr &e) { return SubqueryExpression<LogicalPlan>::has_subquery(*e); }); });
    check(bool(consumer), "real original Pullup batch retains scalar consumer");
    bool pulled_condition = false;
    for (const auto &e : consumer->expressions()) e->foreach([&](const Expr &x) {
        if (const auto *sub = dynamic_cast<const ScalarSubquery *>(x.get())) {
            pulled_condition |= !sub->join_cond().empty();
            for (const auto &ref : sub->outer_attrs()) check(ref->data_type().id() != d::LogicalTypeId::MAP, "decorrelation consumes extracted integer key rather than MAP");
        }
    });
    check(pulled_condition, "actual DecorrelateInnerQuery/Pullup produced join conditions");
    rejects([&] { rule.apply(nullptr); }, "null plan");
}
void native_inline_values() {
    Fixture f;
    auto first = alias(outer(f.a),"x"), second = alias(outer(f.b),"y");
    auto inner = project({alias(f.add(first->to_attribute(),second->to_attribute()),"sum")},project({first,second},row()));
    auto result = OptimizeOneRowRelationSubquery().apply(f.host(f.scalar(inner,{f.a,f.b})));
    auto fixture = f.connection.Query("SELECT a,b,(SELECT a+b) expected FROM (VALUES (1::INTEGER,2::INTEGER),(NULL::INTEGER,3),(1,2),(-4,7)) t(a,b)");
    check(!fixture->HasError(),"independent native scalar SQL oracle"); auto rows = fixture->Fetch();
    d::DataChunk data; data.Initialize(d::Allocator::DefaultAllocator(),{d::LogicalType::INTEGER,d::LogicalType::INTEGER}); data.SetChildCardinality(rows->size());
    data.data[0].Reference(rows->data[0]); data.data[1].Reference(rows->data[1]);
    auto compiled = f.compiler.compile(as<Project>(result)->project_list()[0]);
    f.connection.context->RunFunctionInTransaction([&] {
        d::ExpressionExecutor executor(*f.connection.context,*compiled); d::Vector values(compiled->GetReturnType()); executor.ExecuteExpression(data,values);
        for (d::idx_t i=0;i<rows->size();++i) check(d::Value::NotDistinctFrom(values.GetValue(i),rows->GetValue(2,i)),"rewritten scalar native Add preserves independent values/NULL/duplicates");
    });
}
}
int main() { cspark::test::initialize_planner_conf(); try { one_row_contracts(); map_contracts(); native_inline_values(); std::cout<<"subquery preparation contracts passed\n"; return 0; }
catch (const std::exception &e) { std::cerr<<e.what()<<'\n'; return 1; } }
