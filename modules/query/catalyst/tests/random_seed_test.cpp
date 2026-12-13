#include "gtest_runner.hpp"
#include "planner_conf_fixture.hpp"
#include "lemo/catalyst/analysis/analyzer.hpp"
#include "lemo/catalyst/analysis/unresolved_seed.hpp"
#include "lemo/catalyst/analysis/unresolved_relation.hpp"
#include "lemo/catalyst/expressions/random_expressions.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/expressions/with.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/catalyst/plans/normalize_plan.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include <duckdb.hpp>
#include <limits>
#include <iostream>
#include <utility>
namespace {
template<class T,class... Args> auto make_node(Args &&...args){auto access=lemo::execution::CurrentAccess::get();return lemo::catalyst::NodeFactory<T>::make(access,std::forward<Args>(args)...);}
using namespace lemo::catalyst;
namespace d = duckdb;
using E = Expression::Ptr;
void check(bool ok, const char *message) { if (!ok) throw std::runtime_error(message); }
template<class Error, class F> void rejects(F f, const std::string &text) {
    try { f(); } catch (const Error &e) { if (std::string(e.what()).find(text) != std::string::npos) return; throw; }
    throw std::runtime_error("missing rejection: " + text);
}
LogicalPlan::Ptr input() { return make_node<LocalRelation>(LogicalPlan::Attributes{}); }
PlanningBorrow<const Project> project(Expression::Children expressions, LogicalPlan::Ptr child = input()) {
    Project::ProjectList list;
    for (size_t i = 0; i < expressions.size(); ++i) list.push_back(make_node<Alias>(expressions[i], "c" + std::to_string(i)));
    return make_node<Project>(std::move(list), std::move(child));
}
E expression(const LogicalPlan::Ptr &plan, size_t i = 0) {
    return dynamic_cast<const Alias &>(*dynamic_cast<const Project &>(*plan).project_list()[i]).child();
}
int64_t seed(const E &e) {
    auto literal = CurrentAccess::get().cast<const Literal>(dynamic_cast<const ExpressionWithRandomSeed &>(*e).seed_expression());
    check(literal && literal->data_type() == d::LogicalType::BIGINT, "source new seed must be a BIGINT Literal");
    return literal->value().GetValue<int64_t>();
}
class Host final : public Analyzer {
    struct GCArgs{BaseGCArgs base;};friend struct lemo::catalyst::NodeFactory<Host>;static GCArgs prepare(PlanningOwnerAccess &access){return {prepare_base(access,{})};}
public:Host(PlanningOwnerAccess &access,GCArgs &&args)noexcept:Analyzer(access,std::move(args.base)){}
    auto owned_rule() const { return resolve_random_seed_rule(); }
protected:
    bool is_view(const std::vector<std::string> &) const override { throw UnsupportedAnalysisPath("seed fixture has no catalog"); }
    std::vector<Batch> batches() const override { return {{"Resolution component", analyzer_fixed_point(), {resolve_random_seed_rule()}}}; }
};
void permanent_descriptors() {
    auto unresolved = UnresolvedSeed::instance();
    check(!unresolved->resolved() && !unresolved->foldable() && unresolved->clone()->fast_equals(*unresolved), "source unresolved singleton");
    rejects<std::logic_error>([&] { (void)unresolved->data_type(); }, "dataType");
    rejects<std::logic_error>([&] { (void)unresolved->nullable(); }, "nullable");
    auto uniform = make_node<Rand>(); auto gaussian = make_node<Randn>();
    check(uniform->seed_expression() == unresolved && gaussian->seed_expression() == unresolved && uniform->hide_seed() && gaussian->hide_seed() &&
        uniform->sql() == "rand()" && gaussian->sql() == "randn()", "source no-argument constructors hide unresolved seed");
    for (const auto &e : Expression::Children{uniform, gaussian}) {
        check(e->stateful() && !e->nullable() && !e->deterministic() && !e->foldable() && !e->resolved() &&
            e->data_type() == d::LogicalType::DOUBLE && dynamic_cast<const Nondeterministic *>(&*e) && dynamic_cast<const RDG *>(&*e) &&
            e->has_own_pattern(TreePattern::EXPRESSION_WITH_RANDOM_SEED), "source traits and metadata without a C++ random-value kernel");
        auto changed = dynamic_cast<const ExpressionWithRandomSeed &>(*e).with_new_seed(-1);
        check(changed->resolved() && seed(changed) == -1 && changed->fresh_copy_if_contains_stateful_expression() != changed, "new BIGINT seed and fresh stateful copy");
        check(changed->clone()->fast_equals(*changed), "seed and hide flag survive source copy");
    }
    auto explicit_seed = Rand::from_seed(7);
    check(!explicit_seed->hide_seed() && explicit_seed->sql() == "rand(" + explicit_seed->child()->sql() + ')' &&
        !explicit_seed->fast_equals(*make_node<Rand>(explicit_seed->child(), true)), "explicit seed display and hide flag identity");
    auto bad = make_node<Rand>(make_node<Literal>(d::Value("bad")));
    check(!bad->resolved() && !bad->check_input_data_types().is_success(), "source input type collection rejects VARCHAR seed");
}
class Calls final:public lemo::execution::PlanningHeapObject {
    struct GCArgs{std::tuple<int> fields;};friend struct lemo::catalyst::NodeFactory<Calls>;static GCArgs prepare(PlanningOwnerAccess &){return {{0}};}
public:Calls(PlanningOwnerAccess &access,GCArgs &&args)noexcept:PlanningHeapObject(access),fields_(std::move(args.fields)){}void Trace(cppgc::Visitor *v)const override{PlanningHeapObject::Trace(v);fields_.Trace(v);}int increment()const{return fields_.get<0>()++;}int value()const{return fields_.get<0>();}
private:mutable PlanningFields<int> fields_;
};
void rule_and_owner() {
    auto calls=make_node<Calls>();auto access=CurrentAccess::get();
    auto rule=make_node<ResolveRandomSeed>(ResolveRandomSeed::SeedGenerator::make(access,calls,[](PlanningOwnerAccess &,const PlanningBorrow<const Calls> &captured)->int64_t{return captured->increment()==0?std::numeric_limits<int64_t>::min():int64_t(-17);}));
    auto uniform = make_node<Rand>(); auto gaussian = make_node<Randn>();
    auto original = project({uniform, gaussian}); auto resolved = rule->apply(original);
    check(seed(expression(resolved)) == std::numeric_limits<int64_t>::min() && seed(expression(resolved, 1)) == -17 && calls->value() == 2 && resolved->resolved(), "original expression-up order, one full-width seed per unresolved expression");
    check(uniform->seed_expression() == UnresolvedSeed::instance() && gaussian->seed_expression() == UnresolvedSeed::instance(), "source plan immutable under seed allocation");
    check(rule->apply(resolved) == resolved && calls->value() == 2, "resolved operator is not reseeded");
    auto relation = make_node<UnresolvedRelation>(std::vector<std::string>{"missing"});
    auto pending = project({make_node<Rand>()}, relation); auto after = rule->apply(pending);
    check(!after->resolved() && seed(expression(after)) == -17 && calls->value() == 3, "source rule does not require operator childrenResolved before assigning seed");
    check(rule->apply(after) == after && calls->value() == 3, "existing seed preserved even when operator remains unresolved");
    auto integer_seed = make_node<Literal>(d::Value::INTEGER(9));
    auto typed_null = make_node<Literal>(d::Value(d::LogicalType::BIGINT));
    auto existing = project({make_node<Rand>(integer_seed), make_node<Randn>(typed_null)}, relation);
    check(rule->apply(existing) == existing && calls->value() == 3, "only UnresolvedSeed matches; existing INTEGER and NULL seed expressions untouched");
    auto analyzed = project({make_node<Rand>()}); analyzed->set_analyzed();
    check(rule->apply(analyzed) == analyzed && calls->value() == 3, "analyzed subtree protection");
    auto leaf = input(); check(rule->apply(leaf) == leaf && calls->value() == 3, "unrelated pattern pruned");
    auto failing=make_node<ResolveRandomSeed>(ResolveRandomSeed::SeedGenerator::make(access,std::tuple<>{},[](PlanningOwnerAccess &,const std::tuple<> &)->int64_t{throw std::runtime_error("entropy unavailable");}));
    rejects<std::runtime_error>([&] { (void)failing->apply(original); }, "entropy unavailable");
    check(uniform->seed_expression() == UnresolvedSeed::instance(), "generator error does not commit a partial seed to source");
    auto host=make_node<Host>();
    auto owner = host->owned_rule(); auto first = host->execute(original); auto second = host->execute(original);
    check(host->owned_rule() == owner && first->resolved() && second->resolved() && host->execute(first) == first, "same Analyzer owns a persistent rule and lazy generator across executions");
    (void)seed(expression(first)); (void)seed(expression(second)); // No probabilistic assertion about distinct values.
}
class Checker final:public lemo::execution::PlanningHeapObject,public CheckAnalysis {
    struct GCArgs{GCBase base;};friend struct lemo::catalyst::NodeFactory<Checker>;static GCArgs prepare(PlanningOwnerAccess &access){return {prepare_base(access,SubqueryValidationSettings{},CheckAnalysisSettings{})};}
public:Checker(PlanningOwnerAccess &access,GCArgs &&args)noexcept:PlanningHeapObject(access),CheckAnalysis(access,std::move(args.base)){}void Trace(cppgc::Visitor *v)const override{PlanningHeapObject::Trace(v);CheckAnalysis::Trace(v);}
protected:
    bool is_view(const std::vector<std::string> &) const override { throw UnsupportedAnalysisPath("seed checker fixture has no view catalog"); }
};
void analysis_seed_validation() {
    auto checker=make_node<Checker>();
    auto attribute = make_node<AttributeReference>("a", d::LogicalType::BIGINT);
    Origin origin; origin.line = 13; origin.start_position = 6;
    auto uniform = CurrentOrigin::with_origin(origin, [&] { return make_node<Rand>(attribute); });
    auto gaussian = CurrentOrigin::with_origin(origin, [&] { return make_node<Randn>(attribute); });
    for (const auto &random : Expression::Children{uniform, gaussian}) {
        auto child = make_node<LocalRelation>(LogicalPlan::Attributes{attribute});
        auto plan = project({random}, child);
        check(plan->resolved(), "foldability validation is needed even for a typed resolved seed expression");
        try { checker->check_analysis(plan); throw std::runtime_error("nonfoldable seed was accepted"); }
        catch (const AnalysisException &e) {
            check(e.condition == "SEED_EXPRESSION_IS_UNFOLDABLE" && e.sql_state == "42K08" && e.parameters.size() == 2 &&
                e.parameters.at("seedExpr") == "\"a\"" && e.parameters.at("exprWithSeed") == AnyTreeNode::quote_json(random->sql()) &&
                e.origin.line == origin.line && e.origin.start_position == origin.start_position && !plan->analyzed(),
                "source seed foldability error, exact parameters/origin and no analysis success flag");
        }
    }
    auto valid = project({Rand::from_seed(7)});
    checker->check_analysis(valid);
    check(valid->analyzed(), "foldable seed accepted by real CheckAnalysis; no native execution claim");
    auto text = make_node<AttributeReference>("text", d::LogicalType::VARCHAR);
    auto invalid_type = project({make_node<Rand>(text)}, make_node<LocalRelation>(LogicalPlan::Attributes{text}));
    try { checker->check_analysis(invalid_type); throw std::runtime_error("invalid seed type was accepted"); }
    catch (const AnalysisException &e) { check(e.condition.find("DATATYPE_MISMATCH") == 0, "source input-type failure precedes seed foldability failure"); }
}
void normalization_and_native_rejection() {
    auto left = project({Rand::from_seed(11), make_node<Randn>(make_node<Literal>(d::Value::BIGINT(-1)), true)});
    auto right = project({Rand::from_seed(99), make_node<Randn>(make_node<Literal>(d::Value::BIGINT(2)), true)});
    check(!left->fast_equals(*right) && NormalizePlan::apply(left)->fast_equals(*NormalizePlan::apply(right)), "source comparison normalization ignores different random seeds and ExprIds");
    auto normalized = NormalizePlan::normalize_expressions(left);
    check(seed(expression(normalized)) == 0 && seed(expression(normalized, 1)) == 0 && seed(expression(left)) == 11 &&
        dynamic_cast<const Randn &>(*expression(normalized, 1)).hide_seed(), "normalization uses BIGINT zero, keeps flags and leaves execution plan unchanged");
    auto literal = make_node<Literal>(d::Value::INTEGER(3));
    auto definition = make_node<CommonExpressionDef>(literal, CommonExpressionId(101, true));
    auto reference = make_node<CommonExpressionRef>(CommonExpressionId(202, true), d::LogicalType::INTEGER, false);
    auto common = NormalizePlan::normalize_expressions(project({definition, reference}));
    auto d0 = CurrentAccess::get().cast<const CommonExpressionDef>(expression(common));
    auto r0 = CurrentAccess::get().cast<const CommonExpressionRef>(expression(common, 1));
    check(d0 && r0 && d0->id() == CommonExpressionId(0) && r0->id() == CommonExpressionId(0) && d0->child() == literal &&
        r0->data_type() == d::LogicalType::INTEGER && !r0->nullable() && definition->id() == CommonExpressionId(101, true), "source CommonExpressionId branches reset canonicalized flag and preserve fields");
    auto other = project({make_node<CommonExpressionDef>(literal, CommonExpressionId(9)), make_node<CommonExpressionRef>(CommonExpressionId(4), d::LogicalType::INTEGER, false)});
    check(NormalizePlan::apply(project({definition, reference}))->fast_equals(*NormalizePlan::apply(other)), "original common-expression definition/reference comparison oracle");
    d::DuckDB database(nullptr); d::Connection connection(database);
    lemo::CatalystExpressionCompiler compiler(connection, AttributeSeq({}));
    rejects<std::invalid_argument>([&] { (void)compiler.compile(Rand::from_seed(1)); }, "Rand");
    rejects<std::invalid_argument>([&] { (void)compiler.compile(make_node<Randn>(make_node<Literal>(d::Value::BIGINT(1)))); }, "Randn");
}
}

TEST(CatalystRandomSeed, PermanentDescriptors) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](PlanningOwnerAccess &) { permanent_descriptors(); });
}

TEST(CatalystRandomSeed, RuleAndOwner) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](PlanningOwnerAccess &) { rule_and_owner(); });
}

TEST(CatalystRandomSeed, AnalysisSeedValidation) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](PlanningOwnerAccess &) { analysis_seed_validation(); });
}

TEST(CatalystRandomSeed, NormalizationAndNativeRejection) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](PlanningOwnerAccess &) { normalization_and_native_rejection(); });
}

int main(int argc, char **argv) {
    lemo::test::initialize_planner_conf();
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
