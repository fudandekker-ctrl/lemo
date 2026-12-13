#include "gtest_runner.hpp"
#include "lemo/catalyst/analysis/resolve_up_cast.hpp"
#include "lemo/execution/planning_heap.hpp"
#include "../../../../tests/planning_fixture.hpp"
#include "lemo/catalyst/trees/planning_callable.hpp"
#include "lemo/native_planning/planning_connection.hpp"
#include "lemo/catalyst/analysis/check_analysis.hpp"
#include "lemo/catalyst/analysis/unresolved_relation.hpp"
#include "lemo/catalyst/analysis/unresolved_attribute.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/catalyst/rules/rule_executor.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include <duckdb.hpp>
#include <duckdb/function/cast/cast_function_set.hpp>
#include <iostream>
namespace {
using namespace lemo::catalyst;
namespace d = duckdb;
using lemo::test::planning_node;
using lemo::test::planning_cast;
using E = Expression::Ptr;
void check(bool ok, const char *message) { if (!ok) throw std::runtime_error(message); }
template<class Error, class F> void rejects(F action, const std::string &message) {
    try { action(); } catch (const Error &e) { if (std::string(e.what()).find(message) != std::string::npos) return; throw; }
    throw std::runtime_error("missing expected rejection: " + message);
}
lemo::execution::PlanningBorrow<const LocalRelation> input() { return planning_node<LocalRelation>(LogicalPlan::Attributes{}); }
lemo::execution::PlanningBorrow<const Project> project(E e, LogicalPlan::Ptr child = input()) {
    return planning_node<Project>(Project::ProjectList{planning_node<Alias>(std::move(e), "out")}, std::move(child));
}
E value(const LogicalPlan::Ptr &p) {
    return dynamic_cast<const Alias &>(*dynamic_cast<const Project &>(*p).project_list()[0]).child();
}
class Executor final : public RuleExecutor<LogicalPlan> {
    using Fields = PlanningFields<StoredBatches>;
    struct GCArgs { Fields fields; };
    friend struct lemo::catalyst::NodeFactory<Executor>;
    static GCArgs prepare(PlanningOwnerAccess &access, lemo::execution::PlanningBorrow<const Rule<LogicalPlan>> rule) {
        Batch batch{"Resolution component", fixed_point(10, true), {rule}};
        StoredBatches stored;
        stored.push_back(batch.store(access));
        return {Fields(std::make_tuple(std::move(stored)))};
    }
public:
    Executor(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : RuleExecutor(access), fields_(std::move(args.fields)) {}
    std::string name() const override { return "UpCastResolutionComponents"; }
    void Trace(cppgc::Visitor *visitor) const override { RuleExecutor::Trace(visitor); fields_.Trace(visitor); }
protected:
    std::vector<Batch> batches() const override {
        auto access = lemo::execution::CurrentAccess::get();
        std::vector<Batch> result;
        for (const auto &stored : fields_.get<0>()) result.push_back(Batch::load(access, stored));
        return result;
    }
private:
    const Fields fields_;
};
class NativeState final : public lemo::execution::PlanningHeapObject {
    using Fields = PlanningFields<QualifiedNative<lemo::NativePlanningConnection>, int, int>;
    struct GCArgs { Fields fields; };
    friend struct lemo::catalyst::NodeFactory<NativeState>;
    static GCArgs prepare(PlanningOwnerAccess &, lemo::NativePlanningConnection connection) {
        return {Fields(std::make_tuple(qualify_native(std::move(connection)), 0, 0))};
    }
public:
    NativeState(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : PlanningHeapObject(access), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *visitor) const override { PlanningHeapObject::Trace(visitor); fields_.Trace(visitor); }
    int qualifications() const { return fields_.get<1>(); }
    int bindings() const { return fields_.get<2>(); }
    std::optional<bool> qualify(const d::LogicalType &from, const d::LogicalType &to) const {
        ++fields_.get<1>();
        lemo::CatalystExpressionCompiler compiler(*fields_.get<0>().get().get(), AttributeSeq({}));
        return compiler.qualify_up_cast(from, to);
    }
    lemo::execution::PlanningBorrow<const Cast> bind(const lemo::execution::PlanningBorrow<const Cast> &cast, bool bad) const {
        lemo::CatalystExpressionCompiler compiler(*fields_.get<0>().get().get(), AttributeSeq({}));
        if (bad) return compiler.bind_cast(planning_node<Cast>(planning_node<Literal>(d::Value::INTEGER(99)), cast->data_type()));
        ++fields_.get<2>();
        return compiler.bind_cast(cast);
    }
private:
    mutable Fields fields_;
};
struct Fixture {
    d::DuckDB database{nullptr};
    lemo::NativePlanningConnection lease = lemo::NativePlanningConnection::create(std::make_unique<d::Connection>(database));
    d::Connection &connection = *lease.get();
    lemo::CatalystExpressionCompiler compiler{connection, AttributeSeq({})};
    lemo::execution::PlanningBorrow<const NativeState> state = planning_node<NativeState>(lease);
    lemo::execution::PlanningBorrow<const UpCastResolution> resolution(bool loose = false, bool bad = false) {
        auto access = lemo::execution::CurrentAccess::get();
        using Captures = std::tuple<lemo::execution::PlanningBorrow<const NativeState>, bool>;
        using Can = decltype(UpCastResolution::NativeBindings::can_up_cast);
        using Bind = decltype(UpCastResolution::NativeBindings::bind_cast);
        Captures captures{state, bad};
        auto can = Can::make(access, captures, [](PlanningOwnerAccess &, const Captures &values,
            const d::LogicalType &from, const d::LogicalType &to) -> std::optional<bool> {
            return std::get<1>(values) ? std::optional<bool>(true) : std::get<0>(values)->qualify(from, to);
        });
        auto bind = Bind::make(access, captures, [](PlanningOwnerAccess &, const Captures &values,
            const lemo::execution::PlanningBorrow<const Cast> &cast) -> lemo::execution::PlanningBorrow<const Cast> {
            return std::get<0>(values)->bind(cast, std::get<1>(values));
        });
        return planning_node<UpCastResolution>(UpCastResolution::NativeBindings{can, bind}, loose);
    }
};
void descriptors_and_traversal() {
    Fixture f; auto resolver = f.resolution(); auto rule = planning_node<ResolveUpCast>(resolver);
    auto literal = planning_node<Literal>(d::Value::TINYINT(7));
    auto upcast = planning_node<UpCast>(literal, d::LogicalType::INTEGER, std::vector<std::string>{"field", "root"});
    auto clone = planning_cast<const UpCast>(upcast->clone());
    check(clone && clone->fast_equals(*upcast) && clone->walked_type_path() == std::vector<std::string>({"field", "root"}) &&
        !clone->resolved() && !clone->foldable() && clone->has_own_pattern(TreePattern::UP_CAST), "permanent source descriptor, fields, clone and pattern");
    check(upcast->as_code() == "UpCast(" + literal->as_code() + ",\"INTEGER\",[\"field\",\"root\"])",
        "source product code view retains child, native target and complete path");
    check(!upcast->fast_equals(*planning_node<UpCast>(literal, d::LogicalType::BIGINT, std::vector<std::string>{"field", "root"})) &&
        !upcast->fast_equals(*planning_node<UpCast>(literal, d::LogicalType::INTEGER)), "target and object path participate in identity");
    auto unresolved = planning_node<UnresolvedAttribute>(std::vector<std::string>{"a"});
    auto pending = project(planning_node<UpCast>(unresolved, d::LogicalType::BIGINT));
    check(rule->apply(pending) == pending && f.state->qualifications() == 0, "unresolved expression waits without consulting native types");
    auto unresolved_relation = planning_node<UnresolvedRelation>(std::vector<std::string>{"missing"});
    auto pending_operator = project(upcast, unresolved_relation);
    check(rule->apply(pending_operator) == pending_operator && f.state->qualifications() == 0, "unresolved operator children guard precedes expression resolution");
    auto analyzed = project(upcast); analyzed->set_analyzed();
    check(rule->apply(analyzed) == analyzed && f.state->qualifications() == 0, "source analyzed protection");
    auto leaf = input(); check(rule->apply(leaf) == leaf, "unrelated operator pruned");
    auto nested = project(planning_node<UpCast>(upcast, d::LogicalType::BIGINT));
    auto first = rule->apply(nested);
    auto outer = planning_cast<const UpCast>(value(first));
    check(outer && planning_cast<const Cast>(outer->child()) && f.state->qualifications() == 1 && f.state->bindings() == 1,
        "source operator-up but expression-down: inner cast resolves before outer is revisited");
    auto result = planning_node<Executor>(rule)->execute(first);
    check(result->resolved() && value(result)->data_type() == d::LogicalType::BIGINT &&
        f.compiler.evaluate_constant(value(result)) == d::Value::BIGINT(7), "original fixed point completes nested native Casts and real value");
    rejects<std::invalid_argument>([&] { (void)f.compiler.compile(upcast); }, "resolved expression");
}
void qualification_and_errors() {
    Fixture f; auto rule = planning_node<ResolveUpCast>(f.resolution());
    auto integer = planning_node<Literal>(d::Value::INTEGER(7));
    auto widened = planning_cast<const Cast>(value(rule->apply(project(planning_node<UpCast>(integer, d::LogicalType::BIGINT)))));
    check(widened && widened->child() == integer && widened->binding_matches_input() && widened->mode() == CastMode::Native &&
        f.compiler.evaluate_constant(widened) == d::Value::BIGINT(7), "qualified type-only native conversion preserves exact child and value");
    auto null = planning_node<Literal>(d::Value(d::LogicalType::INTEGER));
    auto null_cast = value(rule->apply(project(planning_node<UpCast>(null, d::LogicalType::BIGINT))));
    check(f.compiler.evaluate_constant(null_cast).IsNull(), "qualified NULL conversion delegated to DuckDB");
    auto from = planning_node<AttributeReference>("b", d::LogicalType::BIGINT);
    Origin origin; origin.line = 9; origin.start_position = 4;
    auto narrow = CurrentOrigin::with_origin(origin, [&] { return planning_node<UpCast>(from, d::LogicalType::INTEGER,
        std::vector<std::string>{"- field b", "- root object"}); });
    try { (void)rule->apply(project(narrow)); throw std::runtime_error("narrowing was accepted"); }
    catch (const AnalysisException &e) {
        check(e.condition == "CANNOT_UP_CAST_DATATYPE" && e.sql_state == "42846" && e.parameters.size() == 4 &&
            e.parameters.at("expression") == "b" && e.parameters.at("sourceType") == "\"BIGINT\"" &&
            e.parameters.at("targetType") == "\"INTEGER\"" && e.parameters.at("details") ==
            "The type path of the target object is:\n- field b\n- root object\nYou can either add an explicit cast to the input data or choose a higher precision type of the field in the target object" &&
            e.origin.line == origin.line && e.origin.start_position == origin.start_position, "source structured error, object path and failing origin");
    }
    check(!f.compiler.qualify_up_cast(d::LogicalType::FLOAT, d::LogicalType::DOUBLE).has_value(), "unproven floating domain is unknown, not false");
    rejects<UnsupportedAnalysisPath>([&] { (void)rule->apply(project(planning_node<UpCast>(integer, d::LogicalType::DOUBLE))); }, "not qualified");
    auto aliased = d::LogicalType(d::LogicalType::INTEGER).WithAlias("custom_type");
    check(!f.compiler.qualify_up_cast(aliased, d::LogicalType::BIGINT).has_value(), "alias semantics require separate qualification");
    auto text = planning_node<Literal>(d::Value("7"));
    auto loose = planning_node<ResolveUpCast>(f.resolution(true));
    rejects<UnsupportedAnalysisPath>([&] { (void)loose->apply(project(planning_node<UpCast>(text, d::LogicalType::BIGINT))); }, "legacy loose");
    auto still_numeric = loose->apply(project(planning_node<UpCast>(integer, d::LogicalType::BIGINT)));
    check(still_numeric->resolved(), "deferred legacy string branch does not disable qualified numeric resolution");
}
bool never_execute(d::Vector &, d::Vector &, d::idx_t, d::CastParameters &) { throw std::runtime_error("custom cast must not execute"); }
void decimal_and_contracts() {
    Fixture f; auto resolver = f.resolution(); auto rule = planning_node<ResolveUpCast>(resolver);
    auto decimal = planning_node<Literal>(d::Value("123456789012345678901234567890").DefaultCastAs(d::LogicalType::DECIMAL(38, 0)));
    auto general = planning_node<UpCast>(decimal, DecimalUpCastTarget::AnyPrecisionAndScale, std::vector<std::string>{"root decimal"});
    check(value(rule->apply(project(general))) == decimal && f.state->qualifications() == 0 && f.state->bindings() == 0 &&
        decimal->data_type() == d::LogicalType::DECIMAL(38, 0), "SPARK-31750 generic decimal keeps exact native precision, scale and child identity");
    rejects<std::logic_error>([&] { (void)resolver->resolve(planning_node<UpCast>(decimal, DecimalUpCastTarget::AnyPrecisionAndScale)); }, "object type path");
    auto integer = planning_node<Literal>(d::Value::INTEGER(1));
    rejects<UnsupportedAnalysisPath>([&] { (void)resolver->resolve(planning_node<UpCast>(integer, DecimalUpCastTarget::AnyPrecisionAndScale)); }, "default native target");
    auto dec = value(rule->apply(project(planning_node<UpCast>(planning_node<Literal>(d::Value("12.34").DefaultCastAs(d::LogicalType::DECIMAL(4, 2))), d::LogicalType::DECIMAL(8, 3)))));
    check(f.compiler.evaluate_constant(dec).ToString() == "12.340", "native decimal widening preserves exact value");
    rejects<std::invalid_argument>([] { (void)planning_node<UpCastResolution>(UpCastResolution::NativeBindings{}); }, "same-query");
    auto bad = f.resolution(false, true);
    rejects<std::logic_error>([&] { (void)bad->resolve(planning_node<UpCast>(integer, d::LogicalType::BIGINT)); }, "changed the qualified cast contract");
    d::CastFunctionSet::Get(*f.connection.context).RegisterCastFunction(d::LogicalType::INTEGER, d::LogicalType::BIGINT, d::BoundCastInfo(never_execute));
    check(!f.compiler.qualify_up_cast(d::LogicalType::INTEGER, d::LogicalType::BIGINT).has_value(), "registered cast override is unknown without invoking its kernel");
    rejects<UnsupportedAnalysisPath>([&] { (void)resolver->resolve(planning_node<UpCast>(integer, d::LogicalType::BIGINT)); }, "not qualified");
}
}

TEST(CatalystUpCast, DescriptorsAndTraversal) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](lemo::execution::PlanningOwnerAccess &) { descriptors_and_traversal(); });
    host.close();
}

TEST(CatalystUpCast, QualificationAndErrors) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](lemo::execution::PlanningOwnerAccess &) { qualification_and_errors(); });
    host.close();
}

TEST(CatalystUpCast, DecimalAndContracts) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](lemo::execution::PlanningOwnerAccess &) { decimal_and_contracts(); });
    host.close();
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
