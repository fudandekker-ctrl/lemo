#include "cspark/catalyst/analysis/resolve_up_cast.hpp"
#include "cspark/catalyst/analysis/check_analysis.hpp"
#include "cspark/catalyst/analysis/unresolved_relation.hpp"
#include "cspark/catalyst/analysis/unresolved_attribute.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include "cspark/catalyst/plans/logical/local_relation.hpp"
#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"
#include "cspark/catalyst/rules/rule_executor.hpp"
#include "cspark/native_planning/catalyst_expression.hpp"
#include <duckdb.hpp>
#include <duckdb/function/cast/cast_function_set.hpp>
#include <iostream>
namespace {
using namespace cspark::catalyst;
namespace d = duckdb;
using E = Expression::Ptr;
void check(bool ok, const char *message) { if (!ok) throw std::runtime_error(message); }
template<class Error, class F> void rejects(F action, const std::string &message) {
    try { action(); } catch (const Error &e) { if (std::string(e.what()).find(message) != std::string::npos) return; throw; }
    throw std::runtime_error("missing expected rejection: " + message);
}
std::shared_ptr<const LocalRelation> input() { return std::make_shared<LocalRelation>(LogicalPlan::Attributes{}); }
std::shared_ptr<const Project> project(E e, LogicalPlan::Ptr child = input()) {
    return std::make_shared<Project>(Project::ProjectList{std::make_shared<Alias>(std::move(e), "out")}, std::move(child));
}
E value(const LogicalPlan::Ptr &p) {
    return dynamic_cast<const Alias &>(*dynamic_cast<const Project &>(*p).project_list()[0]).child();
}
class Executor final : public RuleExecutor<LogicalPlan> {
public:
    explicit Executor(std::shared_ptr<const Rule<LogicalPlan>> rule) : rule_(std::move(rule)) {}
    std::string name() const override { return "UpCastResolutionComponents"; }
protected:
    std::vector<Batch> batches() const override { return {{"Resolution component", fixed_point(10, true), {rule_}}}; }
private:
    std::shared_ptr<const Rule<LogicalPlan>> rule_;
};
struct Fixture {
    d::DuckDB database{nullptr};
    d::Connection connection{database};
    cspark::CatalystExpressionCompiler compiler{connection, AttributeSeq({})};
    int qualifications = 0, bindings = 0;
    std::shared_ptr<const UpCastResolution> resolution(bool loose = false) {
        return std::make_shared<UpCastResolution>(UpCastResolution::NativeBindings{
            [this](const auto &from, const auto &to) { ++qualifications; return compiler.qualify_up_cast(from, to); },
            [this](const auto &cast) { ++bindings; return compiler.bind_cast(cast); }}, loose);
    }
};
void descriptors_and_traversal() {
    Fixture f; auto resolver = f.resolution(); auto rule = std::make_shared<ResolveUpCast>(resolver);
    auto literal = std::make_shared<Literal>(d::Value::TINYINT(7));
    auto upcast = std::make_shared<UpCast>(literal, d::LogicalType::INTEGER, std::vector<std::string>{"field", "root"});
    auto clone = std::dynamic_pointer_cast<const UpCast>(upcast->clone());
    check(clone && clone->fast_equals(*upcast) && clone->walked_type_path() == std::vector<std::string>({"field", "root"}) &&
        !clone->resolved() && !clone->foldable() && clone->has_own_pattern(TreePattern::UP_CAST), "permanent source descriptor, fields, clone and pattern");
    check(upcast->as_code() == "UpCast(" + literal->as_code() + ",\"INTEGER\",[\"field\",\"root\"])",
        "source product code view retains child, native target and complete path");
    check(!upcast->fast_equals(*std::make_shared<UpCast>(literal, d::LogicalType::BIGINT, std::vector<std::string>{"field", "root"})) &&
        !upcast->fast_equals(*std::make_shared<UpCast>(literal, d::LogicalType::INTEGER)), "target and object path participate in identity");
    auto unresolved = std::make_shared<UnresolvedAttribute>(std::vector<std::string>{"a"});
    auto pending = project(std::make_shared<UpCast>(unresolved, d::LogicalType::BIGINT));
    check(rule->apply(pending) == pending && f.qualifications == 0, "unresolved expression waits without consulting native types");
    auto unresolved_relation = std::make_shared<UnresolvedRelation>(std::vector<std::string>{"missing"});
    auto pending_operator = project(upcast, unresolved_relation);
    check(rule->apply(pending_operator) == pending_operator && f.qualifications == 0, "unresolved operator children guard precedes expression resolution");
    auto analyzed = project(upcast); analyzed->set_analyzed();
    check(rule->apply(analyzed) == analyzed && f.qualifications == 0, "source analyzed protection");
    auto leaf = input(); check(rule->apply(leaf) == leaf, "unrelated operator pruned");
    auto nested = project(std::make_shared<UpCast>(upcast, d::LogicalType::BIGINT));
    auto first = rule->apply(nested);
    auto outer = std::dynamic_pointer_cast<const UpCast>(value(first));
    check(outer && std::dynamic_pointer_cast<const Cast>(outer->child()) && f.qualifications == 1 && f.bindings == 1,
        "source operator-up but expression-down: inner cast resolves before outer is revisited");
    auto result = Executor(rule).execute(first);
    check(result->resolved() && value(result)->data_type() == d::LogicalType::BIGINT &&
        f.compiler.evaluate_constant(value(result)) == d::Value::BIGINT(7), "original fixed point completes nested native Casts and real value");
    rejects<std::invalid_argument>([&] { (void)f.compiler.compile(upcast); }, "resolved expression");
}
void qualification_and_errors() {
    Fixture f; ResolveUpCast rule(f.resolution());
    auto integer = std::make_shared<Literal>(d::Value::INTEGER(7));
    auto widened = std::dynamic_pointer_cast<const Cast>(value(rule.apply(project(std::make_shared<UpCast>(integer, d::LogicalType::BIGINT)))));
    check(widened && widened->child() == integer && widened->binding_matches_input() && widened->mode() == CastMode::Native &&
        f.compiler.evaluate_constant(widened) == d::Value::BIGINT(7), "qualified type-only native conversion preserves exact child and value");
    auto null = std::make_shared<Literal>(d::Value(d::LogicalType::INTEGER));
    auto null_cast = value(rule.apply(project(std::make_shared<UpCast>(null, d::LogicalType::BIGINT))));
    check(f.compiler.evaluate_constant(null_cast).IsNull(), "qualified NULL conversion delegated to DuckDB");
    auto from = std::make_shared<AttributeReference>("b", d::LogicalType::BIGINT);
    Origin origin; origin.line = 9; origin.start_position = 4;
    auto narrow = CurrentOrigin::with_origin(origin, [&] { return std::make_shared<UpCast>(from, d::LogicalType::INTEGER,
        std::vector<std::string>{"- field b", "- root object"}); });
    try { (void)rule.apply(project(narrow)); throw std::runtime_error("narrowing was accepted"); }
    catch (const AnalysisException &e) {
        check(e.condition == "CANNOT_UP_CAST_DATATYPE" && e.sql_state == "42846" && e.parameters.size() == 4 &&
            e.parameters.at("expression") == "b" && e.parameters.at("sourceType") == "\"BIGINT\"" &&
            e.parameters.at("targetType") == "\"INTEGER\"" && e.parameters.at("details") ==
            "The type path of the target object is:\n- field b\n- root object\nYou can either add an explicit cast to the input data or choose a higher precision type of the field in the target object" &&
            e.origin.line == origin.line && e.origin.start_position == origin.start_position, "source structured error, object path and failing origin");
    }
    check(!f.compiler.qualify_up_cast(d::LogicalType::FLOAT, d::LogicalType::DOUBLE).has_value(), "unproven floating domain is unknown, not false");
    rejects<UnsupportedAnalysisPath>([&] { (void)rule.apply(project(std::make_shared<UpCast>(integer, d::LogicalType::DOUBLE))); }, "not qualified");
    auto aliased = d::LogicalType(d::LogicalType::INTEGER).WithAlias("custom_type");
    check(!f.compiler.qualify_up_cast(aliased, d::LogicalType::BIGINT).has_value(), "alias semantics require separate qualification");
    auto text = std::make_shared<Literal>(d::Value("7"));
    ResolveUpCast loose(f.resolution(true));
    rejects<UnsupportedAnalysisPath>([&] { (void)loose.apply(project(std::make_shared<UpCast>(text, d::LogicalType::BIGINT))); }, "legacy loose");
    auto still_numeric = loose.apply(project(std::make_shared<UpCast>(integer, d::LogicalType::BIGINT)));
    check(still_numeric->resolved(), "deferred legacy string branch does not disable qualified numeric resolution");
}
bool never_execute(d::Vector &, d::Vector &, d::idx_t, d::CastParameters &) { throw std::runtime_error("custom cast must not execute"); }
void decimal_and_contracts() {
    Fixture f; auto resolver = f.resolution(); ResolveUpCast rule(resolver);
    auto decimal = std::make_shared<Literal>(d::Value("123456789012345678901234567890").DefaultCastAs(d::LogicalType::DECIMAL(38, 0)));
    auto general = std::make_shared<UpCast>(decimal, DecimalUpCastTarget::AnyPrecisionAndScale, std::vector<std::string>{"root decimal"});
    check(value(rule.apply(project(general))) == decimal && f.qualifications == 0 && f.bindings == 0 &&
        decimal->data_type() == d::LogicalType::DECIMAL(38, 0), "SPARK-31750 generic decimal keeps exact native precision, scale and child identity");
    rejects<std::logic_error>([&] { (void)resolver->resolve(std::make_shared<UpCast>(decimal, DecimalUpCastTarget::AnyPrecisionAndScale)); }, "object type path");
    auto integer = std::make_shared<Literal>(d::Value::INTEGER(1));
    rejects<UnsupportedAnalysisPath>([&] { (void)resolver->resolve(std::make_shared<UpCast>(integer, DecimalUpCastTarget::AnyPrecisionAndScale)); }, "default native target");
    auto dec = value(rule.apply(project(std::make_shared<UpCast>(std::make_shared<Literal>(d::Value("12.34").DefaultCastAs(d::LogicalType::DECIMAL(4, 2))), d::LogicalType::DECIMAL(8, 3)))));
    check(f.compiler.evaluate_constant(dec).ToString() == "12.340", "native decimal widening preserves exact value");
    rejects<std::invalid_argument>([] { (void)UpCastResolution(UpCastResolution::NativeBindings{}); }, "same-query");
    UpCastResolution bad({[](const auto &, const auto &) { return std::optional<bool>(true); },
        [&](const auto &cast) { return f.compiler.bind_cast(std::make_shared<Cast>(std::make_shared<Literal>(d::Value::INTEGER(99)), cast->data_type())); }});
    rejects<std::logic_error>([&] { (void)bad.resolve(std::make_shared<UpCast>(integer, d::LogicalType::BIGINT)); }, "changed the qualified cast contract");
    d::CastFunctionSet::Get(*f.connection.context).RegisterCastFunction(d::LogicalType::INTEGER, d::LogicalType::BIGINT, d::BoundCastInfo(never_execute));
    check(!f.compiler.qualify_up_cast(d::LogicalType::INTEGER, d::LogicalType::BIGINT).has_value(), "registered cast override is unknown without invoking its kernel");
    rejects<UnsupportedAnalysisPath>([&] { (void)resolver->resolve(std::make_shared<UpCast>(integer, d::LogicalType::BIGINT)); }, "not qualified");
}
}
int main() {
    try { descriptors_and_traversal(); qualification_and_errors(); decimal_and_contracts(); std::cout << "UpCast contracts passed\n"; return 0; }
    catch (const std::exception &e) { std::cerr << e.what() << '\n'; return 1; }
}
