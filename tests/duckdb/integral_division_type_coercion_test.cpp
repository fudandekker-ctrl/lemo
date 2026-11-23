#include "cspark/catalyst/analysis/integral_division_type_coercion.hpp"
#include "cspark/catalyst/analysis/unresolved_attribute.hpp"
#include "cspark/catalyst/expressions/arithmetic.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"
#include "cspark/catalyst/rules/rule_executor.hpp"
#include "cspark/native_planning/catalyst_arithmetic.hpp"
#include "cspark/native_planning/catalyst_expression.hpp"
#include <duckdb.hpp>
#include <iostream>
#include <limits>
namespace {
using namespace cspark::catalyst; namespace d = duckdb;
using E = Expression::Ptr; using P = LogicalPlan::Ptr;
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
template<class F> void rejects(F f, const std::string &text) {
    try { f(); } catch (const std::exception &e) { if (std::string(e.what()).find(text) != std::string::npos) return; throw; }
    throw std::runtime_error("expected rejection: " + text);
}
template<class T, class U> auto as(const std::shared_ptr<U> &p) {
    auto result = std::dynamic_pointer_cast<const T>(p); check(bool(result), "unexpected division shape"); return result;
}
d::Value sql_value(d::Connection &connection, const std::string &sql) {
    auto result=connection.Query(sql); result->Complete(); if(result->HasError()) result->ThrowError();
    auto rows=result->Fetch(); check(rows && rows->size()==1,"SQL oracle cardinality"); return rows->GetValue(0,0);
}
E lit(d::Value value) { return std::make_shared<Literal>(std::move(value)); }
P project(E e) { return std::make_shared<Project>(Project::ProjectList{std::make_shared<Alias>(e, "quotient")}, std::make_shared<OneRowRelation>()); }
E value(const P &p) { return as<Alias>(as<Project>(p)->project_list()[0])->child(); }
class Batch final : public RuleExecutor<LogicalPlan> {
public: explicit Batch(std::shared_ptr<const IntegralDivision> r) : rule_(std::move(r)) {}
protected:
    std::string name() const override { return "IntegralDivisionSourceBatch"; }
    std::vector<RuleExecutor<LogicalPlan>::Batch> batches() const override {
        return {{"Resolution", fixed_point(3, true, "integralDivisionTestMaxIterations"), {rule_}}};
    }
private: std::shared_ptr<const IntegralDivision> rule_;
};
void source_cases() {
    d::DuckDB db(nullptr); d::Connection connection(db); cspark::CatalystExpressionCompiler compiler(connection, AttributeSeq({}));
    std::vector<E> order;
    auto factory = [&](E e, d::LogicalType type) { order.push_back(e); return compiler.bind_cast(std::make_shared<Cast>(e, type)); };
    auto helper = std::make_shared<IntegralDivisionTypeCoercion>(factory);
    auto rule = std::make_shared<IntegralDivision>(helper, true); Batch batch(rule);
    const std::vector<std::pair<d::Value, d::Value>> cases{
        {d::Value::TINYINT(2), d::Value::TINYINT(1)}, {d::Value::SMALLINT(2), d::Value::SMALLINT(1)},
        {d::Value::INTEGER(2), d::Value::INTEGER(1)}, {d::Value::BIGINT(2), d::Value::BIGINT(1)},
        {d::Value::BIGINT(2), d::Value::TINYINT(1)}, {d::Value::SMALLINT(2), d::Value::BIGINT(1)},
        {d::Value::INTEGER(2), d::Value::BIGINT(1)}};
    for (const auto &suite : {"ordinary", "ANSI"}) for (const auto &item : cases) {
        (void)suite; order.clear(); auto left = lit(item.first), right = lit(item.second);
        auto raw = std::make_shared<IntegralDivide>(left, right); auto original = project(raw);
        const auto alias = as<Alias>(as<Project>(original)->project_list()[0]);
        raw->set_tag_value(TreeNodeTag<std::string>{"division-test"}, std::string("kept"));
        auto result_plan = batch.execute(original); auto result = as<IntegralDivide>(value(result_plan));
        const bool cast_left = item.first.type() != d::LogicalType::BIGINT, cast_right = item.second.type() != d::LogicalType::BIGINT;
        check(order.size() == size_t(cast_left) + size_t(cast_right), "only three precise signed widths cast, once at FixedPoint");
        size_t i = 0; if (cast_left) check(order[i++] == left, "left cast first"); if (cast_right) check(order[i++] == right, "right cast second");
        for (size_t j = 0; j < 2; ++j) {
            const auto child = result->children()[j]; const bool changed = j == 0 ? cast_left : cast_right;
            if (changed) { const auto cast = as<Cast>(child); check(cast->child() == raw->children()[j] && cast->data_type() == d::LogicalType::BIGINT && cast->binding_matches_input(), "native BIGINT Cast consumes original child"); }
            else check(child == raw->children()[j], "Long input identity kept");
        }
        check(result->data_type() == d::LogicalType::BIGINT && result->nullable() && result->symbol() == "/" && result->sql_operator() == "div", "fixed Long type, DivModLike nullability and original SQL roles");
        check(result->get_tag_value(TreeNodeTag<std::string>{"division-test"}) == std::optional<std::string>("kept") && as<Alias>(as<Project>(result_plan)->project_list()[0])->expr_id() == alias->expr_id(), "tags and alias identity preserved");
        check(raw->left() == left && raw->right() == right && batch.execute(result_plan)->fast_equals(*result_plan), "immutable original and stable FixedPoint");
        auto bound = cspark::bind_native_binary_arithmetic(connection, result);
        check(bound->resolved() && compiler.evaluate_constant(bound) == d::Value::BIGINT(2), "rule Casts feed real native integer-divide binder/compiler");
    }
    for (const auto type : {d::LogicalType::SQLNULL, d::LogicalType::DOUBLE, d::LogicalType::UTINYINT, d::LogicalType::HUGEINT}) {
        auto input = lit(d::Value(type)); auto raw = std::make_shared<IntegralDivide>(input, input); order.clear();
        check(helper->apply(raw) == raw && order.empty(), "NULL, floating and wider/unsigned native domains remain source-rule no-ops");
    }
    auto dv = lit(sql_value(connection,"SELECT 2::DECIMAL(6,2)")); auto dec = std::make_shared<IntegralDivide>(dv,dv);
    check(helper->apply(dec) == dec && dec->input_type().accepts_type(dv->data_type()), "Decimal descriptor family is retained without reimplementing precision");
    rejects([&] { cspark::bind_native_binary_arithmetic(connection, dec); }, "qualified unannotated BIGINT");
    auto alias_type = d::LogicalType(d::LogicalType::INTEGER).WithAlias("SignedDomain"); auto aliased = lit(d::Value(alias_type)); auto ad = std::make_shared<IntegralDivide>(aliased,aliased);
    check(helper->apply(ad) == ad, "aliased native integer is not exact source IntegerType");
    auto unresolved = std::make_shared<IntegralDivide>(std::make_shared<UnresolvedAttribute>(std::vector<std::string>{"x"}),lit(d::Value::INTEGER(2)));
    auto pending = project(unresolved); order.clear(); check(rule->apply(pending) == pending && order.empty(), "wrapper waits for unresolved children before calling helper");
    auto analyzed = project(std::make_shared<IntegralDivide>(lit(d::Value::INTEGER(2)),lit(d::Value::INTEGER(1)))); analyzed->set_analyzed(); check(rule->apply(analyzed) == analyzed, "analyzed plan skipped");
    CombinedTypeCoercionRule combined({std::make_shared<IntegralDivision>(helper)});
    check(as<IntegralDivide>(value(combined.apply(project(std::make_shared<IntegralDivide>(lit(d::Value::INTEGER(2)),lit(d::Value::INTEGER(1)))))))->left()->data_type() == d::LogicalType::BIGINT, "real Combined accepts canonical production rule id");
    IntegralDivisionTypeCoercion missing; rejects([&] { missing.apply(std::make_shared<IntegralDivide>(lit(d::Value::INTEGER(2)),lit(d::Value::BIGINT(1)))); }, "not configured");
    check(missing.apply(lit(d::Value::INTEGER(1)))->data_type() == d::LogicalType::INTEGER, "other operator is unchanged");
    IntegralDivisionTypeCoercion invalid([](E e,d::LogicalType type) { return std::make_shared<Cast>(e,type); });
    rejects([&] { invalid.apply(std::make_shared<IntegralDivide>(lit(d::Value::INTEGER(2)),lit(d::Value::INTEGER(1)))); }, "incompatible descriptor");
}
void native_errors_and_lifetime() {
    d::DuckDB db(nullptr); d::Connection connection(db); cspark::CatalystExpressionCompiler compiler(connection, AttributeSeq({}));
    auto bind = [&](E left,E right,EvalMode mode=EvalMode::Ansi) { return cspark::bind_native_binary_arithmetic(connection,std::make_shared<IntegralDivide>(left,right,mode)); };
    auto longlit = [](int64_t n) { return lit(d::Value::BIGINT(n)); };
    for (auto pair : std::vector<std::pair<int64_t,int64_t>>{{3,2},{-3,2},{3,-2},{-3,-2},{std::numeric_limits<int64_t>::max(),1}}) {
        auto expr = bind(longlit(pair.first),longlit(pair.second)); auto oracle = sql_value(connection,"SELECT "+std::to_string(pair.first)+"::BIGINT // "+std::to_string(pair.second)+"::BIGINT");
        check(d::Value::NotDistinctFrom(compiler.evaluate_constant(expr),oracle), "signed integer quotients use independent native SQL oracle");
        check(expr->nullable() && expr->throwable() && !expr->can_commute() && expr->function()->can_reassociate() == false, "native fallibility and ordered division cannot commute/reassociate");
    }
    const E missing = lit(d::Value(d::LogicalType::BIGINT));
    check(compiler.evaluate_constant(bind(missing,longlit(2))).IsNull() && compiler.evaluate_constant(bind(longlit(2),missing)).IsNull() && compiler.evaluate_constant(bind(missing,longlit(0))).IsNull(), "native NULL/zero behavior");
    rejects([&] { compiler.evaluate_constant(bind(longlit(1),longlit(0))); }, "zero");
    rejects([&] { compiler.evaluate_constant(bind(longlit(std::numeric_limits<int64_t>::min()),longlit(-1))); }, "Overflow");
    auto bad=compiler.bind_cast(std::make_shared<Cast>(lit(d::Value("bad")),d::LogicalType::BIGINT));
    auto error_left=bind(bad,missing);
    auto optimized_null=sql_value(connection,"SELECT CAST('bad' AS BIGINT) // NULL::BIGINT");
    check(optimized_null.IsNull(), "optimized native SQL folds NULL and is not an oracle for a raw expression error");
    rejects([&] { compiler.evaluate_constant(error_left); }, "bad");
    for (auto mode : {EvalMode::Legacy,EvalMode::Try}) rejects([&] { bind(longlit(2),longlit(1),mode); }, "legacy/TRY");
    auto a=std::make_shared<AttributeReference>("a",d::LogicalType::BIGINT), b=std::make_shared<AttributeReference>("b",d::LogicalType::BIGINT);
    auto ordered=bind(a,b), swapped=bind(b,a); check(!ordered->can_commute() && !ordered->semantic_equals(*swapped), "nonfoldable division stays ordered");
    auto stale=as<IntegralDivide>(ordered->with_new_children({lit(d::Value::DOUBLE(1)),b}));
    check(!stale->binding_matches_input() && !stale->resolved(), "changed input type invalidates native definition"); rejects([&] { compiler.compile(stale); }, "requires a resolved expression");
    rejects([&] { cspark::restore_native_binary_arithmetic(connection,*stale); }, "valid native definition provider");
    check(!std::make_shared<IntegralDivide>(a,b,EvalMode::Legacy,ordered->function())->binding_matches_input(), "mode mismatched native facts cannot be reused");
    check(!std::make_shared<IntegralDivide>(longlit(1),longlit(1),EvalMode::Legacy)->check_divide_overflow() && as<IntegralDivide>(ordered)->check_divide_overflow(), "source overflow flag uses exact Long and mode");
    std::shared_ptr<const BinaryArithmetic> retained;
    { d::DuckDB producer_db(nullptr);d::Connection producer(producer_db);retained=cspark::bind_native_binary_arithmetic(producer,std::make_shared<IntegralDivide>(longlit(7),longlit(2))); }
    check(compiler.evaluate_constant(retained)==d::Value::BIGINT(3), "owned native descriptor restores after producer database destroyed");
    auto setting=connection.Query("SET error_on_division_by_zero=false"); check(!setting->HasError(), "native setting fixture");
    rejects([&] { bind(longlit(7),longlit(2)); }, "error_on_division_by_zero=true");
    rejects([&] { compiler.evaluate_constant(retained); }, "error_on_division_by_zero=true");
}
}
int main() { try { source_cases();native_errors_and_lifetime();std::cout << "IntegralDivision source rule and native contracts passed\n"; } catch(const std::exception &e) { std::cerr<<e.what()<<'\n';return 1; } }
