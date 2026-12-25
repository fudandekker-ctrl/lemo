#include "gtest_runner.hpp"
#include "../../../../tests/planning_fixture.hpp"
#include "../../../query/execution/tests/managed_physical_fixture.hpp"
#include "../../../query/catalyst/tests/planner_conf_fixture.hpp"
#include "lemo/native_planning/planning_connection.hpp"
#include "lemo/catalyst/analysis/integral_division_type_coercion.hpp"
#include "lemo/catalyst/analysis/unresolved_attribute.hpp"
#include "lemo/catalyst/expressions/arithmetic.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/catalyst/rules/rule_executor.hpp"
#include "lemo/native_planning/catalyst_arithmetic.hpp"
#include "lemo/duckdb/binding_environment.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include <duckdb.hpp>
#include <iostream>
#include <limits>
namespace {
using namespace lemo::catalyst; namespace d = duckdb;
using lemo::test::planning_node;using lemo::test::planning_cast;
using E = Expression::Ptr; using P = LogicalPlan::Ptr;
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
template<class F> void rejects(F f, const std::string &text) {
    try { f(); } catch (const std::exception &e) { if (std::string(e.what()).find(text) != std::string::npos) return; throw; }
    throw std::runtime_error("expected rejection: " + text);
}
template<class T, class U> auto as(const PlanningBorrow<U> &p) {
    auto result = planning_cast<const T>(p); check(bool(result), "unexpected division shape"); return result;
}
d::Value sql_value(d::Connection &connection, const std::string &sql) {
    auto result=connection.Query(sql); result->Complete(); if(result->HasError()) result->ThrowError();
    auto rows=result->Fetch(); check(rows && rows->size()==1,"SQL oracle cardinality"); return rows->GetValue(0,0);
}
E lit(d::Value value) { return planning_node<Literal>(std::move(value)); }
P project(E e) { return planning_node<Project>(Project::ProjectList{planning_node<Alias>(e, "quotient")}, planning_node<OneRowRelation>()); }
E value(const P &p) { return as<Alias>(as<Project>(p)->project_list()[0])->child(); }
class Batch final : public RuleExecutor<LogicalPlan> {
    struct GCArgs{std::tuple<cppgc::Member<const IntegralDivision>> fields;};friend struct lemo::catalyst::NodeFactory<Batch>;
    static GCArgs prepare(PlanningOwnerAccess &access,PlanningBorrow<const IntegralDivision> rule){return {{access.member(rule)}};}
public:
    Batch(PlanningOwnerAccess &access,GCArgs &&args)noexcept:RuleExecutor(access),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *visitor)const override{RuleExecutor::Trace(visitor);fields_.Trace(visitor);}
protected:
    std::string name() const override { return "IntegralDivisionSourceBatch"; }
    std::vector<RuleExecutor<LogicalPlan>::Batch> batches() const override {auto access=CurrentAccess::get();return {{"Resolution",fixed_point(3,true,"integralDivisionTestMaxIterations"),{access.local(fields_.get<0>())}}};}
private:PlanningFields<cppgc::Member<const IntegralDivision>> fields_;
};
class CastOrder final:public lemo::execution::PlanningHeapObject {
    struct GCArgs{};friend struct lemo::catalyst::NodeFactory<CastOrder>;static GCArgs prepare(PlanningOwnerAccess &){return {};}
public:
    CastOrder(PlanningOwnerAccess &access,GCArgs &&)noexcept:PlanningHeapObject(access){}
    void record(const E &value)const{fields_.get<0>().push_back(CurrentAccess::get().member(value));}
    auto values()const{return member_view(fields_.get<0>());}void clear()const{fields_.get<0>().clear();}
    void Trace(cppgc::Visitor *visitor)const override{PlanningHeapObject::Trace(visitor);fields_.Trace(visitor);}
private:mutable PlanningFields<std::vector<cppgc::Member<const Expression>>> fields_{std::tuple<std::vector<cppgc::Member<const Expression>>>{}};
};
void source_cases() {
    d::DuckDB db(nullptr);auto owner=lemo::NativePlanningConnection::create(std::make_unique<d::Connection>(db));auto &connection=*owner.get();lemo::CatalystExpressionCompiler compiler(connection,AttributeSeq({}));
    auto order=planning_node<CastOrder>();auto access=CurrentAccess::get();
    using Capture=std::tuple<QualifiedNative<lemo::NativePlanningConnection>,PlanningBorrow<const CastOrder>>;
    auto factory=CastSupport::CastFactory::make(access,Capture{qualify_native(owner),order},[](PlanningOwnerAccess &,const Capture &values,E e,d::LogicalType type)->PlanningBorrow<const Cast>{std::get<1>(values)->record(e);lemo::CatalystExpressionCompiler compiler(*std::get<0>(values).get().get(),AttributeSeq({}));return compiler.bind_cast(planning_node<Cast>(e,type));});
    auto helper = planning_node<IntegralDivisionTypeCoercion>(factory);
    auto rule = planning_node<IntegralDivision>(helper, true); auto batch=planning_node<Batch>(rule);
    const std::vector<std::pair<d::Value, d::Value>> cases{
        {d::Value::TINYINT(2), d::Value::TINYINT(1)}, {d::Value::SMALLINT(2), d::Value::SMALLINT(1)},
        {d::Value::INTEGER(2), d::Value::INTEGER(1)}, {d::Value::BIGINT(2), d::Value::BIGINT(1)},
        {d::Value::BIGINT(2), d::Value::TINYINT(1)}, {d::Value::SMALLINT(2), d::Value::BIGINT(1)},
        {d::Value::INTEGER(2), d::Value::BIGINT(1)}};
    for (const auto &item : cases) {
        order->clear(); auto left = lit(item.first), right = lit(item.second);
        auto raw = planning_node<IntegralDivide>(left, right); auto original = project(raw);
        const auto alias = as<Alias>(as<Project>(original)->project_list()[0]);
        raw->set_tag_value(TreeNodeTag<std::string>{"division-test"}, std::string("kept"));
        auto result_plan = batch->execute(original); auto result = as<IntegralDivide>(value(result_plan));
        const bool cast_left = item.first.type() != d::LogicalType::BIGINT, cast_right = item.second.type() != d::LogicalType::BIGINT;
        check(order->values().size() == size_t(cast_left) + size_t(cast_right), "only three precise signed widths cast, once at FixedPoint");
        size_t i = 0; if (cast_left) check(order->values()[i++] == left, "left cast first"); if (cast_right) check(order->values()[i++] == right, "right cast second");
        for (size_t j = 0; j < 2; ++j) {
            const auto child = result->children()[j]; const bool changed = j == 0 ? cast_left : cast_right;
            if (changed) { const auto cast = as<Cast>(child); check(cast->child() == raw->children()[j] && cast->data_type() == d::LogicalType::BIGINT && cast->binding_matches_input(), "native BIGINT Cast consumes original child"); }
            else check(child == raw->children()[j], "Long input identity kept");
        }
        check(result->data_type() == d::LogicalType::BIGINT && result->nullable() && result->symbol() == "/" && result->sql_operator() == "div", "fixed Long type, DivModLike nullability and original SQL roles");
        check(result->get_tag_value(TreeNodeTag<std::string>{"division-test"}) == std::optional<std::string>("kept") && as<Alias>(as<Project>(result_plan)->project_list()[0])->expr_id() == alias->expr_id(), "tags and alias identity preserved");
        check(raw->left() == left && raw->right() == right && batch->execute(result_plan)->fast_equals(*result_plan), "immutable original and stable FixedPoint");
        auto bound = lemo::bind_native_binary_arithmetic(connection, result);
        check(bound->resolved() && compiler.evaluate_constant(bound) == d::Value::BIGINT(2), "rule Casts feed real native integer-divide binder/compiler");
    }
    for (const auto type : {d::LogicalType::SQLNULL, d::LogicalType::DOUBLE, d::LogicalType::UTINYINT, d::LogicalType::HUGEINT}) {
        auto input = lit(d::Value(type)); auto raw = planning_node<IntegralDivide>(input, input); order->clear();
        check(helper->apply(raw) == raw && order->values().empty(), "NULL, floating and wider/unsigned native domains remain source-rule no-ops");
    }
    auto dv = lit(sql_value(connection,"SELECT 2::DECIMAL(6,2)")); auto dec = planning_node<IntegralDivide>(dv,dv);
    check(helper->apply(dec) == dec && dec->input_type().accepts_type(dv->data_type()), "Decimal descriptor family is retained without reimplementing precision");
    rejects([&] { lemo::bind_native_binary_arithmetic(connection, dec); }, "qualified unannotated BIGINT");
    auto alias_type = d::LogicalType(d::LogicalType::INTEGER).WithAlias("SignedDomain"); auto aliased = lit(d::Value(alias_type)); auto ad = planning_node<IntegralDivide>(aliased,aliased);
    check(helper->apply(ad) == ad, "aliased native integer is not exact source IntegerType");
    auto unresolved = planning_node<IntegralDivide>(planning_node<UnresolvedAttribute>(std::vector<std::string>{"x"}),lit(d::Value::INTEGER(2)));
    auto pending = project(unresolved); order->clear(); check(rule->apply(pending) == pending && order->values().empty(), "wrapper waits for unresolved children before calling helper");
    auto analyzed = project(planning_node<IntegralDivide>(lit(d::Value::INTEGER(2)),lit(d::Value::INTEGER(1)))); analyzed->set_analyzed(); check(rule->apply(analyzed) == analyzed, "analyzed plan skipped");
    auto combined=planning_node<CombinedTypeCoercionRule>(CombinedTypeCoercionRule::Rules{planning_node<IntegralDivision>(helper)});
    check(as<IntegralDivide>(value(combined->apply(project(planning_node<IntegralDivide>(lit(d::Value::INTEGER(2)),lit(d::Value::INTEGER(1)))))))->left()->data_type() == d::LogicalType::BIGINT, "real Combined accepts canonical production rule id");
    auto missing=planning_node<IntegralDivisionTypeCoercion>(); rejects([&] { missing->apply(planning_node<IntegralDivide>(lit(d::Value::INTEGER(2)),lit(d::Value::BIGINT(1)))); }, "not configured");
    check(missing->apply(lit(d::Value::INTEGER(1)))->data_type() == d::LogicalType::INTEGER, "other operator is unchanged");
    auto invalid=planning_node<IntegralDivisionTypeCoercion>(CastSupport::CastFactory::make(access,std::tuple<>{},[](PlanningOwnerAccess &,const std::tuple<> &,E e,d::LogicalType type)->PlanningBorrow<const Cast>{return planning_node<Cast>(e,type);}));
    rejects([&] { invalid->apply(planning_node<IntegralDivide>(lit(d::Value::INTEGER(2)),lit(d::Value::INTEGER(1)))); }, "incompatible descriptor");
}
void native_errors_and_lifetime() {
    d::DuckDB db(nullptr); d::Connection connection(db); lemo::CatalystExpressionCompiler compiler(connection, AttributeSeq({}));
    auto bind = [&](E left,E right,EvalMode mode=EvalMode::Ansi) { return lemo::bind_native_binary_arithmetic(connection,planning_node<IntegralDivide>(left,right,mode)); };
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
    auto bad=compiler.bind_cast(planning_node<Cast>(lit(d::Value("bad")),d::LogicalType::BIGINT));
    auto error_left=bind(bad,missing);
    auto optimized_null=sql_value(connection,"SELECT CAST('bad' AS BIGINT) // NULL::BIGINT");
    check(optimized_null.IsNull(), "optimized native SQL folds NULL and is not an oracle for a raw expression error");
    rejects([&] { compiler.evaluate_constant(error_left); }, "bad");
    rejects([&] { bind(longlit(2), longlit(1), EvalMode::Legacy); },
        "Spark legacy binary arithmetic requires native engine support");
    rejects([&] { bind(longlit(2), longlit(1), EvalMode::Try); },
        "native TRY arithmetic currently requires Add, Subtract or Multiply");
    auto a=planning_node<AttributeReference>("a",d::LogicalType::BIGINT), b=planning_node<AttributeReference>("b",d::LogicalType::BIGINT);
    auto ordered=bind(a,b), swapped=bind(b,a); check(!ordered->can_commute() && !ordered->semantic_equals(*swapped), "nonfoldable division stays ordered");
    auto stale=as<IntegralDivide>(ordered->with_new_children({lit(d::Value::DOUBLE(1)),b}));
    check(!stale->binding_matches_input() && !stale->resolved(), "changed input type invalidates native definition"); rejects([&] { compiler.compile(stale); }, "requires a resolved expression");
    rejects([&] { lemo::restore_native_binary_arithmetic(connection,*stale); }, "valid native definition provider");
    check(!planning_node<IntegralDivide>(a,b,EvalMode::Legacy,ordered->function())->binding_matches_input(), "mode mismatched native facts cannot be reused");
    check(!planning_node<IntegralDivide>(longlit(1),longlit(1),EvalMode::Legacy)->check_divide_overflow() && as<IntegralDivide>(ordered)->check_divide_overflow(), "source overflow flag uses exact Long and mode");
    PlanningBorrow<const BinaryArithmetic> retained;
    { d::DuckDB producer_db(nullptr);d::Connection producer(producer_db);retained=lemo::bind_native_binary_arithmetic(producer,planning_node<IntegralDivide>(longlit(7),longlit(2))); }
    check(compiler.evaluate_constant(retained)==d::Value::BIGINT(3), "owned native descriptor restores after producer database destroyed");
    d::DuckDB spark_db(nullptr);
    d::Connection spark_nullable(spark_db);
    lemo::configure_binding_dialect(spark_nullable, lemo::SqlDialect::Spark, lemo::DivisionPolicy::Null);
    rejects([&] {
        lemo::bind_native_binary_arithmetic(spark_nullable, planning_node<IntegralDivide>(longlit(7), longlit(0)));
    }, "mode conflicts with the division policy");
    auto nullable = lemo::bind_native_binary_arithmetic(spark_nullable,
        planning_node<IntegralDivide>(longlit(7), longlit(0), EvalMode::Legacy));
    lemo::CatalystExpressionCompiler nullable_compiler(spark_nullable, AttributeSeq({}));
    check(nullable_compiler.evaluate_constant(nullable).IsNull(), "non-ANSI Spark DIV returns NULL");
    d::DuckDB altered_db(nullptr);
    d::Connection altered(altered_db);
    auto setting=altered.Query("SET error_on_division_by_zero=false");
    check(!setting->HasError(), "native setting fixture");
    rejects([&] {
        lemo::bind_native_binary_arithmetic(altered, planning_node<IntegralDivide>(longlit(7), longlit(2)));
    }, "error_on_division_by_zero=true");
    lemo::CatalystExpressionCompiler altered_compiler(altered, AttributeSeq({}));
    rejects([&] { altered_compiler.evaluate_constant(retained); }, "error_on_division_by_zero=true");
}
}

TEST(CatalystIntegralDivisionTypeCoercion, SourceCases) {
    lemo::test::physical::owner_run([] {
        source_cases();
    });
}

TEST(CatalystIntegralDivisionTypeCoercion, NativeErrorsAndLifetime) {
    lemo::test::physical::owner_run([] {
        native_errors_and_lifetime();
    });
}

int main(int argc, char **argv) {
    lemo::test::initialize_planner_conf();
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
