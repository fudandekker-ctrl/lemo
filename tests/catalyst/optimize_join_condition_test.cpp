#include "planner_conf_fixture.hpp"
#include "cspark/catalyst/optimizer/optimize_join_condition.hpp"
#include "cspark/catalyst/optimizer/optimizer.hpp"
#include "cspark/catalyst/plans/logical/local_relation.hpp"
#include "cspark/catalyst/expressions/boolean_expressions.hpp"
#include "cspark/catalyst/expressions/null_expressions.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include "cspark/catalyst/expressions/conditional_expressions.hpp"
#include "cspark/catalyst/rules/rule_executor.hpp"
#include "cspark/native_planning/catalyst_expression.hpp"
#include <iostream>

// Spark 4.0.1 / 29434ea: OptimizeJoinCondition.scala and its suite.
// Extra context eligibility is the explicitly approved native adaptation.
namespace {
using namespace cspark::catalyst;
using Expr = Expression::Ptr;
using LP = LogicalPlan::Ptr;
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
template<class F> void rejects(F action, const char *fragment) {
    try { action(); } catch (const std::exception &error) {
        check(std::string(error.what()).find(fragment) != std::string::npos,"unexpected rejection"); return;
    }
    throw std::runtime_error("expected explicit rejection");
}
// Describes volatile evaluation only; never substitutes for a native evaluator.
class Volatile final : public UnevaluableExpression<UnaryExpression> {
public:
    explicit Volatile(Ptr child) : UnevaluableExpression(std::move(child)) {}
    bool deterministic() const override { return false; }
    duckdb::LogicalType data_type() const override { return duckdb::LogicalType::BOOLEAN; }
    bool nullable() const override { return true; }
    std::string node_name() const override { return "VolatileFixture"; }
    std::string arg_string(size_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    Ptr copy_with_children(Children children) const override { return std::make_shared<Volatile>(children.at(0)); }
    bool same_parameters(const Expression &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
};
class Executor final : public RuleExecutor<LogicalPlan> {
public:
    explicit Executor(OptimizeJoinCondition::EqualityFactory factory) : factory_(std::move(factory)) {}
protected:
    std::string name() const override { return "OptimizeJoinConditionFixture"; }
    std::vector<Batch> batches() const override {
        return {{"Optimize join condition",fixed_point(1),{std::make_shared<OptimizeJoinCondition>(factory_)}}};
    }
private:
    OptimizeJoinCondition::EqualityFactory factory_;
};
// Source-supported defaultBatches extension used only to exercise real exclusion.
class ExclusionFixture final : public Optimizer {
public:
    ExclusionFixture(OptimizeJoinCondition::EqualityFactory factory, OptimizerSettings settings)
        : Optimizer(nullptr,std::move(settings)), factory_(std::move(factory)) {}
    std::vector<Batch> default_batches() const override {
        return {{"Optimize join condition",fixed_point(1),{std::make_shared<OptimizeJoinCondition>(factory_)}}};
    }
private:
    OptimizeJoinCondition::EqualityFactory factory_;
};
class Unassembled final : public Optimizer {
public:
    Unassembled() : Optimizer(nullptr) {}
};
struct Fixture {
    duckdb::DuckDB database{nullptr};
    duckdb::Connection connection{database};
    AttributePtr a = std::make_shared<AttributeReference>("key",duckdb::LogicalType::INTEGER);
    AttributePtr b = std::make_shared<AttributeReference>("key",duckdb::LogicalType::INTEGER);
    cspark::CatalystExpressionCompiler compiler{connection,AttributeSeq({a,b})};
    LP left = std::make_shared<LocalRelation>(LogicalPlan::Attributes{a});
    LP right = std::make_shared<LocalRelation>(LogicalPlan::Attributes{b});
    int binds = 0;
    OptimizeJoinCondition::EqualityFactory factory() {
        return [this](const Expr &l,const Expr &r) {
            ++binds;
            return std::dynamic_pointer_cast<const EqualNullSafe>(
                compiler.bind_comparison(std::make_shared<EqualNullSafe>(l,r)));
        };
    }
    Expr pattern(const Expr &l,const Expr &r,bool reverse_or=false,bool reverse_null=false) {
        auto equal = compiler.bind_comparison(std::make_shared<EqualTo>(l,r));
        Expr both = std::make_shared<And>(std::make_shared<IsNull>(reverse_null?r:l),
            std::make_shared<IsNull>(reverse_null?l:r));
        return reverse_or ? Expr(std::make_shared<Or>(both,equal)) : Expr(std::make_shared<Or>(equal,both));
    }
    auto join(Expr condition,JoinType::Ptr type=std::make_shared<Inner>()) {
        return std::make_shared<Join>(left,right,std::move(type),condition,
            JoinHint{HintInfo{BROADCAST},HintInfo{SHUFFLE_MERGE}});
    }
};
auto result(const LP &plan) {
    auto join=std::dynamic_pointer_cast<const Join>(plan);
    check(bool(join),"result Join"); return join;
}
void source_shapes() {
    Fixture f; Executor executor(f.factory()); OptimizeJoinCondition rule(f.factory());
    std::vector<JoinType::Ptr> types{std::make_shared<Inner>(),std::make_shared<Cross>(),
        std::make_shared<LeftOuter>(),std::make_shared<RightOuter>(),std::make_shared<FullOuter>(),
        std::make_shared<LeftSemi>(),std::make_shared<LeftAnti>(),std::make_shared<LeftSingle>()};
    TreeNodeTag<std::string> tag{"join-condition-test"};
    for (const auto &type:types) for (bool swap_or:{false,true}) for (bool swap_null:{false,true}) {
        auto input=f.join(f.pattern(f.a,f.b,swap_or,swap_null),type);
        input->set_tag_value(tag,std::string("join"));
        auto output=result(executor.execute(input));
        auto equal=std::dynamic_pointer_cast<const EqualNullSafe>(*output->condition());
        check(equal && equal->resolved() && equal->left()==f.a && equal->right()==f.b,"native null-safe equality preserves operands");
        check(output->left()==f.left && output->right()==f.right && output->join_type()==type &&
            output->hint()==input->hint() && output->same_output(*input),"join identity/output/type/hints retained");
        check(output->get_tag_value(tag)==input->get_tag_value(tag),"plan tags retained");
        check(rule.apply(output)==output && input->condition()!=output->condition(),"stable result and immutable input");
    }
    auto target=f.pattern(f.a,f.b);
    // Bound clone has the same ExprId: semantic matching must not require pointer identity.
    auto equal=f.compiler.bind_comparison(std::make_shared<EqualTo>(f.a,f.b));
    auto cloned=std::make_shared<Or>(equal,std::make_shared<And>(std::make_shared<IsNull>(f.a->clone()),std::make_shared<IsNull>(f.b)));
    check(bool(std::dynamic_pointer_cast<const EqualNullSafe>(*result(rule.apply(f.join(cloned)))->condition())),"semantic attribute clone matches");
    auto third=std::make_shared<AttributeReference>("key",duckdb::LogicalType::INTEGER);
    auto different=std::make_shared<Or>(equal,std::make_shared<And>(std::make_shared<IsNull>(third),std::make_shared<IsNull>(f.b)));
    auto untouched=f.join(std::make_shared<Not>(different));
    int before=f.binds;
    check(rule.apply(untouched)==untouched && f.binds==before,"same name with different ExprId never matches even under NOT");
    auto no_condition=std::make_shared<Join>(f.left,f.right,std::make_shared<Inner>());
    check(rule.apply(no_condition)==no_condition && rule.apply(f.left)==f.left,"unmatched plans unchanged");
    auto filter=std::make_shared<Filter>(target,f.left);
    check(rule.apply(filter)==filter,"rule does not rewrite non-Join expressions");
}
void contexts_and_failures() {
    Fixture f; OptimizeJoinCondition rule(f.factory());
    auto target=f.pattern(f.a,f.b);
    for (const Expr &context:std::vector<Expr>{std::make_shared<Not>(target),std::make_shared<IsNull>(target),
            std::make_shared<If>(target,Literal::true_literal(),Literal::false_literal())}) {
        int before=f.binds;
        rejects([&]{rule.apply(f.join(context));},"ancestor context");
        check(f.binds==before,"qualification rejects before native construction");
    }
    auto mixed=std::make_shared<And>(target,std::make_shared<Not>(target));
    rejects([&]{rule.apply(f.join(mixed));},"ancestor context");
    check(f.binds==0,"later forbidden target cannot trigger earlier binding");
    auto volatile_sibling=std::make_shared<Volatile>(Literal::true_literal());
    rejects([&]{rule.apply(f.join(std::make_shared<And>(target,volatile_sibling)));},"deterministic");
    auto unbound=std::make_shared<EqualTo>(f.a,f.b);
    rejects([&]{rule.apply(f.join(std::make_shared<And>(target,unbound)));},"resolved deterministic nonthrowing");
    auto bad=std::make_shared<Cast>(std::make_shared<Literal>(duckdb::Value("bad")),duckdb::LogicalType::INTEGER);
    auto cast=f.compiler.bind_cast(bad);
    auto comparison=f.compiler.bind_comparison(std::make_shared<EqualTo>(cast,f.a));
    check(comparison->throwable(),"native cast error fact");
    rejects([&]{rule.apply(f.join(std::make_shared<And>(target,comparison)));},"nonthrowing");
    OptimizeJoinCondition absent;
    rejects([&]{absent.apply(f.join(target));},"unavailable");
    check(absent.apply(f.left)==f.left,"missing provider irrelevant without target");
    OptimizeJoinCondition null_result([](const Expr&,const Expr&){return std::shared_ptr<const EqualNullSafe>{};});
    rejects([&]{null_result.apply(f.join(target));},"invalid native");
    OptimizeJoinCondition unbound_result([](const Expr&l,const Expr&r){return std::make_shared<EqualNullSafe>(l,r);});
    rejects([&]{unbound_result.apply(f.join(target));},"invalid native");
    OptimizeJoinCondition wrong([&](const Expr&l,const Expr&r){return f.factory()(r,l);});
    rejects([&]{wrong.apply(f.join(target));},"invalid native");
    OptimizeJoinCondition failing([](const Expr&,const Expr&)->std::shared_ptr<const EqualNullSafe>{throw std::runtime_error("bind failure");});
    rejects([&]{failing.apply(f.join(target));},"bind failure");
    rejects([&]{rule.apply({});},"null plan");
    OptimizerSettings settings;
    {
        using Conf = cspark::sql::internal::SQLConf;
        auto excluded_conf = Conf::get()->clone();
        excluded_conf->set_conf_string("spark.sql.optimizer.excludedRules", "org.apache.spark.sql.catalyst.optimizer.OptimizeJoinCondition");
        Conf::with_existing_conf(excluded_conf, [&] {
            ExclusionFixture disabled(f.factory(),settings);
            auto original=f.join(std::make_shared<Not>(target));
            check(disabled.execute(original)==original,"real optional exclusion retains unmodified legal condition");
        });
    }
    Unassembled full;
    rejects([&]{full.execute(f.join(target));},"Operator Optimization");

}
void native_truth() {
    Fixture f; OptimizeJoinCondition rule(f.factory());
    const std::vector<duckdb::Value> values{duckdb::Value(duckdb::LogicalType::INTEGER),duckdb::Value::INTEGER(0),duckdb::Value::INTEGER(1)};
    const std::vector<Expr> booleans{Literal::true_literal(),Literal::false_literal(),std::make_shared<Literal>(duckdb::Value(duckdb::LogicalType::BOOLEAN))};
    auto qualifies=[](const duckdb::Value &v){return !v.IsNull() && v.GetValue<bool>();};
    for(const auto &l:values) for(const auto &r:values) for(const auto &b:booleans) for(int shape=0;shape<5;++shape) {
        auto target=f.pattern(std::make_shared<Literal>(l),std::make_shared<Literal>(r));
        Expr before=target;
        if(shape==1) before=std::make_shared<And>(target,b);
        if(shape==2) before=std::make_shared<And>(b,target);
        if(shape==3) before=std::make_shared<Or>(target,b);
        if(shape==4) before=std::make_shared<And>(std::make_shared<Or>(b,target),std::make_shared<Or>(target,b));
        auto after=*result(rule.apply(f.join(before)))->condition();
        check(qualifies(f.compiler.evaluate_constant(before))==qualifies(f.compiler.evaluate_constant(after)),
            "real native TRUE acceptance retained through qualified positive paths");
    }
}
}
int main(){ cspark::test::initialize_planner_conf();try{source_shapes();contexts_and_failures();native_truth();std::cout<<"OptimizeJoinCondition contracts passed\n";return 0;}
catch(const std::exception &e){std::cerr<<e.what()<<'\n';return 1;}}
