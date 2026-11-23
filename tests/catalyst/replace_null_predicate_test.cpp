#include "planner_conf_fixture.hpp"
#include "cspark/native_planning/catalyst_expression.hpp"
#include "cspark/catalyst/expressions/boolean_expressions.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include "cspark/catalyst/optimizer/replace_null_with_false_in_predicate.hpp"
#include "cspark/catalyst/optimizer/null_propagation.hpp"
#include "cspark/catalyst/optimizer/constant_folding.hpp"
#include "cspark/catalyst/optimizer/boolean_simplification.hpp"
#include "cspark/catalyst/optimizer/simplify_conditionals.hpp"
#include "cspark/catalyst/optimizer/optimizer.hpp"
#include "cspark/catalyst/expressions/conditional_expressions.hpp"
#include "cspark/catalyst/expressions/coalesce.hpp"
#include "cspark/catalyst/expressions/scalar_subquery.hpp"
#include "cspark/catalyst/plans/logical/local_relation.hpp"
#include <algorithm>
#include <duckdb/common/error_data.hpp>
#include <duckdb/execution/expression_executor.hpp>
#include <duckdb/main/client_context.hpp>
#include <iostream>
namespace {
using namespace cspark::catalyst;
namespace d = duckdb;
void check(bool condition, const char *message) { if (!condition) throw std::runtime_error(message); }
using Expr=Expression::Ptr;
using LP=LogicalPlan::Ptr;
Expr boolean_null() { return std::make_shared<Literal>(d::Value(d::LogicalType::BOOLEAN)); }
LP filtered(Expr expression) {
    return std::make_shared<Filter>(expression,std::make_shared<LocalRelation>(expression->references().to_seq()));
}
Expr condition(const LP &plan) { return std::dynamic_pointer_cast<const Filter>(plan)->condition(); }
template<class F> void rejects(F &&action,const char *text) {
    try { action(); } catch(const std::exception &e) { if(std::string(e.what()).find(text)!=std::string::npos) return; throw; }
    throw std::runtime_error(std::string("missing rejection: ")+text);
}
void guard_rejects(const Expr &expression) {
    rejects([&]{ReplaceNullWithFalseInPredicate().apply(filtered(expression));},"requires nonempty deterministic nonthrowing");
}
void conversion_error(cspark::CatalystExpressionCompiler &compiler, const Expression::Ptr &expression) {
    const auto evaluated = compiler.evaluate_for_folding(expression);
    check(bool(evaluated.error()), "original native predicate must retain an execution error");
    try { std::rethrow_exception(evaluated.error()); }
    catch (const d::Exception &error) {
        check(d::ErrorData(error).Type() == d::ExceptionType::CONVERSION &&
            std::string(error.what()).find("bad") != std::string::npos,
            "witness is the intended native bad-string conversion, not binding or unsupported-path failure");
    }
}
Expr integer(int value) { return std::make_shared<Literal>(d::Value::INTEGER(value)); }
LP empty_leaf() { return std::make_shared<LocalRelation>(LogicalPlan::Attributes{}); }
Expr rewritten(Expr expression) { return condition(ReplaceNullWithFalseInPredicate().apply(filtered(std::move(expression)))); }

void native_qualification() {
    d::DuckDB database(nullptr); d::Connection connection(database);
    cspark::CatalystExpressionCompiler compiler(connection,AttributeSeq({}));
    auto literal = [](d::Value value) { return std::make_shared<Literal>(std::move(value)); };
    auto nil = literal(d::Value(d::LogicalType::INTEGER));
    auto bad = compiler.bind_cast(std::make_shared<Cast>(literal(d::Value("bad")),d::LogicalType::INTEGER));
    auto in = compiler.bind_in(std::make_shared<In>(bad,Expression::Children{literal(d::Value::INTEGER(1)),nil}));
    check(in->resolved() && in->deterministic() && in->throwable(), "bound native deterministic/throwable IN facts");
    auto set = compiler.bind_in_set(std::make_shared<InSet>(bad,LiteralValueSet({d::Value::INTEGER(1),d::Value(d::LogicalType::INTEGER)})));
    for (const auto &membership : Expression::Children{in,set}) {
        auto original = std::make_shared<Not>(membership);
        check(original->deterministic() && original->throwable(),"native NOT IN cast facts");
        conversion_error(compiler,original);
        guard_rejects(original);
        auto candidate = compiler.evaluate_constant(Literal::false_literal());
        check(!candidate.IsNull() && !candidate.GetValue<bool>(),"fixed-source FALSE candidate suppresses the observable error");
    }
    auto list_error = compiler.bind_in(std::make_shared<In>(nil,Expression::Children{bad}));
    conversion_error(compiler,std::make_shared<Not>(list_error));
    guard_rejects(std::make_shared<Not>(list_error));
    for (const auto &value : std::vector<d::Value>{d::Value::INTEGER(-1),d::Value::INTEGER(1),d::Value::INTEGER(2),d::Value(d::LogicalType::INTEGER)}) {
        auto probe = literal(value);
        auto safe_in = compiler.bind_in(std::make_shared<In>(probe,Expression::Children{literal(d::Value::INTEGER(1)),nil}));
        auto safe_set = compiler.bind_in_set(std::make_shared<InSet>(probe,LiteralValueSet({d::Value::INTEGER(1),d::Value(d::LogicalType::INTEGER)})));
        for (const Expression::Ptr &membership : Expression::Children{safe_in,safe_set}) {
            check(membership->deterministic() && !membership->throwable(),"safe original membership has genuine native qualification facts");
            auto original = std::make_shared<Not>(membership);
            auto result = compiler.evaluate_constant(original);
            auto eliminated = std::dynamic_pointer_cast<const Literal>(rewritten(original));
            check(eliminated && !eliminated->value().IsNull() && !eliminated->value().GetValue<bool>(),"actual Rule consumes qualified native NOT membership");
            check(result.IsNull() || !result.GetValue<bool>(),"fixed-source FALSE keeps Filter TRUE-acceptance for safe NULL membership");
        }
    }

    auto text = std::make_shared<AttributeReference>("text",d::LogicalType::VARCHAR);
    cspark::CatalystExpressionCompiler row_compiler(connection,AttributeSeq({text}));
    auto row_cast = row_compiler.bind_cast(std::make_shared<Cast>(text,d::LogicalType::INTEGER));
    Expression::Children row_membership{
        row_compiler.bind_in(std::make_shared<In>(row_cast,Expression::Children{nil})),
        row_compiler.bind_in_set(std::make_shared<InSet>(row_cast,LiteralValueSet({d::Value(d::LogicalType::INTEGER)}))),
        row_compiler.bind_in(std::make_shared<In>(nil,Expression::Children{row_cast}))};
    d::DataChunk batch;
    batch.Initialize(d::Allocator::DefaultAllocator(),{d::LogicalType::VARCHAR});
    batch.SetChildCardinality(1); batch.SetValue(0,0,d::Value("bad"));
    for (const auto &membership : row_membership) {
        auto original = std::make_shared<Not>(membership);
        check(!original->foldable() && original->deterministic() && original->throwable(),"real row predicate survives ordinary constant folding");
        auto native = row_compiler.compile(original);
        bool conversion = false;
        try {
            connection.context->RunFunctionInTransaction([&] {
                d::ExpressionExecutor executor(*connection.context,*native);
                d::Vector output(d::LogicalType::BOOLEAN); executor.ExecuteExpression(batch,output);
            });
        } catch (const d::Exception &error) {
            conversion = d::ErrorData(error).Type() == d::ExceptionType::CONVERSION &&
                std::string(error.what()).find("bad") != std::string::npos;
        }
        check(conversion,"nonfoldable probe/list native batch preserves bad-row conversion error");
        guard_rejects(original);
    }
    auto false_native = row_compiler.compile(Literal::false_literal());
    connection.context->RunFunctionInTransaction([&] {
        d::ExpressionExecutor executor(*connection.context,*false_native);
        d::Vector output(d::LogicalType::BOOLEAN); executor.ExecuteExpression(batch,output);
        check(!output.GetValue(0).IsNull() && !output.GetValue(0).GetValue<bool>(),"same input batch with source FALSE candidate no longer reports conversion error");
    });

    // Source matches a NULL probe even for empty membership. Native default
    // IN(empty) is FALSE, hence NOT is TRUE; determinism/non-throwing alone
    // is insufficient qualification for the single-rule candidate.
    for (bool legacy : {false,true}) {
        auto empty_in = compiler.bind_in(std::make_shared<In>(nil,Expression::Children{},legacy));
        auto empty_set = compiler.bind_in_set(std::make_shared<InSet>(nil,LiteralValueSet{},legacy));
        for (const Expression::Ptr &membership : Expression::Children{empty_in,empty_set}) {
            check(membership->deterministic() && !membership->throwable(),"empty membership passes determinism/throwability checks");
            auto original = std::make_shared<Not>(membership);
            guard_rejects(original);
            const auto result = compiler.evaluate_constant(original);
            if (legacy) check(result.IsNull(),"captured legacy NULL-in-empty remains UNKNOWN under NOT");
            else check(!result.IsNull() && result.GetValue<bool>(),"native default NOT IN(empty) accepts the NULL-probe row unlike source FALSE candidate");
        }
    }
    std::cout << "native NOT IN/INSET cast error versus fixed-source FALSE candidate confirmed\n";
}
void structural_contracts() {
    auto b=std::make_shared<AttributeReference>("b",d::LogicalType::BOOLEAN);
    auto nil=boolean_null(); auto yes=Literal::true_literal(); auto no=Literal::false_literal();
    auto eq=[&](const Expr &before,const Expr &after,const char *message){check(rewritten(before)->fast_equals(*after),message);};
    eq(nil,no,"Filter root BOOLEAN NULL becomes FALSE");
    eq(std::make_shared<And>(b,nil),std::make_shared<And>(b,no),"positive AND recursion");
    eq(std::make_shared<Or>(b,nil),std::make_shared<Or>(b,no),"positive OR recursion");
    auto not_null=std::make_shared<Not>(nil);eq(not_null,not_null,"ordinary NOT is a stopping boundary");
    auto inner=std::make_shared<If>(std::make_shared<And>(b,nil),yes,no);
    auto under_not=std::make_shared<Not>(inner);eq(under_not,under_not,"Filter special case does not perform the generic expression traversal beneath NOT");
    eq(std::make_shared<If>(b,nil,yes),std::make_shared<If>(b,no,yes),"Boolean If values are search-condition contexts");
    eq(std::make_shared<CaseWhen>(CaseWhen::Branches{{nil,nil},{b,yes}}),
        std::make_shared<CaseWhen>(CaseWhen::Branches{{no,no},{b,yes}},no),"Boolean CaseWhen rewrites conditions/values and supplies FALSE else");
    auto coalesce=std::make_shared<Coalesce>(Expression::Children{nil,yes});eq(coalesce,coalesce,"NULL-tolerant Coalesce is a stopping boundary");
    auto leaf=std::make_shared<LocalRelation>(LogicalPlan::Attributes{b});
    auto project=[&](Expr expression){return std::make_shared<Project>(Project::ProjectList{std::make_shared<Alias>(expression,"out")},leaf);};
    auto projected=[&](Expr expression){auto result=std::dynamic_pointer_cast<const Project>(ReplaceNullWithFalseInPredicate().apply(project(expression)));return std::dynamic_pointer_cast<const Alias>(result->project_list()[0])->child();};
    check(projected(nil)==nil,"ordinary projected NULL remains NULL");
    auto predicate=std::make_shared<And>(b,nil);
    auto ordinary=std::make_shared<If>(predicate,std::make_shared<Literal>(d::Value(d::LogicalType::INTEGER)),integer(1));
    auto changed=std::dynamic_pointer_cast<const If>(projected(ordinary));
    check(changed && changed->predicate()->fast_equals(*std::make_shared<And>(b,no)) && changed->true_value()==ordinary->true_value(),"generic If changes only predicate, retaining non-Boolean NULL values");
    auto cw=std::make_shared<CaseWhen>(CaseWhen::Branches{{predicate,integer(1)}});
    auto cwr=std::dynamic_pointer_cast<const CaseWhen>(projected(cw));
    check(cwr && cwr->branches()[0].first->fast_equals(*std::make_shared<And>(b,no)) && !cwr->else_value(),"generic CaseWhen preserves absent ELSE and branch values");
    auto left=std::make_shared<LocalRelation>(LogicalPlan::Attributes{b});auto right=std::make_shared<LocalRelation>(LogicalPlan::Attributes{});
    auto join=std::make_shared<Join>(left,right,std::make_shared<LeftOuter>(),nil);
    auto joined=std::dynamic_pointer_cast<const Join>(ReplaceNullWithFalseInPredicate().apply(join));
    check(joined->condition().value()->fast_equals(*no) && joined->left()==left && joined->right()==right && joined->join_type()==join->join_type(),"Join ON search condition with fields retained");
    auto subquery=std::make_shared<ScalarSubquery>(std::make_shared<Project>(Project::ProjectList{std::make_shared<Alias>(nil,"x")},empty_leaf()));
    auto inner_plan=subquery->plan();check(projected(subquery)==subquery && subquery->plan()==inner_plan,"held subquery is not traversed by ordinary expression rewrite");
    std::vector<std::string> warnings;
    ReplaceNullWithFalseOptions options;options.warning=[&](const std::string &message){warnings.push_back(message);};
    auto bad_type=filtered(std::make_shared<Literal>(d::Value(d::LogicalType::INTEGER)));
    check(ReplaceNullWithFalseInPredicate(options).apply(bad_type)->fast_equals(*bad_type) && warnings.size()==1 && warnings[0].find("INTEGER")!=std::string::npos,"production non-Boolean backstop warns and retains input");
    options.testing=true;rejects([&]{ReplaceNullWithFalseInPredicate(options).apply(filtered(std::make_shared<Literal>(d::Value(d::LogicalType::INTEGER))));},"_LEGACY_ERROR_TEMP_3215");
}
class SourceBatch final : public Optimizer {
public:
    SourceBatch(cspark::CatalystExpressionCompiler &compiler,OptimizerSettings settings={}):Optimizer(nullptr,std::move(settings)),compiler_(compiler) {}
    std::vector<Batch> default_batches() const override {
        auto eval=[&](const Expr &expression){return compiler_.evaluate_for_folding(expression);};
        auto equality=[&](const Expr &left,const Expr &right){return std::dynamic_pointer_cast<const EqualNullSafe>(compiler_.bind_comparison(std::make_shared<EqualNullSafe>(left,right)));};
        return {{"Replace null literals",fixed_point(10),{std::make_shared<NullPropagation>(),std::make_shared<ConstantFolding>(eval),
            std::make_shared<BooleanSimplification>(),std::make_shared<SimplifyConditionals>(equality),std::make_shared<ReplaceNullWithFalseInPredicate>(ReplaceNullWithFalseOptions{true,{}})}}};
    }
private: cspark::CatalystExpressionCompiler &compiler_;
};
void native_results_and_combinations() {
    d::DuckDB database(nullptr);d::Connection connection(database);
    auto b=std::make_shared<AttributeReference>("b",d::LogicalType::BOOLEAN);
    cspark::CatalystExpressionCompiler compiler(connection,AttributeSeq({b}));
    Expr nil=boolean_null(),no=Literal::false_literal(),yes=Literal::true_literal();
    Expression::Children candidates{nil,std::make_shared<And>(b,nil),std::make_shared<Or>(b,nil),
        std::make_shared<If>(b,nil,yes),std::make_shared<CaseWhen>(CaseWhen::Branches{{b,nil}},yes)};
    for(const auto &expression:candidates) for(const auto &value:std::vector<d::Value>{d::Value(d::LogicalType::BOOLEAN),d::Value::BOOLEAN(false),d::Value::BOOLEAN(true)}) {
        auto native_value=[&](Expr input){auto replaced=input->transform([&](const Expr &node)->std::optional<Expr>{if(node==b)return std::make_shared<Literal>(value);return {};});return compiler.evaluate_constant(replaced);};
        const auto before=native_value(expression),after=native_value(rewritten(expression));
        const auto accepts=[](const d::Value &result){return !result.IsNull() && result.GetValue<bool>();};
        check(accepts(before)==accepts(after),"native TRUE acceptance across Boolean NULL/false/true inputs");
    }
    for(bool reverse:{false,true}) {
        auto safe=compiler.bind_comparison(std::make_shared<EqualNullSafe>(reverse?yes:nil,reverse?nil:yes));
        auto plan=std::make_shared<Project>(Project::ProjectList{std::make_shared<Alias>(safe,"eq")},empty_leaf());
        auto result=std::dynamic_pointer_cast<const Project>(ReplaceNullWithFalseInPredicate().apply(plan));
        auto expression=std::dynamic_pointer_cast<const Alias>(result->project_list()[0])->child();
        check(expression->resolved() && !compiler.evaluate_constant(expression).GetValue<bool>(),"EqualNullSafe TRUE rewrite retains valid native Boolean comparison binding");
    }
    OptimizerSettings settings;settings.rule_executor.testing=true;
    auto original=filtered(std::make_shared<If>(b,boolean_null(),Literal::false_literal()));
    auto simplified=condition(SourceBatch(compiler,settings).execute(original));
    check(simplified->fast_equals(*no),"source five-rule fixed point consumes rewritten Boolean If");

    {
        using Conf = cspark::sql::internal::SQLConf;
        auto excluded_conf = Conf::get()->clone();
        excluded_conf->set_conf_string("spark.sql.optimizer.excludedRules", "org.apache.spark.sql.catalyst.optimizer.ReplaceNullWithFalseInPredicate");
        Conf::with_existing_conf(excluded_conf, [&] {
            auto without=filtered(std::make_shared<If>(b,boolean_null(),Literal::false_literal()));
            check(!condition(SourceBatch(compiler,settings).execute(without))->fast_equals(*no),"excluding this optional rule leaves a legal NULL-producing condition");
        });
    }
    // A separate preceding-rule gap: NULL probe erases a throwable list in
    // current NullPropagation before this new rule can inspect membership.
    auto null_int=std::make_shared<Literal>(d::Value(d::LogicalType::INTEGER));
    auto bad=compiler.bind_cast(std::make_shared<Cast>(std::make_shared<Literal>(d::Value("bad")),d::LogicalType::INTEGER));
    auto membership=compiler.bind_in(std::make_shared<In>(null_int,Expression::Children{bad}));
    auto dangerous=std::make_shared<Not>(membership);conversion_error(compiler,dangerous);guard_rejects(dangerous);
    auto propagated=condition(NullPropagation().apply(filtered(dangerous)));
    check(compiler.evaluate_constant(propagated).IsNull(),"pre-existing NullPropagation candidate hides the native list error; separate owner qualification remains necessary");
}

}
int main() { cspark::test::initialize_planner_conf(); try { native_qualification(); structural_contracts(); native_results_and_combinations(); return 0; } catch(const std::exception &e) { std::cerr<<e.what()<<'\n'; return 1; } }
