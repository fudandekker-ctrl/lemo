#include "planner_conf_fixture.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include "lemo/catalyst/expressions/boolean_expressions.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/optimizer/replace_null_with_false_in_predicate.hpp"
#include "lemo/catalyst/optimizer/null_propagation.hpp"
#include "lemo/catalyst/optimizer/constant_folding.hpp"
#include "lemo/catalyst/optimizer/boolean_simplification.hpp"
#include "lemo/catalyst/optimizer/simplify_conditionals.hpp"
#include "lemo/catalyst/optimizer/optimizer.hpp"
#include "lemo/catalyst/expressions/conditional_expressions.hpp"
#include "lemo/catalyst/expressions/coalesce.hpp"
#include "lemo/catalyst/expressions/scalar_subquery.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include <algorithm>
#include <duckdb/common/error_data.hpp>
#include <duckdb/execution/expression_executor.hpp>
#include <duckdb/main/client_context.hpp>
#include "lemo/execution/planning_heap.hpp"
#include "lemo/native_planning/planning_connection.hpp"
#include <iostream>
namespace {
using namespace lemo::catalyst;
template<class T,class... Args>auto make(Args&&... args){auto access=CurrentAccess::get();return NodeFactory<T>::make(access,std::forward<Args>(args)...);}
template<class T,class U>auto planning_cast(const PlanningBorrow<U> &value){auto access=CurrentAccess::get();return access.template cast<T>(value);}
template<class Callback,class Captures,class Fn>Callback closure(const Captures &captures,Fn fn){auto access=CurrentAccess::get();return Callback::make(access,captures,fn);}
namespace d = duckdb;
void check(bool condition, const char *message) { if (!condition) throw std::runtime_error(message); }
using Expr=Expression::Ptr;
using LP=LogicalPlan::Ptr;
Expr boolean_null() { return make<Literal>(d::Value(d::LogicalType::BOOLEAN)); }
LP filtered(Expr expression) {
    return make<Filter>(expression,make<LocalRelation>(expression->references().to_seq()));
}
Expr condition(const LP &plan) { return planning_cast<const Filter>(plan)->condition(); }
template<class F> void rejects(F &&action,const char *text) {
    try { action(); } catch(const std::exception &e) { if(std::string(e.what()).find(text)!=std::string::npos) return; throw; }
    throw std::runtime_error(std::string("missing rejection: ")+text);
}
void guard_rejects(const Expr &expression) {
    rejects([&]{make<ReplaceNullWithFalseInPredicate>()->apply(filtered(expression));},"requires nonempty deterministic nonthrowing");
}
void conversion_error(lemo::CatalystExpressionCompiler &compiler, const Expression::Ptr &expression) {
    const auto evaluated = compiler.evaluate_for_folding(expression);
    check(bool(evaluated.error()), "original native predicate must retain an execution error");
    try { std::rethrow_exception(evaluated.error()); }
    catch (const d::Exception &error) {
        check(d::ErrorData(error).Type() == d::ExceptionType::CONVERSION &&
            std::string(error.what()).find("bad") != std::string::npos,
            "witness is the intended native bad-string conversion, not binding or unsupported-path failure");
    }
}
Expr integer(int value) { return make<Literal>(d::Value::INTEGER(value)); }
LP empty_leaf() { return make<LocalRelation>(LogicalPlan::Attributes{}); }
Expr rewritten(Expr expression) { return condition(make<ReplaceNullWithFalseInPredicate>()->apply(filtered(std::move(expression)))); }

void native_qualification() {
    d::DuckDB database(nullptr); d::Connection connection(database);
    lemo::CatalystExpressionCompiler compiler(connection,AttributeSeq({}));
    auto literal = [](d::Value value) { return make<Literal>(std::move(value)); };
    auto nil = literal(d::Value(d::LogicalType::INTEGER));
    auto bad = compiler.bind_cast(make<Cast>(literal(d::Value("bad")),d::LogicalType::INTEGER));
    auto in = compiler.bind_in(make<In>(bad,Expression::Children{literal(d::Value::INTEGER(1)),nil}));
    check(in->resolved() && in->deterministic() && in->throwable(), "bound native deterministic/throwable IN facts");
    auto set = compiler.bind_in_set(make<InSet>(bad,LiteralValueSet({d::Value::INTEGER(1),d::Value(d::LogicalType::INTEGER)})));
    for (const auto &membership : Expression::Children{in,set}) {
        auto original = make<Not>(membership);
        check(original->deterministic() && original->throwable(),"native NOT IN cast facts");
        conversion_error(compiler,original);
        guard_rejects(original);
        auto candidate = compiler.evaluate_constant(Literal::false_literal());
        check(!candidate.IsNull() && !candidate.GetValue<bool>(),"fixed-source FALSE candidate suppresses the observable error");
    }
    auto list_error = compiler.bind_in(make<In>(nil,Expression::Children{bad}));
    conversion_error(compiler,make<Not>(list_error));
    guard_rejects(make<Not>(list_error));
    for (const auto &value : std::vector<d::Value>{d::Value::INTEGER(-1),d::Value::INTEGER(1),d::Value::INTEGER(2),d::Value(d::LogicalType::INTEGER)}) {
        auto probe = literal(value);
        auto safe_in = compiler.bind_in(make<In>(probe,Expression::Children{literal(d::Value::INTEGER(1)),nil}));
        auto safe_set = compiler.bind_in_set(make<InSet>(probe,LiteralValueSet({d::Value::INTEGER(1),d::Value(d::LogicalType::INTEGER)})));
        for (const Expression::Ptr &membership : Expression::Children{safe_in,safe_set}) {
            check(membership->deterministic() && !membership->throwable(),"safe original membership has genuine native qualification facts");
            auto original = make<Not>(membership);
            auto result = compiler.evaluate_constant(original);
            auto eliminated = planning_cast<const Literal>(rewritten(original));
            check(eliminated && !eliminated->value().IsNull() && !eliminated->value().GetValue<bool>(),"actual Rule consumes qualified native NOT membership");
            check(result.IsNull() || !result.GetValue<bool>(),"fixed-source FALSE keeps Filter TRUE-acceptance for safe NULL membership");
        }
    }

    auto text = make<AttributeReference>("text",d::LogicalType::VARCHAR);
    lemo::CatalystExpressionCompiler row_compiler(connection,AttributeSeq({text}));
    auto row_cast = row_compiler.bind_cast(make<Cast>(text,d::LogicalType::INTEGER));
    Expression::Children row_membership{
        row_compiler.bind_in(make<In>(row_cast,Expression::Children{nil})),
        row_compiler.bind_in_set(make<InSet>(row_cast,LiteralValueSet({d::Value(d::LogicalType::INTEGER)}))),
        row_compiler.bind_in(make<In>(nil,Expression::Children{row_cast}))};
    d::DataChunk batch;
    batch.Initialize(d::Allocator::DefaultAllocator(),{d::LogicalType::VARCHAR});
    batch.SetChildCardinality(1); batch.SetValue(0,0,d::Value("bad"));
    for (const auto &membership : row_membership) {
        auto original = make<Not>(membership);
        check(!original->foldable() && original->deterministic() && original->throwable(),"real row predicate survives ordinary constant folding");
        auto propagated = condition(make<NullPropagation>()->apply(filtered(original)));
        check(propagated == original, "NullPropagation retains nonfoldable native error inputs for the later guard");
        auto native = row_compiler.compile(propagated);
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
        auto empty_in = compiler.bind_in(make<In>(nil,Expression::Children{},legacy));
        auto empty_set = compiler.bind_in_set(make<InSet>(nil,LiteralValueSet{},legacy));
        for (const Expression::Ptr &membership : Expression::Children{empty_in,empty_set}) {
            check(membership->deterministic() && !membership->throwable(),"empty membership passes determinism/throwability checks");
            auto original = make<Not>(membership);
            guard_rejects(original);
            const auto result = compiler.evaluate_constant(original);
            if (legacy) check(result.IsNull(),"captured legacy NULL-in-empty remains UNKNOWN under NOT");
            else check(!result.IsNull() && result.GetValue<bool>(),"native default NOT IN(empty) accepts the NULL-probe row unlike source FALSE candidate");
        }
    }
    std::cout << "native NOT IN/INSET cast error versus fixed-source FALSE candidate confirmed\n";
}
class WarningState final:public lemo::execution::PlanningHeapObject {
    struct GCArgs{std::tuple<std::vector<std::string>>fields;};friend struct NodeFactory<WarningState>;
    static GCArgs prepare(PlanningOwnerAccess &){return {{std::vector<std::string>{}}};}
public:
    WarningState(PlanningOwnerAccess &access,GCArgs &&args)noexcept:PlanningHeapObject(access),fields_(std::move(args.fields)){}
    void append(const std::string &message)const{fields_.get<0>().push_back(message);}
    size_t size()const{return fields_.get<0>().size();}
    std::string first()const{return fields_.get<0>()[0];}
    void Trace(cppgc::Visitor *v)const override{PlanningHeapObject::Trace(v);fields_.Trace(v);}
private:mutable PlanningFields<std::vector<std::string>>fields_;
};
void structural_contracts() {
    auto b=make<AttributeReference>("b",d::LogicalType::BOOLEAN);
    auto nil=boolean_null(); auto yes=Literal::true_literal(); auto no=Literal::false_literal();
    auto eq=[&](const Expr &before,const Expr &after,const char *message){check(rewritten(before)->fast_equals(*after),message);};
    eq(nil,no,"Filter root BOOLEAN NULL becomes FALSE");
    eq(make<And>(b,nil),make<And>(b,no),"positive AND recursion");
    eq(make<Or>(b,nil),make<Or>(b,no),"positive OR recursion");
    auto not_null=make<Not>(nil);eq(not_null,not_null,"ordinary NOT is a stopping boundary");
    auto inner=make<If>(make<And>(b,nil),yes,no);
    auto under_not=make<Not>(inner);eq(under_not,under_not,"Filter special case does not perform the generic expression traversal beneath NOT");
    eq(make<If>(b,nil,yes),make<If>(b,no,yes),"Boolean If values are search-condition contexts");
    eq(make<CaseWhen>(CaseWhen::Branches{{nil,nil},{b,yes}}),
        make<CaseWhen>(CaseWhen::Branches{{no,no},{b,yes}},no),"Boolean CaseWhen rewrites conditions/values and supplies FALSE else");
    auto coalesce=make<Coalesce>(Expression::Children{nil,yes});eq(coalesce,coalesce,"NULL-tolerant Coalesce is a stopping boundary");
    auto leaf=make<LocalRelation>(LogicalPlan::Attributes{b});
    auto project=[&](Expr expression){return make<Project>(Project::ProjectList{make<Alias>(expression,"out")},leaf);};
    auto projected=[&](Expr expression){auto result=planning_cast<const Project>(make<ReplaceNullWithFalseInPredicate>()->apply(project(expression)));return planning_cast<const Alias>(result->project_list()[0])->child();};
    check(projected(nil)==nil,"ordinary projected NULL remains NULL");
    auto predicate=make<And>(b,nil);
    auto ordinary=make<If>(predicate,make<Literal>(d::Value(d::LogicalType::INTEGER)),integer(1));
    auto changed=planning_cast<const If>(projected(ordinary));
    check(changed && changed->predicate()->fast_equals(*make<And>(b,no)) && changed->true_value()==ordinary->true_value(),"generic If changes only predicate, retaining non-Boolean NULL values");
    auto cw=make<CaseWhen>(CaseWhen::Branches{{predicate,integer(1)}});
    auto cwr=planning_cast<const CaseWhen>(projected(cw));
    check(cwr && cwr->branches()[0].first->fast_equals(*make<And>(b,no)) && !cwr->else_value(),"generic CaseWhen preserves absent ELSE and branch values");
    auto left=make<LocalRelation>(LogicalPlan::Attributes{b});auto right=make<LocalRelation>(LogicalPlan::Attributes{});
    auto join=make<Join>(left,right,make<LeftOuter>(),nil);
    auto joined=planning_cast<const Join>(make<ReplaceNullWithFalseInPredicate>()->apply(join));
    check(joined->condition().value()->fast_equals(*no) && joined->left()==left && joined->right()==right && joined->join_type()==join->join_type(),"Join ON search condition with fields retained");
    auto subquery=make<ScalarSubquery>(make<Project>(Project::ProjectList{make<Alias>(nil,"x")},empty_leaf()));
    auto inner_plan=subquery->plan();check(projected(subquery)==subquery && subquery->plan()==inner_plan,"held subquery is not traversed by ordinary expression rewrite");
    auto warnings=make<WarningState>();
    ReplaceNullWithFalseOptions options;options.warning=closure<decltype(options.warning)>(std::tuple{warnings},[](PlanningOwnerAccess &,const auto &captures,const std::string &message){std::get<0>(captures)->append(message);});
    auto bad_type=filtered(make<Literal>(d::Value(d::LogicalType::INTEGER)));
    check(make<ReplaceNullWithFalseInPredicate>(options)->apply(bad_type)->fast_equals(*bad_type) && warnings->size()==1 && warnings->first().find("INTEGER")!=std::string::npos,"production non-Boolean backstop warns and retains input");
    options.testing=true;rejects([&]{make<ReplaceNullWithFalseInPredicate>(options)->apply(filtered(make<Literal>(d::Value(d::LogicalType::INTEGER))));},"_LEGACY_ERROR_TEMP_3215");
}
class SourceBatch final : public Optimizer {
    using EvaluatorStored=typename FieldCodec<ConstantEvaluator>::Stored;
    using EqualityStored=typename FieldCodec<SimplifyConditionals::EqualityFactory>::Stored;
    struct GCArgs{BaseGCArgs base;std::tuple<EvaluatorStored,EqualityStored>fields;};friend struct NodeFactory<SourceBatch>;
    static GCArgs prepare(PlanningOwnerAccess &access,const lemo::NativePlanningConnection &lease,AttributePtr b,OptimizerSettings settings={}) {
        auto base=prepare_base(access,{},std::move(settings));
        using Captures=std::tuple<QualifiedNative<lemo::NativePlanningConnection>,AttributePtr>;
        Captures captures{qualify_native(lease),b};
        auto eval=ConstantEvaluator::make(access,captures,[](PlanningOwnerAccess &,const Captures &c,const Expr &e){return lemo::CatalystExpressionCompiler(*std::get<0>(c).get().get(),AttributeSeq({std::get<1>(c)})).evaluate_for_folding(e);});
        auto equality=SimplifyConditionals::EqualityFactory::make(access,captures,[](PlanningOwnerAccess &,const Captures &c,const Expr &left,const Expr &right){return planning_cast<const EqualNullSafe>(lemo::CatalystExpressionCompiler(*std::get<0>(c).get().get(),AttributeSeq({std::get<1>(c)})).bind_comparison(make<EqualNullSafe>(left,right)));});
        return {std::move(base),{FieldCodec<ConstantEvaluator>::store(access,eval),FieldCodec<SimplifyConditionals::EqualityFactory>::store(access,equality)}};
    }
public:
    SourceBatch(PlanningOwnerAccess &access,GCArgs &&args)noexcept:Optimizer(access,std::move(args.base)),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{Optimizer::Trace(v);fields_.Trace(v);}
    std::vector<Batch> default_batches() const override {
        auto access=CurrentAccess::get();
        auto eval=FieldRead<EvaluatorStored>::read(access,fields_.get<0>());
        auto equality=FieldRead<EqualityStored>::read(access,fields_.get<1>());
        return {{"Replace null literals",fixed_point(10),{make<NullPropagation>(),make<ConstantFolding>(eval),
            make<BooleanSimplification>(),make<SimplifyConditionals>(equality),make<ReplaceNullWithFalseInPredicate>(ReplaceNullWithFalseOptions{true,{}})}}};
    }
private: PlanningFields<EvaluatorStored,EqualityStored>fields_;
};
void native_results_and_combinations() {
    d::DuckDB database(nullptr);auto lease=lemo::NativePlanningConnection::create(std::make_unique<d::Connection>(database));auto &connection=*lease.get();
    auto b=make<AttributeReference>("b",d::LogicalType::BOOLEAN);
    lemo::CatalystExpressionCompiler compiler(connection,AttributeSeq({b}));
    Expr nil=boolean_null(),no=Literal::false_literal(),yes=Literal::true_literal();
    Expression::Children candidates{nil,make<And>(b,nil),make<Or>(b,nil),
        make<If>(b,nil,yes),make<CaseWhen>(CaseWhen::Branches{{b,nil}},yes)};
    for(const auto &expression:candidates) for(const auto &value:std::vector<d::Value>{d::Value(d::LogicalType::BOOLEAN),d::Value::BOOLEAN(false),d::Value::BOOLEAN(true)}) {
        auto native_value=[&](Expr input){auto replaced=input->transform([&](const Expr &node)->std::optional<Expr>{if(node==b)return make<Literal>(value);return {};});return compiler.evaluate_constant(replaced);};
        const auto before=native_value(expression),after=native_value(rewritten(expression));
        const auto accepts=[](const d::Value &result){return !result.IsNull() && result.GetValue<bool>();};
        check(accepts(before)==accepts(after),"native TRUE acceptance across Boolean NULL/false/true inputs");
    }
    for(bool reverse:{false,true}) {
        auto safe=compiler.bind_comparison(make<EqualNullSafe>(reverse?yes:nil,reverse?nil:yes));
        auto plan=make<Project>(Project::ProjectList{make<Alias>(safe,"eq")},empty_leaf());
        auto result=planning_cast<const Project>(make<ReplaceNullWithFalseInPredicate>()->apply(plan));
        auto expression=planning_cast<const Alias>(result->project_list()[0])->child();
        check(expression->resolved() && !compiler.evaluate_constant(expression).GetValue<bool>(),"EqualNullSafe TRUE rewrite retains valid native Boolean comparison binding");
    }
    OptimizerSettings settings;settings.rule_executor.testing=true;
    auto original=filtered(make<If>(b,boolean_null(),Literal::false_literal()));
    auto simplified=condition(make<SourceBatch>(lease,b,settings)->execute(original));
    check(simplified->fast_equals(*no),"source five-rule fixed point consumes rewritten Boolean If");

    {
        using Conf = lemo::sql::internal::SQLConf;
        auto excluded_conf = Conf::get()->clone();
        excluded_conf->set_conf_string("spark.sql.optimizer.excludedRules", "org.apache.spark.sql.catalyst.optimizer.ReplaceNullWithFalseInPredicate");
        Conf::with_existing_conf(excluded_conf, [&] {
            auto without=filtered(make<If>(b,boolean_null(),Literal::false_literal()));
            check(!condition(make<SourceBatch>(lease,b,settings)->execute(without))->fast_equals(*no),"excluding this optional rule leaves a legal NULL-producing condition");
        });
    }
    // Preceding NULL propagation preserves the list error. The later predicate
    // guard retains its separately approved rejection policy.
    auto null_int=make<Literal>(d::Value(d::LogicalType::INTEGER));
    auto bad=compiler.bind_cast(make<Cast>(make<Literal>(d::Value("bad")),d::LogicalType::INTEGER));
    auto membership=compiler.bind_in(make<In>(null_int,Expression::Children{bad}));
    auto dangerous=make<Not>(membership);conversion_error(compiler,dangerous);guard_rejects(dangerous);
    auto propagated=condition(make<NullPropagation>()->apply(filtered(dangerous)));
    check(propagated == dangerous, "NullPropagation cannot erase a throwable list before the later predicate guard");
    conversion_error(compiler, propagated);
    guard_rejects(propagated);
    bool conversion = false;
    try { (void)make<SourceBatch>(lease, b, settings)->execute(filtered(dangerous)); }
    catch (const d::Exception &error) {
        conversion = d::ErrorData(error).Type() == d::ExceptionType::CONVERSION &&
            std::string(error.what()).find("bad") != std::string::npos;
    }
    check(conversion, "source five-rule fixed point preserves the reachable constant conversion error");
}

}
int main() { lemo::test::initialize_planner_conf(); try { lemo::execution::PlanningHeapHost heap;heap.invoke([&](PlanningOwnerAccess &){native_qualification(); structural_contracts(); native_results_and_combinations();});return 0; } catch(const std::exception &e) { std::cerr<<e.what()<<'\n'; return 1; } }
