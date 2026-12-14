#include <duckdb/common/error_data.hpp>
#include "planner_conf_fixture.hpp"
#include "lemo/catalyst/optimizer/push_foldable_into_branches.hpp"
#include "lemo/catalyst/optimizer/optimizer.hpp"
#include "lemo/catalyst/optimizer/boolean_simplification.hpp"
#include "lemo/catalyst/optimizer/constant_folding.hpp"
#include "lemo/catalyst/optimizer/simplify_conditionals.hpp"
#include "lemo/catalyst/expressions/conditional_expressions.hpp"
#include "lemo/catalyst/expressions/complex_type_extractors.hpp"
#include "lemo/catalyst/expressions/null_expressions.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include "lemo/native_planning/catalyst_arithmetic.hpp"
#include "lemo/native_planning/catalyst_math.hpp"
#include "lemo/native_planning/catalyst_string_unary.hpp"
#include "lemo/native_planning/catalyst_string_predicate.hpp"
#include "lemo/native_planning/catalyst_case_conversion.hpp"
#include <duckdb/execution/expression_executor.hpp>
#include <duckdb/main/client_context.hpp>
#include "lemo/native_planning/planning_connection.hpp"
#include <iostream>
namespace {
namespace c = lemo::catalyst;
namespace d = duckdb;
using Expr = c::Expression::Ptr;
using LP = c::LogicalPlan::Ptr;
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
template<class T,class... Args>auto make(Args &&...args){auto access=c::CurrentAccess::get();return c::NodeFactory<T>::make(access,std::forward<Args>(args)...);}
template<class T,class U>auto cast(const c::PlanningBorrow<U> &value){auto access=c::CurrentAccess::get();return access.template cast<T>(value);}
auto number(int value) { return make<c::Literal>(d::Value::INTEGER(value)); }
auto null_integer() { return make<c::Literal>(d::Value(d::LogicalType::INTEGER)); }
struct Fixture {
    d::DuckDB database{nullptr};
    lemo::NativePlanningConnection lease;
    d::Connection &connection;
    c::AttributePtr a = make<c::AttributeReference>("a",d::LogicalType::INTEGER);
    c::AttributePtr b = make<c::AttributeReference>("b",d::LogicalType::INTEGER);
    c::AttributePtr p = make<c::AttributeReference>("p",d::LogicalType::BOOLEAN);
    c::AttributePtr q = make<c::AttributeReference>("q",d::LogicalType::BOOLEAN);
    lemo::CatalystExpressionCompiler compiler{connection,c::AttributeSeq({a,b,p,q})};
    LP leaf = make<c::LocalRelation>(c::LogicalPlan::Attributes{a,b,p,q});
    explicit Fixture(d::DuckDB *retained_database=nullptr):lease(lemo::NativePlanningConnection::create(std::make_unique<d::Connection>(retained_database?*retained_database:database))),connection(*lease.get()){}
    Expr conditional() { return make<c::If>(p,number(2),number(3)); }
    Expr case_when(bool otherwise) {
        return make<c::CaseWhen>(c::CaseWhen::Branches{{p,number(1)},{q,number(2)}},otherwise?number(3):nullptr);
    }
    Expr equal(Expr left, Expr right, bool safe = false) {
        return compiler.bind_comparison(safe ? c::PlanningBorrow<const c::BinaryComparison>(make<c::EqualNullSafe>(left,right)) :
            c::PlanningBorrow<const c::BinaryComparison>(make<c::EqualTo>(left,right)));
    }
    LP project(Expr expression) { return make<c::Project>(c::Project::ProjectList{make<c::Alias>(expression,"out")},leaf); }
    static Expr output(const LP &plan) {
        return cast<const c::Alias>(cast<const c::Project>(plan)->project_list()[0])->child();
    }
    Expr rewrite(Expr expression) {
        auto before=project(expression);auto after=make<c::PushFoldableIntoBranches>()->apply(before);
        check(before->same_output(*after),"rewrite preserves outer output ExprId");return output(after);
    }
    void expected(Expr before, Expr after) {
        auto actual=rewrite(before);
        if(!actual->fast_equals(*after)) std::cerr<<"actual "<<actual->to_json()<<"\nexpected "<<after->to_json()<<'\n';
        check(actual->fast_equals(*after),"source branch placement and operand order");
    }
    Expr substitute(const Expr &expression,const d::Value &av,const d::Value &pv,const d::Value &qv) {
        return expression->transform([&](const Expr &node)->std::optional<Expr> {
            const auto *attribute=dynamic_cast<const c::AttributeReference *>(node.operator->());if(!attribute)return {};
            if(attribute->expr_id()==a->expr_id()||attribute->expr_id()==b->expr_id())return make<c::Literal>(av);
            if(attribute->expr_id()==p->expr_id())return make<c::Literal>(pv);
            if(attribute->expr_id()==q->expr_id())return make<c::Literal>(qv);
            return {};
        });
    }
    std::pair<bool,std::string> outcome(const Expr &expression,const d::Value &av,const d::Value &pv,const d::Value &qv) {
        try { auto value=compiler.evaluate_constant(substitute(expression,av,pv,qv));return {false,value.type().ToString()+":"+value.ToString()}; }
        catch(const d::Exception &error) { return {true,std::to_string(static_cast<int>(d::ErrorData(error).Type()))}; }
    }
};
class SourceBatch final:public c::Optimizer {
    using Equality=c::SimplifyConditionals::EqualityFactory;
    using StoredEval=typename c::FieldCodec<c::ConstantEvaluator>::Stored;using StoredEquality=typename c::FieldCodec<Equality>::Stored;
    struct GCArgs{BaseGCArgs base;std::tuple<StoredEval,StoredEquality>fields;};friend struct c::NodeFactory<SourceBatch>;
    static GCArgs prepare(c::PlanningOwnerAccess &access,Fixture &fixture,c::OptimizerSettings settings={}){
        using Captures=std::tuple<c::QualifiedNative<lemo::NativePlanningConnection>,c::LogicalPlan::Attributes>;
        auto captures=Captures(c::qualify_native(fixture.lease),c::LogicalPlan::Attributes{fixture.a,fixture.b,fixture.p,fixture.q});
        auto evaluate=c::ConstantEvaluator::make(access,captures,[](c::PlanningOwnerAccess &,const Captures &values,const Expr &e){return lemo::CatalystExpressionCompiler(*std::get<0>(values).get().get(),c::AttributeSeq(std::get<1>(values))).evaluate_for_folding(e);});
        auto equality=Equality::make(access,captures,[](c::PlanningOwnerAccess &access,const Captures &values,const Expr &a,const Expr &b)->c::PlanningBorrow<const c::EqualNullSafe>{
            lemo::CatalystExpressionCompiler compiler(*std::get<0>(values).get().get(),c::AttributeSeq(std::get<1>(values)));
            return access.cast<const c::EqualNullSafe>(compiler.bind_comparison(c::NodeFactory<c::EqualNullSafe>::make(access,a,b)));
        });
        return {prepare_base(access,{},std::move(settings)),{c::FieldCodec<c::ConstantEvaluator>::store(access,evaluate),c::FieldCodec<Equality>::store(access,equality)}};
    }
public:
    SourceBatch(c::PlanningOwnerAccess &access,GCArgs &&args)noexcept:c::Optimizer(access,std::move(args.base)),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{c::Optimizer::Trace(v);fields_.Trace(v);}
    std::vector<Batch>default_batches()const override{auto access=c::CurrentAccess::get();return {{"PushFoldableIntoBranches",fixed_point(50),{make<c::BooleanSimplification>(),make<c::ConstantFolding>(c::FieldRead<StoredEval>::read(access,fields_.get<0>())),make<c::SimplifyConditionals>(c::FieldRead<StoredEquality>::read(access,fields_.get<1>())),make<c::PushFoldableIntoBranches>()}}};}
private:c::PlanningFields<StoredEval,StoredEquality>fields_;
};
void source_shapes() {
    Fixture f;
    auto if_expression=f.conditional();auto case_expression=f.case_when(true);
    for(const auto &branch : {if_expression,case_expression}) {
        const auto push=[&](const std::function<Expr(const Expr &)> &operation) {
            if(const auto *node=dynamic_cast<const c::If *>(branch.operator->()))
                return Expr(make<c::If>(node->predicate(),operation(node->true_value()),operation(node->false_value())));
            const auto *node=dynamic_cast<const c::CaseWhen *>(branch.operator->());c::CaseWhen::Branches branches;
            for(const auto &item:node->branches())branches.push_back({item.first,operation(item.second)});
            return Expr(make<c::CaseWhen>(std::move(branches),operation(node->else_value())));
        };
        // The six source cases: unary, binary left, binary right on If and CaseWhen.
        auto is_null=make<c::IsNull>(branch);
        f.expected(is_null,push([](const Expr &value){return make<c::IsNull>(value);}));
        auto binary=f.equal(branch,number(2));f.expected(binary,push([&](const Expr &value){return binary->with_new_children({value,number(2)});}));
        auto reverse=f.equal(number(2),branch);f.expected(reverse,push([&](const Expr &value){return reverse->with_new_children({number(2),value});}));
    }
    auto missing_else=f.case_when(false);
    auto unary=f.rewrite(make<c::IsNull>(missing_else));auto case_null=cast<const c::CaseWhen>(unary);
    check(case_null&&case_null->else_value(),"source missing ELSE becomes explicit operation(typed NULL)");
    const auto *default_is_null=dynamic_cast<const c::IsNull *>(case_null->else_value().operator->());
    const auto *literal=default_is_null?dynamic_cast<const c::Literal *>(default_is_null->child().operator->()):nullptr;
    check(literal&&literal->value().IsNull()&&literal->data_type()==d::LogicalType::INTEGER,"missing ELSE uses original case type");
    auto one=make<c::If>(f.p,f.a,number(2));auto one_equal=f.equal(one,number(2));
    check(dynamic_cast<const c::If *>(f.rewrite(one_equal).operator->()),"one nonfoldable output is allowed");
    auto two=make<c::If>(f.p,f.a,f.b);auto two_equal=f.equal(two,number(2));f.expected(two_equal,two_equal);
    auto case_two=make<c::CaseWhen>(c::CaseWhen::Branches{{f.p,f.a}},f.b);auto case_two_equal=f.equal(case_two,number(2));f.expected(case_two_equal,case_two_equal);
    auto outside=f.equal(if_expression,f.a);f.expected(outside,outside);
    auto not_expression=make<c::Not>(make<c::If>(f.p,c::Literal::true_literal(),c::Literal::false_literal()));f.expected(not_expression,not_expression);
    auto alias=make<c::Alias>(if_expression,"inner");f.expected(alias,alias);
    auto nested=make<c::IsNull>(make<c::If>(f.p,make<c::If>(f.q,number(1),number(2)),number(3)));
    auto first=f.rewrite(nested);auto second=f.rewrite(first);check(dynamic_cast<const c::If *>(second.operator->()),"repeated passes descend through newly exposed nested branches");
    check(!c::SupportedBinaryExpr::unapply(make<c::And>(f.p,f.q)),"And is not source SupportedBinaryExpr");
    auto comparison=f.equal(if_expression,number(2));check(bool(c::SupportedBinaryExpr::unapply(comparison)),"comparison category retained");
    auto add=lemo::bind_native_binary_arithmetic(f.connection,make<c::Add>(if_expression,number(4),c::EvalMode::Ansi));
    check(bool(c::SupportedBinaryExpr::unapply(add)), "arithmetic category retained");
    check(add->throwable(), "checked native Add can overflow");
    f.expected(add, add);
    auto abs=lemo::bind_native_unary_arithmetic(f.connection,make<c::Abs>(if_expression));
    check(abs->throwable(), "checked integral Abs can overflow");
    f.expected(abs, abs);
    auto float_branch = make<c::If>(f.p, make<c::Literal>(d::Value::DOUBLE(-2.0)),
        make<c::Literal>(d::Value::DOUBLE(3.0)));
    auto float_abs = lemo::bind_native_unary_arithmetic(f.connection, make<c::Abs>(float_branch));
    check(float_abs->throwable(), "native floating-point Abs also has conservative error metadata");
    f.expected(float_abs, float_abs);
    auto sine=lemo::bind_native_unary_math(f.connection,make<c::Sin>(if_expression));
    check(sine->throwable(), "native Sin retains its error metadata");
    f.expected(sine, sine);
}
void native_right_branch_error_domain() {
    Fixture f;
    auto text=make<c::AttributeReference>("text",d::LogicalType::VARCHAR);
    lemo::CatalystExpressionCompiler compiler(f.connection,c::AttributeSeq({text}));
    auto condition=compiler.bind_cast(make<c::Cast>(text,d::LogicalType::BOOLEAN));
    auto branch=make<c::If>(condition,number(1),number(2));
    auto before=compiler.bind_comparison(make<c::EqualTo>(null_integer(),branch));
    d::DataChunk input;input.Initialize(d::Allocator::DefaultAllocator(),{d::LogicalType::VARCHAR});
    input.SetValue(0,0,d::Value("invalid_boolean"));input.SetCardinality(1);
    const auto execute=[&](const Expr &expression) {
        auto native=compiler.compile(expression);d::DataChunk output;
        output.Initialize(d::Allocator::DefaultAllocator(),{native->GetReturnType()});
        f.connection.context->RunFunctionInTransaction([&]{d::ExpressionExecutor executor(*f.connection.context,*native);executor.Execute(input,output);});
        check(output.size()==1,"native direct executor cardinality");return output.GetValue(0,0);
    };
    check(execute(before).IsNull(),"constant NULL left operand suppresses right CASE evaluation");
    for (const auto &conditional : {Expr(branch),
            Expr(make<c::CaseWhen>(c::CaseWhen::Branches{{condition,number(1)}},number(2))),
            Expr(make<c::CaseWhen>(c::CaseWhen::Branches{{c::Literal::false_literal(),number(0)},
                {condition,number(1)}},number(2)))}) {
        for (bool safe : {false,true}) {
            auto original=f.equal(null_integer(),conditional,safe);
            auto rewritten=f.rewrite(original);
            check(rewritten==original,"right conditional with throwable condition is retained");
            if (!safe) {
                check(execute(original).IsNull() && execute(rewritten).IsNull(),
                    "ordinary NULL comparison must not introduce conditional CAST error");
            } else {
                auto fails=[&](const Expr &expression) {
                    try { execute(expression); } catch (const d::Exception &error) { return d::ErrorData(error).Type() == d::ExceptionType::CONVERSION; }
                    return false;
                };
                check(fails(original) && fails(rewritten),
                    "NULL-safe comparison must retain reachable conditional CAST error");
            }
        }
    }
    // The condition is harmless here; the selected value stays inside the
    // comparison, after its NULL prefix, and must not become eagerly evaluated.
    auto bad_value=compiler.bind_cast(make<c::Cast>(make<c::Literal>(d::Value("bad")),d::LogicalType::INTEGER));
    auto safe_branch=make<c::If>(c::Literal::true_literal(),bad_value,number(2));
    auto suppressed=f.equal(null_integer(),safe_branch);
    check(execute(suppressed).IsNull() && execute(f.rewrite(suppressed)).IsNull(),
        "selected branch value remains protected by the native NULL prefix");
    for (const auto &conditional : {f.conditional(),f.case_when(true),f.case_when(false)}) {
        for (const auto &original : {f.equal(conditional,bad_value),f.equal(bad_value,conditional)})
            check(f.rewrite(original)==original,"throwing foldable operand is not moved across branch selection");
    }
}

auto native_results_and_original_batch(d::DuckDB &database) {
    Fixture f(&database);std::vector<Expr> expressions;
    for(const auto &branch : {f.conditional(),f.case_when(true),f.case_when(false),Expr(make<c::If>(f.p,f.a,null_integer()))}) {
        expressions.push_back(make<c::IsNull>(branch));expressions.push_back(make<c::IsNotNull>(branch));
        expressions.push_back(f.equal(branch,number(2)));expressions.push_back(f.equal(number(2),branch,true));
        expressions.push_back(lemo::bind_native_binary_arithmetic(f.connection,make<c::Subtract>(number(10),branch,c::EvalMode::Ansi)));
        expressions.push_back(f.compiler.bind_cast(make<c::Cast>(branch,d::LogicalType::VARCHAR)));
    }
    auto strings=make<c::If>(f.p,make<c::Literal>(d::Value("ab")),make<c::Literal>(d::Value("bc")));
    expressions.push_back(lemo::bind_native_string_unary(f.connection,make<c::Length>(strings)));
    expressions.push_back(lemo::bind_native_string_predicate(f.connection,make<c::StartsWith>(strings,make<c::Literal>(d::Value("a")))));
    expressions.push_back(lemo::bind_native_case_conversion(f.connection,c::CaseConversionKind::Upper,strings));
    expressions.push_back(lemo::bind_native_unary_arithmetic(f.connection,make<c::Abs>(f.conditional())));
    expressions.push_back(lemo::bind_native_unary_math(f.connection,make<c::Sin>(f.conditional())));
    expressions.push_back(lemo::bind_native_binary_math(f.connection,make<c::Pow>(f.conditional(),number(2))));
    expressions.push_back(lemo::bind_native_round(f.connection,make<c::Round>(f.conditional(),number(0))));
    const auto ordinary_count=expressions.size();
    auto bad=make<c::Literal>(d::Value("bad"));auto good=make<c::Literal>(d::Value("12"));
    expressions.push_back(f.compiler.bind_cast(make<c::Cast>(make<c::If>(f.p,bad,good),d::LogicalType::INTEGER)));
    auto invalid_cast=f.compiler.bind_cast(make<c::Cast>(bad,d::LogicalType::INTEGER));
    expressions.push_back(f.equal(f.conditional(),invalid_cast));
    const std::vector<d::Value> numbers{d::Value(d::LogicalType::INTEGER),d::Value::INTEGER(-1),d::Value::INTEGER(2)};
    const std::vector<d::Value> booleans{d::Value(d::LogicalType::BOOLEAN),d::Value::BOOLEAN(false),d::Value::BOOLEAN(true)};
    for(size_t index=0;index<expressions.size();++index) {
        const auto &before=expressions[index];
        auto after=f.rewrite(before);check(after->resolved(),"new branches retain authentic native binding");
        for(const auto &a:numbers)for(const auto &p:booleans)for(const auto &q:booleans) {
            auto original=f.outcome(before,a,p,q);auto rewritten=f.outcome(after,a,p,q);
            if(index<ordinary_count)check(!original.first,"ordinary native expression must execute successfully");
            else if(index==ordinary_count)check(original.first==(!p.IsNull()&&p.GetValue<bool>()),"selected invalid cast alone raises an execution error");
            else check(original.first,"foldable failing operand remains evaluated in every selected branch");
            check(original==rewritten,"native full value/type/NULL/error outcome preserved");
        }
    }
    c::OptimizerSettings settings;settings.rule_executor.testing=true;auto batch=make<SourceBatch>(f,settings);
    auto optimized=Fixture::output(batch->execute(f.project(f.equal(f.conditional(),number(4)))));
    check(optimized->fast_equals(*c::Literal::false_literal()),"original four-rule FixedPoint folds source EqualTo example");
    auto missing_else=f.case_when(false);auto before=make<c::IsNull>(missing_else);
    auto after=Fixture::output(batch->execute(f.project(before)));
    for(const auto &p:booleans)for(const auto &q:booleans)
        check(f.outcome(before,numbers[1],p,q)==f.outcome(after,numbers[1],p,q),"source SPARK-37270 missing ELSE remains TRUE for no match");
    auto fallible=expressions[ordinary_count];
    auto folded_error_branch=Fixture::output(batch->execute(f.project(fallible)));
    for(const auto &p:booleans)
        check(f.outcome(fallible,numbers[1],p,booleans[0])==f.outcome(folded_error_branch,numbers[1],p,booleans[0]),"original batch preserves conditional failed-fold error domain");

    {
        using Conf = lemo::sql::internal::SQLConf;
        auto excluded_conf = Conf::get()->clone();
        excluded_conf->set_conf_string("spark.sql.optimizer.excludedRules", "org.apache.spark.sql.catalyst.optimizer.PushFoldableIntoBranches");
        Conf::with_existing_conf(excluded_conf, [&] {
            auto retained=Fixture::output(make<SourceBatch>(f,settings)->execute(f.project(f.equal(f.conditional(),number(4)))));
            check(dynamic_cast<const c::EqualTo *>(retained.operator->()),"optional exclusion retains legal original operator around If");
        });
    }
    return batch;
}
}
int main() { lemo::test::initialize_planner_conf();
    try {d::DuckDB database(nullptr);lemo::execution::PlanningHeapHost heap;auto root=heap.export_root([&](c::PlanningOwnerAccess &){source_shapes();auto batch=native_results_and_original_batch(database);native_right_branch_error_domain();return batch;});heap.collect();heap.invoke([&](c::PlanningOwnerAccess &access){auto batch=access.borrow(root);auto expression=make<c::If>(c::Literal::true_literal(),number(2),number(3));auto plan=make<c::Project>(c::Project::ProjectList{make<c::Alias>(expression,"out")},make<c::OneRowRelation>());auto value=cast<const c::Literal>(Fixture::output(batch->execute(plan)));check(value && value->value()==d::Value::INTEGER(2),"Root retains source batch native callbacks and traced captures across frames");});}
    catch(const std::exception &error) { std::cerr<<error.what()<<'\n';return 1; }
    return 0;
}
