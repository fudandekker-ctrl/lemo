#include "planner_conf_fixture.hpp"
#include "cspark/catalyst/optimizer/push_foldable_into_branches.hpp"
#include "cspark/catalyst/optimizer/optimizer.hpp"
#include "cspark/catalyst/optimizer/boolean_simplification.hpp"
#include "cspark/catalyst/optimizer/constant_folding.hpp"
#include "cspark/catalyst/optimizer/simplify_conditionals.hpp"
#include "cspark/catalyst/expressions/conditional_expressions.hpp"
#include "cspark/catalyst/expressions/complex_type_extractors.hpp"
#include "cspark/catalyst/expressions/null_expressions.hpp"
#include "cspark/catalyst/plans/logical/local_relation.hpp"
#include "cspark/native_planning/catalyst_expression.hpp"
#include "cspark/native_planning/catalyst_arithmetic.hpp"
#include "cspark/native_planning/catalyst_math.hpp"
#include "cspark/native_planning/catalyst_string_unary.hpp"
#include "cspark/native_planning/catalyst_string_predicate.hpp"
#include "cspark/native_planning/catalyst_case_conversion.hpp"
#include <duckdb/execution/expression_executor.hpp>
#include <duckdb/main/client_context.hpp>
#include <iostream>
namespace {
namespace c = cspark::catalyst;
namespace d = duckdb;
using Expr = c::Expression::Ptr;
using LP = c::LogicalPlan::Ptr;
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
auto number(int value) { return std::make_shared<c::Literal>(d::Value::INTEGER(value)); }
auto null_integer() { return std::make_shared<c::Literal>(d::Value(d::LogicalType::INTEGER)); }
struct Fixture {
    d::DuckDB database{nullptr};
    d::Connection connection{database};
    c::AttributePtr a = std::make_shared<c::AttributeReference>("a",d::LogicalType::INTEGER);
    c::AttributePtr b = std::make_shared<c::AttributeReference>("b",d::LogicalType::INTEGER);
    c::AttributePtr p = std::make_shared<c::AttributeReference>("p",d::LogicalType::BOOLEAN);
    c::AttributePtr q = std::make_shared<c::AttributeReference>("q",d::LogicalType::BOOLEAN);
    cspark::CatalystExpressionCompiler compiler{connection,c::AttributeSeq({a,b,p,q})};
    LP leaf = std::make_shared<c::LocalRelation>(c::LogicalPlan::Attributes{a,b,p,q});
    Expr conditional() { return std::make_shared<c::If>(p,number(2),number(3)); }
    Expr case_when(bool otherwise) {
        return std::make_shared<c::CaseWhen>(c::CaseWhen::Branches{{p,number(1)},{q,number(2)}},otherwise?number(3):nullptr);
    }
    Expr equal(Expr left, Expr right, bool safe = false) {
        return compiler.bind_comparison(safe ? std::shared_ptr<const c::BinaryComparison>(std::make_shared<c::EqualNullSafe>(left,right)) :
            std::shared_ptr<const c::BinaryComparison>(std::make_shared<c::EqualTo>(left,right)));
    }
    LP project(Expr expression) { return std::make_shared<c::Project>(c::Project::ProjectList{std::make_shared<c::Alias>(expression,"out")},leaf); }
    static Expr output(const LP &plan) {
        return std::dynamic_pointer_cast<const c::Alias>(std::dynamic_pointer_cast<const c::Project>(plan)->project_list()[0])->child();
    }
    Expr rewrite(Expr expression) {
        auto before=project(expression);auto after=c::PushFoldableIntoBranches().apply(before);
        check(before->same_output(*after),"rewrite preserves outer output ExprId");return output(after);
    }
    void expected(Expr before, Expr after) {
        auto actual=rewrite(before);
        if(!actual->fast_equals(*after)) std::cerr<<"actual "<<actual->to_json()<<"\nexpected "<<after->to_json()<<'\n';
        check(actual->fast_equals(*after),"source branch placement and operand order");
    }
    Expr substitute(const Expr &expression,const d::Value &av,const d::Value &pv,const d::Value &qv) {
        return expression->transform([&](const Expr &node)->std::optional<Expr> {
            const auto *attribute=dynamic_cast<const c::AttributeReference *>(node.get());if(!attribute)return {};
            if(attribute->expr_id()==a->expr_id()||attribute->expr_id()==b->expr_id())return std::make_shared<c::Literal>(av);
            if(attribute->expr_id()==p->expr_id())return std::make_shared<c::Literal>(pv);
            if(attribute->expr_id()==q->expr_id())return std::make_shared<c::Literal>(qv);
            return {};
        });
    }
    std::pair<bool,std::string> outcome(const Expr &expression,const d::Value &av,const d::Value &pv,const d::Value &qv) {
        try { auto value=compiler.evaluate_constant(substitute(expression,av,pv,qv));return {false,value.type().ToString()+":"+value.ToString()}; }
        catch(const d::Exception &) { return {true,{}}; }
    }
};
class SourceBatch final : public c::Optimizer {
public:
    explicit SourceBatch(Fixture &fixture,c::OptimizerSettings settings = {}) : c::Optimizer(nullptr,std::move(settings)),f_(fixture) {}
    std::vector<Batch> default_batches() const override {
        return {{"PushFoldableIntoBranches",fixed_point(50),{
            std::make_shared<c::BooleanSimplification>(),
            std::make_shared<c::ConstantFolding>([&](const Expr &e){return f_.compiler.evaluate_for_folding(e);}),
            std::make_shared<c::SimplifyConditionals>([&](const Expr &a,const Expr &b){return std::dynamic_pointer_cast<const c::EqualNullSafe>(f_.equal(a,b,true));}),
            std::make_shared<c::PushFoldableIntoBranches>()}}};
    }
private:
    Fixture &f_;
};
void source_shapes() {
    Fixture f;
    auto if_expression=f.conditional();auto case_expression=f.case_when(true);
    for(const auto &branch : {if_expression,case_expression}) {
        const auto push=[&](const std::function<Expr(const Expr &)> &operation) {
            if(const auto *node=dynamic_cast<const c::If *>(branch.get()))
                return Expr(std::make_shared<c::If>(node->predicate(),operation(node->true_value()),operation(node->false_value())));
            const auto *node=dynamic_cast<const c::CaseWhen *>(branch.get());c::CaseWhen::Branches branches;
            for(const auto &item:node->branches())branches.push_back({item.first,operation(item.second)});
            return Expr(std::make_shared<c::CaseWhen>(std::move(branches),operation(node->else_value())));
        };
        // The six source cases: unary, binary left, binary right on If and CaseWhen.
        auto is_null=std::make_shared<c::IsNull>(branch);
        f.expected(is_null,push([](const Expr &value){return std::make_shared<c::IsNull>(value);}));
        auto binary=f.equal(branch,number(2));f.expected(binary,push([&](const Expr &value){return binary->with_new_children({value,number(2)});}));
        auto reverse=f.equal(number(2),branch);f.expected(reverse,push([&](const Expr &value){return reverse->with_new_children({number(2),value});}));
    }
    auto missing_else=f.case_when(false);
    auto unary=f.rewrite(std::make_shared<c::IsNull>(missing_else));auto case_null=std::dynamic_pointer_cast<const c::CaseWhen>(unary);
    check(case_null&&case_null->else_value(),"source missing ELSE becomes explicit operation(typed NULL)");
    const auto *default_is_null=dynamic_cast<const c::IsNull *>(case_null->else_value().get());
    const auto *literal=default_is_null?dynamic_cast<const c::Literal *>(default_is_null->child().get()):nullptr;
    check(literal&&literal->value().IsNull()&&literal->data_type()==d::LogicalType::INTEGER,"missing ELSE uses original case type");
    auto one=std::make_shared<c::If>(f.p,f.a,number(2));auto one_equal=f.equal(one,number(2));
    check(dynamic_cast<const c::If *>(f.rewrite(one_equal).get()),"one nonfoldable output is allowed");
    auto two=std::make_shared<c::If>(f.p,f.a,f.b);auto two_equal=f.equal(two,number(2));f.expected(two_equal,two_equal);
    auto case_two=std::make_shared<c::CaseWhen>(c::CaseWhen::Branches{{f.p,f.a}},f.b);auto case_two_equal=f.equal(case_two,number(2));f.expected(case_two_equal,case_two_equal);
    auto outside=f.equal(if_expression,f.a);f.expected(outside,outside);
    auto not_expression=std::make_shared<c::Not>(std::make_shared<c::If>(f.p,c::Literal::true_literal(),c::Literal::false_literal()));f.expected(not_expression,not_expression);
    auto alias=std::make_shared<c::Alias>(if_expression,"inner");f.expected(alias,alias);
    auto nested=std::make_shared<c::IsNull>(std::make_shared<c::If>(f.p,std::make_shared<c::If>(f.q,number(1),number(2)),number(3)));
    auto first=f.rewrite(nested);auto second=f.rewrite(first);check(dynamic_cast<const c::If *>(second.get()),"repeated passes descend through newly exposed nested branches");
    check(!c::SupportedBinaryExpr::unapply(std::make_shared<c::And>(f.p,f.q)),"And is not source SupportedBinaryExpr");
    auto comparison=f.equal(if_expression,number(2));check(bool(c::SupportedBinaryExpr::unapply(comparison)),"comparison category retained");
    auto add=cspark::bind_native_binary_arithmetic(f.connection,std::make_shared<c::Add>(if_expression,number(4),c::EvalMode::Ansi));
    check(bool(c::SupportedBinaryExpr::unapply(add))&&dynamic_cast<const c::If *>(f.rewrite(add).get()),"arithmetic category retained");
    auto abs=cspark::bind_native_unary_arithmetic(f.connection,std::make_shared<c::Abs>(if_expression));check(dynamic_cast<const c::If *>(f.rewrite(abs).get()),"Abs source unary category retained");
    auto sine=cspark::bind_native_unary_math(f.connection,std::make_shared<c::Sin>(if_expression));check(dynamic_cast<const c::If *>(f.rewrite(sine).get()),"UnaryMathExpression category retained");
}
void native_right_branch_error_domain() {
    Fixture f;
    auto text=std::make_shared<c::AttributeReference>("text",d::LogicalType::VARCHAR);
    cspark::CatalystExpressionCompiler compiler(f.connection,c::AttributeSeq({text}));
    auto condition=compiler.bind_cast(std::make_shared<c::Cast>(text,d::LogicalType::BOOLEAN));
    auto branch=std::make_shared<c::If>(condition,number(1),number(2));
    auto before=compiler.bind_comparison(std::make_shared<c::EqualTo>(null_integer(),branch));
    d::DataChunk input;input.Initialize(d::Allocator::DefaultAllocator(),{d::LogicalType::VARCHAR});
    input.SetValue(0,0,d::Value("invalid_boolean"));input.SetCardinality(1);
    const auto execute=[&](const Expr &expression) {
        auto native=compiler.compile(expression);d::DataChunk output;
        output.Initialize(d::Allocator::DefaultAllocator(),{native->GetReturnType()});
        f.connection.context->RunFunctionInTransaction([&]{d::ExpressionExecutor executor(*f.connection.context,*native);executor.Execute(input,output);});
        check(output.size()==1,"native direct executor cardinality");return output.GetValue(0,0);
    };
    check(execute(before).IsNull(),"constant NULL left operand suppresses right CASE evaluation");
    auto after=f.rewrite(before);
    check(execute(after).IsNull(),"rewrite must not introduce invalid conditional CAST error");
}

void native_results_and_original_batch() {
    Fixture f;std::vector<Expr> expressions;
    for(const auto &branch : {f.conditional(),f.case_when(true),f.case_when(false),Expr(std::make_shared<c::If>(f.p,f.a,null_integer()))}) {
        expressions.push_back(std::make_shared<c::IsNull>(branch));expressions.push_back(std::make_shared<c::IsNotNull>(branch));
        expressions.push_back(f.equal(branch,number(2)));expressions.push_back(f.equal(number(2),branch,true));
        expressions.push_back(cspark::bind_native_binary_arithmetic(f.connection,std::make_shared<c::Subtract>(number(10),branch,c::EvalMode::Ansi)));
        expressions.push_back(f.compiler.bind_cast(std::make_shared<c::Cast>(branch,d::LogicalType::VARCHAR)));
    }
    auto strings=std::make_shared<c::If>(f.p,std::make_shared<c::Literal>(d::Value("ab")),std::make_shared<c::Literal>(d::Value("bc")));
    expressions.push_back(cspark::bind_native_string_unary(f.connection,std::make_shared<c::Length>(strings)));
    expressions.push_back(cspark::bind_native_string_predicate(f.connection,std::make_shared<c::StartsWith>(strings,std::make_shared<c::Literal>(d::Value("a")))));
    expressions.push_back(cspark::bind_native_case_conversion(f.connection,c::CaseConversionKind::Upper,strings));
    expressions.push_back(cspark::bind_native_unary_arithmetic(f.connection,std::make_shared<c::Abs>(f.conditional())));
    expressions.push_back(cspark::bind_native_unary_math(f.connection,std::make_shared<c::Sin>(f.conditional())));
    expressions.push_back(cspark::bind_native_binary_math(f.connection,std::make_shared<c::Pow>(f.conditional(),number(2))));
    expressions.push_back(cspark::bind_native_round(f.connection,std::make_shared<c::Round>(f.conditional(),number(0))));
    const auto ordinary_count=expressions.size();
    auto bad=std::make_shared<c::Literal>(d::Value("bad"));auto good=std::make_shared<c::Literal>(d::Value("12"));
    expressions.push_back(f.compiler.bind_cast(std::make_shared<c::Cast>(std::make_shared<c::If>(f.p,bad,good),d::LogicalType::INTEGER)));
    auto invalid_cast=f.compiler.bind_cast(std::make_shared<c::Cast>(bad,d::LogicalType::INTEGER));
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
    c::OptimizerSettings settings;settings.rule_executor.testing=true;SourceBatch batch(f,settings);
    auto optimized=Fixture::output(batch.execute(f.project(f.equal(f.conditional(),number(4)))));
    check(optimized->fast_equals(*c::Literal::false_literal()),"original four-rule FixedPoint folds source EqualTo example");
    auto missing_else=f.case_when(false);auto before=std::make_shared<c::IsNull>(missing_else);
    auto after=Fixture::output(batch.execute(f.project(before)));
    for(const auto &p:booleans)for(const auto &q:booleans)
        check(f.outcome(before,numbers[1],p,q)==f.outcome(after,numbers[1],p,q),"source SPARK-37270 missing ELSE remains TRUE for no match");
    auto fallible=expressions[ordinary_count];
    auto folded_error_branch=Fixture::output(batch.execute(f.project(fallible)));
    for(const auto &p:booleans)
        check(f.outcome(fallible,numbers[1],p,booleans[0])==f.outcome(folded_error_branch,numbers[1],p,booleans[0]),"original batch preserves conditional failed-fold error domain");

    {
        using Conf = cspark::sql::internal::SQLConf;
        auto excluded_conf = Conf::get()->clone();
        excluded_conf->set_conf_string("spark.sql.optimizer.excludedRules", "org.apache.spark.sql.catalyst.optimizer.PushFoldableIntoBranches");
        Conf::with_existing_conf(excluded_conf, [&] {
            auto retained=Fixture::output(SourceBatch(f,settings).execute(f.project(f.equal(f.conditional(),number(4)))));
            check(dynamic_cast<const c::EqualTo *>(retained.get()),"optional exclusion retains legal original operator around If");
        });
    }
}
}
int main() { cspark::test::initialize_planner_conf();
    try { source_shapes();native_results_and_original_batch();native_right_branch_error_domain(); }
    catch(const std::exception &error) { std::cerr<<error.what()<<'\n';return 1; }
    return 0;
}
