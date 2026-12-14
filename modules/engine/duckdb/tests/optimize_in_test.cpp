#include "../../../../tests/planning_fixture.hpp"
#include "../../../query/execution/tests/managed_physical_fixture.hpp"
#include "../../../query/catalyst/tests/planner_conf_fixture.hpp"
#include "lemo/native_planning/planning_connection.hpp"
#include "lemo/catalyst/optimizer/optimize_in.hpp"
#include "lemo/catalyst/optimizer/constant_folding.hpp"
#include "lemo/catalyst/rules/rule_executor.hpp"
#include "lemo/catalyst/expressions/coalesce.hpp"
#include "lemo/catalyst/expressions/conditional_expressions.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/expressions/null_expressions.hpp"
#include "lemo/catalyst/expressions/apply_function_expression.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include "lemo/native_planning/catalyst_callable.hpp"
#include <duckdb/execution/expression_executor.hpp>
#include <duckdb/main/client_context.hpp>
#include <limits>
#include <iostream>
namespace {
namespace c = lemo::catalyst;
namespace d = duckdb;
using lemo::test::planning_node;
using lemo::test::planning_cast;
using Expr = c::Expression::Ptr;
using Children = c::Expression::Children;
using Plan = c::LogicalPlan::Ptr;
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
template<class F> void rejects(F action, const char *text) {
    try { action(); } catch (const std::exception &error) {
        if (std::string(error.what()).find(text) != std::string::npos) return;
        throw;
    }
    throw std::runtime_error(std::string("expected rejection: ") + text);
}
Expr literal(d::Value value) { return planning_node<c::Literal>(std::move(value)); }
Expr number(int value) { return literal(d::Value::INTEGER(value)); }
Plan project(Expr expression) {
    return planning_node<c::Project>(c::Project::ProjectList{planning_node<c::Alias>(expression, "out")}, planning_node<c::OneRowRelation>());
}
Expr result(const Plan &plan) {
    return planning_cast<const c::Alias>(planning_cast<const c::Project>(plan)->project_list()[0])->child();
}
using Capture = std::tuple<c::QualifiedNative<lemo::NativePlanningConnection>, c::LogicalPlan::Attributes>;
Capture capture(const lemo::NativePlanningConnection &owner, c::LogicalPlan::Attributes attrs) { return {c::qualify_native(owner), std::move(attrs)}; }
auto compiler_for(const Capture &value) { return lemo::CatalystExpressionCompiler(*std::get<0>(value).get().get(), c::AttributeSeq(std::get<1>(value))); }
c::OptimizeIn::Bindings bindings(const lemo::NativePlanningConnection &owner, c::LogicalPlan::Attributes attrs) {
    auto access=c::CurrentAccess::get(); auto values=capture(owner,std::move(attrs)); c::OptimizeIn::Bindings result;
    result.equality=decltype(result.equality)::make(access,values,[](c::PlanningOwnerAccess &,const Capture &value,const Expr &left,const Expr &right)->c::PlanningBorrow<const c::EqualTo>{return planning_cast<const c::EqualTo>(compiler_for(value).bind_equality(planning_node<c::EqualTo>(left,right)));});
    result.in=decltype(result.in)::make(access,values,[](c::PlanningOwnerAccess &,const Capture &value,const c::PlanningBorrow<const c::In> &node)->c::PlanningBorrow<const c::In>{return compiler_for(value).bind_in(node);});
    result.in_set=decltype(result.in_set)::make(access,values,[](c::PlanningOwnerAccess &,const Capture &value,const c::PlanningBorrow<const c::InSet> &node)->c::PlanningBorrow<const c::InSet>{return compiler_for(value).bind_in_set(node);});
    return result;
}
Children sequence(int size) { Children list; for (int value = 1; value <= size; ++value) list.push_back(number(value)); return list; }
class Executor final : public c::RuleExecutor<c::LogicalPlan> {
    using Native=c::FieldCodec<c::OptimizeIn::Bindings>::Stored;
    using Evaluator=c::FieldCodec<c::ConstantEvaluator>::Stored;
    struct GCArgs { std::tuple<Native,Evaluator,bool,bool,int32_t> fields; };
    friend struct c::NodeFactory<Executor>;
    static GCArgs prepare(c::PlanningOwnerAccess &access,c::OptimizeIn::Bindings native,c::ConstantEvaluator evaluator={},bool enabled=true,bool folding=false,int32_t threshold=10) {
        return {{c::FieldCodec<c::OptimizeIn::Bindings>::store(access,std::move(native)),c::FieldCodec<c::ConstantEvaluator>::store(access,std::move(evaluator)),enabled,folding,threshold}};
    }
public:
    Executor(c::PlanningOwnerAccess &access,GCArgs &&args) noexcept:RuleExecutor(access),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *visitor)const override{RuleExecutor::Trace(visitor);fields_.Trace(visitor);}
protected:
    std::string name() const override { return "OptimizeInFixture"; }
    std::vector<Batch> batches() const override {
        auto access=c::CurrentAccess::get(); std::vector<Batch::RulePtr> rules;
        if(fields_.get<2>())rules.push_back(planning_node<c::OptimizeIn>(fields_.get<4>(),c::FieldRead<Native>::read(access,fields_.get<0>())));
        if(fields_.get<3>())rules.push_back(planning_node<c::ConstantFolding>(c::FieldRead<Evaluator>::read(access,fields_.get<1>())));
        return {{"In expressions",fixed_point(10),std::move(rules)}};
    }
private:c::PlanningFields<Native,Evaluator,bool,bool,int32_t> fields_;
};
void branches(const lemo::NativePlanningConnection &owner) {
    auto &connection=*owner.get();
    auto a = planning_node<c::AttributeReference>("a", d::LogicalType::INTEGER);
    auto b = planning_node<c::AttributeReference>("b", d::LogicalType::INTEGER);
    lemo::CatalystExpressionCompiler compiler(connection, c::AttributeSeq({a,b}));
    const auto native = bindings(owner,{a,b});
    auto make = [&](Children list, bool legacy = false) { return compiler.bind_in(planning_node<c::In>(a, std::move(list), legacy)); };
    auto optimize = [&](Expr expression, int32_t threshold = 10) { return result(planning_node<c::OptimizeIn>(threshold, native)->apply(project(expression))); };
    auto small = make(sequence(2));
    check(optimize(small) == small, "small unique literal list keeps original expression identity");
    auto exactly = make(sequence(10));
    check(optimize(exactly) == exactly, "threshold comparison is strictly greater");
    auto long_in = make(sequence(11));
    auto set = planning_cast<const c::InSet>(optimize(long_in));
    check(set && set->child() == a && set->hset().size() == 11 && set->resolved(), "eleven items convert into a permanently bound InSet");
    check(planning_cast<const c::InSet>(optimize(make(sequence(11),true)))->legacy_null_in_empty_behavior(), "InSet conversion retains captured legacy configuration");
    Children duplicates{number(1),number(1),number(2),number(2),number(1),number(2)};
    auto deduplicated = planning_cast<const c::In>(optimize(make(duplicates)));
    check(deduplicated && deduplicated->list().size() == 2 && deduplicated->resolved() && deduplicated->value() == a,
        "ExpressionSet removes repeated literals and rebinds the smaller In");
    check(deduplicated->list()[0] == duplicates[0] && deduplicated->list()[1] == duplicates[2], "dedup retains existing literal representatives");
    check(planning_cast<const c::In>(optimize(make(duplicates,true)))->legacy_null_in_empty_behavior(), "dedup-only rewrite retains captured legacy configuration");
    Children repeated; for (int i = 0; i < 20; ++i) repeated.push_back(number(i % 2));
    check(planning_cast<const c::In>(optimize(make(repeated)))->list().size() == 2, "threshold uses deduplicated size, not raw list length");
    auto singleton = planning_cast<const c::EqualTo>(optimize(make({number(1),number(1)}), -1));
    check(singleton && singleton->left() == a && singleton->resolved(), "singleton equality precedes even a negative threshold");
    for (int32_t threshold : {int32_t(0),int32_t(-1),std::numeric_limits<int32_t>::min()})
        check(bool(planning_cast<const c::InSet>(optimize(make(sequence(2)),threshold))), "zero/negative thresholds preserve signed source behavior");
    auto huge_threshold = make(sequence(11));
    check(optimize(huge_threshold,std::numeric_limits<int32_t>::max()) == huge_threshold, "Int maximum threshold has no narrowing overflow");
    auto attribute_list = make({number(1),b,b});
    check(optimize(attribute_list,0) == attribute_list, "Attribute list is not deduplicated or converted");
    auto constant_expression = planning_node<c::Coalesce>(Children{number(1),number(2)});
    auto foldable_list = make({number(1),constant_expression,constant_expression});
    check(constant_expression->foldable() && optimize(foldable_list,0) == foldable_list, "foldable non-Literal candidates are left for other rules");
    auto error_function = lemo::bind_native_callable(connection,"main","error",c::AnnotatedType(d::LogicalType::VARCHAR));
    auto error = planning_node<c::ApplyFunctionExpression>(error_function,Children{literal(d::Value("optimize-in-error"))});
    auto error_cast = compiler.bind_cast(planning_node<c::Cast>(error,d::LogicalType::INTEGER));
    auto observable_list = make({number(1),error_cast,error_cast});
    check(optimize(observable_list,0) == observable_list, "volatile/throwing non-Literal list is not evaluated by OptimizeIn");
    auto observable_probe = compiler.bind_in(planning_node<c::In>(error_cast,sequence(2)));
    auto observable_set = planning_cast<const c::InSet>(optimize(observable_probe,0));
    check(observable_set && !observable_set->deterministic() && !observable_set->foldable(), "volatile probe does not block source Literal-list rewrite or become a planner constant");
    auto struct_value = compiler.bind_named_struct(planning_node<c::CreateNamedStruct>(Children{literal(d::Value("x")),a}));
    auto struct_literal = literal(d::Value::STRUCT({{"x",d::Value::INTEGER(1)}}));
    auto make_struct = [&](Children list) { return compiler.bind_in(planning_node<c::In>(struct_value,std::move(list))); };
    auto constructed = make_struct({struct_literal});
    check(optimize(constructed) == constructed, "CreateNamedStruct instance is excluded from singleton EqualTo");
    auto struct_dedup = planning_cast<const c::In>(optimize(make_struct({struct_literal,struct_literal})));
    check(struct_dedup && struct_dedup->list().size() == 1 && struct_dedup->resolved(), "excluded constructor still supports source duplicate-removal branch");
    check(bool(planning_cast<const c::InSet>(optimize(make_struct({struct_literal}),0))), "constructor exclusion does not skip later InSet threshold branch");
    auto literal_struct = compiler.bind_in(planning_node<c::In>(struct_literal,Children{struct_literal}));
    check(bool(planning_cast<const c::EqualTo>(optimize(literal_struct))), "source exclusion is by constructor instance, not all STRUCT data types");
    auto collated = d::LogicalType::VARCHAR_COLLATION("nocase");
    auto lower = literal(d::Value("a").WithType(collated)), upper = literal(d::Value("A").WithType(collated));
    auto text_in = compiler.bind_in(planning_node<c::In>(lower,Children{lower,upper}));
    auto text_set = planning_cast<const c::InSet>(optimize(text_in,0));
    check(text_set && text_set->hset().size() == 2 && compiler.evaluate_constant(text_set).GetValue<bool>(),
        "raw collation-distinct constants remain separate while native membership uses collation");
}
void empty_and_execution(const lemo::NativePlanningConnection &owner) {
    auto &connection=*owner.get();
    auto a = planning_node<c::AttributeReference>("a",d::LogicalType::INTEGER);
    auto b = planning_node<c::AttributeReference>("b",d::LogicalType::INTEGER);
    lemo::CatalystExpressionCompiler compiler(connection,c::AttributeSeq({a,b}));
    const auto native = bindings(owner,{a,b});
    auto access=c::CurrentAccess::get();
    auto evaluator=c::ConstantEvaluator::make(access,capture(owner,{a,b}),[](c::PlanningOwnerAccess &,const Capture &value,const Expr &node){return compiler_for(value).evaluate_for_folding(node);});
    auto execute = [&](const Expr &expression) {
        auto compiled = compiler.compile(expression);
        d::DataChunk input; input.Initialize(d::Allocator::DefaultAllocator(),{d::LogicalType::INTEGER,d::LogicalType::INTEGER}); input.SetChildCardinality(4);
        std::vector<d::Value> values{d::Value::INTEGER(1),d::Value::INTEGER(2),d::Value(d::LogicalType::INTEGER),d::Value::INTEGER(11)};
        for (d::idx_t i = 0; i < values.size(); ++i) { input.data[0].SetValue(i,values[i]); input.data[1].SetValue(i,d::Value::INTEGER(1)); }
        d::Vector output(d::LogicalType::BOOLEAN);
        connection.context->RunFunctionInTransaction([&] { d::ExpressionExecutor executor(*connection.context,*compiled); executor.ExecuteExpression(input,output); });
        std::vector<d::Value> results; for (d::idx_t i = 0; i < values.size(); ++i) results.push_back(output.GetValue(i)); return results;
    };
    for (bool legacy : {false,true}) for (bool enabled : {false,true}) {
        auto raw = compiler.bind_in(planning_node<c::In>(a,Children{},legacy));
        auto optimized = result(planning_node<Executor>(native,c::ConstantEvaluator{},enabled)->execute(project(raw)));
        if (enabled) check(legacy ? bool(planning_cast<const c::If>(optimized)) : bool(planning_cast<const c::Literal>(optimized)),
            "OptimizeIn alone retains exact source empty-list branch shape");
        else check(optimized == raw, "rule exclusion keeps the original valid native In");
        auto values = execute(optimized);
        for (size_t i = 0; i < values.size(); ++i)
            check(i == 2 && legacy ? values[i].IsNull() : !values[i].IsNull() && !values[i].GetValue<bool>(), "legacy/rule-enabled matrix has exact native results");
    }
    for (int size : {1,2,10,11}) {
        auto list = sequence(size); list.push_back(literal(d::Value(d::LogicalType::INTEGER)));
        auto raw = compiler.bind_in(planning_node<c::In>(a,std::move(list)));
        auto optimized = result(planning_node<Executor>(native)->execute(project(raw)));
        auto before = execute(raw), after = execute(optimized);
        const auto unknown = d::Value(d::LogicalType::BOOLEAN);
        const std::vector<d::Value> expected{d::Value::BOOLEAN(true),size >= 2 ? d::Value::BOOLEAN(true) : unknown,
            unknown,size >= 11 ? d::Value::BOOLEAN(true) : unknown};
        for (const auto &actual : {before,after}) {
            check(actual.size() == expected.size(), "native IN exact result cardinality");
            for (size_t row = 0; row < expected.size(); ++row)
                check(actual[row].type() == d::LogicalType::BOOLEAN && d::Value::NotDistinctFrom(actual[row],expected[row]),
                    "native IN before/after matches independent membership/NULL truth vector");
        }
    }
    auto bad = compiler.bind_cast(planning_node<c::Cast>(literal(d::Value("bad")),d::LogicalType::INTEGER));
    auto empty = compiler.bind_in(planning_node<c::In>(bad,Children{}));
    check(!compiler.evaluate_constant(result(planning_node<c::OptimizeIn>()->apply(project(empty)))).GetValue<bool>(), "empty first branch skips throwing probe without needing native factories");
    auto legacy = compiler.bind_in(planning_node<c::In>(bad,Children{},true));
    auto legacy_result = result(planning_node<c::OptimizeIn>()->apply(project(legacy)));
    check(compiler.evaluate_for_folding(legacy_result).error() != nullptr, "legacy empty branch still evaluates the probe");
    auto nonnull = compiler.bind_in(planning_node<c::In>(number(1),Children{},true));
    check(bool(planning_cast<const c::If>(result(planning_node<c::OptimizeIn>()->apply(project(nonnull))))), "legacy nonnullable probe is not prematurely simplified by this rule");
    auto folded = result(planning_node<Executor>(native,evaluator,true,true)->execute(project(nonnull)));
    check(planning_cast<const c::Literal>(folded) && !compiler.evaluate_constant(folded).GetValue<bool>(), "later ConstantFolding simplifies legacy nonnullable If");
    auto constant = compiler.bind_in(planning_node<c::In>(number(1),Children{number(1),number(2)}));
    auto folded_constant = result(planning_node<Executor>(native,evaluator,true,true)->execute(project(constant)));
    check(bool(planning_cast<const c::Literal>(folded_constant)) && compiler.evaluate_constant(folded_constant).GetValue<bool>(), "source OptimizeIn/ConstantFolding combination folds constant membership");
    auto foldable_candidate = planning_node<c::Coalesce>(Children{number(1),number(2)});
    auto initially_nonliteral = compiler.bind_in(planning_node<c::In>(a,Children{foldable_candidate,number(3)}));
    auto next_round = result(planning_node<Executor>(native,evaluator,true,true,0)->execute(project(initially_nonliteral)));
    auto next_round_set = planning_cast<const c::InSet>(next_round);
    check(next_round_set && next_round_set->hset().size() == 2 && next_round_set->hset().contains_literal(d::Value::INTEGER(1)) &&
        next_round_set->hset().contains_literal(d::Value::INTEGER(3)) && initially_nonliteral->list()[0] == foldable_candidate,
        "fixed point revisits the new In after ConstantFolding makes a candidate Literal, without mutating the original tree");
}
class Visits final:public lemo::execution::PlanningHeapObject {
    struct GCArgs{};friend struct c::NodeFactory<Visits>;
    static GCArgs prepare(c::PlanningOwnerAccess &){return {};}
public:
    Visits(c::PlanningOwnerAccess &access,GCArgs &&)noexcept:PlanningHeapObject(access){}
    auto &values()const{return fields_.get<0>();}
    void Trace(cppgc::Visitor *visitor)const override{PlanningHeapObject::Trace(visitor);fields_.Trace(visitor);}
private:mutable c::PlanningFields<std::vector<std::string>> fields_{std::tuple<std::vector<std::string>>{}};
};
void traversal_and_failures(const lemo::NativePlanningConnection &owner) {
    auto &connection=*owner.get();
    auto a = planning_node<c::AttributeReference>("a",d::LogicalType::INTEGER);
    lemo::CatalystExpressionCompiler compiler(connection,c::AttributeSeq({a}));
    auto native = bindings(owner,{a});
    auto observations=planning_node<Visits>(); auto &visits=observations->values();
    auto access=c::CurrentAccess::get();
    auto original_equality = native.equality;
    using Observed=std::tuple<decltype(original_equality),c::PlanningBorrow<const Visits>>;
    native.equality=decltype(native.equality)::make(access,Observed{original_equality,observations},[](c::PlanningOwnerAccess &,const Observed &value,const Expr &left,const Expr &right)->c::PlanningBorrow<const c::EqualTo>{std::get<1>(value)->values().push_back(left->node_name());return std::get<0>(value)(left,right);});
    auto inner = compiler.bind_in(planning_node<c::In>(a,Children{number(1)}));
    auto outer = compiler.bind_in(planning_node<c::In>(inner,Children{c::Literal::true_literal()}));
    auto optimized = result(planning_node<c::OptimizeIn>(10,native)->apply(project(outer)));
    check(visits == std::vector<std::string>({"In","AttributeReference"}) && !optimized->tree_pattern_bits().contains_pattern(c::TreePattern::IN), "source down traversal rewrites outer IN before descending into its value");
    c::Origin origin; origin.line = 7;
    auto tagged = c::CurrentOrigin::with_origin(origin,[&]{ return compiler.bind_in(planning_node<c::In>(a,Children{number(1)})); });
    const c::TreeNodeTag<int> tag{"OptimizeInSource"}; tagged->set_tag_value(tag,42);
    auto replacement = result(planning_node<c::OptimizeIn>(10,bindings(owner,{a}))->apply(project(tagged)));
    check(replacement->origin().line == 7 && replacement->get_tag_value(tag) == 42, "source Origin and TreeNode tags survive native-bound replacement");
    auto unchanged = compiler.bind_in(planning_node<c::In>(a,sequence(2)));
    auto plan = project(unchanged); auto noop=planning_node<c::OptimizeIn>();
    check(noop->apply(plan) == plan, "unchanged candidate does not demand any native callback");
    const auto rule_id = c::RuleIdCollection().get_rule_id(noop->rule_name());
    int plan_visits = 0, expression_visits = 0;
    const auto contains_in = [](const c::TreePatternBits &bits){return bits.contains_pattern(c::TreePattern::IN);};
    auto pruned_plan = plan->transform_with_pruning(contains_in,rule_id,[&](const Plan &)->std::optional<Plan>{++plan_visits;return {};});
    auto pruned_expression = unchanged->transform_down_with_pruning(contains_in,rule_id,[&](const Expr &)->std::optional<Expr>{++expression_visits;return {};});
    check(pruned_plan == plan && pruned_expression == unchanged && plan_visits == 0 && expression_visits == 0 && noop->apply(plan) == plan,
        "both source pruning levels use the stable ineffective-rule identity without revisiting callbacks");
    auto singleton = [&]{return project(compiler.bind_in(planning_node<c::In>(a,Children{number(1)})));};
    rejects([&]{planning_node<c::OptimizeIn>()->apply(singleton());},"requires native equality binding");
    rejects([&]{planning_node<c::OptimizeIn>()->apply(project(compiler.bind_in(planning_node<c::In>(a,Children{number(1),number(1),number(2)}))));},"requires native In binding");
    rejects([&]{planning_node<c::OptimizeIn>()->apply(project(compiler.bind_in(planning_node<c::In>(a,sequence(11)))));},"requires native InSet binding");
    auto invalid = bindings(owner,{a}); invalid.equality = decltype(invalid.equality)::make(access,std::tuple<>{},[](c::PlanningOwnerAccess &,const std::tuple<> &,const Expr &left,const Expr &right)->c::PlanningBorrow<const c::EqualTo>{return planning_node<c::EqualTo>(left,right);});
    rejects([&]{planning_node<c::OptimizeIn>(10,invalid)->apply(singleton());},"invalid native equality binding");
    invalid = bindings(owner,{a}); invalid.equality = decltype(invalid.equality)::make(access,capture(owner,{a}),[](c::PlanningOwnerAccess &,const Capture &value,const Expr &left,const Expr &)->c::PlanningBorrow<const c::EqualTo>{return planning_cast<const c::EqualTo>(compiler_for(value).bind_equality(planning_node<c::EqualTo>(left,number(9))));});
    rejects([&]{planning_node<c::OptimizeIn>(10,invalid)->apply(singleton());},"invalid native equality binding");
    invalid = bindings(owner,{a}); invalid.equality = decltype(invalid.equality)::make(access,std::tuple<>{},[](c::PlanningOwnerAccess &,const std::tuple<> &,const Expr &,const Expr &)->c::PlanningBorrow<const c::EqualTo>{throw std::runtime_error("native-binding-failure");});
    rejects([&]{planning_node<c::OptimizeIn>(10,invalid)->apply(singleton());},"native-binding-failure");
    invalid = bindings(owner,{a}); invalid.in = decltype(invalid.in)::make(access,capture(owner,{a}),[](c::PlanningOwnerAccess &,const Capture &value,const c::PlanningBorrow<const c::In> &node)->c::PlanningBorrow<const c::In>{return compiler_for(value).bind_in(planning_node<c::In>(node->value(),Children{number(8),number(9)}));});
    rejects([&]{planning_node<c::OptimizeIn>(10,invalid)->apply(project(compiler.bind_in(planning_node<c::In>(a,Children{number(1),number(1),number(2)}))));},"invalid native In binding");
    invalid = bindings(owner,{a}); invalid.in_set = decltype(invalid.in_set)::make(access,capture(owner,{a}),[](c::PlanningOwnerAccess &,const Capture &value,const c::PlanningBorrow<const c::InSet> &node)->c::PlanningBorrow<const c::InSet>{return compiler_for(value).bind_in_set(planning_node<c::InSet>(node->child(),node->hset_ptr(),!node->legacy_null_in_empty_behavior()));});
    rejects([&]{planning_node<c::OptimizeIn>(0,invalid)->apply(project(compiler.bind_in(planning_node<c::In>(a,sequence(2)))));},"invalid native InSet binding");
    invalid = bindings(owner,{a}); invalid.in_set = decltype(invalid.in_set)::make(access,capture(owner,{a}),[](c::PlanningOwnerAccess &,const Capture &value,const c::PlanningBorrow<const c::InSet> &node)->c::PlanningBorrow<const c::InSet>{return compiler_for(value).bind_in_set(planning_node<c::InSet>(node->child(),c::LiteralValueSet({d::Value::INTEGER(8),d::Value::INTEGER(9)}),node->legacy_null_in_empty_behavior()));});
    rejects([&]{planning_node<c::OptimizeIn>(0,invalid)->apply(project(compiler.bind_in(planning_node<c::In>(a,sequence(2)))));},"invalid native InSet binding");
    rejects([&]{planning_node<c::OptimizeIn>()->apply({});},"null OptimizeIn plan");
    auto relation = planning_node<c::LocalRelation>(c::LogicalPlan::Attributes{a});
    auto filter = planning_node<c::Filter>(compiler.bind_in(planning_node<c::In>(a,Children{number(1)})),relation);
    auto tree = planning_node<c::Project>(c::Project::ProjectList{planning_node<c::Alias>(compiler.bind_in(planning_node<c::In>(a,sequence(11))),"out")},filter);
    auto full_tree = planning_node<c::OptimizeIn>(10,bindings(owner,{a}))->apply(tree);
    check(bool(planning_cast<const c::InSet>(result(full_tree))) && bool(planning_cast<const c::EqualTo>(planning_cast<const c::Filter>(full_tree->children()[0])->condition())),
        "LP down traversal reaches Project and its Filter child");
}
}
int main() {
    try { lemo::test::initialize_planner_conf(); lemo::test::physical::owner_run([]{ d::DuckDB database(nullptr); auto owner=lemo::NativePlanningConnection::create(std::make_unique<d::Connection>(database)); branches(owner); empty_and_execution(owner); traversal_and_failures(owner); });
        std::cout << "OptimizeIn source policy, native binding and execution passed\n"; return 0;
    } catch (const std::exception &error) { std::cerr << error.what() << '\n'; return 1; }
}
