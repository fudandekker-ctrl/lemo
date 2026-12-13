#include "gtest_runner.hpp"
#include "lemo/catalyst/optimizer/limit_push_down.hpp"
#include "lemo/catalyst/optimizer/constant_folding.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/rules/rule_executor.hpp"
#include "lemo/native_planning/catalyst_arithmetic.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include "lemo/execution/planning_heap.hpp"
#include "lemo/native_planning/planning_connection.hpp"
#include <iostream>
#include <limits>

// Fixed Spark 4.0.1 / 29434ea: Optimizer.scala800-893,
// LimitPushdownSuite and EliminateSortsSuite483-492.
namespace {
using namespace lemo::catalyst;
template<class T,class... Args>auto make(Args&&... args){auto access=CurrentAccess::get();return NodeFactory<T>::make(access,std::forward<Args>(args)...);}
template<class T,class U>auto cast(const PlanningBorrow<U> &value){auto access=CurrentAccess::get();return access.template cast<T>(value);}
template<class Callback,class Captures,class Fn>Callback closure(const Captures &captures,Fn fn){auto access=CurrentAccess::get();return Callback::make(access,captures,fn);}
using LP = LogicalPlan::Ptr;
using Expr = Expression::Ptr;
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
template<class T> auto as(const LP &plan) {
    auto result = cast<const T>(plan); check(bool(result),"unexpected logical node"); return result;
}
template<class F> void rejects(F action, const char *message) {
    bool rejected = false; try { action(); } catch (const std::exception &) { rejected = true; }
    check(rejected,message);
}
auto literal(int32_t value) { return make<Literal>(duckdb::Value::INTEGER(value)); }
// Describes explicit bounds only; not measured data or a substitute executor.
class Source final : public LeafNode {
    using StoredOutput=std::vector<cppgc::Member<const Attribute>>;
    struct GCArgs{PreparedOrigin origin;LeafLike<LogicalPlan>::PreparedChildren children;std::tuple<StoredOutput,std::optional<int64_t>,std::optional<int64_t>>fields;};friend struct NodeFactory<Source>;
    static GCArgs prepare(PlanningOwnerAccess &access,Attributes output,std::optional<int64_t> total={},std::optional<int64_t> partition={}){StoredOutput stored;for(const auto &a:output)stored.push_back(access.member(a));return {capture_origin(),prepare_children(access,{}),{std::move(stored),total,partition}};}
public:
    Source(PlanningOwnerAccess &access,GCArgs &&args)noexcept:LeafNode(access,std::move(args.origin),std::move(args.children)),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{LeafNode::Trace(v);fields_.Trace(v);}
    Attributes output()const override{auto access=CurrentAccess::get();Attributes result;for(const auto &a:fields_.get<0>())result.push_back(access.local(a));return result;}
    std::optional<int64_t>max_rows()const override{return fields_.get<1>();}
    std::optional<int64_t>max_rows_per_partition()const override{return fields_.get<2>();}
    std::string node_name()const override{return "LimitBoundFixture";}
    std::string arg_string(int32_t)const override{return {};}
    std::string code_arguments()const override{return {};}
    JsonFields json_fields()const override{return {};}
protected:
    Expressions expression_arguments()const override{return {};}
    Ptr copy_with_children(Children children)const override{check(children.empty(),"leaf children");return make<Source>(output(),max_rows(),max_rows_per_partition());}
    Ptr copy_with_expressions(Expressions expressions)const override{check(expressions.empty(),"leaf expressions");return make<Source>(output(),max_rows(),max_rows_per_partition());}
    bool same_parameters(const LogicalPlan &other)const override{const auto &source=static_cast<const Source &>(other);const auto a=output(),b=source.output();if(max_rows()!=source.max_rows()||max_rows_per_partition()!=source.max_rows_per_partition()||a.size()!=b.size())return false;for(size_t i=0;i<a.size();++i)if(!a[i]->fast_equals(*b[i]))return false;return true;}
    size_t parameter_hash()const override{return fields_.get<0>().size();}
private:PlanningFields<StoredOutput,std::optional<int64_t>,std::optional<int64_t>>fields_;
};
struct Fixture {
    AttributePtr a = make<AttributeReference>("a",duckdb::LogicalType::INTEGER);
    AttributePtr b = make<AttributeReference>("b",duckdb::LogicalType::INTEGER);
    LP left = make<Source>(LogicalPlan::Attributes{a});
    LP right = make<Source>(LogicalPlan::Attributes{b});
};
PlanningBorrow<const Union> result_union(const LP &plan) { return as<Union>(as<LocalLimit>(plan)->child()); }
void bounds_and_union() {
    Fixture f; auto rule=make<LimitPushDown>(); auto five = literal(5);
    for (int64_t bound : {4,5,8}) {
        auto child = make<Source>(LogicalPlan::Attributes{f.a},100,bound);
        auto u = make<Union>(LogicalPlan::Children{child});
        auto result = result_union(rule->apply(make<LocalLimit>(five,u)));
        if (bound > 5) check(as<LocalLimit>(result->children()[0])->child() == child,"strictly smaller limit inserts below Union");
        else check(result->children()[0] == child,"equal/larger limit retains bound; uses per-partition not total cap");
    }
    auto bounded = Limit::apply(literal(8),f.left);
    auto u = make<Union>(LogicalPlan::Children{bounded});
    auto inserted = as<LocalLimit>(result_union(rule->apply(make<LocalLimit>(five,u)))->children()[0]);
    check(inserted->limit_expr() == five && bool(cast<const LocalLimit>(inserted->child())),
        "insertion strips one GlobalLimit while preserving inner LocalLimit pending EliminateLimits");
    auto small = Limit::apply(literal(4),f.left);
    check(result_union(rule->apply(make<LocalLimit>(five,make<Union>(LogicalPlan::Children{small}))))->children()[0] == small,
        "non-inserting path never strips GlobalLimit");
    auto two = make<Union>(f.left,f.right);
    auto result = result_union(rule->apply(make<LocalLimit>(five,two)));
    check(as<LocalLimit>(result->children()[0])->limit_expr() == five && as<LocalLimit>(result->children()[1])->limit_expr() == five,
        "same original limit expression pushed to both unknown-bound branches");
}
void joins() {
    Fixture f; auto rule=make<LimitPushDown>(); auto five = literal(5);
    for (int kind = 0; kind < 8; ++kind) for (bool conditional : {false,true}) for (bool projected : {false,true}) {
        JoinType::Ptr type;
        if (kind == 0) type = make<Inner>(); if (kind == 1) type = make<Cross>();
        if (kind == 2) type = make<LeftOuter>(); if (kind == 3) type = make<RightOuter>();
        if (kind == 4) type = make<FullOuter>(); if (kind == 5) type = make<LeftSemi>();
        if (kind == 6) type = make<LeftAnti>(); if (kind == 7) type = make<LeftSingle>();
        std::optional<Expr> condition = conditional ? std::optional<Expr>(make<EqualTo>(f.a,f.b)) : std::nullopt;
        JoinHint hint{HintInfo{SHUFFLE_MERGE},HintInfo{BROADCAST}};
        auto join = make<Join>(f.left,f.right,type,condition,hint);
        LP child = projected ? LP(make<Project>(Project::ProjectList{f.a},join)) : LP(join);
        auto original = make<LocalLimit>(five,child); auto rewritten = as<LocalLimit>(rule->apply(original));
        auto result = as<Join>(projected ? as<Project>(rewritten->child())->child() : rewritten->child());
        const bool push_left = conditional ? kind == 2 : kind < 7;
        const bool push_right = conditional ? kind == 3 : kind < 7;
        check(bool(cast<const LocalLimit>(result->left())) == push_left,"left Join limit matrix");
        check(bool(cast<const LocalLimit>(result->right())) == push_right,"right Join limit matrix including independent semi-right1");
        if (push_right) check(IntegerLiteral::unapply(*as<LocalLimit>(result->right())->limit_expr()) ==
            (kind == 5 || kind == 6 ? 1 : 5),"semi/anti right cap is fixed1, not outer limit");
        check(result->condition() == condition && result->hint() == hint && result->join_type() == type,"Join parameters unchanged");
    }
    for (bool anti : {false,true}) {
        JoinType::Ptr type = anti ? JoinType::Ptr(make<LeftAnti>()) : JoinType::Ptr(make<LeftSemi>());
        auto bare = make<Join>(f.left,f.right,type);
        auto result = as<Join>(rule->apply(bare));
        check(result->left() == f.left && as<LocalLimit>(result->right())->child() == f.right,"bare semi/anti right existence cap applies without outer limit");
        auto known_one = make<Source>(LogicalPlan::Attributes{f.b},1,9);
        auto guarded = make<Join>(f.left,known_one,type);
        check(rule->apply(guarded) == guarded,"outer semi guard reads total maxRows before per-partition helper");
    }
}
void aggregate_one() {
    Fixture f; auto rule=make<LimitPushDown>();
    auto sort = make<Sort>(SortOrder::Ordering{make<SortOrder>(f.a,SortDirection::ascending())},true,f.left);
    auto aggregate = make<Aggregate>(Expression::Children{f.a},Aggregate::AggregateList{f.a},sort);
    auto original = Limit::apply(literal(1),aggregate);
    auto result = as<Project>(as<LocalLimit>(as<GlobalLimit>(rule->apply(original))->child())->child());
    check(as<LocalLimit>(result->child())->child() == f.left,"limit1 group-only invokes actual EliminateSorts before Project conversion");
    auto alias = make<Alias>(f.a,"out");
    auto outer = make<Project>(Project::ProjectList{alias},aggregate);
    auto projected = as<Project>(as<LocalLimit>(as<GlobalLimit>(rule->apply(Limit::apply(literal(1),outer)))->child())->child());
    check(projected->project_list()[0] == alias && bool(cast<const Project>(projected->child())),
        "outer Project and alias identity retained above aggregate-derived Project");
    auto two = Limit::apply(literal(2),aggregate);
    check(rule->apply(two) == two,"only exact INTEGER1 group-only is transformed");
    auto mismatched = make<GlobalLimit>(literal(1),make<LocalLimit>(literal(2),aggregate));
    check(rule->apply(mismatched) == mismatched,"Limit extractor requires matching pair expressions");
}
class Batch final : public RuleExecutor<LogicalPlan> {
    using EvaluatorStored=typename FieldCodec<ConstantEvaluator>::Stored;
    struct GCArgs{std::tuple<LimitPushDownOptionsStored,EvaluatorStored>fields;};friend struct NodeFactory<Batch>;
    static GCArgs prepare(PlanningOwnerAccess &access,LimitPushDownOptions options,ConstantEvaluator evaluator){return {{FieldCodec<LimitPushDownOptions>::store(access,std::move(options)),FieldCodec<ConstantEvaluator>::store(access,std::move(evaluator))}};}
public:
    Batch(PlanningOwnerAccess &access,GCArgs &&args)noexcept:RuleExecutor(access),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{RuleExecutor<LogicalPlan>::Trace(v);fields_.Trace(v);}
protected:
    std::string name()const override{return "LimitPushDownNativeFixture";}
    std::vector<RuleExecutor<LogicalPlan>::Batch>batches()const override{auto access=CurrentAccess::get();return {{"Limit pushdown",fixed_point(10),{make<LimitPushDown>(FieldRead<LimitPushDownOptionsStored>::read(access,fields_.get<0>())),make<ConstantFolding>(FieldRead<EvaluatorStored>::read(access,fields_.get<1>()))}}};}
private:PlanningFields<LimitPushDownOptionsStored,EvaluatorStored>fields_;
};
class BindCount final:public lemo::execution::PlanningHeapObject {
    struct GCArgs{std::tuple<size_t>fields;};friend struct NodeFactory<BindCount>;
    static GCArgs prepare(PlanningOwnerAccess &){return {{0}};}
public:
    BindCount(PlanningOwnerAccess &access,GCArgs &&args)noexcept:PlanningHeapObject(access),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{PlanningHeapObject::Trace(v);fields_.Trace(v);}
    void increment()const{++fields_.get<0>();}size_t value()const{return fields_.get<0>();}
private:mutable PlanningFields<size_t>fields_;
};
void native_offset(lemo::NativePlanningConnection lease) {
    auto connection=lease.get();Fixture f;auto binds=make<BindCount>();LimitPushDownOptions options;
    using Captures=std::tuple<QualifiedNative<lemo::NativePlanningConnection>,PlanningBorrow<const BindCount>>;
    options.bind_add=closure<LimitPushDownOptions::AddBinder>(Captures{qualify_native(lease),binds},[](PlanningOwnerAccess &,const Captures &captures,const PlanningBorrow<const Add> &description){std::get<1>(captures)->increment();return cast<const Add>(lemo::bind_native_binary_arithmetic(*std::get<0>(captures).get().get(),description));});
    auto rule=make<LimitPushDown>(options); auto le = literal(1), oe = literal(2);
    auto original = make<LocalLimit>(le,make<Offset>(oe,f.left));
    auto result = as<Offset>(rule->apply(original)); auto local = as<LocalLimit>(result->child());
    auto sum = cast<const Add>(local->limit_expr());
    check(sum && sum->left() == le && sum->right() == oe && sum->binding_matches_input() && result->offset_expr() == oe && binds->value() == 1,
        "Offset rewrite binds actual Add, retains operand order/identity, does not fold result");
    lemo::CatalystExpressionCompiler compiler(*connection,AttributeSeq({}));
    check(compiler.evaluate_constant(sum).GetValue<int32_t>() == 3,"DuckDB alone computes offset sum");
    using EvalCaptures=std::tuple<QualifiedNative<lemo::NativePlanningConnection>>;
    auto evaluator=closure<ConstantEvaluator>(EvalCaptures{qualify_native(lease)},[](PlanningOwnerAccess &,const EvalCaptures &captures,const Expr &e){return lemo::CatalystExpressionCompiler(*std::get<0>(captures).get().get(),AttributeSeq({})).evaluate_for_folding(e);});
    auto batch=make<Batch>(options,evaluator);
    auto folded = as<Offset>(batch->execute(original));
    check(IntegerLiteral::unapply(*as<LocalLimit>(folded->child())->limit_expr()) == 3,"real batch folds bound Add via native evaluator");
    rejects([&]{ make<LimitPushDown>()->apply(original); },"missing Add service explicitly rejected");
    auto legacy = options; legacy.arithmetic_mode = EvalMode::Legacy;
    rejects([&]{ make<LimitPushDown>(legacy)->apply(original); },"unsupported native legacy is not silently bound as ANSI");
    auto malformed = options; malformed.bind_add=closure<LimitPushDownOptions::AddBinder>(std::tuple<>{},[](PlanningOwnerAccess &,const std::tuple<> &,const PlanningBorrow<const Add> &)->PlanningBorrow<const Add>{return {};});
    rejects([&]{ make<LimitPushDown>(malformed)->apply(original); },"null binder result explicitly rejected");
    auto nested = make<LocalLimit>(literal(std::numeric_limits<int32_t>::max()-1),
        make<Offset>(literal(1),make<Offset>(literal(1),f.left)));
    auto expression = as<LocalLimit>(as<Offset>(as<Offset>(rule->apply(nested))->child())->child())->limit_expr();
    rejects([&]{ compiler.evaluate_constant(expression); },"nested generated ANSI overflow propagates from DuckDB");
}
}

namespace {
template<class Scenario>
void with_fixture(Scenario scenario) {
    duckdb::DuckDB database(nullptr);
    auto lease=lemo::NativePlanningConnection::create(std::make_unique<duckdb::Connection>(database));
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([&](PlanningOwnerAccess &) {
        scenario(lease);
    });
}
} // namespace

TEST(LimitPushDown, BoundsAndUnion) {
    with_fixture([](auto &) { bounds_and_union(); });
}

TEST(LimitPushDown, Joins) {
    with_fixture([](auto &) { joins(); });
}

TEST(LimitPushDown, AggregateOne) {
    with_fixture([](auto &) { aggregate_one(); });
}

TEST(LimitPushDown, NativeOffset) {
    with_fixture([](auto &lease) { native_offset(lease); });
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
