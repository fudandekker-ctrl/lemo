#include "gtest_runner.hpp"
#include "lemo/catalyst/optimizer/eliminate_sorts.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/expressions/null_expressions.hpp"
#include "lemo/catalyst/expressions/nondeterministic.hpp"
#include "lemo/catalyst/expressions/apply_function_expression.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include "lemo/catalyst/rules/rule_executor.hpp"
#include "lemo/native_planning/catalyst_aggregate.hpp"
#include "lemo/native_planning/catalyst_callable.hpp"
#include <iostream>

// Spark 4.0.1 / 29434ea: Optimizer.scala:1673-1745 and EliminateSortsSuite.
// Metadata-only expressions never evaluate data or claim native qualification.
namespace {
using namespace lemo::catalyst;
using LP = LogicalPlan::Ptr;
using Expr = Expression::Ptr;
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
template<class T,class... Args>auto make(Args &&...args){auto access=CurrentAccess::get();return NodeFactory<T>::make(access,std::forward<Args>(args)...);}
template<class T,class U>auto cast(const PlanningBorrow<U> &value){auto access=CurrentAccess::get();return access.template cast<T>(value);}
template<class T> auto as(const LP &plan) {
    auto result = cast<const T>(plan); check(bool(result),"unexpected logical node"); return result;
}
class Function:public UnaryExpression {
protected:
    struct BaseGCArgs{PreparedOrigin origin;PreparedChildren children;std::tuple<bool>fields;};
    static BaseGCArgs prepare_base(PlanningOwnerAccess &access,Expr input,bool stable=true){return {capture_origin(),prepare_children(access,{input}),{stable}};}
    Function(PlanningOwnerAccess &access,BaseGCArgs &&args)noexcept:UnaryExpression(access,std::move(args.origin),std::move(args.children)),fields_(std::move(args.fields)){}
private:
    struct GCArgs{BaseGCArgs base;};friend struct NodeFactory<Function>;
    static GCArgs prepare(PlanningOwnerAccess &access,Expr input,bool stable=true){return {prepare_base(access,input,stable)};}
    bool stable()const{return fields_.get<0>();}
public:
    Function(PlanningOwnerAccess &access,GCArgs &&args)noexcept:Function(access,std::move(args.base)){}
    void Trace(cppgc::Visitor *v)const override{UnaryExpression::Trace(v);fields_.Trace(v);}
    bool deterministic()const override{return stable()&&child()->deterministic();}
    bool foldable()const override{return false;}
    duckdb::LogicalType data_type()const override{return child()->data_type();}
    std::string node_name()const override{return "SortFunctionFixture";}
    std::string arg_string(int32_t)const override{return {};}std::string code_arguments()const override{return {};}JsonFields json_fields()const override{return {};}
protected:
    Ptr copy_with_children(Children children)const override{return make<Function>(children.at(0),stable());}
    bool same_parameters(const Expression&other)const override{return stable()==static_cast<const Function&>(other).stable();}
    size_t parameter_hash()const override{return stable();}
private:PlanningFields<bool>fields_;
};
class Udf final:public Function,public UserDefinedExpression {
    struct GCArgs{BaseGCArgs base;std::tuple<std::string>fields;};friend struct NodeFactory<Udf>;
    static GCArgs prepare(PlanningOwnerAccess &access,Expr child){return {prepare_base(access,child),{"native_udf_description"}};}
public:
    Udf(PlanningOwnerAccess &access,GCArgs &&args)noexcept:Function(access,std::move(args.base)),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{Function::Trace(v);fields_.Trace(v);}
    const std::string &name()const override{return fields_.get<0>();}
protected:
    Ptr copy_with_children(Children children)const override{return make<Udf>(children.at(0));}
private:PlanningFields<std::string>fields_;
};
struct Fixture {
    AttributePtr a = make<AttributeReference>("a",duckdb::LogicalType::INTEGER,true);
    AttributePtr b = make<AttributeReference>("b",duckdb::LogicalType::INTEGER,true);
    LP input = make<LocalRelation>(LogicalPlan::Attributes{a,b});
};
auto order(Expr value) { return make<SortOrder>(std::move(value),SortDirection::ascending()); }
auto sorted(LP child, Expr key, bool global = true) {
    return make<Sort>(SortOrder::Ordering{order(std::move(key))},global,std::move(child));
}
auto one() { return make<Literal>(duckdb::Value::INTEGER(1)); }
class Batch final:public RuleExecutor<LogicalPlan> {
    struct GCArgs{std::tuple<>fields;};friend struct NodeFactory<Batch>;
    static GCArgs prepare(PlanningOwnerAccess &){return {{}};}
public:
    Batch(PlanningOwnerAccess &access,GCArgs &&args)noexcept:RuleExecutor<LogicalPlan>(access),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{RuleExecutor<LogicalPlan>::Trace(v);fields_.Trace(v);}
protected:
    std::string name() const override { return "EliminateSortsSourceFixture"; }
    std::vector<RuleExecutor<LogicalPlan>::Batch> batches() const override {
        return {{"Eliminate Sorts",once,{make<EliminateSorts>()}}};
    }
private:PlanningFields<>fields_;
};
void sort_contracts() {
    Fixture f; auto rule=make<EliminateSorts>();
    check(rule->apply(make<Sort>(SortOrder::Ordering{},true,f.input)) == f.input,"empty order removes Sort");
    check(rule->apply(sorted(f.input,one())) == f.input,"all foldable order children remove Sort");
    auto variable = order(f.a); auto mixed = make<Sort>(SortOrder::Ordering{order(one()),variable},false,f.input);
    auto pruned = as<Sort>(rule->apply(mixed));
    check(pruned->order() == SortOrder::Ordering{variable} && !pruned->global() && pruned->child() == f.input,
        "partial foldable pruning preserves actual orders and global flag");
    auto inner = sorted(f.input,f.b,true);
    auto first_case = make<Sort>(SortOrder::Ordering{order(one()),variable},true,inner);
    auto first_pass = as<Sort>(rule->apply(first_case));
    check(first_pass->child() == inner,"foldable first case does not recursively reapply same-node second case");
    check(as<Sort>(rule->apply(first_pass))->child() == f.input,"later pass can remove the old child sort");
    for (bool outer_global : {false,true}) for (bool inner_global : {false,true}) {
        auto child = sorted(f.input,f.b,inner_global); auto original = sorted(child,f.a,outer_global);
        auto actual = as<Sort>(rule->apply(original));
        check(actual->child() == (outer_global || !inner_global ? f.input : LP(child)),
            "global/local removal follows source scope without comparing sort keys");
    }
    auto limit = make<LocalLimit>(one(),inner);
    auto local = as<LocalLimit>(as<Sort>(rule->apply(sorted(limit,f.a)))->child());
    check(local->child() == f.input && local->limit_expr() == limit->limit_expr(),"LocalLimit retained while underlying Sort removed");
    auto global_limit = make<GlobalLimit>(one(),inner);
    auto blocked = sorted(global_limit,f.a);
    check(as<Sort>(rule->apply(blocked))->child() == global_limit,"GlobalLimit stops recursive removal");
    auto project = make<Project>(Project::ProjectList{f.a,f.b},inner);
    auto filter = make<Filter>(make<IsNotNull>(f.a),project);
    auto result = as<Filter>(as<Sort>(rule->apply(sorted(filter,f.a)))->child());
    check(as<Project>(result->child())->child() == f.input,"deterministic Filter and Project retain nodes but pass recursion");
    auto unstable = make<Project>(Project::ProjectList{f.a,make<Alias>(make<Function>(f.b,false),"v")},inner);
    check(as<Sort>(rule->apply(sorted(unstable,f.a)))->child() == unstable,"nondeterministic Project is a barrier");
    auto unstable_filter = make<Filter>(make<Function>(make<IsNotNull>(f.a),false),inner);
    check(as<Sort>(rule->apply(sorted(unstable_filter,f.a)))->child() == unstable_filter,"nondeterministic Filter is a barrier");
    auto batch=make<Batch>();
    check(batch->execute(first_case)->fast_equals(*first_pass),"real Once batch preserves source first-case behavior");
}
void repartition_and_join() {
    Fixture f; auto rule=make<EliminateSorts>(); auto inner = sorted(f.input,f.a,true);
    for (const auto &operation : LogicalPlan::Children{
            make<Repartition>(3,true,inner),make<RepartitionByExpression>(Expression::Children{f.a},inner,3),
            make<RebalancePartitions>(Expression::Children{f.a},inner,3)}) {
        check(rule->apply(operation) == operation,"repartition alone is not a sort-removal trigger");
        auto actual = as<Sort>(rule->apply(sorted(operation,f.b,false)));
        check(actual->child()->children()[0] == f.input,"repartition promotes local removal scope to permit global sort removal");
    }
    auto unstable_repartition = make<RepartitionByExpression>(Expression::Children{make<Function>(f.a,false)},inner,3);
    check(as<Sort>(rule->apply(sorted(unstable_repartition,f.b,false)))->child() == unstable_repartition,
        "nondeterministic repartition expressions block promotion");
    for (bool deterministic : {false,true}) {
        Expr condition = make<Function>(Literal::true_literal(),deterministic);
        auto right = make<LocalRelation>(LogicalPlan::Attributes{f.b->new_instance()->to_attribute()});
        auto join = make<Join>(inner,sorted(right,right->output()[0]),make<FullOuter>(),condition);
        auto actual = as<Join>(rule->apply(join));
        check(actual->left() == (deterministic ? f.input : LP(inner)),"Join condition determinism gates both children");
        check(actual->right() == (deterministic ? LP(right) : join->right()) && actual->condition() == join->condition(),
            "Join removal preserves original condition and types");
    }
}
// Unknown native definitions do not acquire a proof by looking like a Count.
class UnknownDefinition final:public NativeAggregateDefinition {
    struct GCArgs{std::tuple<cppgc::Member<const NativeAggregateDefinition>>fields;};friend struct NodeFactory<UnknownDefinition>;
    static GCArgs prepare(PlanningOwnerAccess &access,PlanningBorrow<const NativeAggregateDefinition> definition){return {{access.member(definition)}};}
    PlanningBorrow<const NativeAggregateDefinition>definition()const{auto access=CurrentAccess::get();return access.local(fields_.get<0>());}
public:
    UnknownDefinition(PlanningOwnerAccess &access,GCArgs &&args)noexcept:NativeAggregateDefinition(access),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{NativeAggregateDefinition::Trace(v);fields_.Trace(v);}
    const std::vector<AnnotatedType>&argument_types()const override{return definition()->argument_types();}
    const AnnotatedType&result_type()const override{return definition()->result_type();}
    const duckdb::LogicalType&state_type()const override{return definition()->state_type();}
    const std::string&name()const override{return definition()->name();}
    bool deterministic()const override{return true;}bool throwable()const override{return false;}bool order_dependent()const override{return false;}
    bool equals(const NativeAggregateDefinition&other)const override{return this==&other;}
    size_t hash_code()const override{return 0;}
private:PlanningFields<cppgc::Member<const NativeAggregateDefinition>>fields_;
};
auto aggregate_qualification(duckdb::Connection &connection) {
    Fixture f; auto rule=make<EliminateSorts>(); auto inner = sorted(f.input,f.a);
    auto count = lemo::bind_native_count(connection,f.a), count_star = lemo::bind_native_count_star(connection);
    check(count->sort_order_irrelevant() && count_star->sort_order_irrelevant(),"fixed native Count and CountStar kernels supply qualification");
    auto unqualified = make<NativeAggregateFunction>(Expression::Children{f.a},make<UnknownDefinition>(count->definition()));
    auto wrong_type = make<AttributeReference>("different_type",duckdb::LogicalType::BIGINT);
    auto stale = cast<const NativeAggregateFunction>(count->with_new_children({wrong_type}));
    check(!unqualified->sort_order_irrelevant() && !stale->sort_order_irrelevant(),"unknown name lookalike and stale binding have no proof");
    auto max = lemo::bind_native_max(connection,f.a), first = lemo::bind_native_first(connection,f.a,false), sum = lemo::bind_native_sum(connection,f.a);
    auto double_attr = make<AttributeReference>("double_input",duckdb::LogicalType::DOUBLE);
    auto floating_sum = lemo::bind_native_sum(connection,double_attr);
    for (const auto &function : std::vector<PlanningBorrow<const NativeAggregateFunction>>{count,count_star,unqualified,max,first,sum,floating_sum}) {
        LP input = function == floating_sum ? make<LocalRelation>(LogicalPlan::Attributes{double_attr}) : f.input;
        auto sorted_input = sorted(input,input->output()[0]);
        auto output = make<Alias>(function->to_aggregate_expression(),"result");
        auto aggregate = make<Aggregate>(Expression::Children{},Aggregate::AggregateList{output},sorted_input);
        auto actual = as<Aggregate>(rule->apply(aggregate));
        const bool removable = function == count || function == count_star || function == max || function == sum;
        check(actual->child() == (removable ? input : LP(sorted_input)),
            (std::string("unexpected input sorting for aggregate ") + function->definition()->name()).c_str());
        check(actual->aggregate_expressions() == aggregate->aggregate_expressions(),"aggregate output expressions remain exact objects");
    }
    auto group_only = make<Aggregate>(Expression::Children{f.a},Aggregate::AggregateList{f.a},inner);
    check(as<Aggregate>(rule->apply(group_only))->child() == f.input,"group-only expression recursion permits removal");
    auto count_alias = make<Alias>(count->to_aggregate_expression(),"c");
    auto udf_alias = make<Alias>(make<Udf>(f.a),"u");
    auto with_udf = make<Aggregate>(Expression::Children{f.a},Aggregate::AggregateList{f.a,count_alias,udf_alias},inner);
    check(rule->apply(with_udf) == with_udf,"nested source UserDefinedExpression blocks aggregate removal");
    auto callable = lemo::bind_native_callable(connection,"main","abs",AnnotatedType(f.a->data_type(),f.a->type_annotations()));
    auto generic = make<Alias>(make<ApplyFunctionExpression>(callable,Expression::Children{f.a}),"generic");
    auto generic_aggregate = make<Aggregate>(Expression::Children{f.a},Aggregate::AggregateList{f.a,count_alias,generic},inner);
    check(rule->apply(generic_aggregate) == generic_aggregate,"unclassified native generic scalar call retains ordering");
    return generic_aggregate;
}
}

TEST(EliminateSorts, SortContracts) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](PlanningOwnerAccess &) { sort_contracts(); });
}

TEST(EliminateSorts, RepartitionAndJoin) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](PlanningOwnerAccess &) { repartition_and_join(); });
}

TEST(EliminateSorts, AggregateQualificationAcrossCollection) {
    duckdb::DuckDB database(nullptr);duckdb::Connection connection(database);lemo::execution::PlanningHeapHost heap;auto root=heap.export_root([&](PlanningOwnerAccess &){return aggregate_qualification(connection);});heap.collect();heap.invoke([&](PlanningOwnerAccess &access){auto aggregate=access.borrow(root);check(make<EliminateSorts>()->apply(aggregate)==aggregate && aggregate->aggregate_expressions().size()==3 && bool(cast<const Sort>(aggregate->child())),"Root retains native scalar classification and actual aggregate sort barrier across frames");});
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
