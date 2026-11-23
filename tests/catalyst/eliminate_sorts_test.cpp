#include "cspark/catalyst/optimizer/eliminate_sorts.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include "cspark/catalyst/expressions/null_expressions.hpp"
#include "cspark/catalyst/expressions/nondeterministic.hpp"
#include "cspark/catalyst/expressions/apply_function_expression.hpp"
#include "cspark/catalyst/plans/logical/local_relation.hpp"
#include "cspark/catalyst/rules/rule_executor.hpp"
#include "cspark/native_planning/catalyst_aggregate.hpp"
#include "cspark/native_planning/catalyst_callable.hpp"
#include <iostream>

// Spark 4.0.1 / 29434ea: Optimizer.scala:1673-1745 and EliminateSortsSuite.
// Metadata-only expressions never evaluate data or claim native qualification.
namespace {
using namespace cspark::catalyst;
using LP = LogicalPlan::Ptr;
using Expr = Expression::Ptr;
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
template<class T> auto as(const LP &plan) {
    auto result = std::dynamic_pointer_cast<const T>(plan); check(bool(result),"unexpected logical node"); return result;
}
class Function : public UnaryExpression {
public:
    explicit Function(Expr input, bool stable = true) : UnaryExpression(std::move(input)), stable_(stable) {}
    bool deterministic() const override { return stable_ && child()->deterministic(); }
    bool foldable() const override { return false; }
    duckdb::LogicalType data_type() const override { return child()->data_type(); }
    std::string node_name() const override { return "SortFunctionFixture"; }
    std::string arg_string(size_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    Ptr copy_with_children(Children children) const override { return std::make_shared<Function>(children.at(0),stable_); }
    bool same_parameters(const Expression &other) const override { return stable_ == static_cast<const Function &>(other).stable_; }
    size_t parameter_hash() const override { return stable_; }
private:
    const bool stable_;
};
class Udf final : public Function, public UserDefinedExpression {
public:
    explicit Udf(Expr child) : Function(std::move(child)) {}
    const std::string &name() const override { return name_; }
protected:
    Ptr copy_with_children(Children children) const override { return std::make_shared<Udf>(children.at(0)); }
private:
    const std::string name_ = "native_udf_description";
};
struct Fixture {
    AttributePtr a = std::make_shared<AttributeReference>("a",duckdb::LogicalType::INTEGER,true);
    AttributePtr b = std::make_shared<AttributeReference>("b",duckdb::LogicalType::INTEGER,true);
    LP input = std::make_shared<LocalRelation>(LogicalPlan::Attributes{a,b});
};
auto order(Expr value) { return std::make_shared<SortOrder>(std::move(value),SortDirection::ascending()); }
auto sorted(LP child, Expr key, bool global = true) {
    return std::make_shared<Sort>(SortOrder::Ordering{order(std::move(key))},global,std::move(child));
}
auto one() { return std::make_shared<Literal>(duckdb::Value::INTEGER(1)); }
class Batch final : public RuleExecutor<LogicalPlan> {
protected:
    std::string name() const override { return "EliminateSortsSourceFixture"; }
    std::vector<RuleExecutor<LogicalPlan>::Batch> batches() const override {
        return {{"Eliminate Sorts",once,{std::make_shared<EliminateSorts>()}}};
    }
};
void sort_contracts() {
    Fixture f; EliminateSorts rule;
    check(rule.apply(std::make_shared<Sort>(SortOrder::Ordering{},true,f.input)) == f.input,"empty order removes Sort");
    check(rule.apply(sorted(f.input,one())) == f.input,"all foldable order children remove Sort");
    auto variable = order(f.a); auto mixed = std::make_shared<Sort>(SortOrder::Ordering{order(one()),variable},false,f.input);
    auto pruned = as<Sort>(rule.apply(mixed));
    check(pruned->order() == SortOrder::Ordering{variable} && !pruned->global() && pruned->child() == f.input,
        "partial foldable pruning preserves actual orders and global flag");
    auto inner = sorted(f.input,f.b,true);
    auto first_case = std::make_shared<Sort>(SortOrder::Ordering{order(one()),variable},true,inner);
    auto first_pass = as<Sort>(rule.apply(first_case));
    check(first_pass->child() == inner,"foldable first case does not recursively reapply same-node second case");
    check(as<Sort>(rule.apply(first_pass))->child() == f.input,"later pass can remove the old child sort");
    for (bool outer_global : {false,true}) for (bool inner_global : {false,true}) {
        auto child = sorted(f.input,f.b,inner_global); auto original = sorted(child,f.a,outer_global);
        auto actual = as<Sort>(rule.apply(original));
        check(actual->child() == (outer_global || !inner_global ? f.input : LP(child)),
            "global/local removal follows source scope without comparing sort keys");
    }
    auto limit = std::make_shared<LocalLimit>(one(),inner);
    auto local = as<LocalLimit>(as<Sort>(rule.apply(sorted(limit,f.a)))->child());
    check(local->child() == f.input && local->limit_expr() == limit->limit_expr(),"LocalLimit retained while underlying Sort removed");
    auto global_limit = std::make_shared<GlobalLimit>(one(),inner);
    auto blocked = sorted(global_limit,f.a);
    check(as<Sort>(rule.apply(blocked))->child() == global_limit,"GlobalLimit stops recursive removal");
    auto project = std::make_shared<Project>(Project::ProjectList{f.a,f.b},inner);
    auto filter = std::make_shared<Filter>(std::make_shared<IsNotNull>(f.a),project);
    auto result = as<Filter>(as<Sort>(rule.apply(sorted(filter,f.a)))->child());
    check(as<Project>(result->child())->child() == f.input,"deterministic Filter and Project retain nodes but pass recursion");
    auto unstable = std::make_shared<Project>(Project::ProjectList{f.a,std::make_shared<Alias>(std::make_shared<Function>(f.b,false),"v")},inner);
    check(as<Sort>(rule.apply(sorted(unstable,f.a)))->child() == unstable,"nondeterministic Project is a barrier");
    auto unstable_filter = std::make_shared<Filter>(std::make_shared<Function>(std::make_shared<IsNotNull>(f.a),false),inner);
    check(as<Sort>(rule.apply(sorted(unstable_filter,f.a)))->child() == unstable_filter,"nondeterministic Filter is a barrier");
    Batch batch;
    check(batch.execute(first_case)->fast_equals(*first_pass),"real Once batch preserves source first-case behavior");
}
void repartition_and_join() {
    Fixture f; EliminateSorts rule; auto inner = sorted(f.input,f.a,true);
    for (const auto &operation : LogicalPlan::Children{
            std::make_shared<Repartition>(3,true,inner),std::make_shared<RepartitionByExpression>(Expression::Children{f.a},inner,3),
            std::make_shared<RebalancePartitions>(Expression::Children{f.a},inner,3)}) {
        check(rule.apply(operation) == operation,"repartition alone is not a sort-removal trigger");
        auto actual = as<Sort>(rule.apply(sorted(operation,f.b,false)));
        check(actual->child()->children().at(0) == f.input,"repartition promotes local removal scope to permit global sort removal");
    }
    auto unstable_repartition = std::make_shared<RepartitionByExpression>(Expression::Children{std::make_shared<Function>(f.a,false)},inner,3);
    check(as<Sort>(rule.apply(sorted(unstable_repartition,f.b,false)))->child() == unstable_repartition,
        "nondeterministic repartition expressions block promotion");
    for (bool deterministic : {false,true}) {
        Expr condition = std::make_shared<Function>(Literal::true_literal(),deterministic);
        auto right = std::make_shared<LocalRelation>(LogicalPlan::Attributes{f.b->new_instance()->to_attribute()});
        auto join = std::make_shared<Join>(inner,sorted(right,right->output()[0]),std::make_shared<FullOuter>(),condition);
        auto actual = as<Join>(rule.apply(join));
        check(actual->left() == (deterministic ? f.input : LP(inner)),"Join condition determinism gates both children");
        check(actual->right() == (deterministic ? LP(right) : join->right()) && actual->condition() == join->condition(),
            "Join removal preserves original condition and types");
    }
}
// Unknown native definitions do not acquire a proof by looking like a Count.
class UnknownDefinition final : public NativeAggregateDefinition {
public:
    explicit UnknownDefinition(std::shared_ptr<const NativeAggregateDefinition> definition) : definition_(std::move(definition)) {}
    const std::vector<AnnotatedType> &argument_types() const override { return definition_->argument_types(); }
    const AnnotatedType &result_type() const override { return definition_->result_type(); }
    const duckdb::LogicalType &state_type() const override { return definition_->state_type(); }
    const std::string &name() const override { return definition_->name(); }
    bool deterministic() const override { return true; }
    bool throwable() const override { return false; }
    bool order_dependent() const override { return false; }
    bool equals(const NativeAggregateDefinition &other) const override { return this == &other; }
    size_t hash_code() const override { return 0; }
private:
    const std::shared_ptr<const NativeAggregateDefinition> definition_;
};
void aggregate_qualification(duckdb::Connection &connection) {
    Fixture f; EliminateSorts rule; auto inner = sorted(f.input,f.a);
    auto count = cspark::bind_native_count(connection,f.a), count_star = cspark::bind_native_count_star(connection);
    check(count->sort_order_irrelevant() && count_star->sort_order_irrelevant(),"fixed native Count and CountStar kernels supply qualification");
    auto unqualified = std::make_shared<NativeAggregateFunction>(Expression::Children{f.a},std::make_shared<UnknownDefinition>(count->definition()));
    auto wrong_type = std::make_shared<AttributeReference>("different_type",duckdb::LogicalType::BIGINT);
    auto stale = std::dynamic_pointer_cast<const NativeAggregateFunction>(count->with_new_children({wrong_type}));
    check(!unqualified->sort_order_irrelevant() && !stale->sort_order_irrelevant(),"unknown name lookalike and stale binding have no proof");
    auto max = cspark::bind_native_max(connection,f.a), first = cspark::bind_native_first(connection,f.a,false), sum = cspark::bind_native_sum(connection,f.a);
    auto double_attr = std::make_shared<AttributeReference>("double_input",duckdb::LogicalType::DOUBLE);
    auto floating_sum = cspark::bind_native_sum(connection,double_attr);
    for (const auto &function : std::vector<std::shared_ptr<const NativeAggregateFunction>>{count,count_star,unqualified,max,first,sum,floating_sum}) {
        LP input = function == floating_sum ? std::make_shared<LocalRelation>(LogicalPlan::Attributes{double_attr}) : f.input;
        auto sorted_input = sorted(input,input->output()[0]);
        auto output = std::make_shared<Alias>(function->to_aggregate_expression(),"result");
        auto aggregate = std::make_shared<Aggregate>(Expression::Children{},Aggregate::AggregateList{output},sorted_input);
        auto actual = as<Aggregate>(rule.apply(aggregate));
        check(actual->child() == (function == count || function == count_star ? input : LP(sorted_input)),
            "only proven native family removes aggregate input sorting");
        check(actual->aggregate_expressions() == aggregate->aggregate_expressions(),"aggregate output expressions remain exact objects");
    }
    auto group_only = std::make_shared<Aggregate>(Expression::Children{f.a},Aggregate::AggregateList{f.a},inner);
    check(as<Aggregate>(rule.apply(group_only))->child() == f.input,"group-only expression recursion permits removal");
    auto count_alias = std::make_shared<Alias>(count->to_aggregate_expression(),"c");
    auto udf_alias = std::make_shared<Alias>(std::make_shared<Udf>(f.a),"u");
    auto with_udf = std::make_shared<Aggregate>(Expression::Children{f.a},Aggregate::AggregateList{f.a,count_alias,udf_alias},inner);
    check(rule.apply(with_udf) == with_udf,"nested source UserDefinedExpression blocks aggregate removal");
    auto callable = cspark::bind_native_callable(connection,"main","abs",AnnotatedType(f.a->data_type(),f.a->type_annotations()));
    auto generic = std::make_shared<Alias>(std::make_shared<ApplyFunctionExpression>(callable,Expression::Children{f.a}),"generic");
    auto generic_aggregate = std::make_shared<Aggregate>(Expression::Children{f.a},Aggregate::AggregateList{f.a,count_alias,generic},inner);
    check(rule.apply(generic_aggregate) == generic_aggregate,"unclassified native generic scalar call retains ordering");
}
}
int main() {
    try { sort_contracts(); repartition_and_join(); duckdb::DuckDB database(nullptr); duckdb::Connection connection(database);
        aggregate_qualification(connection); std::cout << "EliminateSorts structural and native qualification contracts passed\n"; return 0;
    } catch (const std::exception &error) { std::cerr << error.what() << '\n'; return 1; }
}
