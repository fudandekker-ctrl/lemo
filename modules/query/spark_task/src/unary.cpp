#include "lemo/catalyst/expressions/monotonically_increasing_id.hpp"
#include "lemo/native_planning/full_outer_join.hpp"
#include "lemo/native_planning/merge_row_id.hpp"
#include <duckdb/planner/expression/bound_window_expression.hpp>
#include <duckdb/planner/operator/logical_window.hpp>
#include "lemo/spark_task/completed_subquery.hpp"
#include "lemo/spark_task/unary.hpp"
#include <algorithm>
#include "lemo/native_planning/catalyst_expression.hpp"
#include <duckdb/planner/operator/logical_projection.hpp>
#include <duckdb/planner/operator/logical_filter.hpp>
#include <duckdb/planner/operator/logical_order.hpp>
#include <duckdb/planner/operator/logical_limit.hpp>
#include <duckdb/planner/operator/logical_top_n.hpp>
#include "lemo/spark_task/native_rdd.hpp"
#include <duckdb/planner/expression/bound_columnref_expression.hpp>
#include <duckdb/planner/expression/bound_reference_expression.hpp>
#include <duckdb/planner/expression_iterator.hpp>
namespace lemo {

namespace {
namespace d=duckdb;namespace c=catalyst;
void require(bool condition,const char *message){if(!condition)throw std::invalid_argument(message);}
// Use DuckDB's own per-operator rule on a newly built wrapper. Its child must
// already be resolved and is never mutated by ordinary Project/Filter binding.
template<class Operator> class ResolvedUnary final : public Operator {
public:
    using Operator::Operator;
    void resolve_current_types() { this->types.clear(); this->ResolveTypes(); }
};
void check_input(const execution::SparkPlan &child,d::LogicalOperator &input, bool types_resolved = false){
    if (!types_resolved) input.ResolveOperatorTypes();
    const auto attributes=child.output();
    require(input.types.size()==attributes.size(),"Native unary input width differs from its planned child");
    for(size_t i=0;i<attributes.size();++i)require(input.types[i].EqualsIncludingCollation(attributes[i]->data_type()),"Native unary input type differs from its planned child");
}
d::unique_ptr<d::Expression> rebase(d::unique_ptr<d::Expression> expression,const d::vector<d::ColumnBinding> &bindings){
    d::ExpressionIterator::VisitExpressionMutable<d::BoundReferenceExpression>(expression,[&](auto &reference,auto &node){
        require(reference.Index()<bindings.size(),"Native unary expression slot outside its input layout");
        node=d::make_uniq<d::BoundColumnRefExpression>(reference.GetReturnType(),bindings[reference.Index()]);
    });return expression;
}
}
duckdb::unique_ptr<duckdb::LogicalOperator> compile_native_collect_limit(const NativeCollectLimitBinding &binding,
        duckdb::unique_ptr<duckdb::LogicalOperator> input) {
    require(bool(input),"native Collect phase requires actual computed input");
    check_input(*binding.actual()->child(),*input);
    auto count=binding.count()?d::BoundLimitNode::ConstantValue(*binding.count()):d::BoundLimitNode();
    auto skip=binding.skip()?d::BoundLimitNode::ConstantValue(binding.skip()):d::BoundLimitNode();
    auto result=d::make_uniq<d::LogicalLimit>(std::move(count),std::move(skip));
    result->children.push_back(std::move(input));result->ResolveOperatorTypes();return result;
}
duckdb::unique_ptr<duckdb::LogicalOperator> compile_native_take_ordered(d::Connection &connection,
        const NativeTakeOrderedBinding &binding,d::unique_ptr<d::LogicalOperator> input,d::TableIndex index) {
    require(bool(input),"native TakeOrdered phase requires actual computed input");
    const auto &actual=*binding.actual();check_input(*actual.child(),*input);binding.revalidate(connection,actual);
    CatalystExpressionCompiler compiler(connection,c::AttributeSeq(actual.child()->output()));
    const auto bindings=input->GetColumnBindings();d::vector<d::BoundOrderByNode> orders;
    for(const auto &key:binding.orders()) {
        auto order=compiler.compile_order(*key);order.expression=rebase(std::move(order.expression),bindings);
        orders.push_back(std::move(order));
    }
    // Empty Spark Ordering considers every row tied. Its takeOrdered has no
    // value-based order constraint, so the native bounded slice is sufficient.
    d::unique_ptr<d::LogicalOperator> result;
    if (orders.empty()) {
        auto count=d::BoundLimitNode::ConstantValue(*binding.count());
        auto skip=binding.skip()?d::BoundLimitNode::ConstantValue(binding.skip()):d::BoundLimitNode();
        result=d::make_uniq<d::LogicalLimit>(std::move(count),std::move(skip));
    } else result=d::make_uniq<d::LogicalTopN>(std::move(orders),*binding.count(),binding.skip());
    result->children.push_back(std::move(input));result->ResolveOperatorTypes();
    if(binding.scope()==NativeTakeOrderedScope::Final) {
        d::vector<d::unique_ptr<d::Expression>> expressions;const auto output=result->GetColumnBindings();
        for(const auto &project:actual.project_list())expressions.push_back(rebase(compiler.compile(completed_native_subqueries(project)),output));
        auto projection=d::make_uniq<d::LogicalProjection>(index,std::move(expressions));
        projection->children.push_back(std::move(result));projection->ResolveOperatorTypes();return projection;
    }
    return result;
}
NativeLimitBounds native_limit_bounds(const execution::BaseLimitExec &limit) {
    const auto global=dynamic_cast<const execution::GlobalLimitExec *>(&limit);
    if(!global && !dynamic_cast<const execution::LocalLimitExec *>(&limit))
        throw std::invalid_argument("Unsupported BaseLimit subtype in native Task");
    NativeLimitBounds bounds;
    bounds.skip=global?uint64_t(std::max<int64_t>(0,global->offset())):0;
    if(!global || limit.limit()>=0)
        bounds.count=uint64_t(std::max<int64_t>(int64_t(limit.limit())-int64_t(bounds.skip),0));
    return bounds;
}
duckdb::unique_ptr<duckdb::LogicalOperator> compile_native_limit(const execution::BaseLimitExec &limit,
    duckdb::unique_ptr<duckdb::LogicalOperator> input) {
    namespace d = duckdb;
    if (!input) throw std::invalid_argument("Native Limit requires its planned input subtree");
    check_input(*limit.child(), *input);
    const auto *global = dynamic_cast<const execution::GlobalLimitExec *>(&limit);
    if (!global && !dynamic_cast<const execution::LocalLimitExec *>(&limit))
        throw std::invalid_argument("Unsupported BaseLimit subtype in native Task");
    if (global && !global->child()->output_partitioning()->satisfies(*global->required_child_distribution()[0]))
        throw std::invalid_argument("Native GlobalLimit requires the planned single-partition input");
    const auto bounds=native_limit_bounds(limit);
    auto count=bounds.count?d::BoundLimitNode::ConstantValue(*bounds.count):d::BoundLimitNode();
    auto skip=bounds.skip?d::BoundLimitNode::ConstantValue(bounds.skip):d::BoundLimitNode();
    auto result = d::make_uniq<d::LogicalLimit>(std::move(count), std::move(skip));
    result->children.push_back(std::move(input));
    result->ResolveOperatorTypes();
    return result;
}
namespace {
bool merge_target_id_alias(const c::NamedExpressionPtr &expression) {
    auto access = c::CurrentAccess::get();
    const auto alias = access.cast<const c::Alias>(expression);
    return alias && access.cast<const c::MonotonicallyIncreasingID>(alias->child());
}
}

bool projects_merge_target_id(const execution::ProjectExec &project) {
    for (const auto expression : project.project_list())
        if (merge_target_id_alias(expression)) return true;
    return false;
}

bool is_merge_target_id_project(const execution::SparkPlan::Ptr &plan) {
    const auto project = c::CurrentAccess::get().cast<const execution::ProjectExec>(plan);
    return project && projects_merge_target_id(*project);
}

d::unique_ptr<d::LogicalOperator> compile_native_merge_target_id(d::Connection &connection,
        const execution::ProjectExec &project, d::unique_ptr<d::LogicalOperator> input,
        d::TableIndex window_index, d::TableIndex projection_index) {
    require(input && window_index != projection_index, "Invalid MERGE target ID input");
    check_input(*project.child(), *input);
    const auto bindings = input->GetColumnBindings();
    auto window = d::make_uniq<d::LogicalWindow>(window_index);
    window->expressions.push_back(native_full_join_row_number(connection));
    window->children.push_back(std::move(input));

    auto id = bind_merge_target_row_id(connection, d::ColumnBinding(window_index, d::ProjectionIndex(0)));

    CatalystExpressionCompiler compiler(connection, c::AttributeSeq(project.child()->output()));
    d::vector<d::unique_ptr<d::Expression>> expressions;
    for (const auto expression : project.project_list()) {
        if (merge_target_id_alias(expression)) expressions.push_back(id->Copy());
        else expressions.push_back(rebase(compiler.compile(completed_native_subqueries(expression)), bindings));
    }
    auto result = d::make_uniq<d::LogicalProjection>(projection_index, std::move(expressions));
    result->children.push_back(std::move(window));
    result->ResolveOperatorTypes();
    return result;
}
duckdb::unique_ptr<duckdb::LogicalOperator> compile_native_project(d::Connection &connection,const execution::ProjectExec &project,
    d::unique_ptr<d::LogicalOperator> input,d::TableIndex index, bool input_types_resolved){
    require(bool(input),"Native Project requires its planned child subtree");check_input(*project.child(),*input,input_types_resolved);
    CatalystExpressionCompiler compiler(connection,c::AttributeSeq(project.child()->output()));
    const auto bindings=input->GetColumnBindings();d::vector<d::unique_ptr<d::Expression>> expressions;
    for(const auto &expression:project.project_list())expressions.push_back(rebase(compiler.compile(completed_native_subqueries(expression)),bindings));
    auto result=d::make_uniq<ResolvedUnary<d::LogicalProjection>>(index,std::move(expressions));result->children.push_back(std::move(input));
    if (input_types_resolved) result->resolve_current_types(); else result->ResolveOperatorTypes();
    return result;
}
duckdb::unique_ptr<duckdb::LogicalOperator> compile_native_filter(d::Connection &connection,const execution::FilterExec &filter,
    d::unique_ptr<d::LogicalOperator> input, bool input_types_resolved){
    require(bool(input),"Native Filter requires its planned child subtree");check_input(*filter.child(),*input,input_types_resolved);
    require(filter.condition()->resolved() && filter.condition()->data_type()==d::LogicalType::BOOLEAN,"Native Filter requires a resolved BOOLEAN predicate");
    CatalystExpressionCompiler compiler(connection,c::AttributeSeq(filter.child()->output()), true);
    auto condition=rebase(compiler.compile(completed_native_subqueries(filter.condition())),input->GetColumnBindings());
    auto result=d::make_uniq<ResolvedUnary<d::LogicalFilter>>(std::move(condition));result->children.push_back(std::move(input));
    if (input_types_resolved) result->resolve_current_types(); else result->ResolveOperatorTypes();
    return result;
}
duckdb::unique_ptr<duckdb::LogicalOperator> compile_native_sort(d::Connection &connection,const execution::SortExec &sort,
    d::unique_ptr<d::LogicalOperator> input){
    require(bool(input),"Native Sort requires its planned child subtree");check_input(*sort.child(),*input);
    require(sort.test_spill_frequency()<=0,"Native Sort cannot apply Spark's forced-spill test hook");
    require(sort.child()->output_partitioning()->satisfies(*sort.required_child_distribution()[0]),
        "Native Sort requires its planned child distribution to be satisfied before Task compilation");
    CatalystExpressionCompiler compiler(connection,c::AttributeSeq(sort.child()->output()));
    const auto bindings=input->GetColumnBindings();d::vector<d::BoundOrderByNode> order;
    for(const auto &key:sort.sort_order()){
        // EnsureRequirements creates ordinary Spark SortOrder descriptions.
        // Qualify an unbound key here; an existing binding still goes through
        // compile_order's current-context validation without being overwritten.
        const auto qualified=key->native_binding()?key:compiler.bind_order(key);
        auto bound=compiler.compile_order(*qualified);bound.expression=rebase(std::move(bound.expression),bindings);order.push_back(std::move(bound));
    }
    auto result=d::make_uniq<d::LogicalOrder>(std::move(order));result->children.push_back(std::move(input));result->ResolveOperatorTypes();return result;
}
} // namespace lemo
