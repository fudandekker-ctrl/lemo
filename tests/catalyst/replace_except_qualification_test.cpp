#include "cspark/catalyst/optimizer/combine_filters.hpp"
#include "cspark/catalyst/expressions/coalesce.hpp"
#include "cspark/catalyst/plans/logical/local_relation.hpp"
#include "cspark/native_planning/catalyst_expression.hpp"
#include "cspark/native_planning/catalyst_local_relation.hpp"
#include <duckdb/main/client_context.hpp>
#include <duckdb/parser/statement/logical_plan_statement.hpp>
#include <duckdb/planner/planner.hpp>
#include <duckdb/planner/operator/logical_filter.hpp>
#include <duckdb/planner/operator/logical_distinct.hpp>
#include <duckdb/planner/expression/bound_reference_expression.hpp>
#include <duckdb/planner/expression/bound_columnref_expression.hpp>
#include <duckdb/planner/expression_iterator.hpp>
#include "cspark/execution/planning_heap.hpp"
#include <iostream>
namespace {
using namespace cspark::catalyst;
template<class T,class... Args> auto make(Args&&... args) {auto access=CurrentAccess::get();return NodeFactory<T>::make(access,std::forward<Args>(args)...);}
template<class T,class U> auto cast_node(const U &value) {auto access=CurrentAccess::get();return access.template cast<T>(value);}
namespace d = duckdb;
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
std::vector<std::string> rows(d::QueryResult &result) {
    result.Complete(); if (result.HasError()) result.ThrowError();
    std::vector<std::string> values;
    for (d::idx_t i = 0; i < result.RowCount(); ++i) {
        std::string row;
        for (size_t j = 0; j < result.GetTypes().size(); ++j) row += result.Collection().GetValue(j,i).ToString() + "|";
        values.push_back(row);
    }
    std::sort(values.begin(),values.end()); return values;
}
// Fixed source ReplaceExceptWithFilter.scala:53/111-116 reads only the
// outer Filter after CombineFilters converges. This candidate is an evidence
// fixture; the production rule/default batch is not installed by this test.
void counterexample() {
    d::DuckDB db(nullptr);auto lease=cspark::NativePlanningConnection::create(std::make_unique<d::Connection>(db));auto connection=lease.get();
    const std::string source = "SELECT * FROM (VALUES (0::INTEGER,'1'::VARCHAR),(1,'2')) t(i,s)";
    auto fixture = connection->Query(source); if (fixture->HasError()) fixture->ThrowError();
    auto chunk = fixture->Fetch(); check(chunk && chunk->size() == 2,"native evidence input");
    auto data = std::make_shared<cspark::NativeLocalRelationData>(lease,fixture->GetTypes(),
        std::vector<std::reference_wrapper<d::DataChunk>>{*chunk});
    auto i = make<AttributeReference>("i",d::LogicalType::INTEGER);
    auto s = make<AttributeReference>("s",d::LogicalType::VARCHAR);
    auto left = make<LocalRelation>(LogicalPlan::Attributes{i,s},cspark::catalyst_local_relation_data(data));
    auto right = cast_node<const LocalRelation>(left->new_instance());
    check(left->same_result(*right) && left->max_rows() == 2,"same native relation identity under fresh attribute IDs");
    auto ri = right->output()[0], rs = right->output()[1];
    cspark::CatalystExpressionCompiler compiler(*connection,AttributeSeq(right->output()));
    auto zero = make<Literal>(d::Value::INTEGER(0));
    auto inner_condition = compiler.bind_comparison(make<GreaterThan>(ri,zero));
    auto cast = compiler.bind_cast(make<Cast>(rs,d::LogicalType::INTEGER));
    auto outer_condition = compiler.bind_comparison(make<GreaterThan>(cast,zero));
    check(inner_condition->deterministic() && !inner_condition->throwable() &&
        outer_condition->deterministic() && outer_condition->throwable(),"actual native facts require outer cast filter to remain separate");
    LogicalPlan::Ptr right_filters = make<Filter>(outer_condition,make<Filter>(inner_condition,right));
    auto original = make<Except>(left,right_filters,false);
    const auto left_output = left->output();
    auto left_source = make<Project>(Project::ProjectList(left_output.begin(),left_output.end()),left);
    const auto right_output = right->output();
    auto right_source = make<Project>(Project::ProjectList(right_output.begin(),right_output.end()),right);
    check(original->resolved() && left_source->same_result(*right_source),"type-aligned non-ALL EXCEPT satisfies source projected-origin eligibility");
    auto combined = make<CombineFilters>()->apply(right_filters);
    while (!combined->fast_equals(*right_filters)) { right_filters = combined; combined = make<CombineFilters>()->apply(right_filters); }
    auto top = cast_node<const Filter>(combined);
    check(top && cast_node<const Filter>(top->child()),"fixed CombineFilters reaches two-level fixed point");
    // Preserve the original source's name-based transformCondition mapping.
    auto remapped = top->condition()->transform([&](const Expression::Ptr &e)->std::optional<Expression::Ptr> {
        const auto *a = dynamic_cast<const AttributeReference *>(e.operator->());
        if (!a) return {};
        for (const auto &output : left->output()) if (output->name() == a->name()) return output;
        throw std::logic_error("source eligibility fixture missing left output name");
    });
    auto predicate = make<Not>(make<Coalesce>(Expression::Children{remapped,Literal::false_literal()}));
    cspark::CatalystExpressionCompiler output_compiler(*connection,AttributeSeq(left->output()));
    auto native = output_compiler.compile(predicate);
    d::unique_ptr<d::LogicalOperator> input;
    auto statements = connection->ExtractStatements(source);
    connection->context->RunFunctionInTransaction([&] {
        d::Planner planner(*connection->context); planner.CreatePlan(std::move(statements[0])); input = std::move(planner.plan);
    });
    input->ResolveOperatorTypes(); auto bindings = input->GetColumnBindings();
    d::ExpressionIterator::VisitExpressionMutable<d::BoundReferenceExpression>(native,[&](auto &ref,auto &node) {
        node = d::make_uniq<d::BoundColumnRefExpression>(ref.GetReturnType(),bindings.at(ref.Index()));
    });
    auto filter = d::make_uniq<d::LogicalFilter>(std::move(native)); filter->children.push_back(std::move(input));
    d::vector<d::unique_ptr<d::Expression>> targets;
    for (size_t index = 0; index < bindings.size(); ++index)
        targets.push_back(d::make_uniq<d::BoundColumnRefExpression>(fixture->GetTypes()[index],bindings[index]));
    auto distinct = d::make_uniq<d::LogicalDistinct>(std::move(targets),d::DistinctType::DISTINCT); distinct->children.push_back(std::move(filter));
    distinct->ResolveOperatorTypes();
    auto actual = connection->Query(d::make_uniq<d::LogicalPlanStatement>(std::move(distinct)));
    auto oracle = connection->Query("WITH t AS ("+source+") SELECT * FROM t EXCEPT SELECT * FROM t WHERE i>0 AND CAST(s AS INTEGER)>0");
    const auto before = rows(*oracle), after = rows(*actual);
    check(before == std::vector<std::string>{"0|1|"},"independent EXCEPT oracle retains i=0 row excluded by right inner predicate");
    check(after.empty() && after != before,"fixed-source candidate drops the inner predicate and loses valid result row");
    std::cout << "native counterexample: EXCEPT={0|1|}; source candidate={}\n";
}
}
int main() { try {cspark::execution::PlanningHeapHost heap;heap.invoke([](PlanningOwnerAccess &){counterexample();}); return 0; } catch (const std::exception &e) { std::cerr<<e.what()<<'\n'; return 1; } }
