#include "../../../../tests/planning_fixture.hpp"
#include "../../../query/execution/tests/managed_physical_fixture.hpp"
#include "../../../query/catalyst/tests/planner_conf_fixture.hpp"
#include "lemo/catalyst/planning/operation_patterns.hpp"
#include "lemo/catalyst/expressions/coalesce.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include "lemo/catalyst/plans/logical/hint_nodes.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include <duckdb/execution/expression_executor.hpp>
#include <duckdb/main/client_context.hpp>
#include <iostream>
namespace {
namespace c = lemo::catalyst; namespace d = duckdb;
using lemo::test::planning_node;
using Expr = c::Expression::Ptr; using Plan = c::LogicalPlan::Ptr; using Names = c::CollapseProject::NamedList;
void check(bool b, const char *message) { if (!b) throw std::runtime_error(message); }
class Volatile final : public c::UnaryExpression {
    struct GCArgs { PreparedOrigin origin; PreparedChildren children; };
    friend struct c::NodeFactory<Volatile>;
    static GCArgs prepare(c::PlanningOwnerAccess &access,Expr child){return {capture_origin(),prepare_children(access,{child})};}
public:
    Volatile(c::PlanningOwnerAccess &access,GCArgs &&args)noexcept:UnaryExpression(access,std::move(args.origin),std::move(args.children)){}
    bool deterministic() const override { return false; }
    d::LogicalType data_type() const override { return d::LogicalType::BOOLEAN; }
    std::string node_name() const override { return "OperationVolatileFixture"; }
    std::string arg_string(int32_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    bool same_parameters(const c::Expression &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
    Expr copy_with_children(Children children) const override { return planning_node<Volatile>(children.at(0)); }
};
Expr both(Expr a, Expr b) { return planning_node<c::And>(a, b); }
auto filter(Expr condition, Plan child) { return planning_node<c::Filter>(condition, child); }
auto project(Names fields, Plan child) { return planning_node<c::Project>(std::move(fields), child); }
void run() {
    auto a = planning_node<c::AttributeReference>("a", d::LogicalType::BOOLEAN);
    auto b = planning_node<c::AttributeReference>("b", d::LogicalType::BOOLEAN);
    auto z = planning_node<c::AttributeReference>("z", d::LogicalType::BOOLEAN);
    auto relation = planning_node<c::LocalRelation>(c::LogicalPlan::Attributes{a, b, z});
    auto r = planning_node<c::Alias>(planning_node<Volatile>(a), "r"); auto r_attr = r->to_attribute();
    auto unrelated = planning_node<c::Alias>(planning_node<Volatile>(b), "different");
    auto physical=planning_node<c::PhysicalOperation>(); auto scan=planning_node<c::ScanOperation>();
    auto leaf = physical->unapply(relation);
    check(leaf && leaf->child == relation && leaf->projects.size() == 3 && leaf->filters.empty(), "extractor always succeeds on leaf and falls back to output");
    auto empty_project = project({}, relation);
    check(physical->unapply(empty_project)->projects.empty() && scan->unapply(relation)->filters_to_push_down.empty() &&
        scan->unapply(relation)->filters_stay_up.empty(), "Some empty fields differs from fallback output; empty filter partition is valid");
    auto source_case1 = physical->unapply(project({b, r}, filter(a, relation)));
    check(source_case1->child == relation && source_case1->projects[0] == b && source_case1->filters.size() == 1,
        "source nondeterministic Project can collect a deterministic Filter below it");
    auto source_case2 = physical->unapply(project({a, b}, filter(planning_node<Volatile>(a), relation)));
    check(source_case2->child == relation && source_case2->projects.size() == 2 && source_case2->filters.size() == 1,
        "source deterministic Project can collect one nondeterministic child Filter");
    auto volatile_project = project({a, r}, relation);
    auto referenced_plan = project({a, r_attr}, volatile_project);
    auto referenced = physical->unapply(referenced_plan);
    check(referenced->child == referenced_plan && referenced->projects.size() == 2 && referenced->filters.empty(),
        "referenced nondeterministic producer becomes the exact whole Project barrier");
    auto independent = physical->unapply(project({a, unrelated}, volatile_project));
    check(independent->child == relation && independent->projects[1] == unrelated,
        "independent nondeterministic expression may bypass unused lower producer");
    auto filter_over_volatile = filter(a, volatile_project);
    auto source_case5 = physical->unapply(filter_over_volatile);
    auto source_case5_scan = scan->unapply(filter_over_volatile);
    check(source_case5->child == filter_over_volatile && source_case5->filters.empty() &&
        source_case5_scan->child == filter_over_volatile && source_case5_scan->filters_to_push_down.empty(),
        "all collected fields must be deterministic even when Filter does not reference volatile field; Scan does not relax first gate");
    auto deterministic_project = project({a, b}, relation);
    auto source_case6 = physical->unapply(filter(planning_node<Volatile>(a), deterministic_project));
    check(source_case6->child == relation && source_case6->projects.size() == 2 && source_case6->filters.size() == 1,
        "nondeterministic Filter over deterministic Project is collectible");
    auto nondet = planning_node<Volatile>(a);
    auto nondet_bottom = filter(nondet, relation); auto deterministic_above = filter(b, nondet_bottom);
    auto source_case7 = physical->unapply(deterministic_above);
    check(source_case7->child == deterministic_above && source_case7->filters.empty(), "nondeterministic child Filter makes whole current Filter a Physical barrier");
    auto scan_pair = scan->unapply(deterministic_above);
    check(scan_pair->child == relation && scan_pair->filters_to_push_down == c::Expression::Children{nondet} &&
        scan_pair->filters_stay_up == c::Expression::Children{b}, "Scan pushes only bottom nondeterministic Filter and retains entire upper Filter");
    auto volatile_and = both(nondet, a); auto upper_and = both(b, z);
    auto nondet_chain = filter(upper_and, filter(volatile_and, relation));
    auto nondet_scan = scan->unapply(nondet_chain);
    check(nondet_scan->filters_to_push_down == c::Expression::Children({nondet, a}) &&
        nondet_scan->filters_stay_up == c::Expression::Children{upper_and}, "split only pushed bottom condition; do not split stay-up AND");
    auto det_bottom = both(a, b); auto mid = planning_node<Volatile>(b); auto top = both(b, z);
    auto mixed = filter(top, filter(mid, filter(det_bottom, relation)));
    auto mixed_scan = scan->unapply(mixed);
    check(mixed_scan->child == relation && mixed_scan->filters_to_push_down == c::Expression::Children({a, b}) &&
        mixed_scan->filters_stay_up == c::Expression::Children({mid, top}), "maximal deterministic prefix pushes; subsequent deterministic Filter still stays above volatile boundary");
    auto mixed_physical = physical->unapply(mixed);
    check(mixed_physical->child == mixed->child() && mixed_physical->filters == c::Expression::Children({b, z}),
        "after an inner barrier Physical may collect a new valid prefix above its exact current child");
    auto second_nondet = planning_node<Volatile>(z);
    auto volatile_scan = scan->unapply(filter(second_nondet, nondet_bottom));
    check(volatile_scan->filters_stay_up == c::Expression::Children{second_nondet} && volatile_scan->filters_to_push_down == c::Expression::Children{nondet},
        "multiple volatile Filters keep original relative order");
    auto deterministic_chain = filter(both(b, z), filter(both(a, b), relation));
    auto det_physical = physical->unapply(deterministic_chain); auto det_scan = scan->unapply(deterministic_chain);
    check(det_physical->filters == c::Expression::Children({a, b, b, z}) && det_scan->filters_to_push_down == det_physical->filters && det_scan->filters_stay_up.empty(),
        "deterministic filters flatten bottom-up without deduplication");
    auto x = planning_node<c::Alias>(a, "x"); auto xa = x->to_attribute();
    auto lower = project({x, b}, relation);
    auto y = planning_node<c::Alias>(xa, "y"); auto ya = y->to_attribute();
    auto middle = project({y}, filter(xa, lower)); auto upper = project({ya}, filter(ya, middle));
    auto aliases = physical->unapply(upper);
    check(aliases->child == relation && aliases->projects.size() == 1 && aliases->projects[0]->name() == "y" &&
        aliases->projects[0]->expr_id() == y->expr_id() && aliases->filters.size() == 2 &&
        aliases->filters[0]->semantic_equals(*a) && aliases->filters[1]->semantic_equals(*a),
        "replace filters through each current alias map, rebuild project aliases, and preserve output identity");
    auto hinted = planning_node<c::ResolvedHint>(upper);
    check(physical->unapply(hinted)->child == relation && scan->unapply(hinted)->child == relation, "ResolvedHint is transparent");
    auto expensive = planning_node<c::Alias>(planning_node<c::Coalesce>(c::Expression::Children{a, c::Literal::false_literal()}), "expensive");
    auto expensive_ref = expensive->to_attribute(); auto expensive_lower = project({expensive}, relation);
    auto repeated_filter = filter(both(expensive_ref, expensive_ref), expensive_lower);
    check(physical->unapply(repeated_filter)->child == repeated_filter, "full filter condition cost check preserves repeated expensive producer barrier");
    auto duplicated_project = project({expensive_ref, expensive_ref}, expensive_lower);
    check(physical->unapply(duplicated_project)->child == duplicated_project, "Project failure discards all collected state and returns entire current Project");
    c::CollapseProjectOptions inline_options; inline_options.always_inline = true;
    check(planning_node<c::PhysicalOperation>(inline_options)->unapply(repeated_filter)->child == relation, "captured alwaysInline feeds real CollapseProject policy");
    auto bounded = planning_node<c::LocalLimit>(planning_node<c::Literal>(d::Value::INTEGER(1)), lower);
    auto bounded_result = physical->unapply(filter(xa, bounded));
    check(bounded_result->child == bounded && bounded_result->filters[0] == xa, "no collection through unrelated logical operators");
    // Reconstruct deterministic extraction as native Filter -> Project and
    // compare with original Project -> Filter on a complete Boolean input set.
    d::DuckDB database(nullptr); d::Connection connection(database);
    auto original_project = project({x, b}, relation); auto original = filter(both(xa, b), original_project);
    auto extracted = physical->unapply(original);
    d::DataChunk input; input.Initialize(d::Allocator::DefaultAllocator(), {d::LogicalType::BOOLEAN, d::LogicalType::BOOLEAN, d::LogicalType::BOOLEAN}); input.SetChildCardinality(9);
    const std::vector<d::Value> values{d::Value::BOOLEAN(true), d::Value::BOOLEAN(false), d::Value(d::LogicalType::BOOLEAN)};
    for (d::idx_t i = 0; i < 9; ++i) { input.data[0].SetValue(i, values[i / 3]); input.data[1].SetValue(i, values[i % 3]); input.data[2].SetValue(i, d::Value::BOOLEAN(true)); }
    auto project_rows = [&](const Names &names, const c::LogicalPlan::Attributes &attrs, d::DataChunk &rows) {
        lemo::CatalystExpressionCompiler compiler(connection, c::AttributeSeq(attrs));
        d::vector<d::unique_ptr<d::Expression>> expressions; d::vector<d::LogicalType> types;
        for (const auto &name : names) { expressions.push_back(compiler.compile(name)); types.push_back(name->data_type()); }
        auto output = d::make_uniq<d::DataChunk>(); output->Initialize(d::Allocator::DefaultAllocator(), types);
        connection.context->RunFunctionInTransaction([&] { d::ExpressionExecutor executor(*connection.context, expressions); executor.Execute(rows, *output); });
        return output;
    };
    auto filter_rows = [&](Expr condition, const c::LogicalPlan::Attributes &attrs, d::DataChunk &rows) {
        lemo::CatalystExpressionCompiler compiler(connection, c::AttributeSeq(attrs)); auto native = compiler.compile(condition);
        auto output = d::make_uniq<d::DataChunk>(); output->Initialize(d::Allocator::DefaultAllocator(), rows.GetTypes());
        connection.context->RunFunctionInTransaction([&] { d::ExpressionExecutor executor(*connection.context, *native); d::SelectionVector selection(rows.size()); const auto count = executor.SelectExpression(rows, selection); output->Slice(rows, selection, count); });
        return output;
    };
    auto projected = project_rows(original_project->project_list().to_vector(), relation->output(), input);
    auto before = filter_rows(original->condition(), original_project->output(), *projected);
    Expr combined = extracted->filters[0]; for (size_t i = 1; i < extracted->filters.size(); ++i) combined = both(combined, extracted->filters[i]);
    auto selected = filter_rows(combined, relation->output(), input); auto after = project_rows(extracted->projects, relation->output(), *selected);
    check(before->size() == 1 && after->size() == before->size(), "native extraction retains Boolean/NULL selection cardinality");
    check(before->ColumnCount() == 2 && after->ColumnCount() == 2, "native extraction retains both projected fields");
    for (d::idx_t column = 0; column < 2; ++column) {
        const auto expected = d::Value::BOOLEAN(true);
        check(before->GetValue(column, 0).type() == d::LogicalType::BOOLEAN &&
            after->GetValue(column, 0).type() == d::LogicalType::BOOLEAN &&
            d::Value::NotDistinctFrom(before->GetValue(column, 0), expected) &&
            d::Value::NotDistinctFrom(after->GetValue(column, 0), expected),
            "both native pipelines yield the fixed selected TRUE/TRUE row");
    }
}
}
int main() { try { lemo::test::initialize_planner_conf(); lemo::test::physical::owner_run([]{run();}); std::cout << "OperationHelper/PhysicalOperation/ScanOperation source boundaries and native pipeline passed\n"; }
catch (const std::exception &e) { std::cerr << e.what() << '\n'; return 1; } }
