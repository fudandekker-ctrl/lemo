#include "gtest_runner.hpp"
#include "planner_conf_fixture.hpp"
#include "lemo/catalyst/plans/logical/unpivot.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/catalyst/analysis/unresolved_attribute.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/execution/planning_heap.hpp"
#include <iostream>
namespace {
using namespace lemo::catalyst;
namespace d = duckdb;
template<class T,class... Args>auto node(Args&&...args){auto access=CurrentAccess::get();return NodeFactory<T>::make(access,std::forward<Args>(args)...);}
template<class T,class U>auto as(PlanningBorrow<U> value){auto access=CurrentAccess::get();return access.cast<const T>(value);}
void check(bool b, const char *s) { if (!b) throw std::runtime_error(s); }
template<class F> void rejects(F f) { try { f(); } catch (const std::exception &) { return; } throw std::runtime_error("expected Unpivot contract rejection"); }
using N = Unpivot::NamedList;
using V = Unpivot::Values;
void run() {
    auto id = node<AttributeReference>("id", d::LogicalType::INTEGER, false);
    auto a = node<AttributeReference>("a", d::LogicalType::INTEGER);
    auto b = node<AttributeReference>("b", d::LogicalType::INTEGER, false);
    auto s = node<AttributeReference>("s", d::LogicalType::VARCHAR);
    auto relation = node<LocalRelation>(LogicalPlan::Attributes{id, a, b, s});
    const auto make = [&](std::optional<N> ids, std::optional<V> values, std::optional<Unpivot::Aliases> aliases = {}) {
        return node<Unpivot>(std::move(ids), std::move(values), std::move(aliases), "variable", std::vector<std::string>{"value"}, relation);
    };
    rejects([&] { make({}, {}); });
    auto absent_ids = make({}, V{{a}, {b}}, Unpivot::Aliases{std::string("first"), {}});
    check(!absent_ids->resolved() && absent_ids->output().empty() && absent_ids->metadata_output().empty(), "unresolved node has empty output/metadata even with resolved value expressions");
    check(dynamic_cast<const UnresolvedNode *>(&*absent_ids) && dynamic_cast<const UnaryNode *>(&*absent_ids), "unresolved trait preserves unary plan family");
    check(!absent_ids->can_be_coercioned() && !absent_ids->values_type_coercioned(), "missing ids defer coercion until id detection");
    auto empty_ids = make(N{}, V{{a}, {b}});
    check(empty_ids->can_be_coercioned() && empty_ids->values_type_coercioned() && !empty_ids->resolved(), "defined empty ids differ from missing ids");
    check(!make(N{id}, {})->can_be_coercioned() && !make(N{id}, V{})->can_be_coercioned(), "missing and empty value collection defer coercion");
    auto unresolved = node<UnresolvedAttribute>(std::vector<std::string>{"missing"});
    check(!make(N{unresolved}, V{{a}, {b}})->can_be_coercioned(), "unresolved ids defer coercion");
    check(!make(N{id}, V{{unresolved}, {b}})->values_type_coercioned(), "unresolved values short circuit before data type access");
    check(make(N{id}, V{{a}, {s}})->can_be_coercioned() && !make(N{id}, V{{a}, {s}})->values_type_coercioned(), "coercion readiness does not claim types are already equal");
    auto multi = make(N{id}, V{{a, s}, {b, s}}, Unpivot::Aliases{std::string("first"), {}});
    check(multi->values_type_coercioned(), "multi-value groups compare types at corresponding positions");
    check(!make(N{id}, V{{a, s}, {s, b}})->values_type_coercioned(), "matching types at different positions do not pass");
    auto ready_over_unresolved = node<Unpivot>(N{id}, V{{a}, {b}}, std::nullopt, "var", std::vector<std::string>{"val"}, absent_ids);
    check(ready_over_unresolved->can_be_coercioned(), "source readiness only checks expression fields, not child resolved");
    check(make(N{}, V{{}, {a}})->values_type_coercioned(), "source empty-first-group vacuous predicate retained until shape analysis");
    rejects([&] { make(N{}, V{{a, s}, {b}})->values_type_coercioned(); });
    check(make(N{}, V{{a}, {b, s}})->values_type_coercioned(), "source first-group width predicate leaves extra-column validation to analysis");
    const auto &expressions = multi->expressions();
    check(expressions.size() == 5 && expressions[0] == id && expressions[1] == a && expressions[2] == s && expressions[3] == b && expressions[4] == s, "expression Product order is ids then nested values");
    auto renamed = as<Unpivot>(multi->map_expressions([&](const Expression::Ptr &e) { return e == a ? a->with_name("renamed") : e; }));
    check(renamed->values()->at(0)[0]->name() == "renamed" && renamed->values()->at(1).size() == 2 && renamed->ids()->at(0) == id && renamed->aliases() == multi->aliases(), "expression rewrite retains nested layout, ids, optional aliases");
    rejects([&] { multi->map_expressions([](const Expression::Ptr &) { return node<Literal>(d::Value(1)); }); });
    auto clone = as<Unpivot>(multi->clone());
    check(clone && clone != multi && clone->fast_equals(*multi) && clone->hash_code() == multi->hash_code(), "clone retains all node parameters");
    auto changed_child = as<Unpivot>(multi->with_new_children({empty_ids}));
    check(changed_child->child() == empty_ids && changed_child->aliases() == multi->aliases() && changed_child->value_column_names() == multi->value_column_names(), "child replacement preserves constructor fields");
    auto child_project = node<Project>(Project::ProjectList{id, a}, relation);
    child_project->set_tag_value(Project::hidden_output_tag, LogicalPlan::Attributes{s});
    auto metadata_boundary = node<Unpivot>(N{id}, V{{a}}, std::nullopt, "var", std::vector<std::string>{"val"}, child_project);
    check(!child_project->metadata_output().empty() && metadata_boundary->metadata_output().empty() && metadata_boundary->output().empty(), "unresolved output and explicit metadataOutput do not expose child columns");
    check(multi->tree_pattern_bits().contains_pattern(TreePattern::UNPIVOT), "intrinsic unpivot pattern");
    check(!make(N{}, V{{a, b}})->fast_equals(*make(N{}, V{{a}, {b}})), "nested row boundaries participate in structural identity");
    check(!make({}, V{{a}})->fast_equals(*make(N{}, V{{a}})), "None and Some(empty) are structurally distinct");
    check(!make(N{}, V{{a}}, Unpivot::Aliases{})->fast_equals(*make(N{}, V{{a}})), "absent and empty alias options differ");
    auto nocase = node<AttributeReference>("n", d::LogicalType::VARCHAR_COLLATION("nocase"));
    check(!make(N{}, V{{s}, {nocase}})->values_type_coercioned(), "collation remains native type identity");
    const auto type = d::LogicalType::TUPLE(d::vector<d::LogicalType>{d::LogicalType::INTEGER});
    auto annotation = TypeAnnotations::struct_type(type, {{"Field", d::LogicalType::INTEGER, true, {}, {}}});
    auto other_annotation = TypeAnnotations::struct_type(type, {{"field", d::LogicalType::INTEGER, false, MetadataBuilder().put("x", true).build(), {}}});
    auto left = node<AttributeReference>("left", type, false, Metadata{}, ExprId::new_expr_id(), std::vector<std::string>{}, annotation);
    auto right = node<AttributeReference>("right", type, true, Metadata{}, ExprId::new_expr_id(), std::vector<std::string>{}, other_annotation);
    check(make(N{}, V{{left}, {right}})->values_type_coercioned(), "native identifier equality ignores case while sameType ignores NULL/metadata");
    check(!same_type_ignoring_nullability_and_metadata(type, annotation, type, other_annotation), "schema integrity keeps its distinct exact-name comparison");
    const auto list_type = d::LogicalType::LIST(type);
    auto list_left = node<AttributeReference>("ll", list_type, false, Metadata{}, ExprId::new_expr_id(), std::vector<std::string>{}, TypeAnnotations::collection(list_type, false, annotation));
    auto list_right = node<AttributeReference>("lr", list_type, true, Metadata{}, ExprId::new_expr_id(), std::vector<std::string>{}, TypeAnnotations::collection(list_type, true, other_annotation));
    check(make(N{}, V{{list_left}, {list_right}})->values_type_coercioned(), "native field-name comparison propagates recursively through collection types");

}
}

TEST(CatalystUnpivot, UnpivotDescriptionAndTraversal) {
    lemo::test::initialize_planner_conf();
    lemo::execution::PlanningHeapHost host;
    host.invoke([](PlanningOwnerAccess &){run();});
    host.close();
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
