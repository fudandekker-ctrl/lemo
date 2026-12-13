#include "gtest_runner.hpp"
#include "planner_conf_fixture.hpp"
#include "lemo/catalyst/analysis/resolve_unpivot.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include "lemo/catalyst/analysis/unresolved_attribute.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/expressions/scalar_subquery.hpp"
#include "lemo/catalyst/rules/rule_executor.hpp"
#include <iostream>
#include <utility>
namespace {
template<class T,class... Args> auto make_node(Args &&...args) {
    auto access=lemo::execution::CurrentAccess::get();
    return lemo::catalyst::NodeFactory<T>::make(access,std::forward<Args>(args)...);
}

using namespace lemo::catalyst;
namespace d = duckdb;
using N = Unpivot::NamedList;
using V = Unpivot::Values;
void check(bool b, const char *s) { if (!b) throw std::runtime_error(s); }
class ResolutionProbe final : public LeafExpression {
    struct GCArgs{PreparedOrigin origin;LeafLike<Expression>::PreparedChildren children;};friend struct lemo::catalyst::NodeFactory<ResolutionProbe>;
    static GCArgs prepare(PlanningOwnerAccess &access){auto origin=capture_origin();return {std::move(origin),LeafLike<Expression>::prepare_children(access,{})};}
public:
    ResolutionProbe(PlanningOwnerAccess &access,GCArgs &&args)noexcept:LeafExpression(access,std::move(args.origin),std::move(args.children)){}
    bool resolved() const override { throw std::runtime_error("premature value resolution"); }
    bool nullable() const override { return true; }
    d::LogicalType data_type() const override { return d::LogicalType::INTEGER; }
    std::string node_name() const override { return "UnpivotResolutionProbe"; }
    std::string arg_string(int32_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    bool same_parameters(const Expression &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
    Ptr copy_with_children(Children) const override { return make_node<ResolutionProbe>(); }
};
class ResolutionFixture final : public RuleExecutor<LogicalPlan> {
    struct GCArgs{};friend struct lemo::catalyst::NodeFactory<ResolutionFixture>;static GCArgs prepare(PlanningOwnerAccess &){return {};}
public:
    ResolutionFixture(PlanningOwnerAccess &access,GCArgs &&)noexcept:RuleExecutor<LogicalPlan>(access){}
    std::string name() const override { return "ResolveUnpivotResolutionFixture"; }
protected:
    std::vector<Batch> batches() const override { return {{"ResolutionSubsetFixture", fixed_point(10, true), {make_node<ResolveUnpivot>()}}}; }
};
std::string label(const Expand &expand, size_t row, size_t ids) {
    return CurrentAccess::get().cast<const Literal>(expand.projections().at(row).at(ids))->value().GetValue<std::string>();
}
void run() {
    auto rule=make_node<ResolveUnpivot>();
    auto id = make_node<AttributeReference>("id", d::LogicalType::INTEGER, false);
    auto a = make_node<AttributeReference>("a", d::LogicalType::INTEGER, false);
    auto b = make_node<AttributeReference>("b", d::LogicalType::INTEGER, true);
    auto relation = make_node<LocalRelation>(LogicalPlan::Attributes{id, a, b});
    const auto make = [&](std::optional<N> ids, std::optional<V> values, std::optional<Unpivot::Aliases> aliases = {}) {
        return make_node<Unpivot>(std::move(ids), std::move(values), std::move(aliases), "variable", std::vector<std::string>{"value"}, relation);
    };
    auto ids_only = make(N{id->with_name("renamed")}, {});
    auto inferred_values = CurrentAccess::get().cast<const Unpivot>(rule->apply(ids_only));
    check(inferred_values && inferred_values->values()->size() == 2 && inferred_values->values()->at(0)[0] == a && inferred_values->values()->at(1)[0] == b, "infer value columns by full ExprId while preserving child output order");
    auto expanded = CurrentAccess::get().cast<const Expand>(rule->apply(inferred_values));
    check(expanded && expanded->child() == relation && expanded->projections().size() == 2, "second rule invocation lowers inferred inputs to Expand");
    check(expanded->output().size() == 3 && expanded->output()[0]->expr_id() == id->expr_id() && expanded->output()[0]->name() == "renamed", "id output retains named expression identity");
    check(expanded->output()[1]->data_type() == d::LogicalType::VARCHAR && !expanded->output()[1]->nullable() && expanded->output()[2]->nullable(), "variable type and OR of value outer NULL flags");
    check(expanded->output()[2]->expr_id() != a->expr_id() && expanded->output()[2]->expr_id() != b->expr_id() && expanded->output()[2]->metadata().empty(), "new value output has fresh identity and empty root metadata");
    check(label(*expanded, 0, 1) == "a" && label(*expanded, 1, 1) == "b" && expanded->projections()[1][2] == b, "value name labels and exact expression routing");
    auto fixed_point=make_node<ResolutionFixture>();
    check(dynamic_cast<const Expand *>(&*fixed_point->execute(make(N{id}, {}))), "shared RuleExecutor reaches a fixed point after inference and lowering");
    check(rule->apply(expanded) == expanded, "no Unpivot pattern is a fixed point");
    auto inferred_ids = CurrentAccess::get().cast<const Unpivot>(rule->apply(make({}, V{{a}, {b}})));
    check(inferred_ids && inferred_ids->ids()->size() == 1 && inferred_ids->ids()->front() == id, "infer ids from child output minus AttributeSet(values)");
    auto no_values = CurrentAccess::get().cast<const Unpivot>(rule->apply(make(N{id, a, b}, {})));
    check(no_values && no_values->values()->empty() && rule->apply(no_values) == no_values, "inference may produce no values, later guard leaves it for CheckAnalysis");
    auto aliased_id = make(N{make_node<Alias>(id, "identifier")}, {});
    check(rule->apply(aliased_id) == aliased_id, "id inference requires AttributeReference, not just a resolved named expression");
    auto aliased_value = make({}, V{{make_node<Alias>(a, "renamed")} });
    check(rule->apply(aliased_value) == aliased_value, "value inference requires actual AttributeReference");
    auto unresolved = make_node<UnresolvedAttribute>(std::vector<std::string>{"missing"});
    auto not_ready = make(N{unresolved}, V{{a}});
    check(rule->apply(not_ready) == not_ready, "unresolved ids are preserved");
    auto wrong_width = make(N{id}, V{{a, b}});
    check(rule->apply(wrong_width) == wrong_width, "shape guard runs before type predicate");
    auto wrong_type = make(N{id}, V{{a}, {make_node<AttributeReference>("text", d::LogicalType::VARCHAR)}});
    check(rule->apply(wrong_type) == wrong_type, "different types wait for coercion rather than adding custom casts");
    auto probe = make_node<Alias>(make_node<ResolutionProbe>(), "probe");
    auto deferred = make(N{unresolved}, V{{probe}});
    check(rule->apply(deferred) == deferred, "ids guard short circuits before resolving value expressions");
    auto child_not_ready = make_node<Unpivot>(N{id}, V{{probe}}, std::nullopt, "v", std::vector<std::string>{"x"}, not_ready);
    check(rule->apply(child_not_ready) == child_not_ready, "unresolved child guard short circuits value resolution");
    auto multi = make_node<Unpivot>(N{id}, V{{a, b}, {b, a}}, Unpivot::Aliases{std::string("explicit"), {}}, "variable", std::vector<std::string>{"first", "second"}, relation);
    auto multi_expand = CurrentAccess::get().cast<const Expand>(rule->apply(multi));
    check(multi_expand && label(*multi_expand, 0, 1) == "explicit" && label(*multi_expand, 1, 1) == "b_a", "explicit aliases and multi-value concatenated names");
    check(multi_expand->output()[2]->name() == "first" && multi_expand->output()[3]->name() == "second" && multi_expand->output()[2]->nullable() && multi_expand->output()[3]->nullable(), "multi-value output names and positional NULL flags");
    auto short_aliases = CurrentAccess::get().cast<const Expand>(rule->apply(make(N{id}, V{{a}, {b}}, Unpivot::Aliases{std::string("one")})));
    check(short_aliases && short_aliases->projections().size() == 1 && short_aliases->output()[2]->nullable(), "source zip cardinality retained; output NULL checks all value groups");
    auto nested_child = make(N{}, V{{a}, {b}});
    auto constant = make_node<Alias>(make_node<Literal>(d::Value(7)), "constant");
    auto outer = make_node<Unpivot>(N{}, V{{constant}}, std::nullopt, "outer_var", std::vector<std::string>{"outer_value"}, nested_child);
    auto first_pass = CurrentAccess::get().cast<const Unpivot>(rule->apply(outer));
    check(first_pass && dynamic_cast<const Expand *>(&*first_pass->child()) && dynamic_cast<const Expand *>(&*rule->apply(first_pass)), "source down traversal does not revisit parent after rewriting child");
    auto nested_final = CurrentAccess::get().cast<const Expand>(fixed_point->execute(outer));
    check(nested_final && dynamic_cast<const Expand *>(&*nested_final->child()), "shared fixed point revisits parent on a later iteration");
    auto held = make(N{}, V{{a}});
    auto subquery = make_node<ScalarSubquery>(held);
    auto project = make_node<Project>(Project::ProjectList{make_node<Alias>(subquery, "s")}, relation);
    check(rule->apply(project) == project && subquery->plan() == held, "ordinary traversal excludes held subquery LP");
    auto analyzed = make(N{id}, V{{a}, {b}}); analyzed->set_analyzed();
    check(rule->apply(analyzed) == analyzed, "analyzed scopes skip rule");
    auto tagged = make(N{id}, V{{a}}); TreeNodeTag<std::string> tag{"unpivot_test"}; tagged->set_tag_value(tag, std::string("keep"));
    check(rule->apply(tagged)->get_tag_value(tag) == "keep", "replacement retains plan tags");
    const auto tuple = d::LogicalType::TUPLE(d::vector<d::LogicalType>{d::LogicalType::INTEGER});
    auto facts = TypeAnnotations::struct_type(tuple, {{"", d::LogicalType::INTEGER, false, MetadataBuilder().put("field", true).build(), {}}});
    auto structured = make_node<AttributeReference>("structured", tuple, false, MetadataBuilder().put("root", true).build(), ExprId::new_expr_id(), std::vector<std::string>{}, facts);
    auto struct_expand = CurrentAccess::get().cast<const Expand>(rule->apply(make(N{}, V{{structured}, {structured->with_nullability(true)}})));
    const auto output_facts=struct_expand?struct_expand->output()[1]->type_annotations():TypeAnnotationsPtr{};
    check(struct_expand && same_type_annotations(output_facts,facts) && structured->type_annotations()!=facts && output_facts!=facts && output_facts==struct_expand->output()[1]->type_annotations() && struct_expand->output()[1]->metadata().empty() && struct_expand->output()[1]->nullable(), "first value recursive dataType facts survive while root metadata resets and outer NULL merges");
}
}

static int run_contract() {
 try {
        lemo::test::initialize_planner_conf();
         lemo::execution::PlanningHeapHost host;host.invoke([](PlanningOwnerAccess &){run();}); std::cout << "ResolveUnpivot contracts passed\n"; return 0; } catch (const std::exception &e) { ADD_FAILURE() << e.what() << '\n'; return 1; }
    return 0;
}

TEST(CatalystResolveUnpivot, UnpivotTypeAndValueBinding) {
    const int status = run_contract();
    if (!HasFailure()) {
        EXPECT_EQ(status, 0);
    }
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
