#include "gtest_runner.hpp"
#include "planner_conf_fixture.hpp"
#include "lemo/catalyst/analysis/resolve_references.hpp"
#include "lemo/catalyst/analysis/unresolved_attribute.hpp"
#include "lemo/catalyst/analysis/resolve_row_level_command_assignments.hpp"
#include "lemo/catalyst/analysis/analysis_exception.hpp"
#include "lemo/catalyst/plans/logical/row_level_predicate_commands.hpp"
#include "lemo/catalyst/plans/logical/data_source_v2_relation.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/catalyst/catalog/supports_row_level_operations.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/execution/planning_heap.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include <stdexcept>
#include <utility>
namespace {
namespace c = lemo::catalyst;
namespace d = duckdb;
using Attrs = c::LogicalPlan::Attributes;
using Expr = c::Expression::Ptr;
using Exprs = c::Expression::Children;
template<class T, class... Args> auto make(Args &&...args) {
    auto access = c::CurrentAccess::get();
    return c::NodeFactory<T>::make(access, std::forward<Args>(args)...);
}
template<class T, class P> auto cast(const P &value) { return c::CurrentAccess::get().cast<T>(value); }
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
class ReplaceTargetTableProbe final : public c::Table, public c::SupportsRowLevelOperations {
    struct GCArgs { bool skip; };
    friend struct c::NodeFactory<ReplaceTargetTableProbe>;
    static GCArgs prepare(c::PlanningOwnerAccess &, bool skip = false) { return {skip}; }
public:
    ReplaceTargetTableProbe(c::PlanningOwnerAccess &access, GCArgs &&args) noexcept : Table(access), skip_(args.skip) {}
    std::string name() const override { return "assignment-target"; }
    c::PlanSchema schema() const override { throw std::logic_error("relation owns assignment schema"); }
    std::set<c::TableCapability> capabilities() const override {
        return skip_ ? std::set<c::TableCapability>{c::TableCapability::ACCEPT_ANY_SCHEMA} : std::set<c::TableCapability>{};
    }
    c::connector::RowLevelOperationBuilder::Ptr new_row_level_operation_builder(c::connector::RowLevelOperationInfo::Ptr) const override {
        throw std::logic_error("assignment analysis must not prepare a write");
    }
    void Trace(cppgc::Visitor *visitor) const override { Table::Trace(visitor); c::SupportsRowLevelOperations::Trace(visitor); }
private:
    bool skip_;
};
class AssignmentSession final : public c::SessionCatalog {
    struct GCArgs { BaseGCArgs base; };
    friend struct c::NodeFactory<AssignmentSession>;
    static GCArgs prepare(c::PlanningOwnerAccess &access) { return {prepare_base(access)}; }
public:
    AssignmentSession(c::PlanningOwnerAccess &access, GCArgs &&args) noexcept : SessionCatalog(access, std::move(args.base)) {}
    std::string get_current_database() const override { return "default"; }
    void set_current_database(const std::string &) const override { throw std::logic_error("no catalog mutation"); }
    void set_current_database_with_name_check(const std::string &, const std::function<void(const std::string &)> &) const override {
        throw std::logic_error("no catalog mutation");
    }
};
class AssignmentCatalog final : public c::CatalogPlugin {
    struct GCArgs {};
    friend struct c::NodeFactory<AssignmentCatalog>;
    static GCArgs prepare(c::PlanningOwnerAccess &) { return {}; }
public:
    AssignmentCatalog(c::PlanningOwnerAccess &access, GCArgs &&) noexcept : CatalogPlugin(access) {}
    void initialize(std::string, c::CaseInsensitiveStringMap) const override { throw std::logic_error("no catalog loading"); }
    std::string name() const override { return "spark_catalog"; }
};
void row_level_assignment_resolution_contracts() {
    using Assignments = c::MergeAction::Assignments;
    using Actions = c::MergeIntoTable::Actions;
    const auto a = make<c::AttributeReference>("a", d::LogicalType::INTEGER, false);
    const auto b = make<c::AttributeReference>("b", d::LogicalType::INTEGER, false);
    // No builder is installed: assignment analysis must not prepare a write.
    const auto table = make<c::DataSourceV2Relation>(make<ReplaceTargetTableProbe>(), Attrs{a, b});
    const auto rule = make<c::ResolveRowLevelCommandAssignments>();
    const auto value = make<c::Literal>(d::Value::INTEGER(42));
    const auto assign_b = make<c::Assignment>(b, value);
    const auto condition = c::Literal::false_literal();
    const auto input = make<c::UpdateTable>(table, Assignments{assign_b}, std::optional<Expr>{condition});
    check(input->resolved() && input->rewritable() && !input->skip_schema_resolution(), "assignment fixture reaches actual UPDATE alignment");
    const c::TreeNodeTag<int> tag{"row-assignment-resolution"}; input->set_tag_value(tag, 17);
    const auto result = cast<const c::UpdateTable>(rule->apply(input));
    const auto assignments = result->assignments();
    check(result != input && assignments.size() == 2 && assignments[0]->key() == a && assignments[0]->value() == a &&
        assignments[1] == assign_b && result->table() == table && result->condition() == input->condition() &&
        result->get_tag_value(tag) == 17 && result->aligned() && !result->analyzed(),
        "UPDATE adds self-assignment in schema order and retains supplied assignment, condition, tags and target");
    check(input->assignments() == Assignments{assign_b} && rule->apply(result) == result, "alignment is immutable and idempotent");
    const auto assign_a = make<c::Assignment>(a, value);
    const auto reversed = make<c::UpdateTable>(table, Assignments{assign_b, assign_a}, std::optional<Expr>{});
    check(cast<const c::UpdateTable>(rule->apply(reversed))->assignments() == Assignments({assign_a, assign_b}), "UPDATE orders complete assignments by target schema");
    c::Origin origin; origin.line = 29;
    const auto duplicate = c::CurrentOrigin::with_origin(origin, [&] { return make<c::Assignment>(b, value); });
    const auto invalid = make<c::UpdateTable>(table, Assignments{assign_b, duplicate}, std::optional<Expr>{});
    bool rejected = false;
    try { (void)rule->apply(invalid); }
    catch (const c::AnalysisException &error) {
        rejected = error.condition == "DATATYPE_MISMATCH.INVALID_ROW_LEVEL_OPERATION_ASSIGNMENTS" && error.sql_state == "42K09" &&
            error.parameters.at("errors") == "Multiple assignments for 'b'" && error.origin.line == 29;
    }
    check(rejected && invalid->assignments().size() == 2, "duplicate target rejects at the second assignment origin without partial publication");
    for (const Expr &incompatible : Exprs{make<c::Literal>(d::Value::BIGINT(42)), make<c::Literal>(d::Value(d::LogicalType::INTEGER))}) {
        const auto deferred = make<c::UpdateTable>(table, Assignments{make<c::Assignment>(b, incompatible)}, std::optional<Expr>{});
        check(rule->apply(deferred) == deferred, "incompatible width or nullable value is left for schema analysis without invented Cast");
    }
    const auto skip = make<c::DataSourceV2Relation>(make<ReplaceTargetTableProbe>(true), Attrs{a, b});
    const auto skipped = make<c::UpdateTable>(skip, Assignments{assign_b}, std::optional<Expr>{});
    check(rule->apply(skipped) == skipped, "ACCEPT_ANY_SCHEMA delegates assignment schema policy");
    const auto source = make<c::LocalRelation>(Attrs{});
    const auto update = make<c::UpdateAction>(std::optional<Expr>{condition}, Assignments{assign_b});
    update->set_tag_value(tag, 31);
    const auto insert = make<c::InsertAction>(std::optional<Expr>{}, Assignments{assign_b, assign_a});
    const auto remove = make<c::DeleteAction>(std::optional<Expr>{});
    const auto merge = make<c::MergeIntoTable>(table, source, condition, Actions{update, remove}, Actions{insert}, Actions{update}, true);
    check(merge->resolved() && merge->duplicate_resolved(), "MERGE fixture reaches all assignment action groups");
    const auto aligned = cast<const c::MergeIntoTable>(rule->apply(merge));
    const auto matched = cast<const c::UpdateAction>(aligned->matched_actions()[0]);
    check(aligned != merge && aligned->target_table() == table && aligned->source_table() == source &&
        aligned->merge_condition() == condition && aligned->with_schema_evolution() && aligned->aligned() &&
        matched->assignments()[0]->value() == a && matched->assignments()[1] == assign_b && matched->condition() == update->condition() &&
        matched->get_tag_value(tag) == 31 && aligned->matched_actions()[1] == remove &&
        aligned->not_matched_actions()[0]->assignments() == Assignments({assign_a, assign_b}) &&
        aligned->not_matched_by_source_actions()[0]->assignments().size() == 2,
        "MERGE aligns every group, retains DELETE and preserves action condition/tags plus merge fields");
    const auto incomplete_insert = make<c::InsertAction>(std::optional<Expr>{}, Assignments{assign_b});
    const auto deferred_merge = make<c::MergeIntoTable>(table, source, condition, Actions{update}, Actions{incomplete_insert}, Actions{update}, false);
    check(rule->apply(deferred_merge) == deferred_merge && deferred_merge->matched_actions()[0] == update &&
        update->assignments() == Assignments{assign_b} && incomplete_insert->assignments() == Assignments{assign_b},
        "incomplete INSERT defers the whole MERGE without publishing earlier UPDATE repairs");
    check(rule->apply(aligned) == aligned && rule->apply(input)->resolved(), "later legal alignment remains stable after rejection and deferral");
}

void merge_reference_scope_contracts() {
    using Actions = c::MergeIntoTable::Actions;
    using Assignments = c::MergeAction::Assignments;
    auto access = c::CurrentAccess::get();
    const auto manager = make<c::CatalogManager>(make<AssignmentCatalog>(), make<AssignmentSession>());
    c::ColumnResolutionSettings settings;
    settings.name_comparator = decltype(settings.name_comparator)::make(access, std::tuple<>{},
        [](c::PlanningOwnerAccess &, const std::tuple<> &, const std::string &a, const std::string &b) { return a == b; });
    const auto rule = make<c::ResolveReferences>(manager, settings, c::PlanningBorrow<const c::CollationRulesRunner>{}, false);
    const auto attr = [](const std::string &name, const std::string &qualifier, d::LogicalType type = d::LogicalType::INTEGER) {
        return make<c::AttributeReference>(name, type, false, c::Metadata{}, c::ExprId::new_expr_id(), std::vector<std::string>{qualifier});
    };
    const auto ta = attr("a", "t"), tb = attr("b", "t"), sa = attr("a", "s"), sb = attr("b", "s");
    const auto flag = attr("flag", "s", d::LogicalType::BOOLEAN);
    const auto target = make<c::DataSourceV2Relation>(make<ReplaceTargetTableProbe>(), Attrs{ta, tb});
    const auto source = make<c::LocalRelation>(Attrs{sa, sb, flag});
    const auto name = [](std::vector<std::string> parts) { return make<c::UnresolvedAttribute>(std::move(parts)); };
    const auto matched = make<c::UpdateAction>(std::optional<Expr>{name({"s", "flag"})},
        Assignments{make<c::Assignment>(name({"a"}), name({"s", "b"}))});
    const auto update_star = make<c::UpdateStarAction>(std::optional<Expr>{});
    const auto insert_star = make<c::InsertStarAction>(std::optional<Expr>{name({"s", "flag"})});
    const auto by_source = make<c::UpdateAction>(std::optional<Expr>{},
        Assignments{make<c::Assignment>(name({"a"}), name({"t", "b"}))});
    const c::TreeNodeTag<int> tag{"merge-star-reference"}; update_star->set_tag_value(tag, 8); insert_star->set_tag_value(tag, 9);
    const auto input = make<c::MergeIntoTable>(target, source, name({"s", "flag"}), Actions{matched, update_star},
        Actions{insert_star}, Actions{by_source}, false);
    const auto result = cast<const c::MergeIntoTable>(rule->apply(input));
    check(result && result->resolved() && !result->analyzed() && result->target_table() == target && result->source_table() == source &&
        result->merge_condition()->fast_equals(*flag), "MERGE condition resolves against combined inputs without accepting analysis");
    const auto resolved_matched = result->matched_actions()[0];
    check(resolved_matched->assignments()[0]->key()->fast_equals(*ta) && resolved_matched->assignments()[0]->value()->fast_equals(*sb) &&
        (*resolved_matched->condition())->fast_equals(*flag), "matched assignment key uses target and value/condition can use source");
    const auto resolved_by_source = result->not_matched_by_source_actions()[0];
    check(resolved_by_source->assignments()[0]->key()->fast_equals(*ta) && resolved_by_source->assignments()[0]->value()->fast_equals(*tb),
        "not matched by source assignment resolves only target values");
    const auto resolved_update = cast<const c::UpdateAction>(result->matched_actions()[1]);
    const auto resolved_insert = cast<const c::InsertAction>(result->not_matched_actions()[0]);
    check(resolved_update && resolved_insert && resolved_update->get_tag_value(tag) == 8 && resolved_insert->get_tag_value(tag) == 9 &&
        (*resolved_insert->condition())->fast_equals(*flag), "star actions become concrete classes retaining tags and source condition");
    for (const auto &action : Actions{resolved_update, resolved_insert}) {
        const auto pairs = action->assignments();
        check(pairs.size() == 2 && pairs[0]->key() == ta && pairs[1]->key() == tb &&
            pairs[0]->value()->fast_equals(*sa) && pairs[1]->value()->fast_equals(*sb),
            "star expands target schema order by source name, excluding extra source columns");
    }
    check(!input->resolved() && input->matched_actions()[1] == update_star && rule->apply(result) == result,
        "reference resolution retains original unresolved action graph and reaches fixed point");
    c::Origin origin; origin.line = 77;
    for (const bool by_source_group : {false, true}) {
        const auto forbidden = c::CurrentOrigin::with_origin(origin, [&] { return name({by_source_group ? "s" : "t", "a"}); });
        const Assignments pairs{make<c::Assignment>(name({"a"}), forbidden)};
        Actions inserts, target_only;
        if (by_source_group) target_only.push_back(make<c::UpdateAction>(std::optional<Expr>{}, pairs));
        else inserts.push_back(make<c::InsertAction>(std::optional<Expr>{}, pairs));
        const auto invalid = make<c::MergeIntoTable>(target, source, c::Literal::false_literal(), Actions{}, inserts, target_only, false);
        bool rejected = false;
        try { (void)rule->apply(invalid); }
        catch (const c::AnalysisException &error) {
            rejected = error.condition == "UNRESOLVED_COLUMN.WITH_SUGGESTION" && error.sql_state == "42703" &&
                error.origin.line == 77 && error.parameters.at("objectName") == (by_source_group ? "`s`.`a`" : "`t`.`a`");
        }
        check(rejected && !invalid->resolved() && !forbidden->resolved(), "wrong action value scope refuses with original identifier and origin");
    }
    const auto skip_target = make<c::DataSourceV2Relation>(make<ReplaceTargetTableProbe>(true), Attrs{ta, tb});
    const auto skipped = make<c::MergeIntoTable>(skip_target, source, c::Literal::false_literal(), Actions{update_star}, Actions{}, Actions{}, false);
    check(rule->apply(skipped) == skipped, "ACCEPT_ANY_SCHEMA skips MERGE reference policy");
    const auto conflict = make<c::MergeIntoTable>(target, target, c::Literal::false_literal(), Actions{update_star}, Actions{}, Actions{}, false);
    check(rule->apply(conflict) == conflict, "conflicting input identities defer before star action expansion");
    check(cast<const c::MergeIntoTable>(rule->apply(input))->resolved(), "same resolver remains usable after wrong-scope failures");
}

} // namespace
TEST(CatalystRowLevelAssignments, AlignmentAndAtomicDeferral) {
    lemo::test::initialize_planner_conf();
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](c::PlanningOwnerAccess &) { row_level_assignment_resolution_contracts(); });
}
TEST(CatalystRowLevelAssignments, MergeReferenceScopesAndStarExpansion) {
    lemo::test::initialize_planner_conf();
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](c::PlanningOwnerAccess &) { merge_reference_scope_contracts(); });
}
int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
