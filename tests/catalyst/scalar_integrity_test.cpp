#include "cspark/catalyst/expressions/scalar_subquery.hpp"
#include "cspark/catalyst/plans/logical/local_relation.hpp"
#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"
#include "cspark/catalyst/plans/logical/logical_plan_integrity.hpp"
#include "cspark/catalyst/plans/logical/command.hpp"
#include "cspark/catalyst/rules/rule_executor.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include "cspark/catalyst/expressions/conditional_expressions.hpp"
#include <iostream>
namespace {
using namespace cspark::catalyst;
using Ptr = LogicalPlan::Ptr;
namespace d = duckdb;
void check(bool v, const char *m) { if (!v) throw std::runtime_error(m); }
class OutputFixture : public UnaryNode {
public:
    OutputFixture(Ptr child, Attributes out, bool resolved = true, Expressions exprs = {})
        : UnaryNode(std::move(child)), out_(std::move(out)), ready_(resolved), exprs_(std::move(exprs)) {}
    Attributes output() const override { return out_; }
    bool resolved() const override { return ready_; }
    std::string node_name() const override { return "IntegrityOutputFixture"; }
    std::string arg_string(size_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    Expressions expression_arguments() const override { return exprs_; }
    Ptr copy_with_expressions(Expressions) const override { return copy_with_children({child()}); }
    Ptr copy_with_children(Children c) const override { return std::make_shared<OutputFixture>(c.at(0), out_, ready_, exprs_); }
    bool same_parameters(const LogicalPlan &p) const override { return out_ == static_cast<const OutputFixture &>(p).out_ && ready_ == static_cast<const OutputFixture &>(p).ready_; }
    size_t parameter_hash() const override { return out_.size(); }
private:
    Attributes out_; bool ready_; Expressions exprs_;
};
class MultiInstanceFixture final : public OutputFixture, public MultiInstanceRelation {
public:
    using OutputFixture::OutputFixture;
    Ptr new_instance() const override { return std::make_shared<MultiInstanceFixture>(child(), output()); }
};
class CommandFixture : public UnaryCommand {
public:
    CommandFixture(Ptr child, Expressions expressions) : UnaryCommand(std::move(child)), exprs_(std::move(expressions)) {}
    std::string node_name() const override { return "IntegrityCommandFixture"; }
    std::string arg_string(size_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    Expressions expression_arguments() const override { return exprs_; }
    Ptr copy_with_expressions(Expressions e) const override { return std::make_shared<CommandFixture>(child(), std::move(e)); }
    Ptr copy_with_children(Children c) const override { return std::make_shared<CommandFixture>(c.at(0), exprs_); }
    bool same_parameters(const LogicalPlan &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
private:
    Expressions exprs_;
};
class OutputCommandFixture final : public CommandFixture {
public:
    using CommandFixture::CommandFixture;
    Attributes output() const override { return child()->output(); }
};
class StatsBombFixture final : public OutputFixture {
public:
    using OutputFixture::OutputFixture;
    Statistics stats(const StatisticsOptions &) const override { throw std::logic_error("command read child stats"); }
};
static_assert(std::is_base_of_v<Command, LeafCommand> && std::is_base_of_v<Command, UnaryCommand> &&
              std::is_base_of_v<Command, BinaryCommand>);
class BadAliasRule final : public Rule<LogicalPlan> {
public:
    BadAliasRule() : Rule("tests.IntroduceReusedAlias") {}
    Ptr apply(const Ptr &plan) const override {
        const auto a = plan->output().at(0);
        return std::make_shared<Project>(Project::ProjectList{
            std::make_shared<Alias>(std::make_shared<Not>(a), "computed", a->expr_id())}, plan);
    }
};
// Exercises only the ExprId integrity hook, not the unported full Optimizer
// validator or its catalog/batches/CheckAnalysis responsibilities.
class ExprIdHookFixture final : public RuleExecutor<LogicalPlan> {
protected:
    std::string name() const override { return "ExprIdHookFixture"; }
    RuleExecutorSettings settings() const override {
        RuleExecutorSettings s; s.full_validation = true; s.lightweight_validation = false; return s;
    }
    std::vector<Batch> batches() const override { return {{"ExprIds", once, {std::make_shared<BadAliasRule>()}}}; }
    std::optional<std::string> validate_plan_changes(const Ptr &, const Ptr &next) const override {
        return LogicalPlanIntegrity::validate_expr_id_uniqueness(next);
    }
};
void scalar_contracts() {
    auto a = std::make_shared<AttributeReference>("a", d::LogicalType::BOOLEAN);
    auto b = std::make_shared<AttributeReference>("b", d::LogicalType::INTEGER);
    auto plan = std::make_shared<LocalRelation>(LogicalPlan::Attributes{a});
    auto hint = std::make_shared<HintInfo>(HintInfo{BROADCAST});
    auto scalar = std::make_shared<ScalarSubquery>(plan, Expression::Children{a}, ExprId::new_expr_id(),
        Expression::Children{b}, hint, true, false);
    check(scalar->resolved() && scalar->nullable() && !scalar->foldable() && scalar->data_type() == d::LogicalType::BOOLEAN,
          "scalar source resolution, first type, nullable and Unevaluable trait");
    check(scalar->references() == AttributeSet(a) && scalar->children().size() == 2 && scalar->plan() == plan,
          "only outer attributes are references; join conditions remain ordinary expression children");
    check(scalar->has_own_pattern(TreePattern::SCALAR_SUBQUERY) && scalar->has_own_pattern(TreePattern::PLAN_EXPRESSION),
          "source scalar and plan-expression patterns compose");
    auto replacement = std::make_shared<LocalRelation>(LogicalPlan::Attributes{b});
    auto copied = std::dynamic_pointer_cast<const ScalarSubquery>(scalar->with_new_plan(replacement));
    check(copied && copied->plan() == replacement && copied->expr_id() == scalar->expr_id() && copied->hint() == hint &&
          copied->may_have_count_bug() == true && copied->need_single_join() == false && copied->outer_attrs()[0] == a,
          "withNewPlan preserves every source constructor field");
    auto outer = std::dynamic_pointer_cast<const ScalarSubquery>(scalar->with_new_outer_attrs({b}));
    check(outer->outer_attrs()[0] == b && outer->join_cond()[0] == b && outer->may_have_count_bug() == true,
          "withNewOuterAttrs preserves join fields and flags");
    auto no_hint = std::dynamic_pointer_cast<const ScalarSubquery>(scalar->with_new_hint({}));
    check(!no_hint->hint() && no_hint->need_single_join() == false, "withNewHint changes only hint");
    auto children = std::dynamic_pointer_cast<const ScalarSubquery>(scalar->with_new_children({b, a}));
    check(children && children->outer_attrs()[0] == b && children->join_cond()[0] == a && children->plan() == plan,
          "ordinary child replacement preserves outer/join split and embedded plan");
    auto canonical = std::dynamic_pointer_cast<const ScalarSubquery>(scalar->canonicalized());
    check(canonical && canonical->expr_id() == ExprId(0) && !canonical->hint() && !canonical->may_have_count_bug() &&
          !canonical->need_single_join() && canonical->plan()->is_canonicalized_plan(), "source canonicalization resets ID/hint/strategy flags");
    auto equivalent = std::make_shared<ScalarSubquery>(plan, scalar->outer_attrs(), ExprId::new_expr_id(), scalar->join_cond(), nullptr, false, true);
    check(!scalar->fast_equals(*equivalent) && scalar->semantic_equals(*equivalent), "canonical equivalence ignores source planning flags");
    auto two = std::make_shared<ScalarSubquery>(std::make_shared<LocalRelation>(LogicalPlan::Attributes{a, b}));
    check(two->data_type() == a->data_type(), "source accessor does not enforce multi-column analysis check");
    auto empty = std::make_shared<ScalarSubquery>(std::make_shared<LocalRelation>(LogicalPlan::Attributes{}));
    try { empty->data_type(); throw std::logic_error("missing zero-column scalar error"); }
    catch (const ScalarSubqueryError &e) {
        check(e.sql_state == "42823" && e.parameters.at("number") == "0" &&
              e.condition == "INVALID_SUBQUERY_EXPRESSION.SCALAR_SUBQUERY_RETURN_MORE_THAN_ONE_OUTPUT_COLUMN",
              "source zero-column error identity and parameters");
    }
    auto alias = std::make_shared<Alias>(empty, "empty_scalar");
    auto root = std::make_shared<Project>(Project::ProjectList{alias}, std::make_shared<OneRowRelation>());
    check(root->resolved() && !LogicalPlanIntegrity::can_get_output_attrs(*root) &&
          !LogicalPlanIntegrity::has_unique_expr_ids_for_output(root), "source unsafe scalar-output guard avoids dataType accessor");
    check(ScalarSubquery::has_correlated_scalar_subquery(*std::make_shared<Not>(scalar)), "ordinary expression wrapper finds correlated scalar");
    auto nested_plan = std::make_shared<Project>(Project::ProjectList{std::make_shared<Alias>(scalar, "inner")}, plan);
    auto uncorrelated_outer = std::make_shared<ScalarSubquery>(nested_plan);
    check(!ScalarSubquery::has_correlated_scalar_subquery(*uncorrelated_outer), "correlation lookup does not cross embedded-plan scope");
}
void integrity_contracts() {
    auto a = std::make_shared<AttributeReference>("a", d::LogicalType::BOOLEAN);
    auto b = std::make_shared<AttributeReference>("b", d::LogicalType::BOOLEAN);
    auto leaf = std::make_shared<LocalRelation>(LogicalPlan::Attributes{a, b});
    check(!LogicalPlanIntegrity::has_unique_expr_ids_for_output(std::make_shared<OutputFixture>(leaf, leaf->output())), "source output identity success");
    auto conflict = std::make_shared<OutputFixture>(leaf, LogicalPlan::Attributes{a->with_data_type(d::LogicalType::BIGINT), b});
    check(LogicalPlanIntegrity::has_unique_expr_ids_for_output(conflict).has_value(), "same ExprId/different type fails");
    auto nullable = std::make_shared<OutputFixture>(leaf, LogicalPlan::Attributes{a->with_nullability(false)->with_name("other"), b});
    check(!LogicalPlanIntegrity::has_unique_expr_ids_for_output(nullable), "names and nullability do not create a type conflict");
    auto id = a->expr_id(); auto process = id.process_id; process[0] ^= 1;
    auto another_process = a->with_expr_id(ExprId(id.id, process))->with_data_type(d::LogicalType::BIGINT);
    check(!LogicalPlanIntegrity::has_unique_expr_ids_for_output(std::make_shared<OutputFixture>(leaf, LogicalPlan::Attributes{another_process, b})),
          "full UUID participates in ExprId equality despite identical hash/numeric ID");
    auto project = [&](Expression::Ptr e, ExprId alias_id) { return std::make_shared<Project>(
        Project::ProjectList{std::make_shared<Alias>(e, "computed", alias_id)}, leaf); };
    auto fresh = project(std::make_shared<Not>(a), ExprId::new_expr_id());
    auto reused = project(std::make_shared<Not>(a), a->expr_id());
    auto unused = project(std::make_shared<Not>(a), b->expr_id());
    check(!LogicalPlanIntegrity::check_if_same_expr_id_not_reused(fresh) &&
          LogicalPlanIntegrity::check_if_same_expr_id_not_reused(reused).has_value() &&
          !LogicalPlanIntegrity::check_if_same_expr_id_not_reused(unused), "source alias references govern ID reuse");
    auto both = project(std::make_shared<And>(a, b), b->expr_id());
    check(LogicalPlanIntegrity::validate_expr_id_uniqueness(both).has_value(), "combined helper checks alias reference reuse");
    auto mixed_type = std::make_shared<If>(a, std::make_shared<Literal>(d::Value::BIGINT(1)),
                                               std::make_shared<Literal>(d::Value::BIGINT(0)));
    auto two_errors = project(mixed_type, a->expr_id());
    check(LogicalPlanIntegrity::validate_expr_id_uniqueness(two_errors)->find("An alias reuses") != std::string::npos,
          "source validates alias reuse before output-type uniqueness");
    try { ExprIdHookFixture().execute(std::make_shared<LocalRelation>(LogicalPlan::Attributes{a}));
          throw std::logic_error("expected executor ExprId validation failure"); }
    catch (const PlanValidationError &e) {
        check(e.error_class() == "PLAN_VALIDATION_FAILED_RULE_IN_BATCH" && e.parameters().at("batch") == "ExprIds",
              "RuleExecutor surfaces the source integrity helper through its validation hook");
    }
    auto wrapper = std::make_shared<Sort>(SortOrder::Ordering{}, false, reused);
    check(!LogicalPlanIntegrity::check_if_same_expr_id_not_reused(wrapper), "preserve collectFirst matched-None behavior at resolved root");
    auto union_plan = std::make_shared<Union>(leaf, std::make_shared<LocalRelation>(LogicalPlan::Attributes{
        std::dynamic_pointer_cast<const Attribute>(a->new_instance()), std::dynamic_pointer_cast<const Attribute>(b->new_instance())}));
    auto union_mask = std::make_shared<OutputFixture>(union_plan, LogicalPlan::Attributes{a->with_data_type(d::LogicalType::BIGINT), b});
    check(!LogicalPlanIntegrity::has_unique_expr_ids_for_output(union_mask), "source resolved Union output IDs are globally ignored");
}
void schema_and_reference_contracts() {
    auto a = std::make_shared<AttributeReference>("a", d::LogicalType::BOOLEAN);
    auto b = std::make_shared<AttributeReference>("b", d::LogicalType::INTEGER);
    auto missing = std::make_shared<AttributeReference>("missing", d::LogicalType::BOOLEAN);
    auto leaf = std::make_shared<LocalRelation>(LogicalPlan::Attributes{a, b});
    auto dangling = std::make_shared<Filter>(missing, leaf);
    auto error = LogicalPlanIntegrity::validate_no_dangling_references(dangling);
    check(error && error->find("Aliases ") == 0 && error->find("missing") != std::string::npos,
          "resolved filter with absent input returns source dangling reference error");
    auto valid = std::make_shared<Filter>(a, leaf);
    check(!LogicalPlanIntegrity::validate_no_dangling_references(valid), "available reference passes");
    // Source collectFirst stops at the resolved wrapper, even though its child
    // has an invalid reference. An unresolved wrapper is not a match.
    auto resolved_wrapper = std::make_shared<OutputFixture>(dangling, dangling->output());
    auto unresolved_wrapper = std::make_shared<OutputFixture>(dangling, dangling->output(), false);
    check(!LogicalPlanIntegrity::validate_no_dangling_references(resolved_wrapper) &&
          LogicalPlanIntegrity::validate_no_dangling_references(unresolved_wrapper).has_value(),
          "source matching None stops while nonmatching unresolved wrapper descends");
    auto multi = std::make_shared<MultiInstanceFixture>(dangling, dangling->output(), true, LogicalPlan::Expressions{missing});
    check(!multi->missing_input().empty() && !LogicalPlanIntegrity::validate_no_dangling_references(multi),
          "real MultiInstanceRelation trait exception precedes missing input");
    auto bomb = std::make_shared<StatsBombFixture>(dangling, dangling->output());
    auto command = std::make_shared<CommandFixture>(bomb, LogicalPlan::Expressions{missing});
    check(command->output().empty() && command->produced_attributes().empty() &&
          command->has_own_pattern(TreePattern::COMMAND) && !command->missing_input().empty() &&
          !LogicalPlanIntegrity::validate_no_dangling_references(command), "Command source family/output/pattern/dangling exception");
    StatisticsOptions cbo; cbo.cbo_enabled = true;
    check(command->stats({}) == Statistics::dummy() && command->stats(cbo) == Statistics::dummy(),
          "command dummy stats do not invoke child visitor for either CBO mode");
    auto output_command = std::make_shared<OutputCommandFixture>(leaf, LogicalPlan::Expressions{});
    check(output_command->produced_attributes() == output_command->output_set() &&
          output_command->produced_attributes().contains(*a),
          "Command produced attributes use overridden output rather than fixed empty set");
    auto copied_command = std::dynamic_pointer_cast<const CommandFixture>(command->with_new_children({leaf}));
    check(copied_command && copied_command->child() == leaf && copied_command->has_own_pattern(TreePattern::COMMAND),
          "command uses permanent UnaryLike child copy and pattern");
    auto annotated_a = a->with_nullability(false)->with_expr_id(ExprId::new_expr_id())->with_qualifier({"q"})
        ->with_metadata(MetadataBuilder().put("annotation", std::string("different")).build());
    auto same = std::make_shared<OutputFixture>(leaf, LogicalPlan::Attributes{annotated_a, b});
    check(!LogicalPlanIntegrity::validate_schema_output(*leaf, *same),
          "schema validator ignores field nullability/metadata/ExprId/qualifier");
    for (const auto &attrs : std::vector<LogicalPlan::Attributes>{{a->with_name("A"), b}, {b, a}, {a},
            {a->with_data_type(d::LogicalType::INTEGER), b}}) {
        auto changed = std::make_shared<OutputFixture>(leaf, attrs);
        auto mismatch = LogicalPlanIntegrity::validate_schema_output(*leaf, *changed);
        check(mismatch && mismatch->find("The plan output schema has changed from ") == 0 &&
              mismatch->find("The new plan:") != std::string::npos, "schema names/order/count/types must remain equal");
    }
    auto str = std::make_shared<AttributeReference>("s", d::LogicalType::VARCHAR);
    auto strings = std::make_shared<LocalRelation>(LogicalPlan::Attributes{str});
    auto collated = std::make_shared<OutputFixture>(strings, LogicalPlan::Attributes{
        str->with_data_type(d::LogicalType::VARCHAR_COLLATION("nocase"))});
    check(LogicalPlanIntegrity::validate_schema_output(*strings, *collated).has_value(),
          "DuckDB collation remains part of schema type identity");
    auto nested = std::make_shared<AttributeReference>("nested", d::LogicalType::STRUCT({{"x", d::LogicalType::INTEGER}}));
    auto structs = std::make_shared<LocalRelation>(LogicalPlan::Attributes{nested});
    auto changed_nested = std::make_shared<OutputFixture>(structs, LogicalPlan::Attributes{
        nested->with_data_type(d::LogicalType::STRUCT({{"x", d::LogicalType::BIGINT}}))});
    check(LogicalPlanIntegrity::validate_schema_output(*structs, *changed_nested).has_value(), "nested native type change fails");
    auto zero_scalar = std::make_shared<ScalarSubquery>(std::make_shared<LocalRelation>(LogicalPlan::Attributes{}));
    auto unsafe = std::make_shared<Project>(Project::ProjectList{std::make_shared<Alias>(zero_scalar, "unsafe")}, dangling);
    check(LogicalPlanIntegrity::validate_no_dangling_references(unsafe).has_value(),
          "canGetOutputAttrs zero-column guard skips unsafe node and continues into children");
    try { LogicalPlanIntegrity::validate_schema_output(*leaf, *unsafe);
          throw std::logic_error("expected unsafe schema accessor error"); }
    catch (const ScalarSubqueryError &) { /* Schema validation does not swallow invalid output errors. */ }
}

} // namespace
int main() {
    try { scalar_contracts(); integrity_contracts(); schema_and_reference_contracts(); std::cout << "Scalar subquery and ExprId integrity contracts passed\n"; return 0; }
    catch (const std::exception &e) { std::cerr << e.what() << '\n'; return 1; }
}
