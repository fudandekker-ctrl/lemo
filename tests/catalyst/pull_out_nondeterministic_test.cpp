#include "cspark/catalyst/analysis/pull_out_nondeterministic.hpp"
#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"
#include "cspark/catalyst/plans/logical/local_relation.hpp"
#include "cspark/catalyst/plans/logical/logical_plan_integrity.hpp"
#include "cspark/catalyst/expressions/scalar_subquery.hpp"
#include "cspark/catalyst/rules/rule_executor.hpp"
#include "cspark/native_planning/catalyst_expression.hpp"
#include <iostream>
namespace {
using namespace cspark::catalyst;
namespace d = duckdb;
using P = LogicalPlan::Ptr;
using E = Expression::Ptr;
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
// Metadata only. There is no C++ RNG, UDF evaluator or partition state.
class RandomFixture final : public NondeterministicExpression<LeafExpression> {
public:
    explicit RandomFixture(int64_t seed) : seed_(seed) {}
    bool nullable() const override { return false; }
    d::LogicalType data_type() const override { return d::LogicalType::DOUBLE; }
    std::string node_name() const override { return "MetadataRandomFixture"; }
    std::string arg_string(size_t) const override { return std::to_string(seed_); }
    std::string code_arguments() const override { return arg_string(0); }
    JsonFields json_fields() const override { return {}; }
protected:
    bool same_parameters(const Expression &e) const override { return seed_ == static_cast<const RandomFixture &>(e).seed_; }
    size_t parameter_hash() const override { return std::hash<int64_t>{}(seed_); }
    Ptr copy_with_children(Children) const override { return std::make_shared<RandomFixture>(seed_); }
private:
    int64_t seed_;
};
class UserFunctionFixture final : public LeafExpression, public UserDefinedExpression {
public:
    explicit UserFunctionFixture(bool deterministic) : deterministic_(deterministic) {}
    const std::string &name() const override { return name_; }
    bool deterministic() const override { return deterministic_; }
    bool nullable() const override { return false; }
    d::LogicalType data_type() const override { return d::LogicalType::DOUBLE; }
    std::string node_name() const override { return "MetadataUserFunctionFixture"; }
    std::string arg_string(size_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    bool same_parameters(const Expression &e) const override { return deterministic_ == static_cast<const UserFunctionFixture &>(e).deterministic_; }
    size_t parameter_hash() const override { return deterministic_; }
    Ptr copy_with_children(Children) const override { return std::make_shared<UserFunctionFixture>(deterministic_); }
private:
    const std::string name_ = "native_udf"; bool deterministic_;
};
class NamedRandom final : public NondeterministicExpression<LeafLike<NamedExpression>> {
public:
    explicit NamedRandom(AttributePtr a) : NondeterministicExpression(Children{}), a_(std::move(a)) {}
    const std::string &name() const override { return a_->name(); }
    ExprId expr_id() const override { return a_->expr_id(); }
    const std::vector<std::string> &qualifier() const override { return a_->qualifier(); }
    AttributePtr to_attribute() const override { return a_; }
    std::shared_ptr<const NamedExpression> new_instance() const override { return std::make_shared<NamedRandom>(a_->with_expr_id(ExprId::new_expr_id())); }
    bool nullable() const override { return a_->nullable(); }
    d::LogicalType data_type() const override { return a_->data_type(); }
    std::string node_name() const override { return "MetadataNamedRandomFixture"; }
    std::string arg_string(size_t) const override { return name(); }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    bool same_parameters(const Expression &e) const override { return a_->fast_equals(*static_cast<const NamedRandom &>(e).a_); }
    size_t parameter_hash() const override { return a_->hash_code(); }
    Ptr copy_with_children(Children) const override { return std::make_shared<NamedRandom>(a_); }
private:
    AttributePtr a_;
};
class UnaryFixture final : public UnaryNode {
public:
    UnaryFixture(P child, Expressions expressions, bool ready = true, bool changed_output = false, bool copy_attributes = false)
        : UnaryNode(std::move(child)), expressions_(std::move(expressions)), ready_(ready), changed_(changed_output), copies_(copy_attributes) {}
    bool resolved() const override { return ready_; }
    Attributes output() const override {
        auto attrs = child()->output();
        if (changed_ && !attrs.empty()) attrs[0] = attrs[0]->with_name("different");
        if (copies_) for (auto &a : attrs) a = a->with_name(a->name());
        return attrs;
    }
    std::string node_name() const override { return "NondeterministicUnaryFixture"; }
    std::string arg_string(size_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    Expressions expression_arguments() const override { return expressions_; }
    P copy_with_expressions(Expressions e) const override { return std::make_shared<UnaryFixture>(child(), std::move(e), ready_, changed_, copies_); }
    P copy_with_children(Children c) const override { return std::make_shared<UnaryFixture>(c.at(0), expressions_, ready_, changed_, copies_); }
    bool same_parameters(const LogicalPlan &p) const override {
        const auto &other = static_cast<const UnaryFixture &>(p);
        if (ready_ != other.ready_ || changed_ != other.changed_ || copies_ != other.copies_ || expressions_.size() != other.expressions_.size()) return false;
        for (size_t i = 0; i < expressions_.size(); ++i) if (!expressions_[i]->fast_equals(*other.expressions_[i])) return false;
        return true;
    }
    size_t parameter_hash() const override { size_t h = ready_ ^ (changed_ << 1) ^ (copies_ << 2); for (const auto &e : expressions_) h ^= e->hash_code(); return h; }
private:
    Expressions expressions_; bool ready_, changed_, copies_;
};
class UdtfFixture final : public UserDefinedGenerator {
public:
    const std::string &name() const override { return name_; }
    const Children &children() const override { return children_; }
    bool deterministic() const override { return false; }
    d::LogicalType element_schema() const override { return d::LogicalType::STRUCT({}); }
    std::string node_name() const override { return "MetadataDedicatedUdtfFixture"; }
    std::string arg_string(size_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    bool same_parameters(const Expression &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
    Ptr copy_with_children(Children) const override { return std::make_shared<UdtfFixture>(); }
private:
    Children children_; const std::string name_ = "native_udtf";
};
struct Hint final : AggregateHint {};
class ExecutorFixture final : public RuleExecutor<LogicalPlan> {
protected:
    std::string name() const override { return "NondeterministicResolutionFixture"; }
    std::vector<Batch> batches() const override { return {{"PullOutNondeterministic", fixed_point(10, true), {std::make_shared<PullOutNondeterministic>()}}}; }
};
void rule_contracts(cspark::CatalystExpressionCompiler &compiler) {
    PullOutNondeterministic rule;
    auto a = std::make_shared<AttributeReference>("a", d::LogicalType::INTEGER);
    auto b = std::make_shared<AttributeReference>("b", d::LogicalType::INTEGER);
    auto leaf = std::make_shared<LocalRelation>(LogicalPlan::Attributes{a, b});
    auto random = std::make_shared<RandomFixture>(10);
    auto same_random = std::make_shared<RandomFixture>(10);
    check(!random->deterministic() && !random->foldable() && random->fast_equals(*same_random) && !random->semantic_equals(*same_random),
          "source structural identity for nondeterministic metadata differs from semantic equality");
    auto condition = compiler.bind_comparison(std::make_shared<GreaterThan>(random, std::make_shared<Literal>(d::Value::DOUBLE(1))));
    auto filter = std::make_shared<Filter>(condition, leaf);
    check(rule.apply(filter) == filter, "source no-op on filter");
    auto direct_project = std::make_shared<Project>(Project::ProjectList{std::make_shared<Alias>(random, "rnd")}, leaf);
    check(rule.apply(direct_project) == direct_project, "source project is already the evaluation location");
    auto order = compiler.bind_order(std::make_shared<SortOrder>(random, SortDirection::ascending()));
    auto sort = std::make_shared<Sort>(SortOrder::Ordering{order}, true, leaf);
    const TreeNodeTag<int64_t> source_tag{"nondeterministic_source"};
    sort->set_tag_value(source_tag, int64_t(7));
    auto pulled = std::dynamic_pointer_cast<const Project>(rule.apply(sort));
    auto new_sort = pulled ? std::dynamic_pointer_cast<const Sort>(pulled->child()) : nullptr;
    auto inner = new_sort ? std::dynamic_pointer_cast<const Project>(new_sort->child()) : nullptr;
    check(pulled && new_sort && inner && inner->project_list().size() == 3 && pulled->output().size() == 2 && new_sort->global(),
          "source sort shape is outer Project -> Sort -> inner Project");
    check(pulled->get_tag_value(source_tag) == 7, "AnalysisHelper copies source plan tags to replacement");
    auto slot = inner->project_list()[2]->to_attribute();
    check(new_sort->order()[0]->child()->fast_equals(*slot) && inner->project_list()[2]->name() == "_nondeterministic",
          "sort references the extracted named slot and hides it at the parent output");
    check(rule.apply(pulled)->fast_equals(*pulled) && ExecutorFixture().execute(sort)->same_result(*pulled), "source rule reaches fixed point through actual RuleExecutor");
    auto hint = std::make_shared<Hint>();
    auto output = std::make_shared<Alias>(same_random, "rnd");
    auto aggregate = std::make_shared<Aggregate>(Expression::Children{random}, Aggregate::AggregateList{output}, leaf, hint);
    auto extracted = std::dynamic_pointer_cast<const Aggregate>(rule.apply(aggregate));
    auto agg_child = extracted ? std::dynamic_pointer_cast<const Project>(extracted->child()) : nullptr;
    auto output_alias = extracted ? std::dynamic_pointer_cast<const Alias>(extracted->aggregate_expressions()[0]) : nullptr;
    check(extracted && agg_child && agg_child->project_list().size() == 3 && extracted->hint() == hint && output_alias && output_alias->expr_id() == output->expr_id(),
          "grouping extraction keeps aggregate outputs and hints and has no outer Project");
    check(extracted->grouping_expressions()[0]->fast_equals(*output_alias->child()), "structurally equal nondeterministic grouping and output reuse one slot");
    auto types = [&](const d::LogicalType &type) { return compiler.check_grouping_type(type); };
    check(!LogicalPlanIntegrity::validate_optimized_plan(aggregate, extracted, false, types), "extracted aggregate passes real full structural validation");
    auto duplicate = std::make_shared<UnaryFixture>(leaf, Expression::Children{random, same_random}, true, false, true);
    auto duplicate_outer = std::dynamic_pointer_cast<const Project>(rule.apply(duplicate));
    auto duplicate_node = duplicate_outer ? std::dynamic_pointer_cast<const UnaryFixture>(duplicate_outer->child()) : nullptr;
    auto duplicate_inner = duplicate_node ? std::dynamic_pointer_cast<const Project>(duplicate_node->child()) : nullptr;
    check(duplicate_inner && duplicate_inner->project_list().size() == 3 && duplicate_node->expressions()[0]->fast_equals(*duplicate_node->expressions()[1]),
          "native attribute copies compare structurally and repeated roots share final map slot");
    auto named = std::make_shared<NamedRandom>(std::make_shared<AttributeReference>("named", d::LogicalType::DOUBLE));
    auto named_plan = std::make_shared<UnaryFixture>(leaf, Expression::Children{named});
    auto named_outer = std::dynamic_pointer_cast<const Project>(rule.apply(named_plan));
    auto named_node = std::dynamic_pointer_cast<const UnaryFixture>(named_outer->child());
    auto named_inner = std::dynamic_pointer_cast<const Project>(named_node->child());
    check(named_inner->project_list()[2] == named && std::dynamic_pointer_cast<const Attribute>(named_node->expressions()[0])->expr_id() == named->expr_id(),
          "named nondeterministic expression preserves its original output identity");
    auto udf = std::make_shared<UserFunctionFixture>(false);
    auto udf_plan = std::make_shared<UnaryFixture>(leaf, Expression::Children{udf});
    check(std::dynamic_pointer_cast<const Project>(rule.apply(udf_plan)) != nullptr, "nondeterministic UDF is collected without Nondeterministic trait");
    auto deterministic_udf = std::make_shared<UnaryFixture>(leaf, Expression::Children{std::make_shared<UserFunctionFixture>(true)});
    check(rule.apply(deterministic_udf) == deterministic_udf, "deterministic UDF is not extracted");
    auto unresolved = std::make_shared<UnaryFixture>(leaf, Expression::Children{random}, false);
    auto changed = std::make_shared<UnaryFixture>(leaf, Expression::Children{random}, true, true);
    check(rule.apply(unresolved) == unresolved && rule.apply(changed) == changed, "unresolved or output-changing unary nodes are skipped");
    check(!rule.apply_locally(changed) && rule.apply_locally(unresolved).value() == unresolved,
          "source partial-function undefined and matched-identity cases remain distinct");
    auto unresolved_parent = std::make_shared<UnaryFixture>(sort, Expression::Children{}, false);
    auto unresolved_after = std::dynamic_pointer_cast<const UnaryFixture>(rule.apply(unresolved_parent));
    check(unresolved_after && !unresolved_after->resolved() && std::dynamic_pointer_cast<const Project>(unresolved_after->child()),
          "unresolved local skip does not skip resolved ordinary children");
    auto scalar = std::make_shared<ScalarSubquery>(sort);
    auto subquery_scope = std::make_shared<Project>(Project::ProjectList{std::make_shared<Alias>(scalar, "scalar")}, std::make_shared<OneRowRelation>());
    check(rule.apply(subquery_scope) == subquery_scope && scalar->plan() == sort,
          "resolveOperatorsUp does not enter expression-held subquery plans");
    auto metrics = std::make_shared<CollectMetrics>("event", CollectMetrics::Metrics{std::make_shared<Alias>(random, "metric")}, leaf, 0);
    check(rule.apply(metrics) == metrics, "source CollectMetrics exemption");
    auto udtf = std::make_shared<Generate>(std::make_shared<UdtfFixture>(), std::vector<int32_t>{}, false, std::nullopt, LogicalPlan::Attributes{}, leaf);
    check(udtf->resolved() && rule.apply(udtf) == udtf, "dedicated native UDTF skip precedes same-output unary rewrite");
    auto subquery = std::make_shared<ScalarSubquery>(sort);
    auto outer = std::make_shared<Project>(Project::ProjectList{std::make_shared<Alias>(subquery, "s")}, leaf);
    check(rule.apply(outer) == outer && subquery->plan() == sort, "source ordinary operator traversal does not enter embedded subquery plans");
    auto analyzed = std::make_shared<UnaryFixture>(leaf, Expression::Children{random}); analyzed->set_analyzed();
    check(rule.apply(analyzed) == analyzed, "analyzed plan scope is skipped by source AnalysisHelper traversal");
}
} // namespace
int main() {
    try { d::DuckDB db(nullptr); d::Connection connection(db); cspark::CatalystExpressionCompiler compiler(connection, AttributeSeq({}));
          auto native = cspark::bind_native_scalar(connection, "main", "random", {});
          const auto facts = cspark::native_expression_properties(*native);
          check(facts.volatile_expression && !facts.foldable, "native random property evidence does not evaluate the function");
          rule_contracts(compiler); std::cout << "Nondeterministic extraction source contracts passed\n"; return 0; }
    catch (const std::exception &e) { std::cerr << e.what() << '\n'; return 1; }
}
