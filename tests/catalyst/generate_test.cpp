#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"
#include "cspark/catalyst/plans/logical/local_relation.hpp"
#include "cspark/catalyst/analysis/unresolved_attribute.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include "cspark/catalyst/expressions/generators.hpp"
#include "cspark/catalyst/optimizer/propagate_empty_relation.hpp"
#include <atomic>
#include <iostream>
namespace {
using namespace cspark::catalyst;
namespace d = duckdb;
void check(bool v, const char *message) { if (!v) throw std::runtime_error(message); }
template<class F> void rejects(F f) {
    try { f(); } catch (const std::invalid_argument &) { return; }
    throw std::runtime_error("expected Generate field rejection");
}
class Source final : public LeafNode {
public:
    explicit Source(Attributes attrs) : attrs_(std::move(attrs)) {}
    Attributes output() const override { return attrs_; }
    std::optional<int64_t> max_rows() const override { return 1; }
    Statistics compute_stats(const StatisticsOptions &) const override { return Statistics(100, BigInt(1), {}, true); }
    DistinctKeys distinct_keys(const DistinctKeyOptions &) const override { return {ExpressionSet({attrs_[0]})}; }
    std::string node_name() const override { return "GenerateSourceFixture"; }
    std::string arg_string(size_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_expressions(Expressions) const override { return copy_with_children({}); }
    Ptr copy_with_children(Children) const override { return std::make_shared<Source>(attrs_); }
    bool same_parameters(const LogicalPlan &p) const override { return attrs_ == static_cast<const Source &>(p).attrs_; }
    size_t parameter_hash() const override { return attrs_.size(); }
private:
    const Attributes attrs_;
};
// Planning metadata only: this fixture has no row-producing/close kernel and
// is not an Explode implementation or an executable UDTF.
class GeneratorProbe final : public Generator {
public:
    GeneratorProbe(Ptr input, d::LogicalType schema, bool ready = true, bool broken_schema = false,
                   std::shared_ptr<std::atomic<int>> reads = std::make_shared<std::atomic<int>>(0))
        : children_{std::move(input)}, schema_(std::move(schema)), ready_(ready), broken_(broken_schema), reads_(std::move(reads)) {}
    const Children &children() const override { return children_; }
    bool resolved() const override { return ready_ && Expression::resolved(); }
    d::LogicalType element_schema() const override {
        ++*reads_;
        if (broken_) throw std::runtime_error("generator schema not bound");
        return schema_;
    }
    std::string node_name() const override { return "GeneratorSchemaFixture"; }
    std::string arg_string(size_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    Ptr copy_with_children(Children c) const override { return std::make_shared<GeneratorProbe>(c.at(0), schema_, ready_, broken_, reads_); }
    bool same_parameters(const Expression &p) const override {
        const auto &g = static_cast<const GeneratorProbe &>(p);
        return ready_ == g.ready_ && broken_ == g.broken_ && schema_.EqualsIncludingCollation(g.schema_);
    }
    size_t parameter_hash() const override { return schema_.Hash() ^ ready_ ^ (broken_ << 1); }
private:
    const Children children_;
    const d::LogicalType schema_;
    const bool ready_, broken_;
    const std::shared_ptr<std::atomic<int>> reads_;
};
void contracts() {
    auto a = std::make_shared<AttributeReference>("a", d::LogicalType::INTEGER);
    auto b = std::make_shared<AttributeReference>("b", d::LogicalType::INTEGER);
    auto g = std::make_shared<AttributeReference>("generated", d::LogicalType::INTEGER, false, Metadata{},
        ExprId::new_expr_id(), std::vector<std::string>{"old", "qualifier"});
    auto source = std::make_shared<Source>(LogicalPlan::Attributes{a, b});
    auto reads = std::make_shared<std::atomic<int>>(0);
    auto generator = std::make_shared<GeneratorProbe>(a, d::LogicalType::STRUCT({{"col", d::LogicalType::INTEGER}}), true, false, reads);
    auto plan = std::make_shared<Generate>(generator, std::vector<int32_t>{0, 0, -1, 99}, true,
        std::optional<std::string>{"new"}, LogicalPlan::Attributes{g}, source);
    check(plan->required_child_output() == LogicalPlan::Attributes{b} && plan->required_child_output() == LogicalPlan::Attributes{b},
          "duplicate/negative/out-of-range indexes follow source set membership");
    auto output = plan->output();
    check(output.size() == 2 && output[0] == b && output[1]->expr_id() == g->expr_id() && output[1]->nullable() &&
          output[1]->qualifier() == std::vector<std::string>{"new"}, "outer nullability and qualifier replace old qualifier");
    check(!g->nullable() && g->qualifier() == std::vector<std::string>({"old", "qualifier"}), "stored generator output remains unchanged");
    check(plan->produced_attributes().contains(*g) && !plan->produced_attributes().iterator()[0]->nullable(),
          "producedAttributes uses unmodified generatorOutput");
    check(plan->references().contains(*a) && plan->missing_input().empty() && plan->input_set().contains(*a),
          "unrequired output column remains available to generator input references");
    check(plan->expressions().size() == 2 && plan->expressions()[0] == generator && plan->expressions()[1] == g,
          "source expression fields are generator followed by generatorOutput");
    check(plan->has_own_pattern(TreePattern::GENERATE) && plan->resolved() && plan->resolved() && *reads == 1,
          "Generate pattern and first successful lazy resolution");
    check(!plan->max_rows() && !plan->max_rows_per_partition() && plan->distinct_keys({}).empty(),
          "generator expansion does not inherit child row bound or unique keys");
    auto no_qualifier = std::make_shared<Generate>(generator, std::vector<int32_t>{}, false, std::nullopt,
                                                 LogicalPlan::Attributes{g}, source);
    check(no_qualifier->output()[2]->qualifier() == g->qualifier() && !no_qualifier->output()[2]->nullable(),
          "absent qualifier and non-outer preserve generator annotations");
    auto empty_qualifier = std::make_shared<Generate>(generator, std::vector<int32_t>{}, false, std::optional<std::string>{""},
                                                    LogicalPlan::Attributes{g}, source);
    check(empty_qualifier->output()[2]->qualifier() == std::vector<std::string>{""}, "defined empty qualifier differs from None");
    auto clone = std::dynamic_pointer_cast<const Generate>(plan->clone());
    check(clone && clone->fast_equals(*plan) && clone->hash_code() == plan->hash_code() && clone->unrequired_child_index() == plan->unrequired_child_index(),
          "deep copy retains source constructor fields");
    auto child2 = std::make_shared<Source>(LogicalPlan::Attributes{b, a});
    auto copied = std::dynamic_pointer_cast<const Generate>(plan->with_new_children({child2}));
    check(copied && copied->required_child_output() == LogicalPlan::Attributes{a} && copied->generator() == generator && copied->outer() &&
          copied->qualifier() == plan->qualifier(), "child replacement recomputes required outputs and retains generator/specs");
    auto renamed = g->with_name("renamed");
    auto mapped = std::dynamic_pointer_cast<const Generate>(plan->map_expressions([&](const Expression::Ptr &e) -> Expression::Ptr {
        return e == g ? renamed : e;
    }));
    check(mapped && mapped->generator_output()[0] == renamed && mapped->generator() == generator, "output attribute copy retains generator expression");
    rejects([&] { plan->map_expressions([&](const Expression::Ptr &e) -> Expression::Ptr { return e == generator ? a : e; }); });
    rejects([&] { plan->map_expressions([&](const Expression::Ptr &e) -> Expression::Ptr {
        return e == g ? std::make_shared<Alias>(a, "not_attribute") : e;
    }); });
    auto missing = std::make_shared<Generate>(generator, std::vector<int32_t>{}, false, std::nullopt, LogicalPlan::Attributes{}, source);
    check(!missing->resolved(), "element schema arity must match generator output");
    auto wrong_type = std::make_shared<Generate>(generator, std::vector<int32_t>{}, false, std::nullopt,
        LogicalPlan::Attributes{g->with_data_type(d::LogicalType::VARCHAR)}, source);
    check(wrong_type->resolved(), "source resolved guard checks arity, not field type assignment owned by analysis");
    auto unresolved_output = std::make_shared<Generate>(generator, std::vector<int32_t>{}, false, std::nullopt,
        LogicalPlan::Attributes{UnresolvedAttribute::quoted("x")}, source);
    check(!unresolved_output->resolved(), "all generator output attributes must resolve");
    auto never_read = std::make_shared<std::atomic<int>>(0);
    auto unresolved_generator = std::make_shared<GeneratorProbe>(a, d::LogicalType::INTEGER, false, true, never_read);
    check(!std::make_shared<Generate>(unresolved_generator, std::vector<int32_t>{}, false, std::nullopt,
        LogicalPlan::Attributes{g}, source)->resolved() && *never_read == 0, "unresolved generator short-circuits schema access");
    auto unbound_child = std::make_shared<Project>(Project::ProjectList{UnresolvedAttribute::quoted("x")}, source);
    auto schema_guard = std::make_shared<GeneratorProbe>(a, d::LogicalType::INTEGER, true, true, never_read);
    check(!std::make_shared<Generate>(schema_guard, std::vector<int32_t>{}, false, std::nullopt,
        LogicalPlan::Attributes{g}, unbound_child)->resolved() && *never_read == 0, "unresolved child short-circuits schema access");
    auto all_pruned = std::make_shared<Generate>(generator, std::vector<int32_t>{0, 1}, false, std::nullopt,
                                               LogicalPlan::Attributes{g}, source);
    check(all_pruned->required_child_output().empty() && all_pruned->output().size() == 1 &&
          all_pruned->references().contains(*a) && all_pruned->missing_input().empty(),
          "ColumnPruningSuite all-child-output removal still preserves generator input access");
    auto wrong_width = std::make_shared<Generate>(generator, std::vector<int32_t>{}, false, std::nullopt,
                                                LogicalPlan::Attributes{g, g}, source);
    check(!wrong_width->resolved(), "source generator schema/output arity mismatch is unresolved");
    auto invalid_schema = std::make_shared<GeneratorProbe>(a, d::LogicalType::INTEGER);
    auto malformed = std::make_shared<Generate>(invalid_schema, std::vector<int32_t>{}, false, std::nullopt,
        LogicalPlan::Attributes{g}, source);
    bool bad_schema = false;
    try { malformed->resolved(); } catch (const std::logic_error &e) { bad_schema = std::string(e.what()).find("must be STRUCT") != std::string::npos; }
    check(bad_schema, "malformed native generator schema is an explicit contract error");
    auto produced = plan->produced_attributes().iterator().at(0);
    check(!produced->nullable() && produced->qualifier() == g->qualifier(), "producedAttributes uses raw generatorOutput, not qualified/nullable output");
    auto size = plan->stats({});
    check(size.size_in_bytes == 100 && !size.row_count && !size.is_runtime && size.attribute_stats.size() == 0,
          "size-only Generate uses source default, not output row-width scaling");
    plan->invalidate_stats_cache(); StatisticsOptions cbo; cbo.cbo_enabled = true;
    check(plan->stats(cbo).row_count == BigInt(1), "CBO Generate retains source default child-row product estimate");
    auto empty = std::make_shared<LocalRelation>(LogicalPlan::Attributes{a, b});
    auto on_empty = std::make_shared<Generate>(generator, std::vector<int32_t>{}, false, std::nullopt, LogicalPlan::Attributes{g}, empty);
    check(PropagateEmptyRelation().apply(on_empty) == on_empty, "ordinary Generator cannot be erased: close may emit rows");
    auto array_value = std::make_shared<Literal>(d::Value(d::LogicalType::LIST(d::LogicalType::INTEGER)));
    auto real_explode = std::make_shared<Generate>(std::make_shared<Explode>(array_value), std::vector<int32_t>{}, true,
        std::optional<std::string>{"q"}, LogicalPlan::Attributes{g}, empty);
    auto eliminated = std::dynamic_pointer_cast<const LocalRelation>(PropagateEmptyRelation().apply(real_explode));
    check(eliminated && eliminated->output().back()->expr_id() == real_explode->output().back()->expr_id() &&
        eliminated->output().back()->qualifier() == std::vector<std::string>{"q"} && eliminated->output().back()->nullable(),
        "source Generate(Explode) over empty child preserves output identity and outer/qualifier annotations");
    auto pos = std::make_shared<Generate>(std::make_shared<PosExplode>(array_value), std::vector<int32_t>{}, false,
        std::nullopt, LogicalPlan::Attributes{a, g}, empty);
    check(PropagateEmptyRelation().apply(pos) == pos, "source match is Explode, not generic ExplodeBase or all generators");

}
} // namespace
int main() {
    try { contracts(); std::cout << "Generate LP contracts passed\n"; return 0; }
    catch (const std::exception &e) { std::cerr << e.what() << '\n'; return 1; }
}
