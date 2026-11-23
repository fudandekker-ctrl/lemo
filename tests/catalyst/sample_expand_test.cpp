#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"
#include "cspark/catalyst/plans/logical/local_relation.hpp"
#include "cspark/catalyst/optimizer/propagate_empty_relation.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include "cspark/catalyst/expressions/null_expressions.hpp"
#include <cmath>
#include <iostream>
namespace {
using namespace cspark::catalyst;
namespace d = duckdb;
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
template<class F> void rejects(F f) {
    try { f(); } catch (const std::invalid_argument &) { return; }
    throw std::runtime_error("expected sampling fraction rejection");
}
class Source final : public LeafNode {
public:
    Source(Attributes attrs, std::optional<int64_t> total, std::optional<int64_t> part, BigInt bytes = 1200)
        : attrs_(std::move(attrs)), total_(total), part_(part), bytes_(std::move(bytes)) {}
    Attributes output() const override { return attrs_; }
    Attributes metadata_output() const override { return attrs_; }
    std::optional<int64_t> max_rows() const override { return total_; }
    std::optional<int64_t> max_rows_per_partition() const override { return part_; }
    Statistics compute_stats(const StatisticsOptions &) const override { return Statistics(bytes_, BigInt(100), {}, true); }
    DistinctKeys distinct_keys(const DistinctKeyOptions &) const override { return {ExpressionSet({attrs_[0]})}; }
    ExpressionSet constraints(const ConstraintOptions &) const override { return ExpressionSet({std::make_shared<IsNotNull>(attrs_[0])}); }
    std::string node_name() const override { return "SampleExpandSourceFixture"; }
    std::string arg_string(size_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_expressions(Expressions) const override { return copy_with_children({}); }
    Ptr copy_with_children(Children) const override { return std::make_shared<Source>(attrs_, total_, part_, bytes_); }
    bool same_parameters(const LogicalPlan &node) const override {
        const auto &p = static_cast<const Source &>(node);
        return attrs_ == p.attrs_ && total_ == p.total_ && part_ == p.part_ && bytes_ == p.bytes_;
    }
    size_t parameter_hash() const override { return attrs_.size(); }
private:
    const Attributes attrs_;
    const std::optional<int64_t> total_, part_;
    const BigInt bytes_;
};
void sample_contracts() {
    auto a = std::make_shared<AttributeReference>("a", d::LogicalType::INTEGER);
    auto source = std::make_shared<Source>(LogicalPlan::Attributes{a}, 200, 68);
    auto sample = std::make_shared<Sample>(0.1, 0.9, false, 42, source);
    check(sample->max_rows() == 200 && sample->max_rows_per_partition() == 68, "source bounds do not scale by ratio");
    check(sample->output() == source->output() && sample->metadata_output() == source->metadata_output() &&
          sample->expressions().empty() && sample->output_ordering().empty(), "Sample source output, metadata and expression fields");
    check(sample->distinct_keys({}) == source->distinct_keys({}) && sample->constraints({}) == source->constraints({}),
          "without replacement preserves keys and unary constraints");
    auto replacement = std::make_shared<Sample>(0, 3.5, true, -1, source);
    check(!replacement->max_rows() && !replacement->max_rows_per_partition() && replacement->distinct_keys({}).empty(),
          "replacement may exceed input bounds and repeat unique rows");
    Sample negative(-2, -1.5, false, 0, source); // Source validates only the difference.
    Sample epsilon(0, -0.5e-6, false, 0, source);
    Sample high(0, 1 + 0.5e-6, false, 0, source);
    Sample infinite(0, std::numeric_limits<double>::infinity(), true, 0, source);
    check(infinite.to_json().find("\"Infinity\"") != std::string::npos,
          "accepted infinite sample bound has valid diagnostic JSON representation");
    rejects([&] { Sample p(0, -2e-6, true, 0, source); });
    rejects([&] { Sample p(0, 1 + 2e-6, false, 0, source); });
    rejects([&] { Sample p(0, std::numeric_limits<double>::quiet_NaN(), true, 0, source); });
    rejects([&] { Sample p(0, std::numeric_limits<double>::infinity(), false, 0, source); });
    auto changed_child = std::make_shared<Source>(LogicalPlan::Attributes{a}, 10, 3);
    auto copied = std::dynamic_pointer_cast<const Sample>(sample->with_new_children({changed_child}));
    check(copied && copied->lower_bound() == 0.1 && copied->upper_bound() == 0.9 && copied->seed() == 42 &&
          !copied->with_replacement() && copied->max_rows_per_partition() == 3, "child replacement retains all Sample constructor fields");
    check(sample->clone()->fast_equals(*sample) && sample->clone()->hash_code() == sample->hash_code(), "Sample clone and structural hash");
    auto plus_zero = std::make_shared<Sample>(0.0, 0.0, false, 1, source);
    auto minus_zero = std::make_shared<Sample>(-0.0, 0.0, false, 1, source);
    check(plus_zero->fast_equals(*minus_zero) && plus_zero->hash_code() == minus_zero->hash_code(), "signed zero equality/hash contract");
    auto empty = std::make_shared<LocalRelation>(LogicalPlan::Attributes{a});
    auto sampled_empty = std::make_shared<Sample>(0, 1, true, 1, empty);
    check(dynamic_cast<const LocalRelation *>(PropagateEmptyRelation().apply(sampled_empty).get()), "Sample participates in empty propagation");
}
void expand_contracts() {
    auto a = std::make_shared<AttributeReference>("a", d::LogicalType::INTEGER, false);
    auto b = std::make_shared<AttributeReference>("b", d::LogicalType::INTEGER);
    auto na = a->with_nullability(true);
    auto source = std::make_shared<Source>(LogicalPlan::Attributes{a}, 100, 34);
    Expand::Projections projections{{a, std::make_shared<Literal>(d::Value::INTEGER(1))}, {a, a}};
    auto expand = std::make_shared<Expand>(projections, LogicalPlan::Attributes{na, b}, source);
    check(expand->max_rows() == 200 && expand->max_rows_per_partition() == 68, "LogicalPlanSuite two-projection bounds");
    check(expand->references() == AttributeSet(a) && expand->missing_input().empty(), "Expand references only projection expressions");
    auto invalid_reference = std::make_shared<Expand>(Expand::Projections{{b}}, LogicalPlan::Attributes{b}, source);
    check(invalid_reference->missing_input().contains(*b), "produced output identity cannot hide an invalid projection input");
    check(expand->produced_attributes().contains(*na) && expand->produced_attributes().contains(*b),
          "output diff is structural: nullability variant of input still produced");
    check(expand->metadata_output().empty() && expand->constraints({}).empty() && expand->distinct_keys({}).empty(),
          "Expand clears metadata, constraints and distinct-key guarantees");
    check(expand->expressions().size() == 6, "nested projections and output fields participate in expression mapping");
    auto duplicate = std::make_shared<Expand>(Expand::Projections{{a, a}}, LogicalPlan::Attributes{a, a}, source);
    check(duplicate->produced_attributes().contains(*a), "Seq.diff consumes each structurally equal child occurrence once");
    auto fresh = std::make_shared<AttributeReference>("new", d::LogicalType::INTEGER);
    auto mapped = std::dynamic_pointer_cast<const Expand>(expand->map_expressions([&](const Expression::Ptr &e) -> Expression::Ptr {
        if (e == b) return fresh; return e;
    }));
    check(mapped && mapped->projections().size() == 2 && mapped->output()[1] == fresh && mapped->child() == source,
          "output expression mapping retains projection shape and child");
    auto ragged = std::make_shared<Expand>(Expand::Projections{{a}, {}, {a, a}}, LogicalPlan::Attributes{b}, source);
    auto ragged_copy = std::dynamic_pointer_cast<const Expand>(ragged->clone());
    check(ragged_copy->projections()[0].size() == 1 && ragged_copy->projections()[1].empty() &&
          ragged_copy->projections()[2].size() == 2 && ragged_copy->fast_equals(*ragged), "source pre-analysis ragged shape survives copy");
    auto huge = std::make_shared<Source>(LogicalPlan::Attributes{a}, std::numeric_limits<int64_t>::max(), 1);
    auto overflow = std::make_shared<Expand>(projections, LogicalPlan::Attributes{na, b}, huge);
    check(!overflow->max_rows() && overflow->max_rows_per_partition() == 2, "total overflow does not erase valid partition bound");
    auto fallback = std::make_shared<Expand>(projections, LogicalPlan::Attributes{na, b},
        std::make_shared<Source>(LogicalPlan::Attributes{a}, 5, std::nullopt));
    check(fallback->max_rows_per_partition() == 10, "partition bound falls back to total when unknown");
    auto no_projection = std::make_shared<Expand>(Expand::Projections{}, LogicalPlan::Attributes{b}, source);
    check(no_projection->max_rows() == 0, "zero projections retain source known-zero bound");
    check(expand->arg_string(1).find("...") != std::string::npos && expand->arg_string(0) == "[...]",
          "projection diagnostics honor outer and inner field budgets");
    auto stats = expand->stats({});
    check(stats.size_in_bytes == 3200 && !stats.row_count && stats.attribute_stats.size() == 0 && !stats.is_runtime,
          "source integer row-width ratio, projection multiplicity, no copied runtime/row/column stats");
    expand->invalidate_stats_cache(); StatisticsOptions cbo; cbo.cbo_enabled = true;
    check(expand->stats(cbo).size_in_bytes == 3200, "CBO Expand delegates to the same source size-only branch");
    check(no_projection->stats({}).size_in_bytes == 0, "zero projections applied after source unary minimum-one floor");
    auto empty = std::make_shared<LocalRelation>(LogicalPlan::Attributes{a}, nullptr, true);
    auto expanded_empty = std::make_shared<Expand>(projections, LogicalPlan::Attributes{na, b}, empty);
    auto propagated = std::dynamic_pointer_cast<const LocalRelation>(PropagateEmptyRelation().apply(expanded_empty));
    check(propagated && propagated->max_rows() == 0 && propagated->is_streaming() && propagated->output() == expanded_empty->output(),
          "source SPARK-37689 empty Expand propagation retains output and streaming marker");
}
} // namespace
int main() {
    try { sample_contracts(); expand_contracts(); std::cout << "Sample and Expand contracts passed\n"; return 0; }
    catch (const std::exception &e) { std::cerr << e.what() << '\n'; return 1; }
}
