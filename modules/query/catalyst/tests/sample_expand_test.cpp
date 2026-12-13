#include "gtest_runner.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include "lemo/catalyst/optimizer/propagate_empty_relation.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/expressions/null_expressions.hpp"
#include "lemo/execution/planning_heap.hpp"
#include <cmath>
#include <iostream>
namespace {
using namespace lemo::catalyst;
namespace d = duckdb;
template<class T,class... Args> auto make(Args&&... args) {
    auto access=CurrentAccess::get();
    return NodeFactory<T>::make(access,std::forward<Args>(args)...);
}
template<class T,class U> auto as(PlanningBorrow<U> value) {
    auto access=CurrentAccess::get();
    return access.cast<const T>(value);
}
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
template<class F> void rejects(F f) {
    try { f(); } catch (const std::invalid_argument &) { return; }
    throw std::runtime_error("expected sampling fraction rejection");
}
class Source final : public LeafNode {
private:
    using Values=std::tuple<Attributes,std::optional<int64_t>,std::optional<int64_t>,QualifiedNative<BigInt>>;
    using Stored=FieldCodec<Values>::Stored;
    struct GCArgs { PreparedOrigin origin; PreparedChildren children; std::tuple<Stored> fields; };
    friend struct NodeFactory<Source>;
    static GCArgs prepare(PlanningOwnerAccess &access,Attributes attrs,std::optional<int64_t> total,
        std::optional<int64_t> part,BigInt bytes=1200) {
        return {capture_origin(),prepare_children(access,{}),
            {FieldCodec<Values>::store(access,Values(std::move(attrs),total,part,qualify_native(std::move(bytes))))}};
    }
    Values values() const { auto access=CurrentAccess::get();return FieldRead<Stored>::read(access,fields_.get<0>()); }
    Attributes attrs() const { return std::get<0>(values()); }
    std::optional<int64_t> total() const { return std::get<1>(values()); }
    std::optional<int64_t> part() const { return std::get<2>(values()); }
    BigInt bytes() const { return std::get<3>(values()).get(); }
public:
    Source(PlanningOwnerAccess &access,GCArgs &&args) noexcept
        : LeafNode(access,std::move(args.origin),std::move(args.children)),fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *visitor) const override { LeafNode::Trace(visitor);fields_.Trace(visitor); }
    Attributes output() const override { return attrs(); }
    Attributes metadata_output() const override { return attrs(); }
    std::optional<int64_t> max_rows() const override { return total(); }
    std::optional<int64_t> max_rows_per_partition() const override { return part(); }
    Statistics compute_stats(const StatisticsOptions &) const override { return Statistics(bytes(), BigInt(100), {}, true); }
    DistinctKeys distinct_keys(const DistinctKeyOptions &) const override { return {ExpressionSet({attrs()[0]})}; }
    ExpressionSet constraints(const ConstraintOptions &) const override { return ExpressionSet({make<IsNotNull>(attrs()[0])}); }
    std::string node_name() const override { return "SampleExpandSourceFixture"; }
    std::string arg_string(int32_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_expressions(Expressions) const override { return copy_with_children({}); }
    Ptr copy_with_children(Children) const override { return make<Source>(attrs(), total(), part(), bytes()); }
    bool same_parameters(const LogicalPlan &node) const override {
        const auto &p = static_cast<const Source &>(node);
        return attrs() == p.attrs() && total() == p.total() && part() == p.part() && bytes() == p.bytes();
    }
    size_t parameter_hash() const override { return attrs().size(); }
private:
    PlanningFields<Stored> fields_;
};
void sample_contracts() {
    auto a = make<AttributeReference>("a", d::LogicalType::INTEGER);
    auto source = make<Source>(LogicalPlan::Attributes{a}, 200, 68);
    auto sample = make<Sample>(0.1, 0.9, false, 42, source);
    check(sample->max_rows() == 200 && sample->max_rows_per_partition() == 68, "source bounds do not scale by ratio");
    check(sample->output() == source->output() && sample->metadata_output() == source->metadata_output() &&
          sample->expressions().empty() && sample->output_ordering().empty(), "Sample source output, metadata and expression fields");
    check(sample->distinct_keys({}) == source->distinct_keys({}) && sample->constraints({}) == source->constraints({}),
          "without replacement preserves keys and unary constraints");
    auto replacement = make<Sample>(0, 3.5, true, -1, source);
    check(!replacement->max_rows() && !replacement->max_rows_per_partition() && replacement->distinct_keys({}).empty(),
          "replacement may exceed input bounds and repeat unique rows");
    auto negative = make<Sample>(-2, -1.5, false, 0, source); // Source validates only the difference.
    auto epsilon = make<Sample>(0, -0.5e-6, false, 0, source);
    auto high = make<Sample>(0, 1 + 0.5e-6, false, 0, source);
    auto infinite = make<Sample>(0, std::numeric_limits<double>::infinity(), true, 0, source);
    check(infinite->to_json().find("\"Infinity\"") != std::string::npos,
          "accepted infinite sample bound has valid diagnostic JSON representation");
    rejects([&] { (void)make<Sample>(0, -2e-6, true, 0, source); });
    rejects([&] { (void)make<Sample>(0, 1 + 2e-6, false, 0, source); });
    rejects([&] { (void)make<Sample>(0, std::numeric_limits<double>::quiet_NaN(), true, 0, source); });
    rejects([&] { (void)make<Sample>(0, std::numeric_limits<double>::infinity(), false, 0, source); });
    auto changed_child = make<Source>(LogicalPlan::Attributes{a}, 10, 3);
    auto copied = as<Sample>(sample->with_new_children({changed_child}));
    check(copied && copied->lower_bound() == 0.1 && copied->upper_bound() == 0.9 && copied->seed() == 42 &&
          !copied->with_replacement() && copied->max_rows_per_partition() == 3, "child replacement retains all Sample constructor fields");
    check(sample->clone()->fast_equals(*sample) && sample->clone()->hash_code() == sample->hash_code(), "Sample clone and structural hash");
    auto plus_zero = make<Sample>(0.0, 0.0, false, 1, source);
    auto minus_zero = make<Sample>(-0.0, 0.0, false, 1, source);
    check(plus_zero->fast_equals(*minus_zero) && plus_zero->hash_code() == minus_zero->hash_code(), "signed zero equality/hash contract");
    auto empty = make<LocalRelation>(LogicalPlan::Attributes{a});
    auto sampled_empty = make<Sample>(0, 1, true, 1, empty);
    check(bool(as<LocalRelation>(make<PropagateEmptyRelation>()->apply(sampled_empty))), "Sample participates in empty propagation");
}
void expand_contracts() {
    auto a = make<AttributeReference>("a", d::LogicalType::INTEGER, false);
    auto b = make<AttributeReference>("b", d::LogicalType::INTEGER);
    auto na = a->with_nullability(true);
    auto source = make<Source>(LogicalPlan::Attributes{a}, 100, 34);
    Expand::Projections projections{{a, make<Literal>(d::Value::INTEGER(1))}, {a, a}};
    auto expand = make<Expand>(projections, LogicalPlan::Attributes{na, b}, source);
    check(expand->max_rows() == 200 && expand->max_rows_per_partition() == 68, "LogicalPlanSuite two-projection bounds");
    check(expand->references() == AttributeSet(a) && expand->missing_input().empty(), "Expand references only projection expressions");
    auto invalid_reference = make<Expand>(Expand::Projections{{b}}, LogicalPlan::Attributes{b}, source);
    check(invalid_reference->missing_input().contains(*b), "produced output identity cannot hide an invalid projection input");
    check(expand->produced_attributes().contains(*na) && expand->produced_attributes().contains(*b),
          "output diff is structural: nullability variant of input still produced");
    check(expand->metadata_output().empty() && expand->constraints({}).empty() && expand->distinct_keys({}).empty(),
          "Expand clears metadata, constraints and distinct-key guarantees");
    check(expand->expressions().size() == 6, "nested projections and output fields participate in expression mapping");
    auto duplicate = make<Expand>(Expand::Projections{{a, a}}, LogicalPlan::Attributes{a, a}, source);
    check(duplicate->produced_attributes().contains(*a), "Seq.diff consumes each structurally equal child occurrence once");
    auto fresh = make<AttributeReference>("new", d::LogicalType::INTEGER);
    auto mapped = as<Expand>(expand->map_expressions([&](const Expression::Ptr &e) -> Expression::Ptr {
        if (e == b) return fresh; return e;
    }));
    check(mapped && mapped->projections().size() == 2 && mapped->output()[1] == fresh && mapped->child() == source,
          "output expression mapping retains projection shape and child");
    auto ragged = make<Expand>(Expand::Projections{{a}, {}, {a, a}}, LogicalPlan::Attributes{b}, source);
    auto ragged_copy = as<Expand>(ragged->clone());
    check(ragged_copy->projections()[0].size() == 1 && ragged_copy->projections()[1].empty() &&
          ragged_copy->projections()[2].size() == 2 && ragged_copy->fast_equals(*ragged), "source pre-analysis ragged shape survives copy");
    auto huge = make<Source>(LogicalPlan::Attributes{a}, std::numeric_limits<int64_t>::max(), 1);
    auto overflow = make<Expand>(projections, LogicalPlan::Attributes{na, b}, huge);
    check(!overflow->max_rows() && overflow->max_rows_per_partition() == 2, "total overflow does not erase valid partition bound");
    auto fallback = make<Expand>(projections, LogicalPlan::Attributes{na, b},
        make<Source>(LogicalPlan::Attributes{a}, 5, std::nullopt));
    check(fallback->max_rows_per_partition() == 10, "partition bound falls back to total when unknown");
    auto no_projection = make<Expand>(Expand::Projections{}, LogicalPlan::Attributes{b}, source);
    check(no_projection->max_rows() == 0, "zero projections retain source known-zero bound");
    check(expand->arg_string(1).find("...") != std::string::npos && expand->arg_string(0) == "[...]",
          "projection diagnostics honor outer and inner field budgets");
    auto stats = expand->stats({});
    check(stats.size_in_bytes == 3200 && !stats.row_count && stats.attribute_stats.size() == 0 && !stats.is_runtime,
          "source integer row-width ratio, projection multiplicity, no copied runtime/row/column stats");
    expand->invalidate_stats_cache(); StatisticsOptions cbo; cbo.cbo_enabled = true;
    check(expand->stats(cbo).size_in_bytes == 3200, "CBO Expand delegates to the same source size-only branch");
    check(no_projection->stats({}).size_in_bytes == 0, "zero projections applied after source unary minimum-one floor");
    auto empty = make<LocalRelation>(LogicalPlan::Attributes{a}, nullptr, true);
    auto expanded_empty = make<Expand>(projections, LogicalPlan::Attributes{na, b}, empty);
    auto propagated = as<LocalRelation>(make<PropagateEmptyRelation>()->apply(expanded_empty));
    check(propagated && propagated->max_rows() == 0 && propagated->is_streaming() && propagated->output() == expanded_empty->output(),
          "source SPARK-37689 empty Expand propagation retains output and streaming marker");
}
} // namespace

TEST(CatalystSampleExpand, SampleContracts) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](PlanningOwnerAccess &) { sample_contracts(); });
    host.close();
}

TEST(CatalystSampleExpand, ExpandContracts) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](PlanningOwnerAccess &) { expand_contracts(); });
    host.close();
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
