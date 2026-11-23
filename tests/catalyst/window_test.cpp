#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"
#include "cspark/catalyst/plans/logical/local_relation.hpp"
#include "cspark/catalyst/optimizer/propagate_empty_relation.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include "cspark/catalyst/expressions/null_expressions.hpp"
#include "cspark/native_planning/catalyst_expression.hpp"
#include <iostream>
namespace {
using namespace cspark::catalyst;
namespace d = duckdb;
void check(bool v, const char *message) { if (!v) throw std::runtime_error(message); }
template<class F> void rejects(F f) {
    try { f(); } catch (const std::invalid_argument &) { return; }
    throw std::runtime_error("expected Window field rejection");
}
class Source final : public LeafNode {
public:
    explicit Source(AttributePtr attr, int64_t rows = 100, int64_t partitions = 34, BigInt bytes = 1200)
        : attr_(std::move(attr)), rows_(rows), partitions_(partitions), bytes_(std::move(bytes)) {}
    Attributes output() const override { return {attr_}; }
    Attributes metadata_output() const override { return {attr_}; }
    std::optional<int64_t> max_rows() const override { return rows_; }
    std::optional<int64_t> max_rows_per_partition() const override { return partitions_; }
    Statistics compute_stats(const StatisticsOptions &) const override { return Statistics(bytes_, BigInt(rows_), {}, true); }
    DistinctKeys distinct_keys(const DistinctKeyOptions &) const override { return {ExpressionSet({attr_})}; }
    ExpressionSet constraints(const ConstraintOptions &) const override { return ExpressionSet({std::make_shared<IsNotNull>(attr_)}); }
    SortOrder::Ordering output_ordering() const override { return {std::make_shared<SortOrder>(attr_, SortDirection::ascending())}; }
    std::string node_name() const override { return "WindowSourceFixture"; }
    std::string arg_string(size_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_expressions(Expressions) const override { return copy_with_children({}); }
    Ptr copy_with_children(Children) const override { return std::make_shared<Source>(attr_, rows_, partitions_, bytes_); }
    bool same_parameters(const LogicalPlan &p) const override {
        const auto &s = static_cast<const Source &>(p);
        return attr_->fast_equals(*s.attr_) && rows_ == s.rows_ && partitions_ == s.partitions_ && bytes_ == s.bytes_;
    }
    size_t parameter_hash() const override { return attr_->hash_code(); }
private:
    const AttributePtr attr_;
    const int64_t rows_, partitions_;
    const BigInt bytes_;
};
struct Hint final : WindowHint {};
void node_contracts() {
    auto a = std::make_shared<AttributeReference>("a", d::LogicalType::INTEGER);
    auto source = std::make_shared<Source>(a);
    // Named-expression fixtures exercise LP fields only. They do not stand in
    // for an implemented WindowExpression/WindowSpecDefinition or its kernel.
    auto result = std::make_shared<Alias>(a, "window_result");
    d::DuckDB db(nullptr); d::Connection connection(db);
    cspark::CatalystExpressionCompiler compiler(connection, AttributeSeq({a}));
    auto order = compiler.bind_order(std::make_shared<SortOrder>(a, SortDirection::descending()));
    auto hint = std::make_shared<Hint>();
    auto window = std::make_shared<Window>(Window::WindowExpressions{result}, Expression::Children{a},
                                         SortOrder::Ordering{order}, source, hint);
    const auto output = window->output();
    check(output.size() == 2 && output[0] == a && output[1]->expr_id() == result->expr_id(), "window outputs append named results after child columns");
    check(window->window_output_set() == AttributeSet(result->to_attribute()) &&
          window->produced_attributes() == window->window_output_set(), "only window outputs are produced here");
    check(window->references() == AttributeSet(a) && window->missing_input().empty(), "window/partition/order input references");
    check(window->expressions().size() == 3 && window->expressions()[0] == result && window->expressions()[1] == a &&
          window->expressions()[2] == order, "source Product field order");
    check(window->max_rows() == 100 && window->max_rows_per_partition() == 100,
          "only total child bound is overridden; partition default is total");
    check(window->metadata_output() == source->metadata_output() && window->output_ordering().empty(),
          "logical Window retains metadata, not the child's ordering guarantee");
    check(window->has_own_pattern(TreePattern::WINDOW) && window->resolved(), "window intrinsic pattern and generic LP resolution");
    check(window->distinct_keys({}) == source->distinct_keys({}) && window->constraints({}) == source->constraints({}),
          "source unary constraints and distinct-key visitor preserve child facts");
    auto child2 = std::make_shared<Source>(a, 10, 2);
    auto copied = std::dynamic_pointer_cast<const Window>(window->with_new_children({child2}));
    check(copied && copied->hint() == hint && copied->window_expressions()[0] == result && copied->partition_spec()[0] == a &&
          copied->order_spec()[0] == order && copied->max_rows() == 10, "child copy retains specs and hint");
    auto clone = std::dynamic_pointer_cast<const Window>(window->clone());
    check(clone && clone->fast_equals(*window) && clone->hash_code() == window->hash_code() && clone->hint() == hint,
          "deep tree copy retains structural and hint identity");
    auto other_result = std::make_shared<Alias>(a, "other_name");
    auto renamed = std::make_shared<Window>(Window::WindowExpressions{other_result}, Expression::Children{a},
                                          SortOrder::Ordering{order}, source, hint);
    check(!window->fast_equals(*renamed) && window->same_result(*renamed), "window result name and fresh ExprId normalize canonically");
    auto mapped = std::dynamic_pointer_cast<const Window>(window->map_expressions([&](const Expression::Ptr &e) -> Expression::Ptr {
        return e == result ? other_result : e;
    }));
    check(mapped && mapped->window_expressions()[0] == other_result && mapped->partition_spec()[0] == a &&
          mapped->order_spec()[0] == order && mapped->hint() == hint, "expression copy preserves source field boundaries");
    rejects([&] { window->map_expressions([&](const Expression::Ptr &e) -> Expression::Ptr {
        return e == result ? std::make_shared<Literal>(d::Value::INTEGER(1)) : e;
    }); });
    rejects([&] { window->map_expressions([&](const Expression::Ptr &e) -> Expression::Ptr { return e == order ? a : e; }); });
    check(window->arg_string(0) == "[...],[...],[...]", "bounded spec diagnostics");
    auto empty_specs = std::make_shared<Window>(Window::WindowExpressions{}, Expression::Children{}, SortOrder::Ordering{}, source);
    check(empty_specs->output() == source->output() && empty_specs->produced_attributes().empty(), "empty source Window description remains representable");
}
void statistics_and_empty() {
    auto a = std::make_shared<AttributeReference>("a", d::LogicalType::INTEGER);
    auto result = std::make_shared<Alias>(a, "w");
    auto source = std::make_shared<Source>(a);
    d::DuckDB db(nullptr); d::Connection connection(db);
    cspark::CatalystExpressionCompiler compiler(connection, AttributeSeq({a}));
    auto window = std::make_shared<Window>(Window::WindowExpressions{result}, Expression::Children{a}, SortOrder::Ordering{}, source);
    auto stats = window->stats({});
    check(stats.size_in_bytes == 1600 && !stats.row_count && stats.attribute_stats.size() == 0 && !stats.is_runtime,
          "source unary width scaling discards unestimated row/column/runtime facts");
    window->invalidate_stats_cache(); StatisticsOptions cbo; cbo.cbo_enabled = true;
    check(window->stats(cbo).size_in_bytes == 1600, "CBO Window uses source size-only fallback");
    auto zero = std::make_shared<Source>(a, 0, 0, 0);
    auto zero_window = std::make_shared<Window>(Window::WindowExpressions{result}, Expression::Children{}, SortOrder::Ordering{}, zero);
    check(zero_window->stats({}).size_in_bytes == 1 && PropagateEmptyRelation().apply(zero_window) == zero_window,
          "zero estimated bytes get source minimum one, not a LocalRelation emptiness proof");
    for (bool streaming : {false, true}) {
        auto empty = std::make_shared<LocalRelation>(LogicalPlan::Attributes{a}, nullptr, streaming);
        auto w = std::make_shared<Window>(Window::WindowExpressions{result}, Expression::Children{a},
                                        SortOrder::Ordering{compiler.bind_order(std::make_shared<SortOrder>(a, SortDirection::ascending()))}, empty);
        auto propagated = std::dynamic_pointer_cast<const LocalRelation>(PropagateEmptyRelation().apply(w));
        check(propagated && propagated->max_rows() == 0 && propagated->is_streaming() == streaming && propagated->output().size() == 2 &&
              propagated->output()[1]->expr_id() == result->expr_id(), "SPARK-39449 empty Window retains all output identities and source stream marker");
    }
}
} // namespace
int main() {
    try { node_contracts(); statistics_and_empty(); std::cout << "Window LP contracts passed\n"; return 0; }
    catch (const std::exception &e) { std::cerr << e.what() << '\n'; return 1; }
}
