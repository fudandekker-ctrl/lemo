#include "gtest_runner.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include "lemo/catalyst/optimizer/propagate_empty_relation.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/expressions/null_expressions.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include "lemo/execution/planning_heap.hpp"
#include <iostream>
namespace {
using namespace lemo::catalyst;
template<class T,class... Args> auto make(Args&&... args) {auto access=CurrentAccess::get();return NodeFactory<T>::make(access,std::forward<Args>(args)...);}
template<class T,class U> auto cast(const U &value) {auto access=CurrentAccess::get();return access.template cast<T>(value);}
namespace d = duckdb;
void check(bool v, const char *message) { if (!v) throw std::runtime_error(message); }
template<class F> void rejects(F f) {
    try { f(); } catch (const std::invalid_argument &) { return; }
    throw std::runtime_error("expected Window field rejection");
}
class Source final : public LeafNode {
private:
    using Fields=PlanningFields<cppgc::Member<const Attribute>,int64_t,int64_t,QualifiedNative<BigInt>>;
    struct GCArgs {PreparedOrigin origin;PreparedChildren children;std::tuple<cppgc::Member<const Attribute>,int64_t,int64_t,QualifiedNative<BigInt>> fields;};
    friend struct NodeFactory<Source>;
    static GCArgs prepare(PlanningOwnerAccess &access,AttributePtr attr,int64_t rows=100,int64_t partitions=34,BigInt bytes=1200) {
        return {capture_origin(),prepare_children(access,{}),{access.member(attr),rows,partitions,qualify_native(std::move(bytes))}};
    }
    AttributePtr attribute() const {auto access=CurrentAccess::get();return access.local(fields_.get<0>());}
    int64_t rows() const {return fields_.get<1>();}
    int64_t partitions() const {return fields_.get<2>();}
    const BigInt &bytes() const {return fields_.get<3>().get();}
public:
    Source(PlanningOwnerAccess &access,GCArgs &&args) noexcept : LeafNode(access,std::move(args.origin),std::move(args.children)),fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *v) const override {LeafNode::Trace(v);fields_.Trace(v);}
    Attributes output() const override { return {attribute()}; }
    Attributes metadata_output() const override { return {attribute()}; }
    std::optional<int64_t> max_rows() const override { return rows(); }
    std::optional<int64_t> max_rows_per_partition() const override { return partitions(); }
    Statistics compute_stats(const StatisticsOptions &) const override { return Statistics(bytes(), BigInt(rows()), {}, true); }
    DistinctKeys distinct_keys(const DistinctKeyOptions &) const override { return {ExpressionSet({attribute()})}; }
    ExpressionSet constraints(const ConstraintOptions &) const override { return ExpressionSet({make<IsNotNull>(attribute())}); }
    SortOrder::Ordering output_ordering() const override { return {make<SortOrder>(attribute(), SortDirection::ascending())}; }
    std::string node_name() const override { return "WindowSourceFixture"; }
    std::string arg_string(int32_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_expressions(Expressions) const override { return copy_with_children({}); }
    Ptr copy_with_children(Children) const override { return make<Source>(attribute(), rows(), partitions(), bytes()); }
    bool same_parameters(const LogicalPlan &p) const override {
        const auto &s = static_cast<const Source &>(p);
        return attribute()->fast_equals(*s.attribute()) && rows() == s.rows() && partitions() == s.partitions() && bytes() == s.bytes();
    }
    size_t parameter_hash() const override { return attribute()->hash_code(); }
private:
    Fields fields_;
};
struct Hint final : WindowHint {
private:
    struct GCArgs {};friend struct NodeFactory<Hint>;
    static GCArgs prepare(PlanningOwnerAccess &) {return {};}
public:
    Hint(PlanningOwnerAccess &access,GCArgs &&) noexcept : WindowHint(access) {}
};
void node_contracts() {
    auto a = make<AttributeReference>("a", d::LogicalType::INTEGER);
    auto source = make<Source>(a);
    // Named-expression fixtures exercise LP fields only. They do not stand in
    // for an implemented WindowExpression/WindowSpecDefinition or its kernel.
    auto result = make<Alias>(a, "window_result");
    d::DuckDB db(nullptr); d::Connection connection(db);
    lemo::CatalystExpressionCompiler compiler(connection, AttributeSeq({a}));
    auto order = compiler.bind_order(make<SortOrder>(a, SortDirection::descending()));
    auto hint = make<Hint>();
    auto window = make<Window>(Window::WindowExpressions{result}, Expression::Children{a},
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
    auto child2 = make<Source>(a, 10, 2);
    auto copied = cast<const Window>(window->with_new_children({child2}));
    check(copied && copied->hint() == hint && copied->window_expressions()[0] == result && copied->partition_spec()[0] == a &&
          copied->order_spec()[0] == order && copied->max_rows() == 10, "child copy retains specs and hint");
    auto clone = cast<const Window>(window->clone());
    check(clone && clone->fast_equals(*window) && clone->hash_code() == window->hash_code() && clone->hint() == hint,
          "deep tree copy retains structural and hint identity");
    auto other_result = make<Alias>(a, "other_name");
    auto renamed = make<Window>(Window::WindowExpressions{other_result}, Expression::Children{a},
                                          SortOrder::Ordering{order}, source, hint);
    check(!window->fast_equals(*renamed) && window->same_result(*renamed), "window result name and fresh ExprId normalize canonically");
    auto mapped = cast<const Window>(window->map_expressions([&](const Expression::Ptr &e) -> Expression::Ptr {
        return e == result ? other_result : e;
    }));
    check(mapped && mapped->window_expressions()[0] == other_result && mapped->partition_spec()[0] == a &&
          mapped->order_spec()[0] == order && mapped->hint() == hint, "expression copy preserves source field boundaries");
    rejects([&] { window->map_expressions([&](const Expression::Ptr &e) -> Expression::Ptr {
        return e == result ? make<Literal>(d::Value::INTEGER(1)) : e;
    }); });
    rejects([&] { window->map_expressions([&](const Expression::Ptr &e) -> Expression::Ptr { return e == order ? a : e; }); });
    check(window->arg_string(0) == "[...],[...],[...]", "bounded spec diagnostics");
    auto empty_specs = make<Window>(Window::WindowExpressions{}, Expression::Children{}, SortOrder::Ordering{}, source);
    check(empty_specs->output() == source->output() && empty_specs->produced_attributes().empty(), "empty source Window description remains representable");
}
void statistics_and_empty() {
    auto a = make<AttributeReference>("a", d::LogicalType::INTEGER);
    auto result = make<Alias>(a, "w");
    auto source = make<Source>(a);
    d::DuckDB db(nullptr); d::Connection connection(db);
    lemo::CatalystExpressionCompiler compiler(connection, AttributeSeq({a}));
    auto window = make<Window>(Window::WindowExpressions{result}, Expression::Children{a}, SortOrder::Ordering{}, source);
    auto stats = window->stats({});
    check(stats.size_in_bytes == 1600 && !stats.row_count && stats.attribute_stats.size() == 0 && !stats.is_runtime,
          "source unary width scaling discards unestimated row/column/runtime facts");
    window->invalidate_stats_cache(); StatisticsOptions cbo; cbo.cbo_enabled = true;
    check(window->stats(cbo).size_in_bytes == 1600, "CBO Window uses source size-only fallback");
    auto zero = make<Source>(a, 0, 0, 0);
    auto zero_window = make<Window>(Window::WindowExpressions{result}, Expression::Children{}, SortOrder::Ordering{}, zero);
    check(zero_window->stats({}).size_in_bytes == 1 && make<PropagateEmptyRelation>()->apply(zero_window) == zero_window,
          "zero estimated bytes get source minimum one, not a LocalRelation emptiness proof");
    for (bool streaming : {false, true}) {
        auto empty = make<LocalRelation>(LogicalPlan::Attributes{a}, nullptr, streaming);
        auto w = make<Window>(Window::WindowExpressions{result}, Expression::Children{a},
                                        SortOrder::Ordering{compiler.bind_order(make<SortOrder>(a, SortDirection::ascending()))}, empty);
        auto propagated = cast<const LocalRelation>(make<PropagateEmptyRelation>()->apply(w));
        check(propagated && propagated->max_rows() == 0 && propagated->is_streaming() == streaming && propagated->output().size() == 2 &&
              propagated->output()[1]->expr_id() == result->expr_id(), "SPARK-39449 empty Window retains all output identities and source stream marker");
    }
}
} // namespace

TEST(CatalystWindow, NodeContracts) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](PlanningOwnerAccess &) {
        node_contracts();
    });
}

TEST(CatalystWindow, StatisticsAndEmpty) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](PlanningOwnerAccess &) {
        statistics_and_empty();
    });
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
