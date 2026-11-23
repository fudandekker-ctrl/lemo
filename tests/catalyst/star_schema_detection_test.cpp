#include "cspark/catalyst/optimizer/star_schema_detection.hpp"
#include "cspark/catalyst/expressions/coalesce.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include "cspark/catalyst/expressions/null_expressions.hpp"
#include "cspark/catalyst/plans/logical/hint_nodes.hpp"
#include "cspark/native_planning/catalyst_expression.hpp"
#include <cmath>
#include <iostream>
#include <limits>

namespace {
namespace c = cspark::catalyst;
namespace d = duckdb;
using Plan = c::LogicalPlan::Ptr;
using Expr = c::Expression::Ptr;
using Plans = c::StarSchemaDetection::Plans;
using Entries = c::AttributeMap<c::ColumnStat>::Entries;
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
template<class F> void rejects(F action, const char *message) {
    try { action(); } catch (const std::exception &error) {
        if (std::string(error.what()).find(message) != std::string::npos) return;
        throw;
    }
    throw std::runtime_error("expected star schema error");
}
class Source final : public c::LeafNode {
public:
    Source(Attributes output, c::Statistics stats) : statistics(std::move(stats)), output_(std::move(output)) {}
    Attributes output() const override { return output_; }
    c::Statistics stats(const c::StatisticsOptions &options) const override {
        ++reads;
        seen_cbo = options.cbo_enabled;
        if (fail_stats) throw std::runtime_error("leaf statistics failed");
        return statistics;
    }
    std::string node_name() const override { return "StarSource"; }
    std::string arg_string(size_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
    c::Statistics statistics;
    mutable int reads = 0;
    mutable bool seen_cbo = false;
    bool fail_stats = false;
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children) const override { return std::make_shared<Source>(output_, statistics); }
    Ptr copy_with_expressions(Expressions) const override { return copy_with_children({}); }
    bool same_parameters(const LogicalPlan &other) const override { return this == &other; }
    size_t parameter_hash() const override { return 0; }
private:
    Attributes output_;
};
class Volatile final : public c::UnaryExpression {
public:
    explicit Volatile(Expr child) : UnaryExpression(std::move(child)) {}
    bool deterministic() const override { return false; }
    d::LogicalType data_type() const override { return d::LogicalType::BOOLEAN; }
    std::string node_name() const override { return "StarVolatileFixture"; }
    std::string arg_string(size_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    bool same_parameters(const c::Expression &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
    Expr copy_with_children(Children children) const override { return std::make_shared<Volatile>(children.at(0)); }
};
// Instrument immutable reference results; injected failures distinguish eager
// stage order from a fused per-condition traversal.
class ReferenceProbe final : public c::BinaryComparison {
public:
    ReferenceProbe(Expr left, Expr right, std::string name, int fail_at, std::vector<std::string> &events)
        : BinaryComparison(std::move(left), std::move(right), {}), name_(std::move(name)), fail_at_(fail_at), events_(events) {}
    c::AttributeSet references() const override {
        events_.push_back(name_);
        if (++reads_ == fail_at_) throw std::runtime_error(name_ + " references failed");
        return c::BinaryComparison::references();
    }
    std::string symbol() const override { return "probe"; }
    std::string node_name() const override { return "StarReferencesFixture"; }
protected:
    std::shared_ptr<const c::BinaryComparison> rebuild(Expr left, Expr right, std::optional<c::NativeComparisonBinding>) const override {
        return std::make_shared<ReferenceProbe>(std::move(left), std::move(right), name_, fail_at_, events_);
    }
private:
    const std::string name_;
    const int fail_at_;
    std::vector<std::string> &events_;
    mutable int reads_ = 0;
};
auto attr(const char *name) { return std::make_shared<c::AttributeReference>(name, d::LogicalType::INTEGER); }
c::ColumnStat column(c::BigInt ndv, c::BigInt nulls = 0) {
    c::ColumnStat stat;
    stat.distinct_count = std::move(ndv); stat.null_count = std::move(nulls);
    stat.min = d::Value::INTEGER(1); stat.max = d::Value::INTEGER(10);
    stat.avg_len = stat.max_len = 4;
    return stat;
}
auto source(std::optional<c::BigInt> rows, Entries entries) {
    c::LogicalPlan::Attributes output;
    for (const auto &entry : entries) output.push_back(entry.first);
    return std::make_shared<Source>(output, c::Statistics(100, std::move(rows), c::AttributeMap<c::ColumnStat>(entries)));
}
std::vector<c::StarSchemaDetection::Input> inner_inputs(const Plans &plans) {
    std::vector<c::StarSchemaDetection::Input> result;
    for (const auto &plan : plans) result.emplace_back(plan, std::make_shared<c::Inner>());
    return result;
}
Plans plans_of(const std::vector<c::StarSchemaDetection::Input> &input) {
    Plans result;
    for (const auto &item : input) {
        check(dynamic_cast<const c::Inner *>(item.second.get()), "every returned star member has Inner type");
        result.push_back(item.first);
    }
    return result;
}
struct Fixture {
    d::DuckDB database{nullptr};
    d::Connection connection{database};
    cspark::CatalystExpressionCompiler compiler{connection, c::AttributeSeq({})};
    std::shared_ptr<c::AttributeReference> f1 = attr("f1_fk1"), f2 = attr("f1_fk2"), f3 = attr("f1_fk3"),
        k1 = attr("d1_pk1"), k2 = attr("d2_pk1"), k3 = attr("d3_pk1"), fk3 = attr("d3_fk1"), sk = attr("s3_pk1");
    std::shared_ptr<Source> fact = source(6, {{f1, column(3)}, {f2, column(3)}, {f3, column(4)}}),
        dim1 = source(4, {{k1, column(4)}}), dim2 = source(3, {{k2, column(3)}}),
        dim3 = source(5, {{k3, column(5)}, {fk3, column(3)}}), snow = source(2, {{sk, column(2)}});
    Expr eq(Expr a, Expr b, bool safe = false) {
        return compiler.bind_equality(safe ? std::shared_ptr<const c::BinaryComparison>(std::make_shared<c::EqualNullSafe>(a, b)) :
            std::shared_ptr<const c::BinaryComparison>(std::make_shared<c::EqualTo>(a, b)));
    }
    Expr less(Expr a, Expr b) { return compiler.bind_comparison(std::make_shared<c::LessThan>(a, b)); }
    Plans input() const { return {dim1, dim2, fact, dim3, snow}; }
    c::Expression::Children conditions() { return {eq(f2, k2), eq(f1, k1), eq(f3, k3), eq(fk3, sk)}; }
    Expr local() { return eq(k2, std::make_shared<c::Literal>(d::Value::INTEGER(2))); }
};
void source_topologies(Fixture &f) {
    c::StarSchemaDetection detect;
    auto conds = f.conditions();
    auto original_conditions = conds;
    check(detect.find_star_joins(f.input(), conds) == Plans({f.fact, f.dim3, f.dim1, f.dim2}),
        "source fixture largest fact and descending-cardinality dimensions; snowflake stays out");
    check(detect.reorder_star_joins(inner_inputs(f.input()), conds).empty(), "source Test12 nonselective star is not reordered");
    conds.push_back(f.local());
    check(plans_of(detect.reorder_star_joins(inner_inputs(f.input()), conds)) == Plans({f.fact, f.dim2, f.dim1, f.dim3}),
        "source Test1 selective star chooses fact first and dimensions by ascending cardinality");
    check(std::equal(original_conditions.begin(), original_conditions.end(), conds.begin()), "detection never alters join predicates");
    conds[0] = f.less(f.f2, f.k2);
    check(detect.find_star_joins(f.input(), conds) == Plans({f.fact, f.dim3, f.dim1}), "source Test2 inequality does not establish a dimension PK join");
    auto original = f.dim2->statistics;
    f.dim2->statistics.attribute_stats = c::AttributeMap<c::ColumnStat>({{f.k2, column(2)}});
    check(detect.find_star_joins(f.input(), f.conditions()) == Plans({f.fact, f.dim3, f.dim1}), "source Test3 nonunique join key excludes only its dimension");
    f.dim2->statistics.attribute_stats = c::AttributeMap<c::ColumnStat>({{f.k2, column(3, 1)}});
    check(detect.find_star_joins(f.input(), f.conditions()) == Plans({f.fact, f.dim3, f.dim1}), "source Test4 NULL count, rather than declared nullability, controls uniqueness");
    f.dim2->statistics = original;
    f.dim2->statistics.row_count.reset();
    check(detect.find_star_joins(f.input(), f.conditions()).empty(), "source Test5 any missing leaf row count invalidates the entire input");
    f.dim2->statistics = original;
    auto complex = f.input(); complex.back() = std::make_shared<c::Distinct>(f.snow);
    check(detect.find_star_joins(complex, f.conditions()).empty(), "source Test6 non-base access invalidates even disconnected items");
    auto comparable = f.input(); comparable.back() = source(6, {{f.sk, column(2)}});
    check(detect.find_star_joins(comparable, f.conditions()).empty(), "source Test7 comparable largest tables reject the star");
    check(detect.find_star_joins({f.fact, f.dim1}, {f.eq(f.f1, f.k1)}).empty(), "source Test10 a star needs at least two dimensions");
    auto complex_predicates = f.conditions(); complex_predicates[0] = std::make_shared<c::And>(complex_predicates[0], f.local());
    check(detect.find_star_joins(f.input(), complex_predicates) == Plans({f.fact, f.dim3, f.dim1}), "source Test9 detector consumes already split comparisons, not arbitrary conjunctions");
    auto no_ri = f.conditions(); no_ri[0] = f.less(f.f2, f.k2); no_ri[1] = f.less(f.f1, f.k1); no_ri[2] = f.less(f.f3, f.k3);
    check(detect.find_star_joins(f.input(), no_ri).empty(), "source Test8 no equality RI joins");
    auto cross_input = inner_inputs(f.input()); cross_input[3].second = std::make_shared<c::Cross>();
    auto selective = f.conditions(); selective.push_back(f.local());
    check(plans_of(detect.reorder_star_joins(cross_input, selective)) == Plans({f.fact, f.dim2, f.dim1}), "explicit Cross inputs are excluded before star detection");
}
void access_and_selectivity(Fixture &f) {
    c::StarSchemaDetection detect;
    auto conds = f.conditions();
    auto pushed_dim = std::make_shared<c::Filter>(f.local(), f.dim2);
    auto input = f.input(); input[1] = pushed_dim;
    check(plans_of(detect.reorder_star_joins(inner_inputs(input), conds)) == Plans({f.fact, pushed_dim, f.dim1, f.dim3}),
        "PhysicalOperation observes pushed selective predicates, with CBO off using leaf cardinality");
    auto not_null = std::make_shared<c::IsNotNull>(f.k2);
    input[1] = std::make_shared<c::Filter>(not_null, f.dim2);
    check(detect.reorder_star_joins(inner_inputs(input), conds).empty(), "pushed IsNotNull alone is not selective");
    conds.push_back(not_null);
    check(detect.reorder_star_joins(inner_inputs(f.input()), conds).empty(), "local IsNotNull alone is not selective");
    conds.back() = std::make_shared<c::And>(not_null, not_null);
    check(!detect.reorder_star_joins(inner_inputs(f.input()), conds).empty(), "source local predicate exclusion tests exact IsNotNull, without recursing");
    input = f.input(); input[1] = std::make_shared<c::Project>(c::Project::ProjectList{f.k2}, f.dim2);
    check(detect.find_star_joins(input, f.conditions()).size() == 4, "direct attribute projection traces unchanged identity to leaf");
    auto alias = std::make_shared<c::Alias>(f.k2, "renamed");
    input[1] = std::make_shared<c::Project>(c::Project::ProjectList{alias}, f.dim2);
    conds = f.conditions(); conds[0] = f.eq(f.f2, alias->to_attribute());
    check(detect.find_star_joins(input, conds).empty(), "source findLeafNodeCol does not substitute Alias producers across new ExprId");
    input = f.input(); input[1] = std::make_shared<c::Filter>(std::make_shared<Volatile>(c::Literal::true_literal()), f.dim2);
    check(detect.find_star_joins(input, f.conditions()).empty(), "nondeterministic Filter fails base access eligibility");
    input[1] = std::make_shared<c::Project>(c::Project::ProjectList{f.k2, std::make_shared<c::Alias>(std::make_shared<Volatile>(c::Literal::true_literal()), "v")}, f.dim2);
    check(detect.find_star_joins(input, f.conditions()).empty(), "even unused nondeterministic Project field blocks eligibility");
    input = f.input(); input[1] = std::make_shared<c::ResolvedHint>(f.dim2);
    check(detect.find_star_joins(input, f.conditions()).empty(), "deterministic base-access extractor does not discard hints");
    auto projected_fact = std::make_shared<c::Project>(c::Project::ProjectList{f.f1, f.f2, f.f3}, f.fact);
    input = f.input(); input[2] = projected_fact;
    check(detect.find_star_joins(input, f.conditions()).front() == projected_fact, "returns original access plans rather than stripped leaf nodes");
    c::StarSchemaDetectionOptions cbo; cbo.statistics.cbo_enabled = true;
    // Changing a query configuration needs its own trees / invalidated caches.
    pushed_dim->invalidate_stats_cache();
    input = f.input(); input[1] = pushed_dim;
    auto cbo_star = c::StarSchemaDetection(cbo).find_star_joins(input, f.conditions());
    check(cbo_star.size() == 4 && cbo_star.back() == pushed_dim && pushed_dim->stats(cbo.statistics).row_count == 1 && f.dim2->seen_cbo,
        "CBO uses FilterEstimation access cardinality while leaf NDV still proves PK");
    c::StarSchemaDetectionOptions off;
    auto larger = std::make_shared<c::Filter>(f.eq(f.f1, std::make_shared<c::Literal>(d::Value::INTEGER(1))), f.fact);
    input = f.input(); input[2] = larger;
    check(c::StarSchemaDetection(off).find_star_joins(input, f.conditions()).front() == larger, "CBO off ignores access filter cardinality");
    larger->invalidate_stats_cache();
    check(c::StarSchemaDetection(cbo).find_star_joins(input, f.conditions()).empty(), "CBO access selectivity can make largest tables comparable and eliminate a star");
}
void metadata_boundaries(Fixture &f) {
    c::StarSchemaDetection detect;
    check(detect.find_star_joins({}, {}).empty() && detect.find_star_joins({f.fact}, {}).empty(), "fewer than two inputs short-circuits");
    rejects([&] { detect.reorder_star_joins({}, {}); }, "at least two");
    auto original = f.dim2->statistics;
    f.dim2->statistics.attribute_stats = {};
    check(detect.find_star_joins(f.input(), f.conditions()).empty(), "one joined table without any key statistics rejects complete star");
    // Presence is distinct from completeness: count facts are needed by isUnique,
    // but hasStatistics requires only an entry.
    auto incomplete = column(3); incomplete.null_count.reset();
    f.dim2->statistics.attribute_stats = c::AttributeMap<c::ColumnStat>({{f.k2, incomplete}});
    check(detect.find_star_joins(f.input(), f.conditions()) == Plans({f.fact, f.dim3, f.dim1}), "incomplete key counts exclude dimension but pass presence test");
    f.dim2->statistics = original;
    f.dim2->statistics.row_count = 0;
    f.dim2->statistics.attribute_stats = c::AttributeMap<c::ColumnStat>({{f.k2, column(0)}});
    check(detect.find_star_joins(f.input(), f.conditions()) == Plans({f.fact, f.dim3, f.dim1}), "source zero rows and zero NDV yield NaN and fail uniqueness");
    f.dim2->statistics.row_count = -1;
    check(detect.find_star_joins(f.input(), f.conditions()) == Plans({f.fact, f.dim3, f.dim1}), "negative rows cannot establish uniqueness");
    f.dim2->statistics = original;
    c::StarSchemaDetectionOptions options; options.fact_table_ratio = 0.8;
    check(c::StarSchemaDetection(options).find_star_joins(f.input(), f.conditions()).empty(), "configured strict fact ratio gate");
    options.fact_table_ratio = 5.0 / 6.0;
    check(c::StarSchemaDetection(options).find_star_joins(f.input(), f.conditions()).size() == 4, "ratio equality is accepted because source comparison is strictly greater");
    options = {}; options.ndv_max_error = 0;
    f.dim2->statistics.attribute_stats = c::AttributeMap<c::ColumnStat>({{f.k2, column(2)}});
    check(c::StarSchemaDetection(options).find_star_joins(f.input(), f.conditions()).size() == 3, "zero NDV tolerance requires exact uniqueness");
    options.ndv_max_error = 0.2;
    check(c::StarSchemaDetection(options).find_star_joins(f.input(), f.conditions()).size() == 4, "configured NDV relative tolerance uses factor two");
    f.dim2->statistics = original;
    auto safe = f.conditions(); safe[0] = f.eq(f.f2, f.k2, true);
    check(detect.find_star_joins(f.input(), safe).size() == 4, "source Equality includes EqualNullSafe");
    auto computed = f.conditions(); computed[0] = f.eq(std::make_shared<c::Coalesce>(c::Expression::Children{f.f2, std::make_shared<c::Literal>(d::Value::INTEGER(0))}), f.k2);
    check(detect.find_star_joins(f.input(), computed).empty(), "computed comparison is connected but cannot supply bare-attribute statistics");
    // Source uses the global condition sequence even for repeated output
    // identities. This metadata-only adversarial fixture distinguishes that
    // contract from a new per-dimension graph algorithm.
    auto shared_dim = std::make_shared<Source>(c::LogicalPlan::Attributes{f.f1, f.k1, f.k2},
        c::Statistics(100, c::BigInt(3), c::AttributeMap<c::ColumnStat>({{f.f1, column(3)}})));
    check(detect.find_star_joins({f.fact, f.dim1, shared_dim}, {f.eq(f.f1, f.k1), f.less(f.f2, f.k2)}) ==
        Plans({f.fact, f.dim1, shared_dim}), "global exists may use another dimension's equality; do not silently redesign graph qualification");
    auto reversed = f.conditions(); for (auto &condition : reversed) { auto comparison = std::dynamic_pointer_cast<const c::BinaryComparison>(condition); condition = f.eq(comparison->right(), comparison->left()); }
    check(detect.find_star_joins(f.input(), reversed).size() == 4, "both orientations of fact/dimension predicates are accepted");
    // Input statistics errors remain visible; short-circuiting eligibility must
    // not read later leaves after an already ineligible access.
    f.snow->fail_stats = true;
    rejects([&] { detect.find_star_joins(f.input(), f.conditions()); }, "leaf statistics failed");
    auto input = f.input(); input[0] = std::make_shared<c::Distinct>(f.dim1);
    check(detect.find_star_joins(input, f.conditions()).empty(), "eligibility failure short-circuits later statistics errors");
    f.snow->fail_stats = false;
    auto tie = source(4, {{f.k2, column(4)}});
    input = f.input(); input[1] = tie;
    auto tied_conditions = f.conditions(); tied_conditions.push_back(f.local());
    check(plans_of(detect.reorder_star_joins(inner_inputs(input), tied_conditions)) == Plans({f.fact, f.dim1, tie, f.dim3}), "stable sorting retains original order of equal cardinalities");
    std::vector<std::string> events;
    auto first = std::make_shared<ReferenceProbe>(f.f1, f.k1, "first", 2, events);
    auto second = std::make_shared<ReferenceProbe>(f.f2, f.k2, "second", 1, events);
    rejects([&] { detect.find_star_joins(f.input(), {first, second}); }, "second references failed");
    check(events == std::vector<std::string>({"first", "second"}), "finish the entire left-side filter pass before any right-side reference inspection");
    const c::BigInt huge(std::string("1") + std::string(400, '0'));
    auto huge_fact = source(huge * 100, {{f.f1, column(2)}, {f.f2, column(3)}});
    auto huge_dim = source(huge, {{f.k1, column(huge)}});
    auto small_dim = source(3, {{f.k2, column(3)}});
    check(std::isinf(huge.convert_to<double>()) && detect.find_star_joins({huge_fact, huge_dim, small_dim}, {f.eq(f.f1, f.k1), f.eq(f.f2, f.k2)}).empty(),
        "source Inf/Inf uniqueness is NaN rather than exact-decimal proof");
}
}
int main() {
    try {
        Fixture f;
        source_topologies(f); access_and_selectivity(f); metadata_boundaries(f);
        std::cout << "StarSchemaDetection source topology, base access, selectivity, CBO and failure boundaries passed\n";
    } catch (const std::exception &error) { std::cerr << error.what() << '\n'; return 1; }
}
