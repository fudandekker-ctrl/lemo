#include "gtest_runner.hpp"
#include "lemo/catalyst/optimizer/star_schema_detection.hpp"
#include "lemo/catalyst/expressions/coalesce.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/expressions/null_expressions.hpp"
#include "lemo/catalyst/plans/logical/hint_nodes.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include <cmath>
#include "lemo/execution/planning_heap.hpp"
#include <iostream>
#include <limits>

namespace {
namespace c = lemo::catalyst;
using namespace lemo::catalyst;
template<class T,class... Args> auto make(Args&&... args) {auto access=CurrentAccess::get();return NodeFactory<T>::make(access,std::forward<Args>(args)...);}
template<class T,class U> auto cast(const U &value) {auto access=CurrentAccess::get();return access.template cast<T>(value);}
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
    using StoredOutput=std::vector<cppgc::Member<const c::Attribute>>;
    struct GCArgs {PreparedOrigin origin;PreparedChildren children;std::tuple<StoredOutput,std::optional<c::StatisticsStored>,int,bool,bool> fields;};friend struct NodeFactory<Source>;
    static GCArgs prepare(PlanningOwnerAccess &access,Attributes output,c::Statistics stats) {return {capture_origin(),prepare_children(access,{}),{FieldCodec<Attributes>::store(access,output),FieldCodec<c::Statistics>::store(access,std::move(stats)),0,false,false}};}
public:
    Source(PlanningOwnerAccess &access,GCArgs &&args) noexcept : LeafNode(access,std::move(args.origin),std::move(args.children)),fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *v) const override {LeafNode::Trace(v);fields_.Trace(v);}
    Attributes output() const override {auto access=CurrentAccess::get();return FieldRead<StoredOutput>::read(access,fields_.get<0>());}
    c::Statistics statistics_value() const {auto access=CurrentAccess::get();return FieldRead<c::StatisticsStored>::read(access,*fields_.get<1>());}
    void set_statistics(c::Statistics stats) const {auto access=CurrentAccess::get();fields_.get<1>().emplace(FieldCodec<c::Statistics>::store(access,std::move(stats)));}
    template<class F>void update_statistics(F &&action) const {auto stats=statistics_value();std::forward<F>(action)(stats);set_statistics(std::move(stats));}
    c::Statistics stats(const c::StatisticsOptions &options) const override {++fields_.get<2>();fields_.get<3>()=options.cbo_enabled;if(fields_.get<4>())throw std::runtime_error("leaf statistics failed");return statistics_value();}
    bool seen_cbo() const {return fields_.get<3>();}void set_fail_stats(bool value) const {fields_.get<4>()=value;}
    std::string node_name() const override {return "StarSource";}
    std::string arg_string(int32_t) const override {return {};}
    std::string code_arguments() const override {return {};}
    JsonFields json_fields() const override {return {};}
protected:
    Expressions expression_arguments() const override {return {};}
    Ptr copy_with_children(Children) const override {return make<Source>(output(),statistics_value());}
    Ptr copy_with_expressions(Expressions) const override {return copy_with_children({});}
    bool same_parameters(const LogicalPlan &other) const override {return this==&other;}
    size_t parameter_hash() const override {return 0;}
private:mutable PlanningFields<StoredOutput,std::optional<c::StatisticsStored>,int,bool,bool> fields_;
};
class Volatile final : public c::UnaryExpression {
private:
    struct GCArgs {PreparedOrigin origin;PreparedChildren children;};friend struct NodeFactory<Volatile>;
    static GCArgs prepare(PlanningOwnerAccess &access,Expr child) {return {capture_origin(),prepare_children(access,Children{child})};}
public:Volatile(PlanningOwnerAccess &access,GCArgs &&args) noexcept : UnaryExpression(access,std::move(args.origin),std::move(args.children)) {}
    bool deterministic() const override { return false; }
    d::LogicalType data_type() const override { return d::LogicalType::BOOLEAN; }
    std::string node_name() const override { return "StarVolatileFixture"; }
    std::string arg_string(int32_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    bool same_parameters(const c::Expression &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
    Expr copy_with_children(Children children) const override { return make<Volatile>(children.at(0)); }
};
// Instrument immutable reference results; injected failures distinguish eager
// stage order from a fused per-condition traversal.
class Events final:public lemo::execution::PlanningHeapObject {
    struct GCArgs {std::tuple<std::vector<std::string>> fields;};friend struct NodeFactory<Events>;static GCArgs prepare(PlanningOwnerAccess &) {return {{std::vector<std::string>{}}};}
public:
    Events(PlanningOwnerAccess &access,GCArgs &&args) noexcept : PlanningHeapObject(access),fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *v) const override {PlanningHeapObject::Trace(v);fields_.Trace(v);}
    void append(std::string name) const {fields_.get<0>().push_back(std::move(name));}auto values() const {return fields_.get<0>();}
private:mutable PlanningFields<std::vector<std::string>> fields_;
};
class ReferenceProbe final : public c::BinaryComparison {
    struct GCArgs {PreparedBase base;std::tuple<std::string,int,cppgc::Member<const Events>,int> fields;};friend struct NodeFactory<ReferenceProbe>;
    static GCArgs prepare(PlanningOwnerAccess &access,Expr left,Expr right,std::string name,int fail_at,PlanningBorrow<const Events> events) {return {prepare_base(access,Children{left,right},{}),{std::move(name),fail_at,access.member(events),0}};}
    PlanningBorrow<const Events> events() const {auto access=CurrentAccess::get();return access.local(fields_.get<2>());}
public:
    ReferenceProbe(PlanningOwnerAccess &access,GCArgs &&args) noexcept : BinaryComparison(access,std::move(args.base)),fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *v) const override {BinaryComparison::Trace(v);fields_.Trace(v);}
    c::AttributeSet references() const override {events()->append(fields_.get<0>());if(++fields_.get<3>()==fields_.get<1>())throw std::runtime_error(fields_.get<0>()+" references failed");return c::BinaryComparison::references();}
    std::string symbol() const override {return "probe";}
    std::string node_name() const override {return "StarReferencesFixture";}
protected:
    PlanningBorrow<const c::BinaryComparison> rebuild(Expr left,Expr right,std::optional<c::NativeComparisonBinding>) const override {return make<ReferenceProbe>(left,right,fields_.get<0>(),fields_.get<1>(),events());}
private:mutable PlanningFields<std::string,int,cppgc::Member<const Events>,int> fields_;
};
auto attr(const char *name) { return make<c::AttributeReference>(name, d::LogicalType::INTEGER); }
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
    return make<Source>(output, c::Statistics(100, std::move(rows), c::AttributeMap<c::ColumnStat>(entries)));
}
std::vector<c::StarSchemaDetection::Input> inner_inputs(const Plans &plans) {
    std::vector<c::StarSchemaDetection::Input> result;
    for (const auto &plan : plans) result.emplace_back(plan, make<c::Inner>());
    return result;
}
Plans plans_of(const std::vector<c::StarSchemaDetection::Input> &input) {
    Plans result;
    for (const auto &item : input) {
        check(dynamic_cast<const c::Inner *>(item.second.operator->()), "every returned star member has Inner type");
        result.push_back(item.first);
    }
    return result;
}
struct Fixture {
    d::DuckDB database{nullptr};
    d::Connection connection{database};
    lemo::CatalystExpressionCompiler compiler{connection, c::AttributeSeq({})};
    PlanningBorrow<const c::AttributeReference> f1 = attr("f1_fk1"), f2 = attr("f1_fk2"), f3 = attr("f1_fk3"),
        k1 = attr("d1_pk1"), k2 = attr("d2_pk1"), k3 = attr("d3_pk1"), fk3 = attr("d3_fk1"), sk = attr("s3_pk1");
    PlanningBorrow<const Source> fact = source(6, {{f1, column(3)}, {f2, column(3)}, {f3, column(4)}}),
        dim1 = source(4, {{k1, column(4)}}), dim2 = source(3, {{k2, column(3)}}),
        dim3 = source(5, {{k3, column(5)}, {fk3, column(3)}}), snow = source(2, {{sk, column(2)}});
    Expr eq(Expr a, Expr b, bool safe = false) {
        return compiler.bind_equality(safe ? PlanningBorrow<const c::BinaryComparison>(make<c::EqualNullSafe>(a, b)) :
            PlanningBorrow<const c::BinaryComparison>(make<c::EqualTo>(a, b)));
    }
    Expr less(Expr a, Expr b) { return compiler.bind_comparison(make<c::LessThan>(a, b)); }
    Plans input() const { return {dim1, dim2, fact, dim3, snow}; }
    c::Expression::Children conditions() { return {eq(f2, k2), eq(f1, k1), eq(f3, k3), eq(fk3, sk)}; }
    Expr local() { return eq(k2, make<c::Literal>(d::Value::INTEGER(2))); }
};
void source_topologies(Fixture &f) {
    auto detect=make<c::StarSchemaDetection>();
    auto conds = f.conditions();
    auto original_conditions = conds;
    check(detect->find_star_joins(f.input(), conds) == Plans({f.fact, f.dim3, f.dim1, f.dim2}),
        "source fixture largest fact and descending-cardinality dimensions; snowflake stays out");
    check(detect->reorder_star_joins(inner_inputs(f.input()), conds).empty(), "source Test12 nonselective star is not reordered");
    conds.push_back(f.local());
    check(plans_of(detect->reorder_star_joins(inner_inputs(f.input()), conds)) == Plans({f.fact, f.dim2, f.dim1, f.dim3}),
        "source Test1 selective star chooses fact first and dimensions by ascending cardinality");
    check(std::equal(original_conditions.begin(), original_conditions.end(), conds.begin()), "detection never alters join predicates");
    conds[0] = f.less(f.f2, f.k2);
    check(detect->find_star_joins(f.input(), conds) == Plans({f.fact, f.dim3, f.dim1}), "source Test2 inequality does not establish a dimension PK join");
    auto original = f.dim2->statistics_value();
    f.dim2->update_statistics([&](auto &stats){stats.attribute_stats=c::AttributeMap<c::ColumnStat>({{f.k2, column(2)}});});
    check(detect->find_star_joins(f.input(), f.conditions()) == Plans({f.fact, f.dim3, f.dim1}), "source Test3 nonunique join key excludes only its dimension");
    f.dim2->update_statistics([&](auto &stats){stats.attribute_stats=c::AttributeMap<c::ColumnStat>({{f.k2, column(3, 1)}});});
    check(detect->find_star_joins(f.input(), f.conditions()) == Plans({f.fact, f.dim3, f.dim1}), "source Test4 NULL count, rather than declared nullability, controls uniqueness");
    f.dim2->set_statistics(original);
    f.dim2->update_statistics([](auto &stats){stats.row_count.reset();});
    check(detect->find_star_joins(f.input(), f.conditions()).empty(), "source Test5 any missing leaf row count invalidates the entire input");
    f.dim2->set_statistics(original);
    auto complex = f.input(); complex.back() = make<c::Distinct>(f.snow);
    check(detect->find_star_joins(complex, f.conditions()).empty(), "source Test6 non-base access invalidates even disconnected items");
    auto comparable = f.input(); comparable.back() = source(6, {{f.sk, column(2)}});
    check(detect->find_star_joins(comparable, f.conditions()).empty(), "source Test7 comparable largest tables reject the star");
    check(detect->find_star_joins({f.fact, f.dim1}, {f.eq(f.f1, f.k1)}).empty(), "source Test10 a star needs at least two dimensions");
    auto complex_predicates = f.conditions(); complex_predicates[0] = make<c::And>(complex_predicates[0], f.local());
    check(detect->find_star_joins(f.input(), complex_predicates) == Plans({f.fact, f.dim3, f.dim1}), "source Test9 detector consumes already split comparisons, not arbitrary conjunctions");
    auto no_ri = f.conditions(); no_ri[0] = f.less(f.f2, f.k2); no_ri[1] = f.less(f.f1, f.k1); no_ri[2] = f.less(f.f3, f.k3);
    check(detect->find_star_joins(f.input(), no_ri).empty(), "source Test8 no equality RI joins");
    auto cross_input = inner_inputs(f.input()); cross_input[3].second = make<c::Cross>();
    auto selective = f.conditions(); selective.push_back(f.local());
    check(plans_of(detect->reorder_star_joins(cross_input, selective)) == Plans({f.fact, f.dim2, f.dim1}), "explicit Cross inputs are excluded before star detection");
}
void access_and_selectivity(Fixture &f) {
    auto detect=make<c::StarSchemaDetection>();
    auto conds = f.conditions();
    auto pushed_dim = make<c::Filter>(f.local(), f.dim2);
    auto input = f.input(); input[1] = pushed_dim;
    check(plans_of(detect->reorder_star_joins(inner_inputs(input), conds)) == Plans({f.fact, pushed_dim, f.dim1, f.dim3}),
        "PhysicalOperation observes pushed selective predicates, with CBO off using leaf cardinality");
    auto not_null = make<c::IsNotNull>(f.k2);
    input[1] = make<c::Filter>(not_null, f.dim2);
    check(detect->reorder_star_joins(inner_inputs(input), conds).empty(), "pushed IsNotNull alone is not selective");
    conds.push_back(not_null);
    check(detect->reorder_star_joins(inner_inputs(f.input()), conds).empty(), "local IsNotNull alone is not selective");
    conds.back() = make<c::And>(not_null, not_null);
    check(!detect->reorder_star_joins(inner_inputs(f.input()), conds).empty(), "source local predicate exclusion tests exact IsNotNull, without recursing");
    input = f.input(); input[1] = make<c::Project>(c::Project::ProjectList{f.k2}, f.dim2);
    check(detect->find_star_joins(input, f.conditions()).size() == 4, "direct attribute projection traces unchanged identity to leaf");
    auto alias = make<c::Alias>(f.k2, "renamed");
    input[1] = make<c::Project>(c::Project::ProjectList{alias}, f.dim2);
    conds = f.conditions(); conds[0] = f.eq(f.f2, alias->to_attribute());
    check(detect->find_star_joins(input, conds).empty(), "source findLeafNodeCol does not substitute Alias producers across new ExprId");
    input = f.input(); input[1] = make<c::Filter>(make<Volatile>(c::Literal::true_literal()), f.dim2);
    check(detect->find_star_joins(input, f.conditions()).empty(), "nondeterministic Filter fails base access eligibility");
    input[1] = make<c::Project>(c::Project::ProjectList{f.k2, make<c::Alias>(make<Volatile>(c::Literal::true_literal()), "v")}, f.dim2);
    check(detect->find_star_joins(input, f.conditions()).empty(), "even unused nondeterministic Project field blocks eligibility");
    input = f.input(); input[1] = make<c::ResolvedHint>(f.dim2);
    check(detect->find_star_joins(input, f.conditions()).empty(), "deterministic base-access extractor does not discard hints");
    auto projected_fact = make<c::Project>(c::Project::ProjectList{f.f1, f.f2, f.f3}, f.fact);
    input = f.input(); input[2] = projected_fact;
    check(detect->find_star_joins(input, f.conditions()).front() == projected_fact, "returns original access plans rather than stripped leaf nodes");
    c::StarSchemaDetectionOptions cbo; cbo.statistics.cbo_enabled = true;
    // Changing a query configuration needs its own trees / invalidated caches.
    pushed_dim->invalidate_stats_cache();
    input = f.input(); input[1] = pushed_dim;
    auto cbo_star = make<c::StarSchemaDetection>(cbo)->find_star_joins(input, f.conditions());
    check(cbo_star.size() == 4 && cbo_star.back() == pushed_dim && pushed_dim->stats(cbo.statistics).row_count == 1 && f.dim2->seen_cbo(),
        "CBO uses FilterEstimation access cardinality while leaf NDV still proves PK");
    c::StarSchemaDetectionOptions off;
    auto larger = make<c::Filter>(f.eq(f.f1, make<c::Literal>(d::Value::INTEGER(1))), f.fact);
    input = f.input(); input[2] = larger;
    check(make<c::StarSchemaDetection>(off)->find_star_joins(input, f.conditions()).front() == larger, "CBO off ignores access filter cardinality");
    larger->invalidate_stats_cache();
    check(make<c::StarSchemaDetection>(cbo)->find_star_joins(input, f.conditions()).empty(), "CBO access selectivity can make largest tables comparable and eliminate a star");
}
void metadata_boundaries(Fixture &f) {
    auto detect=make<c::StarSchemaDetection>();
    check(detect->find_star_joins({}, {}).empty() && detect->find_star_joins({f.fact}, {}).empty(), "fewer than two inputs short-circuits");
    rejects([&] { detect->reorder_star_joins({}, {}); }, "at least two");
    auto original = f.dim2->statistics_value();
    f.dim2->update_statistics([&](auto &stats){stats.attribute_stats={};});
    check(detect->find_star_joins(f.input(), f.conditions()).empty(), "one joined table without any key statistics rejects complete star");
    // Presence is distinct from completeness: count facts are needed by isUnique,
    // but hasStatistics requires only an entry.
    auto incomplete = column(3); incomplete.null_count.reset();
    f.dim2->update_statistics([&](auto &stats){stats.attribute_stats=c::AttributeMap<c::ColumnStat>({{f.k2, incomplete}});});
    check(detect->find_star_joins(f.input(), f.conditions()) == Plans({f.fact, f.dim3, f.dim1}), "incomplete key counts exclude dimension but pass presence test");
    f.dim2->set_statistics(original);
    f.dim2->update_statistics([&](auto &stats){stats.row_count=0;});
    f.dim2->update_statistics([&](auto &stats){stats.attribute_stats=c::AttributeMap<c::ColumnStat>({{f.k2, column(0)}});});
    check(detect->find_star_joins(f.input(), f.conditions()) == Plans({f.fact, f.dim3, f.dim1}), "source zero rows and zero NDV yield NaN and fail uniqueness");
    f.dim2->update_statistics([&](auto &stats){stats.row_count=-1;});
    check(detect->find_star_joins(f.input(), f.conditions()) == Plans({f.fact, f.dim3, f.dim1}), "negative rows cannot establish uniqueness");
    f.dim2->set_statistics(original);
    c::StarSchemaDetectionOptions options; options.fact_table_ratio = 0.8;
    check(make<c::StarSchemaDetection>(options)->find_star_joins(f.input(), f.conditions()).empty(), "configured strict fact ratio gate");
    options.fact_table_ratio = 5.0 / 6.0;
    check(make<c::StarSchemaDetection>(options)->find_star_joins(f.input(), f.conditions()).size() == 4, "ratio equality is accepted because source comparison is strictly greater");
    options = {}; options.ndv_max_error = 0;
    f.dim2->update_statistics([&](auto &stats){stats.attribute_stats=c::AttributeMap<c::ColumnStat>({{f.k2, column(2)}});});
    check(make<c::StarSchemaDetection>(options)->find_star_joins(f.input(), f.conditions()).size() == 3, "zero NDV tolerance requires exact uniqueness");
    options.ndv_max_error = 0.2;
    check(make<c::StarSchemaDetection>(options)->find_star_joins(f.input(), f.conditions()).size() == 4, "configured NDV relative tolerance uses factor two");
    f.dim2->set_statistics(original);
    auto safe = f.conditions(); safe[0] = f.eq(f.f2, f.k2, true);
    check(detect->find_star_joins(f.input(), safe).size() == 4, "source Equality includes EqualNullSafe");
    auto computed = f.conditions(); computed[0] = f.eq(make<c::Coalesce>(c::Expression::Children{f.f2, make<c::Literal>(d::Value::INTEGER(0))}), f.k2);
    check(detect->find_star_joins(f.input(), computed).empty(), "computed comparison is connected but cannot supply bare-attribute statistics");
    // Source uses the global condition sequence even for repeated output
    // identities. This metadata-only adversarial fixture distinguishes that
    // contract from a new per-dimension graph algorithm.
    auto shared_dim = make<Source>(c::LogicalPlan::Attributes{f.f1, f.k1, f.k2},
        c::Statistics(100, c::BigInt(3), c::AttributeMap<c::ColumnStat>({{f.f1, column(3)}})));
    check(detect->find_star_joins({f.fact, f.dim1, shared_dim}, {f.eq(f.f1, f.k1), f.less(f.f2, f.k2)}) ==
        Plans({f.fact, f.dim1, shared_dim}), "global exists may use another dimension's equality; do not silently redesign graph qualification");
    auto reversed = f.conditions(); for (auto &condition : reversed) { auto comparison = cast<const c::BinaryComparison>(condition); condition = f.eq(comparison->right(), comparison->left()); }
    check(detect->find_star_joins(f.input(), reversed).size() == 4, "both orientations of fact/dimension predicates are accepted");
    // Input statistics errors remain visible; short-circuiting eligibility must
    // not read later leaves after an already ineligible access.
    f.snow->set_fail_stats(true);
    rejects([&] { detect->find_star_joins(f.input(), f.conditions()); }, "leaf statistics failed");
    auto input = f.input(); input[0] = make<c::Distinct>(f.dim1);
    check(detect->find_star_joins(input, f.conditions()).empty(), "eligibility failure short-circuits later statistics errors");
    f.snow->set_fail_stats(false);
    auto tie = source(4, {{f.k2, column(4)}});
    input = f.input(); input[1] = tie;
    auto tied_conditions = f.conditions(); tied_conditions.push_back(f.local());
    check(plans_of(detect->reorder_star_joins(inner_inputs(input), tied_conditions)) == Plans({f.fact, f.dim1, tie, f.dim3}), "stable sorting retains original order of equal cardinalities");
    auto events=make<Events>();
    auto first = make<ReferenceProbe>(f.f1, f.k1, "first", 2, events);
    auto second = make<ReferenceProbe>(f.f2, f.k2, "second", 1, events);
    rejects([&] { detect->find_star_joins(f.input(), {first, second}); }, "second references failed");
    check(events->values() == std::vector<std::string>({"first", "second"}), "finish the entire left-side filter pass before any right-side reference inspection");
    const c::BigInt huge(std::string("1") + std::string(400, '0'));
    auto huge_fact = source(huge * 100, {{f.f1, column(2)}, {f.f2, column(3)}});
    auto huge_dim = source(huge, {{f.k1, column(huge)}});
    auto small_dim = source(3, {{f.k2, column(3)}});
    check(std::isinf(huge.convert_to<double>()) && detect->find_star_joins({huge_fact, huge_dim, small_dim}, {f.eq(f.f1, f.k1), f.eq(f.f2, f.k2)}).empty(),
        "source Inf/Inf uniqueness is NaN rather than exact-decimal proof");
}
}

TEST(CatalystStarSchemaDetection, SourceTopologies) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](PlanningOwnerAccess &) {
        Fixture f;
        source_topologies(f);
    });
}

TEST(CatalystStarSchemaDetection, AccessAndSelectivity) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](PlanningOwnerAccess &) {
        Fixture f;
        access_and_selectivity(f);
    });
}

TEST(CatalystStarSchemaDetection, MetadataBoundaries) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](PlanningOwnerAccess &) {
        Fixture f;
        metadata_boundaries(f);
    });
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
