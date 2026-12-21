#include "gtest_runner.hpp"
#include "lemo/execution/exchange/validate_requirements.hpp"
#include "lemo/catalyst/expressions/named_expression.hpp"
#include <iostream>

namespace {
namespace c = lemo::catalyst;
namespace e = lemo::execution;
using V = e::exchange::ValidateRequirements;
using Keys = c::Expression::Children;
using Dist = e::PlanningBorrow<const c::Distribution>;
using Orders = c::SortOrder::Ordering;
void check(bool v, const char *s) { if (!v) throw std::runtime_error(s); }
template<class T, class... Args> auto make_node(Args &&...args) {
    auto access = c::CurrentAccess::get(); return c::NodeFactory<T>::make(access, std::forward<Args>(args)...);
}
template<class F> void rejects(F f) { try { f(); } catch (const std::exception &) { return; } throw std::runtime_error("expected contract failure"); }
auto key(const std::string &s) { return make_node<c::AttributeReference>(s, duckdb::LogicalType::INTEGER); }
Orders ascending(const Keys &keys) { Orders result; for (const auto &k : keys) result.push_back(make_node<c::SortOrder>(k, c::SortDirection::ascending())); return result; }
// Configured properties only. No fake sorting, join, shuffle or compute.
class Properties final : public e::SparkPlan {
    using StoredChildren = std::vector<cppgc::Member<const e::SparkPlan>>;
    using StoredOrdering = std::vector<cppgc::Member<const c::SortOrder>>;
    using StoredDistribution = std::vector<cppgc::Member<const c::Distribution>>;
    using Stored = std::tuple<StoredChildren, cppgc::Member<const c::Partitioning>, StoredOrdering,
        StoredDistribution, std::vector<StoredOrdering>, int, int, bool, bool>;
    struct GCArgs { PreparedOrigin origin; Stored fields; };
    friend struct lemo::catalyst::NodeFactory<Properties>;
    static GCArgs prepare(e::PlanningOwnerAccess &access, Children children = {},
            c::PartitioningPtr partitioning = make_node<c::UnknownPartitioning>(0),
            Orders ordering = {}, std::vector<Dist> required = {}, std::vector<Orders> required_orders = {}) {
        return {capture_origin(), {c::FieldCodec<Children>::store(access, children), access.member(partitioning),
            c::FieldCodec<Orders>::store(access, ordering), c::FieldCodec<std::vector<Dist>>::store(access, required),
            c::FieldCodec<std::vector<Orders>>::store(access, required_orders), 0, 0, false, false}};
    }
public:
    Properties(e::PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : SparkPlan(access, std::move(args.origin)), fields_(std::make_tuple(std::move(args.fields))) {}
    c::PlanningChildrenView<const e::SparkPlan> children() const override { return this->member_view(std::get<0>(fields_.get<0>())); }
    Attributes output() const override { return {}; }
    c::PartitioningPtr output_partitioning() const override {
        ++std::get<6>(fields_.get<0>());
        if (std::get<8>(fields_.get<0>())) throw std::runtime_error("outputPartitioning failure");
        return partitioning();
    }
    Orders output_ordering() const override { auto access = c::CurrentAccess::get(); return c::FieldRead<StoredOrdering>::read(access, std::get<2>(fields_.get<0>())); }
    std::vector<Dist> required_child_distribution() const override {
        ++std::get<5>(fields_.get<0>());
        if (std::get<7>(fields_.get<0>())) throw std::runtime_error("requiredDistribution failure");
        auto access = c::CurrentAccess::get(); return c::FieldRead<StoredDistribution>::read(access, std::get<3>(fields_.get<0>()));
    }
    std::vector<Orders> required_child_ordering() const override { auto access = c::CurrentAccess::get(); return c::FieldRead<std::vector<StoredOrdering>>::read(access, std::get<4>(fields_.get<0>())); }
    std::string node_name() const override { return "Properties"; }
    std::string arg_string(int32_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
    int requirements_reads() const { return std::get<5>(fields_.get<0>()); }
    int partition_reads() const { return std::get<6>(fields_.get<0>()); }
    void throw_requirements(bool value) const { std::get<7>(fields_.get<0>()) = value; }
    void throw_partition(bool value) const { std::get<8>(fields_.get<0>()) = value; }
    void Trace(cppgc::Visitor *visitor) const override { SparkPlan::Trace(visitor); fields_.Trace(visitor); }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children children) const override {
        auto access = c::CurrentAccess::get();
        auto required = c::FieldRead<StoredDistribution>::read(access, std::get<3>(fields_.get<0>()));
        return make_node<Properties>(children, partitioning(), output_ordering(), std::move(required), required_child_ordering());
    }
    Ptr copy_with_expressions(Expressions expressions) const override { check(expressions.empty(), "property fixture has no compute expressions"); auto values = children(); return copy_with_children({values.begin(), values.end()}); }
    bool same_parameters(const e::SparkPlan &plan) const override { return this == &plan; }
    size_t parameter_hash() const override { return 0; }
    e::PlanningRDD::Ptr do_execute() const override { throw std::logic_error("no native data backend in metadata fixture"); }
private:
    c::PartitioningPtr partitioning() const { return c::CurrentAccess::get().local(std::get<1>(fields_.get<0>())); }
    mutable c::PlanningFields<Stored> fields_;
};
e::PlanningBorrow<const Properties> clustered(e::SparkPlan::Ptr l, e::SparkPlan::Ptr r, Keys lk, Keys rk) {
    auto provided = make_node<c::PartitioningCollection>(std::vector<c::PartitioningPtr>{l->output_partitioning(), r->output_partitioning()});
    return make_node<Properties>(e::SparkPlan::Children{l,r}, provided, ascending(lk),
        std::vector<Dist>{make_node<c::ClusteredDistribution>(lk), make_node<c::ClusteredDistribution>(rk)},
        std::vector<Orders>{ascending(lk), ascending(rk)});
}
e::PlanningBorrow<const Properties> leaf(Keys partition_keys, Keys order_keys, int count) {
    return make_node<Properties>(e::SparkPlan::Children{}, make_node<c::HashPartitioning>(partition_keys, count), ascending(order_keys));
}
Keys select(const Keys &keys, const std::vector<int> &positions) { Keys result; for (auto i : positions) result.push_back(keys.at(i)); return result; }
void upstream_flat_matrix() {
    auto test = [&](std::vector<int> join, std::vector<int> left, std::vector<int> right, int ln, int rn, bool expected) {
        Keys a{key("a1"),key("b1"),key("c1")}, b{key("a2"),key("b2"),key("c2")};
        auto lk = select(a, join), rk = select(b, join);
        auto l = leaf(select(a,left), lk, ln), r = leaf(select(b,right), rk, rn);
        // Leave root guarantee unknown here so inconsistent child counts can be
        // rejected by ValidateRequirements rather than by Collection construction.
        auto plan = make_node<Properties>(e::SparkPlan::Children{l,r}, make_node<c::UnknownPartitioning>(0), Orders{},
            std::vector<Dist>{make_node<c::ClusteredDistribution>(lk), make_node<c::ClusteredDistribution>(rk)}, std::vector<Orders>{ascending(lk),ascending(rk)});
        check(V::validate(*plan) == expected, "fixed ValidateRequirementsSuite flat matrix");
    };
    test({0,1,2},{1},{1},5,5,true);
    test({0,1,2},{2,0,1},{2,0,1},5,5,true);
    test({0,1,2},{1,0},{0,1},5,5,false);
    test({0,1,2},{1},{1,2},5,5,false);
    test({1,2},{1,0},{1,0},5,5,false);
    test({0,1,2},{0,1,2},{0,1,2},12,10,false);
    auto a = key("a"), b = key("b");
    auto one_hash = leaf({a},{a},1);
    auto single = make_node<Properties>(e::SparkPlan::Children{}, c::SinglePartition::instance(), ascending({b}));
    check(V::validate(*clustered(one_hash,single,{a},{b})), "source Hash(1) / Single compatible");
}
void upstream_nested_matrix() {
    auto test = [&](std::vector<std::pair<int,int>> first, std::vector<std::pair<int,int>> second, bool success) {
        Keys a{key("a1"),key("b1"),key("c1")}, b{key("a2"),key("b2"),key("c2")}, d{key("a3"),key("b3"),key("c3")};
        Keys ab=a; ab.insert(ab.end(), b.begin(), b.end()); Keys k1,k2,k3,k4;
        for (auto p : first) { k1.push_back(a.at(p.first)); k2.push_back(b.at(p.second)); }
        for (auto p : second) { k3.push_back(d.at(p.first)); k4.push_back(ab.at(p.second)); }
        auto inner=clustered(leaf(k1,k1,5),leaf(k2,k2,5),k1,k2);
        check(V::validate(*clustered(leaf(k3,k3,5),inner,k3,k4)) == success, "fixed ValidateRequirementsSuite nested collection matrix");
    };
    test({{0,0},{1,1}},{{0,0},{1,1}},true);
    // Source SMJ retains ordering equivalences from BOTH sides. Model that
    // property when selecting the right-side output of an inner collection.
    Keys a{key("a"),key("b")}, b{key("c"),key("d")}, d{key("e"),key("f")};
    auto l=leaf(a,a,5), r=leaf(b,b,5);
    Orders equiv;
    for (size_t i=0;i<a.size();++i) equiv.push_back(make_node<c::SortOrder>(a[i],c::SortDirection::ascending(),Keys{b[i]}));
    auto inner=make_node<Properties>(e::SparkPlan::Children{l,r},make_node<c::PartitioningCollection>(std::vector<c::PartitioningPtr>{l->output_partitioning(),r->output_partitioning()}),equiv,std::vector<Dist>{make_node<c::ClusteredDistribution>(a),make_node<c::ClusteredDistribution>(b)},std::vector<Orders>{ascending(a),ascending(b)});
    check(V::validate(*clustered(leaf(d,d,5),inner,d,b)), "nested use of second partitioning alternative and ordering equivalences");
    test({{0,0},{1,1}},{{1,1},{0,0}},false);
    test({{0,0},{1,1}},{{1,4},{0,3}},false);
    test({{1,1}},{{2,2},{1,1}},false);
    test({{1,1}},{{2,5},{1,4}},false);
    test({{2,2},{1,1}},{{2,2}},false);
    test({{2,2},{1,1}},{{2,5}},false);
}
void ordering_root_and_errors() {
    auto a=key("a"), b=key("b");
    auto child=leaf({a},{a,b},8);
    auto parent=[&](Orders orders, Dist dist) { return make_node<Properties>(e::SparkPlan::Children{child},make_node<c::UnknownPartitioning>(0),Orders{},std::vector<Dist>{std::move(dist)},std::vector<Orders>{orders}); };
    check(V::validate(*parent(ascending({a}),make_node<c::UnspecifiedDistribution>())), "ordering prefix accepted");
    check(!V::validate(*parent(ascending({b}),make_node<c::UnspecifiedDistribution>())), "wrong ordering rejected");
    check(!V::validate(*parent({make_node<c::SortOrder>(a,c::SortDirection::descending())},make_node<c::UnspecifiedDistribution>())), "direction respected");
    check(!V::validate(*parent({make_node<c::SortOrder>(a,c::SortDirection::ascending(),c::NullOrdering::nulls_last())},make_node<c::UnspecifiedDistribution>())), "null order respected");
    check(!V::validate(*parent({},make_node<c::AllTuples>())), "distributed input cannot satisfy AllTuples");
    check(V::validate(*child,*make_node<c::ClusteredDistribution>(Keys{a})) && !V::validate(*child,*make_node<c::AllTuples>()), "root distribution overload");
    auto unknown=make_node<Properties>(); check(V::validate(*unknown) && !V::validate(*unknown,*make_node<c::AllTuples>()), "unknown leaf is not implicitly single");
    check(unknown->SparkPlan::required_child_distribution().empty(), "default leaf has no child distributions");
    auto invalid_leaf = make_node<Properties>(e::SparkPlan::Children{}, make_node<c::UnknownPartitioning>(0),
        Orders{}, std::vector<Dist>{make_node<c::UnspecifiedDistribution>()});
    rejects([&] { V::validate(*invalid_leaf); });
    auto unconstrained = parent({}, make_node<c::UnspecifiedDistribution>());
    check(V::validate(*unconstrained), "unconstrained unary input passes");
    const auto reads = child->partition_reads();
    child->throw_partition(true);
    rejects([&] { V::validate(*unconstrained); });
    child->throw_partition(false);
    check(child->partition_reads() == reads + 1 && V::validate(*unconstrained),
        "unconstrained child properties are read anew across validation calls");
    auto malformed=make_node<Properties>(e::SparkPlan::Children{child});
    rejects([&] { V::validate(*malformed); });
    auto only_order_arity=make_node<Properties>(e::SparkPlan::Children{child},make_node<c::UnknownPartitioning>(0),Orders{},std::vector<Dist>{make_node<c::UnspecifiedDistribution>()});
    rejects([&] { V::validate(*only_order_arity); });
    auto invalid=parent(ascending({b}),make_node<c::UnspecifiedDistribution>());
    auto bottom_up=make_node<Properties>(e::SparkPlan::Children{invalid}); bottom_up->throw_requirements(true); bottom_up->throw_partition(true);
    check(!V::validate(*bottom_up,*make_node<c::AllTuples>()) && bottom_up->requirements_reads()==0 && bottom_up->partition_reads()==0, "recursive failure short circuits parent getters and root requirement");
    auto later_child=make_node<Properties>(); later_child->throw_requirements(true);
    auto stop_siblings=make_node<Properties>(e::SparkPlan::Children{invalid,later_child});
    check(!V::validate(*stop_siblings) && later_child->requirements_reads()==0, "children forall short circuits later siblings");
    auto third=leaf({a},{a},12);
    auto all_clustered=make_node<Properties>(e::SparkPlan::Children{child,child,third},make_node<c::UnknownPartitioning>(0),Orders{},std::vector<Dist>(3,make_node<c::ClusteredDistribution>(Keys{a})),std::vector<Orders>(3));
    check(!V::validate(*all_clustered), "compatibility checks all tail specs including third child");
    auto throwing=make_node<Properties>(); throwing->throw_partition(true);
    rejects([&] { V::validate(*throwing,*make_node<c::AllTuples>()); });
    check(!V::validate(*parent({},make_node<c::ClusteredDistribution>(Keys{b}))), "unsatisfied clustered key returns false");
    // A mixed list bypasses the co-partitioning branch in fixed Spark, even if
    // the two clustered sides differ; do not strengthen this into another rule.
    auto other=leaf({b},{b},12);
    auto mixed=make_node<Properties>(e::SparkPlan::Children{child,other,unknown},make_node<c::UnknownPartitioning>(0),Orders{},std::vector<Dist>{make_node<c::ClusteredDistribution>(Keys{a}),make_node<c::ClusteredDistribution>(Keys{b}),make_node<c::UnspecifiedDistribution>()},std::vector<Orders>(3));
    check(V::validate(*mixed), "source all-clustered gate excludes mixed requirements");
}
}

TEST(SparkValidateRequirements, UpstreamFlatMatrix) {
    e::PlanningHeapHost host;
    host.invoke([](e::PlanningOwnerAccess &) { upstream_flat_matrix(); });
    host.collect();
    host.close();
}

TEST(SparkValidateRequirements, UpstreamNestedMatrix) {
    e::PlanningHeapHost host;
    host.invoke([](e::PlanningOwnerAccess &) { upstream_nested_matrix(); });
    host.collect();
    host.close();
}

TEST(SparkValidateRequirements, OrderingRootAndErrors) {
    e::PlanningHeapHost host;
    host.invoke([](e::PlanningOwnerAccess &) { ordering_root_and_errors(); });
    host.collect();
    host.close();
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
