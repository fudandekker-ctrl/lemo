#include "cspark/execution/exchange/validate_requirements.hpp"
#include "cspark/catalyst/expressions/named_expression.hpp"
#include <iostream>

namespace {
namespace c = cspark::catalyst;
namespace e = cspark::execution;
using V = e::exchange::ValidateRequirements;
using Keys = c::Expression::Children;
using Dist = std::shared_ptr<const c::Distribution>;
using Orders = c::SortOrder::Ordering;
void check(bool v, const char *s) { if (!v) throw std::runtime_error(s); }
template<class F> void rejects(F f) { try { f(); } catch (const std::exception &) { return; } throw std::runtime_error("expected contract failure"); }
auto key(const std::string &s) { return std::make_shared<c::AttributeReference>(s, duckdb::LogicalType::INTEGER); }
Orders ascending(const Keys &keys) { Orders result; for (const auto &k : keys) result.push_back(std::make_shared<c::SortOrder>(k, c::SortDirection::ascending())); return result; }
// Configured properties only. No fake sorting, join, shuffle or compute.
class Properties final : public e::SparkPlan {
public:
    Properties(Children children = {}, c::PartitioningPtr partitioning = std::make_shared<c::UnknownPartitioning>(0),
               Orders ordering = {}, std::vector<Dist> required = {}, std::vector<Orders> required_orders = {})
        : children_(std::move(children)), partitioning_(std::move(partitioning)), ordering_(std::move(ordering)), required_(std::move(required)), required_orders_(std::move(required_orders)) {}
    const Children &children() const override { return children_; }
    Attributes output() const override { return {}; }
    c::PartitioningPtr output_partitioning() const override { ++partition_reads; if (throw_partition) throw std::runtime_error("outputPartitioning failure"); return partitioning_; }
    Orders output_ordering() const override { return ordering_; }
    std::vector<Dist> required_child_distribution() const override { ++requirements_reads; if (throw_requirements) throw std::runtime_error("requiredDistribution failure"); return required_; }
    std::vector<Orders> required_child_ordering() const override { return required_orders_; }
    std::string node_name() const override { return "Properties"; }
    std::string arg_string(size_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
    mutable int requirements_reads = 0, partition_reads = 0;
    bool throw_requirements = false, throw_partition = false;
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children cs) const override { return std::make_shared<Properties>(cs, partitioning_, ordering_, required_, required_orders_); }
    Ptr copy_with_expressions(Expressions es) const override { check(es.empty(), "property fixture has no compute expressions"); return copy_with_children(children_); }
    bool same_parameters(const e::SparkPlan &p) const override { return this == &p; }
    size_t parameter_hash() const override { return 0; }
    BatchRDDPtr do_execute() const override { throw std::logic_error("no native data backend in metadata fixture"); }
private:
    const Children children_;
    const c::PartitioningPtr partitioning_;
    const Orders ordering_;
    const std::vector<Dist> required_;
    const std::vector<Orders> required_orders_;
};
std::shared_ptr<Properties> clustered(e::SparkPlan::Ptr l, e::SparkPlan::Ptr r, Keys lk, Keys rk) {
    auto provided = std::make_shared<c::PartitioningCollection>(std::vector<c::PartitioningPtr>{l->output_partitioning(), r->output_partitioning()});
    return std::make_shared<Properties>(e::SparkPlan::Children{l,r}, provided, ascending(lk),
        std::vector<Dist>{std::make_shared<c::ClusteredDistribution>(lk), std::make_shared<c::ClusteredDistribution>(rk)},
        std::vector<Orders>{ascending(lk), ascending(rk)});
}
std::shared_ptr<Properties> leaf(Keys partition_keys, Keys order_keys, int count) {
    return std::make_shared<Properties>(e::SparkPlan::Children{}, std::make_shared<c::HashPartitioning>(partition_keys, count), ascending(order_keys));
}
Keys select(const Keys &keys, const std::vector<int> &positions) { Keys result; for (auto i : positions) result.push_back(keys.at(i)); return result; }
void upstream_flat_matrix() {
    auto test = [&](std::vector<int> join, std::vector<int> left, std::vector<int> right, int ln, int rn, bool expected) {
        Keys a{key("a1"),key("b1"),key("c1")}, b{key("a2"),key("b2"),key("c2")};
        auto lk = select(a, join), rk = select(b, join);
        auto l = leaf(select(a,left), lk, ln), r = leaf(select(b,right), rk, rn);
        // Leave root guarantee unknown here so inconsistent child counts can be
        // rejected by ValidateRequirements rather than by Collection construction.
        auto plan = std::make_shared<Properties>(e::SparkPlan::Children{l,r}, std::make_shared<c::UnknownPartitioning>(0), Orders{},
            std::vector<Dist>{std::make_shared<c::ClusteredDistribution>(lk), std::make_shared<c::ClusteredDistribution>(rk)}, std::vector<Orders>{ascending(lk),ascending(rk)});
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
    auto single = std::make_shared<Properties>(e::SparkPlan::Children{}, c::SinglePartition::instance(), ascending({b}));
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
    for (size_t i=0;i<a.size();++i) equiv.push_back(std::make_shared<c::SortOrder>(a[i],c::SortDirection::ascending(),Keys{b[i]}));
    auto inner=std::make_shared<Properties>(e::SparkPlan::Children{l,r},std::make_shared<c::PartitioningCollection>(std::vector<c::PartitioningPtr>{l->output_partitioning(),r->output_partitioning()}),equiv,std::vector<Dist>{std::make_shared<c::ClusteredDistribution>(a),std::make_shared<c::ClusteredDistribution>(b)},std::vector<Orders>{ascending(a),ascending(b)});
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
    auto parent=[&](Orders orders, Dist dist) { return std::make_shared<Properties>(e::SparkPlan::Children{child},std::make_shared<c::UnknownPartitioning>(0),Orders{},std::vector<Dist>{std::move(dist)},std::vector<Orders>{orders}); };
    check(V::validate(*parent(ascending({a}),std::make_shared<c::UnspecifiedDistribution>())), "ordering prefix accepted");
    check(!V::validate(*parent(ascending({b}),std::make_shared<c::UnspecifiedDistribution>())), "wrong ordering rejected");
    check(!V::validate(*parent({std::make_shared<c::SortOrder>(a,c::SortDirection::descending())},std::make_shared<c::UnspecifiedDistribution>())), "direction respected");
    check(!V::validate(*parent({std::make_shared<c::SortOrder>(a,c::SortDirection::ascending(),c::NullOrdering::nulls_last())},std::make_shared<c::UnspecifiedDistribution>())), "null order respected");
    check(!V::validate(*parent({},std::make_shared<c::AllTuples>())), "distributed input cannot satisfy AllTuples");
    check(V::validate(*child,c::ClusteredDistribution({a})) && !V::validate(*child,c::AllTuples()), "root distribution overload");
    auto unknown=std::make_shared<Properties>(); check(V::validate(*unknown) && !V::validate(*unknown,c::AllTuples()), "unknown leaf is not implicitly single");
    auto malformed=std::make_shared<Properties>(e::SparkPlan::Children{child});
    rejects([&] { V::validate(*malformed); });
    auto only_order_arity=std::make_shared<Properties>(e::SparkPlan::Children{child},std::make_shared<c::UnknownPartitioning>(0),Orders{},std::vector<Dist>{std::make_shared<c::UnspecifiedDistribution>()});
    rejects([&] { V::validate(*only_order_arity); });
    auto invalid=parent(ascending({b}),std::make_shared<c::UnspecifiedDistribution>());
    auto bottom_up=std::make_shared<Properties>(e::SparkPlan::Children{invalid}); bottom_up->throw_requirements=true; bottom_up->throw_partition=true;
    check(!V::validate(*bottom_up,c::AllTuples()) && bottom_up->requirements_reads==0 && bottom_up->partition_reads==0, "recursive failure short circuits parent getters and root requirement");
    auto later_child=std::make_shared<Properties>(); later_child->throw_requirements=true;
    auto stop_siblings=std::make_shared<Properties>(e::SparkPlan::Children{invalid,later_child});
    check(!V::validate(*stop_siblings) && later_child->requirements_reads==0, "children forall short circuits later siblings");
    auto third=leaf({a},{a},12);
    auto all_clustered=std::make_shared<Properties>(e::SparkPlan::Children{child,child,third},std::make_shared<c::UnknownPartitioning>(0),Orders{},std::vector<Dist>(3,std::make_shared<c::ClusteredDistribution>(Keys{a})),std::vector<Orders>(3));
    check(!V::validate(*all_clustered), "compatibility checks all tail specs including third child");
    auto throwing=std::make_shared<Properties>(); throwing->throw_partition=true;
    rejects([&] { V::validate(*throwing,c::AllTuples()); });
    check(!V::validate(*parent({},std::make_shared<c::ClusteredDistribution>(Keys{b}))), "unsatisfied clustered key returns false");
    // A mixed list bypasses the co-partitioning branch in fixed Spark, even if
    // the two clustered sides differ; do not strengthen this into another rule.
    auto other=leaf({b},{b},12);
    auto mixed=std::make_shared<Properties>(e::SparkPlan::Children{child,other,unknown},std::make_shared<c::UnknownPartitioning>(0),Orders{},std::vector<Dist>{std::make_shared<c::ClusteredDistribution>(Keys{a}),std::make_shared<c::ClusteredDistribution>(Keys{b}),std::make_shared<c::UnspecifiedDistribution>()},std::vector<Orders>(3));
    check(V::validate(*mixed), "source all-clustered gate excludes mixed requirements");
}
}
int main() { try { upstream_flat_matrix(); upstream_nested_matrix(); ordering_root_and_errors(); std::cout << "ValidateRequirements source contracts passed\n"; } catch (const std::exception &e) { std::cerr << e.what() << '\n'; return 1; } }
