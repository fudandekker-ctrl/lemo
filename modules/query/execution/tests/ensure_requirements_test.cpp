#include "gtest_runner.hpp"
#include "lemo/execution/exchange/ensure_requirements.hpp"
#include "lemo/execution/exchange/broadcast_exchange_exec.hpp"
#include "lemo/execution/exchange/validate_requirements.hpp"
#include "lemo/execution/sort_exec.hpp"
#include "lemo/execution/range_exec.hpp"
#include "lemo/catalyst/plans/logical/logical_plan.hpp"
#include <iostream>
#include "../../catalyst/tests/planner_conf_fixture.hpp"
#include "managed_physical_fixture.hpp"

namespace {
namespace c = lemo::catalyst;
namespace e = lemo::execution;
namespace x = e::exchange;
using lemo::test::physical::make;
using lemo::test::physical::cast;
using Identity = lemo::test::physical::Identity;
using Keys = c::Expression::Children;
using Dist = x::EnsureRequirements::DistributionPtr;
using Orders = c::SortOrder::Ordering;
using Plan = e::SparkPlan;
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
template<class F> void rejects(F f) { try { f(); } catch (const std::exception &) { return; } throw std::runtime_error("expected rejection"); }
auto key(const char *name) { return make<c::AttributeReference>(name, duckdb::LogicalType::INTEGER); }
Orders asc(Keys keys) { Orders result; for (auto &k : keys) result.push_back(make<c::SortOrder>(k, c::SortDirection::ascending())); return result; }
// Immutable metadata fixture. It has no sorting, shuffle, join or data evaluator.
class Properties final : public Plan {
    using StoredChildren = std::vector<cppgc::Member<const Plan>>;
    using StoredOrders = c::FieldCodec<Orders>::Stored;
    using StoredDist = c::FieldCodec<std::vector<Dist>>::Stored;
    using StoredRequiredOrders = c::FieldCodec<std::vector<Orders>>::Stored;
    struct GCArgs {
        PreparedOrigin origin;
        std::tuple<StoredChildren, cppgc::Member<const c::Partitioning>, StoredOrders,
            StoredDist, StoredRequiredOrders, cppgc::Member<const Identity>> fields;
    };
    friend struct c::NodeFactory<Properties>;
    static GCArgs prepare(e::PlanningOwnerAccess &access, Children children = {}, c::PartitioningPtr partitioning = {},
        Orders ordering = {}, std::vector<Dist> required = {}, std::vector<Orders> required_orders = {},
        e::PlanningBorrow<const Identity> identity = {}) {
        if (!partitioning) partitioning = make<c::UnknownPartitioning>(0);
        if (!identity) identity = make<Identity>();
        return {capture_origin(), {c::FieldCodec<Children>::store(access, children), access.member(partitioning),
            c::FieldCodec<Orders>::store(access, ordering), c::FieldCodec<std::vector<Dist>>::store(access, required),
            c::FieldCodec<std::vector<Orders>>::store(access, required_orders), access.member(identity)}};
    }
public:
    Properties(e::PlanningOwnerAccess &access, GCArgs &&args) noexcept : Plan(access, std::move(args.origin)), fields_(std::move(args.fields)) {}
    c::PlanningChildrenView<const Plan> children() const override { return member_view(fields_.get<0>()); }
    Attributes output() const override { return {}; }
    c::PartitioningPtr output_partitioning() const override { return c::CurrentAccess::get().local(fields_.get<1>()); }
    Orders output_ordering() const override { auto access = c::CurrentAccess::get(); return c::FieldRead<StoredOrders>::read(access, fields_.get<2>()); }
    std::vector<Dist> required_child_distribution() const override { auto access = c::CurrentAccess::get(); return c::FieldRead<StoredDist>::read(access, fields_.get<3>()); }
    std::vector<Orders> required_child_ordering() const override { auto access = c::CurrentAccess::get(); return c::FieldRead<StoredRequiredOrders>::read(access, fields_.get<4>()); }
    std::string node_name() const override { return "Properties"; }
    std::string arg_string(int32_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
    void Trace(cppgc::Visitor *visitor) const override { Plan::Trace(visitor); fields_.Trace(visitor); }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children children) const override { return make<Properties>(children, output_partitioning(), output_ordering(), required_child_distribution(), required_child_ordering(), identity()); }
    Ptr copy_with_expressions(Expressions expressions) const override { check(expressions.empty(), "metadata has no expression fields"); return copy_with_children(Children(children().begin(), children().end())); }
    bool same_parameters(const Plan &p) const override { return identity() == static_cast<const Properties &>(p).identity(); }
    size_t parameter_hash() const override { return std::hash<const Identity *>{}(&*identity()); }
    e::PlanningRDD::Ptr do_execute() const override { throw std::logic_error("metadata fixture has no backend"); }
private:
    e::PlanningBorrow<const Identity> identity() const { return c::CurrentAccess::get().local(fields_.get<5>()); }
    c::PlanningFields<StoredChildren, cppgc::Member<const c::Partitioning>, StoredOrders,
        StoredDist, StoredRequiredOrders, cppgc::Member<const Identity>> fields_;
};
class StatsLeaf final : public c::LeafNode {
public:
    struct GCArgs { PreparedOrigin origin; PreparedChildren children; int64_t size; };
    friend struct c::NodeFactory<StatsLeaf>;
    static GCArgs prepare(e::PlanningOwnerAccess &access, int64_t size) { return {capture_origin(), prepare_children(access, {}), size}; }
public:
    StatsLeaf(e::PlanningOwnerAccess &access, GCArgs &&args) noexcept : LeafNode(access, std::move(args.origin), std::move(args.children)), size_(args.size) {}
    Attributes output() const override { return {}; }
    c::Statistics stats(const c::StatisticsOptions &) const override { return c::Statistics(size_); }
    std::string node_name() const override { return "StatsLeaf"; }
    std::string arg_string(int32_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children children) const override { check(children.empty(), "stats leaf"); return make<StatsLeaf>(size_); }
    Ptr copy_with_expressions(Expressions es) const override { check(es.empty(), "stats fields"); return make<StatsLeaf>(size_); }
    bool same_parameters(const c::LogicalPlan &p) const override { return size_ == static_cast<const StatsLeaf &>(p).size_; }
    size_t parameter_hash() const override { return size_; }
private: const int64_t size_;
};
Plan::Ptr leaf(c::PartitioningPtr partitioning, Orders ordering = {}) { return make<Properties>(Plan::Children{}, partitioning, ordering); }
auto hash(Keys keys, int count) { return make<c::HashPartitioning>(keys, count); }
auto clustered(Plan::Ptr l, Plan::Ptr r, Keys lk, Keys rk, bool ordering = true) {
    return make<Properties>(Plan::Children{l, r}, make<c::UnknownPartitioning>(0), Orders{},
        std::vector<Dist>{make<c::ClusteredDistribution>(lk), make<c::ClusteredDistribution>(rk)},
        std::vector<Orders>{ordering ? asc(lk) : Orders{}, ordering ? asc(rk) : Orders{}});
}
Plan::Ptr under_sort(Plan::Ptr p) { if (auto sort = cast<e::SortExec>(p)) { check(!sort->global(), "preparation sort is local"); return sort->child(); } return p; }
void hash_reuse_configuration() {
    auto a = key("a"), b = key("b");
    auto input = clustered(leaf(hash({a}, 4)), leaf(hash({b}, 4)), {a}, {b}, false);
    x::EnsureRequirementsOptions options;
    auto reused = make<x::EnsureRequirements>(true, Dist{}, options)->apply(input);
    check(!cast<x::ShuffleExchangeExec>(reused->children()[0]), "enabled reuse retains matching computed Hash");
    options.reuse_hash_partitioning = false;
    auto rule = make<x::EnsureRequirements>(true, Dist{}, options);
    auto prepared = rule->apply(input);
    check(bool(cast<x::ShuffleExchangeExec>(prepared->children()[0])) &&
        bool(cast<x::ShuffleExchangeExec>(prepared->children()[1])), "disabled reuse restores explicit Shuffle boundaries");
    check(x::ValidateRequirements::validate(*prepared), "disabled reuse must preserve required distributions");
    check(rule->apply(prepared)->fast_equals(*prepared), "existing explicit Exchange must not be duplicated");
    auto collection = make<c::PartitioningCollection>(std::vector<c::PartitioningPtr>{hash({a}, 4), hash({b}, 4)});
    auto collected = rule->apply(clustered(leaf(collection), leaf(hash({b}, 4)), {a}, {b}, false));
    check(bool(cast<x::ShuffleExchangeExec>(collected->children()[0])) && x::ValidateRequirements::validate(*collected),
        "disabled reuse also covers inherited Hash alternatives in a PartitioningCollection");
    auto single = rule->apply(clustered(leaf(c::SinglePartition::instance()), leaf(c::SinglePartition::instance()), {a}, {b}, false));
    check(!cast<x::ShuffleExchangeExec>(single->children()[0]), "single partition already contains the complete key domain");
}
void ordinary_and_root() {
    auto a = key("a"), b = key("b");
    x::EnsureRequirementsOptions options; options.num_shuffle_partitions = 10; options.default_num_shuffle_partitions = 8;
    auto rule = make<x::EnsureRequirements>(true, Dist{}, options);
    auto input = leaf(make<c::UnknownPartitioning>(0));
    check(rule->apply(input) == input, "leaf does not acquire a shuffle");
    auto global = make<e::SortExec>(asc({a}), true, input);
    auto prepared = cast<e::SortExec>(rule->apply(global));
    auto exchange = cast<x::ShuffleExchangeExec>(prepared->child());
    check(exchange && exchange->child() == input && exchange->output_partitioning()->num_partitions() == 10 &&
        cast<c::RangePartitioning>(exchange->output_partitioning()), "global sort gets range shuffle at requested parallelism");
    check(x::ValidateRequirements::validate(*prepared) && rule->apply(prepared)->fast_equals(*prepared), "requirements pass and preparation is idempotent");
    auto without_elimination = cast<e::SortExec>(make<x::EnsureRequirements>(false,Dist{},options)->apply(global));
    check(without_elimination && cast<x::ShuffleExchangeExec>(without_elimination->child()) &&
        x::ValidateRequirements::validate(*without_elimination), "disabling optional repartition elimination retains necessary preparation");

    const auto range = make<e::RangeExec>(make<c::Range>(0, 10, 1, 3));
    const auto range_order = range->range()->output_ordering().front();
    const auto type = range_order->data_type();
    const auto ascending = range_order->with_native_binding({type, type});
    const auto descending = make<c::SortOrder>(range_order->child(), c::SortDirection::descending())
        ->with_native_binding({type, type});
    const auto reversed = cast<e::SortExec>(rule->apply(make<e::SortExec>(Orders{descending}, true, range)));
    check(reversed && cast<x::ShuffleExchangeExec>(reversed->child()),
        "reverse global Sort needs a new Range Shuffle");
    const auto nulls_last = make<c::SortOrder>(range_order->child(), c::SortDirection::ascending(),
        c::NullOrdering::nulls_last())->with_native_binding({type, type});
    const auto different_nulls = cast<e::SortExec>(rule->apply(make<e::SortExec>(Orders{nulls_last}, true, range)));
    check(different_nulls && cast<x::ShuffleExchangeExec>(different_nulls->child()),
        "a different NULL ordering does not match the Range distribution");
    const auto ordered = cast<e::SortExec>(rule->apply(make<e::SortExec>(Orders{ascending}, true, range)));
    check(ordered && ordered->child() == range,
        "matching global Sort must reuse Range partitioning with a bound ordering key");

    auto all = make<Properties>(Plan::Children{input}, make<c::UnknownPartitioning>(0), Orders{},
        std::vector<Dist>{make<c::AllTuples>()}, std::vector<Orders>{Orders{}});
    auto single = rule->apply(all)->children()[0];
    check(bool(cast<c::SinglePartition>(single->output_partitioning())), "AllTuples is an explicit necessary single partition");
    auto already = leaf(hash({a}, 6), asc({a}));
    auto unary = make<Properties>(Plan::Children{already}, make<c::UnknownPartitioning>(0), Orders{},
        std::vector<Dist>{make<c::ClusteredDistribution>(Keys{a})}, std::vector<Orders>{asc({a})});
    check(rule->apply(unary) == unary, "satisfied distribution and ordering do not insert nodes");
    auto root_by_col = make<x::EnsureRequirements>(true, make<c::ClusteredDistribution>(Keys{a}), options);
    auto root = cast<x::ShuffleExchangeExec>(root_by_col->apply(input));
    check(root && root->shuffle_origin() == x::ShuffleOrigin::REPARTITION_BY_COL && root->output_partitioning()->num_partitions() == 10, "root unnumbered requirement preserves source origin");
    auto root_by_num = make<x::EnsureRequirements>(true, make<c::ClusteredDistribution>(Keys{a}, false, 4), options);
    root = cast<x::ShuffleExchangeExec>(root_by_num->apply(input));
    check(root && root->shuffle_origin() == x::ShuffleOrigin::REPARTITION_BY_NUM && root->output_partitioning()->num_partitions() == 4, "root numbered requirement uses explicit count");
    auto bad = make<Properties>(Plan::Children{input});
    rejects([&] { rule->apply(bad); });
    options.num_shuffle_partitions = 0;
    rejects([&] { auto invalid = make<x::EnsureRequirements>(true, Dist{}, options); });
}
void co_partition_matrix() {
    auto a = key("a"), b = key("b"), aa = key("aa"), bb = key("bb");
    x::EnsureRequirementsOptions options; options.num_shuffle_partitions = 10; options.default_num_shuffle_partitions = 8;
    auto rule = make<x::EnsureRequirements>(true, Dist{}, options);
    auto run = [&](Plan::Ptr l, Plan::Ptr r, int expected_left, int expected_right) {
        auto result = rule->apply(clustered(l, r, {a,b}, {aa,bb}));
        check(x::ValidateRequirements::validate(*result), "prepared clustered matrix validates");
        const auto actual_left = under_sort(result->children()[0])->output_partitioning()->num_partitions();
        const auto actual_right = under_sort(result->children()[1])->output_partitioning()->num_partitions();
        if (actual_left != expected_left || actual_right != expected_right)
            throw std::runtime_error("source coordinated partition counts: actual " + std::to_string(actual_left) + "," + std::to_string(actual_right) +
                " expected " + std::to_string(expected_left) + "," + std::to_string(expected_right));
        return result;
    };
    auto left = leaf(hash({a,b}, 5)), right = leaf(hash({aa,bb}, 6));
    auto result = run(left, right, 6, 6);
    check(under_sort(result->children()[1]) == right, "choose existing maximum non-exchange parallelism without reshuffling it");
    auto retained = make<x::EnsureRequirements>(false, Dist{}, options)->apply(
        clustered(left, right, {a,b}, {aa,bb}));
    const auto left_sort = cast<e::SortExec>(retained->children()[0]);
    const auto right_sort = cast<e::SortExec>(retained->children()[1]);
    check(left_sort && right_sort && !left_sort->global() && !right_sort->global() &&
        cast<x::ShuffleExchangeExec>(left_sort->child()) &&
        left_sort->child()->output_partitioning()->num_partitions() == 6 && right_sort->child() == right &&
        x::ValidateRequirements::validate(*retained),
        "disabling repartition elimination keeps the necessary two-key repartition and both local sorts");
    auto l_shuffle = make<x::ShuffleExchangeExec>(hash({a,b}, 7), leaf(make<c::UnknownPartitioning>(0)), x::ShuffleOrigin::REPARTITION_BY_NUM, 2048);
    result = run(l_shuffle, right, 6, 6);
    auto replaced = cast<x::ShuffleExchangeExec>(under_sort(result->children()[0]));
    check(replaced && replaced->child() == l_shuffle->child() && replaced->shuffle_origin() == x::ShuffleOrigin::REPARTITION_BY_NUM &&
        replaced->advisory_partition_size() == 2048, "existing concrete shuffle replaced without nesting and retains origin/advisory");
    auto r_shuffle = make<x::ShuffleExchangeExec>(hash({aa,bb}, 6), leaf(make<c::UnknownPartitioning>(0)));
    run(l_shuffle, r_shuffle, 10, 10); // all need shuffle, candidates below default 8
    run(leaf(hash({a,b}, 9)), leaf(make<c::UnknownPartitioning>(8)), 9, 9); // initial=10 vs default=8
    auto larger_shuffle = make<x::ShuffleExchangeExec>(hash({aa,bb}, 120), leaf(make<c::UnknownPartitioning>(0)));
    run(leaf(hash({a,b}, 100)), larger_shuffle, 100, 100); // existing no-exchange wins over 120
    run(leaf(c::SinglePartition::instance()), leaf(make<c::RangePartitioning>(asc({aa}), 10)), 10, 10);
    run(leaf(hash({a,b}, 10)), leaf(make<c::RangePartitioning>(asc({aa}), 5)), 10, 10);
    auto collection = make<c::PartitioningCollection>(std::vector<c::PartitioningPtr>{hash({b,a}, 11), hash({a,b}, 11)});
    run(leaf(collection), leaf(hash({aa,bb}, 5)), 5, 5); // strict collection: not all specs can create a peer
    auto relaxed = options; relaxed.shuffle_spec.require_all_cluster_keys_for_co_partition = false;
    result = make<x::EnsureRequirements>(true,Dist{},relaxed)->apply(clustered(leaf(collection), leaf(hash({aa,bb},5)), {a,b}, {aa,bb}));
    check(result->children()[0]->output_partitioning()->num_partitions() == 11 && result->children()[1]->output_partitioning()->num_partitions() == 11,
        "relaxed key-order policy permits collection candidate with better parallelism");
    auto created = cast<c::HashPartitioning>(under_sort(result->children()[1])->output_partitioning());
    check(created && created->expressions()[0]->semantic_equals(*bb) && created->expressions()[1]->semantic_equals(*aa), "best collection creates peer keys by clustering positions");
    // Co-partition clustered subset even with an unrelated third input.
    auto extra = leaf(make<c::UnknownPartitioning>(0));
    auto mixed = make<Properties>(Plan::Children{left,right,extra}, make<c::UnknownPartitioning>(0), Orders{},
        std::vector<Dist>{make<c::ClusteredDistribution>(Keys{a,b}),make<c::ClusteredDistribution>(Keys{aa,bb}),make<c::UnspecifiedDistribution>()},
        std::vector<Orders>{Orders{},Orders{},Orders{}});
    result = rule->apply(mixed);
    check(result->children()[0]->output_partitioning()->num_partitions() == 6 && result->children()[1] == right && result->children()[2] == extra, "clustered subset coordination is independent of other requirements");
}
void single_and_repartition() {
    auto a = key("a"), b = key("b");
    x::EnsureRequirementsOptions options; options.num_shuffle_partitions = 20; options.default_num_shuffle_partitions = 20; options.max_single_partition_bytes = 100;
    auto rule = make<x::EnsureRequirements>(true, Dist{}, options);
    auto single = leaf(c::SinglePartition::instance());
    auto shuffle = make<x::ShuffleExchangeExec>(hash({a},10), leaf(make<c::UnknownPartitioning>(0)));
    auto result = rule->apply(clustered(shuffle,single,{a},{b},false));
    check(result->children()[0]->output_partitioning()->num_partitions() == 20 && result->children()[1]->output_partitioning()->num_partitions() == 20, "SPARK-40703 minimum parallelism for shuffle and single");
    result = rule->apply(clustered(leaf(hash({a},10)),single,{a},{b},false));
    check(result->children()[0]->output_partitioning()->num_partitions() == 10 && result->children()[1]->output_partitioning()->num_partitions() == 10, "SPARK-40703 non-shuffle side avoids unnecessary shuffle");
    for (int64_t size : {100,101}) {
        auto l = leaf(c::SinglePartition::instance()), r = leaf(c::SinglePartition::instance());
        l->set_logical_link(make<StatsLeaf>(size)); r->set_logical_link(make<StatsLeaf>(size));
        result = rule->apply(clustered(l,r,{a},{b},false));
        check(result->children()[0]->output_partitioning()->num_partitions() == (size == 100 ? 1 : 20), "SPARK-41986 exact statistics threshold");
    }
    auto l = leaf(c::SinglePartition::instance()), r = leaf(c::SinglePartition::instance());
    auto plan = clustered(l,r,{a},{b},false);
    check(rule->apply(plan) == plan, "missing logical links preserve source forall semantics");
    auto same = leaf(hash({a},7));
    auto user = make<x::ShuffleExchangeExec>(hash({a},7),same,x::ShuffleOrigin::REPARTITION_BY_COL,4096);
    check(rule->apply(user) == same, "redundant user hash repartition removed");
    check(make<x::EnsureRequirements>(false,Dist{},options)->apply(user) == user, "AQE retention flag preserves user shuffle");
    auto needed = make<x::ShuffleExchangeExec>(hash({a},7),same);
    check(rule->apply(needed) == needed, "internal origin not eliminated by user-repartition rule");
    auto collection = leaf(make<c::PartitioningCollection>(std::vector<c::PartitioningPtr>{hash({a},7),hash({a,a},7)}));
    check(rule->apply(make<x::ShuffleExchangeExec>(hash({a},7),collection,x::ShuffleOrigin::REPARTITION_BY_NUM)) == collection, "repartition elimination searches collection recursively");
    check(rule->apply(make<x::ShuffleExchangeExec>(hash({a,a},7),same,x::ShuffleOrigin::REPARTITION_BY_NUM))->children()[0] == same, "duplicate key structure is not silently collapsed");
}
// Observes only the abstract mode canonicalization contract, without a hash
// relation implementation or broadcast payload.
class CanonicalMode final : public e::PlanningHeapObject, public c::BroadcastMode {
    struct GCArgs { int identity; };
    friend struct c::NodeFactory<CanonicalMode>;
    static GCArgs prepare(e::PlanningOwnerAccess &, int identity) { return {identity}; }
public:
    CanonicalMode(e::PlanningOwnerAccess &access, GCArgs &&args) noexcept : PlanningHeapObject(access), identity_(args.identity) {}
    void Trace(cppgc::Visitor *visitor) const override { PlanningHeapObject::Trace(visitor); c::BroadcastMode::Trace(visitor); }
    Ptr canonicalized() const override { return make<CanonicalMode>(0); }
protected:
    bool same_parameters(const c::BroadcastMode &other) const override { return identity_ == static_cast<const CanonicalMode &>(other).identity_; }
private: const int identity_;
};
void broadcast() {
    auto input = leaf(make<c::UnknownPartitioning>(0), asc({key("sort")}));
    auto mode = c::IdentityBroadcastMode::instance();
    auto parent = make<Properties>(Plan::Children{input}, make<c::UnknownPartitioning>(0), Orders{},
        std::vector<Dist>{make<c::BroadcastDistribution>(mode)},std::vector<Orders>{Orders{}});
    auto result = make<x::EnsureRequirements>()->apply(parent);
    auto exchange = cast<x::BroadcastExchangeExec>(result->children()[0]);
    check(exchange && exchange->mode() == mode && exchange->child() == input && exchange->output_ordering().empty(), "broadcast requirement creates broadcast node, not single ordinary task");
    check(x::ValidateRequirements::validate(*result), "broadcast distribution validates");
    auto clone = cast<x::BroadcastExchangeExec>(exchange->clone());
    check(clone && clone->fast_equals(*exchange) && clone->same_result(*exchange) && clone->hash_code() == exchange->hash_code(), "broadcast copy and mode canonicalization");
    check(exchange->expressions().empty(), "BroadcastMode is not an Expression Product field");
    auto first = make<x::BroadcastExchangeExec>(make<CanonicalMode>(1), input);
    auto second = make<x::BroadcastExchangeExec>(make<CanonicalMode>(2), input);
    check(!first->fast_equals(*second) && first->same_result(*second), "broadcast canonicalization explicitly normalizes its opaque mode");
    auto reused = make<x::ReusedExchangeExec>(Plan::Attributes{},first);
    check(reused->same_result(*second), "reused broadcast uses original mode canonicalization");

    rejects([&] { exchange->execute(); }); rejects([&] { exchange->execute_broadcast_value(); });
    rejects([&] { make<x::BroadcastExchangeExec>(nullptr,input); });
}
}

TEST(SparkEnsureRequirements, HashReuseConfiguration) {
    lemo::test::physical::owner_run([] {
        hash_reuse_configuration();
    });
}

TEST(SparkEnsureRequirements, OrdinaryAndRoot) {
    lemo::test::physical::owner_run([] {
        ordinary_and_root();
    });
}

TEST(SparkEnsureRequirements, CoPartitionMatrix) {
    lemo::test::physical::owner_run([] {
        co_partition_matrix();
    });
}

TEST(SparkEnsureRequirements, SingleAndRepartition) {
    lemo::test::physical::owner_run([] {
        single_and_repartition();
    });
}

TEST(SparkEnsureRequirements, Broadcast) {
    lemo::test::physical::owner_run([] {
        broadcast();
    });
}

int main(int argc, char **argv) {
    lemo::test::initialize_planner_conf();
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
