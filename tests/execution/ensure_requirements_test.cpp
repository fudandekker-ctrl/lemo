#include "cspark/execution/exchange/ensure_requirements.hpp"
#include "cspark/execution/exchange/broadcast_exchange_exec.hpp"
#include "cspark/execution/exchange/validate_requirements.hpp"
#include "cspark/execution/sort_exec.hpp"
#include "cspark/catalyst/plans/logical/logical_plan.hpp"
#include <iostream>

namespace {
namespace c = cspark::catalyst;
namespace e = cspark::execution;
namespace x = e::exchange;
using Keys = c::Expression::Children;
using Dist = x::EnsureRequirements::DistributionPtr;
using Orders = c::SortOrder::Ordering;
using Plan = e::SparkPlan;
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
template<class F> void rejects(F f) { try { f(); } catch (const std::exception &) { return; } throw std::runtime_error("expected rejection"); }
auto key(const char *name) { return std::make_shared<c::AttributeReference>(name, duckdb::LogicalType::INTEGER); }
Orders asc(Keys keys) { Orders result; for (auto &k : keys) result.push_back(std::make_shared<c::SortOrder>(k, c::SortDirection::ascending())); return result; }
// Immutable metadata fixture. It has no sorting, shuffle, join or data evaluator.
class Properties final : public Plan {
public:
    Properties(Children children = {}, c::PartitioningPtr partitioning = std::make_shared<c::UnknownPartitioning>(0),
               Orders ordering = {}, std::vector<Dist> required = {}, std::vector<Orders> required_orders = {},
               std::shared_ptr<int> identity = std::make_shared<int>(0))
        : children_(std::move(children)), partitioning_(std::move(partitioning)), ordering_(std::move(ordering)),
          required_(std::move(required)), required_orders_(std::move(required_orders)), identity_(std::move(identity)) {}
    const Children &children() const override { return children_; }
    Attributes output() const override { return {}; }
    c::PartitioningPtr output_partitioning() const override { return partitioning_; }
    Orders output_ordering() const override { return ordering_; }
    std::vector<Dist> required_child_distribution() const override { return required_; }
    std::vector<Orders> required_child_ordering() const override { return required_orders_; }
    std::string node_name() const override { return "Properties"; }
    std::string arg_string(size_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children children) const override { return std::make_shared<Properties>(children, partitioning_, ordering_, required_, required_orders_, identity_); }
    Ptr copy_with_expressions(Expressions expressions) const override { check(expressions.empty(), "metadata has no expression fields"); return copy_with_children(children_); }
    bool same_parameters(const Plan &p) const override { return identity_ == static_cast<const Properties &>(p).identity_; }
    size_t parameter_hash() const override { return std::hash<const int *>{}(identity_.get()); }
    BatchRDDPtr do_execute() const override { throw std::logic_error("metadata fixture has no backend"); }
private:
    const Children children_;
    const c::PartitioningPtr partitioning_;
    const Orders ordering_;
    const std::vector<Dist> required_;
    const std::vector<Orders> required_orders_;
    const std::shared_ptr<int> identity_;
};
class StatsLeaf final : public c::LeafNode {
public:
    explicit StatsLeaf(int64_t size) : size_(size) {}
    Attributes output() const override { return {}; }
    c::Statistics stats(const c::StatisticsOptions &) const override { return c::Statistics(size_); }
    std::string node_name() const override { return "StatsLeaf"; }
    std::string arg_string(size_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children children) const override { check(children.empty(), "stats leaf"); return std::make_shared<StatsLeaf>(size_); }
    Ptr copy_with_expressions(Expressions es) const override { check(es.empty(), "stats fields"); return std::make_shared<StatsLeaf>(size_); }
    bool same_parameters(const c::LogicalPlan &p) const override { return size_ == static_cast<const StatsLeaf &>(p).size_; }
    size_t parameter_hash() const override { return size_; }
private: const int64_t size_;
};
Plan::Ptr leaf(c::PartitioningPtr partitioning, Orders ordering = {}) { return std::make_shared<Properties>(Plan::Children{}, partitioning, ordering); }
auto hash(Keys keys, int count) { return std::make_shared<c::HashPartitioning>(keys, count); }
auto clustered(Plan::Ptr l, Plan::Ptr r, Keys lk, Keys rk, bool ordering = true) {
    return std::make_shared<Properties>(Plan::Children{l, r}, std::make_shared<c::UnknownPartitioning>(0), Orders{},
        std::vector<Dist>{std::make_shared<c::ClusteredDistribution>(lk), std::make_shared<c::ClusteredDistribution>(rk)},
        std::vector<Orders>{ordering ? asc(lk) : Orders{}, ordering ? asc(rk) : Orders{}});
}
Plan::Ptr under_sort(Plan::Ptr p) { if (auto sort = std::dynamic_pointer_cast<const e::SortExec>(p)) { check(!sort->global(), "preparation sort is local"); return sort->child(); } return p; }
void ordinary_and_root() {
    auto a = key("a"), b = key("b");
    x::EnsureRequirementsOptions options; options.num_shuffle_partitions = 10; options.default_num_shuffle_partitions = 8;
    x::EnsureRequirements rule(true, {}, options);
    auto input = leaf(std::make_shared<c::UnknownPartitioning>(0));
    check(rule.apply(input) == input, "leaf does not acquire a shuffle");
    auto global = std::make_shared<e::SortExec>(asc({a}), true, input);
    auto prepared = std::dynamic_pointer_cast<const e::SortExec>(rule.apply(global));
    auto exchange = std::dynamic_pointer_cast<const x::ShuffleExchangeExec>(prepared->child());
    check(exchange && exchange->child() == input && exchange->output_partitioning()->num_partitions() == 10 &&
        dynamic_cast<const c::RangePartitioning *>(exchange->output_partitioning().get()), "global sort gets range shuffle at requested parallelism");
    check(x::ValidateRequirements::validate(*prepared) && rule.apply(prepared)->fast_equals(*prepared), "requirements pass and preparation is idempotent");
    auto without_elimination = std::dynamic_pointer_cast<const e::SortExec>(x::EnsureRequirements(false,{},options).apply(global));
    check(without_elimination && dynamic_cast<const x::ShuffleExchangeExec *>(without_elimination->child().get()) &&
        x::ValidateRequirements::validate(*without_elimination), "disabling optional repartition elimination retains necessary preparation");

    auto all = std::make_shared<Properties>(Plan::Children{input}, std::make_shared<c::UnknownPartitioning>(0), Orders{},
        std::vector<Dist>{std::make_shared<c::AllTuples>()}, std::vector<Orders>{Orders{}});
    auto single = rule.apply(all)->children()[0];
    check(dynamic_cast<const c::SinglePartition *>(single->output_partitioning().get()), "AllTuples is an explicit necessary single partition");
    auto already = leaf(hash({a}, 6), asc({a}));
    auto unary = std::make_shared<Properties>(Plan::Children{already}, std::make_shared<c::UnknownPartitioning>(0), Orders{},
        std::vector<Dist>{std::make_shared<c::ClusteredDistribution>(Keys{a})}, std::vector<Orders>{asc({a})});
    check(rule.apply(unary) == unary, "satisfied distribution and ordering do not insert nodes");
    x::EnsureRequirements root_by_col(true, std::make_shared<c::ClusteredDistribution>(Keys{a}), options);
    auto root = std::dynamic_pointer_cast<const x::ShuffleExchangeExec>(root_by_col.apply(input));
    check(root && root->shuffle_origin() == x::ShuffleOrigin::REPARTITION_BY_COL && root->output_partitioning()->num_partitions() == 10, "root unnumbered requirement preserves source origin");
    x::EnsureRequirements root_by_num(true, std::make_shared<c::ClusteredDistribution>(Keys{a}, false, 4), options);
    root = std::dynamic_pointer_cast<const x::ShuffleExchangeExec>(root_by_num.apply(input));
    check(root && root->shuffle_origin() == x::ShuffleOrigin::REPARTITION_BY_NUM && root->output_partitioning()->num_partitions() == 4, "root numbered requirement uses explicit count");
    auto bad = std::make_shared<Properties>(Plan::Children{input});
    rejects([&] { rule.apply(bad); });
    options.num_shuffle_partitions = 0;
    rejects([&] { x::EnsureRequirements invalid(true, {}, options); });
}
void co_partition_matrix() {
    auto a = key("a"), b = key("b"), aa = key("aa"), bb = key("bb");
    x::EnsureRequirementsOptions options; options.num_shuffle_partitions = 10; options.default_num_shuffle_partitions = 8;
    x::EnsureRequirements rule(true, {}, options);
    auto run = [&](Plan::Ptr l, Plan::Ptr r, int expected_left, int expected_right) {
        auto result = rule.apply(clustered(l, r, {a,b}, {aa,bb}));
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
    auto l_shuffle = std::make_shared<x::ShuffleExchangeExec>(hash({a,b}, 7), leaf(std::make_shared<c::UnknownPartitioning>(0)), x::ShuffleOrigin::REPARTITION_BY_NUM, 2048);
    result = run(l_shuffle, right, 6, 6);
    auto replaced = std::dynamic_pointer_cast<const x::ShuffleExchangeExec>(under_sort(result->children()[0]));
    check(replaced && replaced->child() == l_shuffle->child() && replaced->shuffle_origin() == x::ShuffleOrigin::REPARTITION_BY_NUM &&
        replaced->advisory_partition_size() == 2048, "existing concrete shuffle replaced without nesting and retains origin/advisory");
    auto r_shuffle = std::make_shared<x::ShuffleExchangeExec>(hash({aa,bb}, 6), leaf(std::make_shared<c::UnknownPartitioning>(0)));
    run(l_shuffle, r_shuffle, 10, 10); // all need shuffle, candidates below default 8
    run(leaf(hash({a,b}, 9)), leaf(std::make_shared<c::UnknownPartitioning>(8)), 9, 9); // initial=10 vs default=8
    auto larger_shuffle = std::make_shared<x::ShuffleExchangeExec>(hash({aa,bb}, 120), leaf(std::make_shared<c::UnknownPartitioning>(0)));
    run(leaf(hash({a,b}, 100)), larger_shuffle, 100, 100); // existing no-exchange wins over 120
    run(leaf(c::SinglePartition::instance()), leaf(std::make_shared<c::RangePartitioning>(asc({aa}), 10)), 10, 10);
    run(leaf(hash({a,b}, 10)), leaf(std::make_shared<c::RangePartitioning>(asc({aa}), 5)), 10, 10);
    auto collection = std::make_shared<c::PartitioningCollection>(std::vector<c::PartitioningPtr>{hash({b,a}, 11), hash({a,b}, 11)});
    run(leaf(collection), leaf(hash({aa,bb}, 5)), 5, 5); // strict collection: not all specs can create a peer
    auto relaxed = options; relaxed.shuffle_spec.require_all_cluster_keys_for_co_partition = false;
    result = x::EnsureRequirements(true, {}, relaxed).apply(clustered(leaf(collection), leaf(hash({aa,bb},5)), {a,b}, {aa,bb}));
    check(result->children()[0]->output_partitioning()->num_partitions() == 11 && result->children()[1]->output_partitioning()->num_partitions() == 11,
        "relaxed key-order policy permits collection candidate with better parallelism");
    auto created = std::dynamic_pointer_cast<const c::HashPartitioning>(under_sort(result->children()[1])->output_partitioning());
    check(created && created->expressions()[0]->semantic_equals(*bb) && created->expressions()[1]->semantic_equals(*aa), "best collection creates peer keys by clustering positions");
    // Co-partition clustered subset even with an unrelated third input.
    auto extra = leaf(std::make_shared<c::UnknownPartitioning>(0));
    auto mixed = std::make_shared<Properties>(Plan::Children{left,right,extra}, std::make_shared<c::UnknownPartitioning>(0), Orders{},
        std::vector<Dist>{std::make_shared<c::ClusteredDistribution>(Keys{a,b}),std::make_shared<c::ClusteredDistribution>(Keys{aa,bb}),std::make_shared<c::UnspecifiedDistribution>()},
        std::vector<Orders>{Orders{},Orders{},Orders{}});
    result = rule.apply(mixed);
    check(result->children()[0]->output_partitioning()->num_partitions() == 6 && result->children()[1] == right && result->children()[2] == extra, "clustered subset coordination is independent of other requirements");
}
void single_and_repartition() {
    auto a = key("a"), b = key("b");
    x::EnsureRequirementsOptions options; options.num_shuffle_partitions = 20; options.default_num_shuffle_partitions = 20; options.max_single_partition_bytes = 100;
    x::EnsureRequirements rule(true, {}, options);
    auto single = leaf(c::SinglePartition::instance());
    auto shuffle = std::make_shared<x::ShuffleExchangeExec>(hash({a},10), leaf(std::make_shared<c::UnknownPartitioning>(0)));
    auto result = rule.apply(clustered(shuffle,single,{a},{b},false));
    check(result->children()[0]->output_partitioning()->num_partitions() == 20 && result->children()[1]->output_partitioning()->num_partitions() == 20, "SPARK-40703 minimum parallelism for shuffle and single");
    result = rule.apply(clustered(leaf(hash({a},10)),single,{a},{b},false));
    check(result->children()[0]->output_partitioning()->num_partitions() == 10 && result->children()[1]->output_partitioning()->num_partitions() == 10, "SPARK-40703 non-shuffle side avoids unnecessary shuffle");
    for (int64_t size : {100,101}) {
        auto l = leaf(c::SinglePartition::instance()), r = leaf(c::SinglePartition::instance());
        l->set_logical_link(std::make_shared<StatsLeaf>(size)); r->set_logical_link(std::make_shared<StatsLeaf>(size));
        result = rule.apply(clustered(l,r,{a},{b},false));
        check(result->children()[0]->output_partitioning()->num_partitions() == (size == 100 ? 1 : 20), "SPARK-41986 exact statistics threshold");
    }
    auto l = leaf(c::SinglePartition::instance()), r = leaf(c::SinglePartition::instance());
    auto plan = clustered(l,r,{a},{b},false);
    check(rule.apply(plan) == plan, "missing logical links preserve source forall semantics");
    auto same = leaf(hash({a},7));
    auto user = std::make_shared<x::ShuffleExchangeExec>(hash({a},7),same,x::ShuffleOrigin::REPARTITION_BY_COL,4096);
    check(rule.apply(user) == same, "redundant user hash repartition removed");
    check(x::EnsureRequirements(false,{},options).apply(user) == user, "AQE retention flag preserves user shuffle");
    auto needed = std::make_shared<x::ShuffleExchangeExec>(hash({a},7),same);
    check(rule.apply(needed) == needed, "internal origin not eliminated by user-repartition rule");
    auto collection = leaf(std::make_shared<c::PartitioningCollection>(std::vector<c::PartitioningPtr>{hash({a},7),hash({a,a},7)}));
    check(rule.apply(std::make_shared<x::ShuffleExchangeExec>(hash({a},7),collection,x::ShuffleOrigin::REPARTITION_BY_NUM)) == collection, "repartition elimination searches collection recursively");
    check(rule.apply(std::make_shared<x::ShuffleExchangeExec>(hash({a,a},7),same,x::ShuffleOrigin::REPARTITION_BY_NUM))->children()[0] == same, "duplicate key structure is not silently collapsed");
}
// Observes only the abstract mode canonicalization contract, without a hash
// relation implementation or broadcast payload.
class CanonicalMode final : public c::BroadcastMode {
public:
    explicit CanonicalMode(int identity) : identity_(identity) {}
    Ptr canonicalized() const override { return std::make_shared<CanonicalMode>(0); }
protected:
    bool same_parameters(const c::BroadcastMode &other) const override { return identity_ == static_cast<const CanonicalMode &>(other).identity_; }
private: const int identity_;
};
void broadcast() {
    auto input = leaf(std::make_shared<c::UnknownPartitioning>(0), asc({key("sort")}));
    auto mode = c::IdentityBroadcastMode::instance();
    auto parent = std::make_shared<Properties>(Plan::Children{input}, std::make_shared<c::UnknownPartitioning>(0), Orders{},
        std::vector<Dist>{std::make_shared<c::BroadcastDistribution>(mode)},std::vector<Orders>{Orders{}});
    auto result = x::EnsureRequirements().apply(parent);
    auto exchange = std::dynamic_pointer_cast<const x::BroadcastExchangeExec>(result->children()[0]);
    check(exchange && exchange->mode() == mode && exchange->child() == input && exchange->output_ordering().empty(), "broadcast requirement creates broadcast node, not single ordinary task");
    check(x::ValidateRequirements::validate(*result), "broadcast distribution validates");
    auto clone = std::dynamic_pointer_cast<const x::BroadcastExchangeExec>(exchange->clone());
    check(clone && clone->fast_equals(*exchange) && clone->same_result(*exchange) && clone->hash_code() == exchange->hash_code(), "broadcast copy and mode canonicalization");
    check(exchange->expressions().empty(), "BroadcastMode is not an Expression Product field");
    auto first = std::make_shared<x::BroadcastExchangeExec>(std::make_shared<CanonicalMode>(1), input);
    auto second = std::make_shared<x::BroadcastExchangeExec>(std::make_shared<CanonicalMode>(2), input);
    check(!first->fast_equals(*second) && first->same_result(*second), "broadcast canonicalization explicitly normalizes its opaque mode");
    auto reused = std::make_shared<x::ReusedExchangeExec>(Plan::Attributes{},first);
    check(reused->same_result(*second), "reused broadcast uses original mode canonicalization");

    rejects([&] { exchange->execute(); }); rejects([&] { exchange->execute_broadcast_value(); });
    rejects([&] { std::make_shared<x::BroadcastExchangeExec>(nullptr,input); });
}
}
int main() { try { ordinary_and_root(); co_partition_matrix(); single_and_repartition(); broadcast(); std::cout << "EnsureRequirements ordinary planning contracts passed\n"; } catch (const std::exception &e) { std::cerr << e.what() << '\n'; return 1; } }
