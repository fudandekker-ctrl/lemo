#include "../rdd/context_fixture.hpp"
#include "cspark/execution/exchange/exchange.hpp"
#include "cspark/execution/exchange/shuffle_exchange_exec.hpp"
#include "cspark/execution/exchange/validate_requirements.hpp"
#include "cspark/execution/sort_exec.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include <atomic>
#include <iostream>
#include <thread>

namespace {
namespace c = cspark::catalyst;
namespace e = cspark::execution;
namespace x = cspark::execution::exchange;
using Attributes = e::SparkPlan::Attributes;
void check(bool b, const char *m) { if (!b) throw std::runtime_error(m); }
template<class F> void rejects(F f) { try { f(); } catch (const std::exception &) { return; } throw std::runtime_error("expected rejection"); }
auto attr(const std::string &name) { return std::make_shared<c::AttributeReference>(name, duckdb::LogicalType::INTEGER); }
auto ascending(c::Expression::Ptr a) { return std::make_shared<c::SortOrder>(a, c::SortDirection::ascending()); }
class Context final : public cspark::test::RDDProvenanceContext {
public: int32_t new_rdd_id() override { return next++; }
private: int32_t next = 0;
};
class Slice final : public cspark::rdd::Partition {
public: explicit Slice(int32_t i) : i_(i) {} int32_t index() const override { return i_; }
private: int32_t i_;
};
// Real RDD metadata for execution handoff; explicitly no data compute provider.
class MetadataRDD final : public cspark::rdd::RDD<duckdb::DataChunk> {
public:
    MetadataRDD() : RDD(std::make_shared<Context>(), {}) {}
    IteratorPtr compute(const cspark::rdd::Partition &, cspark::TaskContext &) const override { throw std::logic_error("data backend not installed"); }
protected:
    Partitions get_partitions() const override { return {std::make_shared<Slice>(0), std::make_shared<Slice>(1), std::make_shared<Slice>(2)}; }
};
class Input final : public e::LeafExecNode {
public:
    explicit Input(Attributes output) : output_(std::move(output)) {}
    Attributes output() const override { return output_; }
    std::string node_name() const override { return "Input"; }
    std::string arg_string(size_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    Expressions expression_arguments() const override { return {output_.begin(), output_.end()}; }
    Ptr copy_with_expressions(Expressions es) const override { Attributes attrs; for (auto &v : es) { auto a = std::dynamic_pointer_cast<const c::Attribute>(v); if (!a) throw std::runtime_error("attribute required"); attrs.push_back(a); } return std::make_shared<Input>(attrs); }
    Ptr copy_with_children(Children children) const override { check(children.empty(), "Input leaf"); return std::make_shared<Input>(output_); }
    bool same_parameters(const e::SparkPlan &p) const override { const auto &other = static_cast<const Input &>(p); if (output_.size() != other.output_.size()) return false; for (size_t i = 0; i < output_.size(); ++i) if (!output_[i]->fast_equals(*other.output_[i])) return false; return true; }
    size_t parameter_hash() const override { size_t h = 0; for (const auto &a : output_) h ^= a->hash_code(); return h; }
    BatchRDDPtr do_execute() const override { throw std::logic_error("not a compute fixture"); }
private: Attributes output_;
};
struct Counts { std::atomic<int> prepare{0}, row{0}, columnar{0}, broadcast{0}; bool fail_columnar = false; bool fail_row = false; e::SparkPlan::BatchRDDPtr rdd = std::make_shared<MetadataRDD>(); };
// Exchange subclass controls only execution callbacks. It does not implement
// fake shuffle, routing, serialization, native data compute or an output tracker.
class ExchangeProbe final : public x::Exchange {
public:
    ExchangeProbe(Ptr input, c::PartitioningPtr partitioning, c::SortOrder::Ordering ordering = {}, std::shared_ptr<Counts> counts = std::make_shared<Counts>())
        : Exchange(input), partitioning_(std::move(partitioning)), ordering_(std::move(ordering)), counts(counts) {}
    bool supports_columnar() const override { return true; }
    c::PartitioningPtr output_partitioning() const override { return partitioning_; }
    c::SortOrder::Ordering output_ordering() const override { return ordering_; }
    std::string node_name() const override { return "ExchangeProbe"; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
    const std::shared_ptr<Counts> counts;
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_expressions(Expressions es) const override { check(es.empty(), "no fixture expression fields"); return std::make_shared<ExchangeProbe>(child(), partitioning_, ordering_, counts); }
    Ptr copy_with_children(Children children) const override { return std::make_shared<ExchangeProbe>(children.at(0), partitioning_, ordering_, counts); }
    bool same_parameters(const e::SparkPlan &p) const override { const auto &other = static_cast<const ExchangeProbe &>(p); return *partitioning_ == *other.partitioning_; }
    size_t parameter_hash() const override { return static_cast<size_t>(partitioning_->num_partitions()); }
    void do_prepare() const override { ++counts->prepare; }
    BatchRDDPtr do_execute() const override { ++counts->row; if (counts->fail_row) throw std::runtime_error("exchange body error"); return counts->rdd; }
    BatchRDDPtr do_execute_columnar() const override { ++counts->columnar; if (counts->fail_columnar) throw std::runtime_error("columnar marker"); return counts->rdd; }
    std::any do_execute_broadcast() const override { ++counts->broadcast; return std::shared_ptr<cspark::broadcast::Broadcast<int>>{}; }
private:
    c::PartitioningPtr partitioning_;
    c::SortOrder::Ordering ordering_;
};
void identity_and_remapping() {
    auto a = attr("a"), b = attr("b"), external = attr("external");
    auto aa = attr("replacement_a"), bb = attr("replacement_b");
    auto input = std::make_shared<Input>(Attributes{a, b});
    auto hash = std::make_shared<c::HashPartitioning>(c::Expression::Children{a, b, external}, 7);
    auto order = std::make_shared<c::SortOrder>(a, c::SortDirection::descending(), c::NullOrdering::nulls_last(), c::Expression::Children{b, external});
    auto exchange = std::make_shared<ExchangeProbe>(input, hash, c::SortOrder::Ordering{order});
    auto reused = std::make_shared<x::ReusedExchangeExec>(Attributes{aa, bb}, exchange);
    check(exchange->output()[0] == a && exchange->children()[0] == input && exchange->tree_pattern_bits().contains_pattern(c::TreePattern::EXCHANGE), "source Exchange output / unary / pattern");
    check(exchange->arg_string().find("[plan_id=") != std::string::npos, "exchange plan id in explain");
    check(reused->children().empty() && reused->child() == exchange && reused->output()[0] == aa && reused->supports_columnar(), "reuse is leaf with shared exchange field");
    check(reused->produced_attributes().contains(*aa) && reused->produced_attributes().contains(*bb), "leaf outputs are produced attributes");
    auto rewritten = std::dynamic_pointer_cast<const c::HashPartitioning>(reused->output_partitioning());
    check(rewritten && rewritten->num_partitions() == 7 && rewritten->expressions()[0] == aa && rewritten->expressions()[1] == bb && rewritten->expressions()[2] == external, "remap full attributes preserving external identities and partition count");
    auto ordering = reused->output_ordering().at(0);
    check(ordering->child() == aa && ordering->same_order_expressions()[0] == bb && ordering->same_order_expressions()[1] == external && ordering->direction() == order->direction() && ordering->null_ordering() == order->null_ordering(), "ordering rewrites every attribute and preserves direction/null semantics");
    auto short_reuse = std::make_shared<x::ReusedExchangeExec>(Attributes{aa}, exchange);
    auto short_hash = std::dynamic_pointer_cast<const c::HashPartitioning>(short_reuse->output_partitioning());
    check(short_hash->expressions()[0] == aa && short_hash->expressions()[1] == b, "source zip truncates without synthesizing outputs");
    auto duplicate_input = std::make_shared<Input>(Attributes{a, a});
    auto duplicate_exchange = std::make_shared<ExchangeProbe>(duplicate_input, hash);
    auto duplicate_reuse = std::make_shared<x::ReusedExchangeExec>(Attributes{aa, bb}, duplicate_exchange);
    check(std::dynamic_pointer_cast<const c::HashPartitioning>(duplicate_reuse->output_partitioning())->expressions()[0] == bb, "AttributeMap last same ExprId wins");
    c::PartitioningPtr unknown = std::make_shared<c::UnknownPartitioning>(-1);
    auto plain = std::make_shared<x::ReusedExchangeExec>(Attributes{aa, bb}, std::make_shared<ExchangeProbe>(input, unknown));
    check(plain->output_partitioning() == unknown && plain->output_partitioning()->num_partitions() == -1, "nonexpression unknown passes through unchanged");
    auto range = std::make_shared<c::RangePartitioning>(c::SortOrder::Ordering{order}, 7);
    auto collection = std::make_shared<c::PartitioningCollection>(std::vector<c::PartitioningPtr>{hash, range, std::make_shared<c::UnknownPartitioning>(7)});
    auto nested = std::make_shared<x::ReusedExchangeExec>(Attributes{aa, bb}, std::make_shared<ExchangeProbe>(input, collection));
    auto result = std::dynamic_pointer_cast<const c::PartitioningCollection>(nested->output_partitioning());
    check(result && std::dynamic_pointer_cast<const c::HashPartitioning>(result->partitionings()[0])->expressions()[0] == aa && std::dynamic_pointer_cast<const c::RangePartitioning>(result->partitionings()[1])->ordering()[0]->child() == aa && result->partitionings()[2] == collection->partitionings()[2], "nested mixed partitioning rewrite");
    check(reused->same_result(*exchange) && exchange->same_result(*reused), "canonical identity ignores reuse wrapper");
    auto different_count = std::make_shared<ExchangeProbe>(input, std::make_shared<c::HashPartitioning>(c::Expression::Children{a, b, external}, 8));
    auto different_keys = std::make_shared<ExchangeProbe>(input, std::make_shared<c::HashPartitioning>(c::Expression::Children{b, a, external}, 7));
    check(!reused->same_result(*different_count) && !reused->same_result(*different_keys), "reuse canonicalization retains underlying partition count and key order distinctions");
    auto cloned = std::dynamic_pointer_cast<const x::ReusedExchangeExec>(reused->clone());
    check(cloned && cloned->child() == exchange && cloned->id() != reused->id() && cloned->fast_equals(*reused) && cloned->hash_code() == reused->hash_code(), "leaf copy retains source reference but gets fresh lifecycle");
    auto mapped = std::dynamic_pointer_cast<const x::ReusedExchangeExec>(reused->transform_expressions_down([&](const c::Expression::Ptr &v) -> std::optional<c::Expression::Ptr> { if (v == aa) return a; return {}; }));
    check(mapped && mapped->output()[0] == a && mapped->child() == exchange, "output attributes participate in generic expression rewrite");
    c::PlanOperatorIds::get()[exchange] = 31;
    check(reused->verbose_string_with_operator_id().find("Reuses operator id: 31") != std::string::npos, "reuse explain uses operator id, not plan id");
    c::PlanOperatorIds::get().clear();
    auto json = reused->to_json(); check(json.find("\"output\":[[") != std::string::npos, "diagnostic JSON preserves output expression fields");
    auto concurrent = std::make_shared<x::ReusedExchangeExec>(Attributes{aa, bb}, exchange);
    std::vector<std::thread> threads;
    for (int i = 0; i < 8; ++i) threads.emplace_back([&] { check(std::dynamic_pointer_cast<const c::HashPartitioning>(concurrent->output_partitioning())->expressions()[0] == aa, "concurrent mapping stable"); });
    for (auto &t : threads) t.join();
}
void shuffle_plan_contracts() {
    using Origin = x::ShuffleOrigin;
    auto a = attr("a"), b = attr("b");
    auto input = std::make_shared<Input>(Attributes{a, b});
    auto hash = std::make_shared<c::HashPartitioning>(c::Expression::Children{a, b}, 7);
    auto exchange = std::make_shared<x::ShuffleExchangeExec>(hash, input);
    std::shared_ptr<const x::ShuffleExchangeLike> common = exchange;
    check(common->shuffle_origin() == Origin::ENSURE_REQUIREMENTS && !common->advisory_partition_size(), "source defaults and common shuffle role");
    check(exchange->output() == input->output() && exchange->output_partitioning() == hash && exchange->output_ordering().empty(), "shuffle output attributes and target partitioning, no inherited ordering");
    check(exchange->tree_pattern_bits().contains_pattern(c::TreePattern::EXCHANGE) && exchange->references().contains(*a) && exchange->references().contains(*b), "source pattern and partitioning expression references");
    auto clone = std::dynamic_pointer_cast<const x::ShuffleExchangeExec>(exchange->clone());
    check(clone && clone->id() != exchange->id() && clone->fast_equals(*exchange) && clone->hash_code() == exchange->hash_code(), "copy retains all constructor fields with fresh execution lifecycle");
    auto same = std::make_shared<x::ShuffleExchangeExec>(std::make_shared<c::HashPartitioning>(c::Expression::Children{a, b}, 7), input);
    check(same->same_result(*exchange) && same->canonicalized()->hash_code() == exchange->canonicalized()->hash_code(), "ExchangeSuite same hash descriptor");
    auto fresh_a = a->new_instance()->to_attribute(), fresh_b = b->new_instance()->to_attribute();
    auto fresh_input = std::make_shared<Input>(Attributes{fresh_a, fresh_b});
    auto fresh_exchange = std::make_shared<x::ShuffleExchangeExec>(
        std::make_shared<c::HashPartitioning>(c::Expression::Children{fresh_a, fresh_b}, 7), fresh_input);
    check(!exchange->fast_equals(*fresh_exchange) && exchange->same_result(*fresh_exchange), "canonical identity normalizes corresponding child and partition key ExprIds");
    check(exchange->canonicalized()->hash_code() == fresh_exchange->canonicalized()->hash_code(), "equivalent fresh bindings have equal canonical hashes");
    auto different_count = std::make_shared<x::ShuffleExchangeExec>(std::make_shared<c::HashPartitioning>(c::Expression::Children{a, b}, 8), input);
    auto duplicate = std::make_shared<x::ShuffleExchangeExec>(std::make_shared<c::HashPartitioning>(c::Expression::Children{a, b, a, b}, 7), input);
    auto reversed = std::make_shared<x::ShuffleExchangeExec>(std::make_shared<c::HashPartitioning>(c::Expression::Children{b, a}, 7), input);
    check(!exchange->same_result(*different_count) && !exchange->same_result(*duplicate) && !exchange->same_result(*reversed), "partition count, duplicates and key order participate in identity");
    auto reused = std::make_shared<x::ReusedExchangeExec>(Attributes{a->new_instance()->to_attribute(), b->new_instance()->to_attribute()}, exchange);
    check(reused->same_result(*exchange) && exchange->same_result(*reused), "source canonical identity with real shuffle node and reused output");
    const Origin origins[] = {Origin::ENSURE_REQUIREMENTS, Origin::REPARTITION_BY_COL, Origin::REPARTITION_BY_NUM,
        Origin::REBALANCE_PARTITIONS_BY_NONE, Origin::REBALANCE_PARTITIONS_BY_COL, Origin::REQUIRED_BY_STATEFUL_OPERATOR};
    for (auto origin : origins) {
        auto plan = std::make_shared<x::ShuffleExchangeExec>(hash, input, origin, 4096);
        auto copied = std::dynamic_pointer_cast<const x::ShuffleExchangeExec>(plan->clone());
        auto changed_child = std::dynamic_pointer_cast<const x::ShuffleExchangeExec>(plan->with_new_children({fresh_input}));
        check(changed_child && changed_child->child() == fresh_input && changed_child->output_partitioning() == hash &&
            changed_child->shuffle_origin() == origin && changed_child->advisory_partition_size() == 4096, "withNewChild preserves every other source constructor field");
        check(copied && copied->shuffle_origin() == origin && copied->advisory_partition_size() == 4096 && copied->same_result(*plan), "every source origin/advisory preserved by copy");
        check(!plan->same_result(*exchange), "advisory size remains part of canonical identity");
        auto zero = std::make_shared<x::ShuffleExchangeExec>(hash, input, origin, 0);
        check(!zero->same_result(*plan), "advisory differences not dropped");
        for (auto other : origins) if (other != origin)
            check(!plan->same_result(*std::make_shared<x::ShuffleExchangeExec>(hash, input, other, 4096)), "origin differences not dropped");
        check(plan->arg_string().find(x::shuffle_origin_name(origin)) != std::string::npos && plan->arg_string().find("4096") != std::string::npos && plan->to_json().find("4096") != std::string::npos, "diagnostic origin/advisory retained");
    }
    auto remapped = std::dynamic_pointer_cast<const x::ShuffleExchangeExec>(exchange->transform_expressions_down([&](const c::Expression::Ptr &v) -> std::optional<c::Expression::Ptr> { if (v == a) return b; return {}; }));
    auto remapped_hash = std::dynamic_pointer_cast<const c::HashPartitioning>(remapped->output_partitioning());
    check(remapped_hash && remapped_hash->num_partitions() == 7 && remapped_hash->expressions()[0] == b && remapped->child() == input, "partition expression rewrite preserves child and count");
    auto range = std::make_shared<c::RangePartitioning>(c::SortOrder::Ordering{ascending(a)}, 5);
    auto range_exchange = std::make_shared<x::ShuffleExchangeExec>(range, input);
    auto range_remapped = std::dynamic_pointer_cast<const x::ShuffleExchangeExec>(range_exchange->transform_expressions_down([&](const c::Expression::Ptr &v) -> std::optional<c::Expression::Ptr> { if (v == a) return b; return {}; }));
    check(std::dynamic_pointer_cast<const c::RangePartitioning>(range_remapped->output_partitioning())->ordering()[0]->child() == b && range_remapped->output_ordering().empty(), "range keys rewrite without claiming sorted shuffle output");
    auto global_sort = std::make_shared<e::SortExec>(c::SortOrder::Ordering{ascending(a)}, true, range_exchange);
    check(x::ValidateRequirements::validate(*global_sort), "range exchange satisfies global sort distribution before task lowering");
    std::vector<c::PartitioningPtr> nonexpressions{c::SinglePartition::instance(), std::make_shared<c::RoundRobinPartitioning>(9),
        std::make_shared<c::UnknownPartitioning>(0), std::make_shared<c::BroadcastPartitioning>(c::IdentityBroadcastMode::instance())};
    for (const auto &partitioning : nonexpressions) {
        auto plan = std::make_shared<x::ShuffleExchangeExec>(partitioning, input);
        check(plan->expressions().empty() && plan->references().empty(), "non-expression partitioning stays an opaque source Product field");
        auto copied = std::dynamic_pointer_cast<const x::ShuffleExchangeExec>(plan->clone());
        check(copied->output_partitioning() == partitioning && copied->same_result(*plan) && copied->hash_code() == plan->hash_code(), "non-expression fields survive canonical/copy operations");
    }
    auto round_robin = std::make_shared<x::ShuffleExchangeExec>(std::make_shared<c::RoundRobinPartitioning>(7), input);
    check(!round_robin->same_result(*exchange) && round_robin->output_partitioning()->num_partitions() == 7, "opaque descriptor never becomes SinglePartition");
    auto ordered_child = std::make_shared<ExchangeProbe>(input, hash, c::SortOrder::Ordering{ascending(a)});
    auto shuffle = std::make_shared<x::ShuffleExchangeExec>(hash, ordered_child);
    check(shuffle->output_ordering().empty(), "input ordering cannot leak through shuffle");
    rejects([&] { shuffle->execute(); });
    check(ordered_child->counts->row == 0, "missing shuffle backend cannot execute child or masquerade as pass-through");
    rejects([&] { std::make_shared<x::ShuffleExchangeExec>(nullptr, input); });
}
void execution_delegation() {
    auto a = attr("a"); auto input = std::make_shared<Input>(Attributes{a}); auto exchange = std::make_shared<ExchangeProbe>(input, std::make_shared<c::HashPartitioning>(c::Expression::Children{a}, 3));
    auto reuse1 = std::make_shared<x::ReusedExchangeExec>(Attributes{a}, exchange), reuse2 = std::make_shared<x::ReusedExchangeExec>(Attributes{a->new_instance()->to_attribute()}, exchange);
    check(exchange->counts->prepare == 0, "constructing reuse does not prepare exchange");
    reuse1->prepare(); check(exchange->counts->prepare == 0, "source reused leaf has no ordinary prepare child");
    check(reuse1->execute() == exchange->counts->rdd && reuse2->execute() == reuse1->execute() && reuse1->execute()->get_num_partitions() == 3, "same real RDD metadata retained, never single partition coercion");
    reuse1->execute_columnar(); reuse2->execute_columnar();
    reuse1->execute_broadcast<int>(); reuse2->execute_broadcast<int>(); rejects([&] { reuse1->execute_broadcast<double>(); });
    check(exchange->counts->row == 1 && exchange->counts->columnar == 1 && exchange->counts->broadcast == 1 && exchange->counts->prepare == 1, "source caches shared across wrappers in all execution modes");
    auto canonical = reuse1->canonicalized(); rejects([&] { canonical->execute(); }); rejects([&] { canonical->execute_columnar(); }); rejects([&] { canonical->execute_broadcast<int>(); });
    auto throwing = std::make_shared<ExchangeProbe>(input, c::SinglePartition::instance()); throwing->counts->fail_columnar = true;
    auto reuse_error = std::make_shared<x::ReusedExchangeExec>(Attributes{a}, throwing);
    rejects([&] { reuse_error->execute_columnar(); }); rejects([&] { reuse_error->execute_columnar(); }); check(throwing->counts->columnar == 1, "columnar error propagates and caches");
    throwing->counts->fail_row = true;
    rejects([&] { reuse_error->execute(); }); throwing->counts->fail_row = false; rejects([&] { reuse_error->execute(); }); check(throwing->counts->row == 1, "row execution failure not retried");
}
}
int main() { try { identity_and_remapping(); shuffle_plan_contracts(); execution_delegation(); std::cout << "Exchange and reuse contracts passed\n"; } catch (const std::exception &e) { std::cerr << e.what() << '\n'; return 1; } }
