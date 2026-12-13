#include "gtest_runner.hpp"
#include "../../catalyst/tests/planner_conf_fixture.hpp"
#include "../../rdd/tests/context_fixture.hpp"
#include "../../catalyst/tests/planner_conf_fixture.hpp"
#include "lemo/execution/exchange/exchange.hpp"
#include "lemo/execution/exchange/shuffle_exchange_exec.hpp"
#include "lemo/execution/exchange/validate_requirements.hpp"
#include "lemo/execution/sort_exec.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include <atomic>
#include <iostream>
#include <future>
#include "managed_physical_fixture.hpp"

namespace {
namespace c = lemo::catalyst;
namespace e = lemo::execution;
namespace x = lemo::execution::exchange;
using lemo::test::physical::make;
using lemo::test::physical::cast;
using Attributes = e::SparkPlan::Attributes;
void check(bool b, const char *m) { if (!b) throw std::runtime_error(m); }
template<class F> void rejects(F f) { try { f(); } catch (const std::exception &) { return; } throw std::runtime_error("expected rejection"); }
auto attr(const std::string &name) { return make<c::AttributeReference>(name, duckdb::LogicalType::INTEGER); }
auto ascending(c::Expression::Ptr a) { return make<c::SortOrder>(a, c::SortDirection::ascending()); }
class Context final : public lemo::test::RDDProvenanceContext {
public: int32_t new_rdd_id() override { return next++; }
private: int32_t next = 0;
};
class Slice final : public lemo::rdd::Partition {
public: explicit Slice(int32_t i) : i_(i) {} int32_t index() const override { return i_; }
private: int32_t i_;
};
// Real RDD metadata for execution handoff; explicitly no data compute provider.
class MetadataRDD final : public lemo::rdd::RDD<duckdb::DataChunk> {
    MetadataRDD() : RDD(std::make_shared<Context>(), {}) {}
    std::weak_ptr<MetadataRDD> owner_;
public:
    static std::shared_ptr<MetadataRDD> create() { auto value = std::shared_ptr<MetadataRDD>(new MetadataRDD()); value->owner_ = value; return value; }
    static bool is_source(const std::shared_ptr<MetadataRDD> &value) { if (!value) return false; auto owner = value->owner_.lock(); return owner && owner.get() == value.get() && !owner.owner_before(value) && !value.owner_before(owner); }
    IteratorPtr compute(const lemo::rdd::Partition &, lemo::TaskContext &) const override { throw std::logic_error("data backend not installed"); }
protected:
    Partitions get_partitions() const override { return {std::make_shared<Slice>(0), std::make_shared<Slice>(1), std::make_shared<Slice>(2)}; }
};
} // namespace
namespace lemo::catalyst {
template<> struct NativeQualification<std::shared_ptr<::MetadataRDD>> {
    static std::shared_ptr<::MetadataRDD> prepare(std::shared_ptr<::MetadataRDD> value){validate(value);return value;}
    static void validate(const std::shared_ptr<::MetadataRDD> &value) { if (!::MetadataRDD::is_source(value)) throw std::invalid_argument("metadata RDD requires its actual native source owner"); }
};
}
namespace {
// Owner-local attachment to the same metadata-only native RDD, with no fake
// data provider and no replacement RDD identity/dependency graph.
class MetadataView final : public e::PlanningRDD {
    struct GCArgs { std::tuple<c::QualifiedNative<std::shared_ptr<MetadataRDD>>, std::vector<cppgc::Member<const e::PlanningRDD>>> fields; };
    friend struct c::NodeFactory<MetadataView>;
    static GCArgs prepare(e::PlanningOwnerAccess &) { return {{c::qualify_native(MetadataRDD::create()), {}}}; }
public:
    MetadataView(e::PlanningOwnerAccess &access, GCArgs &&args) noexcept : PlanningRDD(access), fields_(std::move(args.fields)) {}
    e::PlanningBorrow<const e::SparkPlan> region() const override { return {}; }
    BatchRDDPtr core() const override { return fields_.get<0>().get(); }
    c::PlanningChildrenView<const e::PlanningRDD> inputs() const override { return member_view(fields_.get<1>()); }
    void Trace(cppgc::Visitor *visitor) const override { PlanningRDD::Trace(visitor); fields_.Trace(visitor); }
protected:
    void seal_for_execution() const override {}
private:
    c::PlanningFields<c::QualifiedNative<std::shared_ptr<MetadataRDD>>, std::vector<cppgc::Member<const e::PlanningRDD>>> fields_;
};
class Input final : public e::LeafExecNode {
    using StoredAttrs = c::FieldCodec<Attributes>::Stored;
    struct GCArgs { GCBase base; std::tuple<StoredAttrs> fields; };
    friend struct c::NodeFactory<Input>;
    static GCArgs prepare(e::PlanningOwnerAccess &access, Attributes attrs) { return {prepare_base(access), {c::FieldCodec<Attributes>::store(access, attrs)}}; }
public:
    Input(e::PlanningOwnerAccess &access, GCArgs &&args) noexcept : LeafExecNode(access, std::move(args.base)), fields_(std::move(args.fields)) {}
    Attributes output() const override { auto access = c::CurrentAccess::get(); return c::FieldRead<StoredAttrs>::read(access, fields_.get<0>()); }
    std::string node_name() const override { return "Input"; }
    std::string arg_string(int32_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
    void Trace(cppgc::Visitor *visitor) const override { LeafExecNode::Trace(visitor); fields_.Trace(visitor); }
protected:
    Expressions expression_arguments() const override { auto attrs = output(); return {attrs.begin(), attrs.end()}; }
    Ptr copy_with_expressions(Expressions es) const override { Attributes attrs; for (auto &v : es) { auto a = cast<c::Attribute>(v); if (!a) throw std::runtime_error("attribute required"); attrs.push_back(a); } return make<Input>(attrs); }
    Ptr copy_with_children(Children children) const override { check(children.empty(), "Input leaf"); return make<Input>(output()); }
    bool same_parameters(const e::SparkPlan &p) const override { const auto &other = static_cast<const Input &>(p); auto attrs=output(), theirs=other.output(); if(attrs.size()!=theirs.size()) return false; for(size_t i=0;i<attrs.size();++i)if(!attrs[i]->fast_equals(*theirs[i]))return false;return true; }
    size_t parameter_hash() const override { size_t h=0;for(const auto &a:output())h^=a->hash_code();return h; }
    e::PlanningRDD::Ptr do_execute() const override { throw std::logic_error("not a compute fixture"); }
private:
    c::PlanningFields<StoredAttrs> fields_;
};
class Counts final : public e::PlanningHeapObject {
    struct GCArgs { std::tuple<int,int,int,int,bool,bool,cppgc::Member<const MetadataView>> fields; };
    friend struct c::NodeFactory<Counts>;
    static GCArgs prepare(e::PlanningOwnerAccess &access) { return {{0,0,0,0,false,false,access.member(make<MetadataView>())}}; }
public:
    using Ptr=e::PlanningBorrow<const Counts>;
    Counts(e::PlanningOwnerAccess &access,GCArgs &&args) noexcept:PlanningHeapObject(access),fields_(std::move(args.fields)){}
    int &prepare() const{return fields_.get<0>();}int &row()const{return fields_.get<1>();}int &columnar()const{return fields_.get<2>();}int &broadcast()const{return fields_.get<3>();}
    bool &fail_columnar()const{return fields_.get<4>();}bool &fail_row()const{return fields_.get<5>();}
    e::PlanningRDD::Ptr rdd()const{return c::CurrentAccess::get().local(fields_.get<6>());}
    void Trace(cppgc::Visitor *visitor)const override{PlanningHeapObject::Trace(visitor);fields_.Trace(visitor);}
private:mutable c::PlanningFields<int,int,int,int,bool,bool,cppgc::Member<const MetadataView>> fields_;
};
// Exchange subclass controls only execution callbacks. It does not implement
// fake shuffle, routing, serialization, native data compute or an output tracker.
class ExchangeProbe final : public x::Exchange {
    using StoredOrders=c::FieldCodec<c::SortOrder::Ordering>::Stored;
    struct GCArgs { GCBase base;std::tuple<cppgc::Member<const c::Partitioning>,StoredOrders,cppgc::Member<const Counts>> fields; };
    friend struct c::NodeFactory<ExchangeProbe>;
    static GCArgs prepare(e::PlanningOwnerAccess &access,Ptr input,c::PartitioningPtr partitioning,c::SortOrder::Ordering ordering={},Counts::Ptr counts={}) {
        if(!counts)counts=make<Counts>();
        return {prepare_base(access,input),{access.member(partitioning),c::FieldCodec<c::SortOrder::Ordering>::store(access,ordering),access.member(counts)}};
    }
public:
    ExchangeProbe(e::PlanningOwnerAccess &access,GCArgs &&args)noexcept:Exchange(access,std::move(args.base)),fields_(std::move(args.fields)){}
    bool supports_columnar()const override{return true;}
    c::PartitioningPtr output_partitioning()const override{return c::CurrentAccess::get().local(fields_.get<0>());}
    c::SortOrder::Ordering output_ordering()const override{auto access=c::CurrentAccess::get();return c::FieldRead<StoredOrders>::read(access,fields_.get<1>());}
    Counts::Ptr counts()const{return c::CurrentAccess::get().local(fields_.get<2>());}
    std::string node_name()const override{return "ExchangeProbe";}
    std::string code_arguments()const override{return {};}
    JsonFields json_fields()const override{return {};}
    void Trace(cppgc::Visitor *visitor)const override{Exchange::Trace(visitor);fields_.Trace(visitor);}
protected:
    Expressions expression_arguments()const override{return {};}
    Ptr copy_with_expressions(Expressions es)const override{check(es.empty(),"no fixture expression fields");return make<ExchangeProbe>(child(),output_partitioning(),output_ordering(),counts());}
    Ptr copy_with_children(Children children)const override{return make<ExchangeProbe>(children.at(0),output_partitioning(),output_ordering(),counts());}
    bool same_parameters(const e::SparkPlan &p)const override{return *output_partitioning()==*static_cast<const ExchangeProbe&>(p).output_partitioning();}
    size_t parameter_hash()const override{return static_cast<size_t>(output_partitioning()->num_partitions());}
    void do_prepare()const override{++counts()->prepare();}
    e::PlanningRDD::Ptr do_execute()const override{++counts()->row();if(counts()->fail_row())throw std::runtime_error("exchange body error");return counts()->rdd();}
    e::PlanningRDD::Ptr do_execute_columnar()const override{++counts()->columnar();if(counts()->fail_columnar())throw std::runtime_error("columnar marker");return counts()->rdd();}
    std::any do_execute_broadcast()const override{++counts()->broadcast();return std::shared_ptr<lemo::broadcast::Broadcast<int>>{};}
private:c::PlanningFields<cppgc::Member<const c::Partitioning>,StoredOrders,cppgc::Member<const Counts>> fields_;
};
void identity_and_remapping() {
    auto a = attr("a"), b = attr("b"), external = attr("external");
    auto aa = attr("replacement_a"), bb = attr("replacement_b");
    auto input = make<Input>(Attributes{a, b});
    auto hash = make<c::HashPartitioning>(c::Expression::Children{a, b, external}, 7);
    auto order = make<c::SortOrder>(a, c::SortDirection::descending(), c::NullOrdering::nulls_last(), c::Expression::Children{b, external});
    auto exchange = make<ExchangeProbe>(input, hash, c::SortOrder::Ordering{order});
    auto reused = make<x::ReusedExchangeExec>(Attributes{aa, bb}, exchange);
    check(exchange->output()[0] == a && exchange->children()[0] == input && exchange->tree_pattern_bits().contains_pattern(c::TreePattern::EXCHANGE), "source Exchange output / unary / pattern");
    check(exchange->arg_string().find("[plan_id=") != std::string::npos, "exchange plan id in explain");
    check(reused->children().empty() && reused->child() == exchange && reused->output()[0] == aa && reused->supports_columnar(), "reuse is leaf with shared exchange field");
    check(reused->produced_attributes().contains(*aa) && reused->produced_attributes().contains(*bb), "leaf outputs are produced attributes");
    auto rewritten = cast<c::HashPartitioning>(reused->output_partitioning());
    check(rewritten && rewritten->num_partitions() == 7 && rewritten->expressions()[0] == aa && rewritten->expressions()[1] == bb && rewritten->expressions()[2] == external, "remap full attributes preserving external identities and partition count");
    auto ordering = reused->output_ordering().at(0);
    check(ordering->child() == aa && ordering->same_order_expressions()[0] == bb && ordering->same_order_expressions()[1] == external && ordering->direction() == order->direction() && ordering->null_ordering() == order->null_ordering(), "ordering rewrites every attribute and preserves direction/null semantics");
    const auto sibling = make<x::ReusedExchangeExec>(Attributes{bb, aa}, exchange);
    const auto sibling_order = sibling->output_ordering().at(0);
    const auto sibling_hash = cast<c::HashPartitioning>(sibling->output_partitioning());
    check(sibling_order->child() == bb && sibling_order->same_order_expressions()[0] == aa &&
        sibling_hash && sibling_hash->expressions()[0] == bb && sibling_hash->expressions()[1] == aa,
        "each consumer derives partitioning and ordering from its own output positions");
    check(reused->output_ordering().at(0)->child() == aa && exchange->output_ordering().at(0)->child() == a,
        "one reuse wrapper cannot change a sibling or the producer's attribute mapping");
    auto short_reuse = make<x::ReusedExchangeExec>(Attributes{aa}, exchange);
    auto short_hash = cast<c::HashPartitioning>(short_reuse->output_partitioning());
    check(short_hash->expressions()[0] == aa && short_hash->expressions()[1] == b, "source zip truncates without synthesizing outputs");
    auto duplicate_input = make<Input>(Attributes{a, a});
    auto duplicate_exchange = make<ExchangeProbe>(duplicate_input, hash);
    auto duplicate_reuse = make<x::ReusedExchangeExec>(Attributes{aa, bb}, duplicate_exchange);
    check(cast<c::HashPartitioning>(duplicate_reuse->output_partitioning())->expressions()[0] == bb, "AttributeMap last same ExprId wins");
    c::PartitioningPtr unknown = make<c::UnknownPartitioning>(-1);
    auto plain = make<x::ReusedExchangeExec>(Attributes{aa, bb}, make<ExchangeProbe>(input, unknown));
    check(plain->output_partitioning() == unknown && plain->output_partitioning()->num_partitions() == -1, "nonexpression unknown passes through unchanged");
    auto range = make<c::RangePartitioning>(c::SortOrder::Ordering{order}, 7);
    auto collection = make<c::PartitioningCollection>(std::vector<c::PartitioningPtr>{hash, range, make<c::UnknownPartitioning>(7)});
    auto nested = make<x::ReusedExchangeExec>(Attributes{aa, bb}, make<ExchangeProbe>(input, collection));
    auto result = cast<c::PartitioningCollection>(nested->output_partitioning());
    check(result && cast<c::HashPartitioning>(result->partitionings()[0])->expressions()[0] == aa && cast<c::RangePartitioning>(result->partitionings()[1])->ordering()[0]->child() == aa && result->partitionings()[2] == collection->partitionings()[2], "nested mixed partitioning rewrite");
    check(reused->same_result(*exchange) && exchange->same_result(*reused), "canonical identity ignores reuse wrapper");
    auto different_count = make<ExchangeProbe>(input, make<c::HashPartitioning>(c::Expression::Children{a, b, external}, 8));
    auto different_keys = make<ExchangeProbe>(input, make<c::HashPartitioning>(c::Expression::Children{b, a, external}, 7));
    check(!reused->same_result(*different_count) && !reused->same_result(*different_keys), "reuse canonicalization retains underlying partition count and key order distinctions");
    auto cloned = cast<x::ReusedExchangeExec>(reused->clone());
    check(cloned && cloned->child() == exchange && cloned->id() != reused->id() && cloned->fast_equals(*reused) && cloned->hash_code() == reused->hash_code(), "leaf copy retains source reference but gets fresh lifecycle");
    auto mapped = cast<x::ReusedExchangeExec>(reused->transform_expressions_down([&](const c::Expression::Ptr &v) -> std::optional<c::Expression::Ptr> { if (v == aa) return a; return {}; }));
    check(mapped && mapped->output()[0] == a && mapped->child() == exchange, "output attributes participate in generic expression rewrite");
    c::PlanOperatorIds::get()->set(exchange,31);
    check(reused->verbose_string_with_operator_id().find("Reuses operator id: 31") != std::string::npos, "reuse explain uses operator id, not plan id");
    c::PlanOperatorIds::get()->clear();
    auto json = reused->to_json(); check(json.find("\"output\":[[") != std::string::npos, "diagnostic JSON preserves output expression fields");

}
void shuffle_plan_contracts() {
    using Origin = x::ShuffleOrigin;
    auto a = attr("a"), b = attr("b");
    auto input = make<Input>(Attributes{a, b});
    auto hash = make<c::HashPartitioning>(c::Expression::Children{a, b}, 7);
    auto exchange = make<x::ShuffleExchangeExec>(hash, input);
    e::PlanningBorrow<const x::ShuffleExchangeLike> common = exchange;
    check(common->shuffle_origin() == Origin::ENSURE_REQUIREMENTS && !common->advisory_partition_size(), "source defaults and common shuffle role");
    check(exchange->output() == input->output() && exchange->output_partitioning() == hash && exchange->output_ordering().empty(), "shuffle output attributes and target partitioning, no inherited ordering");
    check(exchange->tree_pattern_bits().contains_pattern(c::TreePattern::EXCHANGE) && exchange->references().contains(*a) && exchange->references().contains(*b), "source pattern and partitioning expression references");
    auto clone = cast<x::ShuffleExchangeExec>(exchange->clone());
    check(clone && clone->id() != exchange->id() && clone->fast_equals(*exchange) && clone->hash_code() == exchange->hash_code(), "copy retains all constructor fields with fresh execution lifecycle");
    auto same = make<x::ShuffleExchangeExec>(make<c::HashPartitioning>(c::Expression::Children{a, b}, 7), input);
    check(same->same_result(*exchange) && same->canonicalized()->hash_code() == exchange->canonicalized()->hash_code(), "ExchangeSuite same hash descriptor");
    auto fresh_a = a->new_instance()->to_attribute(), fresh_b = b->new_instance()->to_attribute();
    auto fresh_input = make<Input>(Attributes{fresh_a, fresh_b});
    auto fresh_exchange = make<x::ShuffleExchangeExec>(
        make<c::HashPartitioning>(c::Expression::Children{fresh_a, fresh_b}, 7), fresh_input);
    check(!exchange->fast_equals(*fresh_exchange) && exchange->same_result(*fresh_exchange), "canonical identity normalizes corresponding child and partition key ExprIds");
    check(exchange->canonicalized()->hash_code() == fresh_exchange->canonicalized()->hash_code(), "equivalent fresh bindings have equal canonical hashes");
    auto different_count = make<x::ShuffleExchangeExec>(make<c::HashPartitioning>(c::Expression::Children{a, b}, 8), input);
    auto duplicate = make<x::ShuffleExchangeExec>(make<c::HashPartitioning>(c::Expression::Children{a, b, a, b}, 7), input);
    auto reversed = make<x::ShuffleExchangeExec>(make<c::HashPartitioning>(c::Expression::Children{b, a}, 7), input);
    check(!exchange->same_result(*different_count) && !exchange->same_result(*duplicate) && !exchange->same_result(*reversed), "partition count, duplicates and key order participate in identity");
    auto reused = make<x::ReusedExchangeExec>(Attributes{a->new_instance()->to_attribute(), b->new_instance()->to_attribute()}, exchange);
    check(reused->same_result(*exchange) && exchange->same_result(*reused), "source canonical identity with real shuffle node and reused output");
    const Origin origins[] = {Origin::ENSURE_REQUIREMENTS, Origin::REPARTITION_BY_COL, Origin::REPARTITION_BY_NUM,
        Origin::REBALANCE_PARTITIONS_BY_NONE, Origin::REBALANCE_PARTITIONS_BY_COL, Origin::REQUIRED_BY_STATEFUL_OPERATOR};
    for (auto origin : origins) {
        auto plan = make<x::ShuffleExchangeExec>(hash, input, origin, 4096);
        auto copied = cast<x::ShuffleExchangeExec>(plan->clone());
        auto changed_child = cast<x::ShuffleExchangeExec>(plan->with_new_children({fresh_input}));
        check(changed_child && changed_child->child() == fresh_input && changed_child->output_partitioning() == hash &&
            changed_child->shuffle_origin() == origin && changed_child->advisory_partition_size() == 4096, "withNewChild preserves every other source constructor field");
        check(copied && copied->shuffle_origin() == origin && copied->advisory_partition_size() == 4096 && copied->same_result(*plan), "every source origin/advisory preserved by copy");
        check(!plan->same_result(*exchange), "advisory size remains part of canonical identity");
        auto zero = make<x::ShuffleExchangeExec>(hash, input, origin, 0);
        check(!zero->same_result(*plan), "advisory differences not dropped");
        for (auto other : origins) if (other != origin)
            check(!plan->same_result(*make<x::ShuffleExchangeExec>(hash, input, other, 4096)), "origin differences not dropped");
        check(plan->arg_string().find(x::shuffle_origin_name(origin)) != std::string::npos && plan->arg_string().find("4096") != std::string::npos && plan->to_json().find("4096") != std::string::npos, "diagnostic origin/advisory retained");
    }
    auto remapped = cast<x::ShuffleExchangeExec>(exchange->transform_expressions_down([&](const c::Expression::Ptr &v) -> std::optional<c::Expression::Ptr> { if (v == a) return b; return {}; }));
    auto remapped_hash = cast<c::HashPartitioning>(remapped->output_partitioning());
    check(remapped_hash && remapped_hash->num_partitions() == 7 && remapped_hash->expressions()[0] == b && remapped->child() == input, "partition expression rewrite preserves child and count");
    auto range = make<c::RangePartitioning>(c::SortOrder::Ordering{ascending(a)}, 5);
    auto range_exchange = make<x::ShuffleExchangeExec>(range, input);
    auto range_remapped = cast<x::ShuffleExchangeExec>(range_exchange->transform_expressions_down([&](const c::Expression::Ptr &v) -> std::optional<c::Expression::Ptr> { if (v == a) return b; return {}; }));
    check(cast<c::RangePartitioning>(range_remapped->output_partitioning())->ordering()[0]->child() == b && range_remapped->output_ordering().empty(), "range keys rewrite without claiming sorted shuffle output");
    auto global_sort = make<e::SortExec>(c::SortOrder::Ordering{ascending(a)}, true, range_exchange);
    check(x::ValidateRequirements::validate(*global_sort), "range exchange satisfies global sort distribution before task lowering");
    std::vector<c::PartitioningPtr> nonexpressions{c::SinglePartition::instance(), make<c::RoundRobinPartitioning>(9),
        make<c::UnknownPartitioning>(0), make<c::BroadcastPartitioning>(c::IdentityBroadcastMode::instance())};
    for (const auto &partitioning : nonexpressions) {
        auto plan = make<x::ShuffleExchangeExec>(partitioning, input);
        check(plan->expressions().empty() && plan->references().empty(), "non-expression partitioning stays an opaque source Product field");
        auto copied = cast<x::ShuffleExchangeExec>(plan->clone());
        check(copied->output_partitioning() == partitioning && copied->same_result(*plan) && copied->hash_code() == plan->hash_code(), "non-expression fields survive canonical/copy operations");
    }
    auto round_robin = make<x::ShuffleExchangeExec>(make<c::RoundRobinPartitioning>(7), input);
    check(!round_robin->same_result(*exchange) && round_robin->output_partitioning()->num_partitions() == 7, "opaque descriptor never becomes SinglePartition");
    auto ordered_child = make<ExchangeProbe>(input, hash, c::SortOrder::Ordering{ascending(a)});
    auto shuffle = make<x::ShuffleExchangeExec>(hash, ordered_child);
    check(shuffle->output_ordering().empty(), "input ordering cannot leak through shuffle");
    rejects([&] { shuffle->execute(); });
    check(ordered_child->counts()->row() == 0, "missing shuffle backend cannot execute child or masquerade as pass-through");
    rejects([&] { make<x::ShuffleExchangeExec>(nullptr, input); });
}
void execution_delegation() {
    auto a = attr("a"); auto input = make<Input>(Attributes{a}); auto exchange = make<ExchangeProbe>(input, make<c::HashPartitioning>(c::Expression::Children{a}, 3));
    auto reuse1 = make<x::ReusedExchangeExec>(Attributes{a}, exchange), reuse2 = make<x::ReusedExchangeExec>(Attributes{a->new_instance()->to_attribute()}, exchange);
    check(exchange->counts()->prepare() == 0, "constructing reuse does not prepare exchange");
    reuse1->e::SparkPlan::prepare(); check(exchange->counts()->prepare() == 0, "source reused leaf has no ordinary prepare child");
    check(reuse1->execute() == exchange->counts()->rdd() && reuse2->execute() == reuse1->execute() && reuse1->execute()->core()->get_num_partitions() == 3, "same real RDD metadata retained, never single partition coercion");
    reuse1->execute_columnar(); reuse2->execute_columnar();
    reuse1->execute_broadcast<int>(); reuse2->execute_broadcast<int>(); rejects([&] { reuse1->execute_broadcast<double>(); });
    check(exchange->counts()->row() == 1 && exchange->counts()->columnar() == 1 && exchange->counts()->broadcast() == 1 && exchange->counts()->prepare() == 1, "source caches shared across wrappers in all execution modes");
    auto canonical = reuse1->canonicalized(); rejects([&] { canonical->execute(); }); rejects([&] { canonical->execute_columnar(); }); rejects([&] { canonical->execute_broadcast<int>(); });
    auto throwing = make<ExchangeProbe>(input, c::SinglePartition::instance()); throwing->counts()->fail_columnar() = true;
    auto reuse_error = make<x::ReusedExchangeExec>(Attributes{a}, throwing);
    rejects([&] { reuse_error->execute_columnar(); }); rejects([&] { reuse_error->execute_columnar(); }); check(throwing->counts()->columnar() == 1, "columnar error propagates and caches");
    throwing->counts()->fail_row() = true;
    rejects([&] { reuse_error->execute(); }); throwing->counts()->fail_row() = false; rejects([&] { reuse_error->execute(); }); check(throwing->counts()->row() == 1, "row execution failure not retried");
}
void concurrent_mapping() {
    e::PlanningHeapHost host;
    auto root=host.export_root([](e::PlanningOwnerAccess &){auto a=attr("a"),aa=attr("replacement_a");auto input=make<Input>(Attributes{a});auto exchange=make<ExchangeProbe>(input,make<c::HashPartitioning>(c::Expression::Children{a},7));return make<x::ReusedExchangeExec>(Attributes{aa},exchange);});
    std::vector<std::future<void>> readers;
    for(int i=0;i<8;++i)readers.push_back(std::async(std::launch::async,[&]{host.invoke([&](e::PlanningOwnerAccess &access){auto node=access.borrow(root);check(cast<c::HashPartitioning>(node->output_partitioning())->expressions()[0]==node->output()[0],"concurrent mapping stable");});}));
    for(auto &reader:readers)reader.get();root.reset();host.collect();host.close();
}

}

static int run_contract() {
    try {
        lemo::test::initialize_planner_conf();
        lemo::test::physical::owner_run([] {
            identity_and_remapping();
            shuffle_plan_contracts();
            execution_delegation();
        });
        concurrent_mapping();
        std::cout << "Exchange and reuse contracts passed\n";
    } catch (const std::exception &error) {
        ADD_FAILURE() << error.what() << '\n';
        return 1;
    }
    return 0;
}

TEST(SparkExchange, ExchangePlanningAndExecutionDelegation) {
    const int status = run_contract();
    if (!HasFailure()) {
        EXPECT_EQ(status, 0);
    }
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
