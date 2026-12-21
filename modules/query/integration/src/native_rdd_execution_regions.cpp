#include "lemo/execution/adaptive/broadcast_query_stage_exec.hpp"
#include "lemo/spark_task/unary.hpp"
#include "lemo/execution/datasources/v2/merge_rows_exec.hpp"
#include "lemo/execution/sample_exec.hpp"
#include "lemo/common/compilation_diagnostic.hpp"
#include "lemo/execution/joins/full_outer_stage_exec.hpp"
#include "lemo/execution/exchange/exchange.hpp"
#include "lemo/execution/collect_metrics_exec.hpp"
#include "native_rdd_execution_internal.hpp"
#include "lemo/spark_task/scalar_eval.hpp"
#include "lemo/execution/expand_exec.hpp"
#include "lemo/execution/replicate_rows_exec.hpp"
#include "lemo/execution/generate_exec.hpp"
#include "lemo/execution/joins/sort_merge_join_exec.hpp"
#include "lemo/execution/exchange/validate_requirements.hpp"
#include "lemo/execution/basic_physical_operators.hpp"
#include "lemo/execution/sort_exec.hpp"
#include "lemo/execution/limit.hpp"
#include "lemo/execution/aggregate/hash_aggregate_exec.hpp"
#include "lemo/execution/aggregate/sort_aggregate_exec.hpp"
#include "lemo/execution/joins/shuffled_hash_join_exec.hpp"
#include "lemo/catalyst/plans/join_types.hpp"
#include <functional>
#include "lemo/execution/exchange/shuffle_exchange_exec.hpp"
#include "lemo/execution/adaptive/aqe_shuffle_read_exec.hpp"
#include "lemo/sql/internal/sql_conf.hpp"
#include "lemo/rdd/dependency.hpp"
#include <algorithm>
#include <set>
#include <typeinfo>
#include <unordered_map>
#include <unordered_set>
namespace lemo::native_rdd_execution_detail {
void require(bool value, const char *message, const char *file, int line) {
    if (value) return;
    lemo::diagnose_compilation("ep.contract",file,line,[&] { return std::string(message); },[&] { throw p::InvalidPhysicalPlan(message); });
}

void unmaterialized(const std::shared_ptr<BatchRDD> &node) {
    require(node->get_storage_level()->equals(*storage::StorageLevel::none()) && !node->is_checkpointed_and_materialized(),
        "native RDD EP does not support cached/checkpointed lineage");
}

void one_to_one(const std::shared_ptr<BatchRDD> &child, const std::shared_ptr<BatchRDD> &parent) {
    require(bool(parent) && child->context() == parent->context(), "native RDD parent/context mismatch");
    const auto dependencies = child->dependencies();
    require(dependencies->size() == 1, "native RDD requires exactly one true dependency");
    auto dependency = std::dynamic_pointer_cast<rdd::OneToOneDependency<duckdb::DataChunk>>(dependencies->front());
    require(bool(dependency) && typeid(*dependency) == typeid(rdd::OneToOneDependency<duckdb::DataChunk>) &&
        dependency->rdd_node() == parent, "native RDD dependency differs from the real one-to-one parent");
    const auto parts = child->partitions(), parents = parent->partitions();
    require(parts->size() == parents->size(), "native RDD narrow partition domain differs from parent");
    for (size_t i = 0; i < parts->size(); ++i)
        require(parts->at(i) == parents->at(i) && parts->at(i)->index() == int32_t(i) &&
            dependency->get_parents(int32_t(i)) == std::vector<int32_t>{int32_t(i)},
            "native RDD narrow dependency does not cover its exact parent domain");
}

void unmaterialized(NativeBatchPlanningRDD::Ptr node) { unmaterialized(node->native_core()); }

void one_to_one(NativeBatchPlanningRDD::Ptr child, NativeBatchPlanningRDD::Ptr parent) {
    one_to_one(child->native_core(), parent->native_core());
}

bool same_attributes(const e::SparkPlan::Attributes &left, const e::SparkPlan::Attributes &right) {
    if (left.size() != right.size()) return false;
    for (size_t i = 0; i < left.size(); ++i) if (!left[i]->fast_equals(*right[i])) return false;
    return true;
}

e::PlanningBorrow<const NativeShuffledPlanningRDD> window_hash_reader(const e::PlanningBorrow<const NativeWindowPlanningRDD> &window) {
    if(!window || !window->window_binding()->direct_hash_input())return {};
    window->validate();
    if(e::CurrentAccess::get().cast<const NativeWindowGroupLimitPlanningRDD>(window->parent()))return {};
    const auto inputs=window->task_inputs();
    const auto sorted=e::CurrentAccess::get().cast<const NativeNarrowPlanningRDD>(window->parent());
    const auto reader=sorted?e::CurrentAccess::get().cast<const NativeShuffledPlanningRDD>(sorted->parent()):e::PlanningBorrow<const NativeShuffledPlanningRDD>{};
    require(reader && inputs.size()==1 && inputs[0].owner==reader &&
        inputs[0].boundary==window->region()->children()[0]->children()[0] &&
        reader->hash_binding()==window->window_binding()->hash_binding(),
        "native Hash Window lost its actual prepared Shuffle Task cutoff");
    return reader;
}

e::PlanningBorrow<const NativeShuffledPlanningRDD> window_range_reader(const e::PlanningBorrow<const NativeWindowPlanningRDD> &window) {
    if (!window || !window->global_ntile_apply()) return {};
    const auto inputs=window->task_inputs();
    require(inputs.size()==1,"Global NTILE lost its actual Range read");
    const auto reader=e::CurrentAccess::get().cast<const NativeShuffledPlanningRDD>(inputs.front().owner);
    require(reader && reader->range_binding() && inputs.front().boundary==window->region()->children()[0]->children()[0],
        "Global NTILE lost its actual prepared Range Task cutoff");
    return reader;
}

void validate_shuffle(const e::PlanningBorrow<const NativeShuffledPlanningRDD> &shuffle) {
    unmaterialized(shuffle);
    const auto &parent = shuffle->parent();
    require(bool(parent) && parent->context() == shuffle->context() && parent->services() == shuffle->services(),
        "native Shuffle has a foreign parent/context/services");
    const auto &dependency = shuffle->dependency();
    const auto dependencies = shuffle->dependencies();
    require(dependency && dependencies->size() == 1 &&
        std::dynamic_pointer_cast<NativeBatchShuffleDependency>(dependencies->front()) == dependency &&
        dependency->rdd() == parent->native_core() && dependency->shuffle_rdd() == parent->native_core(),
        "native Shuffle differs from its actual typed wide dependency");
    require(!dependency->has_key_ordering() && !dependency->has_aggregator() && !dependency->map_side_combine() &&
        !dependency->serializer() && !dependency->shuffle_writer_processor(),
        "native Shuffle declaration acquired unqualified key/combine/IO roles");
    require(bool(shuffle->handle()) && shuffle->handle()->dependency() == dependency,
        "native Shuffle requires its live native declaration handle");
    shuffle->handle()->validate(dependency);
    const auto physical = e::CurrentAccess::get().cast<const e::exchange::ShuffleExchangeExec>(shuffle->actual_exchange());
    const auto &collect = shuffle->collect_origin();
    const auto &topk = shuffle->take_ordered_origin();
    const auto &tail = shuffle->tail_origin();
    require(unsigned(bool(collect)) + unsigned(bool(topk)) + unsigned(bool(tail)) <= 1 &&
        !(shuffle->range_binding() && (collect || topk || tail)), "native internal Gather has conflicting closed origins");
    if (tail) {
        const auto candidate = e::CurrentAccess::get().cast<const NativeCollectTailPlanningRDD>(parent);
        require(!physical && shuffle->region()->fast_equals(*tail) && candidate &&
            candidate->phase_binding()->scope() == NativeCollectTailScope::Candidate,
            "Tail Gather requires its actual Candidate producer");
        candidate->phase_binding()->validate(*tail, *candidate->parent());
    } else
    if (topk) {
        const auto candidate=e::CurrentAccess::get().cast<const NativeTakeOrderedPlanningRDD>(parent);
        require(!physical && shuffle->region()->fast_equals(*topk) && candidate &&
            candidate->phase_binding()->scope()==NativeTakeOrderedScope::Candidate &&
            candidate->phase_binding()->actual()->fast_equals(*topk) && parent->get_num_partitions()>1,
            "native TopK Gather lost its actual candidate origin/domain");
        candidate->phase_binding()->validate(*topk,*candidate->parent());
        const auto candidate_layout=prepare_native_rdd_output_layout(candidate);
        candidate_layout->validate(*candidate,shuffle->input_schema());
        require(same_attributes(candidate_layout->business_attributes(),topk->child()->output()),
            "native TopK Gather must retain the entire actual child output");
    } else if (collect) {
        require(!physical && shuffle->region()->fast_equals(*collect) &&
            same_attributes(collect->output(), parent->region()->output()) && parent->get_num_partitions() > 1,
            "native Collect Gather lost its actual internal origin/domain");
        if (collect->limit() > 0) {
            const auto candidate = e::CurrentAccess::get().cast<const NativeCollectLimitPlanningRDD>(parent);
            require(candidate && candidate->phase_binding()->scope() == NativeCollectLimitScope::Candidate &&
                candidate->phase_binding()->actual()->fast_equals(*collect),
                "native Collect Gather requires its actual candidate producer");
            candidate->phase_binding()->validate(*collect, *candidate->parent());
        } else {
            require(collect->limit() == -1 && collect->offset() > 0 &&
                collect->child()->fast_equals(*parent->region()) &&
                same_attributes(collect->child()->output(), parent->region()->output()),
                "native offset-only Collect Gather requires its actual child output");
        }
    } else require(physical && physical->children().size() == 1 &&
        (shuffle->range_binding() || physical->children()[0]->fast_equals(*parent->region())) && same_attributes(physical->output(), parent->region()->output()),
        "native Shuffle does not match its selected physical Exchange");
    require(shuffle->input_schema() == prepare_native_rdd_output_schema(*parent),
        "native Shuffle input schema differs from its producer output");
    const auto partitioning = tail ? tail->output_partitioning() : topk ? topk->output_partitioning() : collect ? collect->output_partitioning() : physical->output_partitioning();
    const auto single = e::CurrentAccess::get().cast<const c::SinglePartition>(partitioning);
    const auto hash = e::CurrentAccess::get().cast<const c::HashPartitioning>(partitioning);
    const auto binding = shuffle->hash_binding();
    const auto range_binding=shuffle->range_binding();
    const auto count = range_binding?range_binding->partitioner().num_partitions():partitioning->num_partitions();
    require(count > 0 && count <= 4096 && shuffle->handle()->num_partitions() == count,
        "native Shuffle physical/registered reducer count differs");
    if(range_binding) {
        range_binding->validate();
        require(!binding && physical && physical->fast_equals(*range_binding->actual()) &&
            range_binding->parent()->native_core()==parent->native_core() &&
            dependency->partitioner()==range_binding->native_partitioner(),
            "native Range requires its completed actual partitioner and producer");
    } else if (e::CurrentAccess::get().cast<const c::RoundRobinPartitioning>(partitioning)) {
        require(!binding && count > 1 && dynamic_cast<const rdd::PartitionIdPassthrough *>(dependency->partitioner().get()),
            "native RoundRobin requires its actual cyclic output domain");
    } else if (single) {
        require(!binding && count == 1 &&
            bool(std::dynamic_pointer_cast<const rdd::ConstantPartitioner>(dependency->partitioner())),
            "native Gather requires its actual single reducer partitioner");
    } else {
        require(bool(hash) && bool(binding) &&
            bool(std::dynamic_pointer_cast<const rdd::PartitionIdPassthrough>(dependency->partitioner())),
            "native Hash requires its sealed binding and actual PartitionIdPassthrough");
        binding->validate(*hash,parent->region()->output(),shuffle->input_schema());
    }
    require(dependency->partitioner()->num_partitions() == count,
        "native Shuffle dependency partitioner count differs");
    const auto parts = shuffle->partitions();
    const bool rectangular_read = shuffle->typed_core()->rectangular_read();
    const auto adaptive_read = e::CurrentAccess::get().cast<const e::adaptive::AQEShuffleReadExec>(shuffle->region());
    require(!rectangular_read || (adaptive_read && (adaptive_read->is_local_read() || adaptive_read->has_skewed_partition()) &&
        (e::CurrentAccess::get().cast<const c::RoundRobinPartitioning>(partitioning) ||
            (physical && adaptive_read->has_skewed_partition() && !adaptive_read->is_local_read() && hash &&
                physical->shuffle_origin() == e::exchange::ShuffleOrigin::REBALANCE_PARTITIONS_BY_COL))),
        "rectangular read requires an actual Rebalance AQE occurrence");
    require(parts->size() == shuffle->partition_specs().size() && (rectangular_read || parts->size() <= size_t(count)),
        "native Shuffle read differs from its reducer interval domain");
    int32_t end = 0;
    for (int32_t i = 0; i < int32_t(parts->size()); ++i) {
        const auto part = std::dynamic_pointer_cast<const NativeShuffledRDDPartition>(parts->at(size_t(i)));
        require(part && part->index() == i && part->spec() == shuffle->partition_specs()[size_t(i)],
            "native Shuffle partition differs from its original spec");
        if (rectangular_read) {
            (void)e::shuffle_partition_range(*part->spec(), parent->get_num_partitions(), count);
            continue;
        }
        const auto spec = std::dynamic_pointer_cast<const e::CoalescedPartitionSpec>(part->spec());
        require(spec && spec->start_reducer_index == end && spec->end_reducer_index > end && spec->end_reducer_index <= count,
            "native Shuffle read omits or overlaps original reducers");
        end = spec->end_reducer_index;
    }
    require(rectangular_read || end == count || (parts->empty() && parent->get_num_partitions() == 0),
        "native Shuffle read does not cover its complete producer domain");
}

void validate_cartesian(const e::PlanningBorrow<const NativeCartesianPlanningRDD> &product) {
    unmaterialized(product);
    const auto dependencies=product->dependencies();
    const auto left=product->input(0),right=product->input(1);
    require(dependencies->size()==2 && left && right && left->get_num_partitions()>0 && right->get_num_partitions()>0 &&
        uint64_t(left->get_num_partitions())*uint64_t(right->get_num_partitions())==uint64_t(product->get_num_partitions()),
        "Cartesian changed its actual M x N partition domain");
    for(size_t side=0;side<2;++side) {
        const auto maps=product->input(side);unmaterialized(maps);
        const auto core=maps->typed_core();
        const auto map_dependencies=maps->dependencies();
        require(map_dependencies->size()==1 && map_dependencies->front()==core->dependency() &&
            core->dependency()->rdd_node()==maps->parent()->native_core() && core->parent()==maps->parent()->native_core() &&
            maps->context()==product->context() && maps->services()==product->services(),
            "Cartesian map changed its actual Shuffle dependency");
        const auto dependency=std::dynamic_pointer_cast<rdd::NarrowDependency<duckdb::DataChunk>>(dependencies->at(side));
        require(dependency && dependency->rdd_node()==maps->native_core(),"Cartesian lost its actual narrow map parent");
        for(int32_t id=0;id<product->get_num_partitions();++id) {
            const auto partition=std::dynamic_pointer_cast<const NativeCartesianRDDPartition>(product->partitions()->at(id));
            const auto map=side?id%right->get_num_partitions():id/right->get_num_partitions();
            require(partition && partition->index()==id && dependency->get_parents(id)==std::vector<int32_t>{map} &&
                (side?partition->right():partition->left())==maps->partitions()->at(map),
                "Cartesian partition identity differs from its actual narrow dependency");
        }
    }
}

void validate_join(const e::PlanningBorrow<const NativeJoinPlanningRDD> &join) {
    join->validate_inputs();
    const auto left=join->left_input(),right=join->right_input();
    require(left && right && join->context()==left->context() && join->context()==right->context() &&
        join->services()==left->services() && join->services()==right->services(),"native Join mixes query owners");
    // Direct-reader prefixes compile within Join; computed prefixes have
    // their own producer regions. Both retain the ordinary narrow guards.
    for(auto input:{join->left_input(),join->right_input()}) {
        while(const auto narrow=e::CurrentAccess::get().cast<const NativeNarrowPlanningRDD>(input)) {
            unmaterialized(narrow);one_to_one(narrow,narrow->parent());
            require(narrow->context()==join->context() && narrow->services()==join->services(),
                "native Join sorted input mixes query owners");
            input=narrow->parent();
        }
    }
    for(bool side:{false,true})if(!join->computed_input(side))validate_shuffle(side?join->right():join->left());
    if(!join->single_input_domain())require(join->input_hash_binding(false)->hash().equals(join->input_hash_binding(true)->hash()),
        "native Join requires one qualified Hash family");
    const auto physical=e::CurrentAccess::get().cast<const e::joins::ShuffledJoin>(join->region());
    const auto hash=e::CurrentAccess::get().cast<const e::joins::ShuffledHashJoinExec>(join->region());
    const auto merge=e::CurrentAccess::get().cast<const e::joins::SortMergeJoinExec>(join->region());
    require(physical && !physical->is_skew_join() &&
        ((merge && (e::CurrentAccess::get().cast<const c::InnerLike>(merge->join_type()) || e::CurrentAccess::get().cast<const c::LeftOuter>(merge->join_type()) ||
            e::CurrentAccess::get().cast<const c::RightOuter>(merge->join_type()) || e::CurrentAccess::get().cast<const c::FullOuter>(merge->join_type()) || c::LeftSemiOrAnti::unapply(merge->join_type()) ||
            e::CurrentAccess::get().cast<const c::ExistenceJoin>(merge->join_type()))) ||
         (hash && (e::CurrentAccess::get().cast<const c::InnerLike>(hash->join_type()) ||
            e::CurrentAccess::get().cast<const c::LeftOuter>(hash->join_type()) ||
            e::CurrentAccess::get().cast<const c::RightOuter>(hash->join_type()) ||
            e::CurrentAccess::get().cast<const c::FullOuter>(hash->join_type()) ||
            (c::LeftSemiOrAnti::unapply(hash->join_type()) && hash->build_side()==c::BuildRight)))) &&
        physical->left()->fast_equals(*join->left_input()->region()) &&
        physical->right()->fast_equals(*join->right_input()->region()) &&
        same_attributes(physical->left()->output(),join->left_input()->region()->output()) &&
        same_attributes(physical->right()->output(),join->right_input()->region()->output()) &&
        e::exchange::ValidateRequirements::validate_node(*physical), "native Join differs from its prepared physical inputs");
    const auto deps=join->dependencies();require(deps->size()==2,"native Join requires two real dependencies");
    const auto parts=join->partitions(),lp=join->left_input()->partitions(),rp=join->right_input()->partitions();
    require(parts->size()==lp->size() && lp->size()==rp->size(),"native Join reducer domain differs");
    for(size_t side=0;side<2;++side) {
        const auto dep=std::dynamic_pointer_cast<rdd::OneToOneDependency<duckdb::DataChunk>>(deps->at(side));
        require(dep && typeid(*dep)==typeid(rdd::OneToOneDependency<duckdb::DataChunk>) && dep->rdd()==(side?join->right_input():join->left_input())->native_core(),
            "native Join dependency is not its actual one-to-one parent");
        if(!join->computed_input(side!=0)) {
            const auto reader=side?join->right():join->left();
            const auto &keys=side?physical->right_keys():physical->left_keys();
            const auto &binding=*reader->hash_binding();
            require(keys.size()==binding.key_expr_ids().size(),"native Join key width differs from complete Hash keys");
            for(size_t i=0;i<keys.size();++i)
                require(NativeJoinPlanningRDD::matches_hash_input_key(side?join->right_input():join->left_input(),reader,i,keys[i]),
                    "native Join key occurrence/order differs from Hash keys");
        }
        for(size_t i=0;i<parts->size();++i)
            require(dep->get_parents(int32_t(i))==std::vector<int32_t>{int32_t(i)},"native Join one-to-one bucket differs");
    }
    for(size_t i=0;i<parts->size();++i) {
        const auto part=std::dynamic_pointer_cast<const NativeJoinRDDPartition>(parts->at(i));
        require(part && part->index()==int32_t(i) && part->left()==lp->at(i) && part->right()==rp->at(i),
            "native Join partition lost its two actual reducer identities");
    }
}

e::PlanningBorrow<const NativeShuffledPlanningRDD> aggregate_shuffle_reader(const e::PlanningBorrow<const NativeAggregatePlanningRDD> &aggregate) {
    auto current=aggregate->parent();
    while(const auto narrow=e::CurrentAccess::get().cast<const NativeNarrowPlanningRDD>(current)) {
        one_to_one(narrow,narrow->parent());
        require(e::CurrentAccess::get().cast<const e::SortExec>(narrow->region()) &&
            same_attributes(narrow->region()->output(),narrow->parent()->region()->output()) &&
            *narrow->region()->output_partitioning()==*narrow->parent()->region()->output_partitioning() &&
            prepare_native_rdd_output_schema(*narrow)==prepare_native_rdd_output_schema(*narrow->parent()),
            "native Final requires exact ordering-only Shuffle wrappers");
        current=narrow->parent();
    }
    return e::CurrentAccess::get().cast<const NativeShuffledPlanningRDD>(current);
}

void validate_aggregate(const e::PlanningBorrow<const NativeAggregatePlanningRDD> &aggregate) {
    unmaterialized(aggregate);
    one_to_one(aggregate,aggregate->parent());
    require(aggregate->services()==aggregate->parent()->services(),"native Aggregate mixes query services");
    const auto &binding=aggregate->phase_binding();
    require(bool(binding),"native Aggregate has no actual phase binding");
    const auto node=aggregate->region();
    require(node && node->children().size()==1 && node->children()[0]->fast_equals(*aggregate->parent()->region()) &&
        same_attributes(node->children()[0]->output(),aggregate->parent()->region()->output()),"native Aggregate differs from actual selected phase child");
    const auto schema=prepare_native_rdd_output_schema(*aggregate->parent());
    if(const auto hash=e::CurrentAccess::get().cast<const e::aggregate::HashAggregateExec>(node))
        binding->validate(*hash,aggregate->parent()->region()->output(),schema);
    else {
        const auto sorted=e::CurrentAccess::get().cast<const e::aggregate::SortAggregateExec>(node);
        require(bool(sorted),"native Aggregate lost actual Hash/Sort identity");
        binding->validate(*sorted,aggregate->parent()->region()->output(),schema);
    }
    require(binding->phase()==c::AggregateMode::Partial || binding->phase()==c::AggregateMode::Final || binding->distinct_key_merge() ||
        binding->phase()==c::AggregateMode::Complete,
        "native Aggregate phase is outside qualified Partial/Final/Complete domain");
    if (binding->phase()==c::AggregateMode::Complete && !binding->is_sort_aggregate() &&
            binding->group_input_ordinals().empty()) {
        auto access = e::CurrentAccess::get();
        auto input = aggregate->parent();
        while (const auto narrow = access.cast<const NativeNarrowPlanningRDD>(input)) {
            const auto region = narrow->region();
            if (!::lemo::is_native_projection(region) && !access.cast<const e::FilterExec>(region)) break;
            input = narrow->parent();
        }
        const auto shuffle = access.cast<const NativeShuffledPlanningRDD>(input);
        const auto exchange = shuffle ? shuffle->actual_exchange() : e::PlanningBorrow<const e::exchange::ShuffleExchangeLike>{};
        require(!exchange || exchange->shuffle_origin() != e::exchange::ShuffleOrigin::ENSURE_REQUIREMENTS ||
            !access.cast<const c::SinglePartition>(shuffle->routing_partitioning()) ||
            shuffle->parent()->get_num_partitions() <= 1,
            "native global Complete aggregate would gather input rows into one task");
    }
    if(binding->phase()==c::AggregateMode::Final) {
        const auto shuffle=aggregate_shuffle_reader(aggregate);
        if(shuffle)validate_shuffle(shuffle);
        const e::PlanningBorrow<const NativeAggregatePlanningRDD> partial=shuffle ?
            e::CurrentAccess::get().cast<const NativeAggregatePlanningRDD>(shuffle->parent()):binding->local_partial_producer();
        // validate_aggregate above rechecks the exact Single or DISTINCT Hash
        // local producer domain, including every actual partition identity.
        require(shuffle || partial, "native Final lost its certified local Partial input");
        require(partial && partial->phase_binding()->phase()==c::AggregateMode::Partial,"native Final requires actual Partial maps");
        require(binding->states().size()==partial->phase_binding()->states().size(),"native aggregate phase state width differs");
        for(size_t i=0;i<binding->states().size();++i)
            require(binding->states()[i]->equals(*partial->phase_binding()->states()[i]),"native aggregate phase state identity differs");
    }
}

std::vector<Region> regions(const e::PlanningBorrow<const NativeBatchPlanningRDD> &root) {
    std::vector<Region> result;
    using EvaluationKey=std::pair<uint64_t,const NativeBatchPlanningRDD *>;
    struct EvaluationHash {
        size_t operator()(const EvaluationKey &key) const {
            return std::hash<uint64_t>{}(key.first)^(std::hash<const NativeBatchPlanningRDD *>{}(key.second)<<1);
        }
    };
    std::unordered_map<EvaluationKey,size_t,EvaluationHash> completed;
    std::unordered_set<EvaluationKey,EvaluationHash> gray;
    std::unordered_set<const NativeBatchPlanningRDD *> seen;
    uint64_t next_evaluation_scope=1;
    std::unordered_map<const NativeBatchPlanningRDD *,uint64_t> numbered_scopes;
    std::unordered_map<const NativeBatchShuffleDependency *,uint64_t> shuffle_producer_scopes;
    std::unordered_map<const e::exchange::BroadcastExchangeExec *,uint64_t> broadcast_producer_scopes;
    std::unordered_map<const NativeBatchPlanningRDD *, uint64_t> ordinary_build_scopes;
    using RDD = e::PlanningBorrow<const NativeBatchPlanningRDD>;
    using Shuffle = e::PlanningBorrow<const NativeShuffledPlanningRDD>;
    struct Parent {
        RDD rdd;
        bool fresh_scope = false;
        Shuffle shuffle;
        const e::exchange::BroadcastExchangeExec *broadcast = nullptr;
        bool ordinary_build = false;
        bool reused_build = false;
    };
    struct Frame {
        EvaluationKey key;
        Region region;
        std::vector<EvaluationKey> path;
        std::vector<Parent> parents;
        size_t next_parent = 0;
        bool swap_parent_results = false;
    };
    const auto same_scope = [](RDD rdd) { return Parent{std::move(rdd), false, {}}; };
    const auto new_scope = [](RDD rdd) { return Parent{std::move(rdd), true, {}}; };
    const auto shuffle_producer = [](Shuffle reader) { return Parent{{}, false, std::move(reader)}; };
    const auto discover = [&](RDD current, EvaluationKey key) {
        const auto scope = key.first;
        Frame frame{key, {}, {}, {}};
        auto &region = frame.region;
        auto &path = frame.path;
        region.root = current;
        auto boundary=current;auto physical=current->region();
        for (;;) {
            require(gray.insert({scope,(boundary ? &*boundary : nullptr)}).second,"cyclic native RDD lineage");path.push_back({scope,(boundary ? &*boundary : nullptr)});
            seen.insert((boundary ? &*boundary : nullptr));require(seen.size()<=max_rdd_partition_entries,"native RDD lineage capacity");
            unmaterialized(boundary);
            require(boundary->context()==root->context() && boundary->services()==root->services(),"native RDD lineage mixes query context/services");
            if (const auto coalesced=e::CurrentAccess::get().cast<const NativeCoalescedPlanningRDD>(boundary)) {
                require(!region.coalesced && native_coalesced_input(*current)==coalesced,
                    "native Coalesce EP requires its actual Project/Filter chain");
                coalesced->validate();
                if (!native_coalesced_source_input(*coalesced)) break;
                region.coalesced=coalesced;
                require(physical->children().size()==1 &&
                    physical->children()[0]->fast_equals(*coalesced->parent()->region()) &&
                    same_attributes(physical->children()[0]->output(),coalesced->parent()->region()->output()),
                    "native Coalesce physical/RDD parent differs");
                // A CoalescedRDD group owns several actual source partitions.
                // Source/row-local P/F are compiled once over their fixed slices;
                // no parent computation is materialized to merge its outputs.
                physical=physical->children()[0];boundary=coalesced->parent();continue;
            }
            if (const auto collect=e::CurrentAccess::get().cast<const NativeCollectLimitPlanningRDD>(boundary);
                    collect && boundary==current && find_native_partition_input(*collect)) {
                require(boundary==current && region.steps.empty(), "source Collect must be its actual phase root");
                const auto actual=e::CurrentAccess::get().cast<const e::CollectLimitExec>(physical);
                require(bool(actual), "source Collect lost its actual physical phase");
                collect->phase_binding()->validate(*actual,*collect->parent());
                one_to_one(collect,collect->parent());
                region.steps.push_back(physical);physical=physical->children()[0];boundary=collect->parent();continue;
            }
            if (const auto narrow=e::CurrentAccess::get().cast<const NativeNarrowPlanningRDD>(boundary)) {
                one_to_one(narrow,narrow->parent());
                require(physical->children().size()==1 &&
                    (::lemo::is_native_projection(physical) || e::CurrentAccess::get().cast<const e::CollectMetricsExec>(physical) || e::CurrentAccess::get().cast<const e::FilterExec>(physical) ||
                     e::CurrentAccess::get().cast<const e::SortExec>(physical) || e::CurrentAccess::get().cast<const e::BaseLimitExec>(physical) || (e::CurrentAccess::get().cast<const e::datasources::v2::MergeRowsExec>(physical) || e::CurrentAccess::get().cast<const e::ExpandExec>(physical) || e::CurrentAccess::get().cast<const e::ReplicateRowsExec>(physical) || e::CurrentAccess::get().cast<const e::GenerateExec>(physical) || e::CurrentAccess::get().cast<const e::SampleExec>(physical) || e::CurrentAccess::get().cast<const e::joins::FullOuterStageExec>(physical))) &&
                    physical->children()[0]->fast_equals(*narrow->parent()->region()) &&
                    same_attributes(physical->children()[0]->output(),narrow->parent()->region()->output()),"native narrow physical/RDD parent differs");
                // Expand owns a complete immediate-parent computation input.
                // Keep source-free recipes and preceding Sort/Limit outside
                // its strict single-proxy native body, even at the root.
                if (is_merge_target_id_project(physical) || (e::CurrentAccess::get().cast<const e::datasources::v2::MergeRowsExec>(physical) || e::CurrentAccess::get().cast<const e::ExpandExec>(physical) || e::CurrentAccess::get().cast<const e::ReplicateRowsExec>(physical) || e::CurrentAccess::get().cast<const e::GenerateExec>(physical) || e::CurrentAccess::get().cast<const e::SampleExec>(physical) || e::CurrentAccess::get().cast<const e::joins::FullOuterStageExec>(physical))) break;
                // Only certified ordered P/F needs a one-step property cut.
                // Ordinary local chains keep their original compilation path.
                if(e::CurrentAccess::get().cast<const e::BaseLimitExec>(physical) &&
                        (find_native_partition_input(*current) || find_native_one_row_input(*current))) {
                    narrow->limit_binding()->validate(*e::CurrentAccess::get().cast<const e::BaseLimitExec>(physical),*narrow->parent());
                    region.steps.push_back(physical);physical=physical->children()[0];boundary=narrow->parent();continue;
                }
                if(const auto sort=e::CurrentAccess::get().cast<const e::SortExec>(physical);
                        sort && (find_native_partition_input(*current) || find_native_one_row_input(*current))) {
                    require(bool(narrow->sort_binding()),"source Sort lost its actual binding");
                    narrow->sort_binding()->validate(*sort,narrow->parent()->region()->output(),prepare_native_rdd_output_schema(*narrow->parent()));
                    region.steps.push_back(physical);physical=physical->children()[0];boundary=narrow->parent();continue;
                }
                if(e::CurrentAccess::get().cast<const e::SortExec>(physical) ||
                    e::CurrentAccess::get().cast<const e::BaseLimitExec>(physical))break;
                // A qualified Window consumer retains its actual PP ordering,
                // but WindowNode only publishes distribution. Compile the complete P/F
                // chain over its real Window cut without inventing EP input order.
                if(boundary==current && !find_native_partition_input(*current) && !find_native_one_row_input(*current) && !native_window_input(*current) &&
                    native_ordered_local_input_mapping(*narrow)) {region.steps.push_back(physical);break;}
                region.steps.push_back(physical);physical=physical->children()[0];boundary=narrow->parent();continue;
            }
            break;
        }
        region.boundary=boundary;region.boundary_node=physical;
        require(physical->fast_equals(*boundary->region()) && same_attributes(physical->output(),boundary->region()->output()),
            "native region boundary differs from real RDD");
        if (region.coalesced) {
            const auto source=e::CurrentAccess::get().cast<const NativeDataSourcePlanningRDD>(boundary);
            require(source && region.coalesced->source_rdd()==source && frame.parents.empty(),
                "native Coalesce EP requires its actual fixed-source boundary");
            for(const auto &step:region.steps) {
                require(bool(::lemo::is_native_projection(step)) ||
                    bool(e::CurrentAccess::get().cast<const e::FilterExec>(step)),
                    "native Coalesce EP cannot move a partition-sensitive operator across its grouping");
                for(const auto &expression:step->expressions())
                    require(expression && expression->deterministic(),
                        "native Coalesce EP requires deterministic row-local expressions");
            }
        }
        std::reverse(region.steps.begin(),region.steps.end());
        if (const auto grouped=e::CurrentAccess::get().cast<const NativeCoalescedPlanningRDD>(boundary)) {
            grouped->validate();
            if (current!=grouped) {
                gray.erase({scope,&*grouped});path.pop_back();frame.parents={same_scope(grouped)};
            } else {
                require(region.steps.empty(),"native Coalesce body acquired unrelated steps");
                frame.parents={same_scope(grouped->parent())};
            }
        } else if (const auto seed=e::CurrentAccess::get().cast<const NativeOneRowPlanningRDD>(boundary)) {
            require(frame.parents.empty() && seed->dependencies()->empty() &&
                seed->region()->output().empty() && seed->get_num_partitions()==1 &&
                current->get_num_partitions()==1 && seed->partitions()->front()->index()==0,
                "OneRowRelation must retain its independent singleton domain");
        } else if (const auto empty=e::CurrentAccess::get().cast<const NativeEmptyPlanningRDD>(boundary)) {
            require(frame.parents.empty() && empty->dependencies()->empty() &&
                current->get_num_partitions()==empty->get_num_partitions(),
                "native empty branch must retain its actual independent core");
        } else if (const auto range=e::CurrentAccess::get().cast<const NativeRangePlanningRDD>(boundary)) {
            const auto node=range->range();
            require(find_native_partition_input(*current)==range && frame.parents.empty() &&
                range->dependencies()->empty() && range->task_inputs().empty(),
                "native Range EP supports only its actual independent root leaf");
            // Each narrow RDD owns a detached copy of its physical subtree.
            // The actual RDD identity is proved above; its copied leaf must
            // retain both the logical Range and resolved default parallelism.
            const auto actual=e::CurrentAccess::get().cast<const e::RangeExec>(physical);
            require(node && actual && node->fast_equals(*actual) && node->num_slices()==actual->num_slices(),
                "native Range EP physical leaf differs from its actual RDD");
            require(node && !node->range()->is_streaming() && node->output().size()==1 &&
                node->output()[0]->data_type()==duckdb::LogicalType::BIGINT && !node->output()[0]->nullable(),
                "native Range EP requires its batch BIGINT leaf");
            const auto parts=range->partitions();
            require(parts->size()==size_t(node->is_empty_range()?0:node->num_slices()) &&
                range->get_num_partitions()==int32_t(parts->size()),"native Range EP changed its actual partition domain");
            const auto partitioning=node->output_partitioning();
            require(node->is_empty_range()?partitioning->num_partitions()==0:
                node->num_slices()==1?bool(e::CurrentAccess::get().cast<const c::SinglePartition>(partitioning)):
                bool(e::CurrentAccess::get().cast<const c::RangePartitioning>(partitioning)),"native Range EP changed its Spark distribution");
            for(size_t i=0;i<parts->size();++i)
                require(std::dynamic_pointer_cast<const NativeRangeRDDPartition>(parts->at(i)) && parts->at(i)->index()==int32_t(i),
                    "native Range EP lost its actual indexed Partition");
            if (native_range_value_input(*current) == range) {
                gray.erase({scope, &*range});
                path.pop_back();
                frame.parents = {same_scope(range)};
            }
        } else if (const auto local=e::CurrentAccess::get().cast<const NativeLocalTablePlanningRDD>(boundary)) {
            require((find_native_partition_input(*current)==local || local->slice_count()==0) && frame.parents.empty() &&
                local->scan()->fast_equals(*physical) && local->dependencies()->empty(),
                "native LocalTableScan EP requires its actual leaf");
            const auto count=local->slice_count();const auto parallelism=local->leaf_node_default_parallelism();
            require(!local->scan()->get_stream() &&
                local->slice_offset()==0 && (!local->native_data() || count==local->native_data()->row_count()) &&
                count==local->scan()->row_count() &&
                (!count || parallelism>0),
                "native LocalTableScan EP requires its native-owned collection");
            const auto parts=local->partitions();
            require(parts->size()==size_t(count?std::min<uint64_t>(count,uint64_t(parallelism)):0) && local->get_num_partitions()==int32_t(parts->size()),
                "native LocalTableScan EP partition count differs");
            if (count) {
                for(size_t i=0;i<parts->size();++i) {
                    const auto part=std::dynamic_pointer_cast<const NativeLocalTableRDDPartition>(parts->at(i));
                    const auto begin=(uint64_t(i)*count)/parts->size(), end=(uint64_t(i+1)*count)/parts->size();
                    require(part && part->index()==int32_t(i) && part->offset()==begin && part->count()==end-begin,
                        "native LocalTableScan EP partition differs from its actual Spark slice");
                }
            }
        } else if (const auto candidate=e::CurrentAccess::get().cast<const NativeWindowGroupLimitPlanningRDD>(boundary)) {
            candidate->validate();one_to_one(candidate,candidate->parent());
            if(current!=candidate) {
                gray.erase({scope,&*candidate});path.pop_back();frame.parents={same_scope(candidate)};
            } else {
                require(region.steps.empty(),"WindowGroupLimit body acquired unrelated local steps");
                const auto reader=candidate->hash_reader();
                if(reader)validate_shuffle(reader);
                frame.parents={reader?shuffle_producer(reader):same_scope(candidate->parent())};
            }
        } else if (const auto window=e::CurrentAccess::get().cast<const NativeWindowPlanningRDD>(boundary)) {
            require(native_window_input(*current)==window,
                "native Window EP requires its actual deterministic Project/Filter root chain");
            window->validate();
            const auto range_reader=window_range_reader(window);
            if (!range_reader) one_to_one(window,window->parent());
            const auto actual=e::CurrentAccess::get().cast<const e::window::WindowExec>(physical);
            require(actual && window->window_binding(),"native Window EP lost its actual binding");
            const auto reader=range_reader?range_reader:window_hash_reader(window);
            if(reader)validate_shuffle(reader);
            require(range_reader || window->window_binding()->hash_binding() ||
                (window->get_num_partitions()==1 && window->parent()->get_num_partitions()==1),
                "native Window EP requires its actual complete Single, Hash or selected Range parent");
            window->window_binding()->validate(*actual,*window->parent());
            require((window->window_binding()->input_layout()->owner() ? &*window->window_binding()->input_layout()->owner() : nullptr)==(window->parent() ? &*window->parent() : nullptr),
                "native Window EP input layout belongs to another RDD");
            if(current!=window) {
                // The Window keeps the complete child + function layout. Its
                // row-local consumer has its own root/output and may be fused
                // into the same Task by the existing narrow-region selector.
                gray.erase({scope,(window ? &*window : nullptr)});path.pop_back();frame.parents={same_scope(window)};
            } else {
                require(region.steps.empty(),"native Window root acquired unrelated local steps");
                // Hash Window compiles its actual Sort inside the same native
                // computation, so its runtime input is the original explicit
                // Shuffle bucket. Single keeps the original immediate Sort cut.
                frame.parents={reader?shuffle_producer(reader):same_scope(window->parent())};
            }
        } else if (const auto united=e::CurrentAccess::get().cast<const NativeUnionPlanningRDD>(boundary)) {
            require(native_union_input(*current)==united,
                "native Union EP requires its actual deterministic Project/Filter root chain");
            united->validate();
            if(current!=united) {
                // Preserve the actual common Union computation and its full
                // ordinal layout. Its row-local consumer is a separate narrow
                // computation, fused by the existing selector into the same Task.
                gray.erase({scope,(united ? &*united : nullptr)});path.pop_back();frame.parents={same_scope(united)};
            } else {
                // UnionRDD delegates each occurrence independently. A shared metadata
                // parent is not a persisted computation to materialize across Tasks.
                require(region.steps.empty(),"native Union root acquired unrelated local steps");
                for(const auto &parent:united->parents())frame.parents.push_back(new_scope(parent));
            }
        } else if(e::CurrentAccess::get().cast<const e::joins::FullOuterStageExec>(boundary->region())) {
            const auto body=e::CurrentAccess::get().cast<const NativeNarrowPlanningRDD>(boundary);
            require(body && native_full_outer_input(*current)==body,"Full BNLJ lost its actual complete-input phase");
            body->validate();
            if(current!=body) {
                require(!region.steps.empty(),"Full BNLJ consumer lost its local steps");
                gray.erase({scope,&*boundary});path.pop_back();frame.parents={same_scope(body)};
            } else {
                require(region.steps.empty(),"Full BNLJ phase acquired unrelated local steps");
                one_to_one(body,body->parent());frame.parents={same_scope(body->parent())};
            }
        } else if (e::CurrentAccess::get().cast<const e::SampleExec>(boundary->region())) {
            if (current != boundary) {
                require(!region.steps.empty(), "Sample consumer lost its actual local steps");
                gray.erase({scope, &*boundary}); path.pop_back(); frame.parents = {same_scope(boundary)};
            } else {
                const auto body = e::CurrentAccess::get().cast<const NativeNarrowPlanningRDD>(boundary);
                require(body && region.steps.empty(), "Sample body acquired unrelated steps");
                one_to_one(body, body->parent()); frame.parents = {same_scope(body->parent())};
            }
        } else if (is_merge_target_id_project(boundary->region()) ||
            e::CurrentAccess::get().cast<const e::datasources::v2::MergeRowsExec>(boundary->region()) ||
            e::CurrentAccess::get().cast<const e::ExpandExec>(boundary->region()) || e::CurrentAccess::get().cast<const e::ReplicateRowsExec>(boundary->region()) || e::CurrentAccess::get().cast<const e::GenerateExec>(boundary->region())) {
            const auto expand = native_expand_input(*current);
            require(expand == boundary, "Expand lost its actual generated input");
            if (current != boundary) {
                require(!region.steps.empty(), "Expand consumer lost its actual row-local steps");
                gray.erase({scope, &*boundary});path.pop_back();frame.parents={same_scope(boundary)};
            } else {
                const auto body = e::CurrentAccess::get().cast<const NativeNarrowPlanningRDD>(boundary);
                require(body && region.steps.empty(), "Expand body acquired unrelated steps");
                one_to_one(body, body->parent());
                frame.parents = {same_scope(body->parent())};
            }
        } else if (const auto source=e::CurrentAccess::get().cast<const NativeDataSourcePlanningRDD>(boundary)) {
            require(source->dependencies()->empty(),"native Source has unexpected dependencies");
        } else if (const auto shuffle=e::CurrentAccess::get().cast<const NativeShuffledPlanningRDD>(boundary)) {
            validate_shuffle(shuffle);frame.parents={shuffle_producer(shuffle)};
        } else if (const auto topk=e::CurrentAccess::get().cast<const NativeTakeOrderedPlanningRDD>(boundary)) {
            one_to_one(topk,topk->parent());
            const auto actual=e::CurrentAccess::get().cast<const e::TakeOrderedAndProjectExec>(topk->region());
            require(actual && topk->phase_binding(),"native TopK requires its actual typed phase");
            topk->phase_binding()->validate(*actual,*topk->parent());
            if(current!=topk) {
                require(topk->phase_binding()->scope()==NativeTakeOrderedScope::Final,
                    "native TopK consumers require the actual Final phase");
                const auto layout=prepare_native_rdd_output_layout(topk);
                layout->validate_owner(*topk);
                require(same_attributes(layout->business_attributes(),actual->output()),
                    "native TopK Final cutoff differs from its actual physical output");
                if (!current->region()->output_ordering().empty())
                    throw std::invalid_argument("native TopK consumer ordering requires a qualified immediate input: " +
                        current->region()->tree_string());
                gray.erase({scope,(topk ? &*topk : nullptr)});path.pop_back();frame.parents={same_scope(topk)};
            } else if(const auto reader=e::CurrentAccess::get().cast<const NativeShuffledPlanningRDD>(topk->parent());
                    reader && reader->take_ordered_origin() && reader->take_ordered_origin()->fast_equals(*actual)) {
                validate_shuffle(reader);
                // As with FinalAggregate, the actual Shuffle RDD supplies the
                // read contract; it is not an extra identity computation between
                // the Candidate Gather and its paired Global TopN consumer.
                frame.parents={shuffle_producer(reader)};
            } else if(!find_native_partition_input(*topk->parent()))frame.parents={same_scope(topk->parent())};
        } else if (const auto tail=e::CurrentAccess::get().cast<const NativeCollectTailPlanningRDD>(boundary)) {
            one_to_one(tail, tail->parent());
            const auto actual = e::CurrentAccess::get().cast<const e::CollectTailExec>(tail->region());
            require(actual && tail->phase_binding(), "Tail lost its actual typed phase");
            tail->phase_binding()->validate(*actual, *tail->parent());
            if(current!=tail) {
                qualify_native_collection_final_output(*tail);
                for(const auto &step:region.steps)
                    require(::lemo::is_native_projection(step) || e::CurrentAccess::get().cast<const e::FilterExec>(step),
                        "Tail Final cutoff requires actual Project/Filter consumers");
                gray.erase({scope,&*tail});path.pop_back();frame.parents={same_scope(tail)};
            } else {
                require(region.steps.empty(), "Tail phase acquired unrelated local steps");
                frame.parents={same_scope(tail->parent())};
            }
        } else if (const auto collect=e::CurrentAccess::get().cast<const NativeCollectLimitPlanningRDD>(boundary)) {
            one_to_one(collect,collect->parent());
            const auto actual=e::CurrentAccess::get().cast<const e::CollectLimitExec>(collect->region());
            require(actual && collect->phase_binding(), "native Collect requires its actual typed phase");
            collect->phase_binding()->validate(*actual,*collect->parent());
            if(current!=collect) {
                qualify_native_collection_final_output(*collect);
                for(const auto &step:region.steps)
                    require(::lemo::is_native_projection(step) || e::CurrentAccess::get().cast<const e::FilterExec>(step),
                        "Collect Final cutoff requires actual Project/Filter consumers");
                gray.erase({scope,&*collect});path.pop_back();frame.parents={same_scope(collect)};
            } else {
                require(region.steps.empty(), "Collect phase acquired unrelated local steps");
                frame.parents={same_scope(collect->parent())};
            }
        } else if (const auto cartesian=e::CurrentAccess::get().cast<const NativeCartesianPlanningRDD>(boundary)) {
            validate_cartesian(cartesian);
            if(current!=cartesian) {
                gray.erase({scope,&*cartesian});path.pop_back();frame.parents={same_scope(cartesian)};
            } else {
                const auto left=new_scope(cartesian->input(0)->parent());
                const auto right=new_scope(cartesian->input(1)->parent());
                frame.parents={left,right};
            }
        } else if (const auto join=e::CurrentAccess::get().cast<const NativeBroadcastJoinPlanningRDD>(boundary)) {
            join->validate();one_to_one(join,join->stream());
            if(current!=join) {
                gray.erase({scope,(join ? &*join : nullptr)});path.pop_back();frame.parents={same_scope(join)};
            } else {
                auto build=new_scope(join->build());
                const auto view=join->region()->children()[join->sides().build_index];
                if (const auto stage=e::CurrentAccess::get().cast<const e::adaptive::BroadcastQueryStageExec>(view);
                        stage && stage->is_materialized()) {
                    const auto exchange=native_broadcast_exchange(view);
                    require(bool(exchange),"native Broadcast stage has no actual producer");
                    build.broadcast=&*exchange;
                } else if (!join->is_nested_loop()) {
                    auto access = e::CurrentAccess::get();
                    build.ordinary_build = bool(access.cast<const e::exchange::BroadcastExchangeExec>(view));
                    build.reused_build = bool(access.cast<const e::exchange::ReusedExchangeExec>(view));
                }
                frame.parents={same_scope(join->stream()),build};
                frame.swap_parent_results=join->build_left();
            }
        } else if (const auto join=e::CurrentAccess::get().cast<const NativeJoinPlanningRDD>(boundary)) {
            validate_join(join);
            if (current!=join) {
                // The Join itself is a distinct real computation; its consumer
                // is a genuine local region that the existing selector may fuse.
                gray.erase({scope,(join ? &*join : nullptr)});path.pop_back();frame.parents={same_scope(join)};
            } else {
                frame.parents={join->computed_input(false)?same_scope(join->left_input()):shuffle_producer(join->left()),
                    join->computed_input(true)?same_scope(join->right_input()):shuffle_producer(join->right())};
            }
        } else if(const auto aggregate=e::CurrentAccess::get().cast<const NativeAggregatePlanningRDD>(boundary)) {
            validate_aggregate(aggregate);
            if(current!=aggregate) {
                gray.erase({scope,(aggregate ? &*aggregate : nullptr)});path.pop_back();frame.parents={same_scope(aggregate)};
            } else if(aggregate->phase_binding()->phase()==c::AggregateMode::Final &&
                    e::CurrentAccess::get().cast<const NativeShuffledPlanningRDD>(aggregate->parent())) {
                const auto shuffle=e::CurrentAccess::get().cast<const NativeShuffledPlanningRDD>(aggregate->parent());
                frame.parents={shuffle_producer(shuffle)};
            } else frame.parents={same_scope(aggregate->parent())};
        } else if(e::CurrentAccess::get().cast<const e::SortExec>(boundary->region()) ||
                  e::CurrentAccess::get().cast<const e::BaseLimitExec>(boundary->region()) ||
                  (e::CurrentAccess::get().cast<const NativeNarrowPlanningRDD>(boundary) &&
                   native_ordered_local_input_mapping(*e::CurrentAccess::get().cast<const NativeNarrowPlanningRDD>(boundary)))) {
            const auto narrow=e::CurrentAccess::get().cast<const NativeNarrowPlanningRDD>(boundary);
            require(bool(narrow),"native Sort/Limit must own its actual narrow RDD");
            if(const auto limit=e::CurrentAccess::get().cast<const e::BaseLimitExec>(boundary->region())) {
                require(bool(narrow->limit_binding()),"native Limit has no actual bounds/input certificate");
                narrow->limit_binding()->validate(*limit,*narrow->parent());
            }
            if(current!=boundary) {
                gray.erase({scope,(boundary ? &*boundary : nullptr)});path.pop_back();frame.parents={same_scope(boundary)};
            } else frame.parents={same_scope(narrow->parent())};
        } else throw p::InvalidPhysicalPlan("unknown native RDD region role");
        return frame;
    };
    const auto evaluation_key = [&](const RDD &rdd, uint64_t scope) {
        if (const auto full = e::CurrentAccess::get().cast<const e::joins::FullOuterStageExec>(rdd->region());
                full && full->phase() == e::joins::FullOuterStage::NumberBuild) {
            const auto entry = numbered_scopes.emplace(&*rdd, next_evaluation_scope);
            if (entry.second) ++next_evaluation_scope;
            scope = entry.first->second;
        }
        return EvaluationKey{scope, &*rdd};
    };
    std::vector<Frame> pending;
    pending.push_back(discover(root, evaluation_key(root, 0)));
    while (!pending.empty()) {
        auto &frame = pending.back();
        if (frame.next_parent < frame.parents.size()) {
            const auto &parent = frame.parents[frame.next_parent++];
            auto rdd = parent.rdd;
            auto scope = frame.key.first;
            // Assign scopes on descent, in the original visitation order.
            if (parent.shuffle) {
                // Separate consumers still use the same materialized map computation.
                const auto entry = shuffle_producer_scopes.emplace(parent.shuffle->dependency().get(), scope);
                rdd = parent.shuffle->parent();
                scope = entry.first->second;
            } else if (parent.broadcast) {
                const auto entry = broadcast_producer_scopes.emplace(parent.broadcast,next_evaluation_scope);
                if (entry.second) ++next_evaluation_scope;
                scope = entry.first->second;
            } else if (parent.fresh_scope) {
                // A reused view can only consume an already visited producer
                // backed by the exact same query-local build RDD. An unseen
                // build, including a fresh empty wrapper, stays independent.
                if (parent.ordinary_build) ordinary_build_scopes.emplace(&*rdd, next_evaluation_scope);
                const auto found = ordinary_build_scopes.find(&*rdd);
                scope = parent.reused_build && found != ordinary_build_scopes.end()
                    ? found->second : next_evaluation_scope++;
            }
            const auto key = evaluation_key(rdd, scope);
            if (const auto found = completed.find(key); found != completed.end()) {
                frame.region.parents.push_back(found->second);
            } else {
                pending.push_back(discover(rdd, key));
            }
            continue;
        }
        if (frame.swap_parent_results)
            std::swap(frame.region.parents[0], frame.region.parents[1]);
        for (const auto &node : frame.path) gray.erase(node);
        const auto index = result.size();
        result.push_back(std::move(frame.region));
        completed.emplace(frame.key, index);
        require(result.size() <= 10000, "native RDD computation count limit");
        pending.pop_back();
        if (!pending.empty()) pending.back().region.parents.push_back(index);
    }
    return result;
}

std::vector<p::PhysicalSourcePartition> source_splits(const NativeDataSourcePlanningRDD &source) {
    const auto &mapping = source.output_to_source_column();
    const auto scan_output = source.scan_boundary()->output();
    const auto &schema = source.input()->definition().schema;
    require(mapping.size() == scan_output.size() && mapping.size() == schema.size(),
        "native RDD EP requires its explicit complete source slot mapping");
    for (size_t i = 0; i < mapping.size(); ++i)
        require(mapping[i] == i && encode_duckdb_storage_type(scan_output[i]->data_type()) == schema[i].type &&
            (!schema[i].nullable || scan_output[i]->nullable()),
            "native RDD EP does not support a reordered/pruned or incompatible source slot mapping");
    const auto parts = source.partitions();
    require(!parts->empty() && parts->size() <= 10000, "native source RDD partition budget/domain");
    std::vector<p::PhysicalSourcePartition> splits;
    const auto fixed_parts = source.source_partitions();
    require(fixed_parts.size() == parts->size(), "native RDD partition has a foreign fixed input owner");
    for (size_t i = 0; i < parts->size(); ++i) {
        const auto selected_core = std::dynamic_pointer_cast<const NativeSourceRDDPartition>(parts->at(i));
        const auto selected = fixed_parts[i];
        require(selected_core && selected_core->index() == int32_t(i) && selected->input() == source.input(),
            "native RDD partition has a foreign fixed input owner");
        splits.push_back(selected->partition());
    }
    p::validate_source_domain_partitions(source.input()->read_domain(), splits);
    return splits;
}

std::vector<p::PhysicalSourcePartition> coalesced_source_splits(
        const NativeCoalescedPlanningRDD &coalesced, const NativeDataSourcePlanningRDD &source) {
    coalesced.validate();
    const auto splits=source_splits(source);
    const auto source_parts=source.partitions(),parent_parts=coalesced.parent()->partitions();
    require(parent_parts->size()==source_parts->size() && splits.size()==source_parts->size(),
        "native Coalesce parent/source partition domains differ");
    for(size_t i=0;i<source_parts->size();++i)
        require(parent_parts->at(i)==source_parts->at(i) && source_parts->at(i)->index()==int32_t(i),
            "native Coalesce parent lost its actual source partition identity");
    std::vector<bool> assigned(source_parts->size(),false);
    std::vector<p::PhysicalSourcePartition> grouped;
    const auto parts=coalesced.partitions();grouped.reserve(parts->size());
    for(size_t i=0;i<parts->size();++i) {
        const auto part=std::dynamic_pointer_cast<const NativeCoalescedRDDPartition>(parts->at(i));
        require(part && part->index()==int32_t(i) && !part->parent_indices().empty() &&
            part->parent_indices().size()==part->parent_partitions().size(),
            "native Coalesce group lost its actual parent partitions");
        p::PhysicalSourcePartition output;output.id=uint32_t(i);
        for(size_t j=0;j<part->parent_indices().size();++j) {
            const auto parent_index=part->parent_indices()[j];
            require(parent_index>=0 && size_t(parent_index)<source_parts->size() &&
                !assigned[size_t(parent_index)] &&
                part->parent_partitions()[j]==source_parts->at(size_t(parent_index)),
                "native Coalesce group duplicates or changes an actual source partition");
            assigned[size_t(parent_index)]=true;
            const auto &slices=splits.at(size_t(parent_index)).slices;
            output.slices.insert(output.slices.end(),slices.begin(),slices.end());
        }
        grouped.push_back(std::move(output));
    }
    require(std::all_of(assigned.begin(),assigned.end(),[](bool value){return value;}),
        "native Coalesce groups omit an actual source partition");
    require(grouped.size()==size_t(coalesced.get_num_partitions()),
        "native Coalesce groups changed the actual output partition count");
    return grouped;
}
RequestedRead locate_read(const e::PlanningBorrow<const NativeBatchPlanningRDD> &root,
        const std::vector<Region> &lineage, const NativeRDDPath &path) {
    require(!lineage.empty() && lineage.back().root == root,"source read path has no actual root region");
    auto current = root;
    size_t region = lineage.size()-1;
    std::optional<uint32_t> port;
    for (auto child : path) {
        if (const auto join=e::CurrentAccess::get().cast<const NativeBroadcastJoinPlanningRDD>(current)) {
            const auto &record=lineage.at(region);
            require(child<2 && record.root==current && record.parents.size()==2,
                "source read Broadcast Join path has no matching logical input");
            const auto next=join->logical_input(child==1);
            const auto parent=record.parents.at(child);
            require(lineage.at(parent).root==next,"source read Broadcast Join path differs from its actual build or stream");
            current=next;
            region=parent;
            port.reset();
            continue;
        }
        const auto children = current->inputs();
        require(child < children.size(),"source read path is outside actual RDD input positions");
        const auto next = e::CurrentAccess::get().cast<const NativeBatchPlanningRDD>(children[child]);
        require(bool(next),"source read path crosses foreign RDD lineage");
        const auto &record = lineage.at(region);
        if (e::CurrentAccess::get().cast<const NativeUnionPlanningRDD>(current)) {
            require(record.root == current && record.parents.size() == children.size() &&
                lineage.at(record.parents.at(child)).root == next,
                "source read Union occurrence differs from its actual evaluation scope");
            region = record.parents.at(child); port.reset();
        } else {
            // Local Join inputs are compiled inside this computation. Preserve
            // the actual left/right occurrence even for one shared reader.
            if (e::CurrentAccess::get().cast<const NativeJoinPlanningRDD>(current)) port = child;
            std::optional<size_t> selected;
            for (auto parent : record.parents) if (lineage.at(parent).root == next) {
                require(!selected || *selected==parent,"source read path has ambiguous region parent identity"); selected = parent;
            }
            if (selected) { region = *selected; port.reset(); }
        }
        current = next;
    }
    return {path,e::CurrentAccess::get().identity_key(current),region,port};
}
} // namespace lemo::native_rdd_execution_detail
