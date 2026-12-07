#include "lemo/common/compilation_diagnostic.hpp"
#include "lemo/common/startup_trace.hpp"
#include "../native_rdd_graph_compiler.hpp"
#include "input_analysis.hpp"
#include "computation_records.hpp"
#include "../native_rdd_execution_internal.hpp"
#include "lemo/execution/sql_execution_rdd.hpp"
#include "lemo/rdd/shuffle_dependency.hpp"
#include "lemo/spark_task/native_rdd.hpp"
#include <algorithm>
#include <map>
#include <set>
#include <tuple>

namespace lemo {
namespace p = physical;
namespace pc = p::compilation;
namespace e = execution;
namespace c = catalyst;
using namespace native_rdd_execution_detail;
NativeRDDExecution NativeRDDGraphCompiler::assemble(const e::PlanningRDD::Ptr &wrapped,
        const std::shared_ptr<e::SQLExecutionRDD> &sql,
        p::PlanIdentity identity, p::SessionId session,
        execution::PlanningDispatcher &planning_owner, NativeJobCaptures *action_captures,
        ObserverBuilder &build_observer, InputAnalysis &inputs, ComputationDescription &descriptions, NativeJobStageIds *stage_ids) {
    const auto &root = inputs.root;
    auto &read_policy = inputs.read_policy;
    const auto &requested_reads = inputs.requested_reads;
    auto &graph = descriptions.graph;
    auto &encodings = descriptions.encodings;
    auto &outputs = descriptions.outputs;
    auto &job_shuffles = descriptions.job_shuffles;
    auto &job_broadcasts = descriptions.job_broadcasts;
    auto &shuffle_origins = descriptions.shuffle_origins;
    auto &coalescible_exchanges = descriptions.coalescible_exchanges;
    auto &actual_shuffle_bindings = descriptions.actual_shuffle_bindings;
    p::ResultContract result;result.root=outputs.back().ref;
    const auto &result_layout=*outputs.back().layout;
    require(!result_layout.business_attributes().empty() && !result_layout.row_carrier_ordinal(),
        "native RDD EP does not publish a private row-domain carrier");
    for(size_t i=0;i<result_layout.business_to_storage().size();++i) {
        const auto slot=result_layout.business_to_storage()[i];
        result.columns.push_back(outputs.back().output.columns.at(slot));
        result.columns.back().name=result_layout.business_attributes().at(i)->name();
        result.bindings.push_back({slot,uint32_t(i),result.columns.back().value});
    }
    graph.result=result;
    // A zero-partition narrow chain has no execution to fuse. Keep its compiled
    // schema/cutoff facts, but only real Exchange writers and the result own
    // schedulable Stage records. Never remove a zero-map Exchange dependency.
    std::set<uint32_t> referenced_computations;
    for (const auto &consumer:graph.computations) for (const auto &part:consumer.partitions)
        for (const auto &input:part.inputs) if(input.producer) referenced_computations.insert(input.producer->stage_id);
    graph.computations.erase(std::remove_if(graph.computations.begin(),graph.computations.end(),[&](const auto &record) {
        if (!record.partitions.empty() || !record.exchanges.empty() || record.id==graph.execution.result_stage) return false;
        require(!referenced_computations.count(record.id), "a zero narrow domain cannot supply a real producer Task");
        return true;
    }),graph.computations.end());
    const auto expected_materializations=job_shuffles.size()+job_broadcasts.size()+1;
    std::map<p::NodeId,uint32_t> computation_ids;
    for (const auto &computation : graph.computations) computation_ids.emplace(computation.request.node.id,computation.id);
    std::map<std::pair<uint32_t,uint32_t>,uint32_t> native_input_ports;
    auto lowered=lemo::diagnose_compilation("ep.regions",__FILE__,__LINE__,[]{return "compile and validate execution regions";},[&] {
    StartupTrace timing("master", "spark_read.lower_regions");
    return pc::lower_execution_regions(std::move(graph),{identity,session,{},{}},
        [&](const p::FragmentRequest &selected) {
            const auto found=encodings.find(selected.node.id);
            require(found!=encodings.end(),"native encoder received unknown selected computation");
            auto encoded=encode_selected_region(selected,found->second,identity,session);
            if (!requested_reads.empty()) for (const auto &port : encoded.ports)
                native_input_ports.emplace(std::make_pair(computation_ids.at(selected.node.id),port.physical_port),port.native_port);
            return encoded;
        });
    });
    require(lowered.execution.stages.size()==expected_materializations,"native DAG acquired or removed a real Shuffle boundary");
    c::PlanSchema public_schema; std::vector<c::ExprId> expr_ids;
    for (const auto &attribute : root->region()->output()) {
        public_schema.fields.push_back({attribute->name(),attribute->data_type(),attribute->nullable(),attribute->metadata(),attribute->type_annotations()});
        expr_ids.push_back(attribute->expr_id());
    }
    // Only the exact real Final/Hash reader above can declare a coalescing
    // domain. Analysis of an arbitrary source/Join/explicit repartition never
    // grants permission merely because its Task bytes look similar.
    if(read_policy.enabled && read_policy.coalesce)for(auto &stage:lowered.execution.stages) {
        const auto analysis=analyze_physical_shuffle_reads(lowered.execution,stage);
        if(analysis.groups.size()!=1)continue;
        const auto &group=analysis.groups.front();
        if(group.inputs.size()!=1 || group.tasks.size()<2)continue;
        const auto exchange=group.inputs.front().exchange;
        const auto origin=shuffle_origins.find(exchange);
        if(!coalescible_exchanges.count(exchange) || origin==shuffle_origins.end() ||
                origin->second!=e::exchange::ShuffleOrigin::ENSURE_REQUIREMENTS)continue;
        stage.shuffle_reads=analysis.groups;
        read_policy.groups.emplace(stage.id,stage.shuffle_reads);
    }
    if(stage_ids) {
        std::map<uint32_t,uint32_t> exchanges,stages;
        std::map<uint32_t,int32_t> shuffle_ids;
        std::map<uint32_t,int32_t> broadcast_ids;
        for(const auto &capture:job_shuffles) {
            const auto dependency=capture.shuffle?capture.shuffle->dependency():capture.cartesian_map->dependency();
            const auto shuffle=dependency->shuffle_id();
            exchanges.emplace(capture.exchange,stage_ids->exchange(shuffle));
            shuffle_ids.emplace(capture.exchange,shuffle);
        }
        for(const auto &capture:job_broadcasts) {
            exchanges.emplace(capture.exchange,stage_ids->broadcast_exchange(capture.build->id()));
            broadcast_ids.emplace(capture.exchange,capture.build->id());
        }
        std::shared_ptr<const ExecutionPlanValidation> verified;
        PlanValidationReuse reuse;
        const auto order=validate_plan_reusing(lowered.execution,lowered.validation,verified,reuse);
        std::map<uint32_t,PlanStage *> original_stages;
        for(auto &stage:lowered.execution.stages)original_stages.emplace(stage.id,&stage);
        for(auto id:order) {
            auto &stage=*original_stages.at(id);
            std::vector<int32_t> sources;
            std::vector<int32_t> broadcasts;
            for(auto &exchange:stage.exchanges) {
                const auto source=shuffle_ids.find(exchange.id);
                if(source!=shuffle_ids.end())sources.push_back(source->second);
                const auto broadcast=broadcast_ids.find(exchange.id);
                if(broadcast!=broadcast_ids.end())broadcasts.push_back(broadcast->second);
                exchange.id=exchanges.at(exchange.id);
            }
            for(auto &task:stage.tasks) {
                for(auto &input:task.inputs)if(input.producer)input.producer->stage_id=stages.at(input.producer->stage_id);
                for(auto &port:task.input_ports)if(port.exchange)port.exchange=exchanges.at(port.exchange);
            }
            for(auto &group:stage.shuffle_reads)for(auto &input:group.inputs)if(input.exchange)input.exchange=exchanges.at(input.exchange);
            std::sort(sources.begin(),sources.end());
            std::sort(broadcasts.begin(),broadcasts.end());
            const auto next=stage_ids->producer(sources,stage,broadcasts);stages.emplace(id,next);stage.id=next;
        }
        lowered.execution.result_stage=stages.at(lowered.execution.result_stage);
        for(auto &entry:lowered.outputs) {
            auto &output=entry.second;output.stage=stages.at(output.stage);
            if(output.exchange)output.exchange=exchanges.at(output.exchange);
            for(auto &partition:output.partitions)for(auto &producer:partition.second)producer.stage_id=stages.at(producer.stage_id);
        }
        for(auto &trace:lowered.traces)trace.stage=stages.at(trace.stage);
        for(auto &trace:lowered.input_origins)trace.stage=stages.at(trace.stage);
        for(auto &capture:job_shuffles)capture.exchange=exchanges.at(capture.exchange);
        for(auto &capture:job_broadcasts)capture.exchange=exchanges.at(capture.exchange);
        std::map<uint32_t,e::exchange::ShuffleOrigin> origins;
        for(const auto &entry:shuffle_origins)origins.emplace(exchanges.at(entry.first),entry.second);
        shuffle_origins=std::move(origins);
        std::set<uint32_t> coalescible;
        for(auto id:coalescible_exchanges)coalescible.insert(exchanges.at(id));
        coalescible_exchanges=std::move(coalescible);
        std::map<uint32_t,NativeShuffleQueryStageBinding> bindings;
        for(auto &entry:actual_shuffle_bindings) {
            entry.second.exchange_id=exchanges.at(entry.first);
            bindings.emplace(entry.second.exchange_id,std::move(entry.second));
        }
        actual_shuffle_bindings=std::move(bindings);
        for(auto &entry:descriptions.read_computations)entry.second.exchange=exchanges.at(entry.second.exchange);
        decltype(read_policy.groups) policy_groups;
        for(auto &entry:read_policy.groups) {
            for(auto &group:entry.second)for(auto &input:group.inputs)if(input.exchange)input.exchange=exchanges.at(input.exchange);
            policy_groups.emplace(stages.at(entry.first),std::move(entry.second));
        }
        read_policy.groups=std::move(policy_groups);
        // The remapped definition is revalidated below, before any witness or
        // observer is issued; source dependency identity alone never grants reuse.
    }
    // Resolve the producer from the final lowered EP, rather than assuming its
    // Stage id equals a pre-lowering computation id. Retain PP metadata only
    // for domains actually attached to this query's native coalescing policy.
    std::vector<NativeShuffleQueryStageBinding> observer_bindings;
    std::set<uint32_t> observed_exchanges;
    for(const auto &domain:read_policy.groups)for(const auto &group:domain.second)for(const auto &input:group.inputs) {
        if(!observed_exchanges.insert(input.exchange).second)continue;
        const auto found=actual_shuffle_bindings.find(input.exchange);
        require(found!=actual_shuffle_bindings.end(),"native AQE read domain lost its actual Exchange");
        auto binding=found->second;size_t owners=0;
        for(const auto &producer:lowered.execution.stages)for(const auto &exchange:producer.exchanges)
            if(exchange.id==input.exchange) {
                require(exchange.kind==ExchangeKind::Hash && exchange.buckets==binding.buckets,
                    "native AQE actual Exchange differs from lowered EP");
                binding.producer_stage=producer.id;binding.output_port=exchange.port;++owners;
            }
        require(owners==1,"native AQE actual Exchange has ambiguous EP ownership");
        observer_bindings.push_back(std::move(binding));
    }
    CompiledQuery query(std::move(lowered.execution));
    // Changed read-domain declarations invalidate the old stage fingerprint.
    // Reuse only matching immutable evidence; changed stages revalidate here.
    PlanValidationReuse validation_reuse;
    lemo::diagnose_compilation("ep.validation",__FILE__,__LINE__,[]{return "validate published execution plan";},[&] {
        validate_plan_reusing(query,lowered.validation,query.validation,validation_reuse);
    });
    read_policy.definition=query.validation;
    auto adaptive=std::make_shared<AdaptivePhysicalPlan>();
    adaptive->shuffle_read_policy=std::move(read_policy);
    std::vector<NativeResultPlanBinding::ShuffleBinding> source_bindings;
    // Source binding provenance is necessary even when optional coalescing is
    // disabled; it must not depend on the legacy decision policy's switch.
    for (const auto &entry : actual_shuffle_bindings) {
        auto b = entry.second; size_t owners = 0;
        for (const auto &producer : query.stages) for (const auto &edge : producer.exchanges)
            if (edge.id == b.exchange_id) {
                require(edge.kind == ExchangeKind::Hash && edge.buckets == b.buckets,
                    "source Hash binding differs from its actual lowered EP");
                b.producer_stage = producer.id; b.output_port = edge.port; ++owners;
            }
        require(owners == 1,"source Hash binding has ambiguous native ownership");
        source_bindings.push_back({e::CurrentAccess::get().identity_key(b.reader),e::CurrentAccess::get().identity_key(b.exchange),
            b.shuffle_id,b.exchange_id,b.producer_stage,b.output_port,b.buckets});
    }
    if(!observer_bindings.empty())adaptive->materialization_observer=
        build_observer(std::move(observer_bindings), planning_owner);
    lemo::diagnose_compilation("ep.shuffle.policy",__FILE__,__LINE__,[]{return "validate Shuffle read policy";},[&] {
        validate_adaptive_shuffle_read_policy(query,*adaptive->shuffle_read_policy);
    });
    query.adaptive=std::move(adaptive);
    // Preserve the existing rejection/compilation order before publishing any
    // native execution attachment; direct computation is sealed only on success.
    const auto sealed = e::export_execution_rdd(wrapped);
    require(sealed == sql, "native RDD export changed the actual SQLExecutionRDD core");
    query.native_job=lemo::diagnose_compilation("ep.job.capture",__FILE__,__LINE__,[]{return "bind native Job Shuffle producers";},[&] {
        return capture_native_job_compilation(sql,query,job_shuffles,job_broadcasts);
    });
    auto result_binding = NativeResultPlanBinding(e::CurrentAccess::get().identity_key(wrapped->region()), query.validation);
    result_binding.shuffles_ = std::move(source_bindings);
    for (const auto &capture : job_broadcasts) {
        size_t owners = 0;
        for (const auto &stage : query.stages) for (const auto &exchange : stage.exchanges) {
            if (exchange.id != capture.exchange) continue;
            require(exchange.kind == ExchangeKind::Broadcast && exchange.buckets == 1,
                "source Broadcast binding differs from its actual lowered EP");
            result_binding.broadcasts_.push_back({capture.build,{exchange.id,stage.id,exchange.port}});
            ++owners;
        }
        require(owners == 1,"source Broadcast binding has ambiguous native ownership");
    }
    if(action_captures)*action_captures={std::move(job_shuffles),std::move(job_broadcasts)};
    issue_read_bindings(result_binding,query,inputs,descriptions,native_input_ports,lowered);
    return {{std::move(query),std::move(result),std::move(public_schema),std::move(expr_ids)},std::move(result_binding)};
}

} // namespace lemo
