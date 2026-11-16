#include "cspark/runtime_filter/program.hpp"
#include "cspark/common/log_record.hpp"
#include "cspark/common/rpc_trace.hpp"
#include <algorithm>
#include <set>

namespace cspark::runtime_filter {
ExecutionPreparationFactory compile_preparation(const physical::PhysicalPlan &plan,
    const physical::LoweringResult &lowered,const std::vector<physical::RuntimeFilterCandidate> &selected,
    const std::vector<SourceBinding> &sources, const PartitionFileSelectors &selectors, bool row_filters) {
    std::map<uint32_t,std::set<uint32_t>> parents;
    for(const auto &stage:lowered.execution.stages)for(const auto &task:stage.tasks)for(const auto &input:task.inputs)
        if(input.producer)parents[stage.id].insert(input.producer->stage_id);
    const auto depends=[&](uint32_t stage,uint32_t ancestor) {
        std::set<uint32_t> seen;
        const auto visit=[&](const auto &self,uint32_t id)->bool {
            if(id==ancestor)return true;
            if(!seen.insert(id).second)return false;
            for(auto parent:parents[id])if(self(self,parent))return true;
            return false;
        };
        return visit(visit,stage);
    };
    std::vector<Binding> bindings;
    uint64_t local_joins=0, ambiguous_joins=0;
    for(const auto &candidate:selected) {
        const auto build=lowered.outputs.find(candidate.build);
        if(build==lowered.outputs.end() || build->second.read_kind!=PartitionReadKind::Broadcast)continue;
        const auto source=std::find_if(sources.begin(),sources.end(),
            [&](const auto &value){return value.source==candidate.source;});
        if(source==sources.end() || candidate.source_column>=source->output_to_source_column.size())continue;
        if(source->proxy.schema.size()>256 || std::any_of(source->proxy.schema.begin(),source->proxy.schema.end(),
            [](const auto &field){return internal_storage_type(field.type);}))continue;
        const auto build_stage=std::find_if(lowered.execution.stages.begin(),lowered.execution.stages.end(),
            [&](const auto &value){return value.id==build->second.stage;});
        if(build_stage==lowered.execution.stages.end())continue;
        const auto build_schema=stage_output_schema(*build_stage,build->second.port);
        if(candidate.build_column>=build_schema.size() || build_schema.size()>256 ||
            std::any_of(build_schema.begin(),build_schema.end(),[](const auto &field){return internal_storage_type(field.type);}))continue;
        std::optional<uint32_t> target_stage;
        bool ambiguous=false;
        for(const auto &trace:lowered.traces) {
            const auto &node=plan.node(trace.node);
            if(node.kind()!=physical::PhysicalNodeKind::Source ||
                dynamic_cast<const physical::SourceNode &>(node).parameters().source!=candidate.source)continue;
            if(target_stage && *target_stage!=trace.stage)ambiguous=true;
            target_stage=trace.stage;
        }
        if(!target_stage || ambiguous || depends(build->second.stage,*target_stage))continue;
        // The candidate identifies the exact business Join/key proven by the
        // selector. In the Join Stage, a managed identity partition can avoid
        // file reads. Row filtering there is already owned by the local Join.
        std::set<uint32_t> join_stages;
        for(const auto &trace:lowered.traces)
            if(trace.node==candidate.join)join_stages.insert(trace.stage);
        if(join_stages.size()!=1) {++ambiguous_joins;continue;}

        const auto stage=std::find_if(lowered.execution.stages.begin(),lowered.execution.stages.end(),
            [&](const auto &value){return value.id==*target_stage;});
        if(stage==lowered.execution.stages.end() || !stage->native_fragment)continue;
        std::optional<uint32_t> target_port;
        for(const auto &input:stage->native_fragment->sources)if(input.identity==source->proxy.identity && input.schema==source->proxy.schema) {
            if(target_port){ambiguous=true;break;}
            target_port=input.port;
        }
        if(!target_port || ambiguous)continue;
        bool consistent=true;
        for(const auto &variant:stage->native_variants) {
            const auto input=std::find_if(variant.sources.begin(),variant.sources.end(),[&](const auto &value){return value.port==*target_port;});
            consistent=consistent && input!=variant.sources.end() && input->identity==source->proxy.identity && input->schema==source->proxy.schema;
        }
        if(!consistent)continue;
        const auto target_column = source->output_to_source_column[candidate.source_column];
        Binding binding{build->second.stage,build->second.port,candidate.build_column,*target_stage,*target_port,target_column,{}};
        if (*join_stages.begin() == *target_stage) {
            const auto &fixed = plan.sources().at(source->source);
            const auto selector = fixed.snapshot ? selectors.find({fixed.snapshot->table_id,fixed.snapshot->metadata_uri}) : selectors.end();
            const bool matching_field = selector != selectors.end() && target_column < source->proxy.schema.size() &&
                source->proxy.schema[target_column].id == selector->second.field_id &&
                build_schema[candidate.build_column].type.kind == TypeKind::BigInt;
            // Require this exact build port to be the ordinary broadcast input
            // of every task whose file selection could change.
            const bool consumes_build = matching_field && std::all_of(stage->tasks.begin(),stage->tasks.end(),[&](const auto &task) {
                return std::any_of(task.input_ports.begin(),task.input_ports.end(),[&](const auto &port) {
                    if (port.kind != PartitionReadKind::Broadcast || port.exchange != build->second.exchange)
                        return false;
                    std::set<uint32_t> producers;
                    for (const auto index : port.inputs) {
                        const auto &input = task.inputs.at(index);
                        if (!input.producer || input.producer->stage_id != binding.producer_stage ||
                            input.producer->port != binding.producer_port || input.producer->partition != 0)
                            return false;
                        if (input.shuffle) {
                            const auto &read = *input.shuffle;
                            return port.inputs.size() == 1 && read.map_begin == 0 &&
                                read.map_end == build_stage->tasks.size() && read.bucket_end == 1;
                        }
                        producers.insert(input.producer->task_id);
                    }
                    return producers.size() == build_stage->tasks.size();
                });
            });
            if (!consumes_build) {
                if (candidate.partition_only || matching_field) capture_log([&] {
                    LogRecord record("master","runtime_filter","DEBUG","partition_pruning_skipped");
                    record.field("stage",*target_stage).field("producer_stage",binding.producer_stage)
                        .field("partition_field_matches",matching_field).field("broadcast_matches",consumes_build);
                    emit_log(std::clog,std::move(record));
                });
                ++local_joins;
                continue;
            }
            binding.partition_files = selector->second;
        }
        if (!binding.partition_files && (candidate.partition_only || !row_filters)) continue;
        bindings.push_back(std::move(binding));
        // Optional edges are also dependencies for admission, never new DAG
        // authority. Reject cycles including previously admitted filter hops.
        parents[*target_stage].insert(build->second.stage);
        capture_log([&] {
            LogRecord record("master","runtime_filter","INFO","runtime_filter_binding");
            if(cspark_query_trace_enabled())record.field("trace_parent",current_rpc_trace_parent());
            record.field("producer_stage",build->second.stage).field("producer_port",build->second.port)
                .field("key_column",candidate.build_column).field("target_stage",*target_stage)
                .field("target_port",*target_port).field("target_column",source->output_to_source_column[candidate.source_column]);
            emit_log(std::clog,std::move(record));
        });
    }
    capture_log([&] {
        LogRecord record("master","runtime_filter","INFO","runtime_filter_selection");
        if(cspark_query_trace_enabled())record.field("trace_parent",current_rpc_trace_parent());
        record.field("candidates",selected.size()).field("installed",bindings.size())
            .field("skipped_local_join",local_joins).field("skipped_ambiguous_join",ambiguous_joins);
        emit_log(std::clog,std::move(record));
    });
    std::map<uint32_t,unsigned> depths;
    const auto depth=[&](const auto &self,uint32_t stage)->unsigned {
        const auto cached=depths.find(stage);if(cached!=depths.end())return cached->second;
        unsigned value=0;
        for(const auto &binding:bindings)if(binding.target_stage==stage)
            value=std::max(value,1+self(self,binding.producer_stage));
        depths[stage]=value;return value;
    };
    unsigned hops=1;
    for(const auto &binding:bindings)hops=std::max(hops,depth(depth,binding.target_stage));
    // A single immutable query-local deadline covers the admitted chain. Its
    // bounded allowance grows with hops, never with repeated polling.
    return make_preparation(std::move(bindings),std::chrono::milliseconds(100*std::min(10U,hops)));
}
} // namespace cspark::runtime_filter
