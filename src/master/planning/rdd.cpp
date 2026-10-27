#include "cspark/master/planning.hpp"
#include "cspark/storage/uri.hpp"
#include <algorithm>
#include <functional>
#include <map>
#include <set>
#include <numeric>
#include <stdexcept>

namespace cspark {
namespace {
void require(bool ok,const char *message) {
    if(!ok)throw std::invalid_argument(std::string("RDD planning: ")+message);
}
std::vector<uint32_t> domain(uint32_t n) {
    std::vector<uint32_t> result(n);std::iota(result.begin(),result.end(),0);return result;
}
// Compile-time guarantees, derived from actual input dependencies, never from
// source file counts or a requested Dataset distribution. Each field is an
// alternative single-column key using the runtime's fixed Hash/bucket rule.
using HashFields = std::set<uint32_t>;
std::map<uint32_t,HashFields> output_hash_fields(const LocalPlan &plan,
    const std::map<uint32_t,HashFields> &inputs) {
    std::map<uint32_t,HashFields> outputs;
    // Restrict propagation to the first supported slice. Shared field-origin
    // tracing is also used by validate_rdd_graph; it proves identity, not layout.
    const bool supported = std::all_of(plan.nodes.begin(),plan.nodes.end(),[](const auto &node) {
        return node.kind == LocalNodeKind::Input || node.kind == LocalNodeKind::Filter ||
            node.kind == LocalNodeKind::Project || node.kind == LocalNodeKind::InnerJoin;
    });
    for (const auto &output : plan.outputs) {
        auto &fields = outputs[output.id];
        if (!supported) continue;
        const auto root = std::find_if(plan.nodes.begin(),plan.nodes.end(),
            [&](const auto &node) { return node.id == output.node; });
        for (const auto &field : root->schema) {
            const auto origins = rdd_field_origins(plan,output.node,field.id);
            if (!origins.empty() && std::all_of(origins.begin(),origins.end(),[&](const auto &origin) {
                const auto input = inputs.find(origin.first);
                if (input == inputs.end() || !input->second.count(origin.second)) return false;
                const auto port = std::find_if(plan.inputs.begin(),plan.inputs.end(),
                    [&](const auto &p) { return p.id == origin.first; });
                const auto source = std::find_if(port->schema.begin(),port->schema.end(),
                    [&](const auto &f) { return f.id == origin.second; });
                return source != port->schema.end() && source->type == field.type;
            })) fields.insert(field.id);
        }
    }
    return outputs;
}
void split_source(RDD &result,const TableDefinition &source,const ScanPlanningOptions &scan,RDDGraph &graph) {
        std::vector<PlanInput> files;
        for(const auto &file:source.files) {require(!file.empty(),"empty source file");files.push_back({std::filesystem::absolute(file).lexically_normal(),{}});}
        for(const auto &uri:source.object_uris){validate_object_uri(uri);files.push_back({{},{},uri});}
        require(source.files.empty() || source.object_uris.empty(),"mixed file/object source");
        if(source.empty_source){require(files.empty(),"empty source carries files");files.push_back({{},{},{},true});}
        require(!files.empty(),"source has no ranges");
        const auto target=scan_target_bytes(files,scan,source.file_statistics);
        if(scan.max_partition_bytes!=128ULL*1024*1024 || scan.open_cost_bytes!=4ULL*1024*1024 || scan.minimum_partitions) {
            if(!graph.strategy_reason.empty())graph.strategy_reason+="; ";
            graph.strategy_reason+="scan dataset="+std::to_string(result.id)+" target_bytes="+std::to_string(target)+
                " max_bytes="+std::to_string(scan.max_partition_bytes)+" open_cost_bytes="+std::to_string(scan.open_cost_bytes)+
                " minimum_partitions="+std::to_string(scan.minimum_partitions);
        }
        bool ordinal_collision=false;
        for(const auto &field:result.schema) {
            auto name=field.name;
            for(auto &c:name)if(c>='A' && c<='Z')c=char(c-'A'+'a');
            ordinal_collision|=name=="file_row_number";
        }
        std::vector<PlanInput> whole_files;
        std::vector<std::vector<PlanInput>> splits;
        for(const auto &file:files) {
            const auto identity=file.uri.empty()?file.file.string():file.uri;
            const auto metadata=source.file_row_groups.find(identity);
            const auto statistics=source.file_statistics.find(identity);
            if(ordinal_collision || file.empty || metadata==source.file_row_groups.end() ||
                metadata->second.size()<2 || statistics==source.file_statistics.end() || statistics->second.data_bytes<target) {
                whole_files.push_back(file);continue;
            }
            uint64_t next_row=0,begin=0,bytes=0;
            std::vector<std::vector<PlanInput>> ranges;
            const auto flush=[&] {
                if(begin==next_row)return;
                auto input=file;input.range=ParquetReadRange{begin,next_row};ranges.push_back({std::move(input)});
                begin=next_row;bytes=0;
            };
            for(const auto &group:metadata->second) {
                require(group.row_start==next_row && group.rows<=uint64_t(INT64_MAX)-next_row,"invalid fixed row-group coverage");
                if(!group.rows)continue;
                if(begin!=next_row && (group.compressed_bytes>target || bytes>target-group.compressed_bytes))flush();
                next_row+=group.rows;
                bytes=group.compressed_bytes>UINT64_MAX-bytes?UINT64_MAX:bytes+group.compressed_bytes;
            }
            flush();
            require(next_row==statistics->second.rows,"row groups differ from fixed file statistics");
            // Preserve whole-file fallback for unsplittable/small compressed
            // content or plans whose ranges would exceed metadata bounds.
            if(ranges.size()<2 || splits.size()+ranges.size()+files.size()>10000)whole_files.push_back(file);
            else for(auto &range:ranges)splits.push_back(std::move(range));
        }
        auto groups=group_source_inputs(whole_files,target,scan.open_cost_bytes,source.file_statistics);
        for(auto &split:splits)groups.push_back(std::move(split));
        for(size_t i=0;i<groups.size();++i){result.partitions.push_back(i);result.source_partitions.push_back({static_cast<uint32_t>(i),std::move(groups[i])});}
        if(source.snapshot)graph.snapshots.push_back(*source.snapshot);
}
}
RDDGraph plan_rdds(const DatasetGraph &data,uint32_t partitions,ScanPlanningOptions scan) {
    validate_dataset_graph(data);scan.validate();require(partitions>0 && partitions<=10000,"partition count");
    RDDGraph graph;graph.strategy_reason=data.strategy_reason;
    std::map<uint32_t,const Dataset *> datasets;
    std::map<uint32_t,const DatasetOperator *> producers;
    std::map<uint32_t,size_t> rdds;
    std::map<uint32_t,HashFields> hash_fields;
    std::set<uint32_t> built;
    for(const auto &dataset:data.datasets)datasets.emplace(dataset.id,&dataset);
    for(const auto &op:data.operators)for(const auto &output:op.outputs)producers.emplace(output.dataset_id,&op);
    const auto add=[&](uint32_t id,std::vector<uint32_t> ids) {
        RDD rdd;rdd.id=id;rdd.dataset_id=id;rdd.schema=datasets.at(id)->schema;rdd.shared_materialization=datasets.at(id)->shared_materialization;rdd.source_identity=datasets.at(id)->source_identity;rdd.partitions=std::move(ids);
        rdds.emplace(id,graph.rdds.size());graph.rdds.push_back(std::move(rdd));
    };
    std::function<void(uint32_t)> plan=[&](uint32_t id) {
        if(rdds.count(id))return;
        const auto &dataset=*datasets.at(id);
        if(dataset.source) {
            add(id,{});split_source(graph.rdds.back(),*dataset.source,scan,graph);return;
        }
        const auto &op=*producers.at(id);
        if(built.count(op.id))return;
        for(const auto &input:op.inputs)plan(input.dataset_id);
        RDDOperator physical;physical.id=op.id;physical.local_plan=op.computation;
        std::vector<uint32_t> children;
        const auto output_root=std::find_if(physical.local_plan.nodes.begin(),physical.local_plan.nodes.end(),
            [&](const auto &node){return node.id==physical.local_plan.outputs.front().node;});
        const bool union_all=physical.local_plan.outputs.size()==1 && output_root->kind==LocalNodeKind::UnionAll &&
            std::all_of(op.inputs.begin(),op.inputs.end(),[](const auto &input){return input.distribution==DataDistribution::Preserve;});
        if(union_all)children=domain(partitions);
        const bool broadcast=std::any_of(op.inputs.begin(),op.inputs.end(),[](const auto &in){return in.distribution==DataDistribution::Broadcast;});
        for(const auto &input:op.inputs) {
            if(union_all)continue;
            const auto &parent=graph.rdds.at(rdds.at(input.dataset_id));
            std::vector<uint32_t> expected;
            if(input.distribution==DataDistribution::Preserve)
                expected=broadcast?domain(std::min<uint32_t>(partitions,parent.partitions.size())):parent.partitions;
            else if((input.distribution==DataDistribution::Hash || input.distribution==DataDistribution::Range))expected=domain(partitions);
            else if(input.distribution==DataDistribution::Gather)expected={0};
            if(!expected.empty()) {
                require(children.empty() || children==expected,"incompatible input partition domains");children=std::move(expected);
            }
        }
        if(children.empty())children=op.inputs.empty()?std::vector<uint32_t>{0}:domain(partitions);
        size_t union_partition=0;
        std::map<uint32_t,HashFields> input_hash_fields;
        for(const auto &input:op.inputs) {
            const auto &parent=graph.rdds.at(rdds.at(input.dataset_id));
            RDDDependency dependency;dependency.rdd_id=parent.id;dependency.port=input.port;
            const bool satisfies_hash = output_root->kind == LocalNodeKind::InnerJoin &&
                input.distribution == DataDistribution::Hash &&
                parent.partitions == domain(partitions) && hash_fields[parent.id].count(input.key_field);
            if(input.distribution==DataDistribution::Preserve || satisfies_hash) {
                dependency.kind=DependencyKind::Narrow;
                if(union_all || parent.partitions!=children) {
                    for(auto child:children)dependency.partition_map.push_back({child,{}});
                    for(size_t i=0;i<parent.partitions.size();++i)dependency.partition_map[(union_all?union_partition++:i)%children.size()].parents.push_back(parent.partitions[i]);
                }
                if (!union_all && parent.partitions == children)
                    input_hash_fields[input.port] = hash_fields[parent.id];
                if (satisfies_hash && graph.strategy_reason.size() < 32000)
                    graph.strategy_reason += "RDD op " + std::to_string(op.id) + " input " +
                        std::to_string(input.port) + ": existing Hash field " + std::to_string(input.key_field) +
                        " / buckets " + std::to_string(partitions) + " satisfies requirement; Narrow; ";
            } else {
                RDDExchange exchange;exchange.id=graph.exchanges.size()+1;exchange.rdd_id=parent.id;
                exchange.kind=input.distribution==DataDistribution::Range?ExchangeKind::Range:input.distribution==DataDistribution::Hash?ExchangeKind::Hash:
                    input.distribution==DataDistribution::Broadcast?ExchangeKind::Broadcast:ExchangeKind::Gather;
                exchange.buckets=partitioned_exchange(exchange.kind)?partitions:1;exchange.key_field=input.key_field;
                dependency.kind=input.distribution==DataDistribution::Range?DependencyKind::RangeExchange:input.distribution==DataDistribution::Hash?DependencyKind::HashExchange:
                    input.distribution==DataDistribution::Broadcast?DependencyKind::Broadcast:DependencyKind::Gather;
                // A fixed RDD and identical layout describe the same exchange
                // work even when independent branches request it. Keep the
                // consumer dependencies separate, but share producer identity.
                const auto shared=std::find_if(graph.exchanges.begin(),graph.exchanges.end(),[&](const auto &prior) {
                    return prior.rdd_id==exchange.rdd_id && prior.kind==exchange.kind &&
                        prior.buckets==exchange.buckets && prior.key_field==exchange.key_field;
                });
                if(shared!=graph.exchanges.end())dependency.exchange=shared->id;
                else {dependency.exchange=exchange.id;graph.exchanges.push_back(exchange);}
                if (exchange.kind == ExchangeKind::Hash) input_hash_fields[input.port] = {input.key_field};
                if (exchange.kind == ExchangeKind::Hash && output_root->kind == LocalNodeKind::InnerJoin &&
                    graph.strategy_reason.size() < 32000)
                    graph.strategy_reason += "RDD op " + std::to_string(op.id) + " input " +
                        std::to_string(input.port) + ": Hash field " + std::to_string(input.key_field) +
                        " / buckets " + std::to_string(partitions) +
                        " not proven in exact parent domain; HashExchange; ";
            }
            physical.inputs.push_back(std::move(dependency));
        }
        const auto output_hash = output_hash_fields(op.computation,input_hash_fields);
        for(const auto &output:op.outputs) {
            add(output.dataset_id,children);physical.outputs.push_back({output.port,output.dataset_id});
            hash_fields[output.dataset_id] = output_hash.at(output.port);
        }
        graph.operators.push_back(std::move(physical));built.insert(op.id);
    };
    plan(data.result_dataset);graph.result_rdd=data.result_dataset;
    validate_rdd_graph(graph);return graph;
}
} // namespace cspark
