#include "lemo/plan/capacity.hpp"
#include "lemo/common/startup_trace.hpp"
#include "lemo/plan/plan.hpp"
#include "lemo/plan/comparison.hpp"
#include "validation_view.hpp"
#include "lemo/protocol/detail/task_binding_validation.hpp"
#include "shuffle_read_analysis.hpp"
#include "lemo/plan/shared_shuffle.hpp"
#include <algorithm>
#include <array>
#include <sstream>
#include <functional>
#include <map>
#include <set>
#include <tuple>
#include <stdexcept>

namespace lemo {
// Successful proofs retain owned immutable values; revisions share these
// records, with no mutable cache and no reference chain to earlier versions.
class ExecutionPlanValidation {
public:
    using Stage = validation_detail::StageEvidence;
    ExecutionPlan header;
    std::map<uint32_t, std::shared_ptr<const Stage>> stages;
};
namespace {
void require(bool ok, const char *message) {
    if (!ok) throw std::invalid_argument(std::string("typed execution plan: ") + message);
}
using Block = std::tuple<uint32_t, uint32_t, uint32_t>; // Task, port, partition.
// A general Range action preserves its child's transport ports. Qualify only
// the actual external port of a checked Cartesian child; the complete child
// pair-domain proof still runs in validate_general_range_inputs.
bool checked_cartesian_input(const TaskComputationBase &computation,uint32_t port) {
    const auto &fragment=computation.fragment();
    if(fragment.format_version==53)
        return fragment.partition_pairs && fragment.partitioning.broadcast &&
            (port==fragment.partitioning.broadcast->probe_port || port==fragment.partitioning.broadcast->build_port);
    if(!computation.region())return false;
    bool found=false;
    for(size_t i=0;i<computation.region()->nodes.size();++i)
        for(const auto &input:computation.region()->nodes[i].inputs)
            if(!input.node && input.nodes.empty() && input.external==port) {
                if(!checked_cartesian_input(*computation.children().at(i),input.port))return false;
                found=true;
            }
    return found;
}
// One interval per producing Task/output, never one entry per logical block.
class BlockDomain {
public:
    BlockDomain() = default;
    template<class Stage> BlockDomain(const Stage &stage, uint32_t port) {
        for (const auto &task : stage.tasks) {
            const auto output=std::find_if(task.output_ports.begin(),task.output_ports.end(),
                [&](const auto &value){return value.port==port;});
            require(output!=task.output_ports.end(),"missing producer port layout");
            const uint64_t begin=partitioned_output(output->layout)?0:output->partition;
            const uint64_t end=partitioned_output(output->layout)?output->buckets:begin+1;
            require(ranges_.emplace(task.id,Range{port,begin,end}).second,"duplicate producer Task");
            size_+=end-begin;
        }
    }
    BlockDomain(const validation_detail::NodeView &stage, uint32_t port) : node_(&stage), port_(port) {
        for (const auto &task : stage.tasks) {
            const auto range = output_range(task);
            size_ += range.end - range.begin;
        }
    }
    bool count(const Block &block) const {
        if (node_) {
            if (port_ != std::get<1>(block)) return false;
            const auto *task = node_->find_task(std::get<0>(block));
            if (!task) return false;
            const auto range = output_range(validation_detail::TaskView{*node_, *task});
            return range.begin <= std::get<2>(block) && std::get<2>(block) < range.end;
        }
        const auto found=ranges_.find(std::get<0>(block));
        return found!=ranges_.end() && found->second.port==std::get<1>(block) &&
            found->second.begin<=std::get<2>(block) && std::get<2>(block)<found->second.end;
    }
    bool matches(const std::set<Block> &selected, std::optional<uint32_t> bucket={}) const {
        uint64_t expected=size_;
        if (bucket) {
            expected=0;
            if (node_) {
                for (const auto &task : node_->tasks) {
                    const auto range = output_range(task);
                    expected += range.begin <= *bucket && *bucket < range.end;
                }
            } else for (const auto &entry:ranges_)
                expected+=entry.second.begin<=*bucket && *bucket<entry.second.end;
        }
        if (selected.size()!=expected) return false;
        return std::all_of(selected.begin(),selected.end(),[&](const auto &block) {
            return count(block) && (!bucket || std::get<2>(block)==*bucket);
        });
    }
    friend bool operator==(const std::set<Block> &selected,const BlockDomain &domain) {return domain.matches(selected);}
    friend bool operator!=(const std::set<Block> &selected,const BlockDomain &domain) {return !domain.matches(selected);}
    using Ref=std::tuple<uint32_t,uint32_t,uint32_t,uint32_t>;
    bool contains(uint32_t stage,const Ref &ref) const {
        return std::get<0>(ref)==stage && count({std::get<1>(ref),std::get<2>(ref),std::get<3>(ref)});
    }
    bool matches_refs(uint32_t stage,const std::set<Ref> &selected,std::optional<uint32_t> bucket={}) const {
        if (!std::all_of(selected.begin(),selected.end(),[&](const auto &ref){return contains(stage,ref);})) return false;
        std::set<Block> coordinates;
        for (const auto &ref:selected) coordinates.emplace(std::get<1>(ref),std::get<2>(ref),std::get<3>(ref));
        return matches(coordinates,bucket);
    }
private:
    struct Range {uint32_t port;uint64_t begin,end;};

    Range output_range(const validation_detail::TaskView &task) const {
        const auto output = std::find_if(task.output_ports.begin(), task.output_ports.end(),
            [&](const auto &value) { return value.port == port_; });
        require(output != task.output_ports.end(), "missing producer port layout");
        const bool partitioned = partitioned_output(output->layout);
        const uint64_t begin = partitioned ? 0 : output->partition;
        return {port_, begin, partitioned ? output->buckets : begin + 1};
    }

    std::map<uint32_t,Range> ranges_;
    const validation_detail::NodeView *node_ = nullptr;
    uint32_t port_ = 0;
    uint64_t size_=0;
};


// Each left block group has a disjoint ownership domain. Its paired right
// groups cover the complete matching bucket exactly once, proving the full
// Cartesian block-pair domain without enumerating individual row pairs.
using BlockInterval = std::pair<uint64_t,uint64_t>;
// A sweep over logical block intervals proves the product domain. It stores
// Task read specs only, never one record per left-block/right-block pair.
template<class Plan,class Stage> void validate_shared_partition_pairs(const Plan &plan,const Stage &stage, const PlanShuffleDomains &shared, bool selected_cartesian) {
    const auto &fragment=*stage.native_fragment;
    const bool cartesian=fragment.format_version==53;
    require(fragment.partition_pairs && stage.native_variants.empty() && !stage.tasks.empty(),"unqualified shared partition pairs");
    require(cartesian ? bool(fragment.partitioning.broadcast) : fragment.partitioning.keys.size()==2,"shared partition pair roles");
    const uint32_t ports[2]={cartesian?fragment.partitioning.broadcast->probe_port:fragment.partitioning.keys[0].port,
        cartesian?fragment.partitioning.broadcast->build_port:fragment.partitioning.keys[1].port};
    struct Domain {uint32_t stage,port,buckets;std::vector<uint32_t> maps;};
    std::vector<Domain> domains;
    std::optional<DataType> key_type;
    for (size_t side=0;side<2;++side) {
        const auto &task=stage.tasks.front();
        const auto port=std::find_if(task.input_ports.begin(),task.input_ports.end(),[&](const auto &p){return p.port==ports[side];});
        require(port!=task.input_ports.end() && !port->inputs.empty(),"missing shared pair input");
        const auto &input=task.inputs.at(port->inputs.front());require(bool(input.producer),"shared pair input lacks producer");
        const auto &ref=*input.producer;
        const auto parent=std::find_if(plan.stages.begin(),plan.stages.end(),[&](const auto &p){return p.id==ref.stage_id;});
        require(parent!=plan.stages.end(),"missing shared pair producer");
        const auto edge=std::find_if(parent->exchanges.begin(),parent->exchanges.end(),[&](const auto &e){return e.id==port->exchange && e.port==ref.port;});
        uint32_t buckets=1;
        if (edge!=parent->exchanges.end()) buckets=partitioned_exchange(edge->kind)?edge->buckets:1;
        if (!cartesian) {
            const auto key=fragment.partitioning.keys[side];
            require(edge!=parent->exchanges.end() && edge->kind==ExchangeKind::Hash && edge->key_fields.size()==1 &&
                edge->single_key()==key.field && (domains.empty() || domains.front().buckets==buckets),"shared pair Hash domain mismatch");
            const auto source=std::find_if(fragment.sources.begin(),fragment.sources.end(),[&](const auto &p){return p.port==key.port;});
            require(source!=fragment.sources.end(),"missing shared pair Schema");
            const auto field=std::find_if(source->schema.begin(),source->schema.end(),[&](const auto &f){return f.id==key.field;});
            require(field!=source->schema.end() && (!key_type || *key_type==field->type),"shared pair key type mismatch");key_type=field->type;
        }
        Domain domain{parent->id,ref.port,buckets,{}};
        for(const auto &map:parent->tasks)domain.maps.push_back(map.id);
        std::sort(domain.maps.begin(),domain.maps.end());domains.push_back(std::move(domain));
    }
    struct Pair {std::vector<BlockInterval> left,right;size_t group=0;};
    std::map<uint32_t,std::vector<Pair>> groups;
    for (const auto &task:stage.tasks) {
        require(task.input_ports.size()==2,"shared pair input arity");Pair pair;std::optional<uint32_t> bucket;
        for(size_t side=0;side<2;++side) {
            const auto &domain=domains[side];auto &intervals=side?pair.right:pair.left;
            const auto port=std::find_if(task.input_ports.begin(),task.input_ports.end(),[&](const auto &p){return p.port==ports[side];});
            require(port!=task.input_ports.end() && port->kind==PartitionReadKind::PartitionPairs && !port->inputs.empty(),"shared pair read kind");
            for(auto index:port->inputs) {
                const auto &input=task.inputs.at(index);require(bool(input.producer),"shared pair lacks producer");const auto &ref=*input.producer;
                require(ref.stage_id==domain.stage && ref.port==domain.port && ref.partition<domain.buckets,"shared pair mixes domains");
                if(!cartesian) {require(!bucket || *bucket==ref.partition,"shared pair crosses Hash buckets");bucket=ref.partition;}
                const uint64_t maps=domain.maps.size();
                if(input.shuffle) {
                    const auto &layout=shared.check(input);require(layout.exchange==port->exchange,"shared pair Exchange mismatch");
                    const auto &read=*input.shuffle;
                    require(cartesian || read.bucket_end==ref.partition+1,"shared skew read crosses buckets");
                    if (!read.map_begin && read.map_end==maps) intervals.emplace_back(uint64_t(ref.partition)*maps,uint64_t(read.bucket_end)*maps);
                    else for(uint32_t b=ref.partition;b<read.bucket_end;++b)intervals.emplace_back(uint64_t(b)*maps+read.map_begin,uint64_t(b)*maps+read.map_end);
                } else {
                    const auto map=std::lower_bound(domain.maps.begin(),domain.maps.end(),ref.task_id);
                    require(map!=domain.maps.end() && *map==ref.task_id,"foreign shared pair map");
                    const uint64_t value=uint64_t(ref.partition)*maps+(map-domain.maps.begin());intervals.emplace_back(value,value+1);
                }
            }
            std::sort(intervals.begin(),intervals.end());std::vector<BlockInterval> normalized;
            for(auto interval:intervals) {
                if(!cartesian) {interval.first-=uint64_t(*bucket)*domain.maps.size();interval.second-=uint64_t(*bucket)*domain.maps.size();}
                require(normalized.empty() || normalized.back().second<=interval.first,"duplicate shared pair block");
                if(!normalized.empty() && normalized.back().second==interval.first)normalized.back().second=interval.second;else normalized.push_back(interval);
            }
            intervals=std::move(normalized);
            const bool must_be_complete = side==1 ? fragment.format_version==left_outer_skew_join_format :
                fragment.format_version==right_outer_skew_join_format;
            if (must_be_complete)
                require(intervals.size()==1 && intervals.front()==BlockInterval{0,domain.maps.size()},
                    "outer Skew Join must read the complete non-preserved side for each pair");
        }
        groups[cartesian?0:*bucket].push_back(std::move(pair));
    }
    require(selected_cartesian || groups.size()==(cartesian?1:domains[0].buckets),"missing shared pair bucket domain");
    for(auto &group:groups) {
        auto &pairs=group.second;std::map<std::vector<BlockInterval>,size_t> left_groups;
        struct Event {uint64_t point;bool add;size_t pair;};std::vector<Event> events;
        for(size_t i=0;i<pairs.size();++i) {
            auto &pair=pairs[i];pair.group=left_groups.emplace(pair.left,left_groups.size()).first->second;
            for(const auto &interval:pair.left){events.push_back({interval.first,true,i});events.push_back({interval.second,false,i});}
        }
        std::sort(events.begin(),events.end(),[](const auto &a,const auto &b){return std::tie(a.point,a.add,a.pair)<std::tie(b.point,b.add,b.pair);});
        const uint64_t rows=uint64_t(domains[0].maps.size())*(cartesian?domains[0].buckets:1);
        const uint64_t columns=uint64_t(domains[1].maps.size())*(cartesian?domains[1].buckets:1);
        std::map<uint64_t,uint64_t> active;std::map<size_t,size_t> owners;uint64_t previous=0,covered=0;
        for(const auto &event:events) {
            require(event.point<=rows,"shared pair left interval outside domain");
            if(event.point!=previous) {
                // A Range re-sample selects whole Cartesian partitions. Gaps
                // are intentional; foreign blocks and overlapping pairs are
                // still rejected by the same interval checks below.
                require(selected_cartesian ? covered<=columns && owners.size()<=1 :
                    covered==columns && owners.size()==1,"incomplete/overlapping shared pair domain");
                previous=event.point;
            }
            const auto &pair=pairs[event.pair];
            for(const auto &interval:pair.right) {
                require(interval.first<interval.second && interval.second<=columns,"shared pair right interval outside domain");
                if(event.add) {
                    const auto next=active.lower_bound(interval.first);
                    require((next==active.end() || next->first>=interval.second) &&
                        (next==active.begin() || std::prev(next)->second<=interval.first),"duplicate shared partition pair");
                    require(active.emplace(interval.first,interval.second).second,"duplicate shared pair boundary");covered+=interval.second-interval.first;
                } else {const auto found=active.find(interval.first);require(found!=active.end() && found->second==interval.second,"shared pair removal mismatch");active.erase(found);covered-=interval.second-interval.first;}
            }
            if(event.add)++owners[pair.group];else if(!--owners.at(pair.group))owners.erase(pair.group);
        }
        require((selected_cartesian ? previous<=rows : previous==rows) && !covered && active.empty() && owners.empty(),"incomplete shared pair coverage");
    }
}
template<class Plan,class Stage> void validate_partition_pairs(const Plan &plan, const Stage &stage, const PlanShuffleDomains &shared, bool selected_domain) {
    const auto format=stage.native_fragment->format_version;
    const bool selected_cartesian=selected_domain && format==53;
    if (is_terminal_skew_join_format(format))
        require(stage.id==plan.result_stage && !stage.table_output && stage.exchanges.empty() &&
            !selected_domain,"terminal Skew Join requires an isolated Result stage");
    if (std::any_of(stage.tasks.begin(),stage.tasks.end(),[](const auto &task) {
        return std::any_of(task.inputs.begin(),task.inputs.end(),[](const auto &input) {return bool(input.shuffle);});
    })) {validate_shared_partition_pairs(plan,stage,shared,selected_cartesian);return;}
    const auto &fragment=*stage.native_fragment;
    require(!is_terminal_skew_join_format(format),"terminal Skew Join requires shared partition pairs");
    if(fragment.format_version==53) {
        require(fragment.partition_pairs && stage.native_variants.empty() && !stage.tasks.empty(),"unqualified Cartesian pairs");
        using Ref=std::tuple<uint32_t,uint32_t,uint32_t,uint32_t>;
        BlockDomain complete[2];
        uint32_t producer_stages[2]={};
        std::set<Ref> seen_left;
        std::map<Ref,std::set<Ref>> owners;
        std::map<std::set<Ref>,std::set<Ref>> pairs;
        const auto roles=*fragment.partitioning.broadcast;
        const uint32_t ports[2]={roles.probe_port,roles.build_port};
        for(size_t side=0;side<2;++side) {
            const auto &first=stage.tasks.front();
            const auto port=std::find_if(first.input_ports.begin(),first.input_ports.end(),[&](const auto &p){return p.port==ports[side];});
            require(port!=first.input_ports.end() && !port->inputs.empty(),"missing Cartesian input");
            const auto &input=first.inputs.at(port->inputs.front());
            require(bool(input.producer),"Cartesian input needs producer");
            const auto ref=*input.producer;
            const auto parent=std::find_if(plan.stages.begin(),plan.stages.end(),[&](const auto &p){return p.id==ref.stage_id;});
            require(parent!=plan.stages.end(),"missing Cartesian producer");
            complete[side]=BlockDomain(*parent,ref.port);producer_stages[side]=ref.stage_id;
        }
        for(const auto &task:stage.tasks) {
            require(task.input_ports.size()==2,"Cartesian input arity");
            std::set<Ref> selected[2];
            for(size_t side=0;side<2;++side) {
                const auto port=std::find_if(task.input_ports.begin(),task.input_ports.end(),[&](const auto &p){return p.port==ports[side];});
                require(port!=task.input_ports.end() && port->kind==PartitionReadKind::PartitionPairs && !port->inputs.empty(),"Cartesian pair read kind");
                for(auto index:port->inputs) {
                    const auto &input=task.inputs.at(index);require(bool(input.producer),"Cartesian input needs selected output");
                    const auto ref = *input.producer;
                    const Ref value{ref.stage_id,ref.task_id,ref.port,ref.partition};
                    require(complete[side].contains(producer_stages[side],value) && selected[side].insert(value).second,"foreign/duplicate Cartesian block");
                }
            }
            for(const auto &ref:selected[0]) {
                const auto owner=owners.emplace(ref,selected[0]);
                require(owner.second || owner.first->second==selected[0],"overlapping Cartesian left domains");seen_left.insert(ref);
            }
            auto &right=pairs[selected[0]];
            for(const auto &ref:selected[1])require(right.insert(ref).second,"duplicate Cartesian pair");
        }
        require(selected_cartesian || complete[0].matches_refs(producer_stages[0],seen_left),"incomplete Cartesian left coverage");
        if(!selected_cartesian)for(const auto &pair:pairs)
            require(complete[1].matches_refs(producer_stages[1],pair.second),"incomplete Cartesian right coverage");
        return;
    }
    require(fragment.partition_pairs && fragment.partitioning.keys.size()==2 && stage.native_variants.empty(),"unqualified partition pairs");
    using Ref=std::tuple<uint32_t,uint32_t,uint32_t,uint32_t>;
    std::map<std::set<Ref>,std::set<Ref>> pairs;
    std::map<Ref,std::set<Ref>> owners;
    BlockDomain complete[2];
    uint32_t producer_stages[2]={};
    std::set<Ref> seen_left;
    std::optional<uint32_t> buckets;
    std::optional<DataType> key_type;
    for(size_t side=0;side<2;++side) {
        const auto key=fragment.partitioning.keys.at(side);
        const auto &first=stage.tasks.front();
        const auto port=std::find_if(first.input_ports.begin(),first.input_ports.end(),[&](const auto &p){return p.port==key.port;});
        require(port!=first.input_ports.end() && !port->inputs.empty(),"missing partition pair port");
        const auto ref=*first.inputs.at(port->inputs.front()).producer;
        const auto parent=std::find_if(plan.stages.begin(),plan.stages.end(),[&](const auto &p){return p.id==ref.stage_id;});
        require(parent!=plan.stages.end(),"missing partition pair producer");
        const auto ex=std::find_if(parent->exchanges.begin(),parent->exchanges.end(),[&](const auto &e){return e.id==port->exchange && e.port==ref.port;});
        require(ex!=parent->exchanges.end() && ex->kind==ExchangeKind::Hash && ex->key_fields.size()==1 && ex->single_key()==key.field &&
            (!buckets || *buckets==ex->buckets),"partition pair Hash domain mismatch");buckets=ex->buckets;
        const auto source=std::find_if(fragment.sources.begin(),fragment.sources.end(),[&](const auto &p){return p.port==key.port;});
        require(source!=fragment.sources.end(),"missing partition pair Schema");
        const auto field=std::find_if(source->schema.begin(),source->schema.end(),[&](const auto &f){return f.id==key.field;});
        require(field!=source->schema.end() && (!key_type || *key_type==field->type),"partition pair key type mismatch");key_type=field->type;
        complete[side]=BlockDomain(*parent,ref.port);producer_stages[side]=ref.stage_id;
    }
    for(const auto &task:stage.tasks) {
        require(task.input_ports.size()==2,"partition pair arity");
        std::set<Ref> selected[2];std::optional<uint32_t> bucket;
        for(size_t side=0;side<2;++side) {
            const auto port=std::find_if(task.input_ports.begin(),task.input_ports.end(),[&](const auto &p){return p.port==fragment.partitioning.keys[side].port;});
            require(port!=task.input_ports.end() && port->kind==PartitionReadKind::PartitionPairs && !port->inputs.empty(),"partition pair read kind");
            for(auto i:port->inputs) {
                require(task.inputs.at(i).producer.has_value(),"partition pair needs selected output");
                const auto r = *task.inputs.at(i).producer;
                require(!bucket || *bucket==r.partition,"partition pair crosses Hash buckets");bucket=r.partition;
                selected[side].emplace(r.stage_id,r.task_id,r.port,r.partition);
            }
        }
        for(const auto &r:selected[0]) {
            auto owner=owners.emplace(r,selected[0]);
            require(owner.second || owner.first->second==selected[0],"overlapping partition pair left domains");seen_left.insert(r);
        }
        auto &right=pairs[selected[0]];
        for(const auto &r:selected[1])require(right.insert(r).second,"duplicate partition pair");
    }
    require(complete[0].matches_refs(producer_stages[0],seen_left),"incomplete partition pair left domain");
    for(const auto &pair:pairs)require(complete[1].matches_refs(producer_stages[1],pair.second,std::get<3>(*pair.first.begin())),"incomplete partition pair right domain");
}

}
const Schema &table_output_schema(const PlanStage &stage) {
    require(is_table_output(stage), "not a table output stage");
    return stage.table_output->schema;
}
static void check_output_action(const ExecutionPlan &plan, bool table_files) {
    const auto sink = std::find_if(plan.stages.begin(),plan.stages.end(),[&](const auto &s){ return s.id == plan.result_stage; });
    require(sink != plan.stages.end() && is_table_output(*sink) == table_files, "output action does not match plan");
    for (const auto &stage : plan.stages)
        require(!is_table_output(stage) || (table_files && stage.id == plan.result_stage), "nonterminal table output");
}
void validate_output_action(const ExecutionPlan &plan, bool table_files) {
    validate_plan(plan);
    check_output_action(plan,table_files);
}
void validate_output_action(const ExecutionPlanSnapshot &plan, bool table_files) {
    check_output_action(plan.plan(),table_files);
}
Schema stage_output_schema(const PlanStage &stage, uint32_t port) {
    if (stage.native_fragment) {
        if(!port)return stage.native_fragment->output_schema;
        const auto checked=checked_stage_computation(stage,0);
        require(bool(checked->region()),"unknown native output port");
        const auto &region=*checked->region();
        const auto found=std::find_if(region.outputs.begin(),region.outputs.end(),[&](const auto &value){return value.port==port;});
        require(found!=region.outputs.end(),"unknown native region output port");
        return region.nodes.at(found->node-1).fragment.output_schema;
    }
    throw std::invalid_argument("native Stage fragment required");
}

namespace {
TaskSpec task_binding_header(const PlanTask &task, const TaskIdentity &identity, const std::filesystem::path &directory) {
    TaskSpec spec; spec.identity = identity; spec.output_directory = directory;
    spec.output_ports = task.output_ports;
    for (const auto &port : task.input_ports) spec.input_ports.push_back({port.port, port.inputs});
    return spec;
}
void bind_task_inputs(TaskSpec &spec, const PlanTask &task, const std::filesystem::path &directory) {
    for (size_t i = 0; i < task.inputs.size(); ++i) {
        const auto &input = task.inputs[i];
        if (input.empty || !input.uri.empty()) spec.inputs.push_back({{}, 0, input.uri, input.empty});
        else spec.inputs.push_back({directory / ("input-" + std::to_string(i)), 0});
        spec.inputs.back().range = input.range;
        spec.inputs.back().parquet_read_schema=input.parquet_read_schema;
    }
}
TaskSpec task_binding(const PlanTask &task, const TaskIdentity &identity, const std::filesystem::path &directory) {
    auto spec = task_binding_header(task, identity, directory);
    bind_task_inputs(spec, task, directory);
    return spec;
}
}
TaskSpec plan_task_spec(const ExecutionPlan &, const PlanStage &stage, const PlanTask &task,
    const TaskIdentity &identity, const std::filesystem::path &directory) {
    require(stage.native_fragment.has_value(), "native Stage fragment required");
    auto spec = task_binding(task, identity, directory);
    spec.native_fragment = plan_native_fragment(stage, task);
    if(spec.native_fragment->collection_partitions)spec.collection_partition=task.partition_id;
    if(spec.native_fragment->range_input)spec.range_partition=task.partition_id;
    if(is_native_range_sample(*spec.native_fragment))spec.input_partition=task.partition_id;
    if(is_native_range_map(*spec.native_fragment))spec.input_partition=task.partition_id;
    spec.table_output = stage.table_output;
    return spec;
}
std::shared_ptr<const TaskComputationBase> checked_stage_computation(const PlanStage &stage, uint32_t variant) {
    const auto &fragment=variant?stage.native_variants.at(variant-1):stage.native_fragment.value();
    if(variant<stage.checked_computations.size()) {
        const auto &checked=stage.checked_computations[variant];
        if(checked && same_native_task_fragment(checked->fragment(),fragment))return checked;
    }
    return make_task_computation_base(fragment);
}
StageTaskBase::StageTaskBase(const PlanStage &stage, uint32_t native_variant)
    : stage_id_(stage.id), native_variant_(native_variant), table_output_(stage.table_output) {
    require(stage.native_fragment.has_value(), "native Stage fragment required");
    computation_ = checked_stage_computation(stage,native_variant);
}
TaskSpec StageTaskBase::bind(const PlanTask &task, const TaskIdentity &identity, const std::filesystem::path &directory) const {
    auto spec = bind_without_inputs(task, identity, directory);
    bind_task_inputs(spec, task, directory);
    return spec;
}
TaskSpec StageTaskBase::bind_without_inputs(const PlanTask &task, const TaskIdentity &identity,
    const std::filesystem::path &directory) const {
    require(task.native_variant == native_variant_ && identity.stage_id == stage_id_, "Task differs from Stage base");
    auto spec = task_binding_header(task, identity, directory);
    spec.computation_base = computation_;
    if(computation_->fragment().collection_partitions)spec.collection_partition=task.partition_id;
    if(computation_->fragment().range_input)spec.range_partition=task.partition_id;
    if(is_native_range_sample(computation_->fragment()))spec.input_partition=task.partition_id;
    if(is_native_range_map(computation_->fragment()))spec.input_partition=task.partition_id;
    spec.table_output = table_output_;
    return spec;
}
// Expand only for contract checking. These computation records never become
// schedulable Stages or selected outputs. Runtime identity remains the outer
// Stage/Task/Attempt; an internal failure retries that entire Task.
class InspectionValidation {
public:
    struct Stage {
        PlanStage original;
        PhysicalShuffleReadAnalysis shuffle_analysis;
        std::vector<PlanStage> expanded;
        std::map<uint32_t,uint32_t> output_nodes;
        std::map<uint32_t, std::shared_ptr<const NativeTaskRegion>> regions;
        std::map<uint32_t, std::shared_ptr<const StageTaskBase>> task_bases;
    };
    ExecutionPlan header;
    std::map<uint32_t,std::shared_ptr<const Stage>> stages;
};
// A V4 source recipe can appear as several native nodes in one Task. Its
// original partition domain must still be consumed exactly once across the
// enclosing Stage; validating each one-partition view alone would lose this
// completeness proof.
static void validate_region_partition_domains(const PlanStage &stage,
        const std::map<uint32_t,std::shared_ptr<const StageTaskBase>> &bases, bool selected_domain = false) {
    struct Domain {
        const NativeTaskFragment *fragment=nullptr;
        uint32_t partitions=0;
        std::set<uint32_t> seen;
    };
    std::map<uint32_t,Domain> domains;
    for (const auto &task:stage.tasks) {
        const auto &region=bases.at(task.native_variant)->region();
        require(bool(region),"region partition domain has no frozen program");
        for (const auto &node:region->nodes) {
            if (!node.partition_id) {
                require(!node.computation_identity,"region domain identity has no partition recipe");
                continue;
            }
            const auto partitions = is_native_sample(node.fragment)
                ? decode_native_sample(node.fragment).sample.partitions
                : (node.fragment.range_input ? node.fragment.range_input->partitions
                                             : node.fragment.collection_partitions);
            require(node.computation_identity && partitions && *node.partition_id<partitions,
                "region source recipe has an invalid partition domain");
            auto &domain=domains[node.computation_identity];
            if (!domain.fragment) {domain.fragment=&node.fragment;domain.partitions=partitions;}
            else require(domain.partitions==partitions && same_native_task_fragment(*domain.fragment,node.fragment),
                "region source domain changes its frozen computation");
            require(domain.seen.insert(*node.partition_id).second,
                "region source domain repeats a partition");
        }
    }
    for (const auto &entry:domains)
        require(selected_domain || entry.second.seen.size()==entry.second.partitions,
            "region source domain omits an original partition");
}
struct ExpandedRegionPlan {
    ExecutionPlan plan;
    std::map<uint32_t, std::pair<size_t, size_t>> ranges;
    std::vector<std::pair<uint32_t, std::shared_ptr<InspectionValidation::Stage>>> pending;
};
static ExpandedRegionPlan expand_regions(const ExecutionPlan &plan,
    const InspectionValidation *base, InspectionValidation *result) {
    ExpandedRegionPlan expansion;
    auto &expanded = expansion.plan;
    expanded = copy_plan_header(plan);
    uint32_t next = 1;
    const bool has_regions = std::any_of(plan.stages.begin(),plan.stages.end(),[](const auto &stage) {
        return stage.native_fragment && is_native_region(*stage.native_fragment);
    });
    if (has_regions) for (const auto &stage : plan.stages) {
        require(stage.id < UINT32_MAX, "Stage identity exhausted");
        next = std::max(next, stage.id + 1);
    }
    if (base && has_regions) for (const auto &entry : base->stages) for (const auto &part : entry.second->expanded) {
        require(part.id < UINT32_MAX, "cached Stage identity exhausted");
        next = std::max(next, part.id + 1);
    }
    std::map<std::pair<uint32_t,uint32_t>,uint32_t> output_aliases;
    const auto retain = [&](uint32_t id, size_t begin,
                            const std::shared_ptr<InspectionValidation::Stage> &proof) {
        expansion.ranges.emplace(id, std::make_pair(begin, expanded.stages.size()));
        if (result) {
            require(result->stages.emplace(id, proof).second, "duplicate Stage");
            expansion.pending.emplace_back(id, proof);
        }
    };
    for (const auto &stage : plan.stages) {
        require(stage.native_fragment.has_value(), "missing Stage computation");
        const InspectionValidation::Stage *previous = nullptr;
        if (base) {
            const auto found = base->stages.find(stage.id);
            if (found != base->stages.end()) previous = found->second.get();
        }
        const auto begin = expanded.stages.size();
        if (previous && plan_comparison_detail::Comparison::same(stage,previous->original)) {
            const auto proof = base->stages.at(stage.id);
            for (const auto &out : proof->output_nodes) output_aliases[{stage.id,out.first}]=out.second;
            expanded.stages.insert(expanded.stages.end(),proof->expanded.begin(),proof->expanded.end());
            expansion.ranges.emplace(stage.id, std::make_pair(begin, expanded.stages.size()));
            if (result) result->stages.emplace(stage.id,proof);
            continue;
        }
        auto proof = std::make_shared<InspectionValidation::Stage>();
        proof->original = stage;
        for (uint32_t variant = 0; variant <= stage.native_variants.size(); ++variant) {
            const auto &fragment = variant ? stage.native_variants.at(variant-1) : *stage.native_fragment;
            const bool same_action = previous && bool(stage.table_output)==bool(previous->original.table_output) &&
                (!stage.table_output || (stage.table_output->port==previous->original.table_output->port &&
                    stage.table_output->schema==previous->original.table_output->schema &&
                    stage.table_output->storage_schema==previous->original.table_output->storage_schema &&
                    stage.table_output->preserve_input_file==previous->original.table_output->preserve_input_file &&
                    stage.table_output->destination==previous->original.table_output->destination &&
                    stage.table_output->identity_partition_source==previous->original.table_output->identity_partition_source &&
                    stage.table_output->partition_spec==previous->original.table_output->partition_spec &&
                    stage.table_output->upload_registry==previous->original.table_output->upload_registry &&
                    stage.table_output->count_matched_rows==previous->original.table_output->count_matched_rows));
            if (same_action && variant <= previous->original.native_variants.size() &&
                same_native_task_fragment(fragment,variant ? previous->original.native_variants.at(variant-1) :
                    *previous->original.native_fragment))
                proof->task_bases.emplace(variant,previous->task_bases.at(variant));
            else proof->task_bases.emplace(variant,std::make_shared<const StageTaskBase>(stage,variant));
        }
        proof->original.checked_computations.clear();
        for(const auto &entry:proof->task_bases)proof->original.checked_computations.push_back(entry.second->computation());
        proof->shuffle_analysis = analyze_physical_shuffle_reads(plan,proof->original);
        if (!is_native_region(*stage.native_fragment)) {
            expanded.stages.push_back(proof->original);
            retain(stage.id, begin, proof);
            continue;
        }
        require(stage.native_variants.size() <= 128, "invalid region variants");
        for (const auto &variant : stage.native_variants)
            require(is_native_region(variant) && variant.output_schema == stage.native_fragment->output_schema,
                "region variant changes output or computation format");
        validate_region_partition_domains(stage,proof->task_bases);
        std::map<uint32_t, PlanStage> computations;
        std::map<uint32_t, uint32_t> identities;
        const auto &task_bases = proof->task_bases;
        auto &regions = proof->regions;
        for (const auto &task : stage.tasks) {
            require(task.native_variant <= stage.native_variants.size(), "unknown region Task variant");
            const auto &fragment = plan_native_fragment(stage, task);
            require(is_native_region(fragment), "region Stage mixes ordinary variants");
            validate_task_spec(task_bases.at(task.native_variant)->bind(
                task,{"region-proof",stage.id,task.id,0},"/validate"));
            auto cached = regions.find(task.native_variant);
            if (cached == regions.end()) {
                std::shared_ptr<const NativeTaskRegion> decoded;
                if (previous && task.native_variant <= previous->original.native_variants.size()) {
                    const auto found = previous->regions.find(task.native_variant);
                    if (found != previous->regions.end() && same_native_task_fragment(fragment,
                            plan_native_fragment(previous->original,task))) decoded = found->second;
                }
                if (!decoded) decoded = task_bases.at(task.native_variant)->region();
                cached = regions.emplace(task.native_variant,std::move(decoded)).first;
            }
            const auto &region = *cached->second;
            for (size_t n = 0; n < region.nodes.size(); ++n) {
                const auto &node = region.nodes[n];
                const auto root_node=region.outputs.front().node;
                const bool root = n+1==root_node;
                std::optional<uint32_t> output_port;
                for (const auto &out : region.outputs) if(out.node==n+1) output_port=out.port;
                auto identity = identities.find(node.identity);
                if (identity == identities.end()) {
                    require(next < UINT32_MAX, "region proof identity exhausted");
                    uint32_t selected = root ? stage.id : next++;
                    if (!root && output_port && previous && previous->output_nodes.count(*output_port))
                        selected=previous->output_nodes.at(*output_port);
                    identity = identities.emplace(node.identity,selected).first;
                }
                auto &computation = computations[node.identity];
                computation.id = identity->second;
                uint32_t variant = 0;
                if (!computation.native_fragment) computation.native_fragment = node.fragment;
                else if (!same_native_task_fragment(*computation.native_fragment,node.fragment)) {
                    auto found = std::find_if(computation.native_variants.begin(), computation.native_variants.end(),
                        [&](const auto &value) { return same_native_task_fragment(value,node.fragment); });
                    if (found == computation.native_variants.end()) {
                        computation.native_variants.push_back(node.fragment); variant = computation.native_variants.size();
                    } else variant = 1 + (found - computation.native_variants.begin());
                }
                if(computation.checked_computations.size()<=variant)computation.checked_computations.resize(variant+1);
                computation.checked_computations[variant]=task_bases.at(task.native_variant)->computation()->children().at(n);
                PlanTask part; part.id = task.id; part.partition_id = node.partition_id?node.partition_id:task.partition_id; part.native_variant = variant;
                for (const auto &binding : node.inputs) {
                    PlanInputPort input; input.port = binding.port; input.read_group = binding.read_group;
                    if (binding.node || !binding.nodes.empty()) {
                        input.kind = PartitionReadKind::Narrow;
                        const auto append_parent=[&](uint32_t parent) {
                            const auto producer = identities.at(region.nodes.at(parent - 1).identity);
                            input.inputs.push_back(part.inputs.size());
                            PlanInput value; value.producer = ProducerPartition{producer,task.id,0,0}; part.inputs.push_back(value);
                        };
                        if (binding.node) append_parent(binding.node);
                        else for (const auto parent:binding.nodes) append_parent(parent);
                    } else {
                        const auto external = std::find_if(task.input_ports.begin(), task.input_ports.end(),
                            [&](const auto &port) { return port.port == binding.external; });
                        require(external != task.input_ports.end(), "region Task external port missing");
                        require(external->read_group == binding.read_group,
                            "region external read group differs from frozen computation");
                        input.kind = external->kind; input.exchange = external->exchange;
                        for (auto index : external->inputs) {
                            input.inputs.push_back(part.inputs.size()); part.inputs.push_back(task.inputs.at(index));
                        }
                    }
                    part.input_ports.push_back(std::move(input));
                }
                part.output_ports = {{0,OutputLayout::Single,1,0,0}};
                if (output_port) {
                    const auto out=std::find_if(task.output_ports.begin(),task.output_ports.end(),
                        [&](const auto &value){return value.port==*output_port;});
                    require(out!=task.output_ports.end(),"region output contract missing");
                    part.output_ports={*out}; part.output_ports.front().port=0;
                    const auto alias=output_aliases.emplace(std::make_pair(stage.id,*output_port),computation.id);
                    require(alias.second || alias.first->second==computation.id,"region variants change output computation identity");
                    proof->output_nodes.emplace(*output_port,computation.id);
                    computation.exchanges.clear();
                    for (auto exchange : stage.exchanges) if(exchange.port==*output_port) {
                        exchange.port=0; computation.exchanges.push_back(std::move(exchange));
                    }
                    if (root) computation.table_output=stage.table_output;
                }
                computation.tasks.push_back(std::move(part));
            }
        }
        for (auto &entry : computations) expanded.stages.push_back(std::move(entry.second));
        retain(stage.id, begin, proof);
    }
    const auto rebind_outputs = [&](std::vector<PlanStage> &stages) {
        for (auto &stage : stages) for (auto &task : stage.tasks) for (auto &input : task.inputs) {
            if (!input.producer) continue;
            auto &ref=*input.producer;
            const auto found=output_aliases.find({ref.stage_id,ref.port});
            if (found!=output_aliases.end()) { ref.stage_id=found->second; ref.port=0; }
        }
    };
    rebind_outputs(expanded.stages);
    return expansion;
}
ExecutionPlan expand_native_execution_regions_for_validation(const ExecutionPlan &plan) {
    return expand_regions(plan,nullptr,nullptr).plan;
}
#include "validation_build.inc"
using validation_detail::NodeView;
using validation_detail::TaskView;
using validation_detail::InputPortView;
using validation_detail::ExchangeView;
enum class GraphEntry : size_t {
    Nodes, Tasks, Exchanges, ExchangeKeys, Inputs, InputPorts, OutputPorts,
    InputIndexes, OutputKeys, Count
};

static constexpr std::array<const char *, static_cast<size_t>(GraphEntry::Count)> graph_entry_names{
    "nodes", "tasks", "exchanges", "exchange_keys", "input_references", "input_ports",
    "output_ports", "input_indexes", "output_keys"
};

template<class Stage, class Account>
static void account_node_metadata(const Stage &stage, Account account) {
    account(GraphEntry::Nodes, 1);
    account(GraphEntry::Tasks, stage.tasks.size());
    account(GraphEntry::Exchanges, stage.exchanges.size());
    for (const auto &exchange : stage.exchanges)
        account(GraphEntry::ExchangeKeys, exchange.key_fields.size());
    for (const auto &task : stage.tasks) {
        account(GraphEntry::Inputs, task.inputs.size(), task.id);
        account(GraphEntry::InputPorts, task.input_ports.size(), task.id);
        account(GraphEntry::OutputPorts, task.output_ports.size(), task.id);
        for (const auto &port : task.input_ports)
            account(GraphEntry::InputIndexes, port.inputs.size(), task.id);
        for (const auto &output : task.output_ports)
            account(GraphEntry::OutputKeys, output.key_fields.size(), task.id);
    }
}

struct GraphEntryCounts {
    std::array<uint64_t, graph_entry_names.size()> by_category{};
    uint64_t total = 0;

    void add(GraphEntry category, uint64_t count) {
        by_category[static_cast<size_t>(category)] += count;
        total += count;
    }

    void describe(std::ostream &out) const {
        out << "entries=" << total;
        for (size_t i = 0; i < by_category.size(); ++i)
            out << ',' << graph_entry_names[i] << '=' << by_category[i];
    }
};

static std::string graph_metadata_breakdown(const validation_detail::GraphView &plan) {
    GraphEntryCounts totals;
    struct StageCounts {
        GraphEntryCounts counts;
        uint64_t prior_entries;
    };
    std::map<uint32_t, StageCounts> stages;
    for (const auto *node : plan.original_stages) {
        auto &stage = stages.try_emplace(node->id, StageCounts{{}, totals.total}).first->second;
        account_node_metadata(*node, [&](GraphEntry category, uint64_t count, std::optional<uint32_t> = {}) {
            stage.counts.add(category, count);
            totals.add(category, count);
        });
    }
    std::vector<std::pair<uint32_t, const StageCounts *>> ranked;
    for (const auto &stage : stages) ranked.emplace_back(stage.first, &stage.second);
    const auto shown = std::min<size_t>(5, ranked.size());
    std::partial_sort(ranked.begin(), ranked.begin() + shown, ranked.end(), [](const auto &a, const auto &b) {
        if (a.second->counts.total != b.second->counts.total) return a.second->counts.total > b.second->counts.total;
        return a.first < b.first;
    });
    std::ostringstream out;
    out << " graph_totals={";
    totals.describe(out);
    out << "} top_stages=[";
    for (size_t i = 0; i < shown; ++i) {
        if (i) out << ';';
        const auto &stage = *ranked[i].second;
        out << "{stage=" << ranked[i].first << ",prior_entries=" << stage.prior_entries
            << ",after_entries=" << stage.prior_entries + stage.counts.total << ',';
        stage.counts.describe(out);
        out << '}';
    }
    out << ']';
    return out.str();
}

static std::vector<uint32_t> validate_typed_impl(const validation_detail::GraphView &plan, const std::set<uint32_t> &reused, const std::set<uint32_t> &selected_domains = {}) {
    require(!plan.stages.empty() && plan.stages.size()<=10000,"invalid stage count");
    std::map<uint32_t, const NodeView *> stages;
    std::map<std::pair<uint32_t,uint32_t>,bool> local_union_domains;
    std::map<uint32_t, std::pair<uint32_t, ExchangeView>> exchanges;
    uint64_t metadata_entries = 0;
    for (const auto *stage : plan.original_stages) {
        account_node_metadata(*stage, [&](GraphEntry category, uint64_t entries, std::optional<uint32_t> task = {}) {
            if (entries <= max_rdd_partition_entries - metadata_entries) {
                metadata_entries += entries;
                return;
            }
            std::ostringstream error;
            error << "physical graph metadata limit: stage=" << stage->id;
            if (task) error << " task=" << *task;
            error << " limit_entries=" << max_rdd_partition_entries << " prior_entries=" << metadata_entries
                  << " added_entries=" << entries << " category=" << graph_entry_names[static_cast<size_t>(category)]
                  << " original_stage=" << stage->id;
            error << graph_metadata_breakdown(plan);
            throw PlanCapacityExceeded(error.str());
        });
    }
    // Keep a separate bound on logical Task checks. Region nodes borrow the
    // outer Stage's Task index and use the Task variant to resolve membership.
    uint64_t task_visits = 0;
    for (const auto &stage : plan.stages) {
        require(stages.emplace(stage.id, &stage).second && stage.tasks.size() <= max_execution_partitions, "duplicate stage/invalid tasks");
        const auto scan_size = stage.evidence.original.tasks.size();
        if (scan_size > max_validation_task_visits - task_visits)
            throw PlanCapacityExceeded("physical graph validation Task limit: stage=" + std::to_string(stage.id) +
                " original_stage=" + std::to_string(stage.evidence.original.id) +
                " limit=" + std::to_string(max_validation_task_visits) +
                " prior=" + std::to_string(task_visits) + " added=" + std::to_string(scan_size));
        task_visits += scan_size;
        for (const auto &exchange : stage.exchanges)
            require(exchanges.emplace(exchange.id, std::make_pair(stage.id, exchange)).second, "duplicate exchange ID");
    }
    // Region output aliases rebind both the producer node and its port.
    // Index Exchange domains in the same coordinates as the resolved reads.
    const PlanShuffleDomains shared_domains(plan, true);
    const auto shared_complete = [&](const TaskView &task,const InputPortView &port,uint32_t begin,uint32_t end) {
        SharedShuffleCoverage coverage;
        if (port.inputs.empty()) return false;
        for (auto index : port.inputs) {
            const auto &input = task.inputs.at(index);
            if (!input.shuffle) return false;
            coverage.add(shared_domains.check(input),input,task.id);
        }
        return coverage.complete(begin,end,false);
    };
    for (const auto &stage : plan.stages) {
        if (reused.count(stage.id)) continue;
        require(stage.native_fragment.has_value(), "missing or unsupported Stage computation");
        if (stage.tasks.empty()) {
            const auto &fragment = *stage.native_fragment;
            if (!(!stage.table_output && stage.native_variants.empty() && stage.shuffle_reads.empty() &&
                    (fragment.partitioning.scope == NativePartitionScope::RowLocal ||
                     fragment.partitioning.scope == NativePartitionScope::PartialAggregate ||
                     (fragment.format_version == 46 && fragment.partitioning.scope == NativePartitionScope::PartialGroups) ||
                     is_native_range_map(fragment)) &&
                    !fragment.partition_pairs && (!fragment.range || is_native_range_map(fragment)) &&
                    !fragment.topn && !fragment.rank && !fragment.offset)) {
                throw std::invalid_argument("typed execution plan: zero-task Stage must be a sealed partition-local read computation: format=" +
                    std::to_string(fragment.format_version) + " scope=" + std::to_string(unsigned(fragment.partitioning.scope)));
            }
        }
        if (stage.table_output) {
            require(stage.id == plan.result_stage && stage.exchanges.empty() && plan.result_port == stage.table_output->port,
                "table output must be a terminal result port");
            if(stage.native_fragment) {
                const auto &source=stage.native_fragment->output_schema;const auto &target=stage.table_output->schema;
                validate_schema(target);
                require(stage.table_output->port==0 && source.size()==target.size()+stage.table_output->count_matched_rows,"native table output width/port mismatch");
                for(size_t i=0;i<target.size();++i)
                    require(source[i].type==target[i].type && target[i].id<=INT32_MAX,"native table output target type/field ID mismatch");
                for(const auto &task:stage.tasks)
                    require(task.output_ports.size()==1 && task.output_ports[0].port==0 && task.output_ports[0].layout==OutputLayout::Single,"native table output requires one complete file per task");
            }
        }
        std::shared_ptr<const TaskComputationBase> checked_base;
        if (stage.native_fragment) {
            require(stage.native_fragment->format_version != 1, "native Stage requires a partition contract");
            checked_base = checked_stage_computation(stage, 0);
            if (stage.native_fragment->partitioning.scope == NativePartitionScope::Single)
                require(stage.tasks.size() == 1, "native global operator requires one complete Task");
        }
        for (const auto &exchange : stage.exchanges) {
            stage_output_schema(stage, exchange.port);
            require(partitioned_exchange(exchange.kind) || exchange.kind == ExchangeKind::Broadcast || exchange.kind == ExchangeKind::Gather, "unknown exchange kind");
            require(exchange.key_fields.size()<=10000 && (exchange.kind==ExchangeKind::Hash ? !exchange.key_fields.empty() : exchange.kind==ExchangeKind::Range ? exchange.key_fields.size()==1 : exchange.key_fields.empty()), "invalid composite exchange keys");
            require(exchange.buckets > 0 && exchange.buckets <= 10000, "invalid exchange layout");
            require(partitioned_exchange(exchange.kind) || (!exchange.single_key() && exchange.key_fields.empty() && exchange.buckets == 1), "non-hash exchange layout");
        }
        if(stage.native_fragment && stage.native_fragment->range_input) {
            const auto count=stage.native_fragment->range_input->partitions;
            const bool supported_exchanges = std::all_of(stage.exchanges.begin(), stage.exchanges.end(),
                [](const auto &exchange) {
                    return exchange.kind == ExchangeKind::Gather || exchange.kind == ExchangeKind::Hash;
                });
            if (!(stage.native_variants.empty() && supported_exchanges && !stage.table_output &&
                    (stage.tasks.size() == count || (stage.definition.partition_domain_slice && stage.tasks.size() == 1) ||
                        selected_domains.count(stage.id)))) {
                std::ostringstream detail;
                detail << "Range input Stage must cover its actual standalone RDD domain"
                    << " [stage=" << stage.evidence.original.id << ", node=" << stage.id
                    << ", format=" << stage.native_fragment->format_version << ", partitions=" << count
                    << ", tasks=" << stage.tasks.size() << ", variants=" << stage.native_variants.size()
                    << ", exchanges=" << stage.exchanges.size() << ", table_output=" << bool(stage.table_output)
                    << ", region=" << stage.definition.region << ", partition_slice=" << stage.definition.partition_domain_slice
                    << ", selected_domain=" << selected_domains.count(stage.id) << ']';
                require(false, detail.str().c_str());
            }
            std::set<uint32_t> partitions;
            for(const auto &task:stage.tasks)
                require(task.partition_id && *task.partition_id<count && partitions.insert(*task.partition_id).second &&
                    !task.native_variant && task.inputs.empty() && task.input_ports.empty(),"Range input Stage repeats or changes a Partition");
        }
        if(stage.native_fragment && is_native_range_sample(*stage.native_fragment)) {
            const auto &sample = checked_base->range_sample().value();
            require((is_native_range_general(*stage.native_fragment) || stage.native_variants.empty()) && stage.exchanges.empty() && !stage.table_output &&
                (sample.resample ? stage.tasks.size()<=sample.partitions : stage.tasks.size()==sample.partitions),
                "Range sampling Stage differs from its selected input RDD domain");
            std::set<uint32_t> partitions;
            for(const auto &task:stage.tasks) require(task.partition_id && *task.partition_id<sample.partitions &&
                task.id<stage.tasks.size() && (sample.resample || task.id==*task.partition_id) &&
                partitions.insert(*task.partition_id).second && (is_native_range_general(*stage.native_fragment) || !task.native_variant) &&
                (is_native_range_general(*stage.native_fragment) || (is_native_range_external(*stage.native_fragment) ? task.input_ports.size()==1 &&
                    task.input_ports.front().kind==PartitionReadKind::Source &&
                    std::all_of(task.inputs.begin(),task.inputs.end(),[](const auto &input){return !input.producer && !input.shuffle;}) :
                    task.inputs.empty() && task.input_ports.empty())),
                "Range sampling Stage repeats or changes an input Partition");
        }
        if(stage.native_fragment && stage.native_fragment->collection_partitions) {
            const bool complete = stage.tasks.size() == stage.native_fragment->collection_partitions;
            // Collection input, local pipelines, and TopK candidates can feed
            // the single final stage only when every source partition contributes.
            const auto format = stage.native_fragment->format_version;
            const bool complete_gather = (format == 68 || format == 70 || format == 74 || format == 78) && complete &&
                stage.id != plan.result_stage && stage.exchanges.size() == 1 &&
                stage.exchanges[0].kind == ExchangeKind::Gather && stage.exchanges[0].buckets == 1;
            const bool complete_hash = (format == 68 || format == 70) && complete && stage.id != plan.result_stage &&
                stage.exchanges.size() == 1 && stage.exchanges[0].kind == ExchangeKind::Hash;
            // A prepared Broadcast uses its producer as the preparation's result.
            const bool complete_broadcast = (format == 68 || format == 70) && complete && stage.exchanges.size() == 1 &&
                stage.exchanges[0].kind == ExchangeKind::Broadcast && stage.exchanges[0].buckets == 1 &&
                (stage.id != plan.result_stage || stage.exchanges[0].port == plan.result_port);
            if (!(stage.native_variants.empty() &&
                (stage.exchanges.empty() || complete_gather || complete_hash || complete_broadcast) &&
                !stage.table_output &&
                (complete ||
                 ((stage.definition.partition_domain_slice && stage.tasks.size()==1) || selected_domains.count(stage.id))))) {
                std::ostringstream detail;
                detail << "parallel collection Stage must cover its actual standalone RDD domain"
                    << " [stage=" << stage.evidence.original.id << ", node=" << stage.id
                    << ", format=" << stage.native_fragment->format_version
                    << ", partitions=" << stage.native_fragment->collection_partitions
                    << ", tasks=" << stage.tasks.size() << ", variants=" << stage.native_variants.size()
                    << ", table_output=" << bool(stage.table_output)
                    << ", partition_slice=" << stage.definition.partition_domain_slice
                    << ", selected_domain=" << selected_domains.count(stage.id)
                    << ", exchanges=" << stage.exchanges.size();
                for (const auto &exchange : stage.exchanges) {
                    detail << " {kind=" << unsigned(exchange.kind) << ", buckets=" << exchange.buckets << '}';
                }
                detail << ']';
                require(false, detail.str().c_str());
            }
            std::set<uint32_t> partitions;
            for(const auto &task:stage.tasks)
                require(task.partition_id && *task.partition_id<stage.native_fragment->collection_partitions &&
                    partitions.insert(*task.partition_id).second && !task.native_variant && task.inputs.empty() &&
                    task.input_ports.empty(), "parallel collection Stage repeats or changes a Partition");
        }
        require(stage.native_variants.size() <= 128,
            "native variant limit");
        uint32_t checked_variant=0;
        for (const auto &variant : stage.native_variants) {
            (void)checked_stage_computation(stage,++checked_variant);
            require(!is_terminal_skew_join_format(variant.format_version),
                "terminal Skew Join requires one stage-wide computation");
            require(variant.output_schema == stage.native_fragment->output_schema &&
                variant.partitioning.scope != NativePartitionScope::Single,
                "native variant changes output or complete-domain task scope");
        }
        for (const auto &task : stage.tasks) {
            require(task.native_variant <= stage.native_variants.size(), "unknown native Task variant");
            const auto computation=checked_stage_computation(stage,task.native_variant);
            const NativeTaskRegion no_region;
            task_binding_detail::validate(computation->fragment(),no_region,
                task_binding_detail::view(task,stage.table_output),require,computation->range_map()?&*computation->range_map():nullptr);
            std::set<uint32_t> output_exchanges;
            for (const auto &exchange : stage.exchanges) {
                require(output_exchanges.insert(exchange.port).second, "multiple exchanges on one output port");
                auto output = std::find_if(task.output_ports.begin(),task.output_ports.end(),[&](const auto &o) { return o.port == exchange.port; });
                require(output != task.output_ports.end(), "exchange has no output contract");
                if (partitioned_exchange(exchange.kind))
                    require(partitioned_output(output->layout) && output->layout==(exchange.kind==ExchangeKind::Range?OutputLayout::Range:
                        exchange.kind==ExchangeKind::RoundRobin?OutputLayout::RoundRobin:OutputLayout::Hash) && output->buckets == exchange.buckets && output->key_fields == exchange.key_fields, "exchange/task layout mismatch");
                else require(output->layout == OutputLayout::Single && !output->partition, "broadcast/gather block layout mismatch");
            }
            for (const auto &output : task.output_ports)
                require(!partitioned_output(output.layout) || output_exchanges.count(output.port), "hash layout lacks exchange identity");
        }
    }
    require(stages.count(plan.result_stage), "missing result stage");
    std::map<std::pair<uint32_t,uint32_t>,BlockDomain> emitted_blocks;
    const auto emitted = [&](uint32_t stage,uint32_t port) -> const BlockDomain & {
        auto key = std::make_pair(stage,port);
        auto found = emitted_blocks.find(key);
        if (found == emitted_blocks.end()) found = emitted_blocks.emplace(key,BlockDomain(*stages.at(stage),port)).first;
        return found->second;
    };
    const auto complete_partition_reads = [&](const NodeView &stage, const TaskView &task) {
        if (stage.tasks.size() == 1)
            return std::all_of(task.input_ports.begin(),task.input_ports.end(),[&](const auto &port) {
                if (port.kind == PartitionReadKind::Source || port.kind == PartitionReadKind::Gather ||
                        port.kind == PartitionReadKind::Narrow || port.kind == PartitionReadKind::Broadcast) return true;
                if (port.kind != PartitionReadKind::Shuffle || port.inputs.empty()) return false;
                const auto exchange=exchanges.find(port.exchange);
                // A single reader is complete only when its actual authenticated
                // inputs cover every mapper and original reducer, including empties.
                return exchange!=exchanges.end() && shared_complete(task,port,0,exchange->second.second.buckets);
            });
        // Union concatenates parent partitions. A branch with one complete
        // input stays complete even when its Task now shares a larger Stage.
        if (!task.partition_id || task.input_ports.empty()) return false;
        for (const auto &port : task.input_ports) {
            if (!port.read_group || port.inputs.empty() ||
                (port.kind != PartitionReadKind::Narrow && port.kind != PartitionReadKind::Gather)) return false;
            if (task.inputs.at(port.inputs.front()).shuffle) {
                const auto &domain=shared_domains.check(task.inputs.at(port.inputs.front()));
                if (!shared_complete(task,port,0,domain.buckets)) return false;
                continue;
            }
            std::optional<std::pair<uint32_t,uint32_t>> parent;
            std::set<Block> selected;
            for (auto index : port.inputs) {
                const auto &ref = task.inputs.at(index).producer;
                if (!ref || !stages.count(ref->stage_id)) return false;
                const auto actual = std::make_pair(ref->stage_id,ref->port);
                if (parent && *parent != actual) return false;
                parent = actual; selected.emplace(ref->task_id,ref->port,ref->partition);
            }
            if (!parent || selected != emitted(parent->first,parent->second)) return false;
        }
        return true;
    };
    // HashWindow Narrow permissions require proved full tuple/bucket lineage.
    // Node ids also cover Region leaves.
    std::set<std::tuple<uint32_t,uint32_t,uint32_t>> proved_window_narrow_reads, proved_aggregate_narrow_reads;
    {
        // A local candidate fragment never exposes a terminal result. Its sole
        // edge must be paired with the exact global ordering and complete domain.
        for(const auto &stage:plan.stages)if(stage.native_fragment->topn) {
            const auto &fragment=*stage.native_fragment;const auto &topn=*fragment.topn;
            if(topn.role==NativeTopNRole::Local) {
                require(stage.id!=plan.result_stage && !stage.table_output && stage.exchanges.size()==1 &&
                    stage.exchanges[0].kind==ExchangeKind::Gather,"local Top-N requires one nonterminal Gather");
                const auto &edge=stage.exchanges[0];size_t consumers=0;
                for(const auto &child:plan.stages)for(const auto &task:child.tasks)for(const auto &port:task.input_ports) {
                    const bool reads_candidates=std::any_of(port.inputs.begin(),port.inputs.end(),[&](auto index) {
                        const auto &ref=task.inputs.at(index).producer;
                        return ref && ref->stage_id==stage.id && ref->port==edge.port;
                    });
                    if(port.exchange!=edge.id && !reads_candidates)continue;
                    require(port.exchange==edge.id,"local Top-N candidates require their Gather edge");
                    ++consumers;
                    require(child.native_fragment && child.native_fragment->topn &&
                        child.native_fragment->topn->role==NativeTopNRole::Global && child.tasks.size()==1 &&
                        task.input_ports.size()==1 && port.kind==PartitionReadKind::Gather,"local Top-N requires paired global consumer");
                    const auto &global=*child.native_fragment->topn;
                    require(topn.keys==global.keys && topn.limit==global.limit+global.offset &&
                        fragment.output_schema==child.native_fragment->sources[0].schema,"local/global Top-N ordering mismatch");
                }
                require(consumers==1,"local Top-N must have one global consumer");
            } else {
                // Global describes the input domain, not a terminal Stage.
                // A complete Top-N may publish into a downstream Join/Exchange.
                require(stage.tasks.size()==1 && stage.tasks[0].input_ports.size()==1,
                    "global Top-N requires one complete input domain");
                const auto &read=stage.tasks[0].input_ports[0];
                require(!read.read_group && (read.kind==PartitionReadKind::Gather || read.kind==PartitionReadKind::Narrow),
                    "global Top-N requires complete Gather or Single narrow input");
                // A direct GlobalFinal TopN consumes the original complete
                // domain. Local candidates remain optional and, when present,
                // are checked against this exact global contract above.
                // Generic checks below prove full Gather/narrow block coverage.
            }
        }
        require(plan.partition_rule == PartitionRule::DuckDBHash, "native Stage requires DuckDB hash rule");
        using NativeLayout=std::pair<uint32_t,std::set<uint32_t>>;
        const auto preserves_bucket = [](const TaskView &task, const NativeLayout &layout) {
            if (layout.second.empty() || *layout.second.rbegin()>=layout.first) return false;
            if (layout.second.size()!=1) {
                // Only unpublished nodes of the certified Sort/Final/Sort
                // program may retain the exact installed reducer interval.
                const auto interval=task.sort_read_interval;
                return !task.publishes_output && interval && interval->first<interval->second &&
                    interval->second<=layout.first && *layout.second.begin()==interval->first &&
                    *layout.second.rbegin()+1==interval->second && layout.second.size()==interval->second-interval->first;
            }
            // An unpublished computation has no independent Task coordinate.
            // Its proven input bucket can differ from the enclosing Task's partition.
            return !task.publishes_output ||
                *layout.second.begin() == task.partition_id.value_or(task.id);
        };
        // Coalescing changes the reader's partition domain, not the producer's
        // Hash modulus. Task IDs need not equal reducer indices, even before
        // coalescing. Accept only intervals independently derived from the
        // actual reads and also frozen in the Stage's declared read groups.
        using DeclaredRead = std::pair<const PhysicalShuffleReadGroup *,size_t>;
        std::map<const validation_detail::StageEvidence *,std::map<uint32_t,DeclaredRead>> declared_reads;
        const auto preserves_declared_group = [&](const NodeView &stage,const TaskView &task,
                const InputPortView &port,const NativeLayout &layout) {
            if(port.kind!=PartitionReadKind::Shuffle || layout.second.empty())return false;
            auto cached=declared_reads.emplace(&stage.evidence,std::map<uint32_t,DeclaredRead>{});
            if(cached.second && stage.evidence.original.shuffle_reads==stage.evidence.shuffle_analysis.groups)
                for(const auto &read:stage.evidence.shuffle_analysis.groups)
                    for(size_t i=0;i<read.tasks.size();++i)cached.first->second.emplace(read.tasks[i],DeclaredRead{&read,i});
            const auto found=cached.first->second.find(task.id);
            if(found==cached.first->second.end())return false;
            const auto &read=*found->second.first;const auto index=found->second.second;
            if(read.buckets!=layout.first || std::none_of(read.inputs.begin(),read.inputs.end(),
                    [&](const auto &input){return input.exchange==port.exchange;}))return false;
            const auto begin=read.boundaries.at(index),end=read.boundaries.at(index+1);
            return begin<end && *layout.second.begin()==begin && *layout.second.rbegin()+1==end &&
                layout.second.size()==end-begin;
        };
        std::map<const NativeTaskFragment *,std::map<uint32_t,NativeHashKey>> lineage_indexes;
        std::function<NativeLayout(const TaskView &,uint32_t,const std::vector<uint32_t> &,unsigned)> native_tuple_layout;
        native_tuple_layout=[&](const TaskView &task,uint32_t port_id,const std::vector<uint32_t> &fields,unsigned depth)->NativeLayout {
            require(depth<256 && !fields.empty(),"native Hash lineage depth/key limit");
            const auto port=std::find_if(task.input_ports.begin(),task.input_ports.end(),[&](const auto &p){return p.port==port_id;});
            require(port!=task.input_ports.end() && !port->inputs.empty() && (fields.size()==1 || !port->read_group),
                "native Hash lineage missing/grouped read");
            if(port->kind==PartitionReadKind::Shuffle) {
                const auto exchange=exchanges.find(port->exchange);
                require(exchange!=exchanges.end() && exchange->second.second.kind==ExchangeKind::Hash &&
                    (fields.size()==1?(exchange->second.second.key_fields.size()==1 && exchange->second.second.single_key()==fields.front()):
                     exchange->second.second.hash_fields()==fields),"native keyed operator hash key mismatch");
                NativeLayout result{exchange->second.second.buckets,{}};
                for(auto index:port->inputs) {
                    const auto &ref=task.inputs.at(index).producer;
                    require(ref.has_value(),"native Hash lineage requires producer");
                    const auto end = task.inputs.at(index).shuffle ? task.inputs.at(index).shuffle->bucket_end : ref->partition+1;
                    for (auto bucket = ref->partition; bucket < end; ++bucket) result.second.insert(bucket);
                }
                return result;
            }
            require(port->kind==PartitionReadKind::Narrow && !port->exchange,
                "native keyed operator requires Shuffle or proved Narrow reads");
            std::optional<NativeLayout> result;
            for(auto index:port->inputs) {
                const auto &ref=task.inputs.at(index).producer;
                require(ref.has_value() && ref->port==0,"native Hash lineage requires native producer");
                const auto parent_stage=stages.find(ref->stage_id);
                require(parent_stage!=stages.end(),"missing producer stage/task");
                const auto *parent_binding=parent_stage->second->find_task(ref->task_id);
                require(parent_binding,"missing producer stage/task");
                const TaskView parent_task{*parent_stage->second,*parent_binding};
                const auto &fragment=plan_native_fragment(*parent_stage->second,parent_task);
                if(fragment.format_version==89) {
                    // Ordered candidate native qualification proves a complete
                    // identity projection of its sole source. It does not prove
                    // distribution: only an actual complete Hash read can do so.
                    require(fragment.partitioning.scope==NativePartitionScope::PartialWindow &&
                        fragment.partitioning.keys.size()==1 && fragment.sources.size()==1 &&
                        fragment.output_schema.size()==fragment.sources[0].schema.size() && fields.size()==1 &&
                        parent_task.input_ports.size()==1 && !parent_task.input_ports[0].read_group &&
                        parent_task.input_ports[0].kind==PartitionReadKind::Shuffle &&
                        parent_task.input_ports[0].port==fragment.sources[0].port,
                        "ordered window candidate has no complete Hash input proof");
                    const auto output=std::find_if(fragment.output_schema.begin(),fragment.output_schema.end(),
                        [&](const auto &field){return field.id==fields.front();});
                    require(output!=fragment.output_schema.end(),"ordered window candidate output key is missing");
                    const auto ordinal=size_t(output-fragment.output_schema.begin());
                    const auto &source=fragment.sources[0];const auto &input=source.schema.at(ordinal);
                    const auto &group=fragment.partitioning.keys.front();
                    require(output->type==input.type && group.port==source.port && group.field==input.id,
                        "ordered window candidate does not retain its exact grouping key");
                    const auto actual=native_tuple_layout(parent_task,source.port,{input.id},depth+1);
                    require(preserves_bucket(parent_task,actual),
                        "ordered window candidate changed its actual Hash bucket");
                    require(!result || *result==actual,"native Narrow read mixed candidate bucket ownership");
                    result=actual;continue;
                }
                auto cached=lineage_indexes.emplace(&fragment,std::map<uint32_t,NativeHashKey>{});
                if(cached.second)for(const auto &lineage:fragment.output_lineage)
                    require(cached.first->second.emplace(lineage.output,lineage.source).second,"duplicate native output lineage");
                std::vector<uint32_t> upstream;std::optional<uint32_t> source_port;
                for(auto field:fields) {
                    const auto lineage=cached.first->second.find(field);
                    require(lineage!=cached.first->second.end(),"native Hash lineage output is unproved");
                    require(!source_port || *source_port==lineage->second.port,"native Hash tuple crosses unproved source domains");
                    source_port=lineage->second.port;upstream.push_back(lineage->second.field);
                }
                const auto actual=native_tuple_layout(parent_task,*source_port,upstream,depth+1);
                require(preserves_bucket(parent_task,actual),
                    "native Narrow producer changed logical bucket identity");
                require(!result || *result==actual,"native Narrow read mixed bucket ownership");result=actual;
            }
            return *result;
        };
        // Window and aggregate groups G are co-located by any actual Hash
        // route R contained in G. Keep Join's native_tuple_layout exact.
        // Missing lineage for an extra grouping key is not a route witness.
        std::string group_proof_failure;
        std::function<std::optional<NativeLayout>(const TaskView &,uint32_t,const std::vector<uint32_t> &,unsigned)> native_group_layout;
        native_group_layout=[&](const TaskView &task,uint32_t port_id,const std::vector<uint32_t> &groups,unsigned depth)
                ->std::optional<NativeLayout> {
            require(depth<256 && !groups.empty(),"Window Hash lineage depth/key limit");
            const auto port=std::find_if(task.input_ports.begin(),task.input_ports.end(),[&](const auto &p){return p.port==port_id;});
            require(port!=task.input_ports.end() && !port->inputs.empty() && !port->read_group,
                "Window Hash lineage requires one ordinary input domain");
            if(port->kind==PartitionReadKind::Shuffle) {
                const auto exchange=exchanges.find(port->exchange);
                if(exchange==exchanges.end() || exchange->second.second.kind!=ExchangeKind::Hash)return {};
                const auto &route=exchange->second.second.hash_fields();
                if(route.empty() || std::any_of(route.begin(),route.end(),[&](auto field) {
                    return std::find(groups.begin(),groups.end(),field)==groups.end();
                }))return {};
                return native_tuple_layout(task,port_id,route,depth+1);
            }
            if(port->kind!=PartitionReadKind::Narrow || port->exchange)return {};
            std::optional<NativeLayout> result;
            for(auto index:port->inputs) {
                const auto &ref=task.inputs.at(index).producer;
                require(ref && ref->port==0,"Window Hash lineage requires native producer");
                const auto stage=stages.find(ref->stage_id);
                require(stage!=stages.end(),"missing Window producer stage");
                const auto *binding=stage->second->find_task(ref->task_id);
                require(binding,"missing Window producer Task");
                const TaskView parent{*stage->second,*binding};
                const auto &fragment=plan_native_fragment(*stage->second,parent);
                std::optional<NativeLayout> actual;
                if(fragment.format_version==89) {
                    // Preserve the candidate's specialized exact single-key
                    // identity projection and complete original Hash proof.
                    if(fragment.partitioning.keys.size()!=1 || fragment.sources.size()!=1)return {};
                    const auto &source=fragment.sources.front();
                    const auto field=fragment.partitioning.keys.front();
                    const auto input=std::find_if(source.schema.begin(),source.schema.end(),[&](const auto &f){return f.id==field.field;});
                    if(field.port!=source.port || input==source.schema.end())return {};
                    const auto ordinal=size_t(input-source.schema.begin());
                    if(ordinal>=fragment.output_schema.size())return {};
                    const auto output=fragment.output_schema[ordinal].id;
                    if(std::find(groups.begin(),groups.end(),output)==groups.end())return {};
                    actual=native_tuple_layout(task,port_id,{output},depth+1);
                    // native_tuple_layout already includes this whole Narrow
                    // port; no weaker candidate route proof is introduced.
                    return actual;
                }
                auto cached=lineage_indexes.emplace(&fragment,std::map<uint32_t,NativeHashKey>{});
                if(cached.second)for(const auto &lineage:fragment.output_lineage)
                    require(cached.first->second.emplace(lineage.output,lineage.source).second,"duplicate native output lineage");
                std::map<uint32_t,std::vector<uint32_t>> candidates;
                for(auto group:groups) {
                    const auto lineage=cached.first->second.find(group);
                    if(lineage!=cached.first->second.end())
                        candidates[lineage->second.port].push_back(lineage->second.field);
                }
                for(const auto &candidate:candidates) {
                    const auto proof=native_group_layout(parent,candidate.first,candidate.second,depth+1);
                    if(!proof)continue;
                    require(!actual || *actual==*proof,"Window grouping lineage mixed bucket ownership");
                    actual=proof;
                }
                if(!actual) {
                    if(group_proof_failure.empty()) {
                        std::ostringstream detail;
                        detail<<"producer stage "<<ref->stage_id<<" format "<<fragment.format_version<<" scope "
                            <<int(fragment.partitioning.scope)<<" output keys";
                        for(auto group:groups)detail<<' '<<group;
                        detail<<" with "<<fragment.output_lineage.size()<<" lineage entries";
                        group_proof_failure=detail.str();
                    }
                    return {};
                }
                require(preserves_bucket(parent,*actual),"Window producer changed its actual Hash bucket");
                require(!result || *result==*actual,"Window Narrow read mixed bucket ownership");
                result=actual;
            }
            return result;
        };
        const auto native_layout=[&](const TaskView &task,uint32_t port,uint32_t field,unsigned depth) {
            return native_tuple_layout(task,port,{field},depth);
        };

        for (const auto &stage : plan.stages) {
            if (reused.count(stage.id)) continue;
            std::optional<std::tuple<uint32_t,uint32_t,uint32_t,uint32_t>> grouped_domain;
            std::set<uint32_t> grouped_buckets;
            for (const auto &exchange : stage.exchanges)
                require(exchange.kind == ExchangeKind::Hash || exchange.kind == ExchangeKind::RoundRobin || exchange.kind == ExchangeKind::Gather || exchange.kind == ExchangeKind::Broadcast || (exchange.kind==ExchangeKind::Range && stage.native_fragment->range && stage.native_fragment->range->role==NativeRangeRole::Route),
                    "unsupported native exchange kind");
            for (const auto &task : stage.tasks) {
                const auto &contract = plan_native_fragment(stage, task).partitioning;
                if(plan_native_fragment(stage, task).partition_pairs)continue;
                if(plan_native_fragment(stage, task).range)continue; // Dedicated Range lineage/domain proof below.
                if((contract.scope==NativePartitionScope::MapPipeline || contract.scope==NativePartitionScope::BroadcastJoin || contract.scope==NativePartitionScope::PartitionedNestedLoopJoin)) {
                    require(contract.scope == NativePartitionScope::MapPipeline ? task.input_ports.size() == contract.build_ports.size() + 1 : contract.broadcast && task.input_ports.size()==2,"native Broadcast consumer input shape");
                    for(const auto &port:task.input_ports) {
                        const bool build=native_build_port(contract,port.port),probe=native_probe_port(contract,port.port);
                        require((build && port.kind==PartitionReadKind::Broadcast) || (probe && ((contract.scope==NativePartitionScope::MapPipeline && port.kind==PartitionReadKind::Source) || port.kind==PartitionReadKind::Narrow ||
                            port.kind==PartitionReadKind::Shuffle || port.kind==PartitionReadKind::MapRange || port.kind==PartitionReadKind::Gather ||
                            (port.kind==PartitionReadKind::Broadcast && stage.tasks.size()==1))),
                            "native Broadcast build/probe read contract");
                        require(!port.inputs.empty() && (!port.read_group || has_native_partition_domains(stage)),"native Broadcast grouped/empty input");
                        if(build) {
                            const auto exchange=exchanges.find(port.exchange);
                            require(exchange!=exchanges.end() && (exchange->second.second.kind==ExchangeKind::Broadcast || exchange->second.second.kind==ExchangeKind::Hash),
                                "native Broadcast build exchange contract");
                        } else if(port.kind==PartitionReadKind::Narrow)
                            require(!port.exchange,"native Broadcast Narrow probe has Exchange");
                        // Common validation proves full coverage, Exchange identity
                        // and exclusive Shuffle bucket ownership for the probe.
                        if (port.kind != PartitionReadKind::Source) for(auto index:port.inputs)require(task.inputs.at(index).producer.has_value(),"native Broadcast requires selected producer blocks");
                    }
                    continue;
                }
                if (contract.scope == NativePartitionScope::GroupedUnionLocal) {
                    require(stage.native_variants.empty() && stage.exchanges.empty() && stage.shuffle_reads.empty() &&
                        !task.native_variant && !task.partition_id && task.input_ports.size()==plan_native_fragment(stage,task).sources.size() &&
                        task.output_ports.size()==1 && task.output_ports[0].layout==OutputLayout::Single && task.output_ports[0].buckets==1 &&
                        task.output_ports[0].partition==0,
                        "grouped Union requires one fixed computation and all source ports");
                    std::optional<uint32_t> bucket;
                    std::set<Block> selected;SharedShuffleCoverage shared_union;bool shared_union_only=true;
                    for(const auto &port:task.input_ports) {
                        require(port.kind==PartitionReadKind::Shuffle && port.read_group && !port.inputs.empty(),"grouped Union requires grouped Shuffle reads");
                        for(auto index:port.inputs) {
                            require(index<task.inputs.size() && task.inputs[index].producer.has_value(),"grouped Union requires producer blocks");
                            const auto &ref=*task.inputs[index].producer;
                            if(task.inputs[index].shuffle) {
                                const auto &input=task.inputs[index];const auto &layout=shared_domains.check(input);
                                require(input.shuffle->bucket_end==ref.partition+1,"grouped Union shared input crosses buckets");
                                shared_union.add(layout,input,task.id);
                            } else shared_union_only=false;
                            const auto domain=std::make_tuple(*port.read_group,ref.stage_id,ref.port,port.exchange);
                            require(!grouped_domain || *grouped_domain==domain,"grouped Union mixed dependency domain");grouped_domain=domain;
                            require(!bucket || *bucket==ref.partition,"grouped Union mixed buckets");bucket=ref.partition;
                            require(selected.emplace(ref.task_id,ref.port,ref.partition).second,"grouped Union repeated producer block");
                        }
                    }
                    require(grouped_domain && bucket && grouped_buckets.insert(*bucket).second,"grouped Union duplicate/empty bucket owner");
                    const auto parent=std::get<1>(*grouped_domain), output=std::get<2>(*grouped_domain), exchange=std::get<3>(*grouped_domain);
                    const auto edge=exchanges.find(exchange);
                    require(stages.count(parent) && edge!=exchanges.end() && edge->second.first==parent && edge->second.second.port==output &&
                        edge->second.second.kind==ExchangeKind::Hash && stage.tasks.size()==edge->second.second.buckets,"grouped Union requires complete Hash bucket owners");
                    if(shared_union_only)require(shared_union.complete(*bucket,*bucket+1,false),"grouped Union incomplete shared bucket coverage");
                    else {
                        require(std::none_of(task.inputs.begin(),task.inputs.end(),[](const auto &input){return bool(input.shuffle);}),"mixed grouped Union dependency representation");
                        require(!selected.empty() && emitted(parent,output).matches(selected,*bucket),"grouped Union incomplete bucket coverage");
                    }
                    continue;
                }
                if (contract.scope == NativePartitionScope::UnionLocal) {
                    require(task.input_ports.size() == plan_native_fragment(stage, task).sources.size() &&
                        std::all_of(task.input_ports.begin(), task.input_ports.end(), [&](const auto &port) {
                            if(port.kind==PartitionReadKind::Source)return !port.read_group;
                            if(port.kind!=PartitionReadKind::Narrow || port.exchange || port.read_group || port.inputs.size()!=1)return false;
                            const auto &input=task.inputs.at(port.inputs.front());
                            if(!input.producer || input.producer->task_id!=task.id || input.producer->partition)return false;
                            const auto &parent = *stages.at(input.producer->stage_id);
                            const auto key=std::make_pair(stage.id,parent.id);
                            auto known=local_union_domains.find(key);
                            if(known==local_union_domains.end()) {
                                const bool same=parent.tasks.size()<=stage.tasks.size() && std::all_of(parent.tasks.begin(),parent.tasks.end(),
                                    [&](const auto &part){return stage.find_task(part.id)!=nullptr;});
                                known=local_union_domains.emplace(key,same).first;
                            }
                            return known->second;
                        }), "Union local requires independent source reads");
                    continue;
                }
                // A row-local Partial only produces states. It does not require
                // its grouping keys to be co-located; the Final consumer proves
                // that requirement independently. Keyed partial Join programs
                // still pass through the Hash lineage checks below.
                if (contract.scope==NativePartitionScope::PartialAggregate && contract.keys.empty()) continue;
                const auto aggregate_format=plan_native_fragment(stage,task).format_version;
                if(aggregate_format==54 || aggregate_format==56 || aggregate_format==62) {
                    // Partial states retain only authentic grouping lineage;
                    // no aggregate buffer can stand in for a route column.
                    std::map<uint32_t,std::vector<uint32_t>> grouping;
                    for(const auto &key:contract.keys)grouping[key.port].push_back(key.field);
                    if(grouping.empty())for(const auto &lineage:plan_native_fragment(stage,task).output_lineage)
                        grouping[lineage.source.port].push_back(lineage.source.field);
                    require(!grouping.empty(),"aggregate output lacks Hash grouping lineage");
                    std::optional<NativeLayout> retained;
                    for(const auto &group:grouping) {
                        group_proof_failure.clear();
                        const auto actual=native_group_layout(task,group.first,group.second,0);
                        if (!actual && !group_proof_failure.empty())
                            throw NativePartitionProofUnavailable("typed execution plan: aggregate output lacks complete Hash grouping proof (" +
                                group_proof_failure + ")");
                        require(actual && preserves_bucket(task,*actual) && (!retained || *retained==*actual),
                            "aggregate output changed its actual co-located Hash domain");
                        retained=actual;
                    }
                    // An aggregate needs each complete group to be co-located.
                    // The proved route may use a subset of its grouping keys.
                    if (contract.scope==NativePartitionScope::PartialAggregate) continue;
                }
                if (contract.scope == NativePartitionScope::PartialGroups || contract.scope==NativePartitionScope::RangePartialBounds || contract.scope == NativePartitionScope::PartialWindow || contract.scope == NativePartitionScope::RowLocal || (contract.scope==NativePartitionScope::PartialAggregate && contract.keys.empty())) continue;
                const bool complete = complete_partition_reads(stage,task);
                const bool candidate_window_input=contract.scope==NativePartitionScope::HashWindow &&
                    std::any_of(task.input_ports.begin(),task.input_ports.end(),[&](const auto &port) {
                        return port.kind==PartitionReadKind::Narrow && std::any_of(port.inputs.begin(),port.inputs.end(),[&](auto index) {
                            const auto &ref=task.inputs.at(index).producer;
                            if(!ref || !stages.count(ref->stage_id))return false;
                            const auto &parent=*stages.at(ref->stage_id);const auto *binding=parent.find_task(ref->task_id);
                            return binding && plan_native_fragment(parent,TaskView{parent,*binding}).format_version==89;
                        });
                    });
                if (complete && !candidate_window_input) continue;
                require(contract.scope == NativePartitionScope::HashJoin || contract.scope == NativePartitionScope::HashAggregate ||
                    contract.scope == NativePartitionScope::PartialAggregate || contract.scope == NativePartitionScope::HashJoinAggregate || contract.scope == NativePartitionScope::HashDistinct || contract.scope == NativePartitionScope::HashWindow || contract.scope == NativePartitionScope::HashSet,
                    "native Single requires complete inputs");
                std::optional<std::pair<uint32_t, std::set<uint32_t>>> layout;
                std::set<uint32_t> checked_ports;
                for (const auto &key : contract.keys) {
                    if(!checked_ports.insert(key.port).second)continue;
                    std::vector<uint32_t> expected;
                    for(const auto &part:contract.keys)if(part.port==key.port)expected.push_back(part.field);
                    const auto port = std::find_if(task.input_ports.begin(), task.input_ports.end(), [&](const auto &p) { return p.port == key.port; });
                    require(port != task.input_ports.end(), "native keyed operator missing input");
                    const auto join_format=plan_native_fragment(stage,task).format_version;
                    const bool ordered_join=is_ordered_join_format(join_format);
                    // Composite Join codecs authenticate the complete paired
                    // key tuple. A Narrow read must still prove the exact
                    // inherited tuple, including key order and bucket ownership.
                    require(contract.scope!=NativePartitionScope::HashJoin || contract.keys.size()==2 ||
                        join_format==51 || join_format==60 || ordered_join ||
                        port->kind!=PartitionReadKind::Narrow,"composite Hash Join requires explicit Shuffle input");
                    if(contract.scope==NativePartitionScope::HashWindow || contract.scope==NativePartitionScope::HashAggregate) {
                        group_proof_failure.clear();
                        const auto actual=native_group_layout(task,key.port,expected,0);
                        if(!actual && !group_proof_failure.empty())
                            throw NativePartitionProofUnavailable(std::string("typed execution plan: ") +
                                (contract.scope==NativePartitionScope::HashWindow?"Hash Window":"Hash Aggregate") +
                                " has no complete co-located grouping/bucket proof (" +
                                group_proof_failure + ")");
                        require(actual && (preserves_bucket(task,*actual) ||
                            (contract.scope==NativePartitionScope::HashAggregate &&
                             preserves_declared_group(stage,task,*port,*actual))) && (!layout || *layout==*actual),
                            contract.scope==NativePartitionScope::HashWindow?
                            "Hash Window has no complete co-located grouping/bucket proof":
                            "Hash Aggregate has no complete co-located grouping/bucket proof");
                        layout=*actual;
                        if(port->kind==PartitionReadKind::Narrow) {
                            if(contract.scope==NativePartitionScope::HashWindow)proved_window_narrow_reads.emplace(stage.id,task.id,port->port);
                            else proved_aggregate_narrow_reads.emplace(stage.id,task.id,port->port);
                        }
                        continue;
                    }
                    if (contract.scope==NativePartitionScope::HashJoin && port->kind==PartitionReadKind::Narrow) {
                        const auto actual=native_tuple_layout(task,key.port,expected,0);
                        require(!layout || *layout==actual,"native Join bucket ownership mismatch");layout=actual;
                        continue;
                    }
                    require(port->kind==PartitionReadKind::Shuffle,"native keyed operator requires Shuffle reads");
                    const auto exchange = exchanges.find(port->exchange);
                    require(exchange != exchanges.end() && exchange->second.second.kind == ExchangeKind::Hash &&
                        exchange->second.second.hash_fields() == expected, "native keyed operator hash key mismatch");
                    const auto buckets = exchange->second.second.buckets;
                    std::set<uint32_t> owned;
                    for (auto index : port->inputs) {
                        const auto &input = task.inputs.at(index);
                        require(input.producer.has_value(), "native keyed operator requires producer blocks");
                        const auto end = input.shuffle ? input.shuffle->bucket_end : input.producer->partition+1;
                        for (auto bucket = input.producer->partition; bucket < end; ++bucket) owned.insert(bucket);
                    }
                    require(!owned.empty(), "native keyed operator has no bucket ownership");
                    const auto actual = std::make_pair(buckets, owned);
                    require(!layout || *layout == actual, "native Join bucket ownership mismatch"); layout = actual;
                }
                if (contract.scope==NativePartitionScope::HashJoin && (!plan_native_fragment(stage, task).output_lineage.empty() ||
                    std::any_of(task.input_ports.begin(),task.input_ports.end(),[](const auto &port){return port.kind==PartitionReadKind::Narrow;})))
                    require(layout && preserves_bucket(task,*layout),
                        "native Hash output changed logical bucket identity");
            }
        }
    }
    stage_output_schema(*stages.at(plan.result_stage),plan.result_port);
    for (const auto &task : stages.at(plan.result_stage)->tasks)
        require(std::any_of(task.output_ports.begin(), task.output_ports.end(), [&](const auto &o) { return o.port == plan.result_port; }), "task does not emit result port");
    // Ordered delivery is legal only for one complete evaluated bag routed
    // against bounds computed from that same bag, then sorted once per bucket.
    const auto range_read=[](const TaskView &task,uint32_t port)->InputPortView {
        const auto found=std::find_if(task.input_ports.begin(),task.input_ports.end(),[&](const auto &p){return p.port==port;});
        require(found!=task.input_ports.end() && !found->inputs.empty() && !found->read_group,"native Range missing/grouped input");return *found;
    };
    const auto range_parent=[&](const TaskView &task,const InputPortView &read){
        std::optional<std::pair<uint32_t,uint32_t>> parent;
        for(auto index:read.inputs){const auto &ref=task.inputs.at(index).producer;require(ref.has_value(),"native Range requires evaluated producer input");
            const auto current=std::make_pair(ref->stage_id,ref->port);require(!parent || *parent==current,"native Range input mixes evaluated bags");parent=current;}
        return *parent;
    };
    const auto same_key=[](const NativeTopNKey &a,const NativeTopNKey &b){return a.column_index==b.column_index && a.descending==b.descending && a.nulls_first==b.nulls_first;};
    for (const auto &stage:plan.stages) if(stage.native_fragment && stage.native_fragment->offset) {
        const auto &fragment=*stage.native_fragment;const auto &offset=*fragment.offset;
        require(stage.native_variants.empty() && !stage.table_output,"Offset phases cannot change computation variants or commit tables");
        for(const auto &task:stage.tasks) {
            require(task.output_ports.size()==1 && task.output_ports[0].layout==OutputLayout::Single &&
                !task.output_ports[0].partition,"Offset phase must emit one materialized partition");
            for(const auto &input:task.inputs)require(!input.range,"Offset phases must read complete selected materializations");
        }
        if(offset.role==NativeOffsetRole::Count) {
            require(stage.id!=plan.result_stage && stage.exchanges.size()==1 && stage.exchanges[0].kind==ExchangeKind::Gather,
                "Offset Count must publish only partition counts");
            std::optional<std::pair<uint32_t,uint32_t>> parent;std::set<Block> actual;
            for(const auto &task:stage.tasks) {
                require(task.input_ports.size()==1,"Offset Count input arity");
                const auto &read=range_read(task,offset.data_port);
                require(read.kind==PartitionReadKind::Narrow && !read.exchange && read.inputs.size()==1,"Offset Count requires one evaluated partition");
                const auto current=range_parent(task,read);require(!parent || *parent==current,"Offset Count mixes evaluated inputs");parent=current;
                const auto ref = *task.inputs.at(read.inputs[0]).producer;
                require(!ref.partition && ref.task_id==task.id && actual.emplace(ref.task_id,ref.port,ref.partition).second,"Offset Count remaps/duplicates partition identity");
            }
            require(parent && actual==emitted(parent->first,parent->second),"Offset Count lacks the complete evaluated input domain");
        } else if(offset.role==NativeOffsetRole::Prefix) {
            require(stage.id!=plan.result_stage && stage.tasks.size()==1 && stage.exchanges.size()==1 &&
                stage.exchanges[0].kind==ExchangeKind::Broadcast,"Offset Prefix must gather once and broadcast metadata");
            const auto &task=stage.tasks[0];require(task.input_ports.size()==1,"Offset Prefix input arity");
            const auto &read=range_read(task,offset.data_port);require(read.kind==PartitionReadKind::Gather,"Offset Prefix requires Gather counts");
            const auto parent=range_parent(task,read);const auto &count=*stages.at(parent.first);
            require(count.native_fragment && count.native_fragment->offset && count.native_fragment->offset->role==NativeOffsetRole::Count &&
                count.native_fragment->offset->offset==offset.offset,"Offset Prefix lacks its matching Count phase");
            std::set<Block> actual;for(auto index:read.inputs) {const auto ref = *task.inputs[index].producer;
                require(actual.emplace(ref.task_id,ref.port,ref.partition).second,"Offset Prefix repeats a count");}
            require(shared_complete(task,read,0,1) || actual==emitted(parent.first,parent.second),"Offset Prefix is missing partition counts");
        } else {
            std::optional<uint32_t> prefix_id;std::set<uint32_t> domain;
            if(!offset.keys.empty())require(std::is_sorted(stage.tasks.begin(),stage.tasks.end(),[](const auto &a,const auto &b){return a.id<b.id;}),
                "ordered Offset task sequence differs from Range bucket order");
            for(const auto &task:stage.tasks) {
                require(task.input_ports.size()==2 && domain.insert(task.id).second,"Offset Apply task domain/arity");
                const auto &data=range_read(task,offset.data_port), &metadata=range_read(task,offset.metadata_port);
                require(data.kind==PartitionReadKind::Narrow && !data.exchange && data.inputs.size()==1 &&
                    metadata.kind==PartitionReadKind::Broadcast,"Offset Apply read roles");
                const auto prefix_parent=range_parent(task,metadata);
                require(!prefix_id || *prefix_id==prefix_parent.first,"Offset Apply mixes Prefix evaluations");prefix_id=prefix_parent.first;
                const auto &prefix=*stages.at(*prefix_id);
                require(prefix.native_fragment && prefix.native_fragment->offset && prefix.native_fragment->offset->role==NativeOffsetRole::Prefix &&
                    prefix.native_fragment->offset->offset==offset.offset && prefix.tasks.size()==1,"Offset Apply Prefix contract differs");
                std::set<Block> meta_blocks;for(auto index:metadata.inputs){const auto ref = *task.inputs[index].producer;
                    require(meta_blocks.emplace(ref.task_id,ref.port,ref.partition).second,"Offset Apply repeated Prefix output");}
                require(meta_blocks==emitted(prefix_parent.first,prefix_parent.second),"Offset Apply incomplete Prefix metadata");
                const auto &prefix_task=prefix.tasks[0];const auto &prefix_read=range_read(prefix_task,prefix.native_fragment->offset->data_port);
                const auto count_parent=range_parent(prefix_task,prefix_read);const auto &counts=*stages.at(count_parent.first);
                require(counts.tasks.size()==stage.tasks.size(),"Offset Apply and Count task domains differ");
                const auto count_task=std::find_if(counts.tasks.begin(),counts.tasks.end(),[&](const auto &value){return value.id==task.id;});
                require(count_task!=counts.tasks.end() && counts.native_fragment && counts.native_fragment->offset,"Offset Apply matching Count task missing");
                const auto &count_read=range_read(*count_task,counts.native_fragment->offset->data_port);
                require(count_read.inputs.size()==1,"Offset Count reads another domain");
                const auto a = *task.inputs[data.inputs[0]].producer, b=*count_task->inputs[count_read.inputs[0]].producer;
                require(a.stage_id==b.stage_id && a.task_id==b.task_id && a.port==b.port && a.partition==b.partition && a.task_id==task.id && !a.partition,
                    "Offset Count and Apply must read the same materialized partition");
                const auto source_schema=[&](const NativeTaskFragment &f,uint32_t port)->const Schema & {
                    const auto source=std::find_if(f.sources.begin(),f.sources.end(),[&](const auto &value){return value.port==port;});
                    require(source!=f.sources.end(),"Offset input source missing");return source->schema;
                };
                require(source_schema(fragment,offset.data_port)==source_schema(*counts.native_fragment,counts.native_fragment->offset->data_port),
                    "Offset Count and Apply input schemas differ");
                if(!offset.keys.empty() && stages.at(a.stage_id)->tasks.size()>1) {
                    const auto &ordered=*stages.at(a.stage_id);
                    require(ordered.native_fragment && ordered.native_fragment->range && ordered.native_fragment->range->role==NativeRangeRole::Sort &&
                        ordered.native_fragment->range->output_keys==offset.keys && !offset.key_types.empty() &&
                        ordered.native_fragment->range->key_type_identity==offset.key_types[0],(std::string("ordered Offset lacks a matching complete Range order: stage=")+std::to_string(a.stage_id)+
                        " format="+std::to_string(ordered.native_fragment?ordered.native_fragment->format_version:0)+
                        " keys="+std::to_string(ordered.native_fragment && ordered.native_fragment->range?ordered.native_fragment->range->output_keys.size():0)+
                        "/"+std::to_string(offset.keys.size())).c_str());
                }
            }
        }
    }
    for (const auto &stage:plan.stages) if(stage.native_fragment && stage.native_fragment->rank) {
        const auto &fragment=*stage.native_fragment;const auto &rank=*fragment.rank;
        require(stage.native_variants.empty() && !stage.table_output,"GlobalRank phases cannot change computation variants or commit tables");
        for(const auto &task:stage.tasks) {
            require(task.output_ports.size()==1 && task.output_ports[0].layout==OutputLayout::Single &&
                !task.output_ports[0].partition,"GlobalRank phase must emit one materialized partition");
            for(const auto &input:task.inputs)require(!input.range,"GlobalRank phases must read complete selected materializations");
        }
        if(rank.role==NativeRankRole::Local) {
            require(!stage.tasks.empty(),"GlobalRank Local requires an evaluated partition domain");
            const auto first_read=range_read(stage.tasks.front(),rank.data_port);
            if (first_read.kind==PartitionReadKind::Shuffle) {
                // Local computes its own per-bucket order. The writer and exact bucket
                // reads prove the order between partitions without a Range Sort task.
                const auto parent=range_parent(stage.tasks.front(),first_read);
                const auto &writer=*stages.at(parent.first);
                require(!rank.keys.empty() &&
                    std::all_of(rank.functions.begin(),rank.functions.end(),[](const auto &call) {
                        return call.kind==NativeRankKind::Ntile;
                    }) && writer.native_fragment && is_native_range_map(*writer.native_fragment),
                    "GlobalRank Local Shuffle requires fixed Range routing for constant NTILE");
                const auto &map=*checked_stage_computation(writer,0)->range_map();
                require(map.keys==rank.keys && map.buckets==stage.tasks.size() &&
                    writer.exchanges.size()==1 && writer.exchanges.front().kind==ExchangeKind::Range &&
                    writer.exchanges.front().buckets==map.buckets &&
                    writer.exchanges.front().port==parent.second,
                    "GlobalRank Local fixed Range order or bucket domain differs");
                for (size_t bucket=0;bucket<stage.tasks.size();++bucket) {
                    const auto &task=stage.tasks[bucket];
                    require(task.id==bucket && task.input_ports.size()==1,
                        "GlobalRank Local changed the fixed Range partition sequence");
                    const auto read=range_read(task,rank.data_port);
                    require(read.kind==PartitionReadKind::Shuffle && read.exchange==writer.exchanges.front().id &&
                        range_parent(task,read)==parent,"GlobalRank Local mixes fixed Range writers");
                    if (shared_complete(task,read,bucket,bucket+1)) continue;
                    std::set<Block> blocks;
                    for (auto index:read.inputs) {
                        const auto &input=task.inputs.at(index);
                        const auto &ref=*input.producer;
                        require(!input.shuffle && ref.partition==bucket &&
                            blocks.emplace(ref.task_id,ref.port,ref.partition).second,
                            "GlobalRank Local reads a wrong or duplicate fixed Range bucket");
                    }
                    require(emitted(parent.first,parent.second).matches(blocks,bucket),
                        "GlobalRank Local has an incomplete fixed Range bucket");
                }
                continue;
            }
            std::set<Block> actual;std::optional<std::pair<uint32_t,uint32_t>> parent;
            for(const auto &task:stage.tasks) {
                require(task.input_ports.size()==1,"GlobalRank Local arity");const auto &read=range_read(task,rank.data_port);
                require(read.kind==PartitionReadKind::Narrow && !read.exchange && read.inputs.size()==1,"GlobalRank Local requires one evaluated partition");
                const auto current=range_parent(task,read);require(!parent || *parent==current,"GlobalRank Local mixes producers");parent=current;
                const auto ref = *task.inputs.at(read.inputs[0]).producer;
                require(ref.task_id==task.id && !ref.partition && actual.emplace(ref.task_id,ref.port,ref.partition).second,"GlobalRank Local changes partition identity");
            }
            require(parent && actual==emitted(parent->first,parent->second),"GlobalRank Local lacks full producer domain");
            if(!rank.keys.empty() && stage.tasks.size()>1) {
                const auto &ordered=*stages.at(parent->first);
                require(ordered.native_fragment && ordered.native_fragment->range && ordered.native_fragment->range->role==NativeRangeRole::Sort && ordered.native_fragment->range->output_keys==rank.keys && ordered.native_fragment->range->key_type_identity==rank.key_types[0],"GlobalRank Local lacks complete Range key/order/type proof");
            }
        } else if(rank.role==NativeRankRole::Count) {
            require(stage.id!=plan.result_stage && stage.exchanges.size()==1 && stage.exchanges[0].kind==ExchangeKind::Gather,
                "GlobalRank Count must publish only partition counts");
            std::optional<std::pair<uint32_t,uint32_t>> parent;std::set<Block> actual;
            for(const auto &task:stage.tasks) {
                require(task.input_ports.size()==1,"GlobalRank Count input arity");
                const auto &read=range_read(task,rank.data_port);
                require(read.kind==PartitionReadKind::Narrow && !read.exchange && read.inputs.size()==1,"GlobalRank Count requires one evaluated partition");
                const auto current=range_parent(task,read);require(!parent || *parent==current,"GlobalRank Count mixes evaluated inputs");parent=current;
                const auto ref = *task.inputs.at(read.inputs[0]).producer;
                require(!ref.partition && ref.task_id==task.id && actual.emplace(ref.task_id,ref.port,ref.partition).second,"GlobalRank Count remaps/duplicates partition identity");
            }
            require(parent && actual==emitted(parent->first,parent->second),"GlobalRank Count lacks the complete evaluated input domain");
            const auto &local=*stages.at(parent->first);
            require(local.native_fragment && local.native_fragment->rank && local.native_fragment->rank->role==NativeRankRole::Local && local.native_fragment->rank->data_columns==rank.data_columns && local.native_fragment->rank->keys==rank.keys && local.native_fragment->rank->key_types==rank.key_types && local.native_fragment->rank->functions==rank.functions,"GlobalRank Count lacks matching Local computation");
        } else if(rank.role==NativeRankRole::Prefix) {
            require(stage.id!=plan.result_stage && stage.tasks.size()==1 && stage.exchanges.size()==1 &&
                stage.exchanges[0].kind==ExchangeKind::Broadcast,"GlobalRank Prefix must gather once and broadcast metadata");
            const auto &task=stage.tasks[0];require(task.input_ports.size()==1,"GlobalRank Prefix input arity");
            const auto &read=range_read(task,rank.data_port);require(read.kind==PartitionReadKind::Gather,"GlobalRank Prefix requires Gather counts");
            const auto parent=range_parent(task,read);const auto &count=*stages.at(parent.first);
            require(count.native_fragment && count.native_fragment->rank && count.native_fragment->rank->role==NativeRankRole::Count &&
                count.native_fragment->rank->data_columns==rank.data_columns && count.native_fragment->rank->functions==rank.functions,"GlobalRank Prefix lacks its matching Count phase");
            std::set<Block> actual;for(auto index:read.inputs) {const auto ref = *task.inputs[index].producer;
                require(actual.emplace(ref.task_id,ref.port,ref.partition).second,"GlobalRank Prefix repeats a count");}
            require(shared_complete(task,read,0,1) || actual==emitted(parent.first,parent.second),"GlobalRank Prefix is missing partition counts");
        } else {
            std::optional<uint32_t> prefix_id;std::set<uint32_t> domain;
            if(!rank.keys.empty())require(std::is_sorted(stage.tasks.begin(),stage.tasks.end(),[](const auto &a,const auto &b){return a.id<b.id;}),
                "ordered GlobalRank task sequence differs from Range bucket order");
            for(const auto &task:stage.tasks) {
                require(task.input_ports.size()==2 && domain.insert(task.id).second,"GlobalRank Apply task domain/arity");
                const auto &data=range_read(task,rank.data_port), &metadata=range_read(task,rank.metadata_port);
                require(data.kind==PartitionReadKind::Narrow && !data.exchange && data.inputs.size()==1 &&
                    metadata.kind==PartitionReadKind::Broadcast,"GlobalRank Apply read roles");
                const auto prefix_parent=range_parent(task,metadata);
                require(!prefix_id || *prefix_id==prefix_parent.first,"GlobalRank Apply mixes Prefix evaluations");prefix_id=prefix_parent.first;
                const auto &prefix=*stages.at(*prefix_id);
                require(prefix.native_fragment && prefix.native_fragment->rank && prefix.native_fragment->rank->role==NativeRankRole::Prefix &&
                    prefix.native_fragment->rank->data_columns==rank.data_columns && prefix.native_fragment->rank->functions==rank.functions && prefix.tasks.size()==1,"GlobalRank Apply Prefix contract differs");
                std::set<Block> meta_blocks;for(auto index:metadata.inputs){const auto ref = *task.inputs[index].producer;
                    require(meta_blocks.emplace(ref.task_id,ref.port,ref.partition).second,"GlobalRank Apply repeated Prefix output");}
                require(meta_blocks==emitted(prefix_parent.first,prefix_parent.second),"GlobalRank Apply incomplete Prefix metadata");
                const auto &prefix_task=prefix.tasks[0];const auto &prefix_read=range_read(prefix_task,prefix.native_fragment->rank->data_port);
                const auto count_parent=range_parent(prefix_task,prefix_read);const auto &counts=*stages.at(count_parent.first);
                require(counts.tasks.size()==stage.tasks.size(),"GlobalRank Apply and Count task domains differ");
                const auto count_task=std::find_if(counts.tasks.begin(),counts.tasks.end(),[&](const auto &value){return value.id==task.id;});
                require(count_task!=counts.tasks.end() && counts.native_fragment && counts.native_fragment->rank,"GlobalRank Apply matching Count task missing");
                const auto &count_read=range_read(*count_task,counts.native_fragment->rank->data_port);
                require(count_read.inputs.size()==1,"GlobalRank Count reads another domain");
                const auto a = *task.inputs[data.inputs[0]].producer, b=*count_task->inputs[count_read.inputs[0]].producer;
                require(a.stage_id==b.stage_id && a.task_id==b.task_id && a.port==b.port && a.partition==b.partition && a.task_id==task.id && !a.partition,
                    "GlobalRank Count and Apply must read the same materialized partition");
                const auto source_schema=[&](const NativeTaskFragment &f,uint32_t port)->const Schema & {
                    const auto source=std::find_if(f.sources.begin(),f.sources.end(),[&](const auto &value){return value.port==port;});
                    require(source!=f.sources.end(),"GlobalRank input source missing");return source->schema;
                };
                require(source_schema(fragment,rank.data_port)==source_schema(*counts.native_fragment,counts.native_fragment->rank->data_port),
                    "GlobalRank Count and Apply input schemas differ");
                const auto &local=*stages.at(a.stage_id);
                require(local.native_fragment && local.native_fragment->rank && local.native_fragment->rank->role==NativeRankRole::Local && local.native_fragment->rank->data_columns==rank.data_columns && local.native_fragment->rank->keys==rank.keys && local.native_fragment->rank->key_types==rank.key_types && local.native_fragment->rank->functions==rank.functions,"GlobalRank Apply lacks matching Local phase");
            }
        }
    }
    for(const auto &stage:plan.stages)if(stage.native_fragment && stage.native_fragment->range){
        const auto &fragment=*stage.native_fragment;const auto &range=*fragment.range;
        if(is_native_range_map(fragment)) {
            const auto &map=*checked_stage_computation(stage,0)->range_map();
            require(stage.id!=plan.result_stage && (is_native_range_general(fragment) || stage.native_variants.empty()) && stage.exchanges.size()==1 &&
                stage.exchanges[0].kind==ExchangeKind::Range && stage.exchanges[0].buckets==map.buckets &&
                stage.exchanges[0].single_key()==fragment.output_schema.at(map.keys.front().column_index).id &&
                stage.tasks.size()==map.input_partitions,"fixed Range map has another actual input/output domain");
            std::set<uint32_t> source_parts;
            for(const auto &task:stage.tasks)require(task.partition_id && *task.partition_id==task.id &&
                task.id<map.input_partitions && source_parts.insert(task.id).second && (is_native_range_general(fragment) || !task.native_variant) &&
                (is_native_range_general(fragment) || (is_native_range_external(fragment) ? task.input_ports.size()==1 &&
                    task.input_ports.front().kind==PartitionReadKind::Source &&
                    std::all_of(task.inputs.begin(),task.inputs.end(),[](const auto &input){return !input.producer && !input.shuffle;}) :
                    task.inputs.empty() && task.input_ports.empty())),"fixed Range map changed an actual source Partition");
            continue;
        }
        if(range.role==NativeRangeRole::PartialBounds) {
            require(stage.id!=plan.result_stage && stage.exchanges.size()==1 && stage.exchanges[0].kind==ExchangeKind::Gather,
                "partial Range Bounds must publish only partition summaries");
            for(const auto &task : stage.tasks) require(task.input_ports.size()==1 &&
                range_read(task,range.data_port).kind==PartitionReadKind::Narrow,"partial Range Bounds require partition-local data");
        } else if(range.role==NativeRangeRole::Bounds || range.role==NativeRangeRole::FinalBounds){
            require(stage.id!=plan.result_stage && stage.tasks.size()==1 && stage.tasks[0].input_ports.size()==1 && stage.exchanges.size()==1 && stage.exchanges[0].kind==ExchangeKind::Broadcast,"native Range Bounds must gather once and broadcast");
            const auto &task=stage.tasks[0];const auto &read=range_read(task,range.data_port);
            require(read.kind==PartitionReadKind::Gather,"native Range Bounds requires complete Gather");
            const auto parent=range_parent(task,read);require(stages.count(parent.first),"native Range Bounds evaluated bag missing");
            std::set<Block> actual;for(auto index:read.inputs){const auto &ref=*task.inputs[index].producer;require(actual.emplace(ref.task_id,ref.port,ref.partition).second,"native Range Bounds duplicate block");}
            require(shared_complete(task,read,0,1) || actual==emitted(parent.first,parent.second),"native Range Bounds incomplete evaluated bag");
        }else if(range.role==NativeRangeRole::Route){
            require(stage.id!=plan.result_stage && stage.exchanges.size()==1 && stage.exchanges[0].kind==ExchangeKind::Range && stage.exchanges[0].buckets==range.buckets && stage.exchanges[0].single_key()==fragment.output_schema[range.bucket_column].id,"native Range Route output exchange");
            std::optional<std::pair<uint32_t,uint32_t>> evaluated,bounds_binding;std::set<Block> actual;
            for(const auto &task:stage.tasks){require(task.input_ports.size()==2,"native Range Route input arity");
                const auto &data=range_read(task,range.data_port),&bounds=range_read(task,range.bounds_port);
                require(data.kind==PartitionReadKind::Narrow && !data.exchange && bounds.kind==PartitionReadKind::Broadcast,"native Range Route read roles");
                const auto data_parent=range_parent(task,data),bounds_parent=range_parent(task,bounds);
                require(!evaluated || *evaluated==data_parent,"native Range Route recomputes/mixes data");evaluated=data_parent;
                require(!bounds_binding || *bounds_binding==bounds_parent,"native Range Route mixes bounds");bounds_binding=bounds_parent;
                for(auto index:data.inputs){const auto ref = *task.inputs[index].producer;require(!ref.partition && actual.emplace(ref.task_id,ref.port,ref.partition).second,"native Range Route duplicate/partitioned evaluated block");}
            }
            require(evaluated && bounds_binding && actual==emitted(evaluated->first,evaluated->second),"native Range Route incomplete evaluated bag");
            const auto &bounds_stage=*stages.at(bounds_binding->first);require(bounds_stage.native_fragment && bounds_stage.native_fragment->range && (bounds_stage.native_fragment->range->role==NativeRangeRole::Bounds || bounds_stage.native_fragment->range->role==NativeRangeRole::FinalBounds),"native Range requires proven min/max Bounds");
            const auto *origin_stage=&bounds_stage;
            const auto *bound_contract=&*bounds_stage.native_fragment->range;
            if(bound_contract->role==NativeRangeRole::FinalBounds) {
                require(bounds_stage.tasks.size()==1,"final Range Bounds task count");
                const auto parent=range_parent(bounds_stage.tasks[0],range_read(bounds_stage.tasks[0],bound_contract->data_port));
                origin_stage=stages.at(parent.first);
                require(origin_stage->native_fragment && origin_stage->native_fragment->range &&
                    origin_stage->native_fragment->range->role==NativeRangeRole::PartialBounds,"final Range Bounds require proven summaries");
                bound_contract=&*origin_stage->native_fragment->range;
            }
            require(bound_contract->buckets==range.buckets && bound_contract->sampled==range.sampled && bound_contract->keys.size()==range.keys.size() &&
                std::equal(bound_contract->keys.begin(),bound_contract->keys.end(),range.keys.begin(),same_key),"native Range Bounds key/count mismatch");
            for(const auto &task : origin_stage->tasks) require(range_parent(task,range_read(task,bound_contract->data_port))==*evaluated,
                "native Range Bounds uses another evaluated bag");
            const auto data_source=std::find_if(fragment.sources.begin(),fragment.sources.end(),[&](const auto &source){return source.port==range.data_port;});
            const auto bound_source=std::find_if(origin_stage->native_fragment->sources.begin(),origin_stage->native_fragment->sources.end(),
                [&](const auto &source){return source.port==bound_contract->data_port;});
            require(data_source!=fragment.sources.end() && bound_source!=origin_stage->native_fragment->sources.end() &&
                data_source->schema==bound_source->schema,"native Range Bounds/data schema differs");
        }else{
            require(range.role==NativeRangeRole::Sort && stage.tasks.size()==range.buckets,"native Range Sort must own its complete bucket domain");
            std::optional<std::pair<uint32_t,uint32_t>> route_binding;
            size_t index=0;
            for(const auto &task:stage.tasks){const auto bucket=index++;require(task.id==bucket && task.input_ports.size()==1,"native Range Sort task order/domain");
                const auto &read=range_read(task,range.data_port);require(read.kind==PartitionReadKind::Shuffle,"native Range Sort requires bucket Shuffle");
                const auto parent=range_parent(task,read);require(!route_binding || *route_binding==parent,"native Range Sort mixes Route stages");route_binding=parent;
                const auto edge=exchanges.find(read.exchange);require(edge!=exchanges.end() && edge->second.first==parent.first && edge->second.second.kind==ExchangeKind::Range && edge->second.second.buckets==range.buckets,"native Range Sort exchange contract");
                if (!shared_complete(task,read,bucket,bucket+1)) {
                    require(std::none_of(read.inputs.begin(),read.inputs.end(),[&](auto index) { return bool(task.inputs.at(index).shuffle); }),"incomplete shared Range Sort bucket");
                    std::set<Block> actual;for(auto index:read.inputs){const auto &ref=*task.inputs[index].producer;require(ref.partition==bucket && actual.emplace(ref.task_id,ref.port,ref.partition).second,"native Range Sort wrong/duplicate bucket");}
                    require(emitted(parent.first,parent.second).matches(actual,bucket),"native Range Sort incomplete bucket");
                }
            }
            const auto &route_stage=*stages.at(route_binding->first);require(route_stage.native_fragment && route_stage.native_fragment->range && route_stage.native_fragment->range->role==NativeRangeRole::Route,"native Range Sort unproven Route");
            const auto &route=*route_stage.native_fragment->range;require(route.key_type_identity==range.key_type_identity && route.buckets==range.buckets && route.bucket_column==range.bucket_column && !range.keys.empty() && (route.sampled ? route.keys==range.keys : route.keys.size()==1 && same_key(route.keys.front(),range.keys.front())),"native Range Sort routing/order mismatch");
        }
    }
    std::map<uint32_t, std::set<uint32_t>> dependencies;
    for (const auto &stage : plan.stages) {
        if (reused.count(stage.id)) {
            for (const auto &task : stage.tasks) for (const auto &input : task.inputs)
                if (input.producer) dependencies[stage.id].insert(input.producer->stage_id);
            continue;
        }
        // Per logical input port: shuffled buckets belong to exactly one task;
        // each assigned bucket includes all producers. Broadcast repeats all.
        using ReadKey = std::tuple<bool, uint32_t, std::optional<uint32_t>>;
        std::map<ReadKey,std::set<Block>> read_blocks;
        std::map<ReadKey,bool> shared_modes;
        std::map<ReadKey,SharedShuffleCoverage> shared_coverage;
        std::map<ReadKey,std::pair<uint32_t,uint32_t>> parent_ports;
        std::map<ReadKey,PartitionReadKind> read_kinds;
        std::map<ReadKey,uint32_t> gather_owners;
        std::map<std::pair<ReadKey,uint32_t>,uint32_t> bucket_owners;
        std::set<uint32_t> concatenated_ports;
        if (stage.definition.region) {
            for (const auto &entry : stage.definition.bindings) {
                const auto &leaf = stage.evidence.regions.at(entry.first)->nodes.at(entry.second.node);
                if (leaf.fragment.partitioning.scope != NativePartitionScope::RowLocal) continue;
                for (const auto &binding : leaf.inputs)
                    if (!binding.nodes.empty()) concatenated_ports.insert(binding.port);
            }
        }
        std::map<std::tuple<uint32_t,uint32_t,uint32_t>,std::set<Block>> concatenated_blocks;
        for (const auto &task : stage.tasks) for (const auto &port : task.input_ports) {
            require(!port.read_group || port.kind!=PartitionReadKind::Source,"source cannot alias dependency reads");
            require(port.kind == PartitionReadKind::Source || port.kind == PartitionReadKind::Narrow || port.kind == PartitionReadKind::Shuffle ||
                port.kind == PartitionReadKind::Broadcast || port.kind == PartitionReadKind::Gather || port.kind == PartitionReadKind::PartitionPairs || port.kind==PartitionReadKind::MapRange, "unknown read kind");
            // A missing branch of a partition-local native Union is a typed
            // empty Source, not a dependency. It cannot choose the read kind
            // of the real parent partitions at the same logical port.
            const bool empty_source = !port.read_group && port.kind == PartitionReadKind::Source &&
                !port.inputs.empty() && std::all_of(port.inputs.begin(), port.inputs.end(), [&](auto index) {
                    return index<task.inputs.size() && task.inputs[index].empty;
                });
            const auto &fragment = plan_native_fragment(stage, task);
            const bool empty_union_branch = stage.native_fragment && empty_source &&
                (is_native_region(fragment) || fragment.partitioning.scope == NativePartitionScope::UnionLocal);
            // External port numbers in a general Range wrapper belong to
            // each Task. The child Region proof owns cross-Task bindings.
            const bool wrapped_region = is_native_range_general(fragment) && [&] {
                    const auto &action = stage.definition.computations.at(task.native_variant);
                    return action->children().size() == 1 &&
                        is_native_region(action->children().front()->fragment());
                }();
            const ReadKey logical_port{bool(port.read_group), port.read_group.value_or(port.port),
                wrapped_region ? std::optional<uint32_t>(task.id) : std::nullopt};
            const bool concatenated = concatenated_ports.count(port.port);
            if (concatenated) {
                const auto *original = stage.find_task(task.id);
                require(original, "internal concatenation has no enclosing Task");
                const auto &leaf = stage.leaf(*original);
                const auto binding = std::find_if(leaf.inputs.begin(), leaf.inputs.end(),
                    [&](const auto &value) { return value.port == port.port; });
                require(leaf.fragment.partitioning.scope == NativePartitionScope::RowLocal &&
                    binding != leaf.inputs.end() && (binding->node || !binding->nodes.empty()) &&
                    port.kind == PartitionReadKind::Narrow && !port.exchange && !port.read_group,
                    "region concatenation requires an internal narrow input");
            } else if(!empty_union_branch) {
                auto read_kind = read_kinds.emplace(logical_port, port.kind);
                if (!read_kind.second && read_kind.first->second != port.kind)
                    throw std::invalid_argument("typed execution plan: inconsistent input read kind (stage " +
                        std::to_string(stage.id) + ", task " + std::to_string(task.id) + ", port " +
                        std::to_string(port.port) + ", group " +
                        (port.read_group ? std::to_string(*port.read_group) : "none") +
                        ", prior kind " + std::to_string(static_cast<int>(read_kind.first->second)) +
                        ", actual kind " + std::to_string(static_cast<int>(port.kind)) +
                        ", exchange " + std::to_string(port.exchange) + ")");
            }
            const Schema *input_schema = nullptr;

                const auto &sources = plan_native_fragment(stage, task).sources;
                const auto source = std::find_if(sources.begin(), sources.end(), [&](const auto &s) { return s.port == port.port; });
                require(source != sources.end(), "unknown native Stage input"); input_schema = &source->schema;
                const auto &contract=plan_native_fragment(stage, task).partitioning;
                const bool range_route=plan_native_fragment(stage, task).range && plan_native_fragment(stage, task).range->role==NativeRangeRole::Route;
                const bool probe=(contract.scope==NativePartitionScope::MapPipeline || contract.scope==NativePartitionScope::BroadcastJoin || contract.scope==NativePartitionScope::PartitionedNestedLoopJoin) && native_probe_port(contract,port.port);
                const bool build=(contract.scope==NativePartitionScope::MapPipeline || contract.scope==NativePartitionScope::BroadcastJoin || contract.scope==NativePartitionScope::PartitionedNestedLoopJoin) && native_build_port(contract,port.port);
                // A single global consumer is complete only after the native
                // narrow coverage check below proves it reads every parent block.
                const bool row_narrow = port.kind == PartitionReadKind::Narrow && (contract.scope == NativePartitionScope::UnionLocal || contract.scope == NativePartitionScope::PartialGroups || contract.scope==NativePartitionScope::RangePartialBounds || contract.scope == NativePartitionScope::PartialWindow || contract.scope == NativePartitionScope::RowLocal ||
                    (contract.scope == NativePartitionScope::HashJoin && (!port.read_group || has_native_partition_domains(stage))) ||
                    (contract.scope == NativePartitionScope::HashWindow && proved_window_narrow_reads.count({stage.id,task.id,port.port})) ||
                    (contract.scope == NativePartitionScope::HashAggregate && proved_aggregate_narrow_reads.count({stage.id,task.id,port.port})) ||
                    (plan_native_fragment(stage,task).format_version==54 || plan_native_fragment(stage,task).format_version==56 || plan_native_fragment(stage,task).format_version==62) ||
                    (contract.scope == NativePartitionScope::PartialAggregate && contract.keys.empty()) || probe ||
                    (range_route && port.port==plan_native_fragment(stage, task).range->data_port) ||
                    complete_partition_reads(stage,task));
                const bool general_range=is_native_range_general(plan_native_fragment(stage,task));
                const bool range_cartesian_pair=general_range && port.kind==PartitionReadKind::PartitionPairs && [&] {
                    const auto &action=stage.definition.computations.at(task.native_variant);
                    return action->children().size()==1 && checked_cartesian_input(*action->children().front(),port.port);
                }();
                const bool broadcast=(general_range || build || (probe && stage.tasks.size()==1) || (range_route && port.port==plan_native_fragment(stage, task).range->bounds_port)) && port.kind==PartitionReadKind::Broadcast;
                // Concatenated branch tasks share one row-local identity
                // fragment. Each read group remains a separate parent dataset
                // and must pass the exact block-coverage checks below.
                const bool row_group = (contract.scope == NativePartitionScope::RowLocal || contract.scope == NativePartitionScope::GroupedUnionLocal) &&
                    (port.kind == PartitionReadKind::Shuffle || port.kind == PartitionReadKind::Gather);
                // A fresh Hash writer routes every received row by its own key.
                // Arbitrary mapper rectangles therefore carry no inherited distribution.
                const bool mapper_read = port.kind == PartitionReadKind::MapRange && !stage.table_output &&
                    ((stage.id == plan.result_stage && stage.exchanges.empty()) ||
                        (stage.id != plan.result_stage && stage.exchanges.size() == 1 &&
                            stage.exchanges.front().kind == ExchangeKind::Hash)) &&
                    contract.scope == NativePartitionScope::RowLocal && sources.size() == 1 &&
                    !plan_native_fragment(stage,task).topn && !plan_native_fragment(stage,task).offset &&
                    !plan_native_fragment(stage,task).rank && !plan_native_fragment(stage,task).range &&
                    plan_native_fragment(stage,task).output_lineage.empty() &&
                    task.input_ports.size() == 1 && port.inputs.size() == 1 && !port.read_group &&
                    task.inputs.at(port.inputs.front()).shuffle &&
                    [&] {
                        const auto kind = shared_domains.check(task.inputs.at(port.inputs.front())).kind;
                        return kind == ExchangeKind::RoundRobin || kind == ExchangeKind::Hash;
                    }();
                // The wide probe may enter through an inlined row-local
                // reader. Prove its sole consumer is the actual broadcast
                // probe port before allowing mapper reads on that leaf.
                const bool region_probe_read = port.kind == PartitionReadKind::MapRange &&
                    stage.evidence.original.id == stages.at(plan.result_stage)->evidence.original.id &&
                    stage.definition.region && contract.scope == NativePartitionScope::RowLocal &&
                    sources.size() == 1 && task.input_ports.size() == 1 &&
                    port.inputs.size() == 1 && !port.read_group && [&] {
                        const auto &input = task.inputs.at(port.inputs.front());
                        if (!input.shuffle || shared_domains.check(input).kind != ExchangeKind::Hash) return false;
                        const auto *original_task = stage.find_task(task.id);
                        require(original_task, "broadcast probe read has no original region Task");
                        const auto variant = original_task->native_variant;
                        const auto &region = *stage.evidence.regions.at(variant);
                        const auto &binding = stage.definition.bindings.at(variant);
                        return broadcast_probe_leaf(region, binding.node);
                    }();
                require((!port.read_group || row_narrow || row_group || general_range || has_native_partition_domains(stage)) && (general_range || port.kind == PartitionReadKind::Source || port.kind == PartitionReadKind::Shuffle ||
                    port.kind == PartitionReadKind::Gather || row_narrow || broadcast || (mapper_read || region_probe_read || (probe && port.kind==PartitionReadKind::MapRange)) || (plan_native_fragment(stage,task).partition_pairs && port.kind==PartitionReadKind::PartitionPairs)), "unsupported native read kind");

            std::set<Block> task_blocks;
            SharedShuffleCoverage shared_task;
            bool shared_port = false;
            for (auto index : port.inputs) {
                const auto &input = task.inputs.at(index);
                require(unsigned(input.producer.has_value()) + unsigned(!input.uri.empty()) +
                    unsigned(input.empty) + unsigned(input.cache.has_value()) == 1, "input needs exactly one source");
                if (input.cache) require(port.kind == PartitionReadKind::Source && input.cache->generation &&
                    input.cache->partition < 4096 && !input.shuffle && !input.range && input.parquet_read_schema.empty(),
                    "invalid cache partition source");
                if (input.shuffle) (void)shared_domains.check(input);
                if (input.range) require(!input.producer && !input.empty && input.range->begin < input.range->end &&
                    input.range->end <= uint64_t(INT64_MAX), "invalid Parquet source range");
                if (input.empty && port.kind == PartitionReadKind::Narrow) { require(!stage.native_fragment, "native narrow read requires producer blocks"); require(!port.exchange, "empty narrow read has exchange"); continue; }
                require((port.kind == PartitionReadKind::Source) == !input.producer.has_value(), "source/dependency read mismatch");
                if (!input.producer) {
                    require(!port.exchange, "source has exchange");
                    continue;
                }
                const auto ref = *input.producer;
                const auto parent_stage=stages.find(ref.stage_id);
                require(parent_stage!=stages.end() && (input.shuffle || parent_stage->second->find_task(ref.task_id)), "missing producer stage/task");
                const auto &parent = *parent_stage->second;
                require(!is_table_output(parent), "table output cannot feed another stage");
                const auto &producer_schema = stage_output_schema(parent,ref.port);
                bool schema_matches = *input_schema == producer_schema;
                if (!schema_matches && stage.native_fragment && port.read_group &&
                    plan_native_fragment(stage, task).partitioning.scope == NativePartitionScope::RowLocal &&
                    input_schema->size() == producer_schema.size()) {
                    schema_matches = true;
                    for (size_t i = 0; i < producer_schema.size(); ++i) {
                        const auto &actual = producer_schema[i];
                        const auto &expected = input_schema->at(i);
                        schema_matches = schema_matches && actual.id == expected.id && actual.name == expected.name &&
                            actual.type == expected.type && (!actual.nullable || expected.nullable);
                    }
                }
                require(schema_matches, "edge schema mismatch");
                if (concatenated) {
                    const Block block{ref.task_id,ref.port,ref.partition};
                    require(!input.shuffle && ref.task_id == task.id && ref.port == 0 && ref.partition == 0 &&
                        parent.evidence.original.id == stage.evidence.original.id &&
                        emitted(ref.stage_id,ref.port).count(block), "invalid internal concatenation block");
                    require(concatenated_blocks[{port.port,ref.stage_id,ref.port}].insert(block).second,
                        "repeated internal concatenation block");
                    dependencies[stage.id].insert(ref.stage_id);
                    continue;
                }
                const auto mode = shared_modes.emplace(logical_port,bool(input.shuffle));
                require(mode.second || mode.first->second == bool(input.shuffle),"mixed concrete/shared dependency representation");
                if (input.shuffle) {
                    const auto &domain = shared_domains.check(input);
                    require(port.exchange == domain.exchange && port.kind != PartitionReadKind::Narrow &&
                        (domain.kind != ExchangeKind::RoundRobin || port.kind == PartitionReadKind::Shuffle ||
                            mapper_read) &&
                        (((port.kind == PartitionReadKind::Shuffle || port.kind == PartitionReadKind::PartitionPairs || port.kind == PartitionReadKind::MapRange) && partitioned_exchange(domain.kind)) ||
                        (port.kind == PartitionReadKind::Broadcast && (domain.kind == ExchangeKind::Broadcast || domain.kind == ExchangeKind::Hash)) ||
                        (port.kind == PartitionReadKind::Gather && domain.kind == ExchangeKind::Gather) ||
                        (port.kind == PartitionReadKind::PartitionPairs && (plan_native_fragment(stage,task).format_version==53 ||
                            (range_cartesian_pair && domain.kind==ExchangeKind::Gather)))),"shared read/Exchange kind mismatch");
                    auto binding = parent_ports.emplace(logical_port,std::make_pair(ref.stage_id,ref.port));
                    require(binding.second || binding.first->second == std::make_pair(ref.stage_id,ref.port),"shared input port mixes datasets");
                    dependencies[stage.id].insert(ref.stage_id);
                    shared_task.add(domain,input,task.id); shared_port = true;
                    if (port.kind == PartitionReadKind::Shuffle || port.kind == PartitionReadKind::MapRange)
                        shared_coverage[logical_port].add(domain,input,task.id);
                    continue;
                }
                const auto &available = emitted(ref.stage_id,ref.port);
                require(available.count({ref.task_id,ref.port,ref.partition}), "producer does not emit requested block");
                auto parent_port = parent_ports.emplace(logical_port,std::make_pair(ref.stage_id,ref.port));
                if (!parent_port.second && parent_port.first->second != std::make_pair(ref.stage_id,ref.port))
                    throw std::invalid_argument("typed execution plan: one input port mixes datasets: stage=" +
                        std::to_string(stage.id) + " port=" + std::to_string(port.port) + " task=" +
                        std::to_string(task.id) + " kind=" + std::to_string(unsigned(port.kind)) +
                        " previous_stage=" + std::to_string(parent_port.first->second.first) +
                        " next_stage=" + std::to_string(ref.stage_id));
                require(task_blocks.emplace(ref.task_id,ref.port,ref.partition).second, "duplicate block within input port");
                dependencies[stage.id].insert(ref.stage_id);
                if (port.kind == PartitionReadKind::Narrow || (port.kind==PartitionReadKind::PartitionPairs && !port.exchange)) require(!port.exchange, "narrow read has exchange");
                else {
                    auto exchange = exchanges.find(port.exchange);
                    require(exchange != exchanges.end() && exchange->second.first == ref.stage_id && exchange->second.second.port == ref.port, "read exchange identity mismatch");
                    const auto kind = exchange->second.second.kind;
                    require(kind != ExchangeKind::RoundRobin || port.kind == PartitionReadKind::Shuffle,
                        "RoundRobin requires ordinary full-mapper bucket reads");
                    require(((port.kind == PartitionReadKind::Shuffle || port.kind==PartitionReadKind::PartitionPairs || port.kind==PartitionReadKind::MapRange) && partitioned_exchange(kind)) ||
                        (port.kind == PartitionReadKind::Broadcast && (kind == ExchangeKind::Broadcast || kind == ExchangeKind::Hash)) ||
                        (port.kind == PartitionReadKind::Gather && kind == ExchangeKind::Gather) ||
                        (port.kind==PartitionReadKind::PartitionPairs && (plan_native_fragment(stage,task).format_version==53 ||
                            (range_cartesian_pair && kind==ExchangeKind::Gather))), "read/exchange kind mismatch");
                    if (port.kind == PartitionReadKind::Shuffle) {
                        auto owner = bucket_owners.emplace(std::make_pair(logical_port,ref.partition),task.id);
                        require(owner.second || owner.first->second == task.id, "shuffle bucket split across consumers");
                    }
                }
            }
            const auto check_gather_owner = [&](const char *missing_consumer, const char *multiple_consumers) {
                if (wrapped_region) return;
                const bool row_group = fragment.partitioning.scope == NativePartitionScope::RowLocal && port.read_group;
                require(stage.tasks.size() == 1 || row_group || complete_partition_reads(stage,task),missing_consumer);
                const auto owner = gather_owners.emplace(logical_port,task.id);
                require(owner.second || owner.first->second == task.id,multiple_consumers);
            };
            if (shared_port) {
                if (port.kind == PartitionReadKind::Broadcast || port.kind == PartitionReadKind::Gather) {
                    require(shared_task.complete(0,shared_task.domain().buckets,false),"incomplete shared broadcast/gather read");
                    if (port.kind == PartitionReadKind::Gather)
                        check_gather_owner("shared gather needs one consumer","shared gather group has multiple consumers");
                }
                continue;
            }
            if (port.kind == PartitionReadKind::Broadcast || port.kind == PartitionReadKind::Gather) {
                auto parent = parent_ports.at(logical_port);
                require(task_blocks == emitted(parent.first,parent.second), "incomplete broadcast/gather read");
                if (port.kind == PartitionReadKind::Gather)
                    check_gather_owner("gather needs one consumer","gather group has multiple consumers");
            }
            for (const auto &block : task_blocks) {
                bool inserted = read_blocks[logical_port].insert(block).second;
                require(inserted || (port.kind != PartitionReadKind::Shuffle && port.kind != PartitionReadKind::Narrow && port.kind!=PartitionReadKind::MapRange), "repeated narrow/shuffle block");
            }
        }
        for (const auto &entry : concatenated_blocks) {
            const auto &[port, parent, output] = entry.first;
            require(selected_domains.count(stage.id) || entry.second == emitted(parent,output),
                "incomplete internal concatenation coverage");
        }
        if(stage.native_fragment && stage.native_fragment->partition_pairs)validate_partition_pairs(plan,stage,shared_domains,selected_domains.count(stage.id)!=0);
        for (const auto &kind : read_kinds) if (!std::get<2>(kind.first) &&
                ((stage.native_fragment && kind.second == PartitionReadKind::Narrow) ||
                 kind.second == PartitionReadKind::Shuffle || kind.second == PartitionReadKind::MapRange)) {
            const auto parent = parent_ports.at(kind.first);
            if (shared_modes[kind.first]) {
                const auto &coverage = shared_coverage.at(kind.first);
                require(coverage.complete(0,coverage.domain().buckets,kind.second == PartitionReadKind::Shuffle,
                    selected_domains.count(stage.id)!=0),"incomplete/overlapping shared Shuffle coverage");
            } else if(selected_domains.count(stage.id)) {
                // A pruned final action may omit whole parent partitions, but
                // every selected Shuffle bucket still needs all map outputs.
                if(kind.second==PartitionReadKind::Shuffle || kind.second==PartitionReadKind::MapRange) {
                    std::map<uint32_t,std::set<Block>> buckets;
                    for(const auto &block:read_blocks[kind.first])buckets[std::get<2>(block)].insert(block);
                    for(const auto &bucket:buckets)require(emitted(parent.first,parent.second).matches(bucket.second,bucket.first),
                        "selected Range sample bucket omits producer blocks");
                }
            } else require(read_blocks[kind.first] == emitted(parent.first,parent.second), kind.second == PartitionReadKind::Narrow ? "incomplete native narrow coverage" : "incomplete shuffle coverage");
        }
    }
    std::map<uint32_t,unsigned> colors; std::vector<uint32_t> order;
    std::function<void(uint32_t,unsigned)> visit = [&](uint32_t id,unsigned depth) {
        require(depth < 256 && colors[id] != 1, "cyclic/deep stage DAG");
        if (colors[id] == 2) return;
        colors[id] = 1;
        for (auto parent : dependencies[id]) visit(parent,depth+1);
        colors[id] = 2; order.push_back(id);
    };
    visit(plan.result_stage,0);
    const std::set<uint32_t> active(order.begin(),order.end());
    std::set<uint32_t> declared;
    for(const auto *stage:plan.original_stages)if(plan.historical_stages.count(stage->id)) {
        require(stage->id!=plan.result_stage && !stage->table_output && !stage->exchanges.empty() &&
            std::all_of(stage->exchanges.begin(),stage->exchanges.end(),[](const auto &edge) {
                return edge.kind==ExchangeKind::Hash || (edge.kind==ExchangeKind::Broadcast && edge.buckets==1);
            }),"historical Stage requires a nonterminal pure-read Hash or Broadcast cut");
        declared.insert(stage->id);
    }
    require(declared==plan.historical_stages,"historical domain names a foreign Stage");
    for(auto id:plan.historical_nodes)require(!active.count(id),"historical Stage is still required by Result");
    for(auto id:plan.historical_nodes)visit(id,0);
    require(order.size()==stages.size(),"unreachable stage outside the declared historical domain");
    for (const auto &stage : plan.stages) if (!reused.count(stage.id) && !stage.shuffle_reads.empty()) {
        require(stage.native_fragment.has_value(),"ambiguous physical Shuffle reads");
        const auto actual = plan_analysis_detail::analyze(plan,stage);
        require(actual.groups == stage.shuffle_reads,"Shuffle read groups differ from frozen computation/input domains");
    }
    return order;
}
namespace {
// Validate the computation inside a general Range action as its own result
// cut of the same Stage graph. The action's RowLocal/RangeRoute output cannot
// erase Join, aggregate, region or complete-input proofs. These are inspection
// graphs only; no extra runtime Stage/materialization or selected output exists.
void validate_general_range_inputs(const ExecutionPlan &plan,const ExecutionPlanValidation &outer,
        const std::set<uint32_t> &reused = {}) {
    std::map<uint32_t,const PlanStage *> stages;
    for(const auto &stage:plan.stages)require(stages.emplace(stage.id,&stage).second,"duplicate Range input Stage");
    for(const auto &action:plan.stages) {
        if(!action.native_fragment || !is_native_range_general(*action.native_fragment) || reused.count(action.id))continue;
        const bool sampling=is_native_range_sample(*action.native_fragment);
        require(!sampling || (action.id==plan.result_stage && plan.result_port==0),"general Range sampling must be the result action");
        const auto base=checked_stage_computation(action,0);
        require(base->children().size()==1,"general Range action has no unique checked input");
        const bool selected=sampling && base->range_sample()->resample;
        const auto same_action=[&](const std::shared_ptr<const TaskComputationBase> &value) {
            require(is_native_range_general(value->fragment()) && value->children().size()==1 &&
                bool(value->range_sample())==sampling,"general Range variant changes action kind");
            if(sampling) {
                const auto &a=*base->range_sample(),&b=*value->range_sample();
                require(std::tie(a.resample,a.partitions,a.sample_size,a.seed,a.fraction,a.keys)==
                    std::tie(b.resample,b.partitions,b.sample_size,b.seed,b.fraction,b.keys),"general Range variant changes sample domain or keys");
            } else {
                const auto &a=*base->range_map(),&b=*value->range_map();
                require(std::tie(a.input_partitions,a.buckets,a.keys,a.bounds)==
                    std::tie(b.input_partitions,b.buckets,b.keys,b.bounds),"general Range variant changes map domain or bounds");
            }
        };
        PlanStage input=action;input.exchanges.clear();input.shuffle_reads.clear();input.table_output.reset();
        input.checked_computations.clear();
        for(uint32_t variant=0;variant<=action.native_variants.size();++variant) {
            const auto wrapped=checked_stage_computation(action,variant);same_action(wrapped);
            const auto child=wrapped->children().front();
            if(!variant)input.native_fragment=child->fragment();
            else input.native_variants.at(variant-1)=child->fragment();
            input.checked_computations.push_back(child);
        }
        for(auto &task:input.tasks)task.output_ports={{0,OutputLayout::Single,1,0,0}};
        ExecutionPlan semantic=copy_plan_header(plan);semantic.result_stage=action.id;semantic.result_port=0;semantic.historical_stages.clear();
        std::set<uint32_t> reachable;std::vector<uint32_t> pending{action.id};
        while(!pending.empty()) {
            const auto id=pending.back();pending.pop_back();if(!reachable.insert(id).second)continue;
            const auto found=stages.find(id);require(found!=stages.end(),"general Range input has a foreign producer");
            for(const auto &task:found->second->tasks)for(const auto &port:task.inputs)
                if(port.producer)pending.push_back(port.producer->stage_id);
        }
        semantic.stages.push_back(std::move(input));
        auto evidence=build_validation_evidence(semantic,&outer,
            selected?std::optional<uint32_t>(action.id):std::nullopt,&plan);
        validation_detail::GraphView graph(semantic);
        for(const auto id:reachable) {
            const auto &proof=id==action.id?evidence->stages.at(id):outer.stages.at(id);
            for(const auto &alias:proof->output_nodes)graph.aliases.emplace(std::make_pair(id,alias.first),alias.second);
        }
        std::set<uint32_t> selected_nodes,verified_ancestors;
        for(const auto &stage:plan.stages)if(reachable.count(stage.id)) {
            const auto &proof=stage.id==action.id?evidence->stages.at(stage.id):outer.stages.at(stage.id);
            graph.add(*proof);
            for(const auto &node:proof->nodes) {
                if(stage.id!=action.id)verified_ancestors.insert(node.id);
                else if(selected)selected_nodes.insert(node.id);
            }
        }
        // Actual ancestor records have already passed the outer graph proof.
        // Reuse those immutable records; only inspect this action's child cut.
        (void)validate_typed_impl(graph,verified_ancestors,selected_nodes);
    }
}
std::set<uint32_t> selected_range_actions(const ExecutionPlan &plan) {
    std::set<uint32_t> result;
    for(const auto &stage:plan.stages)if(stage.native_fragment && is_native_range_general(*stage.native_fragment) &&
        is_native_range_sample(*stage.native_fragment) && checked_stage_computation(stage,0)->range_sample()->resample)
        result.insert(stage.id);
    return result;
}
} // namespace
std::vector<uint32_t> validate_typed_execution_plan(const ExecutionPlan &plan) {
    validate_plan_header(plan);
    require(!plan.stages.empty() && plan.stages.size()<=10000,"invalid stage count");
    auto checked=build_validation_evidence(plan,nullptr);
    for(const auto &stage:plan.stages)if(stage.native_fragment && is_native_region(*stage.native_fragment) && !stage.shuffle_reads.empty()) {
        require(checked->stages.at(stage.id)->shuffle_analysis.groups==stage.shuffle_reads,
            "region Shuffle read groups differ from computation/input domains");
    }
    validation_detail::GraphView graph(plan);populate_validation_view(graph,*checked,&plan);
    const auto proof_order=validate_typed_impl(graph,{},selected_range_actions(plan));std::vector<uint32_t> order;
    validate_general_range_inputs(plan,*checked);
    for(auto id:proof_order)if(checked->stages.count(id))order.push_back(id);
    require(order.size()==plan.stages.size(),"region proof lost a Stage");return order;
}
bool execution_plan_matches_validation(const ExecutionPlan &plan,
        const std::shared_ptr<const ExecutionPlanValidation> &proof) {
    if (!proof || !plan_comparison_detail::Comparison::same_header(plan, proof->header) ||
            plan.historical_stages != proof->header.historical_stages ||
            plan.stages.size() != proof->stages.size()) return false;
    std::set<uint32_t> seen;
    for (const auto &stage : plan.stages) {
        const auto found = proof->stages.find(stage.id);
        if (found == proof->stages.end() || !seen.insert(stage.id).second ||
                !plan_comparison_detail::Comparison::same(stage, found->second->original)) return false;
    }
    return true;
}
std::vector<uint32_t> validate_plan_reusing(const ExecutionPlan &plan,
    const std::shared_ptr<const ExecutionPlanValidation> &base,
    std::shared_ptr<const ExecutionPlanValidation> &result, PlanValidationReuse &reuse) {
    validate_plan_header(plan);
    require(!plan.stages.empty() && plan.stages.size()<=10000,"invalid Stage count");
    const auto *previous=base.get();
    if(previous && !plan_comparison_detail::Comparison::same_header(plan,previous->header))previous=nullptr;
    std::set<uint32_t> originals;
    for(const auto &stage:plan.stages)require(originals.insert(stage.id).second,"duplicate Stage");
    bool collision=false;
    if(previous)for(const auto &stage:previous->stages)for(const auto &node:stage.second->nodes)
        collision|=(node.id!=stage.first && originals.count(node.id)) || node.id>UINT32_MAX-10000;
    if(collision)previous=nullptr;
    auto checked = [&] {
        StartupTrace timing("master", "plan_validation.evidence");
        return build_validation_evidence(plan,previous);
    }();
    validation_detail::GraphView graph(plan);
    {
        StartupTrace timing("master", "plan_validation.view");
        populate_validation_view(graph,*checked,&plan);
    }
    validation_detail::GraphView old_graph(previous?previous->header:plan);
    if(previous)populate_validation_view(old_graph,*previous);
    std::map<uint32_t,const NodeView *> old_nodes;
    for(const auto &node:old_graph.stages)old_nodes.emplace(node.id,&node);
    std::set<uint32_t> reused;
    for(const auto &node:graph.stages) {
        const auto old=old_nodes.find(node.id);
        if(old!=old_nodes.end() && same_validation_node(node,*old->second))reused.insert(node.id);
    }
    bool changed;
    do {
        changed=false;
        for(const auto &node:graph.stages)if(reused.count(node.id)) {
            bool valid=true;
            for(const auto &task:node.tasks)for(const auto &input:task.inputs)
                if(input.producer && !reused.count(input.producer->stage_id))valid=false;
            if(!valid){reused.erase(node.id);changed=true;}
        }
    }while(changed);
    for(const auto &stage:plan.stages)if(!stage.shuffle_reads.empty()) {
        bool can_reuse=previous && previous->stages.count(stage.id) && checked->stages.at(stage.id)==previous->stages.at(stage.id);
        for(const auto &node:checked->stages.at(stage.id)->nodes)can_reuse&=reused.count(node.id)!=0;
        if(!can_reuse) {
            require(checked->stages.at(stage.id)->shuffle_analysis.groups==stage.shuffle_reads,
                "Shuffle read groups differ from computation/input domains");
        }
    }
    const auto proof_order = [&] {
        StartupTrace timing("master", "plan_validation.semantic");
        return validate_typed_impl(graph,reused,selected_range_actions(plan));
    }();
    std::vector<uint32_t> order;
    {
        StartupTrace timing("master", "plan_validation.range");
        validate_general_range_inputs(plan,*checked,reused);
    }
    for(auto id:proof_order)if(originals.count(id))order.push_back(id);
    require(order.size()==plan.stages.size(),"region proof lost a Stage");
    reuse={reused.size(),graph.stages.size()-reused.size()};result=std::move(checked);return order;
}
const PlanTask *ExecutionPlanSnapshot::find_task(uint32_t stage,uint32_t task) const {
    const auto found=validation_->stages.find(stage);
    if(found==validation_->stages.end())return nullptr;
    const auto &proof=*found->second;
    const auto index=proof.task_positions.find(task);
    return index==proof.task_positions.end()?nullptr:&proof.original.tasks.at(index->second);
}
const PhysicalShuffleReadAnalysis &ExecutionPlanSnapshot::shuffle_read_analysis(uint32_t stage) const {
    return validation_->stages.at(stage)->shuffle_analysis;
}
std::shared_ptr<const StageTaskBase> ExecutionPlanSnapshot::task_base(uint32_t stage, uint32_t variant) const {
    return validation_->stages.at(stage)->task_bases.at(variant);
}
} // namespace lemo
