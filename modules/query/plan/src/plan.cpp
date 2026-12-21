#include "lemo/plan/plan.hpp"
#include "lemo/plan/capacity.hpp"
#include "shuffle_read_analysis.hpp"

#include <algorithm>
#include <iomanip>
#include <sstream>
#include <stdexcept>
#include <set>
#include <map>
#include <tuple>

namespace lemo {
namespace {
void require(bool value, const std::string &message) {
    if (!value) throw std::runtime_error("execution plan: " + message);
}
}

PhysicalShuffleReadAnalysis analyze_physical_shuffle_reads(const ExecutionPlan &plan,const PlanStage &stage) {
    return plan_analysis_detail::analyze(plan,stage);
}

void validate_plan_header(const ExecutionPlan &plan) {
    require(plan.historical_stages.size() <= plan.stages.size() &&
        std::is_sorted(plan.historical_stages.begin(),plan.historical_stages.end()) &&
        std::adjacent_find(plan.historical_stages.begin(),plan.historical_stages.end()) == plan.historical_stages.end(),
        "invalid historical Stage domain");
    const bool zero_result = std::any_of(plan.stages.begin(), plan.stages.end(), [&](const auto &stage) {
        return stage.id == plan.result_stage && stage.tasks.empty() && !stage.table_output;
    });
    require((plan.partition_count > 0 || zero_result) && fits_plan_partition_limit(plan.partition_count) &&
            plan.partition_rule == PartitionRule::DuckDBHash, "unsupported partition specification");
    for (const auto &snapshot : plan.snapshots)
        require(!snapshot.table_id.empty() && snapshot.catalog_revision > 0 && snapshot.snapshot_id >= 0 &&
                !snapshot.metadata_uri.empty(), "invalid source snapshot reference");
}

std::vector<uint32_t> validate_plan(const ExecutionPlan &plan) {
    validate_plan_header(plan);
    return validate_typed_execution_plan(plan);
}

namespace {
// Keep a footer reservation, append whole records, and never materialize an
// unbounded field/list before applying the diagnostic budget.
class PlanText {
public:
    explicit PlanText(size_t budget) : budget_(std::min(budget,max_plan_description_bytes)) {
        require(budget_ >= 256,"description byte budget must be at least 256");
    }
    template<class... T> bool line(const T &...values) {
        std::ostringstream out; (out << ... << values); out << '\n'; return append(out.str());
    }
    bool append(const std::string &record) {
        if (record.size() > budget_-128-text_.size()) { truncated_ = true; return false; }
        text_ += record; return true;
    }
    std::string finish(size_t omitted_stages = 0) {
        if (truncated_) text_ += "description_truncated omitted_stages " + std::to_string(omitted_stages) + "\n";
        return std::move(text_);
    }
private:
    size_t budget_; bool truncated_ = false; std::string text_;
};
std::string display_field(const std::string &value) {
    // Printable ASCII with byte escapes also makes embedded NUL, control bytes
    // and a clipped multibyte path unambiguous and safe for the PG text boundary.
    static constexpr char hex[] = "0123456789abcdef";
    std::string text="\""; size_t consumed=0;
    for (unsigned char c:value) {
        const size_t bytes=(c<32 || c>=127)?4:(c=='"' || c=='\\')?2:1;
        if (text.size()+bytes>256) break;
        if(c<32 || c>=127) {text+="\\x";text+=hex[c>>4];text+=hex[c&15];}
        else {if(c=='"' || c=='\\')text+='\\';text+=char(c);}
        ++consumed;
    }
    text+='"'; if(consumed<value.size())text+=" [field_truncated]"; return text;
}
std::string display_keys(const std::vector<uint32_t> &keys) {
    std::ostringstream out; const auto count=std::min<size_t>(8,keys.size());
    for(size_t i=0;i<count;++i)out << (i?",":"") << keys[i];
    if(keys.size()>count)out << " keys_omitted " << keys.size()-count;
    return out.str();
}
uint32_t display_protocol(const PlanStage &stage,const ExecutionPlanSnapshot *definition) {
    uint32_t protocol=0; std::map<uint32_t,std::shared_ptr<const StageTaskBase>> bases;
    for(const auto &task:stage.tasks) {
        auto &base=bases[task.native_variant];
        if(!base)base=definition?definition->task_base(stage.id,task.native_variant):std::make_shared<const StageTaskBase>(stage,task.native_variant);
        protocol=std::max(protocol,required_task_protocol(base->bind(task,{"explain",stage.id,task.id,0},"/explain")));
    }
    return protocol;
}
std::string task_preview(uint32_t stage,const PlanTask &task) {
    PlanText text(2048);
    text.line("task_detail stage_id ",stage," task_id ",task.id," input_records ",task.inputs.size()," output_ports ",task.output_ports.size());
    if(task.native_variant)text.line("native_variant ",task.native_variant);
    if(task.partition_id)text.line("logical_partition ",*task.partition_id);
    size_t ports=0;
    for(const auto &port:task.input_ports) {
        if(ports++==8)break;
        if(!text.line("read_port ",port.port," kind ",unsigned(port.kind)," exchange ",port.exchange," input_records ",port.inputs.size()))break;
        size_t inputs=0;
        for(auto index:port.inputs) {
            if(inputs++==4)break;
            const auto &input=task.inputs.at(index);bool written;
            if(input.producer) {
                const auto &ref=*input.producer;
                written=text.line("producer ",ref.stage_id,' ',ref.task_id,' ',ref.port,' ',ref.partition);
            } else if (input.cache) {
                written=text.line("cache ",input.cache->generation,' ',input.cache->partition);
            } else written=input.empty?text.line("empty_source"):text.line("source ",display_field(input.uri));
            if(!written)break;
            if(input.shuffle)text.line("shared_shuffle maps ",input.shuffle->map_begin,' ',input.shuffle->map_end,
                " buckets ",input.producer->partition,' ',input.shuffle->bucket_end);
            if(input.range)text.line("rows ",input.range->begin,' ',input.range->end);
        }
        if(port.inputs.size()>4)text.line("input_details_omitted ",port.inputs.size()-4);
    }
    if(task.input_ports.size()>8)text.line("input_ports_omitted ",task.input_ports.size()-8);
    ports=0;
    for(const auto &port:task.output_ports) {
        if(ports++==8)break;
        if(!text.line("output_port ",port.port," layout ",unsigned(port.layout)," buckets ",port.buckets,
            " partition ",port.partition," key_field ",port.single_key()," keys ",display_keys(port.key_fields)))break;
    }
    if(task.output_ports.size()>8)text.line("output_ports_omitted ",task.output_ports.size()-8);
    return text.finish();
}
} // namespace
static std::string describe_plan_impl(const ExecutionPlan &plan,const std::vector<uint32_t> &order,
    const ExecutionPlanSnapshot *definition,size_t max_bytes) {
    PlanText text(max_bytes);size_t total_tasks=0;
    for(const auto &stage:plan.stages)total_tasks+=stage.tasks.size();
    text.line("LEMO_PLAN 1");text.line("partitions ",plan.partition_count);text.line("rule duckdb_hash_2_0_0");
    text.line("result_stage ",plan.result_stage);text.line("summary stages ",plan.stages.size()," tasks ",total_tasks);
    if(!plan.strategy_reason.empty())text.line("strategy ",display_field(plan.strategy_reason));
    for(size_t i=0;i<std::min<size_t>(16,plan.snapshots.size());++i) {
        const auto &source=plan.snapshots[i];
        text.line("source_snapshot ",display_field(source.table_id),' ',source.catalog_revision,' ',source.snapshot_id,' ',display_field(source.metadata_uri));
    }
    if(plan.snapshots.size()>16)text.line("source_snapshots_omitted ",plan.snapshots.size()-16);
    text.line("result_sql \"SELECT * FROM input\"");
    std::map<uint32_t,const PlanStage *> stages;for(const auto &stage:plan.stages)stages.emplace(stage.id,&stage);
    size_t shown_stages=0;
    for(auto id:order) {
        const auto &stage=*stages.at(id);
        if(!text.line("stage ",id,stage.native_fragment?" native_fragment":""))break;
        if(stage.native_fragment) {
            text.line("format ",stage.native_fragment->format_version," scope ",unsigned(stage.native_fragment->partitioning.scope));
            text.line("required_task_protocol ",display_protocol(stage,definition));
            if (stage.native_fragment->window && !stage.native_fragment->rank)
                text.line("window scope ",unsigned(stage.native_fragment->partitioning.scope));
        }
        uint64_t records=0,shared=0,logical=0,outputs=0;uint32_t first=UINT32_MAX,last=0;
        // Aggregate shared descriptors, never expand their map/bucket product.
        using InputKey=std::tuple<uint32_t,PartitionReadKind,uint32_t,uint32_t,uint32_t,std::optional<uint32_t>>;
        struct Read {uint64_t records=0,shared=0,sources=0,empty=0;uint32_t map_begin=UINT32_MAX,map_end=0,bucket_begin=UINT32_MAX,bucket_end=0;};
        std::map<InputKey,Read> reads;size_t omitted_reads=0,omitted_outputs=0;
        using OutputKey=std::tuple<uint32_t,OutputLayout,uint32_t,uint32_t,std::vector<uint32_t>>;
        std::map<OutputKey,size_t> layouts;
        for(const auto &task:stage.tasks) {
            first=std::min(first,task.id);last=std::max(last,task.id);records+=task.inputs.size();
            for(const auto &input:task.inputs)if(input.shuffle) {
                ++shared;logical+=uint64_t(input.shuffle->map_end-input.shuffle->map_begin)*(input.shuffle->bucket_end-input.producer->partition);
            }
            for(const auto &port:task.input_ports)for(auto index:port.inputs) {
                const auto &input=task.inputs.at(index);const auto &ref=input.producer;
                InputKey key{port.port,port.kind,port.exchange,ref?ref->stage_id:0,ref?ref->port:0,port.read_group};
                auto it=reads.find(key);if(it==reads.end()) {
                    if(reads.size()==64){++omitted_reads;continue;}it=reads.emplace(std::move(key),Read{}).first;
                }
                auto &read=it->second;++read.records;read.sources+=!input.uri.empty();read.empty+=input.empty;
                if(input.shuffle) {
                    ++read.shared;read.map_begin=std::min(read.map_begin,input.shuffle->map_begin);read.map_end=std::max(read.map_end,input.shuffle->map_end);
                    read.bucket_begin=std::min(read.bucket_begin,ref->partition);read.bucket_end=std::max(read.bucket_end,input.shuffle->bucket_end);
                }
            }
            for(const auto &port:task.output_ports) {
                outputs+=partitioned_output(port.layout)?port.buckets:1;
                OutputKey key{port.port,port.layout,port.buckets,port.partition,port.key_fields};auto it=layouts.find(key);
                if(it==layouts.end()) {if(layouts.size()==64){++omitted_outputs;continue;}it=layouts.emplace(std::move(key),0).first;}
                ++it->second;
            }
        }
        text.line("task_count ",stage.tasks.size());
        text.line("task_id_envelope ",first,' ',last," input_records ",records," shared_reads ",shared," logical_shuffle_blocks ",logical," output_blocks ",outputs);
        for(const auto &entry:reads) {
            const auto &[port,kind,exchange,parent,output,group]=entry.first;const auto &read=entry.second;
            text.line("input_summary port ",port," kind ",unsigned(kind)," exchange ",exchange," producer_stage_id ",parent," output_port ",output,
                " records ",read.records," shared_reads ",read.shared," source_records ",read.sources," empty_records ",read.empty,
                group?" dependency_group ":"",group?std::to_string(*group):"");
            if(read.shared)text.line("shared_read_envelope port ",port," maps ",read.map_begin,' ',read.map_end," buckets ",read.bucket_begin,' ',read.bucket_end);
        }
        if(omitted_reads)text.line("input_summary_records_omitted ",omitted_reads);
        size_t exchanges=0;
        for(const auto &exchange:stage.exchanges) {
            if(exchanges++==64)break;
            text.line("exchange ",exchange.id," output_port ",exchange.port," kind ",unsigned(exchange.kind)," buckets ",exchange.buckets,
                " key_field ",exchange.single_key()," keys ",display_keys(exchange.key_fields));
        }
        if(stage.exchanges.size()>64)text.line("exchanges_omitted ",stage.exchanges.size()-64);
        for(const auto &entry:layouts) {
            const auto &[port,layout,buckets,partition,keys]=entry.first;
            text.line("output_summary port ",port," layout ",unsigned(layout)," buckets ",buckets," partition ",partition," task_occurrences ",entry.second," keys ",display_keys(keys));
        }
        if(omitted_outputs)text.line("output_summary_records_omitted ",omitted_outputs);
        if(stage.table_output)text.line("table_output port ",stage.table_output->port," schema_fields ",stage.table_output->schema.size());
        if(stage.native_fragment && stage.native_fragment->topn) {
            const auto &topn=*stage.native_fragment->topn;
            text.line("topn ",topn.role==NativeTopNRole::Local?"local":"global"," limit ",topn.limit," offset ",topn.offset);
        }
        if (stage.native_fragment && is_native_region(*stage.native_fragment)) {
            const auto computation = definition ? definition->task_base(stage.id,0)->computation() : checked_stage_computation(stage,0);
            size_t shown = 0, windows = 0, fragments = 0;
            for (const auto &node : computation->region()->nodes) {
                if (fragments++ < 16) text.line("region_fragment node ", node.identity, " format ", node.fragment.format_version);
                else if (fragments == 17) text.line("region_fragments_omitted");
                if (node.fragment.window && !node.fragment.rank) {
                    if (windows<16) text.line("region_window node ",node.identity,
                        " scope ",unsigned(node.fragment.partitioning.scope));
                    else if (windows==16) text.line("region_windows_omitted");
                    ++windows;
                }
                if (!node.fragment.topn) continue;
                if (shown>=16) {
                    if (shown++==16) text.line("region_topn_omitted");
                    continue;
                }
                ++shown;
                const auto &topn = *node.fragment.topn;
                text.line("region_topn node ",node.identity,' ',topn.role==NativeTopNRole::Local?"local":"global",
                    " limit ",topn.limit," offset ",topn.offset);
            }
        }
        for(size_t i=0;i<std::min<size_t>(64,stage.shuffle_reads.size());++i) {
            const auto &read=stage.shuffle_reads[i];
            text.line("shuffle_read_group ",read.id," revision ",read.revision," buckets ",read.buckets," tasks ",read.tasks.size()," boundaries ",read.boundaries.size());
        }
        if(stage.shuffle_reads.size()>64)text.line("shuffle_read_groups_omitted ",stage.shuffle_reads.size()-64);
        if(stage.native_fragment && stage.shuffle_reads.empty()) {
            const auto analysis=definition?definition->shuffle_read_analysis(stage.id):analyze_physical_shuffle_reads(plan,stage);
            std::set<std::string> reasons;
            for(const auto &entry:analysis.skipped)if(reasons.size()<8)reasons.insert(entry.second);
            for(const auto &reason:reasons)text.line("shuffle_read_skipped ",display_field(reason));
            if(analysis.skipped.size()>8)text.line("shuffle_read_skip_records_not_expanded ",analysis.skipped.size());
        }
        ++shown_stages;
    }
    // Stage/Exchange summaries have priority over task examples.
    text.line("task_details limit 16 per_stage 2 byte_limit 16384");
    size_t details=0,detail_bytes=0;bool detail_full=false;
    for(auto id:order) {
        if(details==16 || detail_full)break;
        const auto &stage=*stages.at(id);
        for(size_t i=0;i<std::min<size_t>(2,stage.tasks.size()) && details<16;++i) {
            auto detail=task_preview(id,stage.tasks[i]);
            if(detail.size()>16384-detail_bytes || !text.append(detail)){detail_full=true;break;}
            detail_bytes+=detail.size();++details;
        }
    }
    text.line("task_details shown ",details," omitted ",total_tasks-details);
    return text.finish(order.size()-shown_stages);
}

std::string describe_plan(const ExecutionPlan &plan,size_t max_bytes) {
    return describe_plan_impl(plan,validate_plan(plan),nullptr,max_bytes);
}
std::string describe_plan(const ExecutionPlanSnapshot &plan,size_t max_bytes) {
    return describe_plan_impl(plan.plan(),plan.topological_order(),&plan,max_bytes);
}
} // namespace lemo
