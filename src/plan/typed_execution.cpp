#include "cspark/plan/plan.hpp"
#include "cspark/plan/partition_keys.hpp"
#include <algorithm>
#include <array>
#include <functional>
#include <map>
#include <set>
#include <tuple>
#include <stdexcept>

namespace cspark {
namespace {
void require(bool ok, const char *message) {
    if (!ok) throw std::invalid_argument(std::string("typed execution plan: ") + message);
}
using Block = std::tuple<uint32_t, uint32_t, uint32_t>; // Task, port, partition.
std::set<Block> blocks(const PlanStage &stage, uint32_t port) {
    std::set<Block> result;
    for (const auto &task : stage.tasks) {
        auto output = std::find_if(task.output_ports.begin(), task.output_ports.end(), [&](const auto &o) { return o.port == port; });
        require(output != task.output_ports.end(), "missing producer port layout");
        if (partitioned_output(output->layout))
            for (uint32_t i = 0; i < output->buckets; ++i) result.emplace(task.id, port, i);
        else result.emplace(task.id, port, output->partition);
    }
    return result;
}
void validate_skew_reads(const ExecutionPlan &plan, const PlanStage &stage) {
    const bool paired = std::any_of(stage.tasks.front().input_ports.begin(), stage.tasks.front().input_ports.end(), [](const auto &p) {
        return p.kind == PartitionReadKind::SkewPairLeft || p.kind == PartitionReadKind::SkewPairRight;
    });
    const bool native = stage.native_fragment.has_value();
    std::array<uint32_t, 2> ports{}, key_fields{};
    std::array<DataType, 2> key_types{};
    if (native) {
        const auto &fragment = *stage.native_fragment;
        require(fragment.partitioning.scope == NativePartitionScope::SkewJoin &&
                fragment.partitioning.keys.size() == 2 && stage.id == plan.result_stage && stage.exchanges.empty(),
                "invalid native skew Join scope");
        for (uint32_t side = 0; side < 2; ++side) {
            const auto &key = fragment.partitioning.keys[side];
            ports[side] = key.port; key_fields[side] = key.field;
            const auto source = std::find_if(fragment.sources.begin(), fragment.sources.end(),
                [&](const auto &value) { return value.port == key.port; });
            require(source != fragment.sources.end(), "native skew source missing");
            const auto field = std::find_if(source->schema.begin(), source->schema.end(),
                [&](const auto &value) { return value.id == key.field; });
            require(field != source->schema.end(), "native skew key missing");
            key_types[side] = field->type;
        }
        require(ports[0] != ports[1], "native skew source roles overlap");
    } else {
        require((paired || (stage.id == plan.result_stage && stage.exchanges.empty())) && stage.local_plan->outputs.size() == 1 &&
                stage.local_plan->inputs.size() == 2, "invalid skew Join scope");
        const LocalPlanNode *join = nullptr;
        for (const auto &node : stage.local_plan->nodes) {
            require(node.kind != LocalNodeKind::LeftMarkJoin && node.kind != LocalNodeKind::LeftSemiJoin && node.kind != LocalNodeKind::Aggregate && node.kind != LocalNodeKind::ScalarSubquery && node.kind != LocalNodeKind::GroupingSets && node.kind != LocalNodeKind::UnionAll && node.kind!=LocalNodeKind::Intersect && node.kind!=LocalNodeKind::IntersectAll && node.kind!=LocalNodeKind::Except && node.kind!=LocalNodeKind::ExceptAll && !is_window_node(node.kind), "skew Join requires separate aggregation proof");
            if (node.kind == LocalNodeKind::InnerJoin) { require(!join, "multiple skew Joins"); join = &node; }
        }
        require(join && join->predicate && (*join->predicate)->kind == ExpressionKind::Compare &&
                (*join->predicate)->name == "=", "skew reads require an equi Join");
        const auto &keys = (*join->predicate)->children;
        require(keys.size() == 2 && keys[0]->kind == ExpressionKind::Column && keys[1]->kind == ExpressionKind::Column &&
                keys[0]->relation_id != keys[1]->relation_id, "invalid skew Join keys");
        for (uint32_t side = 0; side < 2; ++side) {
            auto child = join->children[side];
            while (true) {
                const auto node = std::find_if(stage.local_plan->nodes.begin(), stage.local_plan->nodes.end(),
                    [&](const auto &value) { return value.id == child; });
                if (node->kind == LocalNodeKind::Input) { ports[side] = node->input_port; break; }
                require(node->kind == LocalNodeKind::Filter, "skew input must preserve hash keys");
                child = node->children[0];
            }
            const auto &key = keys[0]->relation_id == side ? keys[0] : keys[1];
            require(key->relation_id == side, "skew Join key side mismatch");
            key_fields[side] = key->column_id; key_types[side] = key->type;
        }
    }
    uint32_t bucket_count = 0;
    std::map<uint32_t, std::set<Block>> build_buckets;
    for (uint32_t side = 0; side < 2; ++side) {
        const auto &first = stage.tasks.front();
        const auto read = std::find_if(first.input_ports.begin(), first.input_ports.end(), [&](const auto &p) { return p.port == ports[side]; });
        require(read != first.input_ports.end() && !read->inputs.empty(), "missing skew Join read");
        const auto &ref = *first.inputs[read->inputs[0]].producer;
        const auto parent = std::find_if(plan.stages.begin(), plan.stages.end(), [&](const auto &s) { return s.id == ref.stage_id; });
        const auto exchange = std::find_if(parent->exchanges.begin(), parent->exchanges.end(), [&](const auto &e) { return e.id == read->exchange; });
        require(exchange != parent->exchanges.end() && exchange->kind == ExchangeKind::Hash &&
                (!side || exchange->buckets == bucket_count), "skew Join bucket domain mismatch");
        bucket_count = exchange->buckets;
        require(key_fields[side] == exchange->key_field && key_types[0] == key_types[1],
                "skew Join key differs from exchange");
        if (side) for (const auto &block : blocks(*parent, ref.port)) build_buckets[std::get<2>(block)].insert(block);
    }
    std::map<std::set<Block>, std::set<Block>> pair_groups;
    std::map<Block, const std::set<Block> *> left_owners;
    for (const auto &task : stage.tasks) {
        require(task.input_ports.size() == 2 && task.output_ports.size() == 1 && ((paired && !native) || task.output_ports[0].layout == OutputLayout::Single) &&
                (task.output_ports[0].layout != OutputLayout::Single || task.output_ports[0].partition == 0), "invalid skew Join task shape");
        std::optional<uint32_t> bucket;
        std::array<std::set<Block>, 2> parts;
        for (uint32_t side = 0; side < 2; ++side) {
            const auto read = std::find_if(task.input_ports.begin(), task.input_ports.end(), [&](const auto &p) { return p.port == ports[side]; });
            require(read != task.input_ports.end() && read->kind == (paired ? (side ? PartitionReadKind::SkewPairRight : PartitionReadKind::SkewPairLeft) :
                    (side ? PartitionReadKind::SkewBuild : PartitionReadKind::SkewProbe)) &&
                    !read->inputs.empty(), "skew Join read role mismatch");
            auto &selected = parts[side];
            for (auto index : read->inputs) {
                const auto &ref = *task.inputs[index].producer;
                require(!bucket || *bucket == ref.partition, "skew task mixes buckets"); bucket = ref.partition;
                selected.emplace(ref.task_id, ref.port, ref.partition);
            }
            if (side && !paired) require(selected == build_buckets.at(*bucket), "skew build does not replicate its complete bucket");
        }
        if (paired) {
            auto group = pair_groups.emplace(parts[0], std::set<Block>{}).first;
            for (const auto &block : parts[0]) {
                const auto owner = left_owners.emplace(block, &group->first);
                require(owner.second || owner.first->second == &group->first, "overlapping distinct skew left groups");
            }
            for (const auto &block : parts[1])
                require(group->second.insert(block).second, "repeated skew block pair");
        }
    }
    for (const auto &group : pair_groups)
        require(group.second == build_buckets.at(std::get<2>(*group.first.begin())), "incomplete skew block-pair coverage");
}

}
const Schema &table_output_schema(const PlanStage &stage) {
    require(is_table_output(stage), "not a table output stage");
    return stage.table_output->schema;
}
void validate_output_action(const ExecutionPlan &plan, bool table_files) {
    validate_plan(plan);
    const auto sink = std::find_if(plan.stages.begin(),plan.stages.end(),[&](const auto &s){ return s.id == plan.result_stage; });
    require(sink != plan.stages.end() && is_table_output(*sink) == table_files, "output action does not match plan");
    for (const auto &stage : plan.stages)
        require(!is_table_output(stage) || (table_files && stage.id == plan.result_stage), "nonterminal table output");
    require(!table_files || plan.result_sql == "SELECT * FROM input", "table output cannot compute result SQL");
}
const Schema &stage_output_schema(const PlanStage &stage, uint32_t port) {
    if (stage.native_fragment) { require(port == 0, "unknown native output port"); return stage.native_fragment->output_schema; }
    require(stage.local_plan.has_value(), "missing local plan");
    const auto &plan = *stage.local_plan;
    auto output = std::find_if(plan.outputs.begin(), plan.outputs.end(), [&](const auto &o) { return o.id == port; });
    require(output != plan.outputs.end(), "unknown stage output port");
    auto node = std::find_if(plan.nodes.begin(), plan.nodes.end(), [&](const auto &n) { return n.id == output->node; });
    require(node != plan.nodes.end(), "missing output node"); return node->schema;
}
TaskSpec plan_task_spec(const ExecutionPlan &, const PlanStage &stage, const PlanTask &task,
    const TaskIdentity &identity, const std::filesystem::path &directory) {
    TaskSpec spec; spec.identity = identity; spec.operation = stage.operation; spec.output_directory = directory;
    if (stage.operation == TaskOperation::LocalPlan) {
        spec.local_plan = task.local_plan ? task.local_plan : stage.local_plan; spec.output_ports = task.output_ports;
        if (stage.native_fragment) spec.native_fragment = plan_native_fragment(stage, task);
        spec.table_output = stage.table_output;
        for (const auto &port : task.input_ports) spec.input_ports.push_back({port.port, port.inputs});
    }
    for (size_t i = 0; i < task.inputs.size(); ++i) {
        const auto &input = task.inputs[i];
        if (input.empty || !input.uri.empty()) spec.inputs.push_back({{}, 0, input.uri, input.empty});
        else spec.inputs.push_back({input.producer ? directory / ("input-" + std::to_string(i)) : input.file, 0});
        spec.inputs.back().range = input.range;
    }
    return spec;
}
std::vector<uint32_t> validate_typed_execution_plan(const ExecutionPlan &plan) {
    require(!plan.stages.empty() && plan.stages.size() <= 10000, "invalid stage count");
    require(plan.result_sql == "SELECT * FROM input", "typed result collection cannot compute SQL");
    const bool native = std::any_of(plan.stages.begin(), plan.stages.end(), [](const auto &s) { return s.native_fragment.has_value(); });
    if (native) require(std::all_of(plan.stages.begin(), plan.stages.end(), [](const auto &s) {
        return s.native_fragment && !s.local_plan;
    }), "native Stage graph cannot mix local computation");
    std::map<uint32_t, const PlanStage *> stages;
    std::map<uint32_t, std::pair<uint32_t, const PlanExchange *>> exchanges;
    std::map<std::pair<uint32_t,uint32_t>, const PlanTask *> tasks;
    uint64_t total_blocks = 0, total_inputs = 0;
    for (const auto &stage : plan.stages) {
        require(stage.operation == TaskOperation::LocalPlan && (stage.local_plan.has_value() || stage.native_fragment.has_value()), "missing or unsupported Stage computation");
        if (stage.table_output) {
            require(stage.id == plan.result_stage && stage.exchanges.empty() && plan.result_port == stage.table_output->port,
                "table output must be a terminal result port");
            if(stage.native_fragment) {
                const auto &source=stage.native_fragment->output_schema;const auto &target=stage.table_output->schema;
                validate_schema(target);
                require(stage.table_output->port==0 && source.size()==target.size(),"native table output width/port mismatch");
                for(size_t i=0;i<target.size();++i)
                    require(source[i].type==target[i].type && target[i].id<=INT32_MAX,"native table output target type/field ID mismatch");
                for(const auto &task:stage.tasks)
                    require(task.output_ports.size()==1 && task.output_ports[0].port==0 && task.output_ports[0].layout==OutputLayout::Single,"native table output requires one complete file per task");
            }
        }
        if (stage.native_fragment) {
            require((stage.native_fragment->format_version == 2 || stage.native_fragment->format_version == 3 ||
                stage.native_fragment->format_version == 4 || stage.native_fragment->format_version == 5 || stage.native_fragment->format_version == 6 || stage.native_fragment->format_version == 7 || stage.native_fragment->format_version == 8 || stage.native_fragment->format_version == 9 || stage.native_fragment->format_version == 10 || stage.native_fragment->format_version == 11 || stage.native_fragment->format_version == 12 || stage.native_fragment->format_version == 13 || stage.native_fragment->format_version == 14 || stage.native_fragment->format_version == 15 || stage.native_fragment->format_version == 16 || stage.native_fragment->format_version == 17 || stage.native_fragment->format_version == 18 || stage.native_fragment->format_version == 19 || stage.native_fragment->format_version == 20 || stage.native_fragment->format_version == 21 || stage.native_fragment->format_version == 22 || stage.native_fragment->format_version == 23 || stage.native_fragment->format_version == 24), "native Stage requires format 2 through 24");
            validate_native_task_fragment(*stage.native_fragment);
            if (stage.native_fragment->partitioning.scope == NativePartitionScope::Single)
                require(stage.tasks.size() == 1, "native global operator requires one complete Task");
        } else validate_local_plan(*stage.local_plan);
        if (stage.physical_read) {
            const auto &read = *stage.physical_read;
            require(read.plan && read.node && read.revision <= 1 && read.buckets > 1 && read.buckets <= 4096 &&
                read.boundaries.size() == stage.tasks.size() + 1 && read.boundaries.front() == 0 &&
                read.boundaries.back() == read.buckets && stage.native_fragment && stage.exchanges.empty(),
                "invalid physical Shuffle-read revision");
            const auto &fragment = *stage.native_fragment;
            require(fragment.sources.size() == 1 &&
                (fragment.partitioning.scope == NativePartitionScope::RowLocal || fragment.partitioning.scope == NativePartitionScope::HashAggregate),
                "unsupported physical coalesce computation");
            for (size_t i = 0; i < stage.tasks.size(); ++i) {
                const auto &task = stage.tasks[i];
                require(read.boundaries[i] < read.boundaries[i + 1] && task.id == read.boundaries[i] &&
                    (read.revision || read.boundaries[i + 1] == read.boundaries[i] + 1) &&
                    task.input_ports.size() == 1 && task.input_ports[0].kind == PartitionReadKind::Shuffle &&
                    !task.input_ports[0].read_group && task.output_ports.size() == 1 && task.output_ports[0].layout == OutputLayout::Single,
                    "physical Shuffle-read domain differs from Task");
                std::set<uint32_t> buckets;
                for (const auto &input : task.inputs) {
                    require(input.producer && input.producer->partition >= read.boundaries[i] &&
                        input.producer->partition < read.boundaries[i + 1], "physical read outside selected bucket interval");
                    buckets.insert(input.producer->partition);
                }
                require(buckets.size() == read.boundaries[i + 1] - read.boundaries[i], "incomplete physical bucket interval");
            }
        }
        if (stage.local_plan) for(const auto &node:stage.local_plan->nodes)if(operator_contract(node.kind).scope==OperatorScope::Global)
            require(stage.tasks.size()==1,"global operator requires one complete Task");
        require(stages.emplace(stage.id, &stage).second && !stage.tasks.empty() && stage.tasks.size() <= 10000, "duplicate stage/invalid tasks");
        for (const auto &exchange : stage.exchanges) {
            require(exchanges.emplace(exchange.id, std::make_pair(stage.id, &exchange)).second, "duplicate exchange ID");
            stage_output_schema(stage, exchange.port);
            require(partitioned_exchange(exchange.kind) || exchange.kind == ExchangeKind::Broadcast || exchange.kind == ExchangeKind::Gather, "unknown exchange kind");
            require(exchange.buckets > 0 && exchange.buckets <= 10000, "invalid exchange layout");
            require(partitioned_exchange(exchange.kind) || (!exchange.key_field && exchange.buckets == 1), "non-hash exchange layout");
        }
        require(stage.native_fragment || stage.native_variants.empty(), "native variants require a native Stage");
        require(stage.native_variants.size() <= 128 && (stage.native_variants.empty() || !stage.physical_read),
            "variant Stage cannot use a single AQE read revision");
        for (const auto &variant : stage.native_variants) {
            validate_native_task_fragment(variant);
            require(variant.output_schema == stage.native_fragment->output_schema &&
                variant.partitioning.scope != NativePartitionScope::Single,
                "native variant changes output or complete-domain task scope");
        }
        for (const auto &task : stage.tasks) {
            require(task.native_variant <= stage.native_variants.size() &&
                (!task.native_variant || stage.native_fragment.has_value()), "unknown native Task variant");
            require(!task.partition_id || stage.native_fragment.has_value(), "logical native partition on legacy Stage");
            require(!stage.native_fragment || !task.local_plan, "native task cannot override computation");
            require(tasks.emplace(std::make_pair(stage.id,task.id), &task).second, "duplicate task");
            validate_task_spec(plan_task_spec(plan,stage,task,{"validate",stage.id,task.id,0},"/validate"));
            if(stage.local_plan && std::any_of(stage.local_plan->nodes.begin(),stage.local_plan->nodes.end(),[](const auto &n){return n.kind==LocalNodeKind::PartitionSort;}) && task.local_plan)
                require(encode_local_plan(*task.local_plan)==encode_local_plan(*stage.local_plan),"Range Tasks cannot change their canonical sort fragment");
            if(task.local_plan) {
                const auto &fragment=*task.local_plan;
                for(const auto &node:fragment.nodes)if(operator_contract(node.kind).scope==OperatorScope::Global)
                    require(stage.tasks.size()==1,"task fragment global operator requires one complete Task");
                require(fragment.outputs.size()==stage.local_plan->outputs.size(),"task fragment output count");
                for(const auto &output:fragment.outputs) {
                    auto contract=std::find_if(stage.local_plan->outputs.begin(),stage.local_plan->outputs.end(),[&](const auto &o){return o.id==output.id;});
                    require(contract!=stage.local_plan->outputs.end() && contract->required==output.required,"task fragment output requirement");
                    auto node=std::find_if(fragment.nodes.begin(),fragment.nodes.end(),[&](const auto &n){return n.id==output.node;});
                    require(node!=fragment.nodes.end() && node->schema==stage_output_schema(stage,output.id),"task fragment output Schema");
                }
            }
            total_inputs += task.inputs.size();
            for (const auto &output : task.output_ports) total_blocks += partitioned_output(output.layout) ? output.buckets : 1;
            require(total_blocks <= 100000 && total_inputs <= 100000, "physical graph metadata limit");
            std::set<uint32_t> output_exchanges;
            for (const auto &exchange : stage.exchanges) {
                require(output_exchanges.insert(exchange.port).second, "multiple exchanges on one output port");
                auto output = std::find_if(task.output_ports.begin(),task.output_ports.end(),[&](const auto &o) { return o.port == exchange.port; });
                require(output != task.output_ports.end(), "exchange has no output contract");
                if (partitioned_exchange(exchange.kind))
                    require(partitioned_output(output->layout) && output->layout==(exchange.kind==ExchangeKind::Range?OutputLayout::Range:OutputLayout::Hash) && output->buckets == exchange.buckets && output->key_field == exchange.key_field, "exchange/task layout mismatch");
                else require(output->layout == OutputLayout::Single && !output->partition, "broadcast/gather block layout mismatch");
            }
            for (const auto &output : task.output_ports)
                require(!partitioned_output(output.layout) || output_exchanges.count(output.port), "hash layout lacks exchange identity");
        }
    }
    require(stages.count(plan.result_stage), "missing result stage");
    std::map<std::pair<uint32_t,uint32_t>,std::set<Block>> emitted_blocks;
    const auto emitted = [&](uint32_t stage,uint32_t port) -> const std::set<Block> & {
        auto key = std::make_pair(stage,port);
        auto found = emitted_blocks.find(key);
        if (found == emitted_blocks.end()) found = emitted_blocks.emplace(key,blocks(*stages.at(stage),port)).first;
        return found->second;
    };
    std::map<std::pair<uint32_t,uint32_t>,bool> complete_tasks;
    const auto complete_partition_reads = [&](const PlanStage &stage, const PlanTask &task) {
        const auto key = std::make_pair(stage.id,task.id);
        const auto known = complete_tasks.find(key);
        if (known != complete_tasks.end()) return known->second;
        const bool complete = [&] {
            if (stage.tasks.size() == 1)
                return std::all_of(task.input_ports.begin(),task.input_ports.end(),[](const auto &port) {
                    return port.kind == PartitionReadKind::Source || port.kind == PartitionReadKind::Gather ||
                        port.kind == PartitionReadKind::Narrow;
                });
            // Union concatenates parent partitions. A branch with one complete
            // input stays complete even when its Task now shares a larger Stage.
            if (!task.partition_id || task.input_ports.empty()) return false;
            for (const auto &port : task.input_ports) {
                if (!port.read_group || port.inputs.empty() ||
                    (port.kind != PartitionReadKind::Narrow && port.kind != PartitionReadKind::Gather)) return false;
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
        }();
        complete_tasks.emplace(key,complete);
        return complete;
    };
    if (native) {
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
                require(stage.exchanges.empty() && stage.tasks.size()==1 && stage.tasks[0].input_ports.size()==1,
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
        std::function<NativeLayout(const PlanTask &,uint32_t,uint32_t,unsigned)> native_layout;
        native_layout=[&](const PlanTask &task,uint32_t port_id,uint32_t field,unsigned depth)->NativeLayout {
            require(depth<256,"native Hash lineage depth limit");
            const auto port=std::find_if(task.input_ports.begin(),task.input_ports.end(),[&](const auto &p){return p.port==port_id;});
            require(port!=task.input_ports.end() && !port->inputs.empty(),
                "native Hash lineage missing/grouped read");
            if(port->kind==PartitionReadKind::Shuffle) {
                const auto exchange=exchanges.find(port->exchange);
                require(exchange!=exchanges.end() && exchange->second.second->kind==ExchangeKind::Hash &&
                    exchange->second.second->key_field==field,"native keyed operator hash key mismatch");
                NativeLayout result{exchange->second.second->buckets,{}};
                for(auto index:port->inputs) {
                    const auto &ref=task.inputs.at(index).producer;
                    require(ref.has_value(),"native Hash lineage requires producer");
                    result.second.insert(ref->partition);
                }
                return result;
            }
            require(port->kind==PartitionReadKind::Narrow && !port->exchange,
                "native keyed operator requires Shuffle or proved Narrow reads");
            std::optional<NativeLayout> result;
            for(auto index:port->inputs) {
                const auto &ref=task.inputs.at(index).producer;
                require(ref.has_value() && ref->port==0,"native Hash lineage requires native producer");
                const auto *parent=stages.at(ref->stage_id);
                const auto &fragment=plan_native_fragment(*parent,*tasks.at({ref->stage_id,ref->task_id}));
                const auto lineage=std::find_if(fragment.output_lineage.begin(),fragment.output_lineage.end(),
                    [&](const auto &value){return value.output==field;});
                require(lineage!=fragment.output_lineage.end(),"native Hash lineage output is unproved");
                const auto actual=native_layout(*tasks.at({ref->stage_id,ref->task_id}),
                    lineage->source.port,lineage->source.field,depth+1);
                require(actual.second==std::set<uint32_t>{tasks.at({ref->stage_id,ref->task_id})->partition_id.value_or(ref->task_id)},
                    "native Narrow producer changed logical bucket identity");
                require(!result || *result==actual,"native Narrow read mixed bucket ownership");
                result=actual;
            }
            return *result;
        };

        for (const auto &stage : plan.stages) {
            std::optional<std::tuple<uint32_t,uint32_t,uint32_t,uint32_t>> grouped_domain;
            std::set<uint32_t> grouped_buckets;
            for (const auto &exchange : stage.exchanges)
                require(exchange.kind == ExchangeKind::Hash || exchange.kind == ExchangeKind::Gather || exchange.kind == ExchangeKind::Broadcast || (exchange.kind==ExchangeKind::Range && stage.native_fragment->range && stage.native_fragment->range->role==NativeRangeRole::Route),
                    "unsupported native exchange kind");
            for (const auto &task : stage.tasks) {
                const auto &contract = plan_native_fragment(stage, task).partitioning;
                if(plan_native_fragment(stage, task).range)continue; // Dedicated Range lineage/domain proof below.
                if (contract.scope == NativePartitionScope::SkewJoin) {
                    require(task.input_ports.size() == 2 && std::all_of(task.input_ports.begin(), task.input_ports.end(), [](const auto &port) {
                        return port.kind == PartitionReadKind::SkewProbe || port.kind == PartitionReadKind::SkewBuild ||
                            port.kind == PartitionReadKind::SkewPairLeft || port.kind == PartitionReadKind::SkewPairRight;
                    }), "native skew requires explicit subset reads");
                    continue; // The complete subset/pair proof runs after common producer validation.
                }
                if((contract.scope==NativePartitionScope::MapPipeline || contract.scope==NativePartitionScope::BroadcastJoin || contract.scope==NativePartitionScope::PartitionedNestedLoopJoin)) {
                    require(contract.scope == NativePartitionScope::MapPipeline ? task.input_ports.size() == contract.build_ports.size() + 1 : contract.broadcast && task.input_ports.size()==2,"native Broadcast consumer input shape");
                    for(const auto &port:task.input_ports) {
                        const bool build=native_build_port(contract,port.port),probe=native_probe_port(contract,port.port);
                        require((build && port.kind==PartitionReadKind::Broadcast) || (probe && ((contract.scope==NativePartitionScope::MapPipeline && port.kind==PartitionReadKind::Source) || port.kind==PartitionReadKind::Narrow ||
                            port.kind==PartitionReadKind::Shuffle || port.kind==PartitionReadKind::Gather ||
                            (port.kind==PartitionReadKind::Broadcast && stage.tasks.size()==1))),
                            "native Broadcast build/probe read contract");
                        require(!port.inputs.empty() && (!port.read_group || has_native_partition_domains(stage)),"native Broadcast grouped/empty input");
                        if(build) {
                            const auto exchange=exchanges.find(port.exchange);
                            require(exchange!=exchanges.end() && (exchange->second.second->kind==ExchangeKind::Broadcast || exchange->second.second->kind==ExchangeKind::Hash),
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
                    require(stage.native_variants.empty() && stage.exchanges.empty() && !stage.physical_read && stage.shuffle_reads.empty() &&
                        !task.native_variant && !task.partition_id && task.input_ports.size()==plan_native_fragment(stage,task).sources.size() &&
                        task.output_ports.size()==1 && task.output_ports[0].layout==OutputLayout::Single && task.output_ports[0].buckets==1 &&
                        task.output_ports[0].partition==0,
                        "grouped Union requires one fixed computation and all source ports");
                    std::optional<uint32_t> bucket;
                    std::set<Block> selected;
                    for(const auto &port:task.input_ports) {
                        require(port.kind==PartitionReadKind::Shuffle && port.read_group && !port.inputs.empty(),"grouped Union requires grouped Shuffle reads");
                        for(auto index:port.inputs) {
                            require(index<task.inputs.size() && task.inputs[index].producer.has_value(),"grouped Union requires producer blocks");
                            const auto &ref=*task.inputs[index].producer;
                            const auto domain=std::make_tuple(*port.read_group,ref.stage_id,ref.port,port.exchange);
                            require(!grouped_domain || *grouped_domain==domain,"grouped Union mixed dependency domain");grouped_domain=domain;
                            require(!bucket || *bucket==ref.partition,"grouped Union mixed buckets");bucket=ref.partition;
                            require(selected.emplace(ref.task_id,ref.port,ref.partition).second,"grouped Union repeated producer block");
                        }
                    }
                    require(grouped_domain && bucket && grouped_buckets.insert(*bucket).second,"grouped Union duplicate/empty bucket owner");
                    const auto parent=std::get<1>(*grouped_domain), output=std::get<2>(*grouped_domain), exchange=std::get<3>(*grouped_domain);
                    const auto edge=exchanges.find(exchange);
                    require(stages.count(parent) && edge!=exchanges.end() && edge->second.first==parent && edge->second.second->port==output &&
                        edge->second.second->kind==ExchangeKind::Hash && stage.tasks.size()==edge->second.second->buckets,"grouped Union requires complete Hash bucket owners");
                    std::set<Block> expected;
                    for(const auto &block:emitted(parent,output))if(std::get<2>(block)==*bucket)expected.insert(block);
                    require(!expected.empty() && selected==expected,"grouped Union incomplete bucket coverage");
                    continue;
                }
                if (contract.scope == NativePartitionScope::UnionLocal) {
                    require(task.input_ports.size() == plan_native_fragment(stage, task).sources.size() &&
                        std::all_of(task.input_ports.begin(), task.input_ports.end(), [](const auto &port) {
                            return port.kind == PartitionReadKind::Source && !port.read_group;
                        }), "Union local requires independent source reads");
                    continue;
                }
                if (contract.scope == NativePartitionScope::RowLocal || (contract.scope==NativePartitionScope::PartialAggregate && contract.keys.empty())) continue;
                const bool complete = complete_partition_reads(stage,task);
                if (complete) continue;
                require(contract.scope == NativePartitionScope::HashJoin || contract.scope == NativePartitionScope::HashAggregate ||
                    contract.scope == NativePartitionScope::PartialAggregate || contract.scope == NativePartitionScope::HashJoinAggregate || contract.scope == NativePartitionScope::HashDistinct || contract.scope == NativePartitionScope::HashWindow,
                    "native Single requires complete inputs");
                std::optional<std::pair<uint32_t, std::set<uint32_t>>> layout;
                for (const auto &key : contract.keys) {
                    const auto port = std::find_if(task.input_ports.begin(), task.input_ports.end(), [&](const auto &p) { return p.port == key.port; });
                    require(port != task.input_ports.end(), "native keyed operator missing input");
                    if (contract.scope==NativePartitionScope::HashJoin && port->kind==PartitionReadKind::Narrow) {
                        const auto actual=native_layout(task,key.port,key.field,0);
                        require(!layout || *layout==actual,"native Join bucket ownership mismatch");layout=actual;
                        continue;
                    }
                    require(port->kind==PartitionReadKind::Shuffle,"native keyed operator requires Shuffle reads");
                    const auto exchange = exchanges.find(port->exchange);
                    require(exchange != exchanges.end() && exchange->second.second->kind == ExchangeKind::Hash &&
                        exchange->second.second->key_field == key.field, "native keyed operator hash key mismatch");
                    const auto buckets = exchange->second.second->buckets;
                    std::set<uint32_t> owned;
                    for (auto index : port->inputs) {
                        const auto &input = task.inputs.at(index);
                        require(input.producer.has_value(), "native keyed operator requires producer blocks");
                        owned.insert(input.producer->partition);
                    }
                    require(!owned.empty(), "native keyed operator has no bucket ownership");
                    const auto actual = std::make_pair(buckets, owned);
                    require(!layout || *layout == actual, "native Join bucket ownership mismatch"); layout = actual;
                }
                if (contract.scope==NativePartitionScope::HashJoin && (!plan_native_fragment(stage, task).output_lineage.empty() ||
                    std::any_of(task.input_ports.begin(),task.input_ports.end(),[](const auto &port){return port.kind==PartitionReadKind::Narrow;})))
                    require(layout && layout->second==std::set<uint32_t>{task.partition_id.value_or(task.id)},
                        "native Hash output changed logical bucket identity");
            }
        }
    }
    stage_output_schema(*stages.at(plan.result_stage),plan.result_port);
    for (const auto &task : stages.at(plan.result_stage)->tasks)
        require(std::any_of(task.output_ports.begin(), task.output_ports.end(), [&](const auto &o) { return o.port == plan.result_port; }), "task does not emit result port");
    // Ordered delivery is legal only for one complete evaluated bag routed
    // against bounds computed from that same bag, then sorted once per bucket.
    const auto range_read=[](const PlanTask &task,uint32_t port)->const PlanInputPort &{
        const auto found=std::find_if(task.input_ports.begin(),task.input_ports.end(),[&](const auto &p){return p.port==port;});
        require(found!=task.input_ports.end() && !found->inputs.empty() && !found->read_group,"native Range missing/grouped input");return *found;
    };
    const auto range_parent=[&](const PlanTask &task,const PlanInputPort &read){
        std::optional<std::pair<uint32_t,uint32_t>> parent;
        for(auto index:read.inputs){const auto &ref=task.inputs.at(index).producer;require(ref.has_value(),"native Range requires evaluated producer input");
            const auto current=std::make_pair(ref->stage_id,ref->port);require(!parent || *parent==current,"native Range input mixes evaluated bags");parent=current;}
        return *parent;
    };
    const auto same_key=[](const NativeTopNKey &a,const NativeTopNKey &b){return a.column_index==b.column_index && a.descending==b.descending && a.nulls_first==b.nulls_first;};
    for(const auto &stage:plan.stages)if(stage.native_fragment && stage.native_fragment->range){
        const auto &fragment=*stage.native_fragment;const auto &range=*fragment.range;
        if(range.role==NativeRangeRole::Bounds){
            require(stage.id!=plan.result_stage && stage.tasks.size()==1 && stage.tasks[0].input_ports.size()==1 && stage.exchanges.size()==1 && stage.exchanges[0].kind==ExchangeKind::Broadcast,"native Range Bounds must gather once and broadcast");
            const auto &task=stage.tasks[0];const auto &read=range_read(task,range.data_port);
            require(read.kind==PartitionReadKind::Gather,"native Range Bounds requires complete Gather");
            const auto parent=range_parent(task,read);require(stages.count(parent.first),"native Range Bounds evaluated bag missing");
            std::set<Block> actual;for(auto index:read.inputs){const auto &ref=*task.inputs[index].producer;require(actual.emplace(ref.task_id,ref.port,ref.partition).second,"native Range Bounds duplicate block");}
            require(actual==emitted(parent.first,parent.second),"native Range Bounds incomplete evaluated bag");
        }else if(range.role==NativeRangeRole::Route){
            require(stage.id!=plan.result_stage && stage.exchanges.size()==1 && stage.exchanges[0].kind==ExchangeKind::Range && stage.exchanges[0].buckets==range.buckets && stage.exchanges[0].key_field==fragment.output_schema[range.bucket_column].id,"native Range Route output exchange");
            std::optional<std::pair<uint32_t,uint32_t>> evaluated,bounds_binding;std::set<Block> actual;
            for(const auto &task:stage.tasks){require(task.input_ports.size()==2,"native Range Route input arity");
                const auto &data=range_read(task,range.data_port),&bounds=range_read(task,range.bounds_port);
                require(data.kind==PartitionReadKind::Narrow && !data.exchange && bounds.kind==PartitionReadKind::Broadcast,"native Range Route read roles");
                const auto data_parent=range_parent(task,data),bounds_parent=range_parent(task,bounds);
                require(!evaluated || *evaluated==data_parent,"native Range Route recomputes/mixes data");evaluated=data_parent;
                require(!bounds_binding || *bounds_binding==bounds_parent,"native Range Route mixes bounds");bounds_binding=bounds_parent;
                for(auto index:data.inputs){const auto &ref=*task.inputs[index].producer;require(!ref.partition && actual.emplace(ref.task_id,ref.port,ref.partition).second,"native Range Route duplicate/partitioned evaluated block");}
            }
            require(evaluated && bounds_binding && actual==emitted(evaluated->first,evaluated->second),"native Range Route incomplete evaluated bag");
            const auto &bounds_stage=*stages.at(bounds_binding->first);require(bounds_stage.native_fragment && bounds_stage.native_fragment->range && bounds_stage.native_fragment->range->role==NativeRangeRole::Bounds,"native Range requires proven min/max Bounds");
            const auto &bound_contract=*bounds_stage.native_fragment->range;
            require(bound_contract.buckets==range.buckets && bound_contract.keys.size()==1 && same_key(bound_contract.keys[0],range.keys[0]),"native Range Bounds key/count mismatch");
            require(bounds_stage.tasks.size()==1 && range_parent(bounds_stage.tasks[0],range_read(bounds_stage.tasks[0],bound_contract.data_port))==*evaluated,"native Range Bounds uses another evaluated bag");
            const auto data_source=std::find_if(fragment.sources.begin(),fragment.sources.end(),[&](const auto &source){return source.port==range.data_port;});
            const auto bound_source=std::find_if(bounds_stage.native_fragment->sources.begin(),bounds_stage.native_fragment->sources.end(),[&](const auto &source){return source.port==bound_contract.data_port;});
            require(data_source!=fragment.sources.end() && bound_source!=bounds_stage.native_fragment->sources.end() && data_source->schema==bound_source->schema,"native Range Bounds/data schema differs");
        }else{
            require(range.role==NativeRangeRole::Sort && stage.id==plan.result_stage && stage.exchanges.empty() && stage.tasks.size()==range.buckets,"native Range Sort must own terminal bucket domain");
            std::optional<std::pair<uint32_t,uint32_t>> route_binding;
            for(size_t bucket=0;bucket<stage.tasks.size();++bucket){const auto &task=stage.tasks[bucket];require(task.id==bucket && task.input_ports.size()==1,"native Range Sort task order/domain");
                const auto &read=range_read(task,range.data_port);require(read.kind==PartitionReadKind::Shuffle,"native Range Sort requires bucket Shuffle");
                const auto parent=range_parent(task,read);require(!route_binding || *route_binding==parent,"native Range Sort mixes Route stages");route_binding=parent;
                const auto edge=exchanges.find(read.exchange);require(edge!=exchanges.end() && edge->second.first==parent.first && edge->second.second->kind==ExchangeKind::Range && edge->second.second->buckets==range.buckets,"native Range Sort exchange contract");
                std::set<Block> actual;for(auto index:read.inputs){const auto &ref=*task.inputs[index].producer;require(ref.partition==bucket && actual.emplace(ref.task_id,ref.port,ref.partition).second,"native Range Sort wrong/duplicate bucket");}
                std::set<Block> expected;for(const auto &block:emitted(parent.first,parent.second))if(std::get<2>(block)==bucket)expected.insert(block);
                require(actual==expected,"native Range Sort incomplete bucket");
            }
            const auto &route_stage=*stages.at(route_binding->first);require(route_stage.native_fragment && route_stage.native_fragment->range && route_stage.native_fragment->range->role==NativeRangeRole::Route,"native Range Sort unproven Route");
            const auto &route=*route_stage.native_fragment->range;require(route.buckets==range.buckets && route.bucket_column==range.bucket_column && route.keys.size()==range.keys.size() && std::equal(route.keys.begin(),route.keys.end(),range.keys.begin(),same_key),"native Range Sort routing/order mismatch");
        }
    }
    for(const auto &stage:plan.stages)for(const auto &task:stage.tasks){
        if (stage.native_fragment) continue;
        const auto &fragment=task.local_plan?*task.local_plan:*stage.local_plan;
        for(const auto &sort:fragment.nodes)if(sort.kind==LocalNodeKind::PartitionSort){
            require(stage.id==plan.result_stage && stage.exchanges.empty(),"range order currently requires a terminal Stage");
            require(std::any_of(stage.local_plan->nodes.begin(),stage.local_plan->nodes.end(),[](const auto &n){return n.kind==LocalNodeKind::PartitionSort;}),"Range sort must be declared in the Stage template");
            const auto leaf=std::find_if(fragment.nodes.begin(),fragment.nodes.end(),[&](const auto &n){return n.id==sort.children[0];});
            require(leaf!=fragment.nodes.end() && leaf->kind==LocalNodeKind::Input,"range sort must read its complete range directly");
            const auto read=std::find_if(task.input_ports.begin(),task.input_ports.end(),[&](const auto &p){return p.port==leaf->input_port;});
            require(read!=task.input_ports.end() && read->kind==PartitionReadKind::Shuffle,"range sort lacks Shuffle");
            const auto exchange=exchanges.find(read->exchange);
            require(exchange!=exchanges.end() && exchange->second.second->kind==ExchangeKind::Range,"range sort lacks Range Exchange");
            const auto &layout=*exchange->second.second;
            require(stage.tasks.size()==layout.buckets && !read->inputs.empty(),"range sort task count differs from ranges");
            for(size_t i=0;i<stage.tasks.size();++i)require(stage.tasks[i].id==i,"range result Tasks must be in range order");
            const auto &order=sort.sort_keys.front();
            require(order.expression->kind==ExpressionKind::Column && order.expression->relation_id==0,"range first sort key must be materialized");
            for(auto index:read->inputs){
                const auto &ref=task.inputs.at(index).producer;
                require(ref && ref->partition==task.id,"range sort read belongs to another range");
                const auto producer=tasks.find({ref->stage_id,ref->task_id});
                require(producer!=tasks.end(),"range sort producer missing");
                const auto &parent=*stages.at(ref->stage_id);
                const auto &computation=producer->second->local_plan?*producer->second->local_plan:*parent.local_plan;
                const auto port=std::find_if(computation.outputs.begin(),computation.outputs.end(),[&](const auto &o){return o.id==ref->port;});
                require(port!=computation.outputs.end(),"range route output missing");
                const auto route=std::find_if(computation.nodes.begin(),computation.nodes.end(),[&](const auto &n){return n.id==port->node;});
                require(route!=computation.nodes.end() && route->kind==LocalNodeKind::NestedLoopJoin,"range route must use fixed broadcast bounds");
                const auto field=std::find_if(route->schema.begin(),route->schema.end(),[&](const auto &f){return f.id==layout.key_field;});
                require(field!=route->schema.end(),"range bucket field missing");
                const auto &bucket=route->expressions.at(field-route->schema.begin());
                require(bucket->kind==ExpressionKind::Scalar && bucket->name=="__cspark_range_bucket" &&
                    bucket->children[0]->kind==ExpressionKind::Column && bucket->children[0]->relation_id==0 && bucket->children[0]->column_id==order.expression->column_id &&
                    bucket->children[0]->type==order.expression->type && bucket->children[3]->integer==layout.buckets &&
                    bool(bucket->children[4]->integer)==order.descending && bool(bucket->children[5]->integer)==order.nulls_first,
                    "range routing differs from sort contract");
            }
        }
    }
    // Prove key locality on the persisted physical graph as well as the RDD
    // graph. A Shuffle tag alone is insufficient: keys, bucket domains and
    // per-task bucket ownership must agree, including through fused Projects.
    struct KeyLayout {
        uint32_t buckets=1;
        std::set<uint32_t> owned;
        bool operator==(const KeyLayout &b) const { return buckets==b.buckets && owned==b.owned; }
    };
    using TaskKey=std::pair<uint32_t,uint32_t>;
    std::map<TaskKey,std::map<uint32_t,PartitionHashExpressions>> hash_descriptions;
    std::function<PartitionHashExpressions(const PlanStage &,const PlanTask &,uint32_t,unsigned)> describe;
    describe=[&](const PlanStage &stage,const PlanTask &task,uint32_t node,unsigned depth)->PartitionHashExpressions {
        if(depth>=256)return {};
        const TaskKey key{stage.id,task.id};auto found=hash_descriptions.find(key);
        if(found==hash_descriptions.end()) {
            const auto &fragment=task.local_plan?*task.local_plan:*stage.local_plan;
            std::map<uint32_t,PartitionHashExpressions> inputs;
            for(const auto &port:task.input_ports) {
                std::optional<PartitionHashExpressions> value;
                for(auto index:port.inputs) {
                    const auto &ref=task.inputs.at(index).producer;if(!ref){value=PartitionHashExpressions{};break;}
                    const auto *parent=stages.at(ref->stage_id);const auto *producer=tasks.at({ref->stage_id,ref->task_id});
                    const auto &local=producer->local_plan?*producer->local_plan:*parent->local_plan;
                    const auto output=std::find_if(local.outputs.begin(),local.outputs.end(),[&](const auto &o){return o.id==ref->port;});
                    const auto actual=describe(*parent,*producer,output->node,depth+1);
                    if(value && *value!=actual){value=PartitionHashExpressions{};break;}value=actual;
                }
                if(value)inputs.emplace(port.port,*value);
            }
            found=hash_descriptions.emplace(key,describe_partition_hashes(fragment,inputs)).first;
        }
        return found->second.at(node);
    };
    std::function<std::optional<KeyLayout>(const PlanStage &,const PlanTask &,uint32_t,const PartitionKeyFields &,unsigned)> key_layout_fields;
    key_layout_fields=[&](const PlanStage &stage,const PlanTask &task,uint32_t id,const PartitionKeyFields &fields,unsigned depth)->std::optional<KeyLayout> {
        if(depth>=256)return {};
        const auto &fragment=task.local_plan?*task.local_plan:*stage.local_plan;
        return partition_key_layout<KeyLayout>(fragment,id,fields,
            [&](uint32_t port_id,const PartitionKeyFields &keys,unsigned d)->std::optional<KeyLayout> {
                if(depth+d>=256)return {};
                const auto port=std::find_if(task.input_ports.begin(),task.input_ports.end(),[&](const auto &p){return p.port==port_id;});
                if(port==task.input_ports.end())return {};
                if(port->kind==PartitionReadKind::Gather)return KeyLayout{1,{0}};
                if(port->kind==PartitionReadKind::Shuffle) {
                    const auto ex=exchanges.find(port->exchange);
                    if(ex==exchanges.end() || ex->second.second->kind!=ExchangeKind::Hash)return {};
                    bool matches=keys.size()==1 && ex->second.second->key_field==keys[0];
                    if(keys.size()>1 && !port->inputs.empty()) {
                        matches=true;
                        for(auto index:port->inputs) {
                        const auto &producer_ref=task.inputs.at(index).producer;if(!producer_ref)return {};
                        const auto &ref=*producer_ref;
                        const auto *parent=stages.at(ref.stage_id);const auto *producer=tasks.at({ref.stage_id,ref.task_id});
                        const auto &local=producer->local_plan?*producer->local_plan:*parent->local_plan;
                        const auto output=std::find_if(local.outputs.begin(),local.outputs.end(),[&](const auto &o){return o.id==ref.port;});
                        const auto computed=describe(*parent,*producer,output->node,0);
                        const auto key=computed.find(ex->second.second->key_field);
                        if(key==computed.end() || key->second!=keys){matches=false;break;}
                        }
                    }
                    if(!matches)return {};
                    KeyLayout result;result.buckets=ex->second.second->buckets;
                    for(auto index:port->inputs){const auto &ref=task.inputs.at(index).producer;if(!ref)return {};result.owned.insert(ref->partition);}
                    const auto consumers=result.owned.empty() || result.buckets%result.owned.size()?0u:static_cast<uint32_t>(result.buckets/result.owned.size());
                    if(consumers) {
                        const auto residue=*result.owned.begin()%consumers;std::set<uint32_t> expected;
                        for(uint32_t bucket=residue;bucket<result.buckets;bucket+=consumers)expected.insert(bucket);
                        if(result.owned==expected){result.buckets=consumers;result.owned={residue};}
                    }
                    return result;
                }
                if(port->kind!=PartitionReadKind::Narrow)return {};
                std::optional<KeyLayout> result;
                for(auto index:port->inputs) {
                    const auto &ref=task.inputs.at(index).producer;if(!ref)return {};
                    const auto *parent=stages.at(ref->stage_id);const auto *producer=tasks.at({ref->stage_id,ref->task_id});
                    const auto &local=producer->local_plan?*producer->local_plan:*parent->local_plan;
                    const auto output=std::find_if(local.outputs.begin(),local.outputs.end(),[&](const auto &o){return o.id==ref->port;});
                    auto actual=key_layout_fields(*parent,*producer,output->node,keys,depth+d+1);
                    if(!actual || (result && result->buckets!=actual->buckets))return {};
                    if(!result)result=actual;else result->owned.insert(actual->owned.begin(),actual->owned.end());
                }
                return result;
            });
    };
    const auto key_layout=[&](const PlanStage &stage,const PlanTask &task,uint32_t id,uint32_t field,unsigned depth) {
        return key_layout_fields(stage,task,id,{field},depth);
    };
    for(const auto &stage:plan.stages)for(const auto &task:stage.tasks){
        if (stage.native_fragment) continue;
        const auto &fragment=task.local_plan?*task.local_plan:*stage.local_plan;
        for(const auto &node:fragment.nodes){
            const bool left=node.kind==LocalNodeKind::LeftJoin || node.kind==LocalNodeKind::LeftSemiJoin || node.kind==LocalNodeKind::LeftAntiJoin;
            const bool broadcast_required=node.kind==LocalNodeKind::NestedLoopJoin || node.kind==LocalNodeKind::LeftMarkJoin;
            const bool matching=left || broadcast_required || is_window_node(node.kind) || node.kind==LocalNodeKind::RightJoin ||
                node.kind==LocalNodeKind::FullJoin || node.kind==LocalNodeKind::RightAntiJoin ||
                node.kind==LocalNodeKind::Intersect || node.kind==LocalNodeKind::IntersectAll ||
                node.kind==LocalNodeKind::Except || node.kind==LocalNodeKind::ExceptAll ||
                node.kind==LocalNodeKind::GroupingSets || node.kind==LocalNodeKind::ScalarSubquery;
            if(!matching)continue;
            auto read_kind=[&](uint32_t port){
                auto p=std::find_if(task.input_ports.begin(),task.input_ports.end(),[&](const auto &p){return p.port==port;});
                require(p!=task.input_ports.end(),"matching input port missing");return p->kind;
            };
            if(left || broadcast_required){
                const auto l=local_input_ports(fragment,node.children[0]),r=local_input_ports(fragment,node.children[1]);
                const bool broadcast=std::all_of(r.begin(),r.end(),[&](auto port){return read_kind(port)==PartitionReadKind::Broadcast;});
                if(broadcast){require(std::any_of(l.begin(),l.end(),[&](auto port){return read_kind(port)!=PartitionReadKind::Broadcast;}),"matching join needs streamed coverage");continue;}
                require(!broadcast_required,"null-aware/non-equi join requires complete right Broadcast");
            }
            const auto ports=local_input_ports(fragment,node.id);
            const auto complete_read = [&](uint32_t id) {
                const auto port = std::find_if(task.input_ports.begin(),task.input_ports.end(),
                    [&](const auto &p){return p.port==id;});
                require(port!=task.input_ports.end(),"matching input port missing");
                if(port->kind==PartitionReadKind::Gather || port->kind==PartitionReadKind::Broadcast)return true;
                // One physical consumer owns the complete fixed Source input
                // domain declared by this port. This is not an RDD layout hint.
                if(port->kind==PartitionReadKind::Source)
                    return stage.tasks.size()==1 && !port->inputs.empty();
                if(port->kind!=PartitionReadKind::Narrow || port->exchange || port->inputs.empty())return false;
                std::optional<std::pair<uint32_t,uint32_t>> parent;
                std::set<Block> read;
                for(auto index:port->inputs) {
                    const auto &input=task.inputs.at(index);
                    if(!input.producer)return false;
                    const auto &ref=*input.producer;
                    const auto identity=std::make_pair(ref.stage_id,ref.port);
                    if(!stages.count(ref.stage_id) || (parent && *parent!=identity) ||
                        !read.emplace(ref.task_id,ref.port,ref.partition).second)return false;
                    parent=identity;
                }
                return parent && read==emitted(parent->first,parent->second);
            };
            if(std::all_of(ports.begin(),ports.end(),complete_read)){
                require(stage.tasks.size()==1,"complete matching domain needs one Task");continue;
            }
            std::vector<const Schema *> schemas;
            for(auto child:node.children)schemas.push_back(&std::find_if(fragment.nodes.begin(),fragment.nodes.end(),[&](const auto &n){return n.id==child;})->schema);
            const auto keys=matching_partition_keys(node,schemas);
            std::string detail=std::string("matching operator lacks a proven partition key: ")+operator_contract(node.kind).name+" stage="+std::to_string(stage.id)+" node="+std::to_string(node.id);
            for(auto port:ports){const auto p=std::find_if(task.input_ports.begin(),task.input_ports.end(),[&](const auto &p){return p.port==port;});detail+=" input="+std::to_string(port)+":"+std::to_string(unsigned(p->kind))+":"+std::to_string(p->inputs.size());}
            require(!keys.empty(),detail.c_str());
            std::optional<KeyLayout> layout;
            for(size_t side=0;side<keys.size();++side){
                auto actual=key_layout(stage,task,node.children[side],keys[side]->column_id,0);
                require(actual.has_value(),"matching input is not clustered on its key");
                require(!layout || *layout==*actual,"matching inputs have different bucket ownership");layout=actual;
            }
        }
    }
    std::map<uint32_t, std::set<uint32_t>> dependencies;
    for (const auto &stage : plan.stages) {
        // Per logical input port: shuffled buckets belong to exactly one task;
        // each assigned bucket includes all producers. Broadcast repeats all.
        using ReadKey=std::pair<bool,uint32_t>;
        std::map<ReadKey,std::set<Block>> read_blocks;
        std::map<ReadKey,std::pair<uint32_t,uint32_t>> parent_ports;
        std::map<ReadKey,PartitionReadKind> read_kinds;
        std::map<ReadKey,uint32_t> gather_owners;
        std::map<std::pair<ReadKey,uint32_t>,uint32_t> bucket_owners;
        for (const auto &task : stage.tasks) for (const auto &port : task.input_ports) {
            require(!port.read_group || port.kind!=PartitionReadKind::Source,"source cannot alias dependency reads");
            const auto logical_port=std::make_pair(bool(port.read_group),port.read_group.value_or(port.port));
            require(port.kind == PartitionReadKind::Source || port.kind == PartitionReadKind::Narrow || port.kind == PartitionReadKind::Shuffle ||
                port.kind == PartitionReadKind::Broadcast || port.kind == PartitionReadKind::Gather ||
                port.kind == PartitionReadKind::SkewProbe || port.kind == PartitionReadKind::SkewBuild ||
                port.kind == PartitionReadKind::SkewPairLeft || port.kind == PartitionReadKind::SkewPairRight, "unknown read kind");
            auto read_kind = read_kinds.emplace(logical_port,port.kind);
            require(read_kind.second || read_kind.first->second == port.kind, "inconsistent input read kind");
            const Schema *input_schema = nullptr;
            if (stage.native_fragment) {
                const auto &sources = plan_native_fragment(stage, task).sources;
                const auto source = std::find_if(sources.begin(), sources.end(), [&](const auto &s) { return s.port == port.port; });
                require(source != sources.end(), "unknown native Stage input"); input_schema = &source->schema;
                const auto &contract=plan_native_fragment(stage, task).partitioning;
                const bool range_route=plan_native_fragment(stage, task).range && plan_native_fragment(stage, task).range->role==NativeRangeRole::Route;
                const bool probe=(contract.scope==NativePartitionScope::MapPipeline || contract.scope==NativePartitionScope::BroadcastJoin || contract.scope==NativePartitionScope::PartitionedNestedLoopJoin) && native_probe_port(contract,port.port);
                const bool build=(contract.scope==NativePartitionScope::MapPipeline || contract.scope==NativePartitionScope::BroadcastJoin || contract.scope==NativePartitionScope::PartitionedNestedLoopJoin) && native_build_port(contract,port.port);
                // A single global consumer is complete only after the native
                // narrow coverage check below proves it reads every parent block.
                const bool complete_narrow = complete_partition_reads(stage,task);
                const bool row_narrow = (contract.scope == NativePartitionScope::RowLocal ||
                    (contract.scope == NativePartitionScope::HashJoin && (!port.read_group || has_native_partition_domains(stage))) ||
                    (contract.scope == NativePartitionScope::PartialAggregate && contract.keys.empty()) || complete_narrow || probe || (range_route && port.port==plan_native_fragment(stage, task).range->data_port)) && port.kind == PartitionReadKind::Narrow;
                const bool broadcast=(build || (probe && stage.tasks.size()==1) || (range_route && port.port==plan_native_fragment(stage, task).range->bounds_port)) && port.kind==PartitionReadKind::Broadcast;
                const bool skew=contract.scope==NativePartitionScope::SkewJoin &&
                    (port.kind==PartitionReadKind::SkewProbe || port.kind==PartitionReadKind::SkewBuild ||
                     port.kind==PartitionReadKind::SkewPairLeft || port.kind==PartitionReadKind::SkewPairRight);
                // Concatenated branch tasks share one row-local identity
                // fragment. Each read group remains a separate parent dataset
                // and must pass the exact block-coverage checks below.
                const bool row_group = (contract.scope == NativePartitionScope::RowLocal || contract.scope == NativePartitionScope::GroupedUnionLocal) &&
                    (port.kind == PartitionReadKind::Shuffle || port.kind == PartitionReadKind::Gather);
                require((!port.read_group || row_narrow || row_group || has_native_partition_domains(stage)) && (port.kind == PartitionReadKind::Source || port.kind == PartitionReadKind::Shuffle ||
                    port.kind == PartitionReadKind::Gather || row_narrow || broadcast || skew), "unsupported native read kind");
            } else {
                const auto &fragment=task.local_plan ? *task.local_plan : *stage.local_plan;
                const auto schema = std::find_if(fragment.inputs.begin(),fragment.inputs.end(),[&](const auto &p) { return p.id == port.port; });
                require(schema != fragment.inputs.end(), "unknown input schema"); input_schema = &schema->schema;
            }
            std::set<Block> task_blocks;
            for (auto index : port.inputs) {
                const auto &input = task.inputs.at(index);
                require(unsigned(!input.file.empty()) + unsigned(input.producer.has_value()) + unsigned(!input.uri.empty()) + unsigned(input.empty) == 1, "input needs one source");
                if (input.range) require(!input.producer && !input.empty && input.range->begin < input.range->end &&
                    input.range->end <= uint64_t(INT64_MAX), "invalid Parquet source range");
                if (input.empty && port.kind == PartitionReadKind::Narrow) { require(!stage.native_fragment, "native narrow read requires producer blocks"); require(!port.exchange, "empty narrow read has exchange"); continue; }
                require((port.kind == PartitionReadKind::Source) == !input.producer.has_value(), "source/dependency read mismatch");
                if (!input.producer) {
                    require(!port.exchange, "source has exchange");
                    continue;
                }
                const auto &ref = *input.producer;
                require(stages.count(ref.stage_id) && tasks.count({ref.stage_id,ref.task_id}), "missing producer stage/task");
                const auto &parent = *stages.at(ref.stage_id);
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
                const auto &available = emitted(ref.stage_id,ref.port);
                require(available.count({ref.task_id,ref.port,ref.partition}), "producer does not emit requested block");
                auto parent_port = parent_ports.emplace(logical_port,std::make_pair(ref.stage_id,ref.port));
                require(parent_port.second || parent_port.first->second == std::make_pair(ref.stage_id,ref.port), "one input port mixes datasets");
                require(task_blocks.emplace(ref.task_id,ref.port,ref.partition).second, "duplicate block within input port");
                dependencies[stage.id].insert(ref.stage_id);
                if (port.kind == PartitionReadKind::Narrow) require(!port.exchange, "narrow read has exchange");
                else {
                    auto exchange = exchanges.find(port.exchange);
                    require(exchange != exchanges.end() && exchange->second.first == ref.stage_id && exchange->second.second->port == ref.port, "read exchange identity mismatch");
                    const auto kind = exchange->second.second->kind;
                    require(((port.kind == PartitionReadKind::Shuffle || port.kind == PartitionReadKind::SkewProbe || port.kind == PartitionReadKind::SkewBuild || port.kind == PartitionReadKind::SkewPairLeft || port.kind == PartitionReadKind::SkewPairRight) && partitioned_exchange(kind)) ||
                        (port.kind == PartitionReadKind::Broadcast && (kind == ExchangeKind::Broadcast || kind == ExchangeKind::Hash)) ||
                        (port.kind == PartitionReadKind::Gather && kind == ExchangeKind::Gather), "read/exchange kind mismatch");
                    if (port.kind == PartitionReadKind::Shuffle) {
                        auto owner = bucket_owners.emplace(std::make_pair(logical_port,ref.partition),task.id);
                        require(owner.second || owner.first->second == task.id, "shuffle bucket split across consumers");
                    }
                }
            }
            if (port.kind == PartitionReadKind::Broadcast || port.kind == PartitionReadKind::Gather) {
                auto parent = parent_ports.at(logical_port);
                require(task_blocks == emitted(parent.first,parent.second), "incomplete broadcast/gather read");
                if (port.kind == PartitionReadKind::Gather) {
                    const bool row_group = stage.native_fragment &&
                        plan_native_fragment(stage, task).partitioning.scope == NativePartitionScope::RowLocal && port.read_group;
                    require(stage.tasks.size() == 1 || row_group || complete_partition_reads(stage,task), "gather needs one consumer");
                    const auto owner = gather_owners.emplace(logical_port, task.id);
                    require(owner.second || owner.first->second == task.id, "gather group has multiple consumers");
                }
            }
            for (const auto &block : task_blocks) {
                bool inserted = read_blocks[logical_port].insert(block).second;
                require(inserted || (port.kind != PartitionReadKind::Shuffle && port.kind != PartitionReadKind::Narrow && port.kind != PartitionReadKind::SkewProbe), "repeated narrow/shuffle block");
            }
        }
        for (const auto &kind : read_kinds) if ((stage.native_fragment && kind.second == PartitionReadKind::Narrow) || kind.second == PartitionReadKind::Shuffle || kind.second == PartitionReadKind::SkewProbe || kind.second == PartitionReadKind::SkewBuild || kind.second == PartitionReadKind::SkewPairLeft || kind.second == PartitionReadKind::SkewPairRight) {
            const auto parent = parent_ports.at(kind.first);
            require(read_blocks[kind.first] == emitted(parent.first,parent.second), kind.second == PartitionReadKind::Narrow ? "incomplete native narrow coverage" : "incomplete shuffle coverage");
        }
        if (std::any_of(read_kinds.begin(), read_kinds.end(), [](const auto &p) {
            return p.second == PartitionReadKind::SkewProbe || p.second == PartitionReadKind::SkewBuild ||
                p.second == PartitionReadKind::SkewPairLeft || p.second == PartitionReadKind::SkewPairRight;
        })) validate_skew_reads(plan, stage);
    }
    std::map<uint32_t,unsigned> colors; std::vector<uint32_t> order;
    std::function<void(uint32_t,unsigned)> visit = [&](uint32_t id,unsigned depth) {
        require(depth < 256 && colors[id] != 1, "cyclic/deep stage DAG");
        if (colors[id] == 2) return;
        colors[id] = 1;
        for (auto parent : dependencies[id]) visit(parent,depth+1);
        colors[id] = 2; order.push_back(id);
    };
    visit(plan.result_stage,0); require(order.size() == stages.size(), "unreachable stage");
    for (const auto &stage : plan.stages) if (!stage.shuffle_reads.empty()) {
        require(!stage.physical_read && stage.native_fragment.has_value(),"ambiguous physical Shuffle reads");
        const auto actual = analyze_physical_shuffle_reads(plan,stage);
        require(actual.groups == stage.shuffle_reads,"Shuffle read groups differ from frozen computation/input domains");
    }
    return order;
}
} // namespace cspark
