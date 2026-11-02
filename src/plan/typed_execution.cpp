#include "cspark/plan/plan.hpp"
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
    std::array<uint32_t, 2> ports{}, key_fields{};
    std::array<DataType, 2> key_types{};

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
        require(exchange->key_fields.empty() && key_fields[side] == exchange->key_field && key_types[0] == key_types[1],
                "skew Join key differs from exchange");
        if (side) for (const auto &block : blocks(*parent, ref.port)) build_buckets[std::get<2>(block)].insert(block);
    }
    std::map<std::set<Block>, std::set<Block>> pair_groups;
    std::map<Block, const std::set<Block> *> left_owners;
    for (const auto &task : stage.tasks) {
        require(task.input_ports.size() == 2 && task.output_ports.size() == 1 && task.output_ports[0].layout == OutputLayout::Single &&
                task.output_ports[0].partition == 0, "invalid skew Join task shape");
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
}
const Schema &stage_output_schema(const PlanStage &stage, uint32_t port) {
    if (stage.native_fragment) { require(port == 0, "unknown native output port"); return stage.native_fragment->output_schema; }
    throw std::invalid_argument("native Stage fragment required");
}

TaskSpec plan_task_spec(const ExecutionPlan &, const PlanStage &stage, const PlanTask &task,
    const TaskIdentity &identity, const std::filesystem::path &directory) {
    TaskSpec spec; spec.identity = identity; spec.output_directory = directory;
    require(stage.native_fragment.has_value(), "native Stage fragment required");
    spec.output_ports = task.output_ports;
    spec.native_fragment = plan_native_fragment(stage, task);
    spec.table_output = stage.table_output;
    for (const auto &port : task.input_ports) spec.input_ports.push_back({port.port, port.inputs});
    for (size_t i = 0; i < task.inputs.size(); ++i) {
        const auto &input = task.inputs[i];
        if (input.empty || !input.uri.empty()) spec.inputs.push_back({{}, 0, input.uri, input.empty});
        else spec.inputs.push_back({input.producer ? directory / ("input-" + std::to_string(i)) : input.file, 0});
        spec.inputs.back().range = input.range;
    }
    return spec;
}
// Expand only for contract checking. These computation records never become
// schedulable Stages or selected outputs. Runtime identity remains the outer
// Stage/Task/Attempt; an internal failure retries that entire Task.
ExecutionPlan expand_native_execution_regions_for_validation(const ExecutionPlan &plan) {
    ExecutionPlan expanded = plan; expanded.stages.clear();
    uint32_t next = 1;
    for (const auto &stage : plan.stages) {
        require(stage.id < UINT32_MAX, "Stage identity exhausted");
        next = std::max(next, stage.id + 1);
    }
    for (const auto &stage : plan.stages) {
        if (!is_native_region(*stage.native_fragment)) { expanded.stages.push_back(stage); continue; }
        require(stage.native_variants.size() <= 128 && !stage.physical_read, "invalid region variants/read revision");
        for (const auto &variant : stage.native_variants)
            require(is_native_region(variant) && variant.output_schema == stage.native_fragment->output_schema,
                "region variant changes output or computation format");
        std::map<uint32_t, PlanStage> computations;
        std::map<uint32_t, uint32_t> identities;
        for (const auto &task : stage.tasks) {
            require(task.native_variant <= stage.native_variants.size(), "unknown region Task variant");
            const auto &fragment = plan_native_fragment(stage, task);
            require(is_native_region(fragment), "region Stage mixes ordinary variants");
            validate_task_spec(plan_task_spec(plan, stage, task, {"region-proof",stage.id,task.id,0}, "/validate"));
            const auto region = decode_native_region(fragment);
            for (size_t n = 0; n < region.nodes.size(); ++n) {
                const auto &node = region.nodes[n]; const bool root = n + 1 == region.nodes.size();
                auto identity = identities.find(node.identity);
                if (identity == identities.end()) {
                    require(next < UINT32_MAX, "region proof identity exhausted");
                    identity = identities.emplace(node.identity, root ? stage.id : next++).first;
                }
                auto &computation = computations[node.identity];
                computation.id = identity->second;
                uint32_t variant = 0;
                if (!computation.native_fragment) computation.native_fragment = node.fragment;
                else if (encode_native_task_fragment(*computation.native_fragment) != encode_native_task_fragment(node.fragment)) {
                    const auto encoded = encode_native_task_fragment(node.fragment);
                    auto found = std::find_if(computation.native_variants.begin(), computation.native_variants.end(),
                        [&](const auto &value) { return encode_native_task_fragment(value) == encoded; });
                    if (found == computation.native_variants.end()) {
                        computation.native_variants.push_back(node.fragment); variant = computation.native_variants.size();
                    } else variant = 1 + (found - computation.native_variants.begin());
                }
                PlanTask part; part.id = task.id; part.partition_id = task.partition_id; part.native_variant = variant;
                for (const auto &binding : node.inputs) {
                    PlanInputPort input; input.port = binding.port; input.read_group = binding.read_group;
                    if (binding.node) {
                        const auto producer = identities.at(region.nodes.at(binding.node - 1).identity);
                        input.kind = PartitionReadKind::Narrow; input.inputs.push_back(part.inputs.size());
                        PlanInput value; value.producer = ProducerPartition{producer,task.id,0,0}; part.inputs.push_back(value);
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
                part.output_ports = root ? task.output_ports : std::vector<TaskOutputPort>{{0,OutputLayout::Single,1,0,0}};
                computation.tasks.push_back(std::move(part));
                if (root) { computation.exchanges = stage.exchanges; computation.table_output = stage.table_output; }
            }
        }
        for (auto &entry : computations) expanded.stages.push_back(std::move(entry.second));
    }
    return expanded;
}
std::vector<uint32_t> validate_typed_execution_plan(const ExecutionPlan &plan) {
    require(!plan.stages.empty() && plan.stages.size() <= 10000, "invalid stage count");
    if (std::any_of(plan.stages.begin(), plan.stages.end(), [](const auto &stage) {
            return stage.native_fragment && is_native_region(*stage.native_fragment);
        })) {
        std::set<uint32_t> originals;
        for (const auto &stage : plan.stages) require(originals.insert(stage.id).second, "duplicate region Stage");
        for (const auto &stage : plan.stages) if (!stage.shuffle_reads.empty()) {
            require(!stage.physical_read, "ambiguous region Shuffle reads");
            require(analyze_physical_shuffle_reads(plan,stage).groups == stage.shuffle_reads,
                "region Shuffle read groups differ from computation/input domains");
        }
        const auto expanded = expand_native_execution_regions_for_validation(plan);
        const auto proof_order = validate_typed_execution_plan(expanded);
        std::vector<uint32_t> order;
        for (auto id : proof_order) if (originals.count(id)) order.push_back(id);
        require(order.size() == plan.stages.size(), "region proof lost a Stage");
        return order;
    }

    std::map<uint32_t, const PlanStage *> stages;
    std::map<uint32_t, std::pair<uint32_t, const PlanExchange *>> exchanges;
    std::map<std::pair<uint32_t,uint32_t>, const PlanTask *> tasks;
    uint64_t total_blocks = 0, total_inputs = 0;
    for (const auto &stage : plan.stages) {
        require(stage.native_fragment.has_value(), "missing or unsupported Stage computation");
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
                stage.native_fragment->format_version == 4 || stage.native_fragment->format_version == 5 || stage.native_fragment->format_version == 6 || stage.native_fragment->format_version == 7 || stage.native_fragment->format_version == 8 || stage.native_fragment->format_version == 9 || stage.native_fragment->format_version == 10 || stage.native_fragment->format_version == 11 || stage.native_fragment->format_version == 12 || stage.native_fragment->format_version == 13 || stage.native_fragment->format_version == 14 || stage.native_fragment->format_version == 15 || stage.native_fragment->format_version == 16 || stage.native_fragment->format_version == 17 || stage.native_fragment->format_version == 18 || stage.native_fragment->format_version == 19 || stage.native_fragment->format_version == 20 || stage.native_fragment->format_version == 21 || stage.native_fragment->format_version == 22 || stage.native_fragment->format_version == 23 || stage.native_fragment->format_version == 24 || stage.native_fragment->format_version == 25), "native Stage requires format 2 through 25");
            validate_native_task_fragment(*stage.native_fragment);
            if (stage.native_fragment->partitioning.scope == NativePartitionScope::Single)
                require(stage.tasks.size() == 1, "native global operator requires one complete Task");
        }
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
        require(stages.emplace(stage.id, &stage).second && !stage.tasks.empty() && stage.tasks.size() <= 10000, "duplicate stage/invalid tasks");
        for (const auto &exchange : stage.exchanges) {
            require(exchanges.emplace(exchange.id, std::make_pair(stage.id, &exchange)).second, "duplicate exchange ID");
            stage_output_schema(stage, exchange.port);
            require(partitioned_exchange(exchange.kind) || exchange.kind == ExchangeKind::Broadcast || exchange.kind == ExchangeKind::Gather, "unknown exchange kind");
            require(exchange.key_fields.empty() || (exchange.kind == ExchangeKind::Hash && !exchange.key_field && exchange.key_fields.size() >= 2 && exchange.key_fields.size() <= 10000), "invalid composite exchange keys");
            require(exchange.buckets > 0 && exchange.buckets <= 10000, "invalid exchange layout");
            require(partitioned_exchange(exchange.kind) || (!exchange.key_field && exchange.key_fields.empty() && exchange.buckets == 1), "non-hash exchange layout");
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
            require(tasks.emplace(std::make_pair(stage.id,task.id), &task).second, "duplicate task");
            validate_task_spec(plan_task_spec(plan,stage,task,{"validate",stage.id,task.id,0},"/validate"));
            total_inputs += task.inputs.size();
            for (const auto &output : task.output_ports) total_blocks += partitioned_output(output.layout) ? output.buckets : 1;
            require(total_blocks <= 100000 && total_inputs <= 100000, "physical graph metadata limit");
            std::set<uint32_t> output_exchanges;
            for (const auto &exchange : stage.exchanges) {
                require(output_exchanges.insert(exchange.port).second, "multiple exchanges on one output port");
                auto output = std::find_if(task.output_ports.begin(),task.output_ports.end(),[&](const auto &o) { return o.port == exchange.port; });
                require(output != task.output_ports.end(), "exchange has no output contract");
                if (partitioned_exchange(exchange.kind))
                    require(partitioned_output(output->layout) && output->layout==(exchange.kind==ExchangeKind::Range?OutputLayout::Range:OutputLayout::Hash) && output->buckets == exchange.buckets && output->key_field == exchange.key_field && output->key_fields == exchange.key_fields, "exchange/task layout mismatch");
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
        std::function<NativeLayout(const PlanTask &,uint32_t,uint32_t,unsigned)> native_layout;
        native_layout=[&](const PlanTask &task,uint32_t port_id,uint32_t field,unsigned depth)->NativeLayout {
            require(depth<256,"native Hash lineage depth limit");
            const auto port=std::find_if(task.input_ports.begin(),task.input_ports.end(),[&](const auto &p){return p.port==port_id;});
            require(port!=task.input_ports.end() && !port->inputs.empty(),
                "native Hash lineage missing/grouped read");
            if(port->kind==PartitionReadKind::Shuffle) {
                const auto exchange=exchanges.find(port->exchange);
                require(exchange!=exchanges.end() && exchange->second.second->kind==ExchangeKind::Hash &&
                    exchange->second.second->key_fields.empty() && exchange->second.second->key_field==field,"native keyed operator hash key mismatch");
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
                if (contract.scope == NativePartitionScope::PartialWindow || contract.scope == NativePartitionScope::RowLocal || (contract.scope==NativePartitionScope::PartialAggregate && contract.keys.empty())) continue;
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
                    std::vector<uint32_t> expected;
                    for (const auto &part : contract.keys) if (part.port == key.port) expected.push_back(part.field);
                    require(exchange != exchanges.end() && exchange->second.second->kind == ExchangeKind::Hash &&
                        exchange->second.second->hash_fields() == expected, "native keyed operator hash key mismatch");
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
                const bool row_narrow = (contract.scope == NativePartitionScope::PartialWindow || contract.scope == NativePartitionScope::RowLocal ||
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
