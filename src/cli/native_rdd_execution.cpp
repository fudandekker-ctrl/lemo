#include "cspark/cli/native_rdd_execution.hpp"
#include "cspark/execution/sql_execution_rdd.hpp"
#include "cspark/execution/basic_physical_operators.hpp"
#include "cspark/execution/datasources/v2/batch_scan_exec.hpp"
#include "cspark/spark_task/native_rdd.hpp"
#include "cspark/native_planning/task.hpp"
#include "cspark/native_planning/hash_contract.hpp"
#include "cspark/master/execution_regions.hpp"
#include "cspark/plan/source_inputs.hpp"
#include "cspark/plan/capacity.hpp"
#include "cspark/rdd/dependency.hpp"
#include <algorithm>
#include <typeinfo>
#include <unordered_map>
#include <unordered_set>

namespace cspark {
namespace {
namespace p = physical;
namespace pc = p::compilation;
namespace e = execution;
namespace c = catalyst;
using BatchRDD = rdd::RDD<duckdb::DataChunk>;
void require(bool value, const char *message) { if (!value) throw p::InvalidPhysicalPlan(message); }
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
bool same_attributes(const e::SparkPlan::Attributes &left, const e::SparkPlan::Attributes &right) {
    if (left.size() != right.size()) return false;
    for (size_t i = 0; i < left.size(); ++i) if (!left[i]->fast_equals(*right[i])) return false;
    return true;
}
struct Region {
    std::shared_ptr<NativeBatchRDD> root, boundary;
    std::vector<e::SparkPlan::Ptr> steps;
};
void validate_shuffle(const std::shared_ptr<NativeShuffledRDD> &shuffle) {
    const auto &parent = shuffle->parent();
    require(bool(parent) && parent->context() == shuffle->context() && parent->services() == shuffle->services(),
        "native Shuffle has a foreign parent/context/services");
    const auto &dependency = shuffle->dependency();
    const auto dependencies = shuffle->dependencies();
    require(dependency && dependencies->size() == 1 &&
        std::dynamic_pointer_cast<NativeBatchShuffleDependency>(dependencies->front()) == dependency &&
        dependency->rdd() == parent && dependency->shuffle_rdd() == parent,
        "native Shuffle differs from its actual typed wide dependency");
    require(!dependency->has_key_ordering() && !dependency->has_aggregator() && !dependency->map_side_combine() &&
        !dependency->serializer() && !dependency->shuffle_writer_processor(),
        "native Shuffle declaration acquired unqualified key/combine/IO roles");
    require(bool(shuffle->handle()) && shuffle->handle()->dependency() == dependency,
        "native Shuffle requires its live native declaration handle");
    shuffle->handle()->validate(dependency);
    const auto physical = std::dynamic_pointer_cast<const e::exchange::ShuffleExchangeExec>(shuffle->region());
    require(physical && physical->children().size() == 1 &&
        physical->children()[0]->fast_equals(*parent->region()) && same_attributes(physical->output(), parent->region()->output()),
        "native Shuffle does not match its selected physical Exchange");
    require(shuffle->input_schema() == native_rdd_task_output_schema(*parent),
        "native Shuffle input schema differs from its producer output");
    const auto single = std::dynamic_pointer_cast<const c::SinglePartition>(physical->output_partitioning());
    const auto hash = std::dynamic_pointer_cast<const c::HashPartitioning>(physical->output_partitioning());
    const auto binding = shuffle->hash_binding();
    const auto count = physical->output_partitioning()->num_partitions();
    require(count > 0 && count <= 4096 && shuffle->handle()->num_partitions() == count,
        "native Shuffle physical/registered reducer count differs");
    if (single) {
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
    require(parts->size() == size_t(count) && shuffle->partition_specs().size() == size_t(count),
        "native Shuffle requires its complete ordinary reducer partition domain");
    for (int32_t i = 0; i < count; ++i) {
        const auto part = std::dynamic_pointer_cast<const NativeShuffledRDDPartition>(parts->at(size_t(i)));
        require(part && part->index() == i && part->spec() == shuffle->partition_specs()[size_t(i)],
            "native Shuffle partition differs from its original spec");
        const auto spec = std::dynamic_pointer_cast<const e::CoalescedPartitionSpec>(part->spec());
        require(spec && spec->start_reducer_index == i && spec->end_reducer_index == i + 1,
            "native Shuffle requires ordinary per-reducer CoalescedPartitionSpec [i,i+1)");
    }
}
std::vector<Region> regions(const std::shared_ptr<NativeBatchRDD> &root) {
    std::vector<Region> result;
    std::unordered_set<const BatchRDD *> seen;
    auto current = root;
    for (;;) {
        Region region; region.root = current;
        auto boundary = current;
        size_t narrow_count = 0;
        for (;;) {
            require(seen.insert(boundary.get()).second, "cyclic native RDD lineage");
            require(seen.size() <= max_rdd_partition_entries, "native RDD lineage capacity");
            unmaterialized(boundary);
            require(boundary->context() == root->context() && boundary->services() == root->services(),
                "native RDD lineage mixes query context/services");
            if (const auto source = std::dynamic_pointer_cast<NativeDataSourceRDD>(boundary)) {
                require(source->dependencies()->empty(), "native source RDD has unexpected dependencies");
                break;
            }
            if (const auto shuffle = std::dynamic_pointer_cast<NativeShuffledRDD>(boundary)) {
                validate_shuffle(shuffle); break;
            }
            const auto narrow = std::dynamic_pointer_cast<NativeNarrowRDD>(boundary);
            require(bool(narrow), "unknown/exchange/join/source-free RDD is outside the native Source/Narrow/Single-Gather/Hash domain");
            one_to_one(narrow, narrow->parent());
            require(narrow->region()->children().size() == 1 &&
                narrow->region()->children()[0]->fast_equals(*narrow->parent()->region()) &&
                same_attributes(narrow->region()->children()[0]->output(), narrow->parent()->region()->output()),
                "native RDD region differs from the actual parent computation");
            ++narrow_count; boundary = narrow->parent();
        }
        require(&current->boundary_rdd() == boundary.get() &&
            current->input_boundary()->fast_equals(*boundary->region()) &&
            same_attributes(current->input_boundary()->output(), boundary->region()->output()),
            "native RDD input boundary differs from its actual lineage");
        region.boundary = boundary;
        for (auto node = current->region(); node.get() != current->input_boundary().get(); node = node->children()[0]) {
            require((std::dynamic_pointer_cast<const e::ProjectExec>(node) || std::dynamic_pointer_cast<const e::FilterExec>(node)) &&
                node->children().size() == 1, "unsupported physical operator in native RDD closed region");
            region.steps.push_back(node);
        }
        require(region.steps.size() == narrow_count, "native physical region and RDD lineage have different narrow steps");
        std::reverse(region.steps.begin(), region.steps.end());
        result.push_back(std::move(region));
        require(result.size() <= 10000, "native RDD computation count limit");
        const auto shuffle = std::dynamic_pointer_cast<NativeShuffledRDD>(boundary);
        if (!shuffle) break;
        current = shuffle->parent();
    }
    std::reverse(result.begin(), result.end());
    return result;
}
std::vector<p::PhysicalSourcePartition> source_splits(const NativeDataSourceRDD &source) {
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
    for (const auto &part : *parts) {
        const auto selected = std::dynamic_pointer_cast<const NativeSourceRDDPartition>(part);
        require(selected && selected->input()->input() == source.input(), "native RDD partition has a foreign fixed input owner");
        splits.push_back(selected->input()->partition());
    }
    p::validate_source_domain_partitions({source.input()->ranges(), source.input()->definition().empty_source}, splits);
    return splits;
}
} // namespace
NativeRDDExecution lower_native_rdd_execution(const std::shared_ptr<BatchRDD> &wrapped,
        p::PlanIdentity identity, p::SessionId session, const std::optional<Schema> &storage_output_schema) {
    require(bool(identity.plan) && bool(session), "native RDD EP requires its compilation identities");
    const auto sql = std::dynamic_pointer_cast<e::SQLExecutionRDD>(wrapped);
    require(sql && typeid(*sql) == typeid(e::SQLExecutionRDD), "native RDD EP requires the true SQLExecutionRDD wrapper");
    auto captured_conf = sql->captured_execution_conf_scope();
    unmaterialized(sql);
    const auto root = std::dynamic_pointer_cast<NativeBatchRDD>(sql->sql_rdd);
    require(bool(root), "SQLExecutionRDD has no known native Source/Narrow/Single-Gather/Hash parent");
    one_to_one(sql, root);
    const auto lineage = regions(root);
    pc::PhysicalComputationPlan graph; graph.identity = identity; graph.session = session;
    graph.execution.partition_count = uint32_t(root->get_num_partitions());
    graph.execution.strategy_reason = "Spark SQLExecutionRDD native Source/Narrow/Single-Gather/Hash lineage / selected closed Task regions";
    uint64_t next_node = 1, next_dataset = 1, next_value = 1, next_region = 1, next_source = 1;
    uint32_t next_computation = 1, next_exchange = 1;
    // Only actual qualified Hash keys acquire native comparison metadata.
    // Keeping non-key columns unchanged preserves the existing narrow/Gather
    // domain: comparison(HUGEINT) carries decoded_type, whose physical owner
    // is a private NativeValue role rather than this adapter's Business column.
    std::unordered_map<c::ExprId,p::HashContract,c::ExprIdHash> hash_columns;
    for (const auto &region : lineage) {
        const auto shuffle = std::dynamic_pointer_cast<NativeShuffledRDD>(region.boundary);
        if (!shuffle || !shuffle->hash_binding()) continue;
        const auto &binding = *shuffle->hash_binding();
        const auto &ids = binding.key_expr_ids();
        const auto &contract = binding.hash().physical_contract();
        require(ids.size() == binding.input_ordinals().size() && ids.size() == contract.key_types.size() &&
            ids.size() == contract.comparisons.size(), "native Hash binding signature width differs");
        for (size_t i = 0; i < ids.size(); ++i) {
            auto fact = contract;
            fact.key_types = {contract.key_types[i]}; fact.comparisons = {contract.comparisons[i]};
            const auto found = hash_columns.emplace(ids[i],fact);
            require(found.second || p::same_hash_contract(found.first->second,fact),
                "native Hash key ExprId has conflicting native comparison facts");
        }
    }
    std::unordered_map<c::ExprId,p::ValueId,c::ExprIdHash> values;
    const auto columns = [&](const e::SparkPlan::Attributes &attributes) {
        p::Columns output;
        for (const auto &attribute : attributes) {
            auto found = values.find(attribute->expr_id());
            if (found == values.end()) found = values.emplace(attribute->expr_id(),p::ValueId(next_value++)).first;
            p::ComparisonSemantics comparison;
            const auto key = hash_columns.find(attribute->expr_id());
            if (key != hash_columns.end()) {
                auto actual = key->second;
                actual.key_types = {attribute->data_type()};
                actual.comparisons = {native_physical::comparison(attribute->data_type())};
                require(p::same_hash_contract(key->second,actual),
                    "native Hash key ExprId type/comparison differs across regions");
                comparison = key->second.comparisons.front();
            }
            output.push_back({found->second,attribute->name(),attribute->data_type(),attribute->nullable(),p::ValueRole::Business,std::move(comparison)});
        }
        return output;
    };
    struct Encoding {
        std::shared_ptr<NativeBatchRDD> root;
        p::PhysicalNodeKind kind;
        Schema schema;
        std::shared_ptr<const p::PhysicalNode> selected_node;
    };
    std::map<p::NodeId,Encoding> encodings;
    std::optional<p::OutputRef> previous;
    std::optional<p::PhysicalOutput> previous_output;
    uint64_t task_count = 0;
    for (size_t ordinal = 0; ordinal < lineage.size(); ++ordinal) {
        const auto &region = lineage[ordinal];
        const auto source = std::dynamic_pointer_cast<NativeDataSourceRDD>(region.boundary);
        const auto shuffle = std::dynamic_pointer_cast<NativeShuffledRDD>(region.boundary);
        require(bool(source) != bool(shuffle), "native region requires its actual Source or Shuffle boundary");
        const bool final = ordinal + 1 == lineage.size();
        Schema output_schema;
        if (final) output_schema = native_rdd_task_output_schema(*region.root,storage_output_schema);
        else {
            const auto downstream = std::dynamic_pointer_cast<NativeShuffledRDD>(lineage[ordinal+1].boundary);
            require(downstream && downstream->parent() == region.root, "native Shuffle parent is not its preceding region");
            output_schema = downstream->input_schema();
            (void)native_rdd_task_output_schema(*region.root,output_schema);
        }
        p::OutputRef input_ref;
        p::PhysicalOutput external;
        Schema input_schema;
        if (source) {
            require(ordinal == 0, "native source occurs after a wide dependency");
            input_ref = {p::NodeId(next_node++),0};
            external = {0,p::DatasetId(next_dataset++),columns(source->region()->output())};
            input_schema = source->input()->definition().schema;
        } else {
            require(previous && previous_output && !graph.computations.empty(), "native Shuffle has no actual map computation");
            input_ref = *previous; external = *previous_output; input_schema = shuffle->input_schema();
            require(same_attributes(shuffle->parent()->region()->output(), region.root->input_boundary()->output()),
                "native Shuffle consumer schema/ExprIds differ from its actual producer");
        }
        const p::NodeId node_id = source && region.steps.empty() ? input_ref.node : p::NodeId(next_node++);
        p::NodeDescription description{node_id,{},{{0,p::DatasetId(next_dataset++),columns(region.root->region()->output())}},{},{}};
        p::FragmentRequest request; request.identity = identity; request.session = session; request.output_schema = output_schema;
        if (source && region.steps.empty()) {
            request.kind = p::PhysicalNodeKind::Source; request.source = p::SourceId(next_source++);
            request.selected_node = std::make_shared<p::SourceNode>(description,p::SourceSpec{*request.source});
        } else {
            p::InputPort input; input.port = 0; input.producer = input_ref; input.columns = external.columns;
            for (size_t i = 0; i < input.columns.size(); ++i)
                input.bindings.push_back({uint32_t(i),uint32_t(i),input.columns[i].value});
            description.inputs.push_back(input);
            p::FragmentInput fragment_input; fragment_input.port = 0; fragment_input.producer = input_ref;
            fragment_input.columns = external.columns; fragment_input.source_columns = external.columns;
            fragment_input.bindings = input.bindings; fragment_input.schema = input_schema;
            request.inputs.push_back(std::move(fragment_input));
            if (region.steps.empty()) {
                require(bool(shuffle), "empty native computation is not a real Shuffle reader");
                request.kind = p::PhysicalNodeKind::Exchange;
                p::ExchangeSpec spec;
                spec.buckets = uint32_t(shuffle->handle()->num_partitions());
                if (const auto &hash = shuffle->hash_binding()) {
                    spec.mode = p::ExchangeMode::Hash; spec.hash = hash->hash().physical_contract();
                    for (auto ordinal : hash->input_ordinals()) {
                        require(ordinal < external.columns.size(), "native Hash key ordinal exceeds its sealed input layout");
                        spec.keys.push_back({input_ref,ordinal,external.columns[ordinal].value});
                    }
                } else spec.mode = p::ExchangeMode::Gather;
                request.selected_node = std::make_shared<p::ExchangeNode>(description,spec);
            } else {
                request.kind = p::PhysicalNodeKind::PartitionLocal;
                p::LocalRegionSpec spec;
                for (const auto &step : region.steps) {
                    const p::RegionRef ref{session,p::RegionId(next_region++)};
                    description.regions.push_back(ref);
                    spec.steps.push_back({std::dynamic_pointer_cast<const e::ProjectExec>(step) ? p::LocalStepKind::Project : p::LocalStepKind::Filter,ref});
                }
                request.selected_node = std::make_shared<p::PartitionLocalNode>(description,spec);
            }
        }
        request.node = description;
        p::NodeValidationContext validation; validation.session = session;
        validation.resolve_output = [&](p::OutputRef ref) -> const p::PhysicalOutput & {
            require(ref == input_ref, "native region references an undeclared input slot"); return external;
        };
        request.selected_node->validate(validation);
        pc::PhysicalComputation computation; computation.id = next_computation++; computation.request = request;
        if (source) {
            const auto splits = source_splits(*source);
            const p::SourcePartitionDomain domain(source->input()->ranges(),source->input()->definition().empty_source);
            if (source->input()->definition().snapshot) graph.execution.snapshots.push_back(*source->input()->definition().snapshot);
            for (size_t i = 0; i < splits.size(); ++i) {
                pc::ComputationPartition part; part.id = uint32_t(i); part.partition_id = uint32_t(i);
                p::append_fixed_source_inputs(part.inputs,part.input_ports,domain,splits[i],source->input()->definition().parquet_read_schema,0);
                part.output_ports = {{0,OutputLayout::Single,1,0,0}};
                computation.partitions.push_back(std::move(part));
            }
        } else {
            auto &maps = graph.computations.back();
            require(maps.exchanges.empty() && maps.request.output_schema == input_schema &&
                !maps.partitions.empty() && maps.partitions.size() == size_t(shuffle->parent()->get_num_partitions()),
                "native Shuffle producer layout differs from its sealed parent domain");
            const auto exchange_id = next_exchange++;
            const auto &hash = shuffle->hash_binding();
            const auto buckets = uint32_t(shuffle->handle()->num_partitions());
            std::vector<uint32_t> key_fields;
            if (hash) {
                require(hash->hash().physical_contract().engine_version == duckdb::DuckDB::LibraryVersion() &&
                    hash->hash().physical_contract().algorithm == "duckdb_hash" && hash->hash().physical_contract().bucket_mapping == "unsigned_hash_modulo",
                    "native Hash binding does not select the actual Worker hash family");
                for (auto ordinal : hash->input_ordinals()) {
                    require(ordinal < input_schema.size(), "native Hash key ordinal exceeds producer Task layout");
                    key_fields.push_back(input_schema[ordinal].id);
                }
                require(!key_fields.empty(), "native Hash has no selected writer key fields");
            }
            maps.exchanges.emplace_back(exchange_id,0,hash ? ExchangeKind::Hash : ExchangeKind::Gather,buckets,0,key_fields);
            // The selected producer region stays intact; only its existing
            // Worker output sink owns native batch partitioning/materialization.
            for (auto &map : maps.partitions)
                map.output_ports = {{0,hash ? OutputLayout::Hash : OutputLayout::Single,buckets,0,0,key_fields}};
            for (uint32_t bucket = 0; bucket < buckets; ++bucket) {
                pc::ComputationPartition part; part.id = bucket; part.partition_id = bucket;
                PlanInput input; input.producer = ProducerPartition{maps.id,maps.partitions.front().id,bucket,0};
                input.shuffle = SharedShuffleRead{0,uint32_t(maps.partitions.size()),bucket + 1};
                part.inputs.push_back(std::move(input));
                part.input_ports = {{0,{0},hash ? PartitionReadKind::Shuffle : PartitionReadKind::Gather,exchange_id}};
                part.output_ports = {{0,OutputLayout::Single,1,0,0}};
                computation.partitions.push_back(std::move(part));
            }
        }
        require(computation.partitions.size() == size_t(region.root->get_num_partitions()),
            "native computation changed its true RDD partition domain");
        task_count += computation.partitions.size();
        require(task_count <= max_rdd_partition_entries, "native RDD task-domain capacity");
        encodings.emplace(node_id,Encoding{region.root,request.kind,output_schema,request.selected_node});
        graph.execution.result_stage = computation.id; graph.execution.result_port = 0;
        previous = p::OutputRef{node_id,0}; previous_output = description.outputs.front();
        graph.computations.push_back(std::move(computation));
    }
    require(previous && previous_output, "native RDD has no selected region");
    p::ResultContract result; result.root = *previous; result.columns = previous_output->columns;
    for (size_t i = 0; i < result.columns.size(); ++i)
        result.bindings.push_back({uint32_t(i),uint32_t(i),result.columns[i].value});
    graph.result = result;
    auto lowered = pc::lower_execution_regions(std::move(graph),{identity,session,{},{}},
        [&](const p::FragmentRequest &selected) {
            const auto found = encodings.find(selected.node.id);
            require(found != encodings.end(), "native encoder received an unknown selected region");
            const auto &encoding = found->second;
            require(selected.identity == identity && selected.session == session && selected.kind == encoding.kind &&
                selected.selected_node == encoding.selected_node && selected.output_schema == encoding.schema,
                "native RDD encoder received another selected compilation");
            auto compiled = compile_native_rdd_region(*encoding.root,encoding.schema);
            return p::EncodedPhysicalFragment{compiled.computation->fragment(),{{0,compiled.source_port}},compiled.computation};
        });
    require(lowered.execution.stages.size() == lineage.size(),
        "native RDD acquired or removed a real Shuffle materialization boundary");
    c::PlanSchema public_schema; std::vector<c::ExprId> expr_ids;
    for (const auto &attribute : root->region()->output()) {
        public_schema.fields.push_back({attribute->name(),attribute->data_type(),attribute->nullable(),attribute->metadata(),attribute->type_annotations()});
        expr_ids.push_back(attribute->expr_id());
    }
    CompiledQuery query(std::move(lowered.execution)); query.validation = std::move(lowered.validation);
    return {std::move(query),std::move(result),std::move(public_schema),std::move(expr_ids)};
}
} // namespace cspark
