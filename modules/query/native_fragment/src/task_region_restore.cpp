#include "lemo/common/startup_trace.hpp"
#include "lemo/native_planning/offset.hpp"
#include "task_internal.hpp"
#include "lemo/duckdb/binding_environment.hpp"
#include <duckdb/main/client_context.hpp>
#include <duckdb/main/connection.hpp>
#include <limits>
#include <duckdb/main/http/http_transport_manager.hpp>
#include <duckdb/common/vector/flat_vector.hpp>
#include <duckdb/planner/operator/logical_set_operation.hpp>
#include <duckdb/planner/operator/logical_cteref.hpp>
#include <duckdb/planner/operator/logical_materialized_cte.hpp>
#include <duckdb/planner/planner.hpp>
#include <duckdb/planner/expression/bound_columnref_expression.hpp>
#include <duckdb/planner/binder.hpp>
#include <duckdb/parser/statement/logical_plan_statement.hpp>
#include <duckdb/main/client_context_state.hpp>
#include <duckdb/planner/operator/logical_extension_operator.hpp>
#include <duckdb/execution/operator/projection/physical_projection.hpp>
#include <duckdb/planner/expression/bound_reference_expression.hpp>
#include <duckdb/optimizer/optimizer_extension.hpp>
#include <duckdb/execution/physical_plan_generator.hpp>
#include <stdexcept>
#include <algorithm>
#include <mutex>
namespace lemo {
namespace d = duckdb;
using namespace native_task_detail;
namespace native_task_detail {
struct ShuffleSinkState : d::GlobalSinkState { uint64_t rows=0; };
class PhysicalShuffleSink : public d::PhysicalOperator {
public:
    PhysicalShuffleSink(d::PhysicalPlan &plan,NativeTaskOutputSink sink)
        : d::PhysicalOperator(plan,d::PhysicalOperatorType::EXTENSION,{d::LogicalType::BIGINT},1),sink_(std::move(sink)) {}
    d::unique_ptr<d::GlobalSinkState> GetGlobalSinkState(d::ClientContext &) const override {
        return d::make_uniq<ShuffleSinkState>();
    }
    bool IsSink() const override { return true; }
    bool IsSource() const override { return true; }
    bool SinkOrderDependent() const override { return true; }
    d::SinkResultType Sink(d::ExecutionContext &,d::DataChunk &batch,d::OperatorSinkInput &input) const override {
        // ParallelSink remains false. No additional collection, scheduler or
        // consumer buffer between the native pipeline and this Shuffle writer.
        sink_.append(batch);input.global_state.Cast<ShuffleSinkState>().rows+=batch.size();
        return d::SinkResultType::NEED_MORE_INPUT;
    }
protected:
    d::SourceResultType GetDataInternal(d::ExecutionContext &,d::DataChunk &chunk,d::OperatorSourceInput &) const override {
        *d::FlatVector::GetDataMutable<int64_t>(chunk.data[0])=sink_state->Cast<ShuffleSinkState>().rows;
        chunk.SetCardinality(1);return d::SourceResultType::FINISHED;
    }
private:
    NativeTaskOutputSink sink_;
};
class LogicalShuffleSink : public d::LogicalExtensionOperator {
public:
    LogicalShuffleSink(d::TableIndex index,NativeTaskOutputSink sink,d::unique_ptr<d::LogicalOperator> child)
        : index_(index),sink_(std::move(sink)) {
        child->ResolveOperatorTypes();
        const auto bindings=child->GetColumnBindings();
        for(size_t i=0;i<bindings.size();++i)expressions.push_back(
            d::make_uniq<d::BoundColumnRefExpression>(child->types[i],bindings[i]));
        children.push_back(std::move(child));types={d::LogicalType::BIGINT};
    }
    d::string GetExtensionName() const override { return "lemo_shuffle_sink"; }
    bool SupportSerialization() const override { return false; }
    d::vector<d::ColumnBinding> GetColumnBindings() override { return GenerateColumnBindings(index_,1); }
    d::vector<d::TableIndex> GetTableIndex() const override { return {index_}; }
    d::PhysicalOperator &CreatePlan(d::ClientContext &,d::PhysicalPlanGenerator &planner) override {
        auto *input=&planner.CreatePlan(*children[0]);
        bool identity=expressions.size()==input->GetTypes().size();
        d::vector<d::LogicalType> payload_types;
        for(size_t i=0;i<expressions.size();++i) {
            payload_types.push_back(expressions[i]->GetReturnType());
            identity=identity && expressions[i]->GetExpressionType()==d::ExpressionType::BOUND_REF &&
                expressions[i]->Cast<d::BoundReferenceExpression>().Index()==i;
        }
        if(!identity) {
            auto &projection=planner.Make<d::PhysicalProjection>(std::move(payload_types),std::move(expressions),estimated_cardinality);
            projection.children.push_back(*input);input=&projection;
        }
        auto &sink=planner.Make<PhysicalShuffleSink>(sink_);sink.children.push_back(*input);return sink;
    }
protected:
    void ResolveTypes() override { types={d::LogicalType::BIGINT}; }
private:
    d::TableIndex index_;
    NativeTaskOutputSink sink_;
};
// Parquet's LazyMultiFileList retains its binding ClientContext. Keep every
// region binding context alive for the outer query, including deferred scans.
struct RegionConnections : d::ClientContextState {
    std::vector<d::unique_ptr<d::Connection>> connections;
    void QueryEnd() override { connections.clear(); }
};

static bool single_use_region(const NativeTaskRegion &region) {
    if (region.outputs.size() != 1) return false;
    std::vector<unsigned> uses(region.nodes.size());
    ++uses.at(region.outputs.front().node - 1);
    for (const auto &node : region.nodes) {
        if (node.shared || node.partition_id || node.fragment.format_version == 101 ||
            is_native_region(node.fragment) || is_native_sample(node.fragment) || is_native_tail(node.fragment))
            return false;
        for (const auto &input : node.inputs) {
            if (!input.nodes.empty()) return false;
            if (input.node) ++uses.at(input.node - 1);
        }
    }
    return std::all_of(uses.begin(), uses.end(), [](auto count) { return count == 1; });
}

d::unique_ptr<d::LogicalOperator> restore_execution_region(d::Connection &connection,
    const NativeTaskFragment &fragment, const std::vector<NativeFileInput> &inputs, bool metadata,
    const NativeTaskOutputFactory &outputs, const TaskComputationBase *cached,
    std::optional<NativeRegionRecipeSelection> recipe, std::optional<uint32_t> sample_partition) {
    const char *role = metadata ? "master" : "worker";
    StartupTrace restore_timing(role, "native_region.restore");
    const auto decoded = cached ? NativeTaskRegion{} : decode_native_region(fragment);
    const auto &region = cached ? *cached->region() : decoded;
    if (sample_partition && !std::any_of(region.nodes.begin(), region.nodes.end(),
            [](const auto &node) { return is_native_sample(node.fragment); }))
        throw std::invalid_argument("foreign Sample partition override");
    auto lifetime = connection.context->registered_state->GetOrCreate<RegionConnections>("lemo_execution_region_connections_v1");
    lifetime->connections.clear();
    RegionIndexes indexes;
    const bool single_use = !metadata && !recipe && single_use_region(region);
    indexes.enabled = single_use;
    size_t live_plans = 0;
    std::vector<std::shared_ptr<NativeLogicalPlan>> plans;
    std::map<uint32_t,std::shared_ptr<NativeLogicalPlan>> definitions;
    for (const auto &node : region.nodes) {
        {
            StartupTrace timing(role, "native_region.connection");
            lifetime->connections.push_back(d::make_uniq<d::Connection>(*connection.context->db));
        }
        auto &local = *lifetime->connections.back();
        d::HTTPTransportManager::SetInterruptOwner(*local.context, *connection.context);
        if(lifetime->connections.size()>1)
            inherit_native_fragment_inputs(*lifetime->connections[lifetime->connections.size()-2],local);
        const auto sample = is_native_sample(node.fragment) ?
            (cached ? cached->children().at(plans.size()) : make_task_computation_base(node.fragment)) : nullptr;
        RegionPlans internal;
        std::vector<NativeFileInput> external;
        for (const auto &binding : node.inputs) {
            if (binding.node) internal.emplace(binding.port, plans.at(binding.node - 1));
            else if (!binding.nodes.empty()) {
                auto combined = std::make_shared<NativeLogicalPlan>();
                local.context->RunFunctionInTransaction([&] {
                    auto binder = d::Binder::CreateBinder(*local.context);
                    d::vector<d::unique_ptr<d::LogicalOperator>> children;
                    for (auto parent : binding.nodes) {
                        auto child = copy_native_logical_plan(*binder, *plans.at(parent - 1));
                        if (children.empty()) { combined->types=child.types; combined->names=child.names; }
                        else if (combined->types != child.types) throw std::invalid_argument("region concatenation types differ");
                        combined->shared_references.insert(child.shared_references.begin(),child.shared_references.end());
                        children.push_back(std::move(child.root));
                    }
                    combined->root=d::make_uniq<d::LogicalSetOperation>(binder->GenerateTableIndex(),
                        combined->types.size(),std::move(children),d::LogicalOperatorType::LOGICAL_UNION,true,false);
                    combined->root->ResolveOperatorTypes();
                });
                internal.emplace(binding.port,std::move(combined));
            } else if (metadata) {
                TaskFragmentReader reader(local, sample ? sample->children().front()->fragment() : node.fragment);
                const auto &definitions = reader.sources();
                auto definition=*std::find_if(definitions.begin(),definitions.end(),[&](const auto &s){return s.port==binding.port;});
                definition.port = 1024+binding.external;
                register_native_fragment_source(local,definition);
                auto query = local.TableFunction(native_source_function(definition.port))->GetQueryNode();
                auto plan = std::make_shared<NativeLogicalPlan>();
                local.context->RunFunctionInTransaction([&] {
                    auto binder = d::Binder::CreateBinder(*local.context);
                    auto bound = binder->Bind(*query);
                    plan->root = std::move(bound.plan); plan->types = std::move(bound.types); plan->names = std::move(bound.names);
                });
                internal.emplace(binding.port,std::move(plan));
            } else {
                const auto found = std::find_if(inputs.begin(), inputs.end(),
                    [&](const auto &input) { return input.port == binding.external; });
                if (found == inputs.end()) throw std::invalid_argument("region external file input missing");
                auto input = *found; input.port = binding.port; input.native_port=1024+binding.external; external.push_back(std::move(input));
            }
        }
        auto plan = std::make_shared<NativeLogicalPlan>();
        const auto partition = recipe && node.computation_identity == recipe->computation_identity ?
            std::optional<uint32_t>(recipe->partition) : node.partition_id;
        if (node.fragment.format_version == 101) {
            if (!partition) throw std::invalid_argument("MERGE target ID occurrence is missing its input partition");
            plan->root = restore_task_node(local, node.fragment, external, internal, metadata,
                &plan->shared_references);
            bind_native_task_partition(*plan->root, *partition);
        } else if (sample) {
            const auto selected = sample_partition ? sample_partition : partition;
            plan->root = restore_task_node(local, sample->fragment(), external, internal, metadata,
                &plan->shared_references, selected, nullptr, sample.get());
        } else if (partition) {
            if (!external.empty() || !internal.empty()) throw std::invalid_argument("partition recipe acquired external inputs");
            plan->root = restore_task_tree(local,node.fragment,{}, {}, {},
                node.fragment.collection_partitions ? partition : std::optional<uint32_t>{},
                node.fragment.range_input ? partition : std::optional<uint32_t>{}, {}, {}, {});
        } else {
            // In this tree every internal edge consumes its producer once.
            // A local binder cannot account for a still-live sibling's indexes.
            if (single_use) {
                for (const auto &input : node.inputs) {
                    if (input.node) --live_plans;
                }
                ++live_plans;
                indexes.sole_intermediate = live_plans == 1 && plans.size() + 1 < region.nodes.size();
            }
            plan->root = restore_task_node(local, node.fragment, external, internal, metadata,
                &plan->shared_references, {}, single_use ? &indexes : nullptr);
        }
        plan->binding_environment=capture_native_binding_environment(local);
        plan->types = plan->root->types;
        for (const auto &field : node.fragment.output_schema) plan->names.emplace_back(field.name);
        if (node.shared) {
            const auto token = static_cast<uint32_t>(plans.size()+1);
            definitions.emplace(token, plan);
            auto reference = std::make_shared<NativeLogicalPlan>();
            reference->types = plan->types; reference->names = plan->names;
            reference->root = d::make_uniq<d::LogicalCTERef>(d::TableIndex(0), d::TableIndex(0),
                reference->types, reference->names);
            reference->root->ResolveOperatorTypes();
            reference->shared_references.emplace(d::TableIndex(0), token);
            plan = std::move(reference);
        }
        plans.push_back(std::move(plan));
    }
    inherit_native_fragment_inputs(*lifetime->connections.back(),connection);
    d::unique_ptr<d::LogicalOperator> root;
    std::map<d::TableIndex,uint32_t> root_references;
    if (!metadata && outputs) {
        connection.context->RunFunctionInTransaction([&] {
        auto binder = indexes.enabled ? indexes.allocator : d::Binder::CreateBinder(*connection.context);
        d::vector<d::unique_ptr<d::LogicalOperator>> sinks;
        // Share the binder's index space across the independent native tails.
        for (const auto &out : region.outputs) {
            auto &source = *plans.at(out.node - 1);
            if (indexes.enabled && !source.binding_environment.empty())
                adopt_native_binding_environment(*connection.context, source.binding_environment);
            auto plan = indexes.enabled ? std::move(source) : copy_native_logical_plan(*binder, source);
            root_references.insert(plan.shared_references.begin(),plan.shared_references.end());
            plan.root->ResolveOperatorTypes();
            auto sink=outputs(out.port,plan.types);
            if (!sink.append) throw std::invalid_argument("missing Shuffle output sink");
            sinks.push_back(d::make_uniq<LogicalShuffleSink>(binder->GenerateTableIndex(),std::move(sink),std::move(plan.root)));
        }
        root=d::make_uniq<d::LogicalSetOperation>(binder->GenerateTableIndex(),1,std::move(sinks),
            d::LogicalOperatorType::LOGICAL_UNION,true);
        root->ResolveOperatorTypes();
        });
    } else {
        if (!metadata && region.outputs.size() != 1)
            throw std::invalid_argument("multi-output region requires Shuffle sinks");
        const auto selected=region.outputs.front().node-1;
        root=std::move(plans.at(selected)->root); root_references=plans.at(selected)->shared_references;
    }
    // Producer copies may rebind registered source proxies in this context.
    inherit_native_fragment_inputs(*lifetime->connections.back(),connection);
    if (!definitions.empty()) connection.context->RunFunctionInTransaction([&] {
        auto binder = d::Binder::CreateBinder(*connection.context);
        // Seed the final tree before copying producers into this one index space.
        d::LogicalPlanStatement statement(std::move(root));
        auto bound = binder->Bind(static_cast<d::SQLStatement &>(statement));
        root = std::move(bound.plan);
        std::map<uint32_t,NativeLogicalPlan> producers;
        std::map<uint32_t,d::TableIndex> owners;
        for (auto &entry : definitions) {
            producers.emplace(entry.first, copy_native_logical_plan(*binder, *entry.second));
            owners.emplace(entry.first, binder->GenerateTableIndex());
        }
        const auto bind_references = [&](d::LogicalOperator &tree, const std::map<d::TableIndex,uint32_t> &references) {
            size_t found = 0;
            const auto visit = [&](const auto &self, d::LogicalOperator &op) -> void {
                if (op.type == d::LogicalOperatorType::LOGICAL_CTE_REF) {
                    auto &ref = op.Cast<d::LogicalCTERef>();
                    const auto entry = references.find(ref.table_index);
                    if (entry != references.end()) { ref.cte_index = owners.at(entry->second); ++found; }
                }
                for (auto &child : op.children) self(self, *child);
            };
            visit(visit,tree);
            if (found != references.size()) throw std::invalid_argument("region shared reference lost");
        };
        bind_references(*root, root_references);
        for (auto &entry : producers) bind_references(*entry.second.root, entry.second.shared_references);
        // Topological nesting gives each producer exactly one owner, including
        // producers that themselves consume an earlier shared computation.
        for (auto entry = producers.rbegin(); entry != producers.rend(); ++entry) {
            auto &producer = entry->second;
            root = d::make_uniq<d::LogicalMaterializedCTE>(d::Identifier("lemo_shared_" + std::to_string(entry->first)),
                owners.at(entry->first), producer.types.size(), std::move(producer.root), std::move(root),
                d::CTEMaterialize::CTE_MATERIALIZE_ALWAYS);
        }
        root->ResolveOperatorTypes();
        if (!outputs) d::Planner::VerifyPlan(*connection.context, root);
    });
    std::vector<std::pair<const d::LogicalOperator *,size_t>> pending{{root.get(),1}};
    while (!pending.empty()) {
        const auto item = pending.back(); pending.pop_back();
        if (item.second > 1024) throw std::invalid_argument("native execution region depth limit");
        for (const auto &child : item.first->children) pending.emplace_back(child.get(),item.second + 1);
    }
    return root;
}
}
NativeRegionRecipeSelection qualify_native_region_recipe(const TaskComputationBase &computation,
        uint32_t partitions, uint32_t partition) {
    const auto &region = computation.region();
    const auto &fragment = computation.fragment();
    if (!region || region->version != 4 || !fragment.sources.empty() ||
            !partitions || partitions > 10000 || partition >= partitions || region->outputs.size() != 1)
        throw std::invalid_argument("native direct Region requires one bounded source recipe domain");
    uint32_t identity = 0;
    for (const auto &node : region->nodes) {
        const bool range = bool(node.fragment.range_input);
        const bool collection = bool(node.fragment.collection_partitions);
        if (!range && !collection) {
            if (node.partition_id || node.computation_identity)
                throw std::invalid_argument("native direct Region has a foreign recipe family");
            continue;
        }
        const auto count = range ? node.fragment.range_input->partitions : node.fragment.collection_partitions;
        if (identity || range == collection || !node.computation_identity || !node.partition_id ||
                *node.partition_id >= count || count != partitions || !node.inputs.empty() ||
                !node.fragment.sources.empty())
            throw std::invalid_argument("native direct Region requires one matching source recipe");
        identity = node.computation_identity;
    }
    if (!identity) throw std::invalid_argument("native direct Region has no source recipe");
    return {identity, partition, partitions};
}

NativeLogicalPlan restore_native_task_plan(d::Connection &connection,const NativeTaskFragment &fragment) {
    if (is_native_tail(fragment) || is_native_sample(fragment)) {
        NativeLogicalPlan result;
        result.root = restore_task_node(connection, fragment, {}, {}, true, nullptr);
        result.types = result.root->types;
        for (const auto &field : fragment.output_schema) result.names.emplace_back(field.name);
        return result;
    }
    if(is_native_range_sample(fragment) || is_native_range_map(fragment)) {
        const auto checked=make_task_computation_base(fragment);
        auto input=std::make_shared<NativeLogicalPlan>(restore_native_task_plan(connection,checked->children().front()->fragment()));
        return checked->range_sample()?native_range_sample_plan(connection,std::move(input),*checked->range_sample(),0):
            native_range_map_plan(connection,std::move(input),*checked->range_map());
    }
    if (is_native_region(fragment)) {
        const auto checked = make_task_computation_base(fragment);
        NativeLogicalPlan result; result.root = restore_execution_region(connection, fragment, {}, true, {}, checked.get());
        result.types = result.root->types;
        for (const auto &field : fragment.output_schema) result.names.emplace_back(field.name);
        return result;
    }
    validate_native_task_fragment(fragment);
    std::vector<NativeFragmentInput> inputs;
    TaskFragmentReader reader(connection, fragment);
    for (auto definition : reader.sources()) {
        register_native_fragment_source(connection,definition);
        auto query=connection.TableFunction(native_source_function(definition.port))->GetQueryNode();
        inputs.push_back({std::move(definition),std::move(query)});
    }
    NativeLogicalPlan result;
    result.root=reader.restore(inputs, nullptr, {});
    if(fragment.range && fragment.range->role==NativeRangeRole::Route) {
        for(size_t i=0;i<fragment.range->bucket_column;++i)result.names.emplace_back(fragment.output_schema[i].name);
        result.names.emplace_back(fragment.range->sampled?"__range_key":"__range_low");result.names.emplace_back(fragment.range->sampled?"__range_bounds":"__range_high");
    } else for(const auto &field:fragment.output_schema)result.names.emplace_back(field.name);
    result.types=result.root->types;
    return result;
}
} // namespace lemo
