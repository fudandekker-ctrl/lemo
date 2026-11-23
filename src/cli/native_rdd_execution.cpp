#include "cspark/cli/native_rdd_execution.hpp"
#include "cspark/execution/sql_execution_rdd.hpp"
#include "cspark/execution/basic_physical_operators.hpp"
#include "cspark/execution/datasources/v2/batch_scan_exec.hpp"
#include "cspark/spark_task/native_rdd.hpp"
#include "cspark/native_planning/task.hpp"
#include "cspark/master/execution_regions.hpp"
#include "cspark/plan/source_inputs.hpp"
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
}
NativeRDDExecution lower_native_rdd_execution(const std::shared_ptr<BatchRDD> &wrapped,
        physical::PlanIdentity identity, physical::SessionId session, const std::optional<Schema> &storage_output_schema) {
    require(bool(identity.plan) && bool(session), "native RDD EP requires its compilation identities");
    auto sql = std::dynamic_pointer_cast<e::SQLExecutionRDD>(wrapped);
    require(bool(sql) && typeid(*sql) == typeid(e::SQLExecutionRDD), "native RDD EP requires the true SQLExecutionRDD wrapper");
    auto captured_conf = sql->captured_execution_conf_scope();
    unmaterialized(sql);
    auto root = std::dynamic_pointer_cast<NativeBatchRDD>(sql->sql_rdd);
    require(bool(root), "SQLExecutionRDD has no known native Source/Narrow parent");
    one_to_one(sql, root);
    std::unordered_set<const BatchRDD *> seen;
    std::shared_ptr<NativeBatchRDD> node = root;
    size_t narrow_count = 0;
    for (;;) {
        require(seen.insert(node.get()).second, "cyclic native RDD lineage");
        unmaterialized(node);
        require(node->services() == root->services(), "native RDD lineage mixes query services");
        if (auto source = std::dynamic_pointer_cast<NativeDataSourceRDD>(node)) {
            require(source->dependencies()->empty(), "native source RDD has unexpected dependencies");
            require(&root->source_rdd() == source.get(), "native RDD source metadata differs from lineage");
            break;
        }
        auto narrow = std::dynamic_pointer_cast<NativeNarrowRDD>(node);
        require(bool(narrow), "unknown/exchange/join/source-free RDD is outside the native narrow EP domain");
        const auto parent = narrow->parent();
        one_to_one(narrow, parent);
        require(narrow->region()->children().size() == 1 && narrow->region()->children()[0]->fast_equals(*parent->region()),
            "native RDD region differs from the actual parent computation");
        ++narrow_count; node = parent;
    }
    const auto &source = root->source_rdd();
    const auto mapping=source.output_to_source_column();
    const auto scan_output=root->scan_boundary()->output();
    const auto &full_schema=source.input()->definition().schema;
    require(mapping.size()==scan_output.size() && mapping.size()==full_schema.size(),
        "native RDD EP requires its explicit complete source slot mapping");
    for (size_t i=0;i<mapping.size();++i)
        require(mapping[i]==i && encode_duckdb_storage_type(scan_output[i]->data_type())==full_schema[i].type &&
            (!full_schema[i].nullable || scan_output[i]->nullable()),
            "native RDD EP does not support a reordered/pruned or incompatible source slot mapping");
    const auto parts = source.partitions();
    require(!parts->empty() && parts->size() <= 10000, "native source RDD partition budget/domain");
    std::vector<p::PhysicalSourcePartition> splits;
    for (const auto &part : *parts) {
        auto selected = std::dynamic_pointer_cast<const NativeSourceRDDPartition>(part);
        require(bool(selected) && selected->input()->input() == source.input(), "native RDD partition has a foreign fixed input owner");
        splits.push_back(selected->input()->partition());
    }
    const p::SourcePartitionDomain domain(source.input()->ranges(), source.input()->definition().empty_source);
    p::validate_source_domain_partitions(domain, splits);

    uint64_t next_node=1, next_dataset=1, next_value=1, next_region=1, next_source=1;
    uint32_t next_computation=1;
    const p::SourceId input_source(next_source++);
    std::unordered_map<c::ExprId,p::ValueId,c::ExprIdHash> values;
    const auto columns = [&](const e::SparkPlan::Attributes &attributes) {
        p::Columns result;
        for (const auto &attribute : attributes) {
            auto found=values.find(attribute->expr_id());
            if (found==values.end()) found=values.emplace(attribute->expr_id(),p::ValueId(next_value++)).first;
            result.push_back({found->second,attribute->name(),attribute->data_type(),attribute->nullable(),p::ValueRole::Business,{}});
        }
        return result;
    };
    // A declared external input slot, not a hidden computation, Stage or PP.
    const p::PhysicalOutput external{0,p::DatasetId(next_dataset++),columns(root->scan_boundary()->output())};
    const p::OutputRef source_slot{p::NodeId(next_node++),0};
    std::vector<e::SparkPlan::Ptr> steps;
    for (auto physical=root->region(); !std::dynamic_pointer_cast<const e::datasources::v2::BatchScanExec>(physical);
            physical=physical->children().at(0)) {
        require(bool(std::dynamic_pointer_cast<const e::ProjectExec>(physical)) || bool(std::dynamic_pointer_cast<const e::FilterExec>(physical)),
            "unsupported physical operator in native RDD closed region");
        steps.push_back(physical);
    }
    require(steps.size()==narrow_count, "native physical region and RDD lineage have different narrow steps");
    std::reverse(steps.begin(),steps.end());
    const bool source_only=steps.empty();
    const p::NodeId root_id=source_only?source_slot.node:p::NodeId(next_node++);
    const p::OutputRef result_ref{root_id,0};
    const auto output_columns=columns(root->region()->output());
    p::NodeDescription description{root_id,{},{{0,p::DatasetId(next_dataset++),output_columns}},{},{}};
    p::FragmentRequest request;request.identity=identity;request.session=session;request.output_schema=native_rdd_task_output_schema(*root,storage_output_schema);
    if (source_only) {
        request.kind=p::PhysicalNodeKind::Source;request.source=input_source;
        request.selected_node=std::make_shared<p::SourceNode>(description,p::SourceSpec{input_source});
    } else {
        p::InputPort input;input.port=0;input.producer=source_slot;input.columns=external.columns;
        for (size_t i=0;i<external.columns.size();++i) input.bindings.push_back({uint32_t(i),uint32_t(i),external.columns[i].value});
        description.inputs.push_back(input);
        p::LocalRegionSpec spec;
        for (const auto &step : steps) {
            const p::RegionRef region{session,p::RegionId(next_region++)};
            description.regions.push_back(region);
            spec.steps.push_back({std::dynamic_pointer_cast<const e::ProjectExec>(step)?p::LocalStepKind::Project:p::LocalStepKind::Filter,region});
        }
        request.kind=p::PhysicalNodeKind::PartitionLocal;
        request.selected_node=std::make_shared<p::PartitionLocalNode>(description,spec);
        p::FragmentInput fragment_input;fragment_input.port=0;fragment_input.producer=source_slot;
        fragment_input.columns=external.columns;fragment_input.source_columns=external.columns;
        fragment_input.bindings=input.bindings;fragment_input.schema=source.input()->definition().schema;
        request.inputs.push_back(std::move(fragment_input));
    }
    request.node=description;
    // Prove selected Spec and its external slot against the actual registered
    // source layout. There is no DraftPhysicalPlan and no physical preparation.
    p::NodeValidationContext validation;
    validation.session=session;
    validation.resolve_output=[&](p::OutputRef ref)->const p::PhysicalOutput & {
        require(ref==source_slot,"native closed region references an undeclared external source slot");return external;
    };
    request.selected_node->validate(validation);

    pc::PhysicalComputationPlan computations;computations.identity=identity;computations.session=session;
    const auto computation_id=next_computation++;
    computations.execution.result_stage=computation_id;computations.execution.result_port=0;
    computations.execution.partition_count=uint32_t(parts->size());
    computations.execution.strategy_reason="Spark SQLExecutionRDD native narrow lineage / selected closed Task region";
    if (source.input()->definition().snapshot) computations.execution.snapshots.push_back(*source.input()->definition().snapshot);
    p::ResultContract result;result.root=result_ref;result.columns=output_columns;
    for (size_t i=0;i<output_columns.size();++i) result.bindings.push_back({uint32_t(i),uint32_t(i),output_columns[i].value});
    computations.result=result;
    pc::PhysicalComputation computation;computation.id=computation_id;computation.request=request;
    for (size_t i=0;i<parts->size();++i) {
        pc::ComputationPartition part;part.id=uint32_t(i);part.partition_id=uint32_t(i);
        p::append_fixed_source_inputs(part.inputs,part.input_ports,domain,splits[i],source.input()->definition().parquet_read_schema,0);
        part.output_ports={{0,OutputLayout::Single,1,0,0}};
        computation.partitions.push_back(std::move(part));
    }
    computations.computations.push_back(std::move(computation));
    auto lowered=pc::lower_execution_regions(std::move(computations),{identity,session,{},{}},
        [&](const p::FragmentRequest &selected) {
            require(selected.kind==request.kind && selected.identity==identity && selected.session==session &&
                selected.output_schema==request.output_schema && selected.selected_node==request.selected_node,
                "native RDD encoder received another selected compilation");
            auto compiled=compile_native_rdd_region(*root,storage_output_schema);
            return p::EncodedPhysicalFragment{compiled.computation->fragment(),{{0,compiled.source_port}},compiled.computation};
        });
    require(lowered.execution.stages.size()==1 && lowered.execution.stages[0].tasks.size()==parts->size(),
        "native narrow lineage unexpectedly acquired another materialization Stage");
    c::PlanSchema public_schema;std::vector<c::ExprId> expr_ids;
    for (const auto &attribute : root->region()->output()) {
        public_schema.fields.push_back({attribute->name(),attribute->data_type(),attribute->nullable(),attribute->metadata(),attribute->type_annotations()});
        expr_ids.push_back(attribute->expr_id());
    }
    CompiledQuery query(std::move(lowered.execution));query.validation=std::move(lowered.validation);
    return {std::move(query),std::move(result),std::move(public_schema),std::move(expr_ids)};
}
} // namespace cspark
