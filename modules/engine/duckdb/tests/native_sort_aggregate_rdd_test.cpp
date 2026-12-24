#include "gtest_runner.hpp"
#include "lemo/cli/detail/native_rdd_lowering.hpp"
#include "../../../../tests/native_sort_aggregate_fixture.hpp"
#include "lemo/master/task_scheduler.hpp"
#include "lemo/cli/planning_runtime_bootstrap.hpp"
#include "lemo/execution/limit.hpp"
#include "lemo/execution/generate_exec.hpp"
#include "lemo/execution/range_exec.hpp"
#include "lemo/execution/rdd_scan_exec.hpp"
#include "lemo/catalyst/expressions/generators.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include "lemo/catalyst/plans/logical/range.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include "lemo/duckdb/types.hpp"
#include "../../../query/lowering/physical/src/physical_compilation.hpp"
#include <duckdb/planner/expression/bound_columnref_expression.hpp>
#include <duckdb/planner/expression/bound_constant_expression.hpp>
#include <duckdb/planner/operator/logical_filter.hpp>
#include <duckdb/planner/operator/logical_order.hpp>
#include <duckdb/planner/operator/logical_projection.hpp>
#include <iostream>
#include <cstdlib>
#include <exception>
namespace {
using namespace lemo;
namespace f=test::sort_aggregate;
struct Directory {
    std::filesystem::path path;
    Directory() {
        auto pattern=(std::filesystem::temp_directory_path()/"lemo-sort-aggregate-XXXXXX").string();
        std::vector<char> name(pattern.begin(),pattern.end());name.push_back('\0');
        const auto *created=::mkdtemp(name.data());
        if(!created)throw std::runtime_error("SortAggregate fixture directory");
        path=created;
    }
    ~Directory() {
        if(std::uncaught_exceptions() || ::testing::Test::HasFailure()) {
            std::cerr<<"SortAggregate fixture retained: "<<path<<'\n';return;
        }
        std::error_code error;std::filesystem::remove_all(path,error);
        if(error)ADD_FAILURE()<<"cannot remove SortAggregate fixture "<<path<<": "<<error.message();
    }
};
void factory_lineage_role(const NativeTaskFragment &fragment,const NativeTaskFragment &ordinary) {
    namespace p=physical;
    p::Columns columns;
    for(size_t i=0;i<fragment.output_schema.size();++i) {
        const auto &field=fragment.output_schema.at(i);
        columns.push_back({p::ValueId(i+1),field.name,decode_duckdb_type(field.type),field.nullable,p::ValueRole::Business,{}});
    }
    const p::OutputRef producer{p::NodeId(901),0};
    p::InputPort input;input.port=0;input.producer=producer;input.columns=columns;
    input.domain=p::ConsumptionDomain::PerPartition;
    for(size_t i=0;i<columns.size();++i)input.bindings.push_back({uint32_t(i),uint32_t(i),columns.at(i).value});
    p::NodeDescription description{p::NodeId(902),{input},{{0,p::DatasetId(903),columns}},{},{}};
    p::OrderSpec order;order.scope=p::OrderScope::PartitionLocal;
    order.keys.push_back({{producer,0,columns.at(0).value},false,true,columns.at(0).comparison});
    p::FragmentRequest request;request.identity={p::PlanId(904),0};request.session=p::SessionId(905);
    request.kind=p::PhysicalNodeKind::Sort;request.node=description;request.hash_lineage=true;
    request.selected_node=std::make_shared<p::SortNode>(description,order);request.synthetic_order=order;
    request.output_schema=fragment.output_schema;
    p::FragmentInput source;source.port=0;source.producer=producer;source.columns=columns;source.source_columns=columns;
    source.schema=fragment.sources.at(0).schema;source.bindings=input.bindings;request.inputs.push_back(std::move(source));
    const auto factory=[&](const p::FragmentRequest &) {
        return p::EncodedPhysicalFragment{fragment,{{0,fragment.sources.at(0).port}},{}};
    };
    f::check(p::compilation::compile_fragment(request,factory).fragment.format_version==66,
        "actual selected PartitionLocal Sort with explicit lineage was rejected");
    auto changed=request;changed.hash_lineage=false;
    f::rejects([&]{p::compilation::compile_fragment(changed,factory);});
    changed=request;changed.kind=p::PhysicalNodeKind::Limit;
    p::SliceSpec slice;slice.limit=1;slice.role=p::SliceRole::LocalCandidate;
    changed.selected_node=std::make_shared<p::LimitNode>(description,slice);changed.synthetic_order.reset();
    f::rejects([&]{p::compilation::compile_fragment(changed,factory);});
    changed=request;auto global=order;global.scope=p::OrderScope::Global;
    changed.selected_node=std::make_shared<p::SortNode>(description,global);changed.synthetic_order=global;
    f::rejects([&]{p::compilation::compile_fragment(changed,factory);});
    f::rejects([&]{p::compilation::compile_fragment(request,[&](const p::FragmentRequest &actual) {
        auto encoded=factory(actual);encoded.fragment.output_lineage.clear();return encoded;
    });});
    const auto old_factory=[&](const p::FragmentRequest &) {
        return p::EncodedPhysicalFragment{ordinary,{{0,ordinary.sources.at(0).port}},{}};
    };
    f::rejects([&]{p::compilation::compile_fragment(request,old_factory);});
    changed=request;changed.hash_lineage=false;
    f::check(p::compilation::compile_fragment(changed,old_factory).fragment.format_version==ordinary.format_version,
        "ordinary selected Sort no longer accepts its original format39/40");
}
void restore_lineage(const std::shared_ptr<const NativeRDDPlanningServices> &services,
        const NativeTaskFragment &fragment) {
    auto session=services->open_compile_session();
    const auto encoded=encode_native_task_fragment(fragment);
    const auto decoded=decode_native_task_fragment(encoded);
    f::check(same_native_task_fragment(fragment,decoded),"local Sort lineage wire roundtrip changed the frozen fragment");
    auto restored=restore_native_task_plan(session->connection(),decoded);
    f::check(restored.root && restored.root->types.size()==fragment.output_schema.size(),
        "local Sort lineage restore changed its output layout");
}
void lineage_codec(execution::PlanningBorrow<const NativeAggregatePlanningRDD> rdd) {
    const auto schema=prepare_native_rdd_output_schema(*rdd);
    const auto selected = compile_native_aggregate_output_sort(*rdd, schema).computation->fragment();
    auto session = rdd->services()->open_compile_session();
    auto plan = restore_native_task_plan(session->connection(), selected);
    const auto ordinary = native_task_fragment(
        serialize_native_local_pipeline_fragment(session->connection(), plan), selected.sources, schema);
    const auto native = serialize_native_local_sort_lineage_fragment(session->connection(), plan);
    const auto fragment = native_task_fragment(native, selected.sources, schema);
    f::check(fragment.format_version==66 && native_task_validation_class(fragment)==82 &&
        fragment.state_codec==ordinary.state_codec && fragment.partitioning.scope==NativePartitionScope::RowLocal &&
        !fragment.output_lineage.empty(),"local Sort lineage requires its distinct format/capability and native state identity");
    f::check(fragment.output_lineage.at(0).output==schema.at(0).id &&
        fragment.output_lineage.at(0).source.port==fragment.sources.at(0).port &&
        fragment.output_lineage.at(0).source.field==fragment.sources.at(0).schema.at(0).id,
        "actual grouping slot did not retain its exact source field across local Sort");
    restore_lineage(rdd->services(),fragment);
    auto changed=fragment;changed.output_lineage.at(0).source.port+=1;
    f::rejects([&]{restore_lineage(rdd->services(),changed);});
    changed=fragment;changed.output_lineage.at(0).source.field=fragment.sources.at(0).schema.at(1).id;
    f::rejects([&]{restore_lineage(rdd->services(),changed);});
    changed=fragment;changed.output_lineage.clear();
    f::rejects([&]{restore_lineage(rdd->services(),changed);});
    changed=fragment;changed.output_lineage.at(0).output=schema.at(1).id;
    f::rejects([&]{restore_lineage(rdd->services(),changed);});
    changed=fragment;changed.sources.at(0).schema.at(0).type={StorageTypeId::Integer};
    changed.output_schema.at(0).type={StorageTypeId::Integer};
    f::rejects([&]{restore_lineage(rdd->services(),changed);});
    changed=fragment;changed.state_codec=!changed.state_codec;
    f::rejects([&]{restore_lineage(rdd->services(),changed);});
    auto mixed=native;mixed.local_pipeline=false;
    f::rejects([&]{finalize_native_task_fragment(mixed,ordinary.sources,schema);});
    mixed=native;mixed.aggregate_lineage=true;
    f::rejects([&]{finalize_native_task_fragment(mixed,ordinary.sources,schema);});
    mixed=native;mixed.local_sort_lineage=false;
    f::rejects([&]{finalize_native_task_fragment(mixed,ordinary.sources,schema);});
    // The ordinary entry remains format39/40: selecting lineage is explicit.
    f::check(ordinary.format_version==(ordinary.state_codec?40U:39U),
        "local Sort lineage silently reinterpreted the ordinary Sort codec");
    auto illegal=restore_native_task_plan(session->connection(),ordinary);
    auto limit=test::native_rdd::make<execution::LocalLimitExec>(1,rdd->region());
    illegal.root=compile_native_limit(*limit,std::move(illegal.root));
    f::rejects([&]{serialize_native_local_sort_lineage_fragment(session->connection(),illegal);});
    auto no_order=restore_native_task_plan(session->connection(),ordinary);
    const auto remove_order=[&](const auto &self,duckdb::unique_ptr<duckdb::LogicalOperator> &node)->bool {
        if(node->type==duckdb::LogicalOperatorType::LOGICAL_ORDER_BY) {
            auto child=std::move(node->children.at(0));node=std::move(child);return true;
        }
        return node->children.size()==1 && self(self,node->children.front());
    };
    f::check(remove_order(remove_order,no_order.root),"negative codec fixture omitted its actual Sort");
    f::rejects([&]{serialize_native_local_sort_lineage_fragment(session->connection(),no_order);});
    if(fragment.state_codec) {
        auto state_order=restore_native_task_plan(session->connection(),ordinary);
        auto *node=state_order.root.get();
        while(node->type!=duckdb::LogicalOperatorType::LOGICAL_ORDER_BY && node->children.size()==1)
            node=node->children.front().get();
        f::check(node->type==duckdb::LogicalOperatorType::LOGICAL_ORDER_BY,"state-order fixture lost actual Sort");
        auto &order=node->Cast<duckdb::LogicalOrder>();
        auto &input=*node->children.at(0);
        const auto bindings=input.GetColumnBindings();
        const auto state=std::find_if(input.types.begin(),input.types.end(),[](const auto &type){return type.IsAggregateState();});
        f::check(state!=input.types.end(),"state-order fixture lost its actual native state type");
        const auto slot=size_t(state-input.types.begin());
        order.orders.at(0).expression=duckdb::make_uniq<duckdb::BoundColumnRefExpression>(*state,bindings.at(slot));
        f::rejects([&]{serialize_native_local_sort_lineage_fragment(session->connection(),state_order);});
    } else {
        factory_lineage_role(fragment,ordinary);
        // A real native projection changes binding identities. Repeated direct
        // key aliases retain the same input slot; a computed slot has no proof.
        auto projected=restore_native_task_plan(session->connection(),ordinary);
        const auto bindings=projected.root->GetColumnBindings();
        duckdb::vector<duckdb::unique_ptr<duckdb::Expression>> expressions;
        expressions.push_back(duckdb::make_uniq<duckdb::BoundColumnRefExpression>(projected.root->types.at(0),bindings.at(0)));
        expressions.push_back(duckdb::make_uniq<duckdb::BoundColumnRefExpression>(projected.root->types.at(1),bindings.at(1)));
        expressions.push_back(duckdb::make_uniq<duckdb::BoundConstantExpression>(duckdb::Value::BIGINT(7)));
        expressions.push_back(duckdb::make_uniq<duckdb::BoundColumnRefExpression>(projected.root->types.at(0),bindings.at(0)));
        auto projection=duckdb::make_uniq<duckdb::LogicalProjection>(duckdb::TableIndex(100000),std::move(expressions));
        projection->children.push_back(std::move(projected.root));
        projected.root=std::move(projection);projected.root->ResolveOperatorTypes();
        auto filter=duckdb::make_uniq<duckdb::LogicalFilter>(duckdb::make_uniq<duckdb::BoundConstantExpression>(duckdb::Value::BOOLEAN(true)));
        filter->children.push_back(std::move(projected.root));projected.root=std::move(filter);projected.root->ResolveOperatorTypes();
        projected.types=projected.root->types;
        auto aliases=native_intermediate_schema(projected.types);aliases.at(0).name="direct_key";aliases.at(3).name="same_key_again";
        projected.names.clear();for(const auto &field:aliases)projected.names.emplace_back(field.name);
        const auto encoded=native_task_fragment(serialize_native_local_sort_lineage_fragment(session->connection(),projected),ordinary.sources,aliases);
        f::check(encoded.output_lineage.size()==3 && encoded.output_lineage.at(0).output==aliases.at(0).id &&
            encoded.output_lineage.at(1).output==aliases.at(1).id && encoded.output_lineage.at(2).output==aliases.at(3).id &&
            encoded.output_lineage.at(0).source.port==encoded.output_lineage.at(2).source.port &&
            encoded.output_lineage.at(0).source.field==encoded.output_lineage.at(2).source.field &&
            encoded.output_lineage.at(1).source.field!=encoded.output_lineage.at(0).source.field,
            "duplicate direct aliases or a computed slot fabricated native key lineage");
        restore_lineage(rdd->services(),encoded);
        auto fabricated=encoded;fabricated.output_lineage.push_back({aliases.at(2).id,encoded.output_lineage.at(0).source});
        f::rejects([&]{restore_lineage(rdd->services(),fabricated);});
        fabricated=encoded;std::swap(fabricated.output_lineage.at(0).source,fabricated.output_lineage.at(1).source);
        f::rejects([&]{restore_lineage(rdd->services(),fabricated);});
    }
}
void exercise(const TableDefinition &fixed,bool complete) {
    auto access=execution::CurrentAccess::get();
    f::Fixture fixture(access,fixed,true,complete);
    for(const auto &rdd:fixture.aggregates) {
        const auto &binding=*rdd->phase_binding();
        auto actual=test::native_rdd::cast<execution::aggregate::SortAggregateExec>(rdd->region());
        f::check(actual && !binding.required_input_ordering().empty() && !binding.output_ordering().empty(),
            "actual SortAggregate phase lost its input/output ordering certificates");
        f::check(binding.phase()==(complete?catalyst::AggregateMode::Complete:
            (rdd==fixture.aggregates.at(0)?catalyst::AggregateMode::Final:catalyst::AggregateMode::Partial)),
            "original replacement changed aggregate phase identity");
        const auto schema=prepare_native_rdd_output_schema(*rdd);
        const auto core=compile_native_aggregate_core(*rdd,schema);
        const auto order=compile_native_aggregate_output_sort(*rdd,schema);
        f::check(core.computation && order.computation && core.output_layout && order.output_layout,
            "actual SortAggregate did not produce both independent native computations");
        const auto &sort=order.computation->fragment();
        const auto expected_sort_format = binding.phase() == catalyst::AggregateMode::Final ? 66 :
            binding.phase() == catalyst::AggregateMode::Partial ? 40 : 39;
        if (sort.format_version != expected_sort_format)
            throw std::runtime_error("unexpected SortAggregate output Sort format " + std::to_string(sort.format_version));
        f::check(sort.output_schema == schema && sort.partitioning.scope == NativePartitionScope::RowLocal,
            "output ordering changed the exact sealed layout or local partition scope");
        if (expected_sort_format == 66)
            f::check(!sort.output_lineage.empty(), "Final output Sort lost its Hash key lineage");
        f::check(core.computation->fragment().output_schema==schema &&
            core.output_layout->business_to_storage()==order.output_layout->business_to_storage(),
            "core/local Sort changed business ordinals or native state storage slots");
        if(binding.phase()==catalyst::AggregateMode::Partial) {
            f::check(core.computation->fragment().partitioning.scope==NativePartitionScope::PartialAggregate &&
                sort.format_version==40 && sort.state_codec,
                "Partial lost local aggregate/state-preserving Sort capabilities");
            for(auto ordinal:binding.buffer_output_ordinals())
                f::check(core.computation->fragment().output_schema.at(ordinal)==sort.output_schema.at(ordinal),
                    "local ordering changed a native aggregate state payload slot");
        }
        lineage_codec(rdd);
        auto request=f::request(*actual);
        request.aggregate_expressions.at(0)=test::native_rdd::make<catalyst::AggregateExpression>(
            request.aggregate_expressions.at(0)->aggregate_function(),catalyst::AggregateMode::PartialMerge,false);
        f::rejects([&]{fixture.backend->sort_aggregate(f::sort_node(request),rdd->parent());});
        request=f::request(*actual);request.is_streaming=true;
        f::rejects([&]{fixture.backend->sort_aggregate(f::sort_node(request),rdd->parent());});
        request=f::request(*actual);request.initial_input_buffer_offset+=1;
        if(binding.phase()==catalyst::AggregateMode::Final) {
            f::rejects([&]{fixture.backend->sort_aggregate(f::sort_node(request),rdd->parent());});
            request=f::request(*actual);
            auto metadata=fixture.services->open_compile_session();
            request.aggregate_expressions.at(0)=test::native_rdd::make<catalyst::AggregateExpression>(
                bind_native_count_star(metadata->connection()),catalyst::AggregateMode::Final,false);
            f::rejects([&]{fixture.backend->sort_aggregate(f::sort_node(request),rdd->parent());});
        }
        auto input=rdd->parent()->region()->output();input.at(0)=input.at(0)->with_nullability(!input.at(0)->nullable());
        f::rejects([&]{binding.validate(*actual,input,prepare_native_rdd_output_schema(*rdd->parent()));});
        if(auto sorted=test::native_rdd::cast<NativeNarrowPlanningRDD>(rdd->parent())) {
            request=f::request(*actual);request.child=sorted->parent()->region();
            f::rejects([&]{fixture.backend->sort_aggregate(f::sort_node(request),sorted->parent());});
        }
    }
    f::Fixture disabled(access,fixed,false,complete);
    for(const auto &rdd:disabled.aggregates)
        f::check(!rdd->phase_binding()->is_sort_aggregate(),"disabled optional rule changed HashAggregate identity");
}
void grouped_single_final(const TableDefinition &fixed) {
    auto access=execution::CurrentAccess::get();
    f::Fixture fixture(access,fixed,true,false,false,true);
    const auto final=fixture.aggregates.at(0);
    f::check(final->phase_binding()->phase()==catalyst::AggregateMode::Final &&
        final->phase_binding()->is_sort_aggregate() && !final->phase_binding()->group_input_ordinals().empty(),
        "grouped Single fixture lost its actual separate Sort Final phase");
    auto reader=final->parent();
    while(const auto narrow=test::native_rdd::cast<NativeNarrowPlanningRDD>(reader))reader=narrow->parent();
    const auto gather=test::native_rdd::cast<NativeShuffledPlanningRDD>(reader);
    f::check(gather && gather->get_num_partitions()==1 && !gather->hash_binding() &&
        test::native_rdd::cast<NativeAggregatePlanningRDD>(gather->parent()),
        "grouped Final must consume the actual Partial through Single Gather and local Sort");
    const auto core=execution::export_execution_rdd(fixture.wrapper);
    f::check(core==fixture.wrapper->sql_core(),"SortAggregate export replaced the original SQL RDD core");
    const auto lowered=lower_native_rdd_execution(fixture.wrapper,{physical::PlanId(213),0},physical::SessionId(214));
    f::check(lowered.query.stages.size()==2 && validate_plan(lowered.query).size()==2,
        "grouped Single Final core/local Sort added a materialization or lost complete input proof");
    const PlanStage *maps=nullptr,*reduce=nullptr;
    for(const auto &stage:lowered.query.stages) {
        if(stage.id==lowered.query.result_stage)reduce=&stage;else maps=&stage;
    }
    f::check(maps && reduce && maps->tasks.size()==2 && reduce->tasks.size()==1 && maps->exchanges.size()==1 &&
        maps->exchanges.at(0).kind==ExchangeKind::Gather && reduce->tasks.at(0).input_ports.size()==1 &&
        reduce->tasks.at(0).input_ports.at(0).kind==PartitionReadKind::Gather,
        "grouped Single Final lost the original complete Gather map domain");
    // This qualification belongs to Sort Final. Preserve the old Hash grouped
    // Final refusal instead of silently extending its selected Hash contract.
    f::rejects([&]{f::Fixture disabled(access,fixed,false,false,false,true);});
}
void grouped_hash_lineage(const TableDefinition &fixed) {
    auto access=execution::CurrentAccess::get();
    for(bool enabled:{false,true}) {
        SCOPED_TRACE(enabled);
        f::Fixture fixture(access,fixed,enabled,false);
        const auto core=execution::export_execution_rdd(fixture.wrapper);
        f::check(core==fixture.wrapper->sql_core(),"SortAggregate export replaced the original SQL RDD core");
        const auto lowered=lower_native_rdd_execution(fixture.wrapper,{physical::PlanId(215),0},physical::SessionId(216));
        f::check(lowered.query.stages.size()==2 && validate_plan(lowered.query).size()==2,
            "Final lineage through actual local Sort changed the two original execution Stages");
        size_t sort_proofs=0,final_proofs=0;
        std::string observed_formats;
        const auto inspect=[&](const auto &self,const NativeTaskFragment &fragment, bool result_stage)->void {
            if(is_native_region(fragment)) {
                const auto region=decode_native_region(fragment);
                for(const auto &node:region.nodes)self(self,node.fragment,result_stage);
                return;
            }
            observed_formats += " " + std::to_string(fragment.format_version) + "/" +
                std::to_string(static_cast<int>(fragment.partitioning.scope));
            if(fragment.format_version==66) {
                f::check(!fragment.output_lineage.empty() && native_task_validation_class(fragment)==82,
                    "selected local Sort lost explicit lineage or its required capability");
                ++sort_proofs;
            }
            if (fragment.format_version == 54 && fragment.partitioning.scope == NativePartitionScope::HashAggregate) {
                f::check(!fragment.output_lineage.empty() && fragment.partitioning.keys.size() == 1 &&
                    std::all_of(fragment.output_lineage.begin(), fragment.output_lineage.end(), [&](const auto &lineage) {
                        return lineage.source == fragment.partitioning.keys.front();
                    }), "Final core lost the direct input lineage of its Hash key");
                if (result_stage) ++final_proofs;
            }
            if (fragment.format_version == 56) {
                f::check(fragment.partitioning.scope == NativePartitionScope::PartialAggregate &&
                    fragment.partitioning.keys.empty() && fragment.state_codec && !fragment.output_lineage.empty(),
                    "State-bearing core must retain direct key lineage without declaring a complete Hash domain");
                if (result_stage) ++final_proofs;
            }
        };
        for(const auto &stage:lowered.query.stages) {
            const bool result_stage = stage.id == lowered.query.result_stage;
            inspect(inspect, *stage.native_fragment, result_stage);
            for (const auto &variant : stage.native_variants) inspect(inspect, variant, result_stage);
        }
        if (sort_proofs == 0 || final_proofs == 0)
            throw std::runtime_error("missing local Sort or Final aggregate lineage in format/scope:" + observed_formats);
        for(const auto &aggregate:fixture.aggregates) {
            const auto sorted=test::native_rdd::cast<NativeNarrowPlanningRDD>(aggregate->parent());
            if(sorted) {
                const auto parent=sorted->parent();
                NativeRDDRegionSelection selection{sorted,{{sorted->region()->children()[0],parent,
                    prepare_native_rdd_output_schema(*parent),test::native_rdd::cast<NativeDataSourcePlanningRDD>(parent)?
                        NativeRDDRegionInputRole::SourceComputationOutput:NativeRDDRegionInputRole::Boundary}}};
                const auto ordinary=compile_native_rdd_region(selection).computation->fragment();
                const auto inherited=compile_native_local_sort_lineage(selection).computation->fragment();
                f::check(ordinary.format_version==(ordinary.state_codec?40U:39U) && inherited.format_version==66 &&
                    ordinary.output_schema==inherited.output_schema && !inherited.output_lineage.empty(),
                    "explicit lineage selection changed the ordinary Sort or its sealed storage layout");
            }
            if(aggregate->phase_binding()->phase()==catalyst::AggregateMode::Partial) {
                const auto parent=aggregate->parent();
                NativeRDDRegionSelection selection{aggregate,{{aggregate->region()->children()[0],parent,
                    prepare_native_rdd_output_schema(*parent),NativeRDDRegionInputRole::Boundary}}};
                f::rejects([&]{compile_native_keyed_chain_lineage(selection);});
                const auto compiled=aggregate->phase_binding()->is_sort_aggregate()?
                    compile_native_aggregate_core(*aggregate):compile_native_rdd_region(selection);
                const auto &partial=compiled.computation->fragment();
                f::check(partial.format_version!=56 && partial.output_lineage.empty(),
                    "ordinary map Partial acquired a false inherited Hash bucket capability");
            }
        }
    }
}
void sampled_partial_cutoff(const TableDefinition &fixed) {
    for (bool enabled : {false,true}) for (bool cleanup : {false,true}) for (double fraction : {0.0,0.5,1.0}) {
        SCOPED_TRACE("enabled="+std::to_string(enabled)+" cleanup="+std::to_string(cleanup)+" fraction="+std::to_string(fraction));
        auto access = execution::CurrentAccess::get();
        f::Fixture fixture(access,fixed,enabled,false,false,false,cleanup,f::GeneratedInput::None,false,fraction);
        for (const auto &aggregate : fixture.aggregates) {
            if (aggregate->phase_binding()->phase() != catalyst::AggregateMode::Partial) continue;
            const auto compiled = compile_native_rdd_region(*aggregate);
            const auto region = compiled.computation->region();
            f::check(region && compiled.computation->validation_class() == 109,
                "Sample Partial did not preserve its complete Task producer");
            size_t samplers = 0;
            for (const auto &node : region->nodes) if (is_native_sample(node.fragment)) {
                ++samplers; const auto sample = decode_native_sample(node.fragment).sample;
                f::check(sample.seed == 123 && sample.partitions == uint32_t(aggregate->get_num_partitions()) &&
                    sample.fraction == fraction, "SortAggregate changed the original sampling domain");
            }
            f::check(samplers == 1,"Partial duplicated or erased its sampler");
            f::check(aggregate->phase_binding()->is_sort_aggregate() == enabled,
                "Sample required optional SortAggregate replacement instead of retaining Hash fallback");
            if (enabled) {
                f::check(region->nodes.size() >= 4 && region->nodes.back().fragment.state_codec &&
                    region->nodes.at(region->nodes.size()-2).fragment.partitioning.scope == NativePartitionScope::PartialAggregate &&
                    region->nodes.back().fragment.output_schema == prepare_native_rdd_output_schema(*aggregate),
                    "sampled Sort Partial lost its state core or public output ordering computation");
                const auto parent = aggregate->parent();
                f::check(bool(test::native_rdd::cast<execution::SortExec>(parent->region())),
                    "sampled Sort Partial lost its actual input Sort");
                auto actual = test::native_rdd::cast<execution::aggregate::SortAggregateExec>(aggregate->region());
                auto unsorted = parent;
                while (const auto local = test::native_rdd::cast<NativeNarrowPlanningRDD>(unsorted)) {
                    if (!test::native_rdd::cast<execution::SortExec>(local->region())) break;
                    unsorted = local->parent();
                }
                f::check(unsorted->region()->output_ordering().empty(),"missing-input-order counterexample still contains a Sort");
                auto bad = f::request(*actual); bad.child = unsorted->region();
                f::rejects([&] { fixture.backend->sort_aggregate(f::sort_node(bad),unsorted); });
                bad = f::request(*actual);
                const auto call = bad.aggregate_expressions.at(0);
                bad.aggregate_expressions.at(0) = test::native_rdd::make<catalyst::AggregateExpression>(
                    call->aggregate_function(),catalyst::AggregateMode::Partial,true);
                f::rejects([&] { fixture.backend->sort_aggregate(f::sort_node(bad),parent); });
            }
            const auto wire = encode_native_task_fragment(compiled.computation->fragment());
            f::check(same_native_task_fragment(decode_native_task_fragment(wire),compiled.computation->fragment()),
                "Sample Partial wire changed the sampler/state/ordering contract");
            execution::seal_native_rdd_compute(aggregate);
        }
        f::check(fixture.splits.value() == 1,"Sample aggregate metadata resplit its fixed source");
    }
}

void sampled_complete_domain(const TableDefinition &fixed) {
    namespace c = catalyst; namespace e = execution;
    using test::native_rdd::cast; using test::native_rdd::make;
    for (bool enabled : {false,true}) for (bool cleanup : {false,true}) for (bool empty : {false,true})
        for (double fraction : {0.0,0.5,1.0}) {
            SCOPED_TRACE("enabled="+std::to_string(enabled)+" cleanup="+std::to_string(cleanup)+" empty="+std::to_string(empty)+" fraction="+std::to_string(fraction));
            auto access = e::CurrentAccess::get();
            f::Fixture fixture(access,fixed,enabled,true,empty,false,cleanup,f::GeneratedInput::None,false,fraction);
            f::check(fixture.aggregates.size() == (enabled ? 1U : 2U), "Sample Complete switch changed the actual phase count");
            auto input = fixture.aggregates.at(fixture.aggregates.size()-1)->parent();
            while (const auto local = cast<NativeNarrowPlanningRDD>(input)) {
                if (!cast<e::SortExec>(local->region())) break;
                input = local->parent();
            }
            const auto gather = cast<NativeShuffledPlanningRDD>(input);
            f::check(gather && gather->get_num_partitions() == 1 && !gather->hash_binding() &&
                cast<c::SinglePartition>(gather->region()->output_partitioning()),
                "Sample Complete requires its real prepared Single Gather before aggregation");
            const auto sampled = cast<NativeNarrowPlanningRDD>(gather->parent());
            f::check(sampled && cast<e::SampleExec>(sampled->region()) && sampled->get_num_partitions() > 1,
                "Complete moved Sample across Gather or collapsed the original map domain");
            const auto source = compile_native_rdd_region(*sampled);
            size_t samplers = 0;
            for (const auto &node : source.computation->region()->nodes) if (is_native_sample(node.fragment)) {
                ++samplers; const auto controls = decode_native_sample(node.fragment).sample;
                f::check(controls.seed == 123 && controls.fraction == fraction &&
                    controls.partitions == uint32_t(sampled->get_num_partitions()), "Complete changed the original Sample controls");
            }
            f::check(samplers == 1 && source.computation->validation_class() == 109,
                "Complete source lost its unique sampler or Task");
            for (const auto &aggregate : fixture.aggregates) {
                const auto &binding = *aggregate->phase_binding();
                f::check(aggregate->get_num_partitions() == 1 && binding.is_sort_aggregate() == enabled,
                    "Sample Complete lost its Single domain or disabled Hash fallback");
                NativeRDDCompiledRegion compiled;
                if (enabled) {
                    f::check(binding.phase() == c::AggregateMode::Complete,
                        "Sample fusion did not produce an actual Complete phase");
                    const auto request = binding.request();
                    f::check(request.aggregate_expressions.size() == 2 && request.aggregate_expressions.at(0)->filter() &&
                        (*request.aggregate_expressions.at(0)->filter())->semantic_equals(*make<c::IsNull>(request.grouping_expressions.at(0))) &&
                        !request.aggregate_expressions.at(1)->filter(), "Complete did not restore the Partial FILTER on original rows");
                    compiled = compile_native_aggregate_core(*aggregate);
                    const auto order = compile_native_aggregate_output_sort(*aggregate);
                    const auto order_wire = encode_native_task_fragment(order.computation->fragment());
                    f::check(order.computation->validation_class() != 109 &&
                        same_native_task_fragment(decode_native_task_fragment(order_wire), order.computation->fragment()),
                        "Complete output Sort recompiled Sample or changed its wire layout");
                    f::check(compiled.computation->fragment().output_schema == order.computation->fragment().output_schema &&
                        order.computation->fragment().partitioning.scope == NativePartitionScope::RowLocal,
                        "Complete core and output Sort disagree on their actual layout");
                } else {
                    f::check(binding.phase() == (aggregate == fixture.aggregates.at(0) ? c::AggregateMode::Final : c::AggregateMode::Partial),
                        "disabled fusion did not retain the real Partial/Final pair");
                }
                if (!enabled) {
                    try {
                        const auto parent = aggregate->parent();
                        compiled = compile_native_rdd_region(NativeRDDRegionSelection{aggregate, {{
                            aggregate->region()->children()[0], parent, prepare_native_rdd_output_schema(*parent)}}});
                    } catch (const std::exception &error) {
                        throw std::runtime_error("compile Hash reducer phase " + std::to_string(static_cast<int>(binding.phase())) +
                            ", cleanup=" + std::to_string(cleanup) + ", empty=" + std::to_string(empty) +
                            ", fraction=" + std::to_string(fraction) + ": " + error.what());
                    }
                }
                f::check(compiled.computation->validation_class() != 109,
                    "Complete or local Partial/Final recompiled Sample in the reducer");
                const auto wire = encode_native_task_fragment(compiled.computation->fragment());
                f::check(same_native_task_fragment(decode_native_task_fragment(wire),compiled.computation->fragment()),
                    "Sample Complete reducer roundtrip changed its program");
            }
            if (!enabled) {
                const auto &producer = *fixture.aggregates.at(fixture.aggregates.size()-1)->phase_binding();
                const auto &consumer = *fixture.aggregates.at(0)->phase_binding();
                f::check(producer.buffer_output_ordinals() == consumer.buffer_input_ordinals() &&
                    producer.states().size() == consumer.states().size(), "disabled fusion changed native state slots");
                for (size_t i = 0; i < producer.states().size(); ++i)
                    f::check(producer.states()[i]->equals(*consumer.states()[i]), "disabled fusion changed state identity");
            }
            (void)e::export_execution_rdd(fixture.wrapper);
            f::check(fixture.splits.value() == 1,"Sample Complete sealing resplit the fixed source");
        }
}

void generate_partial_cutoff() {
    namespace c = catalyst; namespace e = execution; namespace a = e::aggregate; namespace d = duckdb;
    using test::native_rdd::make; using test::native_rdd::cast;
    auto access = e::CurrentAccess::get();
    auto runtime = NativePlanningRuntime::create_native_safe();
    auto context = NativeSparkContext::create_native_safe(
        [] { return util::CallSite{"Generate SortAggregate", "complete generated parent cutoff"}; },
        NativeShuffleHostOptions(false, NoExternalDriverRegistration{}, {}));
    auto services = f::Services::create(runtime, context);
    auto backend = test::native_rdd::backend(services);
    auto metadata = services->open_compile_session();
    for (int shape = 0; shape < 3; ++shape) for (bool stack : {false, true}) for (bool outer : {false, true}) {
        SCOPED_TRACE("shape="+std::to_string(shape)+" stack="+std::to_string(stack)+" outer="+std::to_string(outer));
        e::SparkPlan::Ptr seed = shape == 2 ? e::SparkPlan::Ptr(make<e::RDDScanExec>()) :
            e::SparkPlan::Ptr(make<e::RangeExec>(make<c::Range>(0, shape == 0 ? 4 : 0, 1, 6)));
        c::PlanningBorrow<const c::Generator> generator;
        if (stack) {
            CatalystExpressionCompiler compiler(metadata->connection(), c::AttributeSeq({}));
            generator = compiler.bind_stack(make<c::Stack>(c::Expression::Children{
                make<c::Literal>(d::Value::INTEGER(3)), make<c::Literal>(d::Value::INTEGER(1)),
                make<c::Literal>(d::Value::INTEGER(1)), make<c::Literal>(d::Value(d::LogicalType::INTEGER))}));
        } else generator = make<c::Explode>(make<c::Literal>(d::Value::LIST(d::LogicalType::INTEGER,
            {d::Value::INTEGER(1), d::Value::INTEGER(1), d::Value(d::LogicalType::INTEGER)})));
        auto fields = c::LocalRelation::from_schema(access, c::PlanSchema{generator->element_schema_annotations()->fields()})->output();
        auto generated = make<e::GenerateExec>(generator, seed->output(), outer, fields, seed);
        auto filtered = make<e::FilterExec>(c::Literal::true_literal(), generated);
        auto key_alias = make<c::Alias>(fields.at(0), "group_key");
        auto projected = make<e::ProjectExec>(e::ProjectExec::NamedList{key_alias}, filtered);
        const auto key = projected->output().at(0);
        auto sorted = make<e::SortExec>(c::SortOrder::Ordering{
            make<c::SortOrder>(key, c::SortDirection::ascending())}, false, projected);
        sorted->bind_rdd_backend(backend);
        auto parent = cast<NativeBatchPlanningRDD>(sorted->execute());
        auto count = bind_native_count_star(metadata->connection())->to_aggregate_expression();
        a::AggUtils utils(make<test::native_rdd::PlannerBackend>(dynamic_cast<f::Compile &>(*metadata).owner()));
        auto planned = cast<a::HashAggregateExec>(utils.plan_aggregate_without_distinct({key}, {count},
            {key, make<c::Alias>(count->result_attribute(), "rows")}, sorted).at(0));
        auto partial = cast<a::HashAggregateExec>(planned->child());
        auto request = f::request(*partial);
        auto native = cast<NativeAggregatePlanningRDD>(backend->sort_aggregate(f::sort_node(request), parent));
        f::check(native && native->phase_binding()->is_sort_aggregate() &&
            native->phase_binding()->phase() == c::AggregateMode::Partial &&
            native->get_num_partitions() == (shape == 0 ? 6 : shape == 1 ? 0 : 1),
            "Generate SortAggregate lost its actual Partial/partition domain");
        const auto compiled = compile_native_rdd_region(*native);
        if (native->get_num_partitions()) {
            const auto region = compiled.computation->region();
            f::check(region && compiled.ports.empty(), "Generate Partial lost its inputless complete-output region");
            size_t generators = 0;
            for (const auto &node : region->nodes)
                if (node.fragment.format_version == 41 || node.fragment.format_version == 42) ++generators;
            const auto &core = region->nodes.at(region->nodes.size() - 2);
            f::check(generators == 1 && core.fragment.sources.size() == 1 &&
                core.fragment.sources.at(0).schema == prepare_native_rdd_output_schema(*parent) &&
                region->nodes.back().fragment.output_schema == prepare_native_rdd_output_schema(*native),
                "SortAggregate duplicated Generate or read its seed instead of its complete sorted output");
        }
        // Carry the exact native state occurrences through a real Hash
        // Exchange and input Sort into Final, including zero map partitions.
        auto exchange = make<e::exchange::ShuffleExchangeExec>(
            make<c::HashPartitioning>(c::Expression::Children{key}, 4), native->region());
        auto shuffled = cast<NativeShuffledPlanningRDD>(backend->shuffle_exchange(exchange, native));
        auto final_sort = make<e::SortExec>(c::SortOrder::Ordering{
            make<c::SortOrder>(key, c::SortDirection::ascending())}, false, shuffled->region());
        auto final_input = cast<NativeBatchPlanningRDD>(backend->sort(final_sort, shuffled));
        auto final_request = f::request(*planned); final_request.child = final_input->region();
        auto final = cast<NativeAggregatePlanningRDD>(backend->sort_aggregate(f::sort_node(final_request), final_input));
        const auto &lower = *native->phase_binding(), &upper = *final->phase_binding();
        f::check(upper.phase() == c::AggregateMode::Final && final->get_num_partitions() == 4 &&
            upper.states().size() == lower.states().size() &&
            lower.buffer_output_ordinals() == upper.buffer_input_ordinals() &&
            upper.states().at(0)->equals(*lower.states().at(0)),
            "generated Partial/Shuffle/Final changed native state identity, slots or reducer domain");
        (void)compile_native_aggregate_core(*final);
        (void)compile_native_aggregate_output_sort(*final);
        auto wrong_final = final_request; ++wrong_final.initial_input_buffer_offset;
        f::rejects([&] { backend->sort_aggregate(f::sort_node(wrong_final), final_input); });
        // The conservative Hash alternative uses the same generated input;
        // accepting Sort must not require enabling an optional replacement rule.
        auto hash = cast<NativeAggregatePlanningRDD>(backend->hash_aggregate(partial, parent));
        f::check(hash && !hash->phase_binding()->is_sort_aggregate(), "Generate removed its Hash alternative");
        auto bad = request; bad.child = projected;
        f::rejects([&] { backend->sort_aggregate(f::sort_node(bad), cast<NativeNarrowPlanningRDD>(parent)->parent()); });
        bad = request;
        bad.grouping_expressions.at(0) = key->with_expr_id(c::ExprId::new_expr_id());
        f::rejects([&] { backend->sort_aggregate(f::sort_node(bad), parent); });
        bad = request;
        bad.aggregate_expressions.at(0) = make<c::AggregateExpression>(count->aggregate_function(), c::AggregateMode::Partial, true);
        f::rejects([&] { backend->sort_aggregate(f::sort_node(bad), parent); });
        bad = request;
        bad.aggregate_expressions.at(0) = make<c::AggregateExpression>(count->aggregate_function(), c::AggregateMode::Complete, false);
        f::rejects([&] { backend->sort_aggregate(f::sort_node(bad), parent); });
    }
}
void one_partition_is_not_single(const TableDefinition &fixed) {
    auto access=execution::CurrentAccess::get();
    f::Fixture fixture(access,fixed,true,false);
    auto final=fixture.aggregates.at(0),partial=fixture.aggregates.at(fixture.aggregates.size()-1);
    auto parent=partial->parent();
    f::check(parent->get_num_partitions()==1 &&
        !test::native_rdd::cast<catalyst::SinglePartition>(parent->region()->output_partitioning()),
        "negative fixture must have one actual partition without a prepared Single guarantee");
    const auto actual=test::native_rdd::cast<execution::aggregate::SortAggregateExec>(final->region());
    auto request=f::request(*actual);request.child=parent->region();request.initial_input_buffer_offset=0;
    for(auto &call:request.aggregate_expressions)
        call=test::native_rdd::make<catalyst::AggregateExpression>(call->aggregate_function(),catalyst::AggregateMode::Complete,
            call->is_distinct(),call->filter(),call->result_id());
    f::rejects([&]{fixture.backend->sort_aggregate(f::sort_node(request),parent);});
}
}

static void run_contract(int scenario) {
    install_native_planning_sql_conf_runtime(internal::config::SystemProvider([](const std::string &key) {
        return internal::config::EnvProvider{}.get(key);
    }), lemo::TaskSchedulerImpl::is_current_scheduler_thread);
    auto root=util::ThreadContext::bind_root();Directory directory;
    DuckDBExecutor writer((directory.path/"writer").string());const auto file=directory.path/"input.parquet";
    writer.query("COPY (SELECT * FROM (VALUES (NULL::BIGINT,10::BIGINT),(NULL,NULL),(1,20),(1,20),(2,NULL))t(key,value)) TO "+sql_string(file.string())+" (FORMAT PARQUET)");
    const auto fixed=discover_parquet_table({file,file});
    const auto single=discover_parquet_table({file});
    execution::PlanningHeapHost heap;
    heap.invoke([&](execution::PlanningOwnerAccess &) {
        auto owner_root=util::ThreadContext::bind_root();
        switch(scenario) {
        case 0: exercise(fixed,false);break;
        case 1: exercise(fixed,true);break;
        case 2: grouped_single_final(fixed);break;
        case 3: grouped_hash_lineage(fixed);break;
        case 4: one_partition_is_not_single(single);break;
        case 5: generate_partial_cutoff();break;
        case 6: sampled_partial_cutoff(fixed);break;
        case 7: sampled_complete_domain(fixed);break;
        default: throw std::invalid_argument("unknown SortAggregate metadata scenario");
        }
    });
    heap.collect();heap.close();
}

TEST(NativeSortAggregateRdd, SortedAggregatePhasesAndRetainedPartialState) {
    EXPECT_NO_THROW(run_contract(0));
}
TEST(NativeSortAggregateRdd, CompleteAggregateMetadata) {
    EXPECT_NO_THROW(run_contract(1));
}
TEST(NativeSortAggregateRdd, GroupedSingleFinalMetadata) {
    EXPECT_NO_THROW(run_contract(2));
}
TEST(NativeSortAggregateRdd, GroupedHashLineageMetadata) {
    EXPECT_NO_THROW(run_contract(3));
}
TEST(NativeSortAggregateRdd, OnePartitionRequiresSingleGuarantee) {
    EXPECT_NO_THROW(run_contract(4));
}
TEST(NativeSortAggregateRdd, GeneratedPartialAndFinalMetadata) {
    EXPECT_NO_THROW(run_contract(5));
}
TEST(NativeSortAggregateRdd, SampledPartialCutoffMetadata) {
    EXPECT_NO_THROW(run_contract(6));
}
TEST(NativeSortAggregateRdd, SampledCompleteDomainMetadata) {
    EXPECT_NO_THROW(run_contract(7));
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
