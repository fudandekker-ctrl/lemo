#include "lemo/spark_task/unary.hpp"
#include "lemo/execution/datasources/v2/merge_rows_exec.hpp"
#include "lemo/execution/sample_exec.hpp"
#include "lemo/execution/joins/full_outer_stage_exec.hpp"
#include "native_rdd_execution_internal.hpp"
#include "range_compilation_reuse.hpp"
#include "lemo/execution/expand_exec.hpp"
#include "lemo/execution/replicate_rows_exec.hpp"
#include "lemo/execution/generate_exec.hpp"
#include "lemo/catalyst/plans/join_types.hpp"
#include <functional>
#include "lemo/native_planning/hash_contract.hpp"
#include "lemo/native_planning/rank.hpp"
#include "lemo/native_planning/task.hpp"
#include "lemo/sql/internal/sql_conf.hpp"
#include <algorithm>
#include <set>
#include <typeinfo>
#include <unordered_map>
#include <unordered_set>
namespace lemo::native_rdd_execution_detail {
bool same_comparison(const p::ComparisonSemantics &a,const p::ComparisonSemantics &b) {
    return a.domain==b.domain && a.collation==b.collation && a.nulls_equal==b.nulls_equal &&
        a.nans_equal==b.nans_equal && bool(a.decoded_type)==bool(b.decoded_type) &&
        (!a.decoded_type || a.decoded_type->EqualsIncludingCollation(*b.decoded_type));
}

bool same_column(const p::PhysicalColumn &a,const p::PhysicalColumn &b) {
    return a.value==b.value && a.type.EqualsIncludingCollation(b.type) && a.nullable==b.nullable &&
        a.role==b.role && same_comparison(a.comparison,b.comparison);
}

bool same_columns(const p::Columns &a,const p::Columns &b) {
    if(a.size()!=b.size())return false;
    for(size_t i=0;i<a.size();++i)if(!same_column(a[i],b[i]))return false;
    return true;
}

bool same_bindings(const std::vector<p::SlotBinding> &a,const std::vector<p::SlotBinding> &b) {
    if(a.size()!=b.size())return false;
    for(size_t i=0;i<a.size();++i)if(a[i].source_ordinal!=b[i].source_ordinal ||
        a[i].target_ordinal!=b[i].target_ordinal || a[i].value!=b[i].value)return false;
    return true;
}

p::EncodedPhysicalFragment encode_selected_region(const p::FragmentRequest &selected, const Encoding &encoding,
        p::PlanIdentity identity, p::SessionId session, RangeCompilationReuse *range_reuse) {
    require(selected.identity==identity && selected.session==session && selected.kind==encoding.kind &&
        selected.selected_node==encoding.selected_node,"native encoder changed selected compilation");
    if (selected.rank) {
        require(encoding.kind==p::PhysicalNodeKind::GlobalRank && encoding.root &&
            !selected.public_result && selected.output_schema==encoding.schema &&
            selected.inputs.size()==encoding.selected_node->inputs().size(),
            "GlobalRank encoder requires its selected internal phase");
        auto compile_session=encoding.root->planning_services()->open_compile_session();
        require(bool(compile_session),"GlobalRank phase compile session unavailable");
        auto &connection=compile_session->connection();
        auto rank=*selected.rank;
        const auto window=e::CurrentAccess::get().cast<const e::window::WindowExec>(encoding.root->region());
        require(bool(window),"GlobalRank phase lost its originating Window");
        const auto counts=NativeWindowBinding::global_ntile_counts(*window);
        require(!counts.empty() && counts.size()==rank.functions.size(),
            "GlobalRank phase requires its original constant NTILE calls");
        for (size_t i=0;i<counts.size();++i)
            require(rank.functions[i].kind==NativeRankKind::Ntile && rank.functions[i].tiles==counts[i],
                "GlobalRank phase changed its bound NTILE argument");
        require(NativeWindowBinding::global_ntile_order_matches(connection,*window,rank),
            "GlobalRank phase changed its original Window order");
        std::vector<NativeTaskSource> sources;
        std::vector<NativeFragmentSource> definitions;
        std::vector<p::FragmentPortBinding> ports;
        for (size_t i=0;i<selected.inputs.size();++i) {
            const auto &input=selected.inputs[i];
            const auto &anchor=encoding.selected_node->inputs()[i];
            require(input.port==anchor.port && input.producer==anchor.producer &&
                same_columns(input.columns,anchor.columns) && same_columns(input.source_columns,input.columns) &&
                input.schema.size()==input.columns.size() && input.bindings.size()==input.columns.size(),
                "GlobalRank phase requires its complete selected input slots");
            for (size_t j=0;j<input.bindings.size();++j)
                require(input.bindings[j].source_ordinal==j && input.bindings[j].target_ordinal==j &&
                    input.bindings[j].value==input.columns[j].value,"GlobalRank phase input remapped its slots");
            const auto port=uint32_t(i+1);
            ports.push_back({input.port,port});
            sources.push_back({port,"__native_global_rank_"+std::to_string(port),input.schema});
            definitions.push_back(native_source_definition(sources.back()));
            register_native_fragment_source(connection,definitions.back());
        }
        require(!ports.empty() && rank.data_port==ports[0].physical_port &&
            (rank.role==NativeRankRole::Apply ? ports.size()==2 && rank.metadata_port==ports[1].physical_port :
                ports.size()==1),"GlobalRank phase input roles differ");
        rank.data_port=ports[0].native_port;
        if (rank.role==NativeRankRole::Apply) rank.metadata_port=ports[1].native_port;
        auto plan=native_rank_plan(connection,rank,definitions);
        require(plan.names.size()==selected.output_schema.size(),"GlobalRank phase output width differs");
        for (size_t i=0;i<plan.names.size();++i) plan.names[i]=duckdb::Identifier(selected.output_schema[i].name);
        auto fragment=serialize_native_rank_fragment(connection,plan,rank);
        auto checked=finalize_native_task_fragment(fragment,std::move(sources),selected.output_schema);
        return {checked->fragment(),std::move(ports),std::move(checked)};
    }
    const auto united=e::CurrentAccess::get().cast<const NativeUnionPlanningRDD>(encoding.root);
    auto expected_layout=encoding.layout;
    NativeRDDCompiledRegion compiled;
    if(united && !united->parents().empty()) {
        united->validate();
        require(encoding.kind==p::PhysicalNodeKind::UnionAll && selected.union_phase && selected.inputs.size()==1 &&
            selected.node.regions.empty() && selected.node.outputs.size()==1 &&
            selected.node.outputs[0].dataset==encoding.selected_node->outputs()[0].dataset &&
            same_columns(selected.node.outputs[0].columns,encoding.selected_node->outputs()[0].columns) &&
            encoding.union_common_layout && encoding.union_inputs.size()==united->parents().size(),
            "native Union encoder requires its actual selected phase/output");
        const auto &input=selected.inputs.front();
        require(input.port<encoding.union_inputs.size(),"native Union phase has no declared branch anchor");
        const auto &anchor=encoding.union_inputs[input.port];
        require(input.producer==anchor.producer && input.ordering.empty(),"native Union phase changed its actual producer anchor");
        if(*selected.union_phase==p::UnionFragmentPhase::BranchProjection) {
            require(!selected.public_result && input.schema==anchor.schema && same_columns(input.columns,anchor.columns) &&
                same_columns(input.source_columns,anchor.source_columns) && same_bindings(input.bindings,anchor.bindings) &&
                selected.output_schema==encoding.union_common_layout->storage_schema(),
                "native Union branch changed its actual source slots/schema");
            expected_layout=encoding.union_common_layout;
            compiled=compile_native_union_branch(*united,input.port,selected.output_schema);
        } else {
            require(*selected.union_phase==p::UnionFragmentPhase::Concatenate && input.port==encoding.union_inputs[0].port &&
                input.schema==encoding.union_common_layout->storage_schema() &&
                same_columns(input.columns,encoding.selected_node->outputs()[0].columns) &&
                same_columns(input.source_columns,input.columns) && input.bindings.size()==input.columns.size() &&
                selected.output_schema==encoding.schema,"native Union concatenation changed its actual common layout");
            for(size_t i=0;i<input.bindings.size();++i)require(input.bindings[i].source_ordinal==i &&
                input.bindings[i].target_ordinal==i && input.bindings[i].value==input.columns[i].value,
                "native Union concatenation requires its exact identity mapping");
            compiled=compile_native_union_concat(*united,selected.output_schema);
        }
    } else {
        require(!selected.union_phase && selected.output_schema==encoding.schema,"native encoder changed selected storage schema/phase");
        if(united && united->parents().empty()) {
            compiled=compile_native_union_concat(*united,encoding.schema);
        } else if(const auto grouped=e::CurrentAccess::get().cast<const NativeCoalescedPlanningRDD>(encoding.root);
                grouped && !native_coalesced_source_input(*grouped)) {
            compiled=compile_native_coalesced_output(*grouped,encoding.schema);
        } else if(encoding.full_outer_stage) {
            const auto body=e::CurrentAccess::get().cast<const NativeNarrowPlanningRDD>(encoding.root);
            require(body && e::CurrentAccess::get().cast<const e::joins::FullOuterStageExec>(body->region()) &&
                encoding.selection && encoding.selection->inputs.size()==1 &&
                encoding.selection->inputs[0].owner==body->parent() && encoding.selection->inputs[0].storage_schema,
                "Full BNLJ encoder lost its actual complete phase body");
            compiled=compile_native_full_outer_stage_body(*body,encoding.selection->inputs[0],encoding.schema);
        } else if (e::CurrentAccess::get().cast<const e::SampleExec>(encoding.root->region())) {
            const auto body = e::CurrentAccess::get().cast<const NativeNarrowPlanningRDD>(encoding.root);
            require(body && encoding.selection && encoding.selection->inputs.size() == 1 &&
                encoding.selection->inputs[0].owner == body->parent() && encoding.selection->inputs[0].storage_schema &&
                *encoding.selection->inputs[0].storage_schema == prepare_native_rdd_output_schema(*body->parent()),
                "Sample encoder lost its complete actual input layout");
            compiled = compile_native_sample_body(*body, encoding.selection->inputs[0], encoding.schema);
        } else if (encoding.expand != ExpandEncoding::None) {
            const auto body = e::CurrentAccess::get().cast<const NativeNarrowPlanningRDD>(encoding.root);
            require(body && (is_merge_target_id_project(body->region()) ||
                e::CurrentAccess::get().cast<const e::datasources::v2::MergeRowsExec>(body->region()) ||
                e::CurrentAccess::get().cast<const e::ExpandExec>(body->region()) ||
                e::CurrentAccess::get().cast<const e::ReplicateRowsExec>(body->region()) ||
                e::CurrentAccess::get().cast<const e::GenerateExec>(body->region())),
                "native Expand encoder lost its actual body owner");
            if (encoding.expand == ExpandEncoding::ZeroOutput) {
                compiled = compile_native_expand_output(*body, encoding.schema);
            } else {
                require(encoding.selection && encoding.selection->inputs.size() == 1 &&
                    encoding.selection->inputs[0].owner == body->parent() &&
                    encoding.selection->inputs[0].storage_schema,
                    "native Expand body lost its complete selected parent layout");
                compiled = compile_native_expand_body(*body, encoding.selection->inputs[0], encoding.schema);
            }
        } else if (encoding.ordered_body == OrderedBodyEncoding::JoinCore) {
            require(bool(encoding.selection), "Join core lost its selected inputs");
            compiled = compile_native_ordered_join_core(*encoding.selection, encoding.schema, selected.hash_lineage);
        } else if (encoding.ordered_body == OrderedBodyEncoding::JoinOutputSort) {
            require(bool(encoding.root), "output Sort lost its actual Join");
            compiled = compile_native_join_output_sort(*encoding.root, encoding.schema, selected.hash_lineage);
        } else if(encoding.ordered_body!=OrderedBodyEncoding::None) {
            const auto aggregate=e::CurrentAccess::get().cast<const NativeAggregatePlanningRDD>(encoding.root);
            require(aggregate && aggregate->phase_binding()->is_sort_aggregate(),"native aggregate encoder lost its actual SortAggregate");
            if(encoding.ordered_body==OrderedBodyEncoding::AggregateCore && encoding.keyed==KeyedEncoding::Chain)
                compiled=compile_native_keyed_chain_lineage(NativeRDDRegionSelection{aggregate,{}},encoding.schema);
            else compiled=encoding.ordered_body==OrderedBodyEncoding::AggregateCore?compile_native_aggregate_core(*aggregate,encoding.schema):
                compile_native_aggregate_output_sort(*aggregate,encoding.schema);
        } else if(encoding.keyed!=KeyedEncoding::None) {
            require(encoding.selection.has_value(),"keyed input lineage lost its actual selected cutoff");
            compiled=encoding.keyed==KeyedEncoding::LocalSort?
                compile_native_local_sort_lineage(*encoding.selection,encoding.schema):
                compile_native_keyed_chain_lineage(*encoding.selection,encoding.schema);
        } else {
            const auto compile = [&] {
                return encoding.selection ? compile_native_rdd_region(*encoding.selection, encoding.schema) :
                    compile_native_rdd_region(*encoding.root, encoding.schema);
            };
            // Both paths authenticate the output layout below, including on reuse.
            compiled = range_reuse ? range_reuse->compile(encoding.root, encoding.selection, encoding.schema, compile) :
                compile();
        }
    }
    // The expected layout above is only a storage declaration. The
    // compiler must independently authenticate native row-domain lifting.
    if (encoding.expand == ExpandEncoding::MarkerBody) {
        const auto &marker = compiled.computation->fragment();
        require(!selected.public_result && !compiled.output_layout && marker.format_version == 82 &&
            marker.output_schema == encoding.schema && encoding.schema.size() == 1 &&
            encoding.schema[0].type == encode_duckdb_storage_type(duckdb::LogicalType::BIGINT) &&
            !encoding.schema[0].nullable && selected.node.outputs.size() == 1 &&
            selected.node.outputs[0].columns.size() == 1 &&
            selected.node.outputs[0].columns[0].role == p::ValueRole::RowWitness,
            "Expand marker body cannot claim a business layout or a final row-domain proof");
    } else require(compiled.output_layout && compiled.output_layout->owner()==expected_layout->owner() &&
        same_attributes(compiled.output_layout->business_attributes(),expected_layout->business_attributes()) &&
        compiled.output_layout->storage_schema()==expected_layout->storage_schema() &&
        compiled.output_layout->business_to_storage()==expected_layout->business_to_storage() &&
        compiled.output_layout->row_carrier_ordinal()==expected_layout->row_carrier_ordinal(),
        "native encoder changed the authenticated owner/output layout");
    if(encoding.kind==p::PhysicalNodeKind::Values ||
        e::CurrentAccess::get().cast<const NativeRangePlanningRDD>(encoding.root))
        require(compiled.ports.empty() && compiled.source_port==0 && compiled.computation->fragment().sources.empty(),
            "native independent leaf acquired a fictitious external input");
    std::vector<p::FragmentPortBinding> ports;
    for(const auto &port:compiled.ports) ports.push_back({port.physical_port,port.native_port});
    return p::EncodedPhysicalFragment{compiled.computation->fragment(),std::move(ports),compiled.computation};
}
} // namespace lemo::native_rdd_execution_detail
