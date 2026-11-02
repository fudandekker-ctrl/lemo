#include "cspark/optimizer/physical.hpp"
#include "../expression_builders.hpp"
#pragma once
#include "cspark/native_planning/physical.hpp"
#include "cspark/cli/sql_execution.hpp"
#include <stdexcept>

namespace cspark::test {
inline void verify_exchange_reuse_contracts(const TableCatalog &tables) {
    namespace p = physical;
    const auto check = [](bool value, const std::string &message) { if (!value) throw std::runtime_error(message); };
    const auto rejects = [&](const auto &action, const char *message) {
        bool rejected = false; try { action(); } catch (const p::InvalidPhysicalPlan &) { rejected = true; }
        check(rejected,message);
    };
    auto query = join_query_fixture(tables,"l","l");
    query_outputs(query,{{"left_key",query_column(query,1,"k")},{"left_value",query_column(query,1,"v")},
        {"right_key",query_column(query,2,"k")},{"right_value",query_column(query,2,"v")}});
    PhysicalBuildOptions options; options.buckets=3;
    options.optimizer.rules[NativeOptimizerRule::JoinOrder]=false;
    options.optimizer.rules[NativeOptimizerRule::BuildSideProbeSide]=false;
    options.optimizer.rules[NativeOptimizerRule::UnusedColumns]=false;
    auto build=build_native_physical_query(query,tables,options);
    auto prepared=p::prepare_physical_plan(std::move(build.plan));
    auto partitions=p::lower_physical_partitions(prepared);
    const auto analysis=analyze_native_exchange_reuse(*build.session,prepared,partitions);
    check(ExchangeReuseOptions{}.enabled && NativePlanningOptions{}.exchange_reuse && analysis.enabled,
        "Exchange reuse analysis default is disabled");
    check(analysis.identity==prepared.plan().identity() && analysis.session==prepared.plan().session(),
        "proof result lost its plan/session scope");
    check(analysis.candidates.size()==1,"identical fixed source Exchanges were not recognized");
    const auto verify=[&](const p::PreparedPhysicalPlan &actual, const p::PartitionedPhysicalPlan &parts,
                          const ExchangeReuseAnalysis &proof) {
        return verify_native_exchange_reuse(*build.session,actual,parts,proof);
    };
    const auto selected=p::select_physical_exchange_reuse(prepared,partitions,analysis,verify);
    const auto &candidate=analysis.candidates.front();
    check(!(candidate.requested==candidate.representative) && candidate.fields.size()==2,
        "candidate did not retain distinct output occurrences");
    for(size_t i=0;i<candidate.fields.size();++i) {
        const auto &field=candidate.fields[i];
        check(field.representative.value!=field.requested.value && field.representative.ordinal==i && field.requested.ordinal==i,
            "cross-occurrence field mapping collapsed ValueIds or positions");
    }
    check(candidate.properties.partitioning.keys[0].output==candidate.requested &&
        candidate.properties.partitioning.keys[0].value==candidate.fields[0].requested.value,
        "reused Hash property leaked representative ValueId");
    ExchangeReuseOptions disabled;disabled.enabled=false;
    const auto off=analyze_native_exchange_reuse(*build.session,prepared,partitions,disabled);
    check(!off.enabled && off.candidates.empty() && off.identity==analysis.identity && off.session==analysis.session,"disabled analysis produced candidates");
    ExchangeReuseOptions bounded;bounded.maximum_signature_bytes=1;
    check(analyze_native_exchange_reuse(*build.session,prepared,partitions,bounded).candidates.empty(),
        "exhausted proof budget authorized reuse");
    // The owned contract recognizes Broadcast too, but never conflates modes or bucket counts.
    for(unsigned mode=0;mode<3;++mode) {
        p::DraftPhysicalPlan selected(prepared.plan().identity(),prepared.plan().session());
        for(const auto &entry:prepared.plan().sources())selected.add_source(entry.second);
        std::vector<p::OutputRef> sources;
        for(const auto &entry:prepared.plan().nodes())if(entry.second->kind()==p::PhysicalNodeKind::Source) {
            selected.add_node(entry.second->with_inputs(entry.second->inputs()));sources.push_back({entry.first,0});
        }
        check(sources.size()==2,"layout fixture source count changed");
        std::vector<p::InputPort> branches;
        for(unsigned side=0;side<2;++side) {
            const auto &fields=selected.plan().output(sources[side]).columns;
            p::InputPort input;input.port=0;input.producer=sources[side];input.columns=fields;
            for(unsigned i=0;i<fields.size();++i)input.bindings.push_back({i,i,fields[i].value});
            const p::NodeId id(900+side);
            p::NodeDescription description{id,{input},{{0,p::DatasetId(id.value),fields}},{},{}};
            auto spec=dynamic_cast<const p::ExchangeNode &>(prepared.plan().node(candidate.representative.node)).parameters();
            if(mode==0 || (mode==1 && side==1)) {
                spec.mode=p::ExchangeMode::Broadcast;spec.buckets=1;spec.hash.reset();spec.keys.clear();
            } else {
                spec.buckets=mode==2 && side==1?4:3;
                spec.keys={{{sources[side].node,0},0,fields[0].value}};
            }
            selected.add_node(std::make_unique<p::ExchangeNode>(description,spec));
            input.port=side;input.producer={id,0};branches.push_back(input);
        }
        const p::OutputRef root{p::NodeId(902),0};
        const auto fields=selected.plan().output({p::NodeId(900),0}).columns;
        p::NodeDescription description{root.node,branches,{{0,p::DatasetId(902),fields}},{},{}};
        selected.add_node(std::make_unique<p::UnionAllNode>(description,p::UnionAllSpec{}));
        p::ResultContract contract;contract.root=root;contract.columns=fields;
        for(unsigned i=0;i<fields.size();++i)contract.bindings.push_back({i,i,fields[i].value});
        selected.set_result(contract);
        auto selected_plan=p::prepare_physical_plan(std::move(selected));
        const auto selected_parts=p::lower_physical_partitions(selected_plan);
        const auto proof=analyze_native_exchange_reuse(*build.session,selected_plan,selected_parts);
        check(mode==0?proof.candidates.size()==1:proof.candidates.empty(),
            "Exchange mode or bucket count was not part of the proof");
    }
    // Source snapshots, occurrence multiplicity and actual scan domains are semantic inputs.
    for (unsigned mutation=0;mutation<3;++mutation) {
        p::DraftPhysicalPlan changed(prepared.plan().identity(),prepared.plan().session());
        bool first=true;
        for(const auto &entry:prepared.plan().sources()) {
            auto fixed=entry.second;
            if(first) {
                if(mutation==0)fixed.snapshot=SourceSnapshot{"another-version",1,"metadata",42};
                if(mutation==1)fixed.ranges.push_back(fixed.ranges.front());
                if(mutation==2)fixed.ranges.front().rows=p::ReadRange{0,1};
                first=false;
            }
            changed.add_source(std::move(fixed));
        }
        for(const auto &entry:prepared.plan().nodes())changed.add_node(entry.second->with_inputs(entry.second->inputs()));
        changed.set_result(prepared.plan().result());
        auto changed_plan=p::prepare_physical_plan(std::move(changed));
        const auto changed_parts=p::lower_physical_partitions(changed_plan);
        check(analyze_native_exchange_reuse(*build.session,changed_plan,changed_parts).candidates.empty(),
            "source version, repeated occurrence or row range was ignored");
        rejects([&]{p::validate_physical_exchange_reuse(changed_plan,changed_parts,selected,verify);},
            "stale Exchange selection accepted changed source version/ranges");
    }
    const auto repacked=p::lower_physical_partitions(prepared,[](const p::FixedSource &fixed){
        auto splits=p::fixed_source_partitions(fixed);
        for(auto &split:splits)split.id+=static_cast<uint32_t>(fixed.id.value*10);
        return splits;
    });
    check(analyze_native_exchange_reuse(*build.session,prepared,repacked).candidates.empty(),
        "different scan partition identities were ignored");
    // The first item cannot alter the execution graph, even after a positive proof.
    const auto before=p::lower_physical_stages(prepared,partitions,[&](const p::FragmentRequest &request){
        return encode_native_region(*build.session,request);
    });
    (void)analyze_native_exchange_reuse(*build.session,prepared,partitions);
    const auto after=p::lower_physical_stages(prepared,partitions,[&](const p::FragmentRequest &request){
        return encode_native_region(*build.session,request);
    });
    check(encode_plan(before.execution,"reuse-proof")==encode_plan(after.execution,"reuse-proof"),
        "proof analysis changed execution or sharing");
    std::set<p::NodeId> encoded;
    const auto shared=p::lower_physical_stages(prepared,partitions,[&](const p::FragmentRequest &request){
        encoded.insert(request.node.id);return encode_native_region(*build.session,request);
    },{},&selected,verify);
    check(shared.reused_exchanges.size()==1 && !shared.pruned_nodes.empty(),"selected Exchange did not prune its producer branch");
    check(shared.execution.stages.size()+shared.inline_outputs.size()+shared.pruned_nodes.size()+shared.reused_exchanges.size()==
        before.execution.stages.size()+before.inline_outputs.size(),
        "duplicate producer computations were still materialized");
    const bool representative_encoded=encoded.count(candidate.representative.node) ||
        std::any_of(shared.inline_outputs.begin(),shared.inline_outputs.end(),[&](const auto &entry) {
            return entry.second==candidate.representative.node && encoded.count(entry.first.node);
        });
    check(!encoded.count(candidate.requested.node) && representative_encoded,
        "reused Exchange encoded its own computation instead of the representative");
    for(auto node:shared.pruned_nodes)check(!encoded.count(node),"pruned producer reached fragment encoding");
    const auto canonical=shared.outputs.at(candidate.representative), alias=shared.outputs.at(candidate.requested);
    check(alias.stage==canonical.stage && alias.exchange==canonical.exchange && alias.rdd!=canonical.rdd,
        "reused reference lost physical sharing or logical RDD identity");
    // A producer shared with an independent live branch must not be pruned as an alias ancestor.
    {
        p::DraftPhysicalPlan diamond(prepared.plan().identity(),prepared.plan().session());
        for(const auto &entry:prepared.plan().sources())diamond.add_source(entry.second);
        std::set<p::NodeId> needed;
        std::vector<p::NodeId> pending{candidate.requested.node,candidate.representative.node};
        while(!pending.empty()) {
            const auto id=pending.back();pending.pop_back();if(!needed.insert(id).second)continue;
            const auto &node=prepared.plan().node(id);
            for(const auto &input:node.inputs())pending.push_back(input.producer.node);
        }
        for(auto id:needed){const auto &node=prepared.plan().node(id);diamond.add_node(node.with_inputs(node.inputs()));}
        const auto live=prepared.plan().node(candidate.requested.node).inputs()[0].producer;
        std::vector<p::InputPort> branches;
        for(const auto ref:{candidate.requested,candidate.representative,live}) {
            p::InputPort input;input.port=static_cast<uint32_t>(branches.size());input.producer=ref;
            input.columns=prepared.plan().output(ref).columns;
            for(unsigned i=0;i<input.columns.size();++i)input.bindings.push_back({i,i,input.columns[i].value});
            branches.push_back(input);
        }
        const auto fields=branches[0].columns;
        const p::OutputRef root{p::NodeId(990),0};
        p::NodeDescription node{root.node,branches,{{0,p::DatasetId(990),fields}},{},{}};
        diamond.add_node(std::make_unique<p::UnionAllNode>(node,p::UnionAllSpec{}));
        p::ResultContract contract;contract.root=root;contract.columns=fields;
        for(unsigned i=0;i<fields.size();++i)contract.bindings.push_back({i,i,fields[i].value});
        diamond.set_result(contract);
        auto diamond_plan=p::prepare_physical_plan(std::move(diamond));
        const auto diamond_parts=p::lower_physical_partitions(diamond_plan);
        const auto diamond_proof=analyze_native_exchange_reuse(*build.session,diamond_plan,diamond_parts);
        const auto chosen=p::select_physical_exchange_reuse(diamond_plan,diamond_parts,diamond_proof,verify);
        std::set<p::NodeId> visited;
        const auto lowered=p::lower_physical_stages(diamond_plan,diamond_parts,[&](const p::FragmentRequest &request){
            visited.insert(request.node.id);return encode_native_region(*build.session,request);
        },{},&chosen,verify);
        check(lowered.reused_exchanges.size()==1 && !lowered.pruned_nodes.count(live.node) && visited.count(live.node),
            "Exchange pruning removed an ancestor still required by another consumer");
    }
    for(unsigned corruption=0;corruption<5;++corruption) {
        auto forged=analysis;
        if(corruption==0)forged.candidates[0].fields[0].requested.value=p::ValueId(UINT64_MAX);
        if(corruption==1)forged.candidates[0].representative=forged.candidates[0].requested;
        if(corruption==2)forged.candidates[0].properties.partitioning.partitions=4;
        if(corruption==3)forged.candidates.push_back(forged.candidates[0]);
        if(corruption==4)forged.session=p::SessionId(UINT64_MAX);
        rejects([&]{p::select_physical_exchange_reuse(prepared,partitions,forged,verify);},
            "forged Exchange reference passed selection");
    }
    rejects([&]{p::select_physical_exchange_reuse(prepared,partitions,analysis,{});},
        "mutable diagnostics authorized reuse without a native proof");
    rejects([&]{p::lower_physical_stages(prepared,partitions,[&](const p::FragmentRequest &request){
        return encode_native_region(*build.session,request);
    },{},&selected,{});},"selected reference bypassed final proof validation");
    for(bool hash_reuse:{false,true})for(bool exchange_reuse:{false,true}) {
        NativePlanningOptions entry;entry.auto_broadcast=false;entry.narrow_pipeline=false;entry.optimizer=options.optimizer;
        entry.reuse_hash_partitioning=hash_reuse;entry.exchange_reuse=exchange_reuse;
        const auto execution=compile_native_query(query,tables,3,entry);
        check(execution.stages.size()==(exchange_reuse?shared.execution.stages.size():before.execution.stages.size()),
            "independent Exchange reuse switch did not select the expected graph");
        check(execution.strategy_reason.find(exchange_reuse?"exchange-reuse applied=1":"exchange-reuse disabled")!=std::string::npos,
            "production compiler did not honor Exchange analysis switch");
    }
    // Remap the full property set, including alternatives and order, without joining keys together.
    const auto &a=prepared.plan().output(candidate.representative).columns;
    const auto &b=prepared.plan().output(candidate.requested).columns;
    auto properties=prepared.properties().at(candidate.representative);
    auto alternative=properties.partitioning;
    alternative.keys={{{candidate.representative.node,0},1,a[1].value}};
    properties.proven_alternatives={alternative};
    properties.ordering.keys={{{candidate.representative,0,a[0].value},false,false,a[0].comparison}};
    const auto mapped=remap_exchange_reuse_properties(properties,a,b,candidate.representative,candidate.requested);
    check(mapped.proven_alternatives.size()==1 && mapped.proven_alternatives[0].keys[0].value==b[1].value &&
        mapped.ordering.keys[0].value.value==b[0].value,"alternative/order property mapping was incomplete");
    auto incompatible=b;incompatible[0].nullable=!incompatible[0].nullable;
    rejects([&]{remap_exchange_reuse_properties(properties,a,incompatible,candidate.representative,candidate.requested);},
        "reuse mapping accepted changed nullability");
    incompatible=b;incompatible[0].comparison.collation="another_collation";
    rejects([&]{remap_exchange_reuse_properties(properties,a,incompatible,candidate.representative,candidate.requested);},
        "reuse mapping accepted changed comparison domain");
    incompatible=b;incompatible[0].type=duckdb::LogicalType::INTEGER;
    rejects([&]{remap_exchange_reuse_properties(properties,a,incompatible,candidate.representative,candidate.requested);},
        "reuse mapping accepted changed native type");
    auto repeated_a=a,repeated_b=b;
    repeated_a[1]=repeated_a[0];repeated_b[1]=repeated_b[0];
    auto repeated=properties;repeated.proven_alternatives.clear();repeated.ordering={};
    repeated.partitioning.keys[0].ordinal=1;
    const auto repeated_mapping=remap_exchange_reuse_properties(repeated,repeated_a,repeated_b,candidate.representative,candidate.requested);
    check(repeated_mapping.partitioning.keys[0].ordinal==1 && repeated_mapping.partitioning.keys[0].value==repeated_b[1].value,
        "repeated output occurrence lost its ordinal mapping");
    auto forged=properties;forged.partitioning.keys[0].value=p::ValueId(UINT64_MAX);
    rejects([&]{remap_exchange_reuse_properties(forged,a,b,candidate.representative,candidate.requested);},
        "reuse mapping accepted an unbound property key");
    auto foreign=build_native_physical_query(query,tables,options);
    rejects([&]{analyze_native_exchange_reuse(*foreign.session,prepared,partitions);},
        "proof crossed native compilation sessions");

    const auto inspect=[&](NativeQuery input, const TableCatalog &fixed, const ExchangeReuseOptions &proof_options=ExchangeReuseOptions{}) {
        auto candidate_build=build_native_physical_query(input,fixed,options);
        auto candidate_plan=p::prepare_physical_plan(std::move(candidate_build.plan));
        const auto candidate_partitions=p::lower_physical_partitions(candidate_plan);
        return analyze_native_exchange_reuse(*candidate_build.session,candidate_plan,candidate_partitions,proof_options);
    };
    auto different=join_query_fixture(tables,"l","r");
    query_outputs(different,{{"lk",query_column(different,1,"k")},{"lv",query_column(different,1,"v")},
        {"rk",query_column(different,2,"k")},{"rv",query_column(different,2,"v")}});
    auto same_files=tables;same_files.at("r")=tables.at("l");
    check(inspect(different,same_files).candidates.empty(),"same filenames replaced source identity proof");
    auto different_key=query;
    different_key.native_blocks[0].joins.back().condition=comparison_expression("=",
        query_column(different_key,1,"k"),query_column(different_key,2,"v"));
    check(inspect(different_key,tables).candidates.empty(),"different Exchange keys were merged");

    // Force two pre-Exchange Project regions, including constants and renamed output occurrences.
    for(unsigned variant=0;variant<3;++variant) {
        auto projected=scan_query_fixture("l",tables.at("l"));
        query_outputs(projected,{{"k",query_column(projected,1,"k")},{"v",query_column(projected,1,"v")},
            {"tag",integer_expression(1)}});
        auto other=projected.native_blocks.front();other.inputs[0].source=2;
        projected.native_blocks[0].parent=3;other.parent=3;
        if(variant==1)other.projections.back().expression=integer_expression(2);
        if(variant==2) {
            const auto expression=scalar_expression("abs",{query_column(projected,1,"v")});
            other.projections.back().expression=expression;
            projected.native_blocks[0].projections.back().expression=expression;
            projected.native_blocks[0].output_schema.back().nullable=expression->nullable;
        }
        other.output_schema.back().nullable=other.projections.back().expression->nullable;
        auto relation=projected.relational->relations[0];relation.id=2;projected.relational->relations.push_back(relation);
        NativeQueryBlock outer;outer.inputs={{0,1,"a",projected.native_blocks[0].output_schema},{0,2,"b",other.output_schema}};
        outer.joins={{1,0,0,NativeJoinKind::Inner,{}},{2,0,0,NativeJoinKind::Inner,{}},
            {0,1,2,NativeJoinKind::Inner,comparison_expression("=",bind_column(1,"a",outer.inputs[0].schema,"k"),bind_column(2,"b",outer.inputs[1].schema,"k"))}};
        outer.join_root=3;
        if(variant==2)outer.joins.back().condition=comparison_expression("=",
            bind_column(1,"a",outer.inputs[0].schema,"tag"),bind_column(2,"b",outer.inputs[1].schema,"tag"));
        for(unsigned side=0;side<2;++side)for(const auto &field:outer.inputs[side].schema) {
            auto expression=bind_column(side+1,outer.inputs[side].alias,outer.inputs[side].schema,field.name);
            const auto name=std::to_string(side)+field.name;
            outer.projections.push_back({name,expression});
            outer.output_schema.push_back({static_cast<uint32_t>(outer.output_schema.size()+1),name,expression->type,expression->nullable});
        }
        projected.native_blocks.push_back(other);projected.native_blocks.push_back(outer);
        projected.native_root=3;projected.native_query_version=20;
        auto projected_build=build_native_physical_query(projected,tables,options);
        auto projected_plan=p::prepare_physical_plan(std::move(projected_build.plan));
        const auto projected_parts=p::lower_physical_partitions(projected_plan);
        const auto result=analyze_native_exchange_reuse(*projected_build.session,projected_plan,projected_parts);
        if(variant==1) {
            // DuckDB lifts these constants above the Exchange. Reusing the common scan is legal.
            for(const auto &candidate:result.candidates) {
                const auto &exchange=projected_plan.plan().node(candidate.requested.node);
                const auto &producer=projected_plan.plan().node(exchange.inputs()[0].producer.node);
                check(producer.outputs()[0].columns.size()==2,"different constant was included in reused output");
                if(producer.kind()==p::PhysicalNodeKind::PartitionLocal) {
                    auto native=projected_build.session->copy_region(producer.description().regions[0]);
                    for(const auto &expression:native.root->expressions)
                        check(expression->GetExpressionClass()==duckdb::ExpressionClass::BOUND_COLUMN_REF,
                            "common Project unexpectedly included a differing constant");
                } else check(producer.kind()==p::PhysicalNodeKind::Source,"unexpected common producer");
            }
        } else check(variant==0?!result.candidates.empty():result.candidates.empty(),
            "Project proof variant="+std::to_string(variant)+" candidates="+std::to_string(result.candidates.size()));
    }
    // Exercise native predicate canonicalization; only identical complete filters may match.
    auto filtered=query;
    for(bool equal:{true,false}) {
        filtered.native_blocks[0].filter=boolean_expression(ExpressionKind::And,{
            comparison_expression(">",query_column(filtered,1,"v"),integer_expression(0)),
            comparison_expression(">",query_column(filtered,2,"v"),integer_expression(equal?0:1))});
        const auto result=inspect(filtered,tables);
        check(equal?!result.candidates.empty():result.candidates.empty(),
            "predicate proof ignored constants or failed to normalize input identities");
        if(equal) {
            ExchangeReuseOptions no_expressions;no_expressions.maximum_expression_nodes=0;
            check(inspect(filtered,tables,no_expressions).candidates.empty(),
                "exhausted expression budget authorized a Filter proof");
        }
    }
}
} // namespace cspark::test
