#include "lemo/common/environment.hpp"
#include "lemo/duckdb/binding_environment.hpp"
#include "lemo/cli/query_planning.hpp"
#include "lemo/plan/capacity.hpp"
#include "lemo/native_planning/range.hpp"
#include "lemo/common/async_log.hpp"
#include <regex>
#include "lemo/optimizer/physical.hpp"
#include <sstream>
#include "../../../../tests/selected_output_fixture.hpp"
#include "../../../../tests/expression_builders.hpp"
#include "../../../../tests/native_query_fixture.hpp"
#include "../../../../tests/native_task_fragment_fixture.hpp"
#include "fragment_port_contracts.hpp"
#include "validation_view_contracts.hpp"
#include "private_state_contracts.hpp"
#include "grouping_input_contracts.hpp"
#include "cte_scope_contracts.hpp"
#include "exchange_reuse_contracts.hpp"
#include "exchange_reuse_recovery.hpp"
#include "evaluation_demand_contracts.hpp"
#include "scalar_boundary_contracts.hpp"
#include "optimizer_input_audit.hpp"
#include "source_statistics_contracts.hpp"
#include "state_codec_contracts.hpp"
#include "../../../../tests/registered_cluster_fixture.hpp"
#include "../../../../tests/rpc_fixture.hpp"
#include "lemo/worker/registration.hpp"
#include "lemo/native_planning/detail/row_domains.hpp"
#include "../src/query/physical_builder.hpp"
#include "../src/query/region_copy.hpp"
#include <duckdb/main/database.hpp>
#include <duckdb/planner/logical_operator_visitor.hpp>
#include <duckdb/planner/expression_iterator.hpp>
#include <duckdb/planner/expression/bound_function_expression.hpp>
#include <duckdb/main/connection.hpp>
#include <duckdb/main/client_context.hpp>
#include <duckdb/planner/operator/logical_dummy_scan.hpp>
#include <duckdb/planner/operator/logical_window.hpp>
#include <duckdb/planner/operator/logical_filter.hpp>
#include <duckdb/planner/operator/logical_order.hpp>
#include <duckdb/planner/expression/bound_columnref_expression.hpp>
#include <duckdb/planner/expression/bound_comparison_expression.hpp>
#include <duckdb/planner/operator/logical_projection.hpp>
#include <duckdb/planner/operator/logical_get.hpp>
#include <duckdb/planner/expression/bound_constant_expression.hpp>
#include <duckdb/planner/operator/logical_comparison_join.hpp>
#include <duckdb/parser/statement/logical_plan_statement.hpp>
#include "lemo/native_planning/physical.hpp"
#include "lemo/native_planning/runtime.hpp"
#include "lemo/native_planning/task.hpp"
#include "lemo/executor/executor.hpp"
#include "lemo/executor/output_writer.hpp"
#include "lemo/executor/native_plan.hpp"
#include "lemo/table/table.hpp"
#include "lemo/worker/server.hpp"
#include <duckdb/common/types/data_chunk.hpp>
#include <algorithm>
#include <filesystem>
#include <fstream>
#include <sstream>
#include <iomanip>
#include <cstdlib>
#include <iostream>
#include "lemo/adaptive/native_planning.hpp"
#include "lemo/compilation/table_output.hpp"
#include "../../lowering/physical/src/physical_compilation.hpp"
#include "lemo/adaptive/validated_plan.hpp"
#include "lemo/master/adaptive_plan_state.hpp"
#include "lemo/storage/immutable_file.hpp"
#include <map>
#include <optional>
#include <set>
#include <type_traits>
#include <unistd.h>

namespace {
using namespace lemo;
namespace fs = std::filesystem;
using Rows = std::vector<std::vector<std::optional<std::string>>>;
void check(bool value, const std::string &message) {
    if (!value) throw std::runtime_error(message);
}
void verify_region_node_copy() {
    namespace d = duckdb;
    struct Boundary : d::LogicalDummyScan {
        Boundary() : LogicalDummyScan(d::TableIndex(73)) {}
        void Serialize(d::Serializer &) const override {
            throw std::runtime_error("boundary subtree must not be serialized");
        }
    };
    struct FailingRoot : d::LogicalDummyScan {
        FailingRoot() : LogicalDummyScan(d::TableIndex(11)) {}
        void Serialize(d::Serializer &) const override { throw std::runtime_error("root copy failure"); }
    };
    d::DuckDB db(nullptr);
    d::Connection connection(db);
    connection.context->RunFunctionInTransaction([&] {
        d::vector<d::unique_ptr<d::Expression>> expressions;
        expressions.push_back(d::make_uniq<d::BoundConstantExpression>(d::Value(42)));
        d::LogicalProjection root(d::TableIndex(19),std::move(expressions));
        auto boundary = d::make_uniq<Boundary>();
        boundary->children.push_back(d::make_uniq<d::LogicalDummyScan>(d::TableIndex(901)));
        auto *original = boundary.get();
        root.children.push_back(std::move(boundary));
        auto copied = native_physical::copy_region_node(root,*connection.context);
        check(root.children.size()==1 && root.children[0].get()==original,
              "region copy changed original child ownership");
        check(copied->expressions.size()==1 && copied->expressions[0].get()!=root.expressions[0].get() &&
              copied->expressions[0]->Equals(*root.expressions[0]),"region root expression not independently copied");
        auto binder=d::Binder::CreateBinder(*connection.context);
        d::LogicalPlanStatement statement(std::move(copied));
        auto bound=binder->Bind(static_cast<d::SQLStatement &>(statement));
        check(binder->GenerateTableIndex().index==902,"region skeleton lost boundary table-index reservation");
        FailingRoot failing;
        failing.children.push_back(d::make_uniq<Boundary>());
        auto *saved=failing.children[0].get();
        bool rejected=false;
        try { (void)native_physical::copy_region_node(failing,*connection.context); }
        catch (const std::runtime_error &error) { rejected=std::string(error.what())=="root copy failure"; }
        check(rejected && failing.children.size()==1 && failing.children[0].get()==saved,
              "failed region copy did not restore original children");
    });
}
// These fixtures have no business BLOBs. Every codec must belong to an
// external file column; a typed internal edge must contribute no codecs.
// Exercise the compiler boundary without native encoding or schedulable Tasks.
void verify_execution_region_planning(const TableCatalog &tables) {
    namespace p = physical;
    namespace c = physical::compilation;
    auto query = test::scan_query_fixture("l", tables.at("l"));
    auto native = build_native_physical_query(query, tables);
    auto prepared = p::prepare_physical_plan(std::move(native.plan));
    c::PhysicalComputationPlan graph;
    graph.identity = prepared.plan().identity();
    graph.session = prepared.plan().session();
    graph.execution.result_stage = 2;
    c::PhysicalComputation parent; parent.id = 1;
    parent.request.identity = graph.identity; parent.request.session = graph.session;
    parent.request.kind = p::PhysicalNodeKind::Empty;
    for (uint32_t id : {10U, 20U}) {
        c::ComputationPartition partition; partition.id = id;
        parent.partitions.push_back(std::move(partition));
    }
    c::PhysicalComputation child; child.id = 2;
    child.request.identity = graph.identity; child.request.session = graph.session;
    child.request.kind = p::PhysicalNodeKind::Empty;
    for (uint32_t id : {20U, 10U}) {
        c::ComputationPartition partition;
        partition.id = static_cast<uint32_t>(child.partitions.size());
        PlanInput input; input.producer = ProducerPartition{1, id, 0, 0};
        partition.inputs.push_back(std::move(input));
        partition.input_ports.push_back({7, {0}, PartitionReadKind::Narrow, 0});
        child.partitions.push_back(std::move(partition));
    }
    graph.computations.push_back(std::move(parent));
    graph.computations.push_back(std::move(child));
    {
        auto foreign = graph; ++foreign.identity.revision;
        bool rejected = false;
        try { (void)c::plan_execution_regions(std::move(foreign), prepared); }
        catch (const std::invalid_argument &) { rejected = true; }
        check(rejected, "Region planning accepted another physical revision");
    }
    static_assert(!std::is_copy_constructible<c::ExecutionRegionPlan>::value, "selected Region graph must have one owner");
    static_assert(!std::is_copy_constructible<c::CompiledExecutionPlan>::value, "compiled templates must have one owner");
    for (unsigned variant : {0U, 1U, 2U, 3U}) {
        auto invalid = graph;
        if (variant == 2) {
            PlanInput back; back.producer = ProducerPartition{2, 0, 0, 0};
            invalid.computations[0].partitions[0].inputs.push_back(back);
            invalid.computations[0].partitions[0].input_ports.push_back({0, {0}, PartitionReadKind::Narrow, 0});
        } else if (variant == 3) invalid.computations[1].id = 1;
        else if (variant == 1) invalid.computations[1].partitions[0].inputs[0].producer->stage_id = 99;
        else invalid.computations[1].partitions[0].input_ports[0].inputs = {9};
        bool rejected = false;
        try { (void)c::plan_execution_regions(std::move(invalid), prepared); }
        catch (const std::invalid_argument &) { rejected = true; }
        check(rejected, "Region planning accepted an invalid input graph before encoding");
    }
    auto selected = c::plan_execution_regions(graph, prepared);
    check(selected.owner(1) == 2 && selected.groups().size() == 1,
        "one-to-one permuted partitions did not form one execution region");
    c::ExecutionRegionProofs proofs;
    proofs.identity = graph.identity; proofs.session = graph.session;
    auto direct = c::plan_execution_regions(graph, proofs);
    check(direct.groups() == selected.groups() && direct.owner(1) == selected.owner(1),
        "proof selector diverged from Prepared adapter");
    {
        auto grouped = graph;
        auto &consumer = grouped.computations[1];
        consumer.request.require_inline_inputs = true;
        auto &task = consumer.partitions[0];
        task.inputs.push_back(consumer.partitions[1].inputs.front());
        task.input_ports[0].inputs.push_back(1);
        consumer.partitions.resize(1);
        check(c::plan_execution_regions(grouped, proofs).groups().size() == 1,
            "many-to-one narrow parents became materialized Tasks");
        grouped.computations[0].exchanges.push_back({1,0,ExchangeKind::Gather,1,0});
        bool refused = false;
        try { (void)c::plan_execution_regions(grouped,proofs); }
        catch (const std::invalid_argument &) { refused = true; }
        check(refused,"required native concatenation silently crossed an Exchange writer");
    }
    const p::NodeId producer_node(901), consumer_node(902);
    auto dependent = graph;
    dependent.traces.push_back({producer_node, 1});
    dependent.traces.push_back({consumer_node, 2});
    proofs.native_evaluation_dependencies.push_back({producer_node, consumer_node});
    check(c::plan_execution_regions(dependent, proofs).groups().size() == 1,
        "proof selector rejected an inlined native evaluation dependency");
    proofs.shared_boundaries.insert(producer_node);
    bool shared_rejected = false;
    try { (void)c::plan_execution_regions(dependent, proofs); }
    catch (const p::EvaluationBoundaryUnavailable &) { shared_rejected = true; }
    check(shared_rejected, "proof selector lost the shared-boundary evaluation refusal");
    proofs.shared_boundaries.clear();
    dependent.traces.clear();
    bool missing_trace = false;
    try { (void)c::plan_execution_regions(dependent, proofs); }
    catch (const p::EvaluationBoundaryUnavailable &) { missing_trace = true; }
    check(missing_trace, "proof selector accepted an unproved native evaluation dependency");
    graph.computations[1].partitions[1].inputs[0].producer->task_id = 20;
    check(c::plan_execution_regions(graph, prepared).groups().size() == 2,
        "duplicated parent evaluation crossed the execution region boundary");
    graph.computations[1].partitions[1].inputs[0].producer->task_id = 10;
    graph.computations[0].exchanges.push_back({1, 0, ExchangeKind::Gather, 1, 0});
    check(c::plan_execution_regions(graph, prepared).groups().size() == 2,
        "execution region crossed an explicit Exchange writer");
    // Verify the encoder cannot change the request's public/port contracts.
    const auto source = std::find_if(prepared.plan().nodes().begin(), prepared.plan().nodes().end(),
        [](const auto &entry) { return entry.second->kind() == p::PhysicalNodeKind::Source; });
    check(source != prepared.plan().nodes().end(), "compiler fixture has no Source");
    const auto request = c::make_fragment_request(prepared, *source->second);
    for (bool bad_port : {false, true}) {
        bool rejected = false;
        try {
            c::compile_fragment(request, [&](const p::FragmentRequest &actual) {
                auto encoded = encode_native_region(*native.session, actual);
                check(encoded.checked && same_native_task_fragment(encoded.checked->fragment(),encoded.fragment),
                    "native encoder did not publish its finalized computation");

                if (bad_port) ++encoded.ports.front().native_port;
                else encoded.fragment.output_schema.front().name = "forged";
                return encoded;
            });
        } catch (const std::invalid_argument &) { rejected = true; }
        check(rejected, "native compiler changed its selected output or port contract");
    }
}
NativeQuery shared_union_fixture(const TableCatalog &tables, unsigned mode=0) {
    auto query=test::scan_query_fixture("l",tables.at("l"));
    if(mode==1)test::query_outputs(query,{{"k",test::query_column(query,1,"k")},{"v",cast_expression(test::query_column(query,1,"v"),{TypeKind::Double})}});
    if(mode>=2)test::query_outputs(query,{{"k",test::query_column(query,1,"k")},{"v",arithmetic_expression(ExpressionKind::Add,
        test::query_column(query,1,"v"),integer_expression(INT64_MAX))}});
    query.native_blocks.front().materialized=true;
    NativeQueryBlock branch;branch.inputs={{0,1,"s",query.native_blocks.front().output_schema}};
    branch.joins={{1,0,0,NativeJoinKind::Inner,{}}};branch.join_root=1;
    branch.output_schema=query.native_blocks.front().output_schema;
    for(const auto &field:branch.output_schema)branch.projections.push_back({field.name,bind_column(1,"s",branch.output_schema,field.name)});
    query.native_blocks.push_back(branch);query.native_blocks.push_back(branch);
    NativeQueryBlock combined;combined.kind=NativeQueryKind::UnionAll;combined.left=2;combined.right=3;
    combined.output_schema=branch.output_schema;query.native_blocks.push_back(combined);query.native_root=4;
    if(mode==3) {
        NativeQueryBlock limited=branch;limited.inputs.front().query=4;limited.has_slice=true;limited.limit=0;
        query.native_blocks.push_back(limited);query.native_root=5;
    }
    return query;
}
NativeQuery mixed_shared_union_fixture(const TableCatalog &tables,unsigned mode=0,bool unequal=false) {
    auto query=shared_union_fixture(tables,mode==3?2:mode);
    // ((shared UNION ALL independent) UNION ALL shared): the middle Union
    // used to renumber partitions and split one shared producer across Tasks.
    auto independent=query.native_blocks.front();independent.materialized=false;
    if(unequal) {
        TableDefinition fixed({},tables.at("r").schema);fixed.snapshot=tables.at("r").snapshot;
        query.relational->relations.push_back({2,"r","r",fixed});independent.inputs.front().source=2;
    }
    auto branch=query.native_blocks[2];query.native_blocks[2]=independent;
    query.native_blocks.push_back(branch);
    auto combined=query.native_blocks[3];combined.left=4;combined.right=5;
    query.native_blocks.push_back(combined);query.native_root=6;
    if(mode==3) {
        branch.inputs.front().query=6;branch.has_slice=true;branch.limit=0;
        query.native_blocks.push_back(branch);query.native_root=7;
    }
    return query;
}
void verify_shared_union_execution(const TableCatalog &tables,const fs::path &root,
        WorkerServer &first,WorkerServer &second,DuckDBExecutor &db) {
    for(unsigned mode:{0u,1u,2u,3u,4u,5u,6u,7u,8u,9u,10u,11u,12u,13u,14u,15u}) {
        std::cerr<<"RUN shared Union mode="<<mode<<std::endl;
        auto inputs=tables;if(mode>=12)inputs.at("r").files.resize(3,inputs.at("r").files.front());
        auto query=mode>=4?mixed_shared_union_fixture(inputs,(mode-4)%4,mode>=8):shared_union_fixture(inputs,mode);
        auto plan=compile_native_query(query,inputs,3);
        if(mode%4==1) {
            // Inject a native volatile producer into this compiled topology.
            // NativeQuery's public scalar whitelist need not grow for a fixture.
            duckdb::DuckDB database(nullptr);duckdb::Connection compiler(database);size_t changed=0;std::optional<uint32_t> producer_identity;
            for(auto &stage:plan.stages) {
                const auto rewrite=[&](NativeTaskFragment &fragment) {
                    auto region=decode_native_region(fragment);
                    for(auto &node:region.nodes) if((!producer_identity || node.identity==*producer_identity) && node.fragment.sources.size()==1 && node.fragment.sources[0].schema.size()==2 && node.fragment.output_schema.size()==2 &&
                        node.fragment.output_schema[1].type.kind==TypeKind::Double &&
                        node.fragment.sources[0].schema[1].type.kind==TypeKind::BigInt) {
                        producer_identity=node.identity;
                        const auto &source=node.fragment.sources[0];register_native_fragment_source(compiler,native_source_definition(source));
                        auto body=plan_native_query(compiler,test::state_codec_contracts::parse(compiler,
                            "SELECT "+sql_identifier(source.schema[0].name)+" AS "+sql_identifier(node.fragment.output_schema[0].name)+
                            ",random() AS "+sql_identifier(node.fragment.output_schema[1].name)+" FROM "+native_source_function(source.port)+"()"));
                        node.fragment=native_task_fragment(serialize_native_fragment(compiler,body),node.fragment.sources,node.fragment.output_schema);++changed;
                    }
                    fragment=make_native_region_base(std::move(region),fragment.sources)->fragment();
                };
                rewrite(*stage.native_fragment);for(auto &variant:stage.native_variants)rewrite(variant);
            }
            check(changed>=1 && producer_identity,"shared Union volatile fixture did not identify its producer");validate_plan(plan);
        }
        if(mode%4<2)check(plan.stages.size()==1 && plan.stages.front().tasks.size()==(mode>=12?3u:tables.at("l").files.size()),
            "shared Union retained an ordinary intermediate file");
        test::RegisteredCoordinator coordinator(root/("shared-union-"+std::to_string(mode)),{first.endpoint(),second.endpoint()});
        bool failed=false;
        try {
            const auto output=coordinator.execute(plan);
            check(mode%4!=2,"consumed shared Union suppressed producer overflow");
            const auto scan="read_parquet("+sql_string(output.string())+")";
            check(db.query("SELECT * FROM "+scan).rows==(mode%4==3?0u:mode>=12?26u:mode>=8?18u:mode>=4?21u:14u),"shared Union changed bag multiplicity");
            if(mode==8) {
                std::string files="[";for(const auto &path:tables.at("l").files){if(files.size()>1)files+=",";files+=sql_string(path.string());}files+="]";
                const auto expected="SELECT * FROM read_parquet("+files+") UNION ALL SELECT * FROM read_parquet("+
                    sql_string(tables.at("r").files.front().string())+") UNION ALL SELECT * FROM read_parquet("+files+")";
                check(db.query("WITH expected AS ("+expected+"), actual AS (SELECT * FROM "+scan+") "
                    "(SELECT * FROM expected EXCEPT ALL SELECT * FROM actual) UNION ALL "
                    "(SELECT * FROM actual EXCEPT ALL SELECT * FROM expected)").rows==0,"unequal Union changed the complete row bag");
            }
            if(mode==1)check(db.query("SELECT v FROM "+scan+" GROUP BY v HAVING count(*)<>2").rows==0,
                "shared Union evaluated random() separately in each branch");
            if(mode>=4 && mode%4==1)check(db.query("SELECT v FROM "+scan+" WHERE v<>trunc(v) GROUP BY v HAVING count(*)<>2").rows==0 &&
                db.query("SELECT * FROM "+scan+" WHERE v<>trunc(v)").rows==14,
                "mixed shared Union reevaluated its volatile producer or changed independent input");
        } catch(const std::exception &error) {
            if(mode%4!=2)throw;
            const std::string message=error.what();check(message.find("Overflow")!=std::string::npos || message.find("overflow")!=std::string::npos,
                "shared Union returned an unrelated failure");failed=true;
        }
        check(failed==(mode%4==2),"shared Union changed demand/error semantics");
        if(mode==0 || mode==4 || mode==8 || mode==12) {
            DuckDBExecutor cancelled((root/("shared-union-cancel-"+std::to_string(mode))).string());size_t batches=0;bool stopped=false;
            const auto fragment=*plan.stages.front().native_fragment;
            check(fragment.sources.size()==(mode>=4?2u:1u),"shared Union cancellation source domain changed");
            DuckDBPlan native{[&](duckdb::Connection &connection) {
                std::vector<NativeFileInput> inputs;
                for(const auto &source:fragment.sources)inputs.push_back({source.port,{tables.at("l").files.front().string()},false,{}});
                return restore_native_task(connection,fragment,inputs,
                    [&](uint32_t port,const duckdb::vector<duckdb::LogicalType> &) {
                        check(port==0,"shared Union cancellation selected another output");
                        return NativeTaskOutputSink{[&](duckdb::DataChunk &) {
                            ++batches;cancelled.request_stop();cancelled.check_stopped();
                        }};
                    });
            }};
            try {cancelled.query(native,[](duckdb_data_chunk) {return true;});}
            catch(const Cancelled &) {stopped=true;}
            check(stopped && batches==1,"shared Union ignored cancellation during output consumption");
        }
    }
}
void verify_default_execution_regions(const TableCatalog &tables) {
    verify_execution_region_planning(tables);
    auto scan = test::scan_query_fixture("l",tables.at("l"));
    const auto k = test::query_column(scan,1,"k"), v = test::query_column(scan,1,"v");
    test::query_outputs(scan,{{"k",k},{"next",arithmetic_expression(ExpressionKind::Add,v,integer_expression(1))}});
    NativePlanningOptions options;
    options.optimizer.rules[NativeOptimizerRule::TopN] = false;
    const auto local = compile_native_query(scan,tables,3,options);
    check(local.stages.size() == 1 && local.stages.front().exchanges.empty() &&
        is_native_region(*local.stages.front().native_fragment), "Source/Project must execute in one default Stage");
    check(local.stages.front().id == 0 && local.result_stage == 0,
        "single compiled Stage must be numbered zero");
    const auto single_region = decode_native_region(*local.stages.front().native_fragment);
    check(single_region.outputs.size()==1 && single_region.outputs[0].port==0 &&
        single_region.outputs[0].node==single_region.nodes.size() &&
        local.stages.front().native_fragment->payload.rfind("LEMO_REGION 3 ",0)==0,
        "new single-output compilation retained an implicit Region output");
    {
        auto multiple=tables;
        multiple.at("l").files.resize(4,multiple.at("l").files.front());
        CompiledQuery shared=compile_native_query(scan,multiple,3,options);
        check(shared.stages.size()==1 && shared.stages[0].tasks.size()==4 && shared.stages[0].native_variants.empty(),
            "identical computation changed per-file Task bindings");
        check(shared.validation && !shared.stages[0].checked_computations.empty(),"compiler lost checked computations");
        const auto checked=shared.stages[0].checked_computations[0];
        const auto snapshot=make_plan_snapshot_from_validation(shared,"compiled-inspection",shared.validation);
        check(snapshot->task_base(shared.stages[0].id,0)->computation()==checked,
            "first snapshot rebuilt compiler computation");
        check(describe_plan(*snapshot)==describe_plan(shared),"checked description changed semantics");
        const auto &analysis=snapshot->shuffle_read_analysis(shared.stages[0].id);
        check(analysis.groups==analyze_physical_shuffle_reads(shared,shared.stages[0]).groups,
            "cached read inspection differs from current bindings");
        auto stale=shared.stages[0];stale.native_fragment->payload+=" trailing";
        bool rejected=false;try{(void)checked_stage_computation(stale,0);}catch(const std::exception &){rejected=true;}
        check(rejected,"mutable fragment used stale compiler evidence");
        validate_plan(shared);
    }
    {
        auto shared = test::scan_query_fixture("l",tables.at("l"));
        shared.native_blocks.front().materialized = true;
        auto consumer = shared.native_blocks.front(); consumer.materialized = false;
        consumer.inputs = {{0,1,"s",shared.native_blocks.front().output_schema}};
        shared.native_blocks.push_back(consumer); shared.native_root = 2;
        const auto plan = compile_native_query(shared,tables,3,options);
        check(plan.stages.size()==1 && plan.stages.front().tasks.size()==tables.at("l").files.size(),
            "non-Shuffle shared computation retained a file Stage or changed source parallelism");
        const auto graph = decode_native_region(*plan.stages.front().native_fragment);
        check(std::count_if(graph.nodes.begin(),graph.nodes.end(),[](const auto &node){return node.shared;})==1,
            "shared boundary did not retain one native producer");
        validate_plan(plan);
    }
    {
        auto shared=shared_union_fixture(tables);
        const auto plan=compile_native_query(shared,tables,3,options);
        check(plan.stages.size()==1 && plan.stages.front().tasks.size()==tables.at("l").files.size(),
            "shared terminal Union retained non-Shuffle files or repeated producer partitions");
        const auto graph=decode_native_region(*plan.stages.front().native_fragment);
        check(std::any_of(graph.nodes.begin(),graph.nodes.end(),[](const auto &node){return node.shared;}),
            "shared terminal Union lost native single evaluation");
    }
    {
        auto plan=compile_native_query(mixed_shared_union_fixture(tables),tables,3,options);
        check(plan.stages.size()==1 && plan.stages.front().tasks.size()==tables.at("l").files.size(),
            "mixed shared Union retained non-Shuffle materialization");
    }
    {
        namespace p=lemo::physical;
        auto build=build_native_physical_query(mixed_shared_union_fixture(tables),tables);
        const auto found=std::find_if(build.plan.plan().nodes().begin(),build.plan.plan().nodes().end(),
            [](const auto &entry){return entry.second->kind()==p::PhysicalNodeKind::UnionAll;});
        check(found!=build.plan.plan().nodes().end(),"mixed Union fixture lost its physical node");
        const auto &node=dynamic_cast<const p::UnionAllNode &>(*found->second);
        auto description=node.description();auto input=description.inputs.back();input.port=0;
        const auto &column=input.columns.front();
        p::NodeDescription exchange{p::NodeId(1000),{input},{{0,p::DatasetId(1000),input.columns}},{},{}};
        p::ExchangeSpec hash;hash.mode=p::ExchangeMode::Hash;hash.buckets=tables.at("l").files.size();
        hash.keys={{input.producer,0,column.value}};
        hash.hash=p::HashContract{"v2.0.0","duckdb_hash","unsigned_hash_modulo",{column.type},{column.comparison}};
        build.plan.add_node(std::make_unique<p::ExchangeNode>(exchange,hash));
        description.inputs.back().producer={exchange.id,0};
        std::vector<p::PhysicalNodePtr> replacements;
        replacements.push_back(std::make_unique<p::UnionAllNode>(description,node.parameters()));
        build.plan.replace_nodes(std::move(replacements));
        auto prepared=p::prepare_physical_plan(std::move(build.plan));
        auto rdds=p::lower_physical_partitions(prepared);
        check(rdds.output({description.id,0}).concatenated_inputs,
            "shared Union treated a direct Shuffle input as a one-to-one narrow read");
    }
    {
        auto plan=compile_native_query(mixed_shared_union_fixture(tables,0,true),tables,3,options);
        check(plan.stages.size()==1 && plan.stages.front().tasks.size()==tables.at("l").files.size(),
            "unequal shared Union retained non-Shuffle materialization");
    }
    scan.native_blocks[0].order = {{k,false,false}};
    scan.native_blocks[0].has_slice = true; scan.native_blocks[0].limit = 2;
    const auto sorted = compile_native_query(scan,tables,3,options);
    bool local_candidate=false;
    for (const auto &stage : sorted.stages) {
        auto leaves=is_native_region(*stage.native_fragment) ? decode_native_region(*stage.native_fragment).nodes :
            std::vector<NativeExecutionRegionNode>{{1,*stage.native_fragment,{}}};
        for (const auto &leaf : leaves) if (leaf.fragment.format_version==39 || leaf.fragment.format_version==40) {
            if (stage.tasks.size()==3) local_candidate=true;
        }
    }
    check(local_candidate,"sorted slice lacks local candidates");
    const auto sink = std::find_if(sorted.stages.begin(),sorted.stages.end(),
        [&](const auto &stage) { return stage.id == sorted.result_stage; });
    check(sink != sorted.stages.end() && is_native_region(*sink->native_fragment), "Sort and Limit did not share a region");
    const auto region = decode_native_region(*sink->native_fragment);
    check(region.nodes.size() >= 2 && sink->tasks.size() == 1, "complete sorted region lost its Single domain");
    const auto spec = plan_task_spec(sorted,*sink,sink->tasks.front(),{"region-contract",sink->id,0,0},"/region");
    check(required_task_protocol(spec) == 49, "region lost its inner computation protocol");
    check(encode_task_spec(decode_task_spec(encode_task_spec(spec))) == encode_task_spec(spec), "region Task codec changed graph");
    const auto rejects = [&](auto action) {
        bool rejected = false; try { action(); } catch (const std::exception &) { rejected = true; }
        check(rejected,"invalid execution region was accepted");
    };
    rejects([&] {
        auto bad = region; bad.nodes.back().inputs.front().node = bad.nodes.size() + 1;
        bad.nodes.back().inputs.front().external = 0;
        (void)make_native_region_base(std::move(bad),sink->native_fragment->sources)->fragment();
    });
    rejects([&] {
        auto bad = sorted; bad.stages.back().tasks.front().input_ports.front().inputs.clear(); validate_plan(bad);
    });
    rejects([&] {
        auto bad = sorted; bad.stages.back().tasks.front().input_ports.front().read_group = 99; validate_plan(bad);
    });
    auto join = test::join_query_fixture(tables,"l","r"); options.auto_broadcast = false;
    const auto joined = compile_native_query(join,tables,3,options);
    check(joined.stages.size() == 3,"two Hash Exchanges and their Join should form three Stages");
    const auto wire = encode_plan(joined, "stage-numbering");
    const auto decoded = decode_plan(wire, "stage-numbering");
    check(decoded.result_stage == 2 && decoded.stages.size() == 3,
        "compiled result Stage identity did not survive plan round trip");
    const auto explanation = describe_plan(decoded);
    const auto first = explanation.find("\nstage 0 ");
    const auto second = explanation.find("\nstage 1 ");
    const auto third = explanation.find("\nstage 2 ");
    check(first < second && second < third && third != std::string::npos,
        "EXPLAIN must list compiled Stages in numbered order");
    for (size_t i = 0; i < decoded.stages.size(); ++i) {
        const auto &stage = decoded.stages[i];
        check(stage.id == i, "compiled Stage IDs must be contiguous in dependency order");
        for (const auto &task : stage.tasks)
            for (const auto &input : task.inputs)
                if (input.producer)
                    check(input.producer->stage_id < stage.id, "producer must precede its consumer Stage");
    }
    std::cout << "PASS default execution regions and mandatory boundary contracts" << std::endl;
}
void verify_task_boundary_codecs(const ExecutionPlan &plan) {
    for (const auto &stage : plan.stages) {
        const auto verify = [&](const NativeTaskFragment &fragment) {
            duckdb::DuckDB database(nullptr); duckdb::Connection connection(database);
            auto body = restore_native_task_plan(connection, fragment);
            size_t packs = 0, unpacks = 0, routes = 0;
            const auto expression = [&](const auto &self, const duckdb::Expression &value) -> void {
                if (value.GetExpressionClass() == duckdb::ExpressionClass::BOUND_FUNCTION) {
                    const auto name = value.Cast<duckdb::BoundFunctionExpression>().Function().GetName().GetIdentifierName();
                    routes += name.find("__lemo_native_range_bucket_") == 0;
                    packs += name == "lemo_native_state_pack_v1" || name == "lemo_native_value_pack_v1";
                    unpacks += name == "lemo_native_state_unpack_v1" || name == "lemo_native_value_unpack_v1";
                }
                duckdb::ExpressionIterator::EnumerateChildren(value,
                    [&](const duckdb::Expression &child) { self(self, child); });
            };
            const auto visit = [&](const auto &self, const duckdb::LogicalOperator &op) -> void {
                duckdb::LogicalOperatorVisitor::EnumerateExpressions(op,
                    [&](const duckdb::unique_ptr<duckdb::Expression> *value) { expression(expression, **value); });
                for (const auto &child : op.children) self(self, *child);
            };
            visit(visit, *body.root);
            check(packs == 0 && unpacks == 0 && routes == 0,
                "Task computation contains custom transport functions: stage=" + std::to_string(stage.id) +
                " pack=" + std::to_string(packs) + " unpack=" + std::to_string(unpacks));
        };
        if (stage.native_fragment) verify(*stage.native_fragment);
        for (const auto &variant : stage.native_variants) verify(variant);
    }
}
Rows rows(DuckDBExecutor &db, const std::string &sql) {
    Rows result;
    db.query(sql, [&](duckdb_data_chunk chunk) {
        auto &data = *reinterpret_cast<duckdb::DataChunk *>(chunk);
        for (duckdb::idx_t row = 0; row < data.size(); ++row) {
            std::vector<std::optional<std::string>> values;
            for (duckdb::idx_t col = 0; col < data.ColumnCount(); ++col) {
                const auto value = data.GetValue(col, row);
                values.push_back(value.IsNull() ? std::nullopt : std::optional<std::string>(value.ToString()));
            }
            result.push_back(std::move(values));
        }
        return true;
    });
    return result;
}
NativeQuery aggregate_query(const TableDefinition &source, bool grouped, bool integer_sum = false) {
    auto query = test::scan_query_fixture("l", source);
    auto &block = query.native_blocks.front();
    block.aggregation = true;
    const auto k = test::query_column(query, 1, "k");
    const auto v = test::query_column(query, 1, "v");
    const DataType output = integer_sum ? DataType{TypeKind::Decimal, 38, 0} : DataType{TypeKind::Double};
    const auto argument = integer_sum ? v : cast_expression(v, {TypeKind::Double});
    block.aggregates = {{"sum", output, {argument}}};
    const auto sum = test::aggregate_reference(output, 1);
    if (grouped) {
        block.groups = {k};
        test::query_outputs(query, {{"k", k}, {"total", sum}});
    } else test::query_outputs(query, {{"total", sum}});
    return query;
}
NativeQuery nested_topn_join_query(const TableCatalog &tables, NativeJoinKind kind) {
    auto query=test::join_query_fixture(tables,"l","r",kind);

    auto first=test::scan_query_fixture("l",tables.at("l")).native_blocks.front();
    first.parent=3;first.has_slice=true;first.limit=2;
    first.order={{bind_column(1,"s",first.inputs[0].schema,"k"),false,false},
                 {bind_column(1,"s",first.inputs[0].schema,"v"),false,false}};
    auto second=first;second.inputs[0].source=2;second.limit=1;
    NativeQueryBlock joined;
    joined.inputs={{0,1,"a",first.output_schema},{0,2,"b",second.output_schema}};
    const auto left=bind_column(1,"a",first.output_schema,"k");
    const auto right=bind_column(2,"b",second.output_schema,"k");
    joined.joins={{1,0,0,NativeJoinKind::Inner,{}},{2,0,0,NativeJoinKind::Inner,{}},
                 {0,1,2,kind,comparison_expression("=",left,right)}};
    joined.join_root=3;joined.projections={{"lk",left},{"rk",right}};
    joined.output_schema={{1,"lk",{},true},{2,"rk",{},true}};
    joined.order={{left,false,false}};joined.has_slice=true;joined.limit=2;
    query.native_blocks={first,second,joined};query.native_root=3;
    return query;
}
void verify_intermediate_topn(const NativeQuery &query, const TableCatalog &tables) {
    // A post-selection projection can share its execution region with TopN.
    // Inspect the same expanded leaf graph validated by production, retaining
    // the incomplete-domain tampering checks for embedded intermediate TopN.
    const auto plan=expand_native_execution_regions_for_validation(compile_native_query(query,tables,3));
    validate_plan(plan);
    bool observed=false;
    for(size_t index=0;index<plan.stages.size();++index) {
        const auto &stage=plan.stages[index];
        if(!stage.native_fragment->topn || stage.id==plan.result_stage || stage.native_fragment->topn->role==NativeTopNRole::Local)continue;
        check(stage.native_fragment->topn->role==NativeTopNRole::Global && stage.tasks.size()==1,
            "intermediate Top-N lost its complete computation domain");
        observed=true;
        const auto rejects=[&](ExecutionPlan changed) {
            bool rejected=false;
            try {validate_plan(changed);} catch(const std::exception &) {rejected=true;}
            check(rejected,"intermediate Top-N admitted an incomplete input domain");
        };
        auto multiple=plan;multiple.stages[index].tasks.push_back(stage.tasks.front());
        multiple.stages[index].tasks.back().id=1;rejects(std::move(multiple));
        auto shuffled=plan;shuffled.stages[index].tasks[0].input_ports[0].kind=PartitionReadKind::Shuffle;
        rejects(std::move(shuffled));
    }
    check(observed,"nested Top-N fixture did not publish an intermediate output");
}
void verify_distributed_topn(const NativeQuery &query,const TableCatalog &tables) {
    namespace p=physical;
    PhysicalBuildOptions options;options.buckets=3;
    auto selected=build_native_physical_query(query,tables,options);
    const p::TopNNode *local=nullptr,*global=nullptr;
    for(const auto &entry:selected.plan.plan().nodes())if(entry.second->kind()==p::PhysicalNodeKind::TopN) {
        const auto &node=dynamic_cast<const p::TopNNode &>(*entry.second);
        if(node.parameters().slice.role==p::SliceRole::LocalCandidate)local=&node;else global=&node;
    }
    check(local && global,"TopN did not select local and final computations");
    check(local->parameters().slice.offset==0 &&
        local->parameters().slice.limit==*global->parameters().slice.limit+global->parameters().slice.offset &&
        selected.plan.plan().node(global->inputs().front().producer.node).kind()==p::PhysicalNodeKind::Exchange,
        "TopN candidate bounds/domain differ from final selection");
    auto prepared=p::prepare_physical_plan(std::move(selected.plan));
    auto partitioned=p::lower_physical_partitions(prepared);
    for(const auto &entry:prepared.plan().nodes())if(entry.second->kind()==p::PhysicalNodeKind::TopN) {
        const auto &node=dynamic_cast<const p::TopNNode &>(*entry.second);
        if(node.parameters().slice.role!=p::SliceRole::GlobalFinal)continue;
        const auto &gather=prepared.plan().node(node.inputs().front().producer.node);
        check(gather.kind()==p::PhysicalNodeKind::Exchange &&
            dynamic_cast<const p::ExchangeNode &>(gather).parameters().mode==p::ExchangeMode::Gather &&
            prepared.plan().node(gather.inputs().front().producer.node).kind()==p::PhysicalNodeKind::TopN,
            "TopN gathers raw rows before selecting local candidates");
    }
    bool encoded=false;
    auto lowered=p::lower_physical_stages(prepared,partitioned,[&](const p::FragmentRequest &request) {
        if(request.kind==p::PhysicalNodeKind::TopN) {
            check(bool(request.topn),"TopN lost explicit native role");
            for(int change=0;change<4;++change) {
                auto forged=request;
                if(change==0)++forged.topn->limit;
                if(change==1)forged.topn->role=forged.topn->role==NativeTopNRole::Local?NativeTopNRole::Global:NativeTopNRole::Local;
                if(change==2)forged.topn->keys.front().nulls_first=!forged.topn->keys.front().nulls_first;
                if(change==3)forged.inputs.front().source_columns.front().comparison.decoded_type=duckdb::LogicalType::HUGEINT;
                bool rejected=false;try{(void)encode_native_region(*selected.session,forged);}catch(const p::InvalidPhysicalPlan &){rejected=true;}
                check(rejected,"TopN accepted changed selected bounds/order/role/type proof");
            }
            const auto &node=dynamic_cast<const p::TopNNode &>(*request.selected_node);
            auto spec=node.parameters();++*spec.slice.limit;
            auto forged=request;forged.selected_node=std::make_shared<p::TopNNode>(node.description(),spec);
            bool rejected=false;try{(void)encode_native_region(*selected.session,forged);}catch(const p::InvalidPhysicalPlan &){rejected=true;}
            check(rejected,"TopN accepted a changed frozen computation");
            encoded=true;
        }
        return encode_native_region(*selected.session,request);
    });
    check(encoded,"TopN native role proof was not exercised");
    bool paired=false;
    for(size_t i=0;i<lowered.execution.stages.size();++i) {
        const auto &fragment=lowered.execution.stages[i].native_fragment;
        if(!fragment)continue;
        auto forged=lowered.execution;
        if(is_native_region(*fragment)) {
            auto region=decode_native_region(*fragment);
            auto &root=region.nodes.back().fragment;
            if(!root.topn || root.topn->role!=NativeTopNRole::Local)continue;
            --root.topn->limit;
            forged.stages[i].native_fragment=make_native_region_base(std::move(region),fragment->sources)->fragment();
        } else {
            if(!fragment->topn || fragment->topn->role!=NativeTopNRole::Local)continue;
            --forged.stages[i].native_fragment->topn->limit;
        }
        bool rejected=false;try{validate_plan(forged);}catch(const std::exception &){rejected=true;}
        check(rejected,"execution graph accepted a smaller local candidate set");paired=true;
    }
    check(paired,"TopN Gather pair validation was not exercised");
    options.optimizer.rules[NativeOptimizerRule::DistributedTopN]=false;
    auto complete=build_native_physical_query(query,tables,options);
    for(const auto &entry:complete.plan.plan().nodes())if(entry.second->kind()==p::PhysicalNodeKind::TopN)
        check(dynamic_cast<const p::TopNNode &>(*entry.second).parameters().slice.role==p::SliceRole::GlobalFinal,
            "disabled distributed TopN still selected a local candidate");
}
enum class WindowFixture { Original, SingleSource, RejectThenSingleSource };

struct Scenario {
    std::string name;
    NativeQuery query;
    std::string expected;
    bool ordered = false;
    NativePlanningOptions options;
    std::string expected_error = {};
    WindowFixture window_fixture = WindowFixture::Original;
};
// Test Worker storage fault: remove only declared data blocks, never manifests.
// The production Worker, transport and native execution paths remain unchanged.
// Disk-deletion fault injection requires actual files, not managed buffers.
// Only Worker construction reads these options; restore the caller's settings
// before executing any queries.
struct FileBackedShuffleFixture {
    std::optional<std::string> memory, storage;
    bool active = false;
    explicit FileBackedShuffleFixture(bool enabled) {
        if (!enabled) return;
        if (const auto value = lemo::get_environment("LEMO_WORKER_SHUFFLE_OUTPUT_MEMORY_BYTES")) memory = value;
        if (const auto value = lemo::get_environment("LEMO_WORKER_SHUFFLE_STORAGE_MODE")) storage = value;
        active = true;
        if (::setenv("LEMO_WORKER_SHUFFLE_OUTPUT_MEMORY_BYTES", "0", 1) != 0 ||
            ::setenv("LEMO_WORKER_SHUFFLE_STORAGE_MODE", "direct", 1) != 0) {
            restore(); throw std::runtime_error("cannot configure file-backed Shuffle fault fixture");
        }
    }
    void restore() {
        if (!active) return;
        if (memory) ::setenv("LEMO_WORKER_SHUFFLE_OUTPUT_MEMORY_BYTES", memory->c_str(), 1);
        else ::unsetenv("LEMO_WORKER_SHUFFLE_OUTPUT_MEMORY_BYTES");
        if (storage) ::setenv("LEMO_WORKER_SHUFFLE_STORAGE_MODE", storage->c_str(), 1);
        else ::unsetenv("LEMO_WORKER_SHUFFLE_STORAGE_MODE");
        active = false;
    }
    ~FileBackedShuffleFixture() { restore(); }
};
struct FullJoinLossWorker {
    std::vector<std::pair<fs::path,std::string>> workers;
    bool removed=false;
    bool lose(const TaskIdentity &consumer,const PlanStage &producer) {
        const auto key=remote_task_key({consumer.query_id,producer.id,producer.tasks.front().id,0});
        for(const auto &worker:workers) {
            const auto output=worker.first/("session-"+worker.second)/"tasks"/key/"output";
            if(!fs::is_directory(output))continue;
            for(const auto &port:producer.tasks.front().output_ports) {
                const auto count=partitioned_output(port.layout)?port.buckets:1;
                for(uint32_t bucket=0;bucket<count;++bucket) {
                    const auto file=output/output_file_name(port.port,partitioned_output(port.layout)?bucket:port.partition);
                    if(fs::is_regular_file(file)){fs::remove(file);removed=true;}
                }
            }
            if(removed)break;
        }
        return removed;
    }
};
// One uncorrelated scalar filter under an ordinary grouping. The right input
// is selected by the fixture, never by SQL text/table-name recognition.
NativeQuery scalar_boundary_query(const TableCatalog &tables, const std::string &rhs, bool finite = false) {
    auto query = test::join_query_fixture(tables, "l", rhs);
    auto inner = query.native_blocks[0];
    inner.parent = 2;
    inner.inputs = {inner.inputs[1]};
    inner.joins = {{1,0,0,NativeJoinKind::Inner,{}}}; inner.join_root = 1;
    inner.filter = comparison_expression("=", bind_column(1,"r",inner.inputs[0].schema,"k"), integer_expression(1));
    inner.projections = {{"n",bind_column(1,"r",inner.inputs[0].schema,"v")}};
    inner.output_schema = {{1,"n",{TypeKind::BigInt},true}};
    auto outer = query.native_blocks[0];
    outer.inputs.resize(1); outer.joins = {{1,0,0,NativeJoinKind::Inner,{}}}; outer.join_root = 1;
    outer.subqueries = {{NativeQuerySubqueryKind::Scalar,1,{}}};
    BoundExpression reference{ExpressionKind::Scalar,{TypeKind::BigInt},true};
    reference.name = "__lemo_native_subquery"; reference.integer = 1;
    outer.filter = comparison_expression("=",test::query_column(query,1,"k"),std::make_shared<const BoundExpression>(reference));
    const auto key = test::query_column(query,1,"k");
    outer.aggregation = true; outer.groups = {key};
    outer.aggregates = {{"sum",{TypeKind::Double},{cast_expression(test::query_column(query,1,"v"),{TypeKind::Double})}}};
    outer.projections = {{"k",key},{"total",test::aggregate_reference({TypeKind::Double},1)}};
    outer.output_schema = {{1,"k",{TypeKind::BigInt},true},{2,"total",{TypeKind::Double},true}};
    if (finite) { inner.has_slice = true; inner.limit = 1; }
    query.native_blocks = {inner,outer}; query.native_root = 2;
    return query;
}
void verify_native_evaluation_dependencies(const TableCatalog &tables) {
    namespace p = lemo::physical;
    auto query = test::scan_query_fixture("l",tables.at("l"));
    test::query_outputs(query,{{"value",arithmetic_expression(ExpressionKind::Add,
        test::query_column(query,1,"v"),integer_expression(1))}});
    auto narrow = build_native_physical_query(query,tables);
    p::NodeId source;
    for (const auto &entry : narrow.plan.plan().nodes())
        if (entry.second->kind() == p::PhysicalNodeKind::Source) source = entry.first;
    const auto consumer = narrow.plan.plan().result().root.node;
    check(bool(source) && source != consumer,"evaluation dependency fixture lost its real unary computation");
    narrow.plan.set_native_evaluation_dependencies({{source,consumer}});
    auto copy = narrow.plan.clone();
    check(copy.plan().native_evaluation_dependencies().size() == 1,"clone dropped native evaluation dependency");
    auto prepared = p::prepare_physical_plan(std::move(copy));
    check(prepared.plan().native_evaluation_dependencies().size() == 1,"preparation dropped native evaluation dependency");
    auto partitions = p::lower_physical_partitions(prepared);
    const auto accepted = p::lower_physical_stages(prepared,partitions,[&](const p::FragmentRequest &request) {
        return encode_native_region(*narrow.session,request);
    });
    check(!accepted.execution.stages.empty(),"native-inline dependency rejected an ordinary narrow region");
    auto wide = build_native_physical_query(test::join_query_fixture(tables,"l","r"),tables);
    p::NodeId join, parent;
    for (const auto &entry : wide.plan.plan().nodes())
        if (entry.second->kind() == p::PhysicalNodeKind::HashPartitionedJoin) {
            join = entry.first; parent = entry.second->inputs().front().producer.node;
        }
    check(bool(join) && bool(parent),"wide evaluation dependency fixture lost its Join");
    wide.plan.set_native_evaluation_dependencies({{parent,join}});
    auto checked = p::prepare_physical_plan(std::move(wide.plan));
    auto shuffles = p::lower_physical_partitions(checked);
    bool rejected = false; size_t encoded = 0;
    try { (void)p::lower_physical_stages(checked,shuffles,[&](const p::FragmentRequest &request) {
        ++encoded; return encode_native_region(*wide.session,request);
    }); } catch (const p::EvaluationBoundaryUnavailable &) { rejected = true; }
    check(rejected && !encoded,"unsafe evaluation boundary was not refused before native encoding/dispatch");
}
void verify_fragment_local_ports(const TableCatalog &tables) {
    namespace p = lemo::physical;
    auto query = test::scan_query_fixture("l", tables.at("l"));
    query.native_blocks[0].order = {{test::query_column(query,1,"k"),false,false}};
    auto build = build_native_physical_query(query,tables);
    const auto prepared = p::prepare_physical_plan(std::move(build.plan));
    const auto partitions = p::lower_physical_partitions(prepared);
    bool repeated = false;
    p::lower_physical_stages(prepared,partitions,[&](const p::FragmentRequest &request) {
        auto encoded = encode_native_region(*build.session,request);
        if (!repeated && !request.inputs.empty()) {
            for (size_t iteration = 0; iteration < 140; ++iteration) {
                encoded = encode_native_region(*build.session,request);
                for (size_t side = 0; side < encoded.fragment.sources.size(); ++side)
                    check(encoded.fragment.sources[side].port == side + 1,
                        "session proxy identities leaked into fragment wire ports");
            }
            const auto reject_wire = [&](NativeTaskFragment invalid) {
                bool rejected = false;
                try { validate_native_task_fragment(invalid); }
                catch (const std::runtime_error &) { rejected = true; }
                check(rejected,"fragment wire input budget was widened");
            };
            auto invalid = encoded.fragment; invalid.sources.front().port = 129;
            reject_wire(std::move(invalid));
            invalid = encoded.fragment;
            const auto source = invalid.sources.front(); invalid.sources.clear();
            for (uint32_t port = 1; port <= 129; ++port) {
                auto extra = source; extra.port = port; invalid.sources.push_back(std::move(extra));
            }
            reject_wire(std::move(invalid));
            repeated = true;
        }
        return encoded;
    });
    check(repeated,"fragment port fixture did not encode a materialized input");
}

PhysicalBuildOptions join_selection_options(const physical::PhysicalOptimizerOptions &policy) {
    PhysicalBuildOptions options;
    options.equi_join_selector = [policy](const auto &node, const auto &join, const auto &inputs) {
        return physical::select_equi_join(node, join, inputs, policy);
    };
    options.non_equi_join_selector = [policy](const auto &node, auto type, const auto &inputs) {
        return physical::select_non_equi_join(node, type, inputs, policy);
    };
    return options;
}

void verify_native_join_policy_boundary(const TableCatalog &tables) {
    namespace p = physical;
    for (auto strategy : {JoinStrategy::Shuffle,JoinStrategy::Auto,JoinStrategy::BroadcastRight}) {
        for (bool equi : {true,false}) {
            auto query = test::join_query_fixture(tables,"l","r");
            if (!equi) query.native_blocks.front().joins.back().condition = comparison_expression("<>",
                test::query_column(query,1,"k"),test::query_column(query,2,"k"));
            PhysicalBuildOptions options; options.join_strategy = strategy;
            options.optimizer.rules[NativeOptimizerRule::JoinOrder] = false;
            options.optimizer.rules[NativeOptimizerRule::BuildSideProbeSide] = false;
            auto built = build_native_physical_query(query,tables,options);
            size_t joins = 0;
            for (const auto &entry : built.plan.plan().nodes()) {
                const auto &node = *entry.second;
                if (equi && node.kind() == p::PhysicalNodeKind::BroadcastJoin) {
                    ++joins;
                    const auto &spec = dynamic_cast<const p::BroadcastJoinNode &>(node).parameters();
                    check(strategy == JoinStrategy::BroadcastRight && spec.build_port == node.inputs()[1].port,
                        "default equi planning changed the explicit right build");
                } else if (equi && node.kind() == p::PhysicalNodeKind::HashPartitionedJoin) {
                    ++joins; check(strategy != JoinStrategy::BroadcastRight,"default equi planning lost explicit broadcast");
                } else if (!equi && node.kind() == p::PhysicalNodeKind::PartitionedNestedLoopJoin) {
                    ++joins;
                    const auto &spec = dynamic_cast<const p::PartitionedNestedLoopJoinNode &>(node).parameters();
                    check(!spec.cartesian && spec.replicated_port == node.inputs()[1].port,
                        "default non-equi planning changed the legacy complete right build");
                }
            }
            check(joins == 1 && built.plan.plan().broadcast_candidates().empty(),
                "default planning changed Join shape or introduced selection diagnostics");
            auto raw = bind_native_logical_query(query,tables,options,{});
            bool rejected = false;
            try { (void)build_native_physical_plan(std::move(raw)); }
            catch (const p::InvalidPhysicalPlan &) { rejected = true; }
            check(rejected,"native bridge silently selected a Join without planner choices");
        }
    }
    for (auto type : {NativeJoinKind::Left,NativeJoinKind::Right}) {
        auto query = test::join_query_fixture(tables,"l","r",type);
        query.native_blocks.front().joins.back().condition = comparison_expression("<>",
            test::query_column(query,1,"k"),test::query_column(query,2,"k"));
        PhysicalBuildOptions options;
        options.optimizer.rules[NativeOptimizerRule::JoinOrder] = false;
        options.optimizer.rules[NativeOptimizerRule::BuildSideProbeSide] = false;
        size_t selections = 0;
        options.non_equi_join_selector = [&](const auto &,auto,const auto &) -> p::BroadcastSelection {
            ++selections; throw std::runtime_error("outer Join reached optional Inner/Cross selector");
        };
        auto built = build_native_physical_query(query,tables,options);
        size_t joins = 0;
        for (const auto &entry : built.plan.plan().nodes()) {
            const auto &node = *entry.second;
            if (node.kind() != p::PhysicalNodeKind::PartitionedNestedLoopJoin) continue;
            ++joins;
            const auto &spec = dynamic_cast<const p::PartitionedNestedLoopJoinNode &>(node).parameters();
            check(!spec.cartesian && spec.replicated_port == node.inputs()[spec.type == p::JoinType::Right ? 0 : 1].port,
                "outer non-equi planning changed the preserved-side domain");
        }
        check(joins == 1 && selections == 0 && built.plan.plan().broadcast_candidates().empty(),
            "outer Join changed optional selector invocation or diagnostic behavior");
    }
    auto query = test::join_query_fixture(tables,"l","r");
    PhysicalBuildOptions options; options.join_strategy = JoinStrategy::BroadcastRight;
    options.optimizer.rules[NativeOptimizerRule::JoinOrder] = false;
    options.optimizer.rules[NativeOptimizerRule::BuildSideProbeSide] = false;
    size_t selections = 0;
    options.equi_join_selector = [&](const auto &,const auto &,const auto &) -> p::BroadcastSelection {
        ++selections; return {{},{},"fixture-selected-hash"};
    };
    auto built = build_native_physical_query(query,tables,options);
    check(selections == 1 && built.plan.plan().broadcast_candidates().size() == 1,
        "planner callback lost precedence or changed selection count");
    const auto id = built.plan.plan().broadcast_candidates().begin()->first;
    check(built.plan.plan().node(id).kind() == p::PhysicalNodeKind::HashPartitionedJoin,
        "native bridge overrode the planner-selected Hash Join");
}

void verify_logical_physical_handoff(const TableCatalog &tables) {
    verify_native_join_policy_boundary(tables);
    namespace p = physical;
    size_t selections = 0;
    auto options = join_selection_options({});
    options.runtime=NativePlanningRuntime::create_native_safe(options.optimizer);
    duckdb::Connection settings_connection(options.runtime->database());
    auto configured=settings_connection.Query("SET GLOBAL integer_division=true");
    check(configured && !configured->HasError(),"logical environment fixture setup failed");
    const auto fixed_environment=capture_native_binding_environment(settings_connection);
    options.buckets = 3;
    options.equi_join_selector = [&](const auto &node, const auto &join, const auto &inputs) {
        ++selections;
        return p::select_equi_join(node, join, inputs, {});
    };
    auto logical = [&] {
        auto query = test::join_query_fixture(tables, "l", "r");
        return build_native_logical_query(query, tables, options);
    }();
    configured=settings_connection.Query("SET GLOBAL integer_division=false");
    check(configured && !configured->HasError(),"logical environment fixture default change failed");
    check(selections == 0, "logical planning selected a distributed Join implementation");
    const auto identity = logical.identity();
    const auto session = logical.session_id();
    check(logical.options().buckets == 3, "logical handoff lost effective build options");
    check(logical.options().binding_environment==fixed_environment,
        "logical handoff lost the query environment required by replanning");
    {
        auto isolated_options=logical.options();
        isolated_options.runtime.reset();
        auto isolated=build_native_logical_query(test::join_query_fixture(tables,"l","r"),tables,isolated_options);
        check(isolated.copy_plan().binding_environment==fixed_environment,
            "isolated replanning Runtime replaced the original query environment");
    }
    {
        auto first = logical.copy_plan();
        auto second = logical.copy_plan();
        check(first.root && second.root && first.root.get() != second.root.get() &&
            first.types == second.types && first.names == second.names &&
            first.binding_environment==fixed_environment && first.binding_environment==second.binding_environment,
            "logical inspection shares mutable state or changes its result");
        first.root.reset();
        first.names.clear();
        auto third = logical.copy_plan();
        check(third.root && third.names == second.names, "logical inspection mutated the owned plan");
    }
    auto moved = build_native_logical_query(test::scan_query_fixture("l", tables.at("l")), tables);
    check(moved.session_id() != session, "independent logical builds share a session identity");
    moved = std::move(logical);
    bool consumed = false;
    try { (void)logical.copy_plan(); }
    catch (const p::InvalidPhysicalPlan &) { consumed = true; }
    check(consumed, "moved logical handle remained available");
    auto physical = build_native_physical_plan(std::move(moved));
    check(selections == 1 && physical.session->identity() == identity && physical.session->id() == session &&
        physical.plan.plan().identity() == identity && physical.plan.plan().session() == session,
        "physical construction lost the logical owner or reselected the Join");
    consumed = false;
    try { (void)build_native_physical_plan(std::move(moved)); }
    catch (const p::InvalidPhysicalPlan &) { consumed = true; }
    check(consumed, "logical handle was consumed twice");
    for (const auto &node : physical.plan.plan().nodes())
        check(node.second->kind() != p::PhysicalNodeKind::Exchange,
            "logical-to-physical construction performed mandatory preparation");
    auto prepared = p::prepare_physical_plan(std::move(physical.plan));
    auto partitioned = p::lower_physical_partitions(prepared);
    const auto lowered = p::lower_physical_stages(prepared, partitioned, [&](const auto &request) {
        auto encoded=encode_native_region(*physical.session, request);
        duckdb::Connection restored(options.runtime->database());
        (void)native_fragment_layout(restored,encoded.fragment.payload);
        check(capture_native_binding_environment(restored)==fixed_environment,
            "compatibility encoding adopted changed global defaults instead of the bound query environment");
        return encoded;
    });
    validate_plan(lowered.execution);
    check(selections == 1, "preparation or lowering reselected a Join");

    auto failing_options = options;
    failing_options.equi_join_selector = [](const auto &, const auto &, const auto &) -> p::BroadcastSelection {
        throw std::runtime_error("logical handoff fixture selection failure");
    };
    auto failing = build_native_logical_query(test::join_query_fixture(tables, "l", "r"), tables, failing_options);
    bool failed = false;
    try { (void)build_native_physical_plan(std::move(failing)); }
    catch (const std::runtime_error &error) {
        failed = std::string(error.what()) == "logical handoff fixture selection failure";
    }
    check(failed, "physical construction hid a selection failure");
    consumed = false;
    try { (void)failing.session_id(); }
    catch (const p::InvalidPhysicalPlan &) { consumed = true; }
    check(consumed, "failed physical construction retained a partially consumed logical handle");
    check(physical.session->copy_logical_plan().root != nullptr,
        "failed construction damaged another query's session");
}

void verify_join_order_statistics(const TableCatalog &tables) {
    namespace p = physical;
    auto query = test::join_query_fixture(tables, "l", "r");
    const auto keyed = build_native_physical_query(query, tables);
    const auto keyed_statistics = keyed.session->join_order_statistics();
    check(keyed_statistics && keyed_statistics->size() == 1 && keyed_statistics->front().keyed,
        "native Join-order evidence lost the admitted Hash key");
    query.native_blocks.front().joins.back().condition = comparison_expression("<",
        test::query_column(query,1,"k"), test::query_column(query,2,"k"));
    const auto unkeyed = build_native_physical_query(query, tables);
    const auto unkeyed_statistics = unkeyed.session->join_order_statistics();
    check(unkeyed_statistics && unkeyed_statistics->size() == 1 && !unkeyed_statistics->front().keyed,
        "native Join-order evidence granted an inequality a Hash key");
    query.native_blocks.front().joins.back().kind = NativeJoinKind::Left;
    const auto outer = build_native_physical_query(query, tables);
    check(!outer.session->join_order_statistics(), "native Join-order evidence admitted an outer Join");
    const auto scan = build_native_physical_query(test::scan_query_fixture("l", tables.at("l")), tables);
    const auto empty = scan.session->join_order_statistics();
    check(empty && empty->empty(), "Join-free native plan acquired a Join cost");
}

void verify_cartesian_partitions(const NativeQuery &query,const TableCatalog &tables) {
    namespace p=physical;
    PhysicalBuildOptions build_options;build_options.buckets=3;
    for(bool small:{false,true}) {
        build_options.non_equi_join_selector = [small](const auto &node, auto type, const auto &) {
            p::PhysicalEstimate right;
            right.rows = small ? 1 : 100000000;
            right.bytes = small ? 100000000 : 1;
            return p::select_non_equi_join(node, type, {{nullptr, &right}}, {});
        };
        auto candidate=build_native_physical_query(query,tables,build_options);
        for(const auto &entry:candidate.plan.plan().nodes()) if(entry.second->kind()==p::PhysicalNodeKind::PartitionedNestedLoopJoin)
            check(dynamic_cast<const p::PartitionedNestedLoopJoinNode &>(*entry.second).parameters().cartesian!=small,"non-equi size selection ignored threshold");
    }
    p::PhysicalOptimizerOptions options;options.auto_broadcast=false;
    build_options = join_selection_options(options);
    build_options.buckets = 3;
    auto build=build_native_physical_query(query,tables,build_options);
    p::NodeId join_id;
    for(const auto &entry:build.plan.plan().nodes()) if(entry.second->kind()==p::PhysicalNodeKind::PartitionedNestedLoopJoin) {
        check(dynamic_cast<const p::PartitionedNestedLoopJoinNode &>(*entry.second).parameters().cartesian,"Cartesian not selected");join_id=entry.first;
    }
    check(bool(join_id),"missing Cartesian Join");
    auto prepared=p::prepare_physical_plan(std::move(build.plan));
    const auto &join=prepared.plan().node(join_id);
    check(join.inputs()[0].domain==p::ConsumptionDomain::PerPartition && join.inputs()[1].domain==p::ConsumptionDomain::PerPartition,
        "Cartesian retained replicated input");
    check(prepared.properties().at({join_id,0}).partitioning.kind==p::PartitioningKind::Unknown,"Cartesian inherited streamed partitioner");
    const auto split=[](const p::FixedSource &source) {
        auto parts=p::fixed_source_partitions(source);
        for(size_t i=0;i<parts.size();++i)parts[i].id=static_cast<uint32_t>(7+i*11);
        return parts;
    };
    auto partitioned=p::lower_physical_partitions(prepared,split);
    const auto left=partitioned.output(join.inputs()[0].producer).partitions;
    const auto right=partitioned.output(join.inputs()[1].producer).partitions;
    const p::OutputRef output{join_id,0};
    check(partitioned.output(output).partitions.size()==left.size()*right.size(),"Cartesian lost partition pairs");
    for(uint32_t i=0;i<left.size()*right.size();++i) {
        check(partitioned.reads(output,join.inputs()[0].port,i).front().partition==left.at(i/right.size()),"Cartesian left mapping");
        check(partitioned.reads(output,join.inputs()[1].port,i).front().partition==right.at(i%right.size()),"Cartesian right mapping");
    }
    bool unknown_partition_rejected = false;
    try {
        (void)partitioned.reads(output, join.inputs()[0].port, static_cast<uint32_t>(left.size() * right.size()));
    } catch (const p::InvalidPhysicalPlan &error) {
        unknown_partition_rejected = std::string(error.what()).find("unknown child partition") != std::string::npos;
    }
    check(unknown_partition_rejected, "Cartesian read accepted a partition outside the selected domain");
    const auto lowered=p::lower_physical_stages(prepared,partitioned,[&](const p::FragmentRequest &request){return encode_native_region(*build.session,request);});
    validate_plan(lowered.execution);
    const auto plan=expand_native_execution_regions_for_validation(lowered.execution);
    const auto found=std::find_if(plan.stages.begin(),plan.stages.end(),[](const auto &stage){return stage.native_fragment->format_version==53;});
    check(found!=plan.stages.end() && found->tasks.size()==left.size()*right.size(),"Cartesian Task domain changed");
    check(native_task_protocol(*found->native_fragment)==64,"Cartesian Task capability missing");
    auto reject=[&](auto mutate,const char *message) {
        auto bad=plan;auto &stage=*std::find_if(bad.stages.begin(),bad.stages.end(),[&](const auto &s){return s.id==found->id;});
        mutate(stage);bool rejected=false;try{validate_plan(bad);}catch(const std::exception &){rejected=true;}check(rejected,message);
    };
    reject([](auto &stage){auto copy=stage.tasks.front();copy.id=9999;stage.tasks.push_back(copy);},"duplicate Cartesian pair accepted");
    if(found->tasks.size()>1)reject([](auto &stage){stage.tasks.pop_back();},"missing Cartesian pair accepted");
    reject([](auto &stage){stage.tasks.front().input_ports.front().kind=PartitionReadKind::Narrow;},"Cartesian accepted narrow read contract");
    auto invalid_graph=partitioned.graph();invalid_graph.rdds.at(invalid_graph.outputs.at(output)).cartesian_inputs=false;
    bool rejected=false;try{p::validate_physical_rdd_graph(prepared,invalid_graph);}catch(const std::exception &){rejected=true;}
    check(rejected,"Cartesian accepted missing RDD marker");

}

void verify_partitioned_non_equi(const NativeQuery &query, const TableCatalog &tables) {
    namespace p=physical;
    PhysicalBuildOptions options;options.buckets=3;
    auto build=build_native_physical_query(query,tables,options);
    const p::PartitionedNestedLoopJoinNode *selected=nullptr;
    for(const auto &entry:build.plan.plan().nodes())
        if(entry.second->kind()==p::PhysicalNodeKind::PartitionedNestedLoopJoin)
            selected=&dynamic_cast<const p::PartitionedNestedLoopJoinNode &>(*entry.second);
    check(selected!=nullptr,"non-equi Join was not selected");
    const auto id=selected->id();
    const auto stream = selected->inputs()[0].producer;
    auto prepared=p::prepare_physical_plan(std::move(build.plan));
    auto partitioned=p::lower_physical_partitions(prepared);
    // Preparation must not insert a routing Exchange on the streamed side.
    const auto &prepared_join = prepared.plan().node(id);
    check(prepared_join.inputs()[0].producer == stream, "non-equi Join inserted a streamed Exchange");
    const auto stream_domain = partitioned.output(stream).partitions;
    check(partitioned.output({id,0}).partitions == stream_domain, "non-equi Join lost stream partitions");
    const auto lowered=p::lower_physical_stages(prepared,partitioned,[&](const p::FragmentRequest &request){
        if(request.kind==p::PhysicalNodeKind::PartitionedNestedLoopJoin) {
            const auto &node=dynamic_cast<const p::PartitionedNestedLoopJoinNode &>(*request.selected_node);
            bool rejected=false;
            try {
                auto spec=node.parameters();spec.type=p::JoinType::Left;
                auto forged=request;forged.selected_node=std::make_shared<p::PartitionedNestedLoopJoinNode>(node.description(),spec);
                (void)encode_native_region(*build.session,forged);
            } catch(const p::InvalidPhysicalPlan &) { rejected=true; }
            check(rejected,"non-equi Join accepted changed Join semantics");
        }
        return encode_native_region(*build.session,request);
    });
    validate_plan(lowered.execution);
    const auto proof = expand_native_execution_regions_for_validation(lowered.execution);
    const auto found=std::find_if(proof.stages.begin(),proof.stages.end(),[](const PlanStage &stage){
        return stage.native_fragment->partitioning.scope==NativePartitionScope::PartitionedNestedLoopJoin;
    });
    check(found!=proof.stages.end() && found->tasks.size()==stream_domain.size(),"non-equi Join did not inherit streamed Tasks");
    const auto fragment=*found->native_fragment;
    check(fragment.format_version==20 && native_task_protocol(fragment)==29 && fragment.partitioning.keys.empty(),
        "non-equi Join masqueraded as equality hash keys");
    check(decode_native_task_fragment(encode_native_task_fragment(fragment)).partitioning==fragment.partitioning,
        "non-equi fragment wire roundtrip changed roles");
    {
        auto forged=fragment;std::swap(forged.partitioning.broadcast->build_port,forged.partitioning.broadcast->probe_port);
        duckdb::DuckDB db(nullptr);duckdb::Connection connection(db);
        bool rejected=false;try{(void)restore_native_task_plan(connection,forged);}catch(const std::exception &){rejected=true;}
        check(rejected,"native decoder accepted swapped non-equi source roles");
    }
    auto reject=[&](auto mutate,const char *message){
        auto plan=proof;
        auto &stage=*std::find_if(plan.stages.begin(),plan.stages.end(),[&](const PlanStage &value){return value.id==found->id;});
        mutate(stage);bool rejected=false;try{validate_plan(plan);}catch(const std::exception &){rejected=true;}
        check(rejected,message);
    };
    reject([](auto &stage){auto repeated=stage.tasks.front();repeated.id=1000;stage.tasks.push_back(repeated);},
        "non-equi stream partition was consumed twice");
    reject([](auto &stage){
        const auto port=stage.native_fragment->partitioning.broadcast->build_port;
        for(auto &read:stage.tasks.front().input_ports)if(read.port==port)read.inputs.clear();
    },"non-equi Join accepted an incomplete replicated input");
    const auto build_port=fragment.partitioning.broadcast->build_port;
    const auto &build_read=*std::find_if(found->tasks.front().input_ports.begin(),found->tasks.front().input_ports.end(),
        [&](const PlanInputPort &read){return read.port==build_port;});
    if(build_read.inputs.size()>1)reject([&](auto &stage){
        auto &task=stage.tasks.front();
        auto &read=*std::find_if(task.input_ports.begin(),task.input_ports.end(),
            [&](const PlanInputPort &value){return value.port==build_port;});
        const auto removed=read.inputs.back();
        task.inputs.erase(task.inputs.begin()+removed);
        for(auto &port:task.input_ports) {
            port.inputs.erase(std::remove(port.inputs.begin(),port.inputs.end(),removed),port.inputs.end());
            for(auto &index:port.inputs)if(index>removed)--index;
        }
    },"non-equi Join accepted a nonempty subset of its replica");

}

NativeQuery global_finalize_query(const TableCatalog &tables, const std::string &source) {
    auto query=test::scan_query_fixture(source,tables.at(source));
    auto &block=query.native_blocks[0]; block.aggregation=true;
    const auto value=test::query_column(query,1,"v");
    const DataType decimal{TypeKind::Decimal,38,0};
    block.aggregates={{"avg",{TypeKind::Double},{value}}, {"sum",decimal,{value}},
        {"count",{TypeKind::BigInt},{value}}};
    // An explicit declared boundary must remain a Cast node even when the
    // owned reference has the same nominal type; Binder still returns HUGEINT.
    BoundExpression checked{ExpressionKind::Cast,decimal,true};
    checked.children={test::aggregate_reference(decimal,2)};
    test::query_outputs(query,{{"mean",test::aggregate_reference({TypeKind::Double},1)},
        {"total",std::make_shared<const BoundExpression>(checked)},
        {"n",test::aggregate_reference({TypeKind::BigInt},3)}});
    return query;
}
NativeQuery mixed_global_finalize_query(const TableCatalog &tables, const std::string &source) {
    auto query=global_finalize_query(tables,source);
    query.native_blocks.front().aggregates.back().distinct=true;
    return query;
}
NativeQuery nonnull_count_finalize_query(const TableCatalog &tables, const std::string &source, bool grouped) {
    auto query=global_finalize_query(tables,source);
    auto &block=query.native_blocks.front();
    auto count=*block.projections.back().expression;count.nullable=false;
    block.projections.back().expression=std::make_shared<const BoundExpression>(count);
    block.output_schema.back().nullable=false;
    block.aggregates.push_back({"count_star",{TypeKind::BigInt},{}});
    count.integer=block.aggregates.size();
    block.projections.push_back({"nstar",std::make_shared<const BoundExpression>(count)});
    if(grouped) {
        const auto key=test::query_column(query,1,"k");block.groups={key};
        block.projections.insert(block.projections.begin(),{"k",key});
    }
    test::query_outputs(query,block.projections);
    auto build=build_native_physical_query(query,tables);
    const auto &columns=build.plan.plan().result().columns;
    check(!columns[columns.size()-1].nullable && !columns[columns.size()-2].nullable,
        "closed COUNT outputs lost their native non-NULL proof");
    auto invalid=query;
    const auto total=grouped?2:1;
    invalid.native_blocks.front().output_schema[total].nullable=false;
    bool rejected=false;
    try { (void)build_native_physical_query(invalid,tables); }
    catch(const physical::PhysicalCapabilityUnavailable &error) {
        rejected=std::string(error.what()).find("public NOT NULL output")!=std::string::npos;
    }
    check(rejected,"closed SUM accepted an unproven public NOT NULL declaration");
    return query;
}
NativeQuery limited_global_finalize_query(const TableCatalog &tables, const std::string &source,
                                        uint64_t limit=100, uint64_t offset=0, uint32_t precision=38) {
    auto query=test::scan_query_fixture(source,tables.at(source));
    auto &producer=query.native_blocks.front();producer.aggregation=true;
    const DataType decimal{TypeKind::Decimal,38,0},output{TypeKind::Decimal,precision,0};
    producer.aggregates={{"sum",decimal,{test::query_column(query,1,"v")}}};
    test::query_outputs(query,{{"total",test::aggregate_reference(decimal,1)}});
    producer.has_slice=true;producer.limit=limit;producer.offset=offset;
    NativeQueryBlock consumer;consumer.inputs={{0,1,"a",producer.output_schema}};
    consumer.joins={{1,0,0,NativeJoinKind::Inner,{}}};consumer.join_root=1;
    BoundExpression cast{ExpressionKind::Cast,output,true};
    cast.children={bind_column(1,"a",producer.output_schema,"total")};
    consumer.projections={{"total",std::make_shared<const BoundExpression>(cast)}};
    consumer.output_schema={{1,"total",output,true}};
    query.native_blocks.push_back(consumer);query.native_root=2;return query;
}
void verify_global_aggregate_finalize(const NativeQuery &query, const TableCatalog &tables, bool require_limit=false) {
    namespace p=physical;
    PhysicalBuildOptions complete; complete.state_aggregates=false;
    auto build=build_native_physical_query(query,tables,complete);
    size_t closures=0;
    for (const auto &entry:build.plan.plan().nodes()) {
        if (entry.second->kind()!=p::PhysicalNodeKind::SingleRegion) continue;
        const auto &node=dynamic_cast<const p::SingleRegionNode &>(*entry.second);
        if (node.parameters().semantic_families!=std::vector<std::string>{"global_aggregate_finalize"}) continue;
        ++closures;
        check(node.inputs().size()==1,"global finalization did not retain one complete input");
        auto logical=build.session->copy_region(node.parameters().computation);
        auto *aggregate=logical.root.get();
        bool retained_limit=false;
        while (aggregate->type==duckdb::LogicalOperatorType::LOGICAL_PROJECTION ||
            aggregate->type==duckdb::LogicalOperatorType::LOGICAL_LIMIT) {
            retained_limit|=aggregate->type==duckdb::LogicalOperatorType::LOGICAL_LIMIT;
            aggregate=aggregate->children[0].get();
        }
        check(!require_limit || retained_limit,"global finalization did not retain its intervening Limit");
        std::function<bool(const duckdb::LogicalOperator &)> has_wide = [&](const auto &op) {
            if (std::find(op.types.begin(),op.types.end(),duckdb::LogicalType::HUGEINT)!=op.types.end()) return true;
            for (const auto &child:op.children) if (has_wide(*child)) return true;
            return false;
        };
        check(has_wide(*aggregate),"global AVG/SUM no longer exercises a native wide intermediate");
    }
    check(closures==1,"global wide aggregate was not closed with its final projection");
    auto prepared=p::prepare_physical_plan(std::move(build.plan));
    auto partitions=p::lower_physical_partitions(prepared);
    p::lower_physical_stages(prepared,partitions,[&](const p::FragmentRequest &request) {
        if (request.kind==p::PhysicalNodeKind::SingleRegion && request.selected_node) {
            const auto &node=dynamic_cast<const p::SingleRegionNode &>(*request.selected_node);
            if (node.parameters().semantic_families==std::vector<std::string>{"global_aggregate_finalize"}) {
                check(partitions.output({node.id(),0}).partitions==std::vector<uint32_t>{0},
                    "global aggregate result is not Single");
                auto spec=node.parameters(); spec.closure_reason+=" forged";
                auto forged=request; forged.selected_node=std::make_shared<p::SingleRegionNode>(node.description(),spec);
                bool rejected=false;
                try { (void)encode_native_region(*build.session,forged); }
                catch (const p::InvalidPhysicalPlan &) { rejected=true; }
                check(rejected,"global aggregate accepted a changed finalization proof");
            }
        }
        return encode_native_region(*build.session,request);
    });
}

NativeQuery grouped_finalize_query(const TableCatalog &tables, const std::string &source, bool composite=false) {
    auto query=test::scan_query_fixture(source,tables.at(source));
    auto &block=query.native_blocks[0]; block.aggregation=true;
    const auto key=test::query_column(query,1,"k"),value=test::query_column(query,1,"v");
    block.groups={key};
    block.aggregates={{"avg",{TypeKind::Double},{value}}, {"count",{TypeKind::BigInt},{value}},
        {"stddev_samp",{TypeKind::Double},{cast_expression(value,{TypeKind::Double})}}};
    const auto mean=test::aggregate_reference({TypeKind::Double},1),
        count=test::aggregate_reference({TypeKind::BigInt},2), deviation=test::aggregate_reference({TypeKind::Double},3);
    std::vector<BoundProjection> outputs{{"k",key}};
    if (composite) {
        const auto extra=arithmetic_expression(ExpressionKind::Add,value,integer_expression(1));
        block.groups.push_back(extra); outputs.push_back({"next_value",extra});
    }
    outputs.insert(outputs.end(),{{"mean",mean},{"n",count},{"deviation",deviation},
        {"ratio",arithmetic_expression(ExpressionKind::Divide,deviation,mean)}});
    test::query_outputs(query,outputs); return query;
}
void verify_grouped_aggregate_finalize(const NativeQuery &query, const TableCatalog &tables) {
    namespace p=physical;
    PhysicalBuildOptions options; options.buckets=3; options.state_aggregates=false;
    auto build=build_native_physical_query(query,tables,options);
    size_t fused=0;
    for (const auto &entry:build.plan.plan().nodes()) {
        if (entry.second->kind()!=p::PhysicalNodeKind::CompleteAggregate) continue;
        const auto &node=dynamic_cast<const p::CompleteAggregateNode &>(*entry.second);
        auto logical=build.session->copy_region(node.parameters().computation);
        if (logical.root->type!=duckdb::LogicalOperatorType::LOGICAL_PROJECTION) continue;
        ++fused;
        check(node.parameters().groups.size()==query.native_blocks[0].groups.size() && node.parameters().hash &&
            node.inputs().size()==1 && node.inputs()[0].domain==p::ConsumptionDomain::CoPartitioned,
            "grouped finalization lost its complete group/hash contract");
    }
    check(fused==1,"grouped finalization did not retain a CompleteAggregate computation");
    auto prepared=p::prepare_physical_plan(std::move(build.plan));
    auto partitions=p::lower_physical_partitions(prepared);
    bool encoded=false;
    auto lowered = p::lower_physical_stages(prepared,partitions,[&](const p::FragmentRequest &request) {
        if (request.kind==p::PhysicalNodeKind::CompleteAggregate) {
            const auto &node=dynamic_cast<const p::CompleteAggregateNode &>(*request.selected_node);
            check(partitions.output({node.id(),0}).partitions==std::vector<uint32_t>({0,1,2}),
                "grouped finalization was collapsed to one task");
            auto spec=node.parameters(); const auto &input=node.inputs()[0];
            const auto original=std::find_if(input.columns.begin(),input.columns.end(),
                [&](const p::PhysicalColumn &column){return column.value==spec.groups[0].value;});
            check(original!=input.columns.end(),"grouped fixture lost its key input");
            const auto alternative=std::find_if(input.columns.begin(),input.columns.end(),
                [&](const p::PhysicalColumn &column){return column.value!=original->value && column.type==original->type;});
            check(alternative!=input.columns.end(),"grouped fixture has no alternate key of the same type");
            const auto slot=std::find_if(input.bindings.begin(),input.bindings.end(),
                [&](const p::SlotBinding &binding){return binding.target_ordinal==uint32_t(alternative-input.columns.begin());});
            check(slot!=input.bindings.end(),"alternate grouped key has no input slot");
            spec.groups[0]={input.producer,slot->source_ordinal,alternative->value};
            auto forged=request; forged.selected_node=std::make_shared<p::CompleteAggregateNode>(node.description(),spec);
            bool rejected=false;
            try { (void)encode_native_region(*build.session,forged); }
            catch (const p::InvalidPhysicalPlan &) { rejected=true; }
            check(rejected,"grouped finalization accepted a changed grouping contract");
            auto actual=encode_native_region(*build.session,request);
            check(actual.fragment.partitioning.keys.size()==node.parameters().groups.size(),
                "complete aggregate discarded composite input keys");
            check(actual.fragment.partitioning.scope==NativePartitionScope::HashAggregate,
                "grouped finalization codec lost its native hash proof");
            encoded=true; return actual;
        }
        return encode_native_region(*build.session,request);
    });
    check(encoded,"grouped finalization was not encoded");
    if (query.native_blocks[0].groups.size() > 1) {
        bool tuple=false;
        for (const auto &stage : lowered.execution.stages) for (const auto &exchange : stage.exchanges)
            tuple=tuple || exchange.key_fields.size()==query.native_blocks[0].groups.size();
        check(tuple,"composite grouping was lowered to a scalar Shuffle");
        const auto wire=encode_plan(lowered.execution,"composite-grouping");
        const auto decoded=decode_plan(wire,"composite-grouping");
        const auto composite_keys=[](const ExecutionPlan &plan) {
            std::vector<std::vector<uint32_t>> keys;
            for (const auto &stage : plan.stages) for (const auto &exchange : stage.exchanges)
                if (exchange.key_fields.size()>1) keys.push_back(exchange.key_fields);
            return keys;
        };
        check(composite_keys(decoded)==composite_keys(lowered.execution),
            "execution plan lost ordered composite Shuffle fields");
        check(encode_plan(decoded,"composite-grouping")==wire,
            "composite grouping execution plan did not round trip");
        auto forged=lowered.execution;
        for (auto &stage : forged.stages) for (auto &exchange : stage.exchanges) if (exchange.key_fields.size()>1) {
            std::reverse(exchange.key_fields.begin(),exchange.key_fields.end());
            for (auto &task : stage.tasks) for (auto &output : task.output_ports)
                if (output.port==exchange.port) std::reverse(output.key_fields.begin(),output.key_fields.end());
        }
        bool rejected=false;
        try { validate_plan(forged); } catch (const std::exception &) { rejected=true; }
        check(rejected,"changed composite key order retained a false input distribution proof");
    }
    bool layout_rejected=false;
    try {
        (void)p::lower_physical_stages(prepared,partitions,[&](const p::FragmentRequest &request) {
            auto result=encode_native_region(*build.session,request);
            if (request.kind==p::PhysicalNodeKind::CompleteAggregate) ++result.fragment.partitioning.keys[0].field;
            return result;
        });
    } catch (const p::InvalidPhysicalPlan &error) {
        layout_rejected=std::string(error.what()).find("native codec qualification differs")!=std::string::npos;
    }
    check(layout_rejected,"Stage lowering accepted a changed encoded grouping key");
    auto finite=query; finite.native_blocks[0].has_slice=true; finite.native_blocks[0].limit=1;
    bool rejected=false;
    try { (void)compile_native_query(finite,tables,3); }
    catch (const p::PhysicalCapabilityUnavailable &error) {
        rejected=std::string(error.what()).find("evaluation demand")!=std::string::npos ||
            std::string(error.what()).find("complete output demand")!=std::string::npos;
    } catch (const std::invalid_argument &error) {
        // DuckDB may put the final projection above Limit. The wide value
        // would then cross that control edge, which remains unsupported.
        rejected=std::string(error.what()).find("unsupported encoded DuckDB type: HUGEINT")==0;
    }
    if(!rejected) {
        auto finite_build=build_native_physical_query(finite,tables,options);
        bool typed_control=false;
        for(const auto &entry:finite_build.plan.plan().nodes())if(entry.second->kind()==p::PhysicalNodeKind::Limit)
            for(const auto &column:entry.second->inputs().front().columns)
                typed_control |= column.role==p::ValueRole::NativeValue;
        check(typed_control,"finite grouped finalization has neither a demand guard nor an exact wide-value control edge");
    }

}

NativeQuery aggregate_demand_query(const TableCatalog &tables, bool shared, const std::string &right="r",
                                 uint32_t precision=38, bool sorted=false, const std::string &source="l") {
    auto query=test::scan_query_fixture(source,tables.at(source));
    auto &producer=query.native_blocks[0]; producer.aggregation=true; producer.materialized=shared;
    const auto key=test::query_column(query,1,"k"),value=test::query_column(query,1,"v");
    const DataType decimal{TypeKind::Decimal,precision,0};
    producer.groups={key}; producer.aggregates={{"sum",decimal,{value}}};
    BoundExpression checked{ExpressionKind::Cast,decimal,true};
    checked.children={test::aggregate_reference(decimal,1)};
    test::query_outputs(query,{{"k",key},{"total",std::make_shared<const BoundExpression>(checked)}});
    const auto schema=producer.output_schema;
    NativeQueryBlock consumer; consumer.inputs={{0,1,"a",schema}};
    if (shared) consumer.inputs.push_back({0,1,"b",schema});
    else {
        auto fixed=TableDefinition({},tables.at(right).schema); fixed.snapshot=tables.at(right).snapshot;
        query.relational->relations.push_back({2,right,"r",fixed});
        consumer.inputs.push_back({2,0,"b",fixed.schema});
    }
    const auto akey=bind_column(1,"a",schema,"k"), atotal=bind_column(1,"a",schema,"total");
    const auto &other=consumer.inputs[1].schema;
    const auto bkey=bind_column(2,"b",other,"k"), bvalue=bind_column(2,"b",other,shared?"total":"v");
    consumer.joins={{1,0,0,NativeJoinKind::Inner,{}},{2,0,0,NativeJoinKind::Inner,{}},
        {0,1,2,NativeJoinKind::Inner,comparison_expression(shared?"<":"=",akey,bkey)}};
    consumer.join_root=3; consumer.projections={{"k",akey},{"total",atotal},{"other",bvalue}};
    for (const auto &projection:consumer.projections)
        consumer.output_schema.push_back({static_cast<uint32_t>(consumer.output_schema.size()+1),
            projection.name,projection.expression->type,true});
    if(sorted) {consumer.order={{akey,false,false},{bkey,false,false}};consumer.has_slice=true;consumer.limit=3;}
    query.native_blocks.push_back(consumer);query.native_root=2;return query;
}
void verify_aggregate_demand_contracts(const NativeQuery &query,const TableCatalog &tables,bool ordered) {
    namespace p=physical;
    auto build=build_native_physical_query(query,tables);
    size_t domains=0;bool topn=false;
    for(const auto &entry:build.plan.plan().nodes()) {
        topn|=entry.second->kind()==p::PhysicalNodeKind::TopN;
        std::optional<p::RegionRef> computation;
        if(entry.second->kind()==p::PhysicalNodeKind::SingleRegion) {
            const auto &node=dynamic_cast<const p::SingleRegionNode &>(*entry.second);
            if(node.parameters().semantic_families==std::vector<std::string>{"aggregate_demand"})computation=node.parameters().computation;
        }else if(entry.second->kind()==p::PhysicalNodeKind::ClosedSubquery) {
            const auto &node=dynamic_cast<const p::ClosedSubqueryNode &>(*entry.second);
            if(node.parameters().stream_port)computation=node.parameters().computation;
        }
        if(!computation)continue;
        ++domains;check(!entry.second->inputs().empty(),"aggregate demand lost its finite business inputs");
        auto logical=build.session->copy_region(*computation);
        size_t owners=0,reads=0;
        std::function<void(duckdb::LogicalOperator &)> inspect=[&](duckdb::LogicalOperator &op){
            owners+=op.type==duckdb::LogicalOperatorType::LOGICAL_MATERIALIZED_CTE;
            reads+=op.type==duckdb::LogicalOperatorType::LOGICAL_CTE_REF;
            check(op.type!=duckdb::LogicalOperatorType::LOGICAL_TOP_N,"sorting was absorbed by a demand owner");
            for(auto &child:op.children)inspect(*child);
        };
        inspect(*logical.root);
        if(query.native_blocks[0].materialized)check(owners==1 && reads==2,"shared aggregate producer/read occurrences changed");
    }
    check(domains==1 && (!ordered || topn),"aggregate demand did not select one owner below its order shell");
    auto prepared=p::prepare_physical_plan(std::move(build.plan));auto partitioned=p::lower_physical_partitions(prepared);
    p::lower_physical_stages(prepared,partitioned,[&](const p::FragmentRequest &request){
        if(request.kind==p::PhysicalNodeKind::SingleRegion && request.selected_node) {
            const auto &node=dynamic_cast<const p::SingleRegionNode &>(*request.selected_node);
            if(node.parameters().semantic_families==std::vector<std::string>{"aggregate_demand"}) {
                check(partitioned.output({node.id(),0}).partitions==std::vector<uint32_t>{0},"aggregate demand is not one controlled domain");
                auto spec=node.parameters();spec.closure_reason+=" forged";
                auto changed=request;changed.selected_node=std::make_shared<p::SingleRegionNode>(node.description(),spec);
                bool rejected=false;try{(void)encode_native_region(*build.session,changed);}catch(const p::InvalidPhysicalPlan &){rejected=true;}
                check(rejected,"aggregate demand accepted a changed owner proof");
            }
        }
        if(request.kind==p::PhysicalNodeKind::ClosedSubquery && request.selected_node) {
            const auto &node=dynamic_cast<const p::ClosedSubqueryNode &>(*request.selected_node);
            if(node.parameters().stream_port) {
                const auto outer=std::find_if(node.inputs().begin(),node.inputs().end(),[&](const auto &input){return input.port==*node.parameters().stream_port;});
                check(partitioned.output({node.id(),0}).partitions==partitioned.output(outer->producer).partitions,
                    "partitioned aggregate demand lost its exact outer domain");
                auto spec=node.parameters();spec.null_aware=!spec.null_aware;
                auto changed=request;changed.selected_node=std::make_shared<p::ClosedSubqueryNode>(node.description(),spec);
                bool rejected=false;try{(void)encode_native_region(*build.session,changed);}catch(const p::InvalidPhysicalPlan &){rejected=true;}
                check(rejected,"partitioned aggregate demand accepted changed frozen semantics");
            }
        }
        return encode_native_region(*build.session,request);
    });
}

NativeQuery compressed_aggregate_query(const TableCatalog &tables, const std::string &source) {
    auto query = test::scan_query_fixture(source,tables.at(source));
    const auto scan = query.native_blocks.front();
    query.native_blocks.clear();
    for (const auto &label : {"store_chan01", "catalog_ch02"}) {
        query.native_blocks.push_back(scan);
        BoundExpression text{ExpressionKind::TextLiteral,{TypeKind::Varchar},false}; text.name=label;
        BoundExpression selected{ExpressionKind::Case,{TypeKind::Varchar},true};
        selected.children={comparison_expression(">",bind_column(1,"s",tables.at(source).schema,"k"),integer_expression(1)),
            std::make_shared<const BoundExpression>(text),null_expression({TypeKind::Varchar})};
        auto &branch=query.native_blocks.back();
        branch.projections={{"channel",std::make_shared<const BoundExpression>(selected)},
            {"amount",cast_expression(bind_column(1,"s",tables.at(source).schema,"v"),{TypeKind::Double})}};
        branch.output_schema={{1,"channel",{TypeKind::Varchar},true},{2,"amount",{TypeKind::Double},true}};
    }
    const auto schema=query.native_blocks.front().output_schema;
    NativeQueryBlock combined; combined.kind=NativeQueryKind::UnionAll;
    combined.left=1; combined.right=2; combined.output_schema=schema; query.native_blocks.push_back(combined);
    NativeQueryBlock outer; outer.inputs={{0,3,"u",schema}};
    outer.joins={{1,0,0,NativeJoinKind::Inner,{}}}; outer.join_root=1; outer.aggregation=true;
    const auto channel=bind_column(1,"u",schema,"channel"); outer.groups={channel};
    outer.aggregates={{"sum",{TypeKind::Double},{bind_column(1,"u",schema,"amount")}}};
    outer.projections={{"channel",channel},{"total",test::aggregate_reference({TypeKind::Double},1)}};
    outer.output_schema={{1,"channel",{TypeKind::Varchar},true},{2,"total",{TypeKind::Double},true}};
    query.native_blocks.push_back(outer); query.native_root=4;
    return query;
}
void verify_compressed_aggregate(const NativeQuery &query, const TableCatalog &tables) {
    namespace p=physical;
    // Keep the Complete codec guard covered independently of automatic phases.
    PhysicalBuildOptions complete; complete.state_aggregates=false;
    auto build=build_native_physical_query(query,tables,complete);
    bool typed=false;
    for(const auto &entry:build.plan.plan().nodes()) {
        if(entry.second->kind()==p::PhysicalNodeKind::SingleRegion)
            check(dynamic_cast<const p::SingleRegionNode &>(*entry.second).parameters().semantic_families!=
                std::vector<std::string>{"compressed_aggregate"},"compressed aggregate forced Single");
        for(const auto &output:entry.second->outputs())for(const auto &column:output.columns)
            typed |= column.role==p::ValueRole::NativeValue;
    }
    check(typed,"compressed keys did not exercise native value transport");
    auto prepared=p::prepare_physical_plan(std::move(build.plan));
    auto partitions=p::lower_physical_partitions(prepared);
    bool checked=false;
    p::lower_physical_stages(prepared,partitions,[&](const p::FragmentRequest &request) {
        if(request.kind==p::PhysicalNodeKind::CompleteAggregate || request.kind==p::PhysicalNodeKind::FinalAggregate) {
            if(request.kind==p::PhysicalNodeKind::CompleteAggregate)
                check(request.partition_keys.size()==1,"wide grouping key lost its Hash requirement");
            else {
                const auto &merge=dynamic_cast<const p::FinalAggregateNode &>(*request.selected_node);
                check(merge.parameters().groups.size()==1 && merge.parameters().hash &&
                    merge.parameters().hash->key_types.size()==1,
                    "wide grouping Final lost its complete Hash group contract");
            }
            auto forged=request;forged.selected_node.reset();bool rejected=false;
            try{(void)encode_native_region(*build.session,forged);}catch(const p::InvalidPhysicalPlan &){rejected=true;}
            check(rejected,"compressed aggregate accepted a missing computation snapshot");checked=true;
        }
        return encode_native_region(*build.session,request);
    });
    check(checked,"compressed aggregate did not retain its normal aggregation contract");
}

void verify_nested_grouping_states(const TableCatalog &tables) {
    auto query = aggregate_query(tables.at("l"),true);
    auto &inner = query.native_blocks[0]; inner.parent = 2;
    inner.grouping_sets = {{0},{}};
    NativeQueryBlock outer;
    outer.inputs = {{0,1,"g",inner.output_schema}};
    outer.joins = {{1,0,0,NativeJoinKind::Inner,{}}}; outer.join_root = 1;
    outer.projections = {{"k",bind_column(1,"g",inner.output_schema,"k")},
        {"total",bind_column(1,"g",inner.output_schema,"total")}};
    outer.output_schema = inner.output_schema;
    query.native_blocks.push_back(std::move(outer)); query.native_root = 2;
    test::verify_private_state_contracts(query,tables);
    for (bool enabled : {false, true}) {
        NativePlanningOptions options;
        verify_task_boundary_codecs(compile_native_query(query, tables, 3, options));
    }
    auto &windowed = query.native_blocks.back();
    NativeQueryWindow rank; rank.function = "rank"; rank.type = {TypeKind::BigInt};
    rank.partitions = {windowed.projections[0].expression};
    rank.order = {{windowed.projections[1].expression,true,false}};
    windowed.windows = {rank};
    BoundExpression reference{ExpressionKind::Scalar,rank.type,true};
    reference.name = "__lemo_native_window"; reference.integer = 1;
    windowed.projections.push_back({"rk",std::make_shared<const BoundExpression>(reference)});
    windowed.output_schema.push_back({3,"rk",rank.type,true});
    test::verify_private_state_contracts(query,tables);
}

void reject_public_result_tampering(const TableCatalog &tables) {
    namespace p = lemo::physical;
    auto query = test::scan_query_fixture("l",tables.at("l"));
    query.native_blocks.front().aggregation = true;
    query.native_blocks.front().aggregates = {{"count_star",{TypeKind::BigInt},{}}};
    test::query_outputs(query,{{"n",test::aggregate_reference({TypeKind::BigInt},1)}});
    auto build = build_native_physical_query(query,tables,{});
    auto prepared = p::prepare_physical_plan(std::move(build.plan));
    auto partitioned = p::lower_physical_partitions(prepared);
    bool checked_public = false, checked_narrowing = false;
    const auto reject = [&](const p::FragmentRequest &request) {
        try { encode_native_region(*build.session,request); }
        catch (const p::InvalidPhysicalPlan &error) {
            if (std::string(error.what()) != "invalid_physical_plan: fragment output slot/type/nullability differs") throw;
            return;
        }
        throw std::runtime_error("invalid public result encoding accepted");
    };
    p::lower_physical_stages(prepared,partitioned,[&](const p::FragmentRequest &request) {
        if (request.public_result) {
            check(request.output_schema[0].nullable && !request.node.outputs[0].columns[0].nullable,
                "COUNT public metadata lost its distinct internal proof");
            auto forged = request; forged.public_result = false; reject(forged);
            forged = request; forged.output_schema[0].type={TypeKind::Double}; reject(forged);
            forged = request; forged.output_schema[0].id=99; reject(forged);
            checked_public = true;
        } else if (!request.output_schema.empty() && request.output_schema[0].nullable) {
            auto forged = request; forged.public_result = true; forged.output_schema[0].nullable=false;
            reject(forged); checked_narrowing = true;
        }
        return encode_native_region(*build.session,request);
    });
    check(checked_public && checked_narrowing,"public result encoding guards were not exercised");
}
void reject_state_codec_tampering(const NativeQuery &query, const TableCatalog &tables) {
    namespace p = lemo::physical;
    for (const auto kind : {p::PhysicalNodeKind::PartialAggregate,
                           p::PhysicalNodeKind::FinalAggregate}) {
        PhysicalBuildOptions options; options.state_aggregates = true;
        auto build = build_native_physical_query(query,tables,options);
        const auto found = std::find_if(build.plan.plan().nodes().begin(),build.plan.plan().nodes().end(),
            [&](const auto &entry) { return entry.second->kind() == kind; });
        check(found != build.plan.plan().nodes().end(), "state fixture has no selected aggregate phase");
        p::PhysicalNodePtr replacement;
        const auto mutate = [&](const auto &node) -> p::PhysicalNodePtr {
            auto spec = node.parameters();
            check(!spec.states.empty(), "state phase has no declared signature");
            spec.states.front().codec += ":forged";
            using Node = std::decay_t<decltype(node)>;
            return std::make_unique<Node>(node.description(),std::move(spec));
        };
        if (kind == p::PhysicalNodeKind::PartialAggregate)
            replacement = mutate(dynamic_cast<const p::PartialAggregateNode &>(*found->second));
        else replacement = mutate(dynamic_cast<const p::FinalAggregateNode &>(*found->second));
        std::vector<p::PhysicalNodePtr> replacements; replacements.push_back(std::move(replacement));
        build.plan.replace_nodes(std::move(replacements));
        auto prepared = p::prepare_physical_plan(std::move(build.plan));
        auto partitioned = p::lower_physical_partitions(prepared);
        bool rejected = false;
        try {
            p::lower_physical_stages(prepared,partitioned,[&](const p::FragmentRequest &request) {
                return encode_native_region(*build.session,request);
            });
        } catch (const p::InvalidPhysicalPlan &error) {
            if (std::string(error.what()) != "invalid_physical_plan: aggregate state signature differs from native region") throw;
            rejected = true;
        }
        check(rejected, "forged aggregate state codec accepted by native region encoding");
    }
    PhysicalBuildOptions options; options.state_aggregates = true;
    auto build = build_native_physical_query(query,tables,options);
    auto prepared = p::prepare_physical_plan(std::move(build.plan));
    auto partitioned = p::lower_physical_partitions(prepared);
    bool rejected = false;
    try {
        p::lower_physical_stages(prepared,partitioned,[&](const p::FragmentRequest &request) {
            if (request.kind == p::PhysicalNodeKind::FinalAggregate) {
                auto forged = request;
                forged.kind = p::PhysicalNodeKind::MergeAggregate;
                return encode_native_region(*build.session,forged);
            }
            return encode_native_region(*build.session,request);
        });
    } catch (const p::InvalidPhysicalPlan &error) {
        if (std::string(error.what()) != "invalid_physical_plan: aggregate phase differs from native region") throw;
        rejected = true;
    }
    check(rejected, "Final template accepted a forged Merge phase");
}
void verify_shared_read_identities(const TableCatalog &tables) {
    namespace p = lemo::physical;
    auto query = test::scan_query_fixture("l", tables.at("l"));
    auto producer = query.native_blocks.front();
    producer.materialized = true;
    producer.projections[1].expression = producer.projections[0].expression;
    NativeQueryBlock consumer;
    consumer.inputs = {{0,1,"a",producer.output_schema},{0,1,"b",producer.output_schema}};
    const auto column = [&](uint32_t input, const char *name) {
        return bind_column(input, input == 1 ? "a" : "b", producer.output_schema, name);
    };
    consumer.joins = {{1,0,0,NativeJoinKind::Inner,{}},{2,0,0,NativeJoinKind::Inner,{}},
        {0,1,2,NativeJoinKind::Inner,comparison_expression("<",column(1,"k"),column(2,"k"))}};
    consumer.join_root = 3;
    consumer.projections = {{"ak",column(1,"k")},{"av",column(1,"v")},
        {"bk",column(2,"k")},{"bv",column(2,"v")}};
    for (const auto &item : consumer.projections)
        consumer.output_schema.push_back({static_cast<uint32_t>(consumer.output_schema.size()+1),
            item.name,item.expression->type,item.expression->nullable});
    consumer.order = {{column(2,"k"),true,false},{column(1,"k"),false,false}};
    consumer.has_slice = true; consumer.limit = 3;
    query.native_blocks = {producer,consumer}; query.native_root = 2;
    auto build = build_native_physical_query(query,tables);
    std::set<p::ValueId> seen;
    std::vector<const p::SharedReadNode *> reads;
    size_t boundaries = 0;
    for (const auto &entry : build.plan.plan().nodes()) {
        if (entry.second->kind() == p::PhysicalNodeKind::SharedBoundary) ++boundaries;
        if (entry.second->kind() != p::PhysicalNodeKind::SharedRead) continue;
        const auto &node = static_cast<const p::SharedReadNode &>(*entry.second);
        reads.push_back(&node);
        std::map<p::ValueId,p::ValueId> identities;
        std::set<p::ValueId> occurrence;
        for (size_t i=0;i<node.outputs()[0].columns.size();++i) {
            const auto source = node.inputs()[0].columns[i].value;
            const auto target = node.outputs()[0].columns[i].value;
            check(source != target,"SharedRead reused a producer value identity");
            const auto previous = identities.emplace(source,target);
            check(previous.second || previous.first->second == target,"SharedRead lost repeated-slot equality");
            check(!seen.count(target),"different SharedRead occurrences share a value identity");
            occurrence.insert(target);
        }
        seen.insert(occurrence.begin(),occurrence.end());
    }
    check(reads.size() == 2 && boundaries == 1,"shared identity fixture lost one producer or two reads");
    {
        auto forged = build.plan.clone();
        std::vector<p::PhysicalNodePtr> replacements;
        replacements.push_back(std::make_unique<p::SharedReadNode>(reads.back()->description(), reads.front()->parameters()));
        bool rejected = false;
        try {
            forged.replace_nodes(std::move(replacements));
            forged.plan().validate();
        } catch (const p::InvalidPhysicalPlan &error) {
            rejected = std::string(error.what()).find("duplicate shared read occurrence") != std::string::npos;
        }
        check(rejected, "physical plan accepted two reads with the same shared occurrence");
    }
    // A shared boundary may be rebound through a real, schema-preserving Exchange.
    const auto boundary = std::find_if(build.plan.plan().nodes().begin(),build.plan.plan().nodes().end(),
        [](const auto &entry) { return entry.second->kind() == p::PhysicalNodeKind::SharedBoundary; });
    const auto &shared = dynamic_cast<const p::SharedBoundaryNode &>(*boundary->second);
    auto description = shared.description(); auto exchange_input = description.inputs[0];
    p::NodeDescription exchange{p::NodeId(100),{exchange_input},{{0,p::DatasetId(100),exchange_input.columns}},{},{}};
    p::ExchangeSpec gather; gather.mode = p::ExchangeMode::Gather;
    build.plan.add_node(std::make_unique<p::ExchangeNode>(exchange,gather));
    description.inputs[0].producer = {p::NodeId(100),0};
    std::vector<p::PhysicalNodePtr> replacement;
    replacement.push_back(std::make_unique<p::SharedBoundaryNode>(description,shared.parameters()));
    build.plan.replace_nodes(std::move(replacement));
    auto prepared = p::prepare_physical_plan(std::move(build.plan));
    auto partitions = p::lower_physical_partitions(prepared);
    const p::OutputRef shared_output{description.id, description.outputs.front().port};
    for (const auto &entry : prepared.plan().nodes()) {
        if (entry.second->kind() != p::PhysicalNodeKind::SharedRead) continue;
        const auto &node = *entry.second;
        const p::OutputRef output{node.id(), node.outputs().front().port};
        const auto &rdd = partitions.output(output);
        check(rdd.partitions == std::vector<uint32_t>{0} && rdd.inputs.size() == 1 &&
            rdd.inputs.front().kind == DependencyKind::Narrow && rdd.inputs.front().parent == partitions.output(shared_output).id,
            "SharedRead changed the selected producer or partition domain");
        const auto input = partitions.reads(output, node.inputs().front().port, 0);
        check(input.size() == 1 && input.front().partition == 0 && !input.front().bucket,
            "SharedRead did not consume the complete shared producer partition");
    }
    p::lower_physical_stages(prepared,partitions,[&](const p::FragmentRequest &request) {
        if (request.kind == p::PhysicalNodeKind::SharedBoundary || request.kind == p::PhysicalNodeKind::SharedRead) {
            const auto reject = [&](p::FragmentRequest forged) {
                bool rejected = false;
                try { encode_native_region(*build.session,forged); } catch (const p::InvalidPhysicalPlan &) { rejected = true; }
                check(rejected,"shared boundary accepted a changed Spec or input view");
            };
            auto forged = request; forged.selected_node.reset(); reject(forged);
            if (request.kind == p::PhysicalNodeKind::SharedRead) {
                auto spec = dynamic_cast<const p::SharedReadNode &>(*request.selected_node).parameters();
                ++spec.occurrence; forged = request;
                forged.selected_node = std::make_shared<const p::SharedReadNode>(request.node,spec); reject(forged);
                ++spec.shared.value;
                forged.selected_node = std::make_shared<const p::SharedReadNode>(request.node,spec); reject(forged);
                forged = request;
                std::swap(forged.node.outputs[0].columns[0],forged.node.outputs[0].columns[1]);
                forged.selected_node = std::make_shared<const p::SharedReadNode>(forged.node,
                    dynamic_cast<const p::SharedReadNode &>(*request.selected_node).parameters());
                // This fixture retains duplicate source values, so also change a slot identity.
                forged.node.outputs[0].columns[0].value = p::ValueId(999999);
                forged.selected_node = std::make_shared<const p::SharedReadNode>(forged.node,
                    dynamic_cast<const p::SharedReadNode &>(*request.selected_node).parameters()); reject(forged);
            } else {
                auto spec = dynamic_cast<const p::SharedBoundaryNode &>(*request.selected_node).parameters();
                ++spec.shared.value; forged = request;
                forged.selected_node = std::make_shared<const p::SharedBoundaryNode>(request.node,spec); reject(forged);
            }
            forged = request;
            forged.inputs[0].bindings[0].source_ordinal = 1; reject(forged);
            forged = request; forged.inputs[0].source_columns[0].nullable = !forged.inputs[0].source_columns[0].nullable; reject(forged);
        }
        return encode_native_region(*build.session,request);
    });
}
void verify_closed_input_contracts(const TableCatalog &tables) {
    // Keep exercising the conservative kernel/cascade contract when the
    // independent distributed strategy is disabled.
    PhysicalBuildOptions conservative;
    conservative.optimizer.rules[NativeOptimizerRule::DistributedGroupingSets] = false;
    conservative.optimizer.rules[NativeOptimizerRule::InClause] = true;

    namespace p=lemo::physical;
    for(bool computed:{false,true}) {
        auto query=test::join_query_fixture(tables,"l","r");auto &block=query.native_blocks[0];
        auto key=test::query_column(query,1,"k");
        if(computed)key=arithmetic_expression(ExpressionKind::Add,key,integer_expression(1));
        block.aggregation=true;block.groups={key};block.grouping_sets={{0},{},{0}};
        block.aggregates={{"sum",{TypeKind::Double},{cast_expression(test::query_column(query,2,"v"),{TypeKind::Double})}}};
        test::query_outputs(query,{{"key",key},{"total",test::aggregate_reference({TypeKind::Double},1)}});
        auto build=build_native_physical_query(query,tables,conservative);
        bool join=false,grouped=false,cascade=false;
        for(const auto &entry:build.plan.plan().nodes()) {
            for(const auto &output:entry.second->outputs())for(const auto &column:output.columns)
                cascade |= column.role==p::ValueRole::AggregateState;
            join=join||entry.second->kind()==p::PhysicalNodeKind::HashPartitionedJoin;
            if(entry.second->kind()==p::PhysicalNodeKind::GroupingSetsAggregate) {
                const auto &node=dynamic_cast<const p::GroupingSetsAggregateNode &>(*entry.second);
                check(node.inputs().size()==1 && node.parameters().sets==block.grouping_sets,
                    "GroupingSets did not retain one complete input and occurrence order");
                const auto &key=node.parameters().aggregate.groups.at(0);
                check(node.inputs()[0].producer==key.output && node.inputs()[0].columns.at(key.ordinal).value==key.value,
                    "GroupingSets bound key does not match materialized input");grouped=true;
            }
        }
        check(join&&(grouped||cascade),"GroupingSets lost its independently compiled Join input or aggregate cascade");
        auto prepared=p::prepare_physical_plan(std::move(build.plan));auto partitions=p::lower_physical_partitions(prepared);
        p::lower_physical_stages(prepared,partitions,[&](const p::FragmentRequest &request){
            if(request.kind==p::PhysicalNodeKind::GroupingSetsAggregate) {
                auto forged=request;forged.inputs[0].bindings.clear();bool rejected=false;
                try{encode_native_region(*build.session,forged);}catch(const p::InvalidPhysicalPlan &){rejected=true;}
                check(rejected,"GroupingSets accepted missing derived-input bindings");
                forged=request;forged.inputs[0].port+=17;rejected=false;
                try{encode_native_region(*build.session,forged);}catch(const p::InvalidPhysicalPlan &){rejected=true;}
                check(rejected,"GroupingSets accepted a changed boundary port");
                forged=request;forged.grouping_sets->aggregate.groups[0].output.node=p::NodeId{999999};rejected=false;
                try{encode_native_region(*build.session,forged);}catch(const p::InvalidPhysicalPlan &){rejected=true;}
                check(rejected,"GroupingSets accepted a foreign key producer with the same ValueId");
            }
            return encode_native_region(*build.session,request);
        });
    }
    // Throwing expressions below a Join retain their native demand placement.
    // The complete business-typed input still forms one unary grouping boundary,
    // including when that input is a Union with distinct output bindings.
    for(bool union_input:{false,true}) {
        auto query=test::join_query_fixture(tables,"l","r");
        auto &input=query.native_blocks[0];
        input.filter=comparison_expression(">",cast_expression(test::query_column(query,1,"k"),
            {TypeKind::Decimal,1,0}),integer_expression(0));
        test::query_outputs(query,{{"k",test::query_column(query,1,"k")},
                                  {"v",test::query_column(query,2,"v")}});
        const auto schema=input.output_schema;
        const auto branch=input;
        NativeQueryBlock outer;
        if(union_input) {
            NativeQueryBlock operation;operation.kind=NativeQueryKind::UnionAll;
            operation.left=1;operation.right=2;operation.output_schema=schema;
            query.native_blocks={branch,branch,operation};
        }
        outer.inputs={{0,static_cast<uint32_t>(query.native_blocks.size()),"u",schema}};
        outer.joins={{1,0,0,NativeJoinKind::Inner,{}}};outer.join_root=1;
        const auto key=bind_column(1,"u",schema,"k");
        outer.aggregation=true;outer.groups={key};outer.grouping_sets={{0},{},{0}};
        outer.aggregates={{"sum",{TypeKind::Double},{cast_expression(bind_column(1,"u",schema,"v"),{TypeKind::Double})}}};
        outer.projections={{"k",key},{"total",test::aggregate_reference({TypeKind::Double},1)}};
        outer.output_schema={{1,"k",key->type,true},{2,"total",{TypeKind::Double},true}};
        query.native_blocks.push_back(outer);query.native_root=query.native_blocks.size();
        auto build=build_native_physical_query(query,tables,conservative);
        bool grouped=false,cascade=false;
        for(const auto &entry:build.plan.plan().nodes()) {
            for(const auto &output:entry.second->outputs())for(const auto &column:output.columns)
                cascade |= column.role==p::ValueRole::AggregateState;
            if(entry.second->kind()==p::PhysicalNodeKind::GroupingSetsAggregate) {
                const auto &node=dynamic_cast<const p::GroupingSetsAggregateNode &>(*entry.second);
                check(node.inputs().size()==1 && node.parameters().sets==outer.grouping_sets,
                    "private grouping input changed unary/occurrence contract");
                const auto &bound=node.parameters().aggregate.groups.at(0);
                check(bound.output==node.inputs()[0].producer &&
                    bound.value==node.inputs()[0].columns.at(bound.ordinal).value,
                    "private grouping input key has no exact boundary identity");
                grouped=true;
            }
        }
        check(grouped||cascade,"grouping input has neither a residual GroupingSets kernel nor a typed cascade");
        auto prepared=p::prepare_physical_plan(std::move(build.plan));
        auto partitions=p::lower_physical_partitions(prepared);
        p::lower_physical_stages(prepared,partitions,[&](const p::FragmentRequest &request) {
            return encode_native_region(*build.session,request);
        });
    }
    auto query=test::join_query_fixture(tables,"l","r");
    auto inner=query.native_blocks[0];inner.parent=2;
    inner.projections={{"n",test::query_column(query,2,"v")}};inner.output_schema={{1,"n",{TypeKind::BigInt},true}};
    inner.has_slice=true;inner.limit=1;
    NativeQueryBlock outer;outer.inputs={query.native_blocks[0].inputs[0]};
    outer.joins={{1,0,0,NativeJoinKind::Inner,{}}};outer.join_root=1;
    outer.subqueries={{NativeQuerySubqueryKind::Scalar,1,{}}};
    BoundExpression reference{ExpressionKind::Scalar,{TypeKind::BigInt},true};reference.name="__lemo_native_subquery";reference.integer=1;
    outer.projections={{"n",std::make_shared<const BoundExpression>(reference)}};outer.output_schema=inner.output_schema;
    query.native_blocks={inner,outer};query.native_root=2;
    auto build=build_native_physical_query(query,tables,conservative);
    bool join=false,closed=false;
    for(const auto &entry:build.plan.plan().nodes()) {
        join=join||entry.second->kind()==p::PhysicalNodeKind::HashPartitionedJoin;
        closed=closed||entry.second->kind()==p::PhysicalNodeKind::ClosedSubquery;
    }
    check(join&&closed,"scalar closure swallowed a self-contained Join input");
    auto prepared=p::prepare_physical_plan(std::move(build.plan));auto partitions=p::lower_physical_partitions(prepared);
    p::lower_physical_stages(prepared,partitions,[&](const p::FragmentRequest &request){
        if (request.kind == p::PhysicalNodeKind::ClosedSubquery) {
            const auto &node = dynamic_cast<const p::ClosedSubqueryNode &>(*request.selected_node);
            const auto reject = [&](p::ClosedSubquerySpec spec) {
                auto forged = request; forged.selected_node = std::make_shared<const p::ClosedSubqueryNode>(node.description(),std::move(spec));
                bool rejected = false;
                try { encode_native_region(*build.session,forged); } catch (const p::InvalidPhysicalPlan &) { rejected = true; }
                check(rejected,"closed region accepted changed computation semantics");
            };
            if(node.parameters().stream_port) {
                auto spec=node.parameters();auto description=node.description();
                const auto other=std::find_if(description.inputs.begin(),description.inputs.end(),[&](const auto &input){return input.port!=*spec.stream_port;});
                spec.stream_port=other->port;
                for(auto &input:description.inputs)input.domain=input.port==*spec.stream_port?p::ConsumptionDomain::PerPartition:p::ConsumptionDomain::ReplicatedBuild;
                auto forged=request;forged.selected_node=std::make_shared<const p::ClosedSubqueryNode>(description,spec);
                bool rejected=false;try{encode_native_region(*build.session,forged);}catch(const p::InvalidPhysicalPlan &){rejected=true;}
                check(rejected,"closed subquery accepted a changed outer row domain");
                auto encoded=encode_native_region(*build.session,request);
                auto &roles=encoded.fragment.partitioning;
                std::swap(roles.probe_port,roles.build_ports.front());
                duckdb::DuckDB database(nullptr);duckdb::Connection connection(database);rejected=false;
                try{(void)restore_native_task_plan(connection,encoded.fragment);}catch(const std::exception &){rejected=true;}
                check(rejected,"native subquery decoder trusted forged probe/build declarations");
            }
            auto spec = node.parameters(); spec.mode = spec.mode == p::SubqueryMode::Mark ? p::SubqueryMode::Scalar : p::SubqueryMode::Mark; reject(spec);
            spec = node.parameters(); spec.null_aware = !spec.null_aware; reject(spec);
            spec = node.parameters();
            const auto &input = node.inputs()[0]; spec.correlation.push_back({input.producer,0,input.columns[0].value}); reject(spec);
            if (node.parameters().mode != p::SubqueryMode::Scalar && node.parameters().mode != p::SubqueryMode::Single) {
                spec = node.parameters(); spec.reject_multiple_rows = !spec.reject_multiple_rows; reject(spec);
            }
        }
        return encode_native_region(*build.session,request);
    });
}
void reject_grouping_sets_tampering(NativeQuery query, const TableCatalog &tables) {
    // Keep exercising the conservative kernel/cascade contract when the
    // independent distributed strategy is disabled.
    PhysicalBuildOptions conservative;
    conservative.optimizer.rules[NativeOptimizerRule::DistributedGroupingSets] = false;
    conservative.optimizer.rules[NativeOptimizerRule::InClause] = true;

    namespace p = lemo::physical;
    query.native_blocks.front().grouping_sets = {{0},{}};
    auto build = build_native_physical_query(query,tables,conservative);
    const auto found = std::find_if(build.plan.plan().nodes().begin(),build.plan.plan().nodes().end(),
        [](const auto &entry) { return entry.second->kind() == p::PhysicalNodeKind::GroupingSetsAggregate; });
    if(found==build.plan.plan().nodes().end()) {
        auto prepared=p::prepare_physical_plan(std::move(build.plan));
        auto partitions=p::lower_physical_partitions(prepared);bool checked=false;
        p::lower_physical_stages(prepared,partitions,[&](const p::FragmentRequest &request) {
            if(!request.aggregate_states.empty()) {
                auto forged=request;forged.aggregate_states.front().codec+=" forged";bool rejected=false;
                try{(void)encode_native_region(*build.session,forged);}catch(const p::InvalidPhysicalPlan &){rejected=true;}
                check(rejected,"GroupingSets cascade accepted a changed state signature");checked=true;
            }
            return encode_native_region(*build.session,request);
        });
        check(checked,"GroupingSets fixture has neither a residual kernel nor a checked state cascade");
        return;
    }
    const auto &node = dynamic_cast<const p::GroupingSetsAggregateNode &>(*found->second);
    auto spec = node.parameters();
    check(!spec.sets.empty(), "GroupingSets fixture has no declared occurrences");
    spec.sets.push_back(spec.sets.front()); // Legal bag semantics, but not this bound region's query.
    std::vector<p::PhysicalNodePtr> replacements;
    replacements.push_back(std::make_unique<p::GroupingSetsAggregateNode>(node.description(),std::move(spec)));
    build.plan.replace_nodes(std::move(replacements));
    auto prepared = p::prepare_physical_plan(std::move(build.plan));
    auto partitioned = p::lower_physical_partitions(prepared);
    bool rejected = false;
    try {
        p::lower_physical_stages(prepared,partitioned,[&](const p::FragmentRequest &request) {
            return encode_native_region(*build.session,request);
        });
    } catch (const p::InvalidPhysicalPlan &error) {
        if (std::string(error.what()) != "invalid_physical_plan: GroupingSets contract differs from native region") throw;
        rejected = true;
    }
    check(rejected, "changed GroupingSets occurrences accepted by native region encoding");
}
// Exercise the encoding boundary after prepare has established executable contracts.
// Changed selected parameters must not silently reuse the frozen native computation.
template <class Node, class Mutate>
void reject_changed_computation(const NativeQuery &query, const TableCatalog &tables,
                                physical::PhysicalNodeKind kind, Mutate mutate,
                                const std::string &label, bool structural_rejection = false,
                                const PhysicalBuildOptions &options = {},
                                const std::string &structural_error = "typed parameter region is not declared by node") {
    namespace p = lemo::physical;
    auto build = build_native_physical_query(query,tables,options);
    auto prepared = p::prepare_physical_plan(std::move(build.plan));
    auto partitioned = p::lower_physical_partitions(prepared);
    bool rejected = false;
    p::lower_physical_stages(prepared,partitioned,[&](const p::FragmentRequest &request) {
        if (request.kind != kind) return encode_native_region(*build.session,request);
        check(bool(request.selected_node),label + ": fixture has no selected snapshot");
        const auto &node = dynamic_cast<const Node &>(*request.selected_node);
        auto spec = node.parameters();
        if constexpr (std::is_invocable_v<Mutate,decltype(spec) &,const p::NodeDescription &>)
            mutate(spec,node.description());
        else mutate(spec);
        auto forged = request;
        try { forged.selected_node = std::make_shared<const Node>(node.description(),std::move(spec)); }
        catch (const p::InvalidPhysicalPlan &error) {
            if (!structural_rejection || std::string(error.what()) !=
                "invalid_physical_plan: " + structural_error) throw;
            rejected = true;
            return encode_native_region(*build.session,request);
        }
        check(!structural_rejection,label + ": undeclared region survived typed-node validation");
        try { encode_native_region(*build.session,forged); }
        catch (const p::InvalidPhysicalPlan &error) {
            if (std::string(error.what()) !=
                "invalid_physical_plan: physical computation differs from frozen native region") throw;
            rejected = true;
        }
        check(rejected,label + ": changed physical computation reused frozen region");
        return encode_native_region(*build.session,request);
    });
    check(rejected,label + ": fixture did not exercise selected operator");
}
void verify_limit_distribution_contracts(const TableCatalog &tables) {
    namespace p = lemo::physical;
    auto query=test::scan_query_fixture("l",tables.at("l"));
    auto &block=query.native_blocks.front(); block.has_slice=true; block.limit=4; block.offset=2;
    auto build=build_native_physical_query(query,tables);
    const p::LimitNode *local=nullptr, *global=nullptr;
    for (const auto &entry : build.plan.plan().nodes()) if (entry.second->kind()==p::PhysicalNodeKind::Limit) {
        const auto &node=dynamic_cast<const p::LimitNode &>(*entry.second);
        (node.parameters().role==p::SliceRole::LocalCandidate ? local : global)=&node;
    }
    check(local && global && local->parameters().limit==6 && local->parameters().offset==0,
        "finite Limit lost its local/final slice pair");
    auto wrong=build.plan.clone(); auto spec=global->parameters(); ++spec.offset;
    std::vector<p::PhysicalNodePtr> replacements;
    replacements.push_back(std::make_unique<p::LimitNode>(global->description(),spec));
    bool rejected=false; try {wrong.replace_nodes(std::move(replacements));} catch(const p::InvalidPhysicalPlan &) {rejected=true;}
    check(rejected,"local Limit accepted a mismatched global offset");
    wrong=build.plan.clone(); auto result=wrong.plan().result(); result.root={local->id(),0}; wrong.set_result(result);
    rejected=false; try {wrong.plan().validate();} catch(const p::InvalidPhysicalPlan &) {rejected=true;}
    check(rejected,"local candidates escaped as the final result");
}
void verify_range_computation_contracts(const TableCatalog &tables) {
    namespace p = lemo::physical;
    auto query = test::scan_query_fixture("l",tables.at("l"));
    query.native_blocks[0].order = {{test::query_column(query,1,"v"),false,true}};
    PhysicalBuildOptions options; options.range_sort = true; options.buckets = 3;
    reject_changed_computation<p::RangeBoundsNode>(query,tables,p::PhysicalNodeKind::RangeBounds,
        [](auto &spec) { spec.order[0].nulls_first = !spec.order[0].nulls_first; },"Range summary key proof",false,options);
    reject_changed_computation<p::RangeBoundsNode>(query,tables,p::PhysicalNodeKind::RangeBounds,
        [](auto &spec) { ++spec.bounds.value; },"Range Bounds identity",false,options);
    reject_changed_computation<p::RangeBoundsNode>(query,tables,p::PhysicalNodeKind::RangeBounds,
        [](auto &spec) { ++spec.buckets; },"Range Bounds buckets",false,options);
    reject_changed_computation<p::RangeRouteNode>(query,tables,p::PhysicalNodeKind::RangeRoute,
        [](auto &spec) { spec.order[0].descending = !spec.order[0].descending; },"Range Route direction",false,options);
    reject_changed_computation<p::RangeRouteNode>(query,tables,p::PhysicalNodeKind::RangeRoute,
        [](auto &spec) { spec.order[0].nulls_first = !spec.order[0].nulls_first; },"Range Route NULL order",false,options);
    auto build = build_native_physical_query(query,tables,options);
    auto prepared = p::prepare_physical_plan(std::move(build.plan));
    const auto &plan = prepared.plan();
    for(const auto &entry:plan.nodes()) if(entry.second->kind()==p::PhysicalNodeKind::RangeBounds &&
        dynamic_cast<const p::RangeBoundsNode &>(*entry.second).parameters().phase==p::BoundsPhase::Final) {
        const auto &gather=plan.node(entry.second->inputs().front().producer.node);
        check(gather.kind()==p::PhysicalNodeKind::Exchange &&
            dynamic_cast<const p::ExchangeNode &>(gather).parameters().mode==p::ExchangeMode::Gather &&
            plan.node(gather.inputs().front().producer.node).kind()==p::PhysicalNodeKind::RangeBounds &&
            dynamic_cast<const p::RangeBoundsNode &>(plan.node(gather.inputs().front().producer.node)).parameters().phase==p::BoundsPhase::Partial,
            "Range boundary construction gathers original rows instead of local samples");
    }
    auto partitions = p::lower_physical_partitions(prepared);
    auto lowered=p::lower_physical_stages(prepared,partitions,[&](const p::FragmentRequest &request) {
        if (request.kind == p::PhysicalNodeKind::RangeSummary || request.kind == p::PhysicalNodeKind::RangeBounds || request.kind == p::PhysicalNodeKind::RangeRoute) {
            const auto reject = [&](p::FragmentRequest forged) {
                bool rejected = false;
                try { encode_native_region(*build.session,forged); } catch (const p::InvalidPhysicalPlan &) { rejected = true; }
                check(rejected,"Range request diverged from its selected Spec");
            };
            auto forged = request; forged.range->buckets++; reject(forged);
            forged = request; forged.range->key_type_identity += ":forged"; reject(forged);
            forged = request; forged.range->keys[0].column_index = 99; reject(forged);
            forged = request; forged.range->data_port += 17; reject(forged);
            forged = request; forged.range->sampled=!forged.range->sampled; reject(forged);
            forged = request; forged.selected_node.reset(); reject(forged);
        }
        auto encoded=encode_native_region(*build.session,request);
        if(encoded.fragment.range) {
            duckdb::DuckDB remote(nullptr);duckdb::Connection receiver(remote);
            (void)restore_native_task_plan(receiver,encoded.fragment);
            auto forged=encoded.fragment;forged.range->key_type_identity+=":forged";
            bool rejected=false;try{(void)restore_native_task_plan(receiver,forged);}catch(const std::exception &){rejected=true;}
            check(rejected,"Worker accepted a forged Range computational type domain");
        }
        return encoded;
    });
    validate_plan(lowered.execution);
    bool checked_domain=false;
    for(size_t i=0;i<lowered.execution.stages.size();++i) {
        const auto &fragment=lowered.execution.stages[i].native_fragment;
        if(!fragment || !fragment->range || fragment->range->role!=NativeRangeRole::Route)continue;
        auto forged=lowered.execution;
        forged.stages[i].native_fragment->range->key_type_identity+=":other-decoded-type";
        bool rejected=false;try{validate_plan(forged);}catch(const std::exception &){rejected=true;}
        check(rejected,"Range graph accepted incompatible decoded comparison domains");checked_domain=true;
    }
    check(checked_domain,"Range comparison domain graph proof was not exercised");
    bool checked_sort=false;
    (void)p::lower_physical_stages(prepared,partitions,[&](const p::FragmentRequest &request) {
        auto encoded=encode_native_region(*build.session,request);
        if(request.kind==p::PhysicalNodeKind::Sort && request.range && request.range->role==NativeRangeRole::Sort) {
            check(encoded.fragment.range && encoded.fragment.range->role==NativeRangeRole::Sort &&
                encoded.fragment.format_version!=39 && encoded.fragment.format_version!=40,
                "selected Range Sort lost its distinct native Range contract");
            bool rejected=false;
            try {
                (void)p::compilation::compile_fragment(request,[&](const p::FragmentRequest &) {
                    auto forged=encoded;++forged.fragment.range->buckets;forged.checked.reset();return forged;
                });
            } catch(const p::InvalidPhysicalPlan &error) {
                rejected=std::string(error.what()).find("selected Range factory contract")!=std::string::npos;
            }
            check(rejected,"Range Sort factory changed its selected bucket contract");checked_sort=true;
        }
        return encoded;
    });
    check(checked_sort,"Range Sort codec role was not exercised");


    // A concatenating consumer must not rename bucket-indexed Range Sort
    // tasks inside its region. Compile both ordered branches through the
    // real fusion path, then retain strict task/bucket rejection checks.
    auto branches = query;
    branches.relational->relations.push_back({2,"r","s",TableDefinition({},tables.at("r").schema)});
    auto other = branches.native_blocks.front(); other.inputs[0].source = 2;
    other.order.front().descending = true;
    NativeQueryBlock combined; combined.kind = NativeQueryKind::UnionAll;
    combined.left = 1; combined.right = 2; combined.output_schema = other.output_schema;
    branches.native_blocks.push_back(other); branches.native_blocks.push_back(combined); branches.native_root = 3;
    const auto union_plan = compile_native_query(branches,tables,3);
    auto expanded = expand_native_execution_regions_for_validation(union_plan);
    validate_plan(expanded);
    size_t sorts = 0;
    for (const auto &stage : expanded.stages) {
        if (!stage.native_fragment || !stage.native_fragment->range ||
            stage.native_fragment->range->role != NativeRangeRole::Sort) continue;
        ++sorts;
        for (size_t bucket = 0; bucket < stage.tasks.size(); ++bucket)
            check(stage.tasks[bucket].id == bucket,"Union renumbered a Range Sort bucket");
    }
    check(sorts == 2,"Union fixture did not preserve both Range Sort computations");
    const auto retained = std::find_if(union_plan.stages.begin(),union_plan.stages.end(),[](const auto &stage) {
        return stage.native_fragment && stage.native_fragment->range &&
            stage.native_fragment->range->role == NativeRangeRole::Sort;
    });
    check(retained != union_plan.stages.end(),"renumbering Union erased the Range Sort boundary");
    for (bool wrong_bucket : {false,true}) {
        auto forged = union_plan;
        auto &task = forged.stages.at(retained-union_plan.stages.begin()).tasks.front();
        if (wrong_bucket) {
            auto &input = task.inputs.at(task.input_ports.front().inputs.front());
            check(bool(input.producer),"Range Sort fixture lost its Shuffle producer");
            input.producer->partition = (input.producer->partition + 1) % 3;
        } else task.id += 3;
        bool rejected = false;
        try { validate_plan(forged); } catch (const std::exception &) { rejected = true; }
        check(rejected,"Range Sort accepted a renumbered Task or wrong input bucket");
    }

}
void verify_remaining_computation_contracts(const TableCatalog &tables) {
    namespace p = lemo::physical;
    auto join = test::join_query_fixture(tables,"l","r");
    reject_changed_computation<p::HashPartitionedJoinNode>(join,tables,p::PhysicalNodeKind::HashPartitionedJoin,
        [](auto &spec) { spec.type = p::JoinType::Left; },"Hash Join type");
    reject_changed_computation<p::HashPartitionedJoinNode>(join,tables,p::PhysicalNodeKind::HashPartitionedJoin,
        [](auto &spec) { spec.keys[0].equality = p::EqualityMode::NotDistinct; },"Hash Join NULL equality");
    reject_changed_computation<p::HashPartitionedJoinNode>(join,tables,p::PhysicalNodeKind::HashPartitionedJoin,
        [](auto &spec, const p::NodeDescription &description) {
            const auto &input = description.inputs[0];
            for (const auto &slot : input.bindings) if (slot.value != spec.keys[0].left.value) {
                spec.keys[0].left = {input.producer,slot.source_ordinal,slot.value}; return;
            }
            throw std::runtime_error("Join fixture lost its alternate key");
        },"Hash Join key");
    reject_changed_computation<p::HashPartitionedJoinNode>(join,tables,p::PhysicalNodeKind::HashPartitionedJoin,
        [](auto &spec) { ++spec.predicate.region.value; },"Join predicate region",true);
    PhysicalBuildOptions broadcast; broadcast.join_strategy = JoinStrategy::BroadcastRight;
    reject_changed_computation<p::BroadcastJoinNode>(join,tables,p::PhysicalNodeKind::BroadcastJoin,
        [](auto &spec) { spec.join.type = p::JoinType::Left; },"Broadcast Join type",false,broadcast);
    reject_changed_computation<p::BroadcastJoinNode>(join,tables,p::PhysicalNodeKind::BroadcastJoin,
        [](auto &spec) { spec.join.keys[0].equality = p::EqualityMode::NotDistinct; },
        "Broadcast Join NULL equality",false,broadcast);
    auto single = test::join_query_fixture(tables,"l","r",NativeJoinKind::Left);
    single.native_blocks[0].joins.back().condition = comparison_expression("<",
        test::query_column(single,1,"k"),test::query_column(single,2,"k"));
    reject_changed_computation<p::PartitionedNestedLoopJoinNode>(single,tables,p::PhysicalNodeKind::PartitionedNestedLoopJoin,
        [](auto &spec) { spec.type = p::JoinType::Inner; },"partitioned outer Join type");
    auto aggregate = aggregate_query(tables.at("l"),true);
    PhysicalBuildOptions complete; complete.state_aggregates=false;
    reject_changed_computation<p::CompleteAggregateNode>(aggregate,tables,p::PhysicalNodeKind::CompleteAggregate,
        [](auto &spec) {
            spec.groups.push_back(spec.groups[0]);
            // Keep the forged tuple structurally valid so this case still
            // reaches the frozen-computation boundary, not the width check.
            spec.hash->key_types.push_back(spec.hash->key_types.front());
            spec.hash->comparisons.push_back(spec.hash->comparisons.front());
        },"CompleteAggregate group list",false,complete);
    reject_changed_computation<p::CompleteAggregateNode>(aggregate,tables,p::PhysicalNodeKind::CompleteAggregate,
        [](auto &spec) { ++spec.computation.region.value; },"CompleteAggregate computation",true,complete);
    PhysicalBuildOptions states; states.state_aggregates = true;
    reject_changed_computation<p::PartialAggregateNode>(aggregate,tables,p::PhysicalNodeKind::PartialAggregate,
        [](auto &spec) { spec.groups.push_back(spec.groups[0]); },"PartialAggregate group list",false,states);
    reject_changed_computation<p::FinalAggregateNode>(aggregate,tables,p::PhysicalNodeKind::FinalAggregate,
        [](auto &spec) { spec.groups.push_back(spec.groups[0]); },"FinalAggregate group list",false,states);
    auto seed = test::scan_query_fixture("l",tables.at("l")); seed.relational->relations.clear();
    seed.native_blocks[0] = {}; test::query_outputs(seed,{{"n",integer_expression(42)}});
    reject_changed_computation<p::SingleRegionNode>(seed,{},p::PhysicalNodeKind::SingleRegion,
        [](auto &spec) { spec.reason = p::SingleRegionReason::ClosedEvaluation; spec.closure_reason = "changed";
            spec.semantic_families = {"evaluation_demand"}; },
        "SingleRegion reason");
    reject_changed_computation<p::SingleRegionNode>(seed,{},p::PhysicalNodeKind::SingleRegion,
        [](auto &spec) { spec.semantic_families.push_back("changed"); },"SingleRegion closure semantics");
    reject_changed_computation<p::SingleRegionNode>(seed,{},p::PhysicalNodeKind::SingleRegion,
        [](auto &spec) { ++spec.computation.region.value; },"SingleRegion computation",true);
    NativeQueryInput input; input.alias = "v"; input.schema = {{1,"n",{TypeKind::BigInt},true}};
    input.kind = NativeQueryInputKind::Values;
    input.rows = {{integer_expression(1)},{integer_expression(1)},{integer_expression(2)}};
    auto values = seed; values.native_blocks[0].inputs = {input};
    values.native_blocks[0].joins = {{1,0,0,NativeJoinKind::Inner,{}}}; values.native_blocks[0].join_root = 1;
    test::query_outputs(values,{{"n",bind_column(1,"v",input.schema,"n")}});
    reject_changed_computation<p::ValuesNode>(values,{},p::PhysicalNodeKind::Values,
        [](auto &spec) { ++spec.template_rows; },"VALUES template row count");
    reject_changed_computation<p::ValuesNode>(values,{},p::PhysicalNodeKind::Values,
        [](auto &spec) { ++spec.expression.region.value; },"VALUES computation region",true);
    auto generator = values;  auto &series = generator.native_blocks[0].inputs[0];
    series.kind = NativeQueryInputKind::IntegerSeries; series.rows.clear(); series.schema[0].nullable = false;
    test::query_outputs(generator,{{"n",bind_column(1,"v",series.schema,"n")}});
    generator.native_blocks[0].output_schema[0].nullable = true;
    series.generator = NativeQueryGenerator{{TypeKind::BigInt},integer_expression(1),integer_expression(3),integer_expression(1),false};
    reject_changed_computation<p::GeneratorNode>(generator,{},p::PhysicalNodeKind::Generator,
        [](auto &spec) { spec.function = "range"; },"Generator function");
    reject_changed_computation<p::GeneratorNode>(generator,{},p::PhysicalNodeKind::Generator,
        [](auto &spec) { ++spec.parameters.region.value; },"Generator parameters",true);
    reject_changed_computation<p::GeneratorNode>(generator,{},p::PhysicalNodeKind::Generator,
        [](auto &spec) { spec.inclusive_end = !spec.inclusive_end; },"Generator endpoint");
    reject_changed_computation<p::GeneratorNode>(generator,{},p::PhysicalNodeKind::Generator,
        [](auto &spec) { spec.result_type = duckdb::LogicalType::DOUBLE; },"Generator result type");
    reject_changed_computation<p::GeneratorNode>(generator,{},p::PhysicalNodeKind::Generator,
        [](auto &spec, const p::NodeDescription &description) { spec.ordinality = description.outputs[0].columns[0].value; },
        "Generator ordinality");
    for (const auto &query : {join,single,aggregate,seed,values,generator}) {
        auto build = build_native_physical_query(query,tables);
        auto prepared = p::prepare_physical_plan(std::move(build.plan));
        auto partitions = p::lower_physical_partitions(prepared);
        p::lower_physical_stages(prepared,partitions,[&](const p::FragmentRequest &request) {
            if (request.kind == p::PhysicalNodeKind::HashPartitionedJoin || request.kind == p::PhysicalNodeKind::SingleJoin ||
                request.kind == p::PhysicalNodeKind::CompleteAggregate || request.kind == p::PhysicalNodeKind::SingleRegion ||
                request.kind == p::PhysicalNodeKind::Values || request.kind == p::PhysicalNodeKind::Generator) {
                auto forged = request; forged.selected_node.reset(); bool rejected = false;
                try { encode_native_region(*build.session,forged); } catch (const p::InvalidPhysicalPlan &) { rejected = true; }
                check(rejected,"computation accepted a missing selected snapshot");
            }
            if (request.kind == p::PhysicalNodeKind::Values || request.kind == p::PhysicalNodeKind::Generator) {
                bool rejected = false;
                try {
                    if (request.kind == p::PhysicalNodeKind::Values) {
                        auto spec = dynamic_cast<const p::ValuesNode &>(*request.selected_node).parameters();
                        spec.seed = spec.seed == p::SeedMode::Independent ? p::SeedMode::PerSeedRow : p::SeedMode::Independent;
                        p::ValuesNode forged(request.node,spec);
                    } else {
                        auto spec = dynamic_cast<const p::GeneratorNode &>(*request.selected_node).parameters();
                        spec.seed = spec.seed == p::SeedMode::Independent ? p::SeedMode::PerSeedRow : p::SeedMode::Independent;
                        p::GeneratorNode forged(request.node,spec);
                    }
                } catch (const p::InvalidPhysicalPlan &) { rejected = true; }
                check(rejected,"seed mode changed without its input domain");
            }
            return encode_native_region(*build.session,request);
        });
    }
}
void verify_local_computation_contracts(const TableCatalog &tables) {
    namespace p = lemo::physical;
    auto query = test::scan_query_fixture("l",tables.at("l"));
    query.native_blocks[0].filter = comparison_expression(">",test::query_column(query,1,"v"),integer_expression(5));
    test::query_outputs(query,{{"computed",arithmetic_expression(ExpressionKind::Add,
        test::query_column(query,1,"v"),integer_expression(1))},{"k",test::query_column(query,1,"k")}});
    reject_changed_computation<p::PartitionLocalNode>(query,tables,p::PhysicalNodeKind::PartitionLocal,
        [](auto &spec) { spec.steps[0].kind = spec.steps[0].kind == p::LocalStepKind::Filter ?
            p::LocalStepKind::Project : p::LocalStepKind::Filter; },"local step kind");
    reject_changed_computation<p::PartitionLocalNode>(query,tables,p::PhysicalNodeKind::PartitionLocal,
        [](auto &spec) { spec.steps.push_back(spec.steps[0]); },"local step count");
    reject_changed_computation<p::PartitionLocalNode>(query,tables,p::PhysicalNodeKind::PartitionLocal,
        [](auto &spec) { ++spec.steps[0].computation.region.value; },"local computation region",true);
    {
        auto build = build_native_physical_query(query, tables);
        const auto prepared = p::prepare_physical_plan(std::move(build.plan));
        const auto &files = tables.at("l").files;
        check(files.size() == 2 && files.front() != files.back(), "source handoff needs two distinct files");
        const auto partitions = p::lower_physical_partitions(prepared, [](const auto &source) {
            auto splits = p::fixed_source_partitions(source);
            std::swap(splits.at(0).slices, splits.at(1).slices);
            return splits;
        });
        const auto lowered = p::lower_physical_stages(prepared, partitions, [&](const auto &request) {
            return encode_native_region(*build.session, request);
        });
        check(lowered.execution.stages.size() == 1 && lowered.execution.stages.front().tasks.size() == files.size(),
            "Source/Filter/Project did not retain the selected narrow partition domain");
        for (const auto &task : lowered.execution.stages.front().tasks) {
            const auto partition = task.partition_id.value_or(task.id);
            const auto &file = files.at(files.size() - 1 - partition);
            check(task.inputs.size() == 1 && task.inputs.front().uri == "file://" + fs::absolute(file).lexically_normal().string(),
                "EP did not bind the file selected by the Source RDD");
        }
        bool rejected = false;
        try {
            (void)p::lower_physical_partitions(prepared, [](const auto &source) {
                auto splits = p::fixed_source_partitions(source);
                splits.at(1).slices = splits.at(0).slices;
                return splits;
            });
        } catch (const p::InvalidPhysicalPlan &error) {
            rejected = std::string(error.what()).find("occurrence must be read whole exactly once") != std::string::npos;
        }
        check(rejected, "RDD accepted a duplicated source occurrence and a missing occurrence");
    }
    query.native_blocks[0].order = {{test::query_column(query,1,"v"),false,false}};
    PhysicalBuildOptions conservative;conservative.range_sort=false;
    auto build = build_native_physical_query(query,tables,conservative);
    auto prepared = p::prepare_physical_plan(std::move(build.plan));
    auto partitions = p::lower_physical_partitions(prepared);
    bool ordered = false, filter = false, project = false;
    p::lower_physical_stages(prepared,partitions,[&](const p::FragmentRequest &request) {
        if (request.kind == p::PhysicalNodeKind::PartitionLocal) {
            const auto &node = dynamic_cast<const p::PartitionLocalNode &>(*request.selected_node);
            filter = filter || node.parameters().steps[0].kind == p::LocalStepKind::Filter;
            project = project || node.parameters().steps[0].kind == p::LocalStepKind::Project;
            const auto reject = [&](p::FragmentRequest forged) {
                bool rejected = false;
                try { encode_native_region(*build.session,forged); }
                catch (const p::InvalidPhysicalPlan &) { rejected = true; }
                check(rejected,"local computation accepted a changed or missing snapshot");
            };
            auto forged = request; forged.selected_node.reset(); reject(forged);
            if (!node.parameters().input_order.empty()) {
                ordered = true;
                auto spec = node.parameters(); spec.input_order[0].descending = !spec.input_order[0].descending;
                forged = request;
                forged.selected_node = std::make_shared<const p::PartitionLocalNode>(node.description(),std::move(spec));
                reject(forged);
                spec = node.parameters(); spec.input_order[0].nulls_first = !spec.input_order[0].nulls_first;
                forged.selected_node = std::make_shared<const p::PartitionLocalNode>(node.description(),std::move(spec));
                reject(forged);
                spec = node.parameters(); spec.input_order.clear(); spec.partitioned_order=false;
                auto description = node.description();
                description.inputs[0].domain = p::ConsumptionDomain::PerPartition;
                forged.selected_node = std::make_shared<const p::PartitionLocalNode>(std::move(description),std::move(spec));
                reject(forged);
            }
        }
        return encode_native_region(*build.session,request);
    });
    check(ordered && filter && project,"local fixture did not retain Filter, Project and declared input order");
}
physical::LoweringResult broadcast_input_plan(const NativeQuery &query, const TableCatalog &tables,
                                               physical::ExchangeMode mode) {
    namespace p = lemo::physical;
    PhysicalBuildOptions options; options.join_strategy = JoinStrategy::BroadcastRight;
    auto build = build_native_physical_query(query,tables,options);
    const p::BroadcastJoinNode *join = nullptr;
    for (const auto &entry : build.plan.plan().nodes())
        if (entry.second->kind() == p::PhysicalNodeKind::BroadcastJoin)
            join = &dynamic_cast<const p::BroadcastJoinNode &>(*entry.second);
    check(join != nullptr,"input-read fixture has no Broadcast Join");
    const auto join_id=join->id();
    auto description = join->description(); auto spec = join->parameters();
    auto probe = std::find_if(description.inputs.begin(),description.inputs.end(),
        [&](const p::InputPort &input) { return input.port == spec.probe_port; });
    const auto producer = probe->producer;
    const auto columns = build.plan.plan().output(producer).columns;
    p::InputPort input; input.port = 0; input.producer = producer; input.columns = columns;
    for (uint32_t i=0;i<columns.size();++i) input.bindings.push_back({i,i,columns[i].value});
    p::NodeDescription exchange{p::NodeId(1000),{input},{{0,p::DatasetId(1000),columns}},{},{}};
    p::ExchangeSpec exchange_spec; exchange_spec.mode = mode;
    if (mode == p::ExchangeMode::Hash) {
        const auto key = spec.join.keys.front().left;
        const auto &column = columns.at(key.ordinal);
        exchange_spec.buckets = 3; exchange_spec.keys = {key};
        exchange_spec.hash = p::HashContract{"v2.0.0","duckdb_hash","unsigned_hash_modulo",{column.type},{column.comparison}};
    }
    build.plan.add_node(std::make_unique<p::ExchangeNode>(exchange,exchange_spec));
    probe->producer = {exchange.id,0};
    for (auto &key : spec.join.keys) {
        if (key.left.output == producer) key.left.output = probe->producer;
        if (key.right.output == producer) key.right.output = probe->producer;
    }
    std::vector<p::PhysicalNodePtr> replacements;
    replacements.push_back(std::make_unique<p::BroadcastJoinNode>(description,spec));
    build.plan.replace_nodes(std::move(replacements));
    auto prepared = p::prepare_physical_plan(std::move(build.plan));
    auto partitioned = p::lower_physical_partitions(prepared);
    const p::OutputRef ref{join_id,0};
    // Probe domain remains exactly the already selected Exchange domain.
    const auto &consumer = partitioned.output(ref);
    check(consumer.partitions == partitioned.output(probe->producer).partitions,
        "Broadcast probe domain changed");
    for (auto partition : consumer.partitions) {
        const auto reads = partitioned.reads(ref,spec.probe_port,partition);
        check(reads.size()==1 && reads.front().partition==partition && !reads.front().bucket,
            "Broadcast probe dependency changed its logical partition");
        const auto replicated = partitioned.reads(ref,spec.build_port,partition);
        check(replicated.size()==1 && replicated.front().partition==0,
            "Broadcast build dependency lost its complete domain");
    }
    return p::lower_physical_stages(prepared,partitioned,[&](const p::FragmentRequest &request) {
        if (request.kind == p::PhysicalNodeKind::BroadcastJoin) {
            const auto &node = dynamic_cast<const p::BroadcastJoinNode &>(*request.selected_node);
            auto description = node.description(); auto spec = node.parameters();
            std::swap(spec.build_port,spec.probe_port);
            for (auto &input : description.inputs)
                input.domain = input.port == spec.build_port ? p::ConsumptionDomain::ReplicatedBuild : p::ConsumptionDomain::PerPartition;
            auto forged = request;
            forged.selected_node = std::make_shared<const p::BroadcastJoinNode>(std::move(description),std::move(spec));
            bool rejected = false;
            try { encode_native_region(*build.session,forged); } catch (const p::InvalidPhysicalPlan &) { rejected = true; }
            check(rejected,"Broadcast roles changed while reusing the original predicate region");
        }
        return encode_native_region(*build.session,request);
    });
}
void verify_input_read_contracts(const NativeQuery &query, const TableCatalog &tables) {
    namespace p = lemo::physical;
    for (const auto mode : {p::ExchangeMode::Hash,p::ExchangeMode::Gather,p::ExchangeMode::Broadcast}) {
        auto lowered = broadcast_input_plan(query,tables,mode);
        lowered.execution = expand_native_execution_regions_for_validation(lowered.execution);
        const auto found = std::find_if(lowered.execution.stages.begin(),lowered.execution.stages.end(),
            [](const PlanStage &stage) { return stage.native_fragment->partitioning.scope==NativePartitionScope::BroadcastJoin; });
        check(found != lowered.execution.stages.end(),"input-read fixture lost Join Stage");
        const auto probe_port = found->native_fragment->partitioning.broadcast->probe_port;
        const auto expected = mode==p::ExchangeMode::Hash ? PartitionReadKind::Shuffle :
            mode==p::ExchangeMode::Gather ? PartitionReadKind::Gather : PartitionReadKind::Broadcast;
        for (const auto &task : found->tasks) {
            const auto read = std::find_if(task.input_ports.begin(),task.input_ports.end(),
                [&](const PlanInputPort &port) { return port.port==probe_port; });
            check(read!=task.input_ports.end() && read->kind==expected && read->exchange,
                "Stage changed selected probe read kind");
        }
        auto reject = [&](auto mutate, const char *label) {
            auto forged = lowered.execution;
            auto &stage = *std::find_if(forged.stages.begin(),forged.stages.end(),
                [&](const PlanStage &stage) { return stage.id==found->id; });
            mutate(stage);
            bool rejected=false;try { validate_plan(forged); } catch(const std::exception &) { rejected=true; }
            check(rejected,label);
        };
        reject([&](auto &stage) {
            auto &task=stage.tasks.front();
            auto &port=*std::find_if(task.input_ports.begin(),task.input_ports.end(),
                [&](const PlanInputPort &port) { return port.port==probe_port; });
            port.inputs.pop_back();
        },"incomplete probe coverage accepted");
        reject([&](auto &stage) {
            auto &task=stage.tasks.front();
            auto &port=*std::find_if(task.input_ports.begin(),task.input_ports.end(),
                [&](const PlanInputPort &port) { return port.port==probe_port; });
            port.inputs.push_back(port.inputs.front());
        },"duplicate probe block accepted");
        reject([&](auto &stage) {
            auto &task=stage.tasks.front();
            auto &port=*std::find_if(task.input_ports.begin(),task.input_ports.end(),
                [&](const PlanInputPort &port) { return port.port==probe_port; });
            port.kind=mode==p::ExchangeMode::Hash ? PartitionReadKind::Gather : PartitionReadKind::Shuffle;
        },"probe read kind differs from selected Exchange accepted");
    }
}
void verify_zero_column_row_domains() {
    namespace d=duckdb;
    d::DuckDB database(nullptr);d::Connection connection(database);
    for (size_t count : {size_t(0),size_t(1),size_t(3),size_t(2050)}) {
        d::unique_ptr<d::LogicalOperator> root;
        detail::RowWitnesses witnesses;
        connection.context->RunFunctionInTransaction([&] {
            auto binder=d::Binder::CreateBinder(*connection.context);
            d::vector<d::vector<d::unique_ptr<d::Expression>>> tuples(count);
            auto values=d::make_uniq<d::LogicalExpressionGet>(binder->GenerateTableIndex(),
                d::vector<d::LogicalType>{},std::move(tuples));
            values->children.push_back(d::make_uniq<d::LogicalDummyScan>(binder->GenerateTableIndex()));
            auto projection=d::make_uniq<d::LogicalProjection>(binder->GenerateTableIndex(),
                d::vector<d::unique_ptr<d::Expression>>{});
            projection->children.push_back(std::move(values));root=std::move(projection);root->ResolveOperatorTypes();
            check(root->types.empty(),"fixture is not zero-column");
            detail::retain_row_domains(root,*binder,witnesses);
            check(root->types.size()==1 && witnesses.count(root->GetColumnBindings()[0]),"zero-column witness missing");
        });
        auto result=connection.Query(d::make_uniq<d::LogicalPlanStatement>(std::move(root)));
        if(result->HasError()) throw std::runtime_error(result->GetError());
        check(result->RowCount()==count,"zero-column carrier changed original row cardinality");
    }
    for (int mode=0;mode<4;++mode) {
        d::unique_ptr<d::LogicalOperator> root;
        detail::RowWitnesses witnesses;
        connection.context->RunFunctionInTransaction([&] {
            auto binder=d::Binder::CreateBinder(*connection.context);
            const auto values=[&](size_t count) -> d::unique_ptr<d::LogicalOperator> {
                d::vector<d::vector<d::unique_ptr<d::Expression>>> tuples(count);
                auto value=d::make_uniq<d::LogicalExpressionGet>(binder->GenerateTableIndex(),d::vector<d::LogicalType>{},std::move(tuples));
                value->children.push_back(d::make_uniq<d::LogicalDummyScan>(binder->GenerateTableIndex()));return std::move(value);
            };
            if(mode<3) {
                const auto kind=mode==0?d::LogicalOperatorType::LOGICAL_UNION:
                    mode==1?d::LogicalOperatorType::LOGICAL_INTERSECT:d::LogicalOperatorType::LOGICAL_EXCEPT;
                root=d::make_uniq<d::LogicalSetOperation>(binder->GenerateTableIndex(),0,values(3),values(2),kind,true);
            } else {
                auto join=d::make_uniq<d::LogicalComparisonJoin>(d::JoinType::OUTER);
                d::JoinCondition condition(d::make_uniq<d::BoundConstantExpression>(d::Value::BIGINT(1)),
                    d::make_uniq<d::BoundConstantExpression>(d::Value::BIGINT(2)),d::ExpressionType::COMPARE_EQUAL);
                join->conditions.push_back(std::move(condition));join->children.push_back(values(3));join->children.push_back(values(2));
                root=std::move(join);
            }
            root->ResolveOperatorTypes();detail::retain_row_domains(root,*binder,witnesses);
            check(root->types.size()==1,"zero-tuple result was not canonicalized");
        });
        auto result=connection.Query(d::make_uniq<d::LogicalPlanStatement>(std::move(root)));
        if(result->HasError())throw std::runtime_error(result->GetError());
        check(result->RowCount()==(mode==0||mode==3?5u:mode==1?2u:1u),"zero-tuple set/join changed multiplicity");
    }
    d::unique_ptr<d::LogicalOperator> empty;
    detail::RowWitnesses witnesses;
    connection.context->RunFunctionInTransaction([&] {
        auto binder=d::Binder::CreateBinder(*connection.context);
        empty=d::make_uniq<d::LogicalEmptyResult>(d::vector<d::LogicalType>{},d::vector<d::ColumnBinding>{});
        detail::retain_row_domains(empty,*binder,witnesses);
        check(empty->type==d::LogicalOperatorType::LOGICAL_EMPTY_RESULT && empty->types.size()==1,
            "typed empty was changed to a seed");
    });
    auto result=connection.Query(d::make_uniq<d::LogicalPlanStatement>(std::move(empty)));
    if(result->HasError()) throw std::runtime_error(result->GetError());check(result->RowCount()==0,"typed empty produced a seed row");
}
void verify_seed_contracts(const TableCatalog &tables) {
    namespace p=lemo::physical;
    auto query=test::scan_query_fixture("l",tables.at("l"));
    query.relational->relations.clear();auto &block=query.native_blocks[0];
    block.inputs.clear();block.joins.clear();block.join_root=0;
    test::query_outputs(query,{{"value",integer_expression(42)}});
    auto build=build_native_physical_query(query,{});
    const p::SingleRegionNode *seed=nullptr;
    for (const auto &entry:build.plan.plan().nodes())
        if(entry.second->kind()==p::PhysicalNodeKind::SingleRegion) seed=&dynamic_cast<const p::SingleRegionNode &>(*entry.second);
    check(seed && seed->outputs()[0].columns[0].role==p::ValueRole::RowWitness,"DummyScan was treated as a business column");
    const p::OutputRef seed_ref{seed->id(),0};
    auto contract=build.plan.plan().result();auto forged=contract;
    forged.root=seed_ref;forged.columns=seed->outputs()[0].columns;forged.bindings={{0,0,forged.columns[0].value}};
    build.plan.set_result(forged);bool rejected=false;
    try {build.plan.plan().validate();}catch(const p::InvalidPhysicalPlan &){rejected=true;}
    check(rejected,"row witness was exposed publicly");build.plan.set_result(contract);
    auto prepared=p::prepare_physical_plan(std::move(build.plan));auto partitioned=p::lower_physical_partitions(prepared);
    check(partitioned.output(seed_ref).partitions==std::vector<uint32_t>{0},"independent seed has multiple domains");
    for (const auto domain: {std::vector<uint32_t>{1},std::vector<uint32_t>{0,1}}) {
        auto forged=partitioned.graph();forged.rdds.at(forged.outputs.at(seed_ref)).partitions=domain;
        bool rejected=false;try{p::validate_physical_rdd_graph(prepared,forged);}catch(const p::InvalidPhysicalPlan &){rejected=true;}
        check(rejected,"independent seed domain tampering accepted");
    }
    const auto lowered=p::lower_physical_stages(prepared,partitioned,[&](const p::FragmentRequest &request){
        return encode_native_region(*build.session,request);
    });
    for (const auto &stage:lowered.execution.stages)
        if(stage.native_fragment->sources.empty())
            check(stage.tasks.size()==1 && stage.tasks[0].input_ports.empty(),"source-free evaluation was replicated");
    NativeQuery scalar;scalar.relational=LogicalPlan{};
    Schema schema={{1,"n",{TypeKind::BigInt},true}};
    NativeQueryBlock inner;inner.parent=2;
    NativeQueryInput values;values.alias="v";values.schema=schema;values.kind=NativeQueryInputKind::Values;
    values.rows={{integer_expression(1)},{integer_expression(2)}};
    inner.inputs={values};inner.joins={{1,0,0,NativeJoinKind::Inner,{}}};inner.join_root=1;
    inner.projections={{"n",bind_column(1,"v",schema,"n")}};inner.output_schema=schema;
    NativeQueryBlock outer;outer.subqueries={{NativeQuerySubqueryKind::Scalar,1,{}}};outer.output_schema=schema;
    BoundExpression reference{ExpressionKind::Scalar,{TypeKind::BigInt},true};reference.name="__lemo_native_subquery";reference.integer=1;
    outer.projections={{"n",std::make_shared<const BoundExpression>(reference)}};
    scalar.native_blocks={inner,outer};scalar.native_root=2;
    auto closed=build_native_physical_query(scalar,{});
    auto complete=p::prepare_physical_plan(std::move(closed.plan));auto partitions=p::lower_physical_partitions(complete);
    bool checked=false;
    p::lower_physical_stages(complete,partitions,[&](const p::FragmentRequest &request){
        if(request.kind==p::PhysicalNodeKind::ClosedSubquery) {
            const auto &node=dynamic_cast<const p::ClosedSubqueryNode &>(*request.selected_node);
            check(node.parameters().independent_evaluation && request.inputs.empty(),"source-free closed body has no owned seed");
            auto forged=request;forged.selected_node.reset();bool rejected=false;
            try{encode_native_region(*closed.session,forged);}catch(const p::InvalidPhysicalPlan &){rejected=true;}
            check(rejected,"source-free closed body accepted missing seed snapshot");checked=true;
        }
        return encode_native_region(*closed.session,request);
    });
    check(checked,"source-free scalar cardinality closure was not exercised");
}
void verify_expression_key_contracts(const TableCatalog &tables) {
    namespace p=lemo::physical;
    for (auto kind:{NativeJoinKind::Inner,NativeJoinKind::Left,NativeJoinKind::Full}) {
        auto joined=test::join_query_fixture(tables,"l","r",kind);
        const auto coalesce=[&](uint32_t relation) {
            const auto column=test::query_column(joined,relation,"k");
            return std::make_shared<const BoundExpression>(BoundExpression{
                ExpressionKind::Coalesce,column->type,false,0,0,{},{},0,{column,integer_expression(0)}});
        };
        const auto left=coalesce(1),right=coalesce(2);
        joined.native_blocks[0].joins.back().condition=test::join_key_fixture(left,right);
        auto native=build_native_physical_query(joined,tables);
        bool found=false;
        for(const auto &entry:native.plan.plan().nodes()) {
            if(entry.second->kind()!=p::PhysicalNodeKind::HashPartitionedJoin) continue;
            const auto &node=dynamic_cast<const p::HashPartitionedJoinNode &>(*entry.second);
            check(node.parameters().keys.size()==1,"computed Join lost its equality key");
            const auto &key=node.parameters().keys.front();
            check(key.left.ordinal>0 && key.right.ordinal>0,"computed Join keys were not materialized");
            found=true;
        }
        check(found,"safe computed Join fell back to complete inputs");
        check(native.plan.plan().result().columns.size()==joined.native_blocks[0].output_schema.size(),
              "computed Join keys escaped public result");
        auto prepared=p::prepare_physical_plan(std::move(native.plan));
        auto partitioned=p::lower_physical_partitions(prepared);
        bool checked=false;
        p::lower_physical_stages(prepared,partitioned,[&](const p::FragmentRequest &request) {
            if(request.kind==p::PhysicalNodeKind::HashPartitionedJoin) {
                auto forged=request;forged.inputs[0].bindings.clear();
                bool rejected=false;try { encode_native_region(*native.session,forged); }
                catch(const p::InvalidPhysicalPlan &) { rejected=true; }
                check(rejected,"computed Join accepted missing key bindings");checked=true;
            }
            return encode_native_region(*native.session,request);
        });
        check(checked,"computed Join key proof was not exercised");
    }

    auto query=test::scan_query_fixture("l",tables.at("l"));
    const auto computed=arithmetic_expression(ExpressionKind::Add,test::query_column(query,1,"k"),integer_expression(1));
    NativeQueryWindow call;call.function="count_star";call.type={TypeKind::BigInt};
    call.partitions={computed};call.order={{arithmetic_expression(ExpressionKind::Multiply,
        test::query_column(query,1,"v"),integer_expression(2)),true,false}};
    query.native_blocks[0].windows={call};
    BoundExpression reference{ExpressionKind::Scalar,call.type,true};
    reference.name="__lemo_native_window";reference.integer=1;
    test::query_outputs(query,{{"k",test::query_column(query,1,"k")},{"n",std::make_shared<const BoundExpression>(reference)}});
    PhysicalBuildOptions window_options;window_options.buckets=3;
    auto build=build_native_physical_query(query,tables,window_options);
    const p::WindowNode *window=nullptr;
    for (const auto &entry:build.plan.plan().nodes())
        if(entry.second->kind()==p::PhysicalNodeKind::Window) window=&dynamic_cast<const p::WindowNode &>(*entry.second);
    check(window && window->inputs()[0].columns.size()>=4,"computed Window keys were not materialized");
    const auto &input=window->inputs()[0];const auto &spec=window->parameters();
    check(spec.hash && spec.buckets==3 && window->required_inputs().front().distribution.kind==p::DistributionKind::Clustered,
        "partitioned Window still requires Single input");
    check(window->required_inputs().front().ordering.empty(),"native Window sorting was duplicated outside its kernel");
    check(spec.partition_keys.size()==1 && spec.order.size()==1 &&
        spec.partition_keys[0].value!=spec.order[0].value.value,"independent key occurrences were merged");
    auto invalid=spec;invalid.partition_keys[0].ordinal=static_cast<uint32_t>(input.columns.size());
    bool rejected=false;
    try { p::WindowNode forged(window->description(),invalid); }
    catch(const p::InvalidPhysicalPlan &) { rejected=true; }
    check(rejected,"computed key outside materialized input accepted");
    const auto &result=build.plan.plan().result();
    check(result.columns.size()==2 && result.columns[0].name=="k" && result.columns[1].name=="n",
        "internal computed keys escaped public result");
    auto prepared=p::prepare_physical_plan(std::move(build.plan));
    auto partitioned=p::lower_physical_partitions(prepared);
    bool checked=false;
    const auto lowered=p::lower_physical_stages(prepared,partitioned,[&](const p::FragmentRequest &request) {
        if(request.kind==p::PhysicalNodeKind::Window) {
            auto missing=request;missing.partition_keys.clear();
            bool key_rejected=false;try { encode_native_region(*build.session,missing); }
            catch(const p::InvalidPhysicalPlan &) { key_rejected=true; }
            check(key_rejected,"encoder accepted missing Window partition key");
            auto forged=request;forged.inputs[0].bindings.pop_back();
            bool rejected=false;try { encode_native_region(*build.session,forged); }
            catch(const p::InvalidPhysicalPlan &) { rejected=true; }
            check(rejected,"encoder accepted missing computed-key binding");checked=true;
        }
        return encode_native_region(*build.session,request);
    });
    check(checked,"computed Window key encoder not exercised");
    bool distributed=false;
    for(const auto &stage:lowered.execution.stages) {
        if(!stage.native_fragment) continue;
        const auto has_window=[](const NativeTaskFragment &fragment) {
            if(!is_native_region(fragment)) return fragment.partitioning.scope==NativePartitionScope::HashWindow;
            const auto region=decode_native_region(fragment);
            return std::any_of(region.nodes.begin(),region.nodes.end(),[](const auto &node) {
                return node.fragment.partitioning.scope==NativePartitionScope::HashWindow;
            });
        };
        if(!has_window(*stage.native_fragment)) continue;
        check(stage.tasks.size()==3,"partitioned Window did not produce one task per bucket");
        auto missing=lowered.execution;
        auto target=std::find_if(missing.stages.begin(),missing.stages.end(),[&](const auto &item){return item.id==stage.id;});
        target->tasks.pop_back();
        bool rejected=false;try { validate_plan(missing); }catch(const std::exception &) { rejected=true; }
        check(rejected,"partitioned Window accepted incomplete bucket coverage");
        distributed=true;
    }
    check(distributed,"partitioned Window did not retain its native HashWindow proof");
    auto duplicate_partitions=query;
    auto duplicate_call=call;duplicate_call.function="row_number";duplicate_call.partitions.push_back(computed);
    duplicate_partitions.native_blocks[0].windows.push_back(duplicate_call);
    auto second_reference=reference;second_reference.integer=2;
    test::query_outputs(duplicate_partitions,{{"k",test::query_column(query,1,"k")},
        {"n",std::make_shared<const BoundExpression>(reference)},
        {"n2",std::make_shared<const BoundExpression>(second_reference)}});
    auto ranged=query;
    ranged.native_blocks[0].windows[0].frame_unit=NativeWindowFrameUnit::Range;
    ranged.native_blocks[0].windows[0].start=NativeWindowBoundary::Preceding;
    ranged.native_blocks[0].windows[0].start_expression=integer_expression(2);
    auto scan=test::scan_query_fixture("l",tables.at("l"));
    auto grouped=aggregate_query(tables.at("l"),true);
    grouped.native_blocks[0].groups={computed};
    test::query_outputs(grouped,{{"bucket",computed},{"total",test::aggregate_reference({TypeKind::Double},1)}});
    auto sorted=scan;sorted.native_blocks[0].order={{computed,false,true}};
    auto distinct=scan;distinct.native_blocks[0].distinct_on={computed};
    distinct.native_blocks[0].order={{computed,false,true},{test::query_column(scan,1,"v"),true,false}};
    for (auto entry:std::vector<std::pair<NativeQuery,p::PhysicalNodeKind>>{
            {grouped,p::PhysicalNodeKind::PartialAggregate},{sorted,p::PhysicalNodeKind::Sort},
            {distinct,p::PhysicalNodeKind::OrderedDistinct},{ranged,p::PhysicalNodeKind::Window},
            {duplicate_partitions,p::PhysicalNodeKind::Window}}) {
        auto native=build_native_physical_query(entry.first,tables);
        check(native.plan.plan().result().columns.size()==entry.first.native_blocks.at(entry.first.native_root-1).output_schema.size(),"key construction changed public width");
        auto prepared=p::prepare_physical_plan(std::move(native.plan));
        auto partitioned=p::lower_physical_partitions(prepared);
        bool checked=false;
        p::lower_physical_stages(prepared,partitioned,[&](const p::FragmentRequest &request) {
            if(request.kind==entry.second) {
                auto forged=request;forged.inputs[0].bindings.clear();
                bool rejected=false;try { encode_native_region(*native.session,forged); }
                catch(const p::InvalidPhysicalPlan &) { rejected=true; }
                check(rejected,"computed-key consumer accepted missing bindings");checked=true;
            }
            return encode_native_region(*native.session,request);
        });
        check(checked,"computed-key contract consumer not exercised");
    }

}
void verify_frozen_computation_contracts(const TableCatalog &tables) {
    namespace p = lemo::physical;
    auto sort = test::scan_query_fixture("l",tables.at("l"));
    sort.native_blocks[0].order = {{test::query_column(sort,1,"v"),false,false}};
    reject_changed_computation<p::SortNode>(sort,tables,p::PhysicalNodeKind::Sort,
        [](auto &spec) { spec.keys[0].descending = !spec.keys[0].descending; },"Sort direction");
    reject_changed_computation<p::SortNode>(sort,tables,p::PhysicalNodeKind::Sort,
        [](auto &spec) { spec.keys[0].nulls_first = !spec.keys[0].nulls_first; },"Sort null order");
    reject_changed_computation<p::SortNode>(sort,tables,p::PhysicalNodeKind::Sort,
        [](auto &spec) { spec.scope = spec.scope == p::OrderScope::Global ?
            p::OrderScope::PartitionLocal : p::OrderScope::Global; },"Sort scope");
    reject_changed_computation<p::SortNode>(sort,tables,p::PhysicalNodeKind::Sort,
        [](auto &spec, const p::NodeDescription &description) {
            const auto &input = description.inputs.front();
            for (uint32_t i = 0; i < input.columns.size(); ++i) {
                const auto &column = input.columns[i];
                if (column.value == spec.keys[0].value.value) continue;
                spec.keys[0].value = {input.producer,i,column.value};
                spec.keys[0].comparison = column.comparison;
                return;
            }
            throw std::runtime_error("Sort fixture has no alternate key");
        },"Sort key");
    auto limit = test::scan_query_fixture("l",tables.at("l"));
    limit.native_blocks[0].has_slice = true;
    limit.native_blocks[0].limit = 2;
    limit.native_blocks[0].offset = 1;
    reject_changed_computation<p::LimitNode>(limit,tables,p::PhysicalNodeKind::Limit,
        [](auto &spec) { ++*spec.limit; },"Limit count");
    auto offset_only=limit; offset_only.native_blocks[0].limit.reset();
    reject_changed_computation<p::OffsetNode>(offset_only,tables,p::PhysicalNodeKind::Offset,
        [](auto &spec) { ++spec.offset; },"Offset bound");
    reject_changed_computation<p::OffsetNode>(offset_only,tables,p::PhysicalNodeKind::Offset,
        [](auto &spec) { spec.role=static_cast<p::OffsetPhase>(99); },"Offset phase",true,{},"invalid Offset phase");
    reject_changed_computation<p::OffsetNode>(offset_only,tables,p::PhysicalNodeKind::Offset,
        [](auto &spec) { ++spec.computation.region.value; },"Offset region",true);
    reject_changed_computation<p::LimitNode>(limit,tables,p::PhysicalNodeKind::Limit,
        [](auto &spec, const p::NodeDescription &description) {
            const auto &input = description.inputs.front();
            const auto &column = input.columns.front();
            spec.required_order = {{{input.producer,0,column.value},false,false,column.comparison}};
        },"Limit required ordering");
    auto window = test::scan_query_fixture("l",tables.at("l"));
    NativeQueryWindow call;
    call.function = "count_star";
    call.type = {TypeKind::BigInt};
    call.partitions = {test::query_column(window,1,"k")};
    call.order = {{test::query_column(window,1,"v"),false,false}};
    call.start = NativeWindowBoundary::Preceding;
    call.start_offset = 1;
    window.native_blocks[0].windows = {call};
    BoundExpression reference{ExpressionKind::Scalar,call.type,true};
    reference.name = "__lemo_native_window"; reference.integer = 1;
    test::query_outputs(window,{{"k",test::query_column(window,1,"k")},
        {"n",std::make_shared<const BoundExpression>(reference)}});
    reject_changed_computation<p::WindowNode>(window,tables,p::PhysicalNodeKind::Window,
        [](auto &spec) { spec.order[0].descending = true; },"Window ordering");
    reject_changed_computation<p::WindowNode>(window,tables,p::PhysicalNodeKind::Window,
        [](auto &spec) { spec.partition_keys.clear(); },"Window partition keys",true,{},"partitioned Window has no partition key");
    reject_changed_computation<p::WindowNode>(window,tables,p::PhysicalNodeKind::Window,
        [](auto &spec) { ++spec.buckets; },"Window bucket count");
    reject_changed_computation<p::WindowNode>(window,tables,p::PhysicalNodeKind::Window,
        [](auto &spec) { spec.hash.reset(); },"Window Hash contract",true,{},"Single Window has multiple buckets");
    reject_changed_computation<p::WindowNode>(window,tables,p::PhysicalNodeKind::Window,
        [](auto &spec) { spec.exclusion = p::FrameExclusion::CurrentRow; },"Window exclusion");
    reject_changed_computation<p::WindowNode>(window,tables,p::PhysicalNodeKind::Window,
        [](auto &spec) { spec.mode = p::WindowFrameMode::Groups; },"Window frame mode");
    reject_changed_computation<p::WindowNode>(window,tables,p::PhysicalNodeKind::Window,
        [](auto &spec) { spec.end.kind = p::FrameBoundary::UnboundedFollowing; },"Window frame bound");
    reject_changed_computation<p::WindowNode>(window,tables,p::PhysicalNodeKind::Window,
        [](auto &spec) { ++spec.functions.region.value; },"Window function region",true);
    reject_changed_computation<p::WindowNode>(window,tables,p::PhysicalNodeKind::Window,
        [](auto &spec) { ++spec.start.offset->region.value; },"Window offset region",true);

    auto distinct = test::scan_query_fixture("l",tables.at("l"));
    distinct.native_blocks[0].distinct = true;
    const auto complete_distinct_tuple=[](const auto &spec) {
        check(spec.hash && spec.keys.size()>1 && spec.hash->key_types.size()==spec.keys.size() &&
              spec.hash->comparisons.size()==spec.keys.size(),"Distinct mutation fixture lost its complete Hash tuple");
    };
    reject_changed_computation<p::DistinctNode>(distinct,tables,p::PhysicalNodeKind::Distinct,
        [&](auto &spec) { complete_distinct_tuple(spec);spec.keys.pop_back(); },
        "Distinct routing width",true,{},"Distinct routing tuple width");
    reject_changed_computation<p::DistinctNode>(distinct,tables,p::PhysicalNodeKind::Distinct,
        [&](auto &spec) {
            complete_distinct_tuple(spec);
            // Keep the selected node structurally valid so this mutation
            // reaches the frozen-computation fence rather than the width guard.
            spec.keys.pop_back();spec.hash->key_types.pop_back();spec.hash->comparisons.pop_back();
        },"Distinct key set");
    auto ordered_distinct = test::scan_query_fixture("l",tables.at("l"));
    ordered_distinct.native_blocks[0].distinct_on = {test::query_column(ordered_distinct,1,"k")};
    ordered_distinct.native_blocks[0].order = {{test::query_column(ordered_distinct,1,"k"),false,false},
        {test::query_column(ordered_distinct,1,"v"),true,false}};
    reject_changed_computation<p::OrderedDistinctNode>(ordered_distinct,tables,p::PhysicalNodeKind::OrderedDistinct,
        [](auto &spec) { spec.selection_order.back().descending = !spec.selection_order.back().descending; },
        "OrderedDistinct selection direction");
    reject_changed_computation<p::OrderedDistinctNode>(ordered_distinct,tables,p::PhysicalNodeKind::OrderedDistinct,
        [](auto &spec) { spec.selection_order.back().nulls_first = !spec.selection_order.back().nulls_first; },
        "OrderedDistinct NULL selection");
    reject_changed_computation<p::OrderedDistinctNode>(ordered_distinct,tables,p::PhysicalNodeKind::OrderedDistinct,
        [](auto &spec, const p::NodeDescription &description) {
            const auto &input = description.inputs.front();
            spec.keys = {{input.producer,1,input.columns[1].value}};
        },"OrderedDistinct key");
    reject_changed_computation<p::OrderedDistinctNode>(ordered_distinct,tables,p::PhysicalNodeKind::OrderedDistinct,
        [](auto &spec) { ++spec.buckets; },"OrderedDistinct bucket domain");
    reject_changed_computation<p::OrderedDistinctNode>(ordered_distinct,tables,p::PhysicalNodeKind::OrderedDistinct,
        [](auto &spec) { spec.hash->algorithm="changed"; },"OrderedDistinct hash contract");
    auto set = test::scan_query_fixture("l",tables.at("l"));
    NativeQueryBlock operation;
    operation.kind = NativeQueryKind::IntersectAll; operation.left = 1; operation.right = 2;
    operation.output_schema = set.native_blocks[0].output_schema;
    set.native_blocks = {set.native_blocks[0],set.native_blocks[0],operation}; set.native_root = 3;
    reject_changed_computation<p::SetOperationNode>(set,tables,p::PhysicalNodeKind::SetOperation,
        [](auto &spec) { spec.mode = p::SetMode::Except; },"SetOperation mode");
    reject_changed_computation<p::SetOperationNode>(set,tables,p::PhysicalNodeKind::SetOperation,
        [](auto &spec) { spec.all = !spec.all; },"SetOperation ALL");
    reject_changed_computation<p::SetOperationNode>(set,tables,p::PhysicalNodeKind::SetOperation,
        [](auto &spec) { ++spec.buckets; },"SetOperation buckets");
    reject_changed_computation<p::SetOperationNode>(set,tables,p::PhysicalNodeKind::SetOperation,
        [](auto &spec) { spec.keys.pop_back(); },"SetOperation routing width",true,{},"Set routing tuple width");
    reject_changed_computation<p::SetOperationNode>(set,tables,p::PhysicalNodeKind::SetOperation,
        [](auto &spec) { spec.hash.reset(); },"SetOperation hash",true,{},"Single Set has distributed keys");
    {
        PhysicalBuildOptions options;options.buckets=3;
        auto native=build_native_physical_query(set,tables,options);
        auto prepared=p::prepare_physical_plan(std::move(native.plan));
        auto partitioned=p::lower_physical_partitions(prepared);
        bool checked=false;
        const auto lowered=p::lower_physical_stages(prepared,partitioned,[&](const p::FragmentRequest &request) {
            if(request.kind==p::PhysicalNodeKind::SetOperation) {
                // The declared Set fixture compares both columns on both
                // input sides; its routing contract is two complete tuples.
                check(request.partition_keys.size()==2*set.native_blocks.front().output_schema.size(),
                    "Set lost a complete physical routing tuple");
                auto missing=request;missing.partition_keys.pop_back();
                bool rejected=false;try { encode_native_region(*native.session,missing); }
                catch(const p::InvalidPhysicalPlan &) { rejected=true; }
                check(rejected,"Set encoder accepted a missing input key");checked=true;
            }
            return encode_native_region(*native.session,request);
        });
        check(checked,"distributed Set boundary was not exercised");
        bool distributed=false;
        for(const auto &stage:lowered.execution.stages) {
            if(!stage.native_fragment)continue;
            bool has_set=stage.native_fragment->partitioning.scope==NativePartitionScope::HashSet;
            if(is_native_region(*stage.native_fragment))for(const auto &node:decode_native_region(*stage.native_fragment).nodes)
                has_set=has_set || node.fragment.partitioning.scope==NativePartitionScope::HashSet;
            if(!has_set)continue;
            check(stage.tasks.size()==3,"Set did not retain all bucket tasks");
            auto missing=lowered.execution;
            auto target=std::find_if(missing.stages.begin(),missing.stages.end(),[&](const auto &node){return node.id==stage.id;});
            target->tasks.front().input_ports.back().inputs.pop_back();
            bool rejected=false;try { validate_plan(missing); }catch(const std::exception &) { rejected=true; }
            check(rejected,"Set accepted incomplete right-side producer coverage");distributed=true;
        }
        check(distributed,"Set did not retain its actual native domain proof");
    }


    for (const auto &query : {sort,limit,window,distinct,ordered_distinct,set}) {
        PhysicalBuildOptions conservative; conservative.range_sort=false;
        auto build = build_native_physical_query(query,tables,conservative);
        std::map<p::NodeId,p::OutputRef> original_inputs;
        for (const auto &entry : build.plan.plan().nodes())
            if (entry.second->kind() == p::PhysicalNodeKind::Sort ||
                entry.second->kind() == p::PhysicalNodeKind::Limit ||
                entry.second->kind() == p::PhysicalNodeKind::Window ||
                entry.second->kind() == p::PhysicalNodeKind::Distinct ||
                entry.second->kind() == p::PhysicalNodeKind::OrderedDistinct ||
                entry.second->kind() == p::PhysicalNodeKind::SetOperation)
                original_inputs.emplace(entry.first,entry.second->inputs().front().producer);
        auto prepared = p::prepare_physical_plan(std::move(build.plan));
        auto partitioned = p::lower_physical_partitions(prepared);
        bool rebound = false, checked = false;
        p::lower_physical_stages(prepared,partitioned,[&](const p::FragmentRequest &request) {
            const auto found = original_inputs.find(request.node.id);
            if (found != original_inputs.end()) {
                check(bool(request.selected_node),"prepared region has no immutable Spec snapshot");
                rebound = rebound || !(found->second == request.selected_node->inputs().front().producer);
                auto forged = request; forged.selected_node.reset();
                bool rejected = false;
                try { encode_native_region(*build.session,forged); }
                catch (const p::InvalidPhysicalPlan &error) {
                    if (std::string(error.what()) !=
                        "invalid_physical_plan: physical computation differs from frozen native region") throw;
                    rejected = true;
                }
                check(rejected,"native region accepted a missing selected Spec snapshot");
                checked = true;
            }
            return encode_native_region(*build.session,request);
        });
        check(checked && rebound,"prepare producer rebinding was not accepted by frozen Spec contract");
    }
}
} // namespace
void verify_statistics_handoff(TableCatalog tables) {
    namespace p = lemo::physical;
    check(NativePlanningOptions{}.auto_broadcast, "automatic broadcast default is disabled");
    tables.at("l").statistics = TableStatistics{7, 240};
    tables.at("r").statistics.reset();
    auto query = test::join_query_fixture(tables, "l", "r");
    for (bool enabled : {false, true}) {
        auto options = join_selection_options({enabled});
        options.join_strategy = JoinStrategy::Auto;
        auto build = build_native_physical_query(query, tables, options);
        size_t known = 0, missing = 0, joins = 0;
        for (const auto &entry : build.plan.plan().nodes()) {
            if (entry.second->kind() == p::PhysicalNodeKind::HashPartitionedJoin ||
                entry.second->kind() == p::PhysicalNodeKind::BroadcastJoin) {
                ++joins;
                const auto &estimate = build.plan.plan().estimates().at({entry.first,0});
                check(!estimate.rows && !estimate.row_upper && !estimate.stored_bytes &&
                    !estimate.estimated_rows && !estimate.bytes &&
                    estimate.bytes_unavailable=="missing-input-cardinality",
                    "Join inherited source facts or promoted an unknown input into a model");
            }
            if (entry.second->kind() != p::PhysicalNodeKind::Source) continue;
            const auto &source = build.plan.plan().sources().at(
                dynamic_cast<const p::SourceNode &>(*entry.second).parameters().source);
            const auto &estimate = build.plan.plan().estimates().at({entry.first,0});
            if (source.identity == "l") {
                check(estimate.rows == 7 && estimate.stored_bytes == 240 && estimate.bytes.has_value(),
                    "fixed-source statistics lost at physical boundary"); ++known;
            } else {
                check(!estimate.rows && !estimate.bytes && !estimate.stored_bytes,
                    "absent statistics became zero"); ++missing;
            }
        }
        check(known == 1 && missing == 1 && joins == 1, "statistics changed Join construction");
        auto prepared = p::prepare_physical_plan(std::move(build.plan));
        check(prepared.plan().estimates().size() >= 2, "preparation lost source estimates");
    }
    // A multi-Join relation is a planning output, not another fixed table.
    auto known_tables = tables;
    known_tables.at("r").statistics = TableStatistics{4,128};
    auto chained = test::join_query_fixture(known_tables,"l","r");
    const auto schema = tables.at("l").schema;
    chained.relational->relations.push_back({3,"l","third",TableDefinition({},schema)});
    auto &block = chained.native_blocks.front();
    block.inputs.push_back({3,0,"third",schema});
    const auto first_join = block.join_root;
    block.joins.push_back({3,0,0,NativeJoinKind::Inner,{}});
    const auto leaf = static_cast<uint32_t>(block.joins.size());
    block.joins.push_back({0,first_join,leaf,NativeJoinKind::Inner,test::join_key_fixture(
        test::query_column(chained,1,"k"),test::query_column(chained,3,"k"))});
    block.join_root = static_cast<uint32_t>(block.joins.size());
    test::query_outputs(chained,{{"k",test::query_column(chained,1,"k")},
        {"rv",test::query_column(chained,2,"v")},{"tv",test::query_column(chained,3,"v")}});
    auto derived = build_native_physical_query(chained,known_tables,join_selection_options({}));
    size_t inner_models = 0;
    for (const auto &entry : derived.plan.plan().nodes()) {
        if (entry.second->kind()!=p::PhysicalNodeKind::HashPartitionedJoin &&
            entry.second->kind()!=p::PhysicalNodeKind::BroadcastJoin) continue;
        const auto &estimate = derived.plan.plan().estimates().at({entry.first,0});
        check(estimate.estimated_rows && estimate.bytes && !estimate.rows && !estimate.row_upper &&
            !estimate.stored_bytes && estimate.cardinality_origin=="duckdb-2.0.0/optimized-inner-join" &&
            estimate.size_basis==p::PhysicalSizeBasis::EstimatedRows,
            "Inner Join failed to hand off an independent native estimate");
        ++inner_models;
    }
    check(inner_models==2,"statistics fixture lost the continuous Inner Join chain");
    auto selected = std::move(derived.plan);
    bool derived_consumer = false;
    for (const auto &entry : selected.plan().broadcast_candidates()) {
        const auto &node = selected.plan().node(entry.first);
        for (size_t side = 0; side < node.inputs().size(); ++side) {
            const auto estimate = selected.plan().estimates().find(node.inputs()[side].producer);
            if (estimate!=selected.plan().estimates().end() && estimate->second.estimated_rows) {
                check(entry.second.input_bytes[side]==estimate->second.bytes,
                    "Broadcast policy lost the derived input's modeled bytes");
                derived_consumer = true;
            }
        }
    }
    check(derived_consumer,"Broadcast policy did not consume a derived Join estimate");
    auto cloned = selected.clone();
    check(cloned.plan().estimates().size()==selected.plan().estimates().size(),"clone dropped Join estimates");
    for (const auto &entry : selected.plan().estimates()) {
        const auto &copy = cloned.plan().estimates().at(entry.first);
        check(copy.estimated_rows==entry.second.estimated_rows && copy.cardinality_origin==entry.second.cardinality_origin &&
            copy.size_basis==entry.second.size_basis,"clone changed estimate meaning or provenance");
    }
    auto filtered_query = test::scan_query_fixture("l", tables.at("l"));
    filtered_query.native_blocks[0].filter = comparison_expression(">", test::query_column(filtered_query,1,"k"), integer_expression(1));
    test::query_outputs(filtered_query, {{"x", arithmetic_expression(ExpressionKind::Add,
        test::query_column(filtered_query,1,"k"), integer_expression(1))}});
    PhysicalBuildOptions keep_columns;
    keep_columns.optimizer.rules[NativeOptimizerRule::UnusedColumns] = false;
    auto filtered = build_native_physical_query(filtered_query, tables, keep_columns);
    const auto &filtered_estimate = filtered.plan.plan().estimates().at(filtered.plan.plan().result().root);
    check(!filtered_estimate.rows && filtered_estimate.row_upper == 7 && filtered_estimate.bytes == 160 &&
        filtered_estimate.stored_bytes == 240, "bound Filter/Project statistics did not reach actual output");
    // Known metrics remain independent, including a real zero count.
    tables.at("l").statistics->rows = 0;
    tables.at("l").statistics->data_bytes_known = false;
    auto scan = build_native_physical_query(test::scan_query_fixture("l", tables.at("l")), tables);
    bool checked = false;
    for (const auto &entry : scan.plan.plan().nodes()) {
        if (entry.second->kind() != p::PhysicalNodeKind::Source) continue;
        const auto &estimate = scan.plan.plan().estimates().at({entry.first,0});
        check(estimate.rows == 0 && estimate.bytes == 1 && !estimate.stored_bytes,
            "known empty rows lost the model minimum or invented stored bytes"); checked = true;
    }
    check(checked, "statistics fixture lost Source");
    tables.at("l").statistics->rows_known = false;
    tables.at("l").statistics->data_bytes = 0;
    tables.at("l").statistics->data_bytes_known = true;
    auto bytes_only = build_native_physical_query(test::scan_query_fixture("l", tables.at("l")), tables);
    for (const auto &entry : bytes_only.plan.plan().estimates())
        check(!entry.second.rows && !entry.second.row_upper && entry.second.stored_bytes == 0 &&
            entry.second.bytes == 1, "known zero bytes required a row count or became missing");
}
void verify_broadcast_selection(TableCatalog tables) {
    namespace p = lemo::physical;
    tables.at("l").statistics = TableStatistics{0, 240};
    tables.at("l").statistics->rows_known = false; // Size-only selection must not require rows.
    tables.at("r").statistics.reset();
    const auto query = test::join_query_fixture(tables, "l", "r");
    for (auto policy : {p::JoinSelectionPolicy::Auto,p::JoinSelectionPolicy::Shuffle,
                        p::JoinSelectionPolicy::BroadcastRight}) {
        for (bool enabled : {true,false}) {
            p::PhysicalOptimizerOptions selection;
            selection.auto_broadcast = enabled; selection.join_policy = policy;
            auto options = join_selection_options(selection);
            options.join_strategy = policy == p::JoinSelectionPolicy::BroadcastRight ?
                JoinStrategy::BroadcastRight : JoinStrategy::Shuffle;
            auto build = build_native_physical_query(query, tables, options);
            auto optimized = std::move(build.plan);
            check(optimized.plan().broadcast_candidates().size() == 1, "construction lost selection diagnostics");
            const auto entry = *optimized.plan().broadcast_candidates().begin();
            const auto &node = optimized.plan().node(entry.first);
            const auto &candidate = entry.second;
            if (policy == p::JoinSelectionPolicy::BroadcastRight) {
                check(node.kind() == p::PhysicalNodeKind::BroadcastJoin &&
                    candidate.build_port == dynamic_cast<const p::BroadcastJoinNode &>(node).parameters().build_port,
                    "explicit broadcast was suppressed by automatic settings");
            } else {
                check(node.kind() == (enabled && policy == p::JoinSelectionPolicy::Auto ?
                    p::PhysicalNodeKind::BroadcastJoin : p::PhysicalNodeKind::HashPartitionedJoin),
                    "automatic broadcast selection did not match installed node");
                if (enabled && policy == p::JoinSelectionPolicy::Auto) {
                    check(candidate.build_port.has_value(), "known size with unknown rows did not select candidate");
                    const auto &inputs = node.inputs();
                    const auto chosen = std::find_if(inputs.begin(),inputs.end(),
                        [&](const auto &input) { return input.port == *candidate.build_port; });
                    check(chosen != inputs.end() &&
                        optimized.plan().estimates().at(chosen->producer).stored_bytes == 240,
                        "candidate size was attached to the wrong bound side");
                } else check(!candidate.build_port, "off or explicit Shuffle selected a candidate");
            }
            auto cloned = optimized.clone();
            check(cloned.plan().broadcast_candidates().at(entry.first).build_port == candidate.build_port,
                "clone lost candidate");
            bool rejected = false;
            try { cloned.set_broadcast_candidate(p::NodeId(999), candidate); }
            catch (const p::InvalidPhysicalPlan &) { rejected = true; }
            check(rejected, "candidate accepted absent node");
            auto prepared = p::prepare_physical_plan(std::move(optimized));
            check(prepared.plan().broadcast_candidates().at(entry.first).build_port == candidate.build_port,
                "preparation lost candidate or installed a different choice");
            auto partitions = p::lower_physical_partitions(prepared);
            p::lower_physical_stages(prepared, partitions,
                [&](const p::FragmentRequest &request) {
                    if (request.kind == p::PhysicalNodeKind::BroadcastJoin) {
                        auto forged = request;
                        const auto &selected = dynamic_cast<const p::BroadcastJoinNode &>(*request.selected_node);
                        const int mutations=policy==p::JoinSelectionPolicy::Auto ? 5 : 2;
                        for (int mutation=0;mutation<mutations;++mutation) {
                            auto changed = selected.parameters(); auto description=selected.description();
                            if(mutation==0)changed.join.keys[0].equality = p::EqualityMode::NotDistinct;
                            if(mutation==1)++changed.join.predicate.region.value;
                            if(mutation==2)description.outputs[0].columns[0].nullable=!description.outputs[0].columns[0].nullable;
                            if(mutation==3)description.inputs[0].columns.back().nullable=!description.inputs[0].columns.back().nullable;
                            if(mutation==4)changed.join.type=p::JoinType::Left;
                            bool rejected = false;
                            try {
                                forged.selected_node = std::make_shared<const p::BroadcastJoinNode>(description, changed);
                                encode_native_region(*build.session, forged);
                            } catch (const p::InvalidPhysicalPlan &) { rejected = true; }
                            check(rejected, "broadcast conversion changed frozen computation");
                        }
                    }
                    return encode_native_region(*build.session, request);
                });
            const auto input = cloned.plan().node(entry.first).inputs().front().producer;
            cloned.set_estimate(input, {});
            check(cloned.plan().broadcast_candidates().empty(), "changed statistics retained stale selection");
            // A negative threshold suppresses automatic conversion, not explicit construction.
            NativePlanningOptions production;
            production.join_strategy = policy == p::JoinSelectionPolicy::Auto ?
                JoinStrategy::Auto : options.join_strategy;
            production.auto_broadcast = enabled;
            production.auto_broadcast_threshold_bytes = -1;
            (void)compile_native_query(query, tables, 2, production);
        }
    }
    tables.at("l").statistics.reset();
    auto unknown = build_native_physical_query(query, tables, join_selection_options({}));
    auto optimized = std::move(unknown.plan);
    for (const auto &entry : optimized.plan().broadcast_candidates())
        check(!entry.second.build_port && entry.second.reason == "no-eligible-size",
            "unknown statistics did not retain Hash");
}
#include "pipeline_optimization_contracts.hpp"

void grouped_union_proof_contract(const TableCatalog &tables) {
    const auto source=tables.at("l");const auto query=test::diamond_query_fixture(source);
    auto build=build_native_physical_query(query,{{"diamond_left",source},{"diamond_right",source}});
    auto logical=build.session->copy_logical_plan();
    check(native_grouped_union_graph(*logical.root),"diamond normalization did not prove symmetric branch recipes");
    const auto fragment=test::fixed_task_fragment(query,{{"diamond_left",source},{"diamond_right",source}});
    check(fragment.format_version==24 && native_task_protocol(fragment)==33 && fragment.partitioning.scope==NativePartitionScope::GroupedUnionLocal,
        "diamond missing independent versioned proof");
    for(unsigned mode=0;mode<4;++mode) {
        auto changed=query;
        if(mode==0)changed.native_blocks[0].filter=comparison_expression(">=",test::query_column(changed,1,"k"),integer_expression(0));
        if(mode==1)changed.native_blocks[4].inputs[0].query=1;
        if(mode==2){changed.native_blocks[3].has_slice=true;changed.native_blocks[3].limit=1;}
        if(mode==3)std::swap(changed.native_blocks[0].projections[0].expression,changed.native_blocks[0].projections[1].expression);
        auto other=build_native_physical_query(changed,{{"diamond_left",source},{"diamond_right",source}});
        auto tree=other.session->copy_logical_plan();check(!native_grouped_union_graph(*tree.root),"diamond proved asymmetric/global computation");
        auto forged=test::fixed_task_fragment(changed,{{"diamond_left",source},{"diamond_right",source}});
        forged.format_version=24;forged.partitioning={NativePartitionScope::GroupedUnionLocal,{}};
        bool rejected=false;try{duckdb::DuckDB database(nullptr);duckdb::Connection connection(database);(void)restore_native_task_plan(connection,forged);}
        catch(const std::exception &){rejected=true;}
        check(rejected,"diamond restore trusted forged branch symmetry");
    }
    auto doubled=query;doubled.native_blocks.back().right=4;
    auto repeated=build_native_physical_query(doubled,{{"diamond_left",source},{"diamond_right",source}});
    auto repeated_tree=repeated.session->copy_logical_plan();
    check(repeated_tree.root->type==duckdb::LogicalOperatorType::LOGICAL_MATERIALIZED_CTE,
        "identical branches no longer exercise the fixed common-subplan boundary");
    check(!native_grouped_union_graph(*repeated_tree.root),"diamond admitted a materialized common subplan");
}

void union_local_contracts(const TableCatalog &tables) {
    auto query=test::scan_query_fixture("l",tables.at("l"));
    query.relational->relations.push_back({2,"r","s",TableDefinition({},tables.at("r").schema)});
    auto right=query.native_blocks[0];right.inputs[0].source=2;
    NativeQueryBlock combined;combined.kind=NativeQueryKind::UnionAll;combined.left=1;combined.right=2;combined.output_schema=right.output_schema;
    query.native_blocks.push_back(right);query.native_blocks.push_back(combined);query.native_root=3;
    const auto fragment=test::fixed_task_fragment(query,tables);
    check(fragment.format_version==23 && native_task_protocol(fragment)==32 && fragment.partitioning.scope==NativePartitionScope::UnionLocal,
        "multi-input Union lost its versioned local proof");
    check(encode_native_task_fragment(decode_native_task_fragment(encode_native_task_fragment(fragment)))==encode_native_task_fragment(fragment),"Union fragment codec changed proof");
    {
        auto declared = fragment;
        declared.state_codec = true;
        const auto decoded = decode_native_task_fragment(encode_native_task_fragment(declared));
        check(decoded.state_codec, "Union lost column boundary capability on wire");
        bool rejected = false;
        try { duckdb::DuckDB database(nullptr); duckdb::Connection connection(database);
            (void)restore_native_task_plan(connection, decoded); }
        catch (const std::exception &) { rejected = true; }
        check(rejected, "Union trusted a forged column boundary capability");
    }
    for(unsigned mode=0;mode<3;++mode) {
        auto bad=fragment;
        if(mode==0)bad.format_version=6;
        if(mode==1)bad.partitioning.scope=NativePartitionScope::RowLocal;
        if(mode==2)bad.sources.pop_back();
        bool rejected=false;try{validate_native_task_fragment(bad);}catch(const std::exception &){rejected=true;}
        check(rejected,"Union protocol admitted downgraded or incomplete proof");
    }
    for(unsigned mode=0;mode<4;++mode) {
        auto bad_query=query;
        if(mode==0)bad_query.native_blocks[2].kind=NativeQueryKind::UnionDistinct;
        if(mode==1){bad_query.native_blocks[0].has_slice=true;bad_query.native_blocks[0].limit=1;}
        if(mode==2){bad_query.native_blocks[0].aggregation=true;bad_query.native_blocks[0].groups={test::query_column(bad_query,1,"k"),test::query_column(bad_query,1,"v")};}
        if(mode==3){bad_query.relational->relations.pop_back();bad_query.native_blocks[1].inputs[0].source=1;}
        auto bad=test::fixed_task_fragment(bad_query,tables);
        check(bad.partitioning.scope!=NativePartitionScope::UnionLocal,"Union local admitted global or repeated-source computation");
        bad.format_version=23;bad.partitioning={NativePartitionScope::UnionLocal,{}};
        // Protocol metadata alone is not a proof: the Worker restore checks the tree.
        bool rejected=false;try{duckdb::DuckDB database(nullptr);duckdb::Connection connection(database);(void)restore_native_task_plan(connection,bad);}
        catch(const std::exception &){rejected=true;}
        check(rejected,"Union restore trusted a forged local proof");
    }
}

void self_join_count_nonnull_contracts(TableCatalog tables,DuckDBExecutor &db,const fs::path &root) {
    const auto a=root/"count-a.parquet",b=root/"count-b.parquet";
    for(unsigned i=0;i<2;++i) db.query("COPY (SELECT (i%13)::BIGINT k, CASE WHEN i%7=0 THEN NULL ELSE i::BIGINT END v FROM range(20000) t(i) WHERE i%2="+
        std::to_string(i)+") TO "+sql_string((i?b:a).string())+" (FORMAT PARQUET)");
    tables["l"]=discover_shared_parquet_table({a,b});
    auto query=test::join_query_fixture(tables,"l","l");
    auto &block=query.native_blocks.front();
    const auto key=test::query_column(query,1,"k");
    block.aggregation=true;block.groups={key};
    block.aggregates={{"count_star",{}, {},false,{}}};
    const auto count=test::aggregate_reference({},1,false);
    test::query_outputs(query,{{"k",key},{"n",count}});
    block.output_schema[1].nullable=false;
    WorkerServer first({"127.0.0.1",0},"127.0.0.1",root/"count-worker-a");
    WorkerServer second({"127.0.0.1",0},"127.0.0.1",root/"count-worker-b");
    first.start();second.start();
    for (bool states : {true,false}) {
        PhysicalBuildOptions options;options.join_strategy=JoinStrategy::Auto;options.state_aggregates=states;
        options.runtime=std::make_shared<NativePlanningRuntime>(options.optimizer);
        const auto build=build_native_physical_query(query,tables,options);
        check(!build.plan.plan().result().columns[1].nullable,"self-join COUNT lost non-NULL proof");
        auto logical=build.session->copy_logical_plan();
        struct FinalizerCheck final : duckdb::LogicalOperatorVisitor {
            duckdb::shared_ptr<const duckdb::ScalarFunction> builtin;
            size_t found=0;
            duckdb::unique_ptr<duckdb::Expression> VisitReplace(duckdb::BoundFunctionExpression &call,
                    duckdb::unique_ptr<duckdb::Expression> *) override {
                if (!native_physical::builtin_count_state_finalize(call,builtin)) return nullptr;
                ++found;
                auto spoof=call.Copy();
                auto &function=spoof->Cast<duckdb::BoundFunctionExpression>().FunctionMutable();
                const auto custom=[](duckdb::DataChunk &,duckdb::ExpressionState &,duckdb::Vector &) {};
                function.SetFunctionCallback(custom);
                check(!native_physical::builtin_count_state_finalize(*spoof,builtin),"same-name custom finalizer acquired COUNT proof");
                function.SetFunctionCallback(+custom);
                check(!native_physical::builtin_count_state_finalize(*spoof,builtin),"custom function pointer acquired COUNT proof");
                return nullptr;
            }
        } inspect;
        duckdb::Connection connection(options.runtime->database());
        connection.context->RunFunctionInTransaction([&] {
            inspect.builtin=native_physical::count_finalizer_definition(*connection.context);
        });
        inspect.VisitOperator(*logical.root);
        check(inspect.found>0,"COUNT fixture did not exercise the native state finalizer");
        NativePlanningOptions compilation;compilation.state_aggregates=states;
        auto plan=compile_native_query(query,tables,3,compilation);
        test::RegisteredCoordinator coordinator(root/(states?"count-states":"count-complete"),{first.endpoint(),second.endpoint()});
        const auto output=coordinator.execute(plan);
        auto actual=rows(db,"SELECT * FROM read_parquet("+sql_string(output.string())+") ORDER BY k");
        Rows expected;
        for (unsigned k=0;k<13;++k) {
            const uint64_t count=20000/13+(k<20000%13?1:0);
            expected.push_back({std::to_string(k),std::to_string(count*count)});
        }
        check(actual==expected,"self-join COUNT differs from exact per-key multiplicity");
    }
    // Another aggregate over the same nullable source cannot borrow COUNT's proof.
    auto invalid=query;
    invalid.native_blocks[0].aggregates={{"min",{}, {test::query_column(invalid,1,"v")},false,{}}};
    bool rejected=false;
    try {(void)build_native_physical_query(invalid,tables);}
    catch (const physical::PhysicalCapabilityUnavailable &error) {
        rejected=std::string(error.what()).find("NOT NULL")!=std::string::npos;
    }
    check(rejected,"nullable MIN acquired COUNT's non-NULL proof");

}
void empty_output_nonnull_contracts() {
    NativeQuery query;query.native_root=1;query.relational=LogicalPlan{};
    NativeQueryInput seed;seed.kind=NativeQueryInputKind::Values;seed.alias="empty";
    seed.schema={{1,"k",{TypeKind::Integer},false},{2,"v",{TypeKind::Decimal,38,2},true},{3,"text",{TypeKind::Varchar},true}};
    seed.rows={{cast_expression(integer_expression(0),{TypeKind::Integer}),null_expression(seed.schema[1].type),null_expression(seed.schema[2].type)}};
    NativeQueryBlock block;block.inputs={seed};block.joins={{1,0,0,NativeJoinKind::Inner,{}}};block.join_root=1;
    for(const auto &field:seed.schema)block.projections.push_back({field.name,bind_column(1,"empty",seed.schema,field.name)});
    block.output_schema=seed.schema;for(auto &field:block.output_schema)field.nullable=false;
    block.filter=std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::BooleanLiteral,{TypeKind::Boolean},false,0,0,{},{},0,{}});
    query.native_blocks={block};
    auto build=build_native_physical_query(query,{});bool empty=false;
    for(const auto &entry:build.plan.plan().nodes())if(entry.second->kind()==physical::PhysicalNodeKind::Empty) {
        empty=true;for(const auto &column:entry.second->outputs()[0].columns)check(!column.nullable,"Empty lost zero-row non-NULL proof");
    }
    check(empty,"empty proof fixture did not contain a proven Empty node");
    namespace p = physical;
    const auto prepared = p::prepare_physical_plan(std::move(build.plan));
    const auto partitioned = p::lower_physical_partitions(prepared);
    bool checked_snapshot = false;
    (void)p::lower_physical_stages(prepared, partitioned, [&](const p::FragmentRequest &request) {
        if (request.kind == p::PhysicalNodeKind::Empty) {
            const p::OutputRef output{request.node.id, request.node.outputs.front().port};
            check(request.inputs.empty() && partitioned.output(output).partitions == std::vector<uint32_t>{0},
                "Empty lost its source-free partition");
            const auto reject = [&](const p::FragmentRequest &forged) {
                bool rejected = false;
                try { (void)encode_native_region(*build.session, forged); }
                catch (const p::InvalidPhysicalPlan &error) {
                    rejected = std::string(error.what()).find("physical computation differs from frozen native region") != std::string::npos;
                }
                check(rejected, "Empty accepted a missing or changed snapshot");
            };
            auto forged = request;
            forged.selected_node.reset();
            reject(forged);
            auto description = request.node;
            ++description.regions.front().region.value;
            forged.selected_node = std::make_shared<const p::EmptyNode>(std::move(description), p::EmptySpec{});
            reject(forged);
            checked_snapshot = true;
        }
        return encode_native_region(*build.session, request);
    });
    check(checked_snapshot, "Empty did not reach the fragment encoder");
    for(unsigned mode=0;mode<2;++mode) {
        auto invalid=query;auto &root=invalid.native_blocks[0];
        if(mode==0)root.filter.reset();
        else {
            root.aggregation=true;root.aggregates={{"sum",seed.schema[1].type,{bind_column(1,"empty",seed.schema,"v")}}};
            test::query_outputs(invalid,{{"total",test::aggregate_reference(seed.schema[1].type,1)}});root.output_schema[0].nullable=false;
        }
        bool rejected=false;try{(void)build_native_physical_query(invalid,{});}
        catch(const physical::PhysicalCapabilityUnavailable &error){rejected=std::string(error.what()).find("NOT NULL")!=std::string::npos;}
        check(rejected,"Empty proof leaked into a real NULL row or empty-input SUM");
    }
}

void integer_series_nonnull_contracts(const TableCatalog &tables) {
    for(auto type:{TypeKind::Integer,TypeKind::BigInt})for(bool ordinal:{false,true}) {
        NativeQuery query;query.native_root=1;query.relational=LogicalPlan{};
        NativeQueryInput input;input.kind=NativeQueryInputKind::IntegerSeries;input.alias="series";
        input.schema={{1,"v",{type},false}};if(ordinal)input.schema.push_back({2,"ordinality",{},false});
        auto number=[&](int64_t value){return std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::Integer,{type},false,0,0,{},{},value,{}});};
        input.generator=NativeQueryGenerator{{type},number(-3),number(3),number(1),ordinal};
        NativeQueryBlock block;block.inputs={input};block.joins={{1,0,0,NativeJoinKind::Inner,{}}};block.join_root=1;block.output_schema=input.schema;
        for(const auto &field:input.schema)block.projections.push_back({field.name,bind_column(1,"series",input.schema,field.name)});
        query.native_blocks={block};
        const auto build=build_native_physical_query(query,{});
        for(const auto &column:build.plan.plan().result().columns)check(!column.nullable,"integer series lost generated non-NULL proof");
        auto logical=build.session->copy_logical_plan();bool checked_identity=false;
        std::function<void(duckdb::LogicalOperator &)> verify_identity=[&](auto &op) {
            if(op.type==duckdb::LogicalOperatorType::LOGICAL_GET && native_generator_output_nonnull(op,0)) {
                auto &get=op.template Cast<duckdb::LogicalGet>();const auto callback=get.function.in_out_function;
                get.function.in_out_function=nullptr;
                check(!native_generator_output_nonnull(op,0),"generator name alone supplied a non-NULL proof");
                get.function.in_out_function=callback;
                auto &seed=*get.children.at(0);
                check(seed.type==duckdb::LogicalOperatorType::LOGICAL_PROJECTION,"generator lost explicit seed projection");
                seed.expressions.push_back(duckdb::make_uniq<duckdb::BoundConstantExpression>(duckdb::Value(duckdb::LogicalType::BIGINT)));
                seed.ResolveOperatorTypes();get.projected_input.push_back(seed.types.size()-1);get.ResolveOperatorTypes();
                check(!native_generator_output_nonnull(get,get.types.size()-1),"generator non-NULL proof leaked into nullable seed payload");
                checked_identity=true;
            }
            for(auto &child:op.children)verify_identity(*child);
        };
        verify_identity(*logical.root);check(checked_identity,"generator identity fixture lost its kernel");
        // Public NOT NULL cannot turn an unrelated nullable result into a proof.
        test::query_outputs(query,{{"nullable",null_expression({type})}});query.native_blocks[0].output_schema[0].nullable=false;
        bool rejected=false;try{(void)build_native_physical_query(query,{});}
        catch(const physical::PhysicalCapabilityUnavailable &error){rejected=std::string(error.what()).find("NOT NULL")!=std::string::npos;}
        check(rejected,"integer series proved an unrelated nullable output");
    }
    for(const auto &name:{"l","nn"}) {
        auto query=test::scan_query_fixture(name,tables.at(name));
        test::query_outputs(query,{{"narrowed",cast_expression(test::query_column(query,1,"k"),{TypeKind::Integer})}});
        query.native_blocks[0].output_schema[0].nullable=false;bool accepted=false;
        try{(void)build_native_physical_query(query,tables);accepted=true;}
        catch(const physical::PhysicalCapabilityUnavailable &error){check(std::string(error.what()).find("NOT NULL")!=std::string::npos,"integer cast lost proof rejection");}
        check(accepted==(std::string(name)=="nn"),"integer cast manufactured a non-NULL input proof");
    }
}

void bigint_add_nonnull_contracts(const TableCatalog &tables) {
    for (const bool nullable : {false, true}) {
        const auto *name = nullable ? "l" : "nn";
        for (const bool column_on_left : {false, true}) {
            auto query = test::scan_query_fixture(name, tables.at(name));
            const auto column = test::query_column(query, 1, "k");
            const auto one = integer_expression(1);
            const auto sum = arithmetic_expression(ExpressionKind::Add,
                column_on_left ? column : one, column_on_left ? one : column);
            test::query_outputs(query, {{"sum", sum}});
            query.native_blocks.front().output_schema.front().nullable = false;
            bool accepted = false;
            try {
                const auto build = build_native_physical_query(query, tables);
                check(!build.plan.plan().result().columns.front().nullable,
                    "BIGINT addition lost its non-NULL output");
                accepted = true;
            } catch (const physical::PhysicalCapabilityUnavailable &error) {
                check(std::string(error.what()).find("NOT NULL") != std::string::npos,
                    "BIGINT addition failed outside the non-NULL proof");
            }
            check(accepted == !nullable, "BIGINT addition did not respect operand nullability");
        }
    }
}

void closed_window_proof_contracts(const TableCatalog &tables) {
    for(unsigned scenario=0;scenario<4;++scenario) {
        auto query=scenario==2?test::join_query_fixture(tables,"nn","nn",NativeJoinKind::Left):
            test::scan_query_fixture(scenario==1?"l":"nn",tables.at(scenario==1?"l":"nn"));
        auto &block=query.native_blocks.front();block.has_slice=true;block.limit=1;
        auto key=test::query_column(query,scenario==2?2:1,"k");
        if(scenario==2) {
            auto nullable_key=*key;nullable_key.nullable=true;key=std::make_shared<const BoundExpression>(nullable_key);
            block.joins.back().condition=test::join_key_fixture(test::query_column(query,1,"k"),key);
        }
        const auto argument=scalar_expression("mod",{integer_expression(10000),arithmetic_expression(ExpressionKind::Add,key,integer_expression(1))});
        NativeQueryWindow window;window.function=scenario==3?"first_value":"count";window.type={};window.arguments={argument};
        window.end=NativeWindowBoundary::UnboundedFollowing;
        if(scenario==3) {
            window.arguments={test::query_column(query,1,"k")};
            window.start=NativeWindowBoundary::Following;window.end=NativeWindowBoundary::Following;
            window.start_offset=2;window.end_offset=3;
        }
        auto total=window;total.function="sum";total.type={TypeKind::Decimal,38,0};total.arguments={cast_expression(argument,total.type)};
        block.windows={window,total};
        BoundExpression reference{ExpressionKind::Scalar,{},false};reference.name="__lemo_native_window";reference.integer=1;
        test::query_outputs(query,{{"k",key},{"n",std::make_shared<const BoundExpression>(reference)}});
        for(auto &field:block.output_schema)field.nullable=false;
        BoundExpression sum_reference{ExpressionKind::Scalar,total.type,true};sum_reference.name="__lemo_native_window";sum_reference.integer=2;
        block.projections.push_back({"total",std::make_shared<const BoundExpression>(sum_reference)});
        block.output_schema.push_back({3,"total",total.type,true});
        bool accepted=false;
        try {
            auto build=build_native_physical_query(query,tables);bool closed=false;
            for(const auto &entry:build.plan.plan().nodes()) {
                if(entry.second->kind()!=physical::PhysicalNodeKind::SingleRegion)continue;
                const auto &node=dynamic_cast<const physical::SingleRegionNode &>(*entry.second);
                closed|=node.parameters().reason==physical::SingleRegionReason::ClosedEvaluation;
            }
            check(closed,"closed window proof fixture escaped its evaluation domain");accepted=true;
        } catch(const physical::PhysicalCapabilityUnavailable &error) {
            check(std::string(error.what()).find("NOT NULL")!=std::string::npos,"closed window lost NULL proof rejection");
        }
        check(accepted==(scenario==0),"closed window trusted a public declaration, nullable input or null-extended Join");
    }
}

void scalar_null_skipping_proof_contracts(const TableCatalog &tables) {
    for(const auto &function:{"greatest","least","concat_ws"})for(unsigned mode=0;mode<3;++mode) {
        auto query=test::scan_query_fixture("l",tables.at("l"));
        Expression value;
        if(std::string(function)=="concat_ws") {
            const auto separator=mode==0?cast_expression(test::query_column(query,1,"k"),{TypeKind::Varchar}):
                mode==1?std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::TextLiteral,{TypeKind::Varchar},false,0,0,{},"|",0,{}}):null_expression({TypeKind::Varchar});
            value=scalar_expression(function,{separator,cast_expression(test::query_column(query,1,"v"),{TypeKind::Varchar})});
        } else {
            std::vector<Expression> arguments{test::query_column(query,1,"k"),test::query_column(query,1,"v")};
            if(mode==1)arguments.push_back(integer_expression(2));
            if(mode==2)arguments={null_expression(),null_expression()};
            value=scalar_expression(function,std::move(arguments));
        }
        test::query_outputs(query,{{"value",value}});query.native_blocks.front().output_schema.front().nullable=false;
        bool accepted=false;
        try{(void)build_native_physical_query(query,tables);accepted=true;}
        catch(const physical::PhysicalCapabilityUnavailable &error){
            check(std::string(error.what()).find("NOT NULL")!=std::string::npos,"NULL-skipping scalar rejection lost proof identity");
        }
        check(accepted==(mode==1),"NULL-skipping scalar admitted an unproven output or rejected a proven input");
    }
}

void null_safe_boolean_proof_contracts(const TableCatalog &tables) {
    for(bool null_safe:{false,true})for(bool negate:{false,true}) {
        auto query=test::scan_query_fixture("l",tables.at("l"));
        const auto left=test::query_column(query,1,"k"),right=test::query_column(query,1,"v");
        auto value=null_safe?scalar_expression("distinct_from",{left,right}):comparison_expression("=",left,right);
        if(negate)value=scalar_expression("not",{value});
        test::query_outputs(query,{{"value",value}});query.native_blocks.front().output_schema.front().nullable=false;
        bool accepted=false;
        try{(void)build_native_physical_query(query,tables);accepted=true;}
        catch(const physical::PhysicalCapabilityUnavailable &error){
            check(std::string(error.what()).find("NOT NULL")!=std::string::npos,"boolean rejection lost NULL proof identity");
        }
        check(accepted==null_safe,"boolean NULL proof confused ordinary and NULL-safe comparison");
    }
}

void window_nonnull_output_contracts(const TableCatalog &tables) {
    for(const auto &function:{"count_star","count","row_number","percent_rank","cume_dist","sum","first_value","ntile"}) {
        const std::string name=function;
        const bool count=name=="count" || name=="count_star";
        const bool ranking=name=="row_number" || name=="percent_rank" || name=="cume_dist";
        auto query=test::scan_query_fixture("l",tables.at("l"));
        NativeQueryWindow window;window.function=name;window.type={};
        if(name=="percent_rank" || name=="cume_dist")window.type={TypeKind::Double};
        if(name=="count" || name=="first_value")window.arguments={test::query_column(query,1,"v")};
        if(name=="sum") {
            window.type={TypeKind::Double};window.arguments={cast_expression(test::query_column(query,1,"v"),{TypeKind::Double})};
        }
        if(name=="ntile"){window.type={TypeKind::Integer};window.arguments={null_expression({TypeKind::Integer})};}
        window.order={{test::query_column(query,1,"k"),false,false}};
        window.start=NativeWindowBoundary::Following;window.start_offset=2;
        window.end=NativeWindowBoundary::Following;window.end_offset=3;
        query.native_blocks.front().windows={window};
        BoundExpression reference{ExpressionKind::Scalar,window.type,false};reference.name="__lemo_native_window";reference.integer=1;
        Expression result=std::make_shared<const BoundExpression>(reference);
        if(name=="sum") {
            BoundExpression cast{ExpressionKind::Cast,{},false};cast.children={result};
            result=std::make_shared<const BoundExpression>(cast);
        }
        test::query_outputs(query,{{"n",result}});
        bool accepted=false;
        try{(void)build_native_physical_query(query,tables);accepted=true;}
        catch(const physical::PhysicalCapabilityUnavailable &error){
            check(std::string(error.what()).find("NOT NULL")!=std::string::npos,"window rejection lost NULL proof identity");
        }
        check(accepted==(count || ranking),"window NULL proof admitted a nullable function or rejected a proven built-in");
    }
}

#include "shared_region_contracts.hpp"
#include "pipeline_basic_scenarios.hpp"
#include "pipeline_joins_scenarios.hpp"
#include "range_batch_contracts.hpp"
#include "pipeline_ordering_scenarios.hpp"
#include "pipeline_global_windows_scenarios.hpp"
#include "pipeline_aggregates_scenarios.hpp"
#include "pipeline_aggregate_states_scenarios.hpp"
#include "pipeline_aggregate_finalize_scenarios.hpp"
#include "pipeline_aggregate_demand_scenarios.hpp"
#include "pipeline_boundary_checks.hpp"
#include "pipeline_mapping_execution.hpp"
#include "pipeline_errors_execution.hpp"
#include "window_limit_contracts.hpp"
#include "join_choice_audit.hpp"
#include "runtime_filter_contracts.hpp"
#include "expression_build_key_contracts.hpp"

// Native tree qualification, separate from transport-only protocol fixtures.
// This source is not evidence that any scenario has actually been executed.
void verify_ordered_window_candidate_codec() {
    namespace d=duckdb;
    d::DuckDB database(nullptr);d::Connection connection(database);
    test::state_codec_contracts::execute(connection,"PRAGMA disable_optimizer");
    NativeTaskSource source;source.port=7;source.identity="ordered-window-candidate";
    source.schema={{101,"id",{TypeKind::BigInt},true},{203,"g",{TypeKind::BigInt},true},
        {307,"h",{TypeKind::BigInt},true},{409,"v",{TypeKind::BigInt},true}};
    register_native_fragment_source(connection,native_source_definition(source));
    const auto make_plan=[&](unsigned scenario) {
        const auto function=scenario==2?"rank":"row_number";
        const auto groups=scenario==3?"g,h":"g";
        auto plan=plan_native_query(connection,test::state_codec_contracts::parse(connection,
            "SELECT id,g,h,v,"+std::string(function)+"() OVER(PARTITION BY "+groups+
            " ORDER BY v DESC NULLS LAST) rn FROM "+native_source_function(source.port)+"()"));
        while(plan.root->type!=d::LogicalOperatorType::LOGICAL_WINDOW) {
            check(plan.root->children.size()==1,"candidate fixture lost its native Window");
            auto child=std::move(plan.root->children[0]);plan.root=std::move(child);
        }
        plan.root->ResolveOperatorTypes();
        if(scenario==8) {
            // Keep group g and order v unchanged, but swap same-type payload
            // id/h below Window. Source identity must reject this even though
            // the grouping field, output width and all BIGINT types still fit.
            uint64_t projection_index=0;
            for(const auto &binding:plan.root->GetColumnBindings())
                projection_index=std::max(projection_index,uint64_t(binding.table_index.index)+1);
            auto child=std::move(plan.root->children[0]);const auto inputs=child->GetColumnBindings();
            for(const auto &binding:inputs)
                projection_index=std::max(projection_index,uint64_t(binding.table_index.index)+1);
            d::vector<d::unique_ptr<d::Expression>> columns;
            for(size_t ordinal:{2u,1u,0u,3u})
                columns.push_back(d::make_uniq<d::BoundColumnRefExpression>(d::LogicalType::BIGINT,inputs.at(ordinal)));
            auto swapped=d::make_uniq<d::LogicalProjection>(d::TableIndex(projection_index),std::move(columns));
            swapped->children.push_back(std::move(child));swapped->ResolveOperatorTypes();
            const auto outputs=swapped->GetColumnBindings();
            for(auto &expression:plan.root->expressions)
                d::ExpressionIterator::VisitExpressionMutable<d::BoundColumnRefExpression>(expression,[&](auto &reference,auto &value) {
                    const auto found=std::find(inputs.begin(),inputs.end(),reference.Binding());
                    check(found!=inputs.end(),"candidate fixture grouping/order escaped its input");
                    value=d::make_uniq<d::BoundColumnRefExpression>(reference.GetReturnType(),outputs.at(found-inputs.begin()));
                });
            plan.root->children[0]=std::move(swapped);plan.root->ResolveOperatorTypes();
        }
        if(scenario==7) {
            auto child=std::move(plan.root->children[0]);const auto bindings=child->GetColumnBindings();
            d::vector<d::BoundOrderByNode> orders;
            orders.emplace_back(d::OrderType::ASCENDING,d::OrderByNullType::NULLS_FIRST,
                d::make_uniq<d::BoundColumnRefExpression>(d::LogicalType::BIGINT,bindings.at(1)));
            orders.emplace_back(d::OrderType::DESCENDING,d::OrderByNullType::NULLS_LAST,
                d::make_uniq<d::BoundColumnRefExpression>(d::LogicalType::BIGINT,bindings.at(3)));
            auto order=d::make_uniq<d::LogicalOrder>(std::move(orders));order->children.push_back(std::move(child));
            order->ResolveOperatorTypes();plan.root->children[0]=std::move(order);
        }
        const auto bindings=plan.root->GetColumnBindings();
        uint64_t next_index=0;
        const auto reserve=[&](const auto &self,d::LogicalOperator &node)->void {
            for(const auto &binding:node.GetColumnBindings())next_index=std::max(next_index,uint64_t(binding.table_index.index)+1);
            for(auto &child:node.children)self(self,*child);
        };
        reserve(reserve,*plan.root);
        auto predicate=d::BoundComparisonExpression::Create(d::ExpressionType::COMPARE_LESSTHANOREQUALTO,
            d::make_uniq<d::BoundColumnRefExpression>(d::LogicalType::BIGINT,bindings.at(4)),
            d::make_uniq<d::BoundConstantExpression>(d::Value::BIGINT(2)));
        auto filter=d::make_uniq<d::LogicalFilter>(std::move(predicate));filter->children.push_back(std::move(plan.root));
        const std::vector<size_t> retained=scenario==5?std::vector<size_t>{0,1,2,3,4}:
            scenario==6?std::vector<size_t>{1,2,3}:std::vector<size_t>{0,1,2,3};
        d::vector<d::unique_ptr<d::Expression>> expressions;
        for(auto ordinal:retained)
            expressions.push_back(d::make_uniq<d::BoundColumnRefExpression>(d::LogicalType::BIGINT,bindings.at(ordinal)));
        auto projection=d::make_uniq<d::LogicalProjection>(d::TableIndex(next_index),std::move(expressions));
        projection->children.push_back(std::move(filter));projection->ResolveOperatorTypes();
        if(scenario==1)plan.root=std::move(projection);
        else {
            const auto outputs=projection->GetColumnBindings();d::vector<d::BoundOrderByNode> orders;
            d::unique_ptr<d::Expression> grouping=scenario==4?
                d::unique_ptr<d::Expression>(d::make_uniq<d::BoundConstantExpression>(d::Value::BIGINT(1))):
                d::unique_ptr<d::Expression>(d::make_uniq<d::BoundColumnRefExpression>(d::LogicalType::BIGINT,outputs.at(scenario==6?0:1)));
            orders.emplace_back(d::OrderType::ASCENDING,d::OrderByNullType::NULLS_FIRST,std::move(grouping));
            orders.emplace_back(d::OrderType::DESCENDING,d::OrderByNullType::NULLS_LAST,
                d::make_uniq<d::BoundColumnRefExpression>(d::LogicalType::BIGINT,outputs.at(scenario==6?2:3)));
            auto order=d::make_uniq<d::LogicalOrder>(std::move(orders));order->children.push_back(std::move(projection));
            order->ResolveOperatorTypes();plan.root=std::move(order);
        }
        plan.root->ResolveOperatorTypes();plan.types=plan.root->types;plan.names.clear();
        for(size_t i=0;i<plan.types.size();++i)plan.names.emplace_back("candidate_slot_"+std::to_string(i));
        return plan;
    };
    const auto rejects=[&](const auto &action,const char *message) {
        bool rejected=false;try { action(); } catch(const std::exception &) { rejected=true; }
        check(rejected,message);
    };
    for(unsigned scenario:{0u,7u}) {
        auto plan=make_plan(scenario);
        auto native=serialize_native_ordered_window_group_limit_fragment(connection,plan);
        auto checked=finalize_native_task_fragment(native,{source},native_intermediate_schema(plan.types));
        const auto &fragment=checked->fragment();
        check(fragment.format_version==89 && checked->required_protocol()==100 &&
            fragment.partitioning.scope==NativePartitionScope::PartialWindow &&
            fragment.partitioning.keys==std::vector<NativeHashKey>{{7,203}},
            "ordered native candidate lost its actual grouping source field or capability");
        auto restored=restore_native_task_plan(connection,fragment);
        check(restored.root->type==d::LogicalOperatorType::LOGICAL_ORDER_BY && restored.types==plan.types,
            "ordered candidate restore lost output sorting or original column layout");
        auto forged=fragment;forged.partitioning.keys[0].field=source.schema.front().id;
        rejects([&] { (void)restore_native_task_plan(connection,forged); },
            "ordered candidate accepted a foreign declared grouping field");
        rejects([&] { (void)serialize_native_window_group_limit_fragment(connection,plan); },
            "legacy candidate qualification accepted an ordered tree");
    }
    for(unsigned scenario:{1u,2u,3u,4u,5u,6u,8u}) {
        auto plan=make_plan(scenario);
        rejects([&] { (void)serialize_native_ordered_window_group_limit_fragment(connection,plan); },
            "ordered candidate accepted missing Order, wrong function/groups, computed key or changed slots");
    }
    auto legacy=make_plan(1);
    auto fragment=serialize_native_window_group_limit_fragment(connection,legacy);
    auto checked=finalize_native_task_fragment(fragment,{source},native_intermediate_schema(legacy.types));
    check(checked->fragment().format_version==25 && checked->fragment().partitioning.keys.empty(),
        "legacy unordered candidate qualification changed");
}

int main(int argc,char **argv) {
    if(argc!=1 && !(argc==2 && (std::string(argv[1])=="--window-group-limit" ||
        std::string(argv[1])=="--optimizations-only")) && !(argc==3 && (std::string(argv[1])=="--optimization-group" ||
            std::string(argv[1])=="--pipeline-group" || std::string(argv[1])=="--join-choice-audit"))) {
        std::cerr<<"unknown physical pipeline scenario\n";return 1;
    }
    if (const auto *audit = lemo::get_environment("LEMO_NATIVE_OPTIMIZER_AUDIT")) {
        try { test::audit_native_optimizer_inputs(audit); return 0; }
        catch (const std::exception &error) { std::cerr<<error.what()<<std::endl; return 1; }
    }
    const std::string pipeline_group = argc == 3 && std::string(argv[1]) == "--pipeline-group" ? argv[2] : "execution";
    if (pipeline_group != "execution" && pipeline_group != "boundaries" && pipeline_group != "count-nullability" && pipeline_group != "codec" &&
        pipeline_group != "expression-join-keys" && pipeline_group != "cartesian-capacity" && pipeline_group != "mapping" && pipeline_group != "errors" && pipeline_group != "joins" &&
        pipeline_group != "global-windows" && pipeline_group != "global-window-positions" && pipeline_group != "global-window-halos" && pipeline_group != "global-window-dynamic-tails" && pipeline_group != "global-window-range-tails" && pipeline_group != "global-window-state-exclude" && pipeline_group != "global-window-ordered-states" && pipeline_group != "ordering" && pipeline_group != "aggregates" && pipeline_group != "aggregate-states" &&
        pipeline_group != "aggregate-finalize" && pipeline_group != "aggregate-demand" && pipeline_group != "partitioned-window") {
        std::cerr << "unknown physical pipeline group\n"; return 1;
    }
    fs::path root;
    try {
        // Retained failure evidence can outlive a PID. Atomically claim a new
        // directory instead of adopting or deleting an older test's artifacts.
        auto pattern = (fs::temp_directory_path() / "lemo-physical-pipeline-XXXXXX").string();
        const auto created = ::mkdtemp(pattern.data());
        check(created != nullptr, "cannot create isolated physical pipeline fixture");
        root = created;
        DuckDBExecutor db((root / "oracle").string());
        if(pipeline_group=="expression-join-keys") {
            {
                WorkerServer first({"127.0.0.1",0},"127.0.0.1",root/"worker-a");
                WorkerServer second({"127.0.0.1",0},"127.0.0.1",root/"worker-b");
                first.start();second.start();verify_expression_build_keys(root,first,second,db);
            }
            fs::remove_all(root);return 0;
        }
        if(argc==3 && std::string(argv[1])=="--join-choice-audit") {
            {
                WorkerServer first({"127.0.0.1",0},"127.0.0.1",root/"worker-a");
                WorkerServer second({"127.0.0.1",0},"127.0.0.1",root/"worker-b");
                first.start(); second.start();
                audit_join_choices(db,root,first,second,fs::path(argv[2]));
            }
            fs::remove_all(root); return 0;
        }
        if(argc==2 && std::string(argv[1])=="--window-group-limit") {
            verify_ordered_window_candidate_codec();
            {
                WorkerServer first({"127.0.0.1",0},"127.0.0.1",root/"worker-a");
                WorkerServer second({"127.0.0.1",0},"127.0.0.1",root/"worker-b");
                first.start();second.start();verify_window_group_limit(db,root,first,second);
            }
            fs::remove_all(root);return 0;
        }
        Schema schema{{1, "k", {}, true}, {2, "v", {}, true}};
        const auto a = root / "left a.parquet", b = root / "left b.parquet", r = root / "right.parquet";
        const auto write = [&](const fs::path &file, const std::string &values) {
            db.query("COPY (SELECT k::BIGINT k, v::BIGINT v FROM (VALUES " + values +
                ") t(k,v)) TO " + sql_string(file.string()) + " (FORMAT PARQUET)");
        };
        write(a, "(1,10),(2,20),(NULL,30),(1,10)");
        write(b, "(1,5),(3,NULL),(4,40)");
        write(r, "(1,100),(1,101),(2,200),(NULL,300)");
        TableCatalog tables{{"l", TableDefinition({a,b}, schema)}, {"r", TableDefinition({r}, schema)}};
        if(pipeline_group=="cartesian-capacity") {
            auto query=test::join_query_fixture(tables,"l","r");
            query.native_blocks[0].joins.back().condition=comparison_expression("<>",
                test::query_column(query,1,"k"),test::query_column(query,2,"k"));
            test::query_outputs(query,{{"k",test::query_column(query,1,"k")}});
            tables.at("l").files.resize(256,tables.at("l").files.front());
            tables.at("r").files.resize(512,tables.at("r").files.front());
            physical::PhysicalOptimizerOptions options;
            options.auto_broadcast = false;
            PhysicalBuildOptions build_options;
            build_options.non_equi_join_selector = [options](const auto &node, auto type, const auto &estimates) {
                return physical::select_non_equi_join(node, type, estimates, options);
            };
            auto build = build_native_physical_query(query, tables, build_options);
            auto prepared=physical::prepare_physical_plan(std::move(build.plan));
            auto partitioned=physical::lower_physical_partitions(prepared);
            auto lowered=physical::lower_physical_stages(prepared,partitioned,
                [&](const physical::FragmentRequest &request){return encode_native_region(*build.session,request);});
            size_t largest=0;
            for(const auto &stage:lowered.execution.stages)largest=std::max(largest,stage.tasks.size());
            check(largest==max_execution_partitions,"256 x 512 Cartesian Task coverage");
            auto snapshot=make_plan_snapshot(std::move(lowered.execution),"cartesian-capacity");
            auto decoded=decode_plan(snapshot->wire(),"cartesian-capacity");
            size_t decoded_largest=0;
            for(const auto &stage:decoded.stages)decoded_largest=std::max(decoded_largest,stage.tasks.size());
            check(decoded_largest==largest,"large Cartesian snapshot roundtrip");
            const auto ordinary = std::find_if(decoded.stages.begin(), decoded.stages.end(), [](const auto &stage) {
                return stage.native_fragment && !is_native_region(*stage.native_fragment);
            });
            check(ordinary != decoded.stages.end(), "capacity diagnostic needs an ordinary Stage");
            ExecutionPlan overflow;
            overflow.stages.push_back(*ordinary);
            auto &stage = overflow.stages.front();
            stage.tasks.resize(1);
            auto &task = stage.tasks.front();
            PlanInputPort port;
            port.kind = PartitionReadKind::Narrow;
            port.inputs.resize(max_rdd_partition_entries);
            task.input_ports.push_back(std::move(port));
            std::string capacity_detail;
            try { (void)validate_typed_execution_plan(overflow); }
            catch (const PlanCapacityExceeded &error) { capacity_detail = error.what(); }
            check(capacity_detail.find("category=input_indexes original_stage=" + std::to_string(stage.id)) != std::string::npos &&
                capacity_detail.find("graph_totals={entries=") != std::string::npos &&
                capacity_detail.find("top_stages=[{stage=" + std::to_string(stage.id) + ",prior_entries=0") != std::string::npos,
                "graph capacity failure omitted entry category or Stage totals");
            tables.at("r").files.push_back(tables.at("r").files.front());
            auto excessive=build_native_physical_query(query,tables,build_options);
            auto excessive_prepared=physical::prepare_physical_plan(std::move(excessive.plan));
            bool rejected=false;
            try{(void)physical::lower_physical_partitions(excessive_prepared);}
            catch(const PlanCapacityExceeded &error){rejected=std::string(error.what()).find("131328 exceeds 131072")!=std::string::npos;}
            check(rejected,"Cartesian above capacity accepted");
            fs::remove_all(root);return 0;
        }
        if(pipeline_group=="count-nullability") {
            self_join_count_nonnull_contracts(tables,db,root);fs::remove_all(root);return 0;
        }
        if((argc==2 && std::string(argv[1])=="--optimizations-only") ||
            (argc==3 && std::string(argv[1])=="--optimization-group")) {
            const std::string group=argc==3 ? argv[2] : "pipelines";
            if(group!="runtime-filter" && group!="reuse" && group!="adaptive" && group!="adaptive-skew" && group!="adaptive-non-equi" && group!="pipelines")
                throw std::invalid_argument("unknown optimization group");
            auto empty=TableDefinition({},schema);empty.empty_source=true;
            tables.emplace("empty",empty);
            const auto left="read_parquet(["+sql_string(a.string())+","+sql_string(b.string())+"])";
            const auto right="read_parquet("+sql_string(r.string())+")";
            {
                WorkerServer first({"127.0.0.1",0},"127.0.0.1",root/"worker-a");
                WorkerServer second({"127.0.0.1",0},"127.0.0.1",root/"worker-b");
                first.start();second.start();
                if(group=="runtime-filter") {
                    verify_runtime_filter(tables,root,first,second,db,left,right);
                } else if(group=="reuse") {
                    verify_exchange_reuse_execution(tables,root,first,second,db,left);
                    verify_hash_partition_reuse(tables,root,first,second,db,left);
                    verify_composite_hash_reuse(tables,root,first,second,db,left);
                    verify_window_hash_reuse(tables,root,first,second,db,left);
                    verify_composite_aggregate_reuse(tables,root,first,second,db,left);
                    verify_dedup_hash_reuse(tables,root,first,second,db,left);
                    verify_aggregate_hash_reuse(tables,root,first,second,db,left);
                    verify_composite_join_execution(root,first,second,db);
                    verify_broadcast_hash_retention(tables,root,first,second,db,left);
                } else if(group=="adaptive-skew") {
                    verify_runtime_skew(root,first,second,db);
                } else if(group=="adaptive-non-equi") {
                    verify_non_equi_adaptive_split(tables,root,first,second,db);
                } else if(group=="adaptive") {
                    verify_partition_pair_proofs(tables);
                    verify_runtime_physical_join(tables,root,first,second,db,left);
                    verify_physical_coalesce(tables,root,first,second,db,left);
                    verify_automatic_broadcast_execution(tables,root,first,second,db,left);
                    verify_variable_size_broadcast(root,first,second,db);
                } else {
                    verify_narrow_map_execution(tables,root,first,second,db,left);
                    verify_union_pipeline_execution(tables,root,first,second,db,left);
                    verify_composable_optimizations(tables,root,first,second,db,left,right);
                    verify_computed_join_keys(root,first,second,db);
                }
            }
            fs::remove_all(root);return 0;
        }
        const auto allnull=root/"allnull.parquet", wide_a=root/"wide a.parquet", wide_b=root/"wide b.parquet";
        write(allnull,"(1,NULL),(2,NULL)");
        write(wide_a,"(1,9223372036854775807),(2,NULL)");
        write(wide_b,"(1,9223372036854775807)");
        tables.emplace("allnull",TableDefinition({allnull},schema));
        tables.emplace("wide",TableDefinition({wide_a,wide_b},schema));
        auto empty = TableDefinition({}, schema);
        empty.empty_source = true;
        tables.emplace("empty", empty);
        const auto nonnull_file = root / "nonnull.parquet";
        write(nonnull_file, "(1,100),(9,900)");
        auto nonnull_schema = schema;
        for (auto &field : nonnull_schema) field.nullable = false;
        tables.emplace("nn", TableDefinition({nonnull_file}, nonnull_schema));
        const auto left = "read_parquet([" + sql_string(a.string()) + "," + sql_string(b.string()) + "])";
        const auto right = "read_parquet(" + sql_string(r.string()) + ")";
        if (pipeline_group == "boundaries" || pipeline_group == "codec") {
            if (pipeline_group == "boundaries") verify_pipeline_boundaries(tables);
            else {
                test::state_codec_contracts::aggregate_state_contracts();
                test::state_codec_contracts::file_read_error_contracts(root);
                test::state_codec_contracts::wide_integer_contracts();
                test::state_codec_contracts::struct_value_contracts();
            }
            fs::remove_all(root); return 0;
        }
        if (pipeline_group == "mapping" || pipeline_group == "errors" || pipeline_group == "partitioned-window") {
            {
                WorkerServer first({"127.0.0.1",0},"127.0.0.1",root/"worker-a");
                WorkerServer second({"127.0.0.1",0},"127.0.0.1",root/"worker-b");
                first.start(); second.start();
                if (pipeline_group == "mapping")
                    verify_pipeline_mapping(tables,root,first,second,db,left,right);
                else if (pipeline_group == "errors")
                    verify_pipeline_errors(tables,root,first,second,db,left,right);
                else verify_composite_window_execution(root,first,second,db);
            }
            fs::remove_all(root); return 0;
        }
        std::vector<Scenario> scenarios;
        if (pipeline_group == "joins") scenarios = make_pipeline_joins_scenarios(tables,root,db,left,right);
        else if (pipeline_group == "ordering") {
            verify_range_batch_contracts(db);
            verify_sampled_range_batch_contracts(db);
            verify_sampled_range_phases();
            scenarios = make_pipeline_ordering_scenarios(tables,root,db,left,right);
        }
        else if (pipeline_group == "global-window-state-exclude" || pipeline_group == "global-window-ordered-states")
            scenarios=make_pipeline_global_window_state_frame_scenarios(tables,left,pipeline_group == "global-window-ordered-states");
        else if (pipeline_group == "global-window-dynamic-tails" || pipeline_group == "global-window-range-tails")
            scenarios=make_pipeline_global_window_tail_scenarios(tables,left,pipeline_group == "global-window-range-tails");
        else if (pipeline_group == "global-window-halos")
            scenarios=make_pipeline_global_window_halo_scenarios(tables,left);
        else if (pipeline_group == "global-windows" || pipeline_group == "global-window-positions")
            scenarios=make_pipeline_global_windows_scenarios(tables,left,pipeline_group == "global-window-positions");
        else if (pipeline_group == "aggregates") scenarios = make_pipeline_aggregates_scenarios(tables,root,left);
        else if (pipeline_group == "aggregate-states") scenarios = make_pipeline_aggregate_states_scenarios(tables,root,db,left);
        else if (pipeline_group == "aggregate-finalize") scenarios = make_pipeline_aggregate_finalize_scenarios(tables,root,left);
        else if (pipeline_group == "aggregate-demand") scenarios = make_pipeline_aggregate_demand_scenarios(tables,root,db,left,right);
        else { verify_default_execution_regions(tables); verify_shared_region_execution(root);
            std::cerr<<"RUN basic scenario construction"<<std::endl;
            scenarios = make_pipeline_basic_scenarios(tables,left); }
        auto single_source_tables = tables;
        if (std::any_of(scenarios.begin(), scenarios.end(), [](const auto &scenario) {
                return scenario.window_fixture != WindowFixture::Original;
            })) {
            const auto single = root / "left single.parquet";
            db.query("COPY (SELECT * FROM " + left + ") TO " + sql_string(single.string()) + " (FORMAT PARQUET)");
            single_source_tables.at("l") = TableDefinition({single}, schema);
        }
        {
            FileBackedShuffleFixture file_outputs(std::any_of(scenarios.begin(), scenarios.end(), [](const auto &scenario) {
                return scenario.name == "full_global_match_ownership";
            }));
            WorkerServer first({"127.0.0.1",0},"127.0.0.1",root/"worker-a");
            WorkerServer second({"127.0.0.1",0},"127.0.0.1",root/"worker-b");
            file_outputs.restore();
            first.start(); second.start();
            if(pipeline_group=="execution")verify_shared_union_execution(tables,root,first,second,db);
            if(pipeline_group=="joins")verify_nested_loop_side_execution(tables,root,first,second,db,left,right);
            for (const auto &scenario : scenarios) {
                std::cout << "RUN " << scenario.name << std::endl;
                if (scenario.window_fixture == WindowFixture::RejectThenSingleSource) {
                    bool rejected = false;
                    try {
                        (void)compile_native_query(scenario.query, tables, 3, scenario.options);
                    } catch (const physical::PhysicalCapabilityUnavailable &error) {
                        rejected = std::string(error.what()).find("complete window would gather input rows into one task") !=
                            std::string::npos;
                    }
                    check(rejected, scenario.name + ": complete global Window accepted multiple raw source partitions");
                }
                const auto &execution_tables = scenario.window_fixture == WindowFixture::Original ? tables : single_source_tables;
                const auto plan = compile_native_query(scenario.query, execution_tables, 3, scenario.options);
                test::verify_validation_view(plan);
                check(!plan.stages.empty(), scenario.name + ": no stages");
                if (lemo::get_environment("LEMO_AUDIT_RANGE_TOPOLOGY") && scenario.name == "range_sort") {
                    for (const auto &stage : plan.stages) {
                        std::set<uint32_t> parents;
                        for (const auto &task : stage.tasks) for (const auto &input : task.inputs)
                            if (input.producer) parents.insert(input.producer->stage_id);
                        std::cout << "AUDIT_RANGE_TOPOLOGY stage=" << stage.id << " tasks=" << stage.tasks.size()
                                  << " ports=" << stage.tasks.front().output_ports.size() << " parents=";
                        for (auto parent : parents) std::cout << parent << ',';
                        if (stage.native_fragment && stage.native_fragment->range)
                            std::cout << " range_role=" << static_cast<int>(stage.native_fragment->range->role);
                        std::cout << std::endl;
                    }
                }
                if(scenario.name=="cartesian_six_pairs") {
                    const auto proof=expand_native_execution_regions_for_validation(plan);
                    std::set<uint32_t> parents;
                    for(const auto &stage:proof.stages) if(stage.native_fragment->format_version==53)
                        for(const auto &input:stage.tasks.front().inputs) if(input.producer)parents.insert(input.producer->stage_id);
                    check(!parents.empty(),"Cartesian recovery fixture has no selected parents");
                    test::verify_exchange_reuse_recovery(proof,root/"cartesian-recovery",parents);
                }
                if (pipeline_group == "ordering") verify_task_boundary_codecs(plan);
                if(pipeline_group=="global-windows" || pipeline_group=="global-window-positions" || pipeline_group=="global-window-halos" || pipeline_group=="global-window-dynamic-tails" || pipeline_group=="global-window-range-tails" || pipeline_group=="global-window-state-exclude" || pipeline_group=="global-window-ordered-states")verify_global_window_plan(plan,scenario.name);
                if(scenario.name.find("range_typed_")==0)
                    check(std::any_of(plan.stages.begin(),plan.stages.end(),[](const auto &stage) {
                        return stage.native_fragment && stage.native_fragment->range &&
                            stage.native_fragment->range->role==NativeRangeRole::Route;
                    }),"typed Range scenario silently fell back to Gather");
                for (const auto &stage : plan.stages)
                    check(stage.native_fragment.has_value(),
                        scenario.name + ": computation bypassed native physical lowering");
                std::optional<uint32_t> full_build_stage;
                FullJoinLossWorker full_loss{{{root/"worker-a",first.incarnation()},{root/"worker-b",second.incarnation()}}};
                auto &full_build_removed=full_loss.removed;
                SchedulingHooks join_hooks;
                std::map<uint32_t,std::set<uint32_t>> full_consumers;
                if(scenario.name=="full_global_match_ownership") {
                    auto &consumers=full_consumers;
                    for(const auto &stage:plan.stages)for(const auto &task:stage.tasks)
                        for(const auto &input:task.inputs)if(input.producer)
                            consumers[input.producer->stage_id].insert(stage.id);
                    for(const auto &stage:plan.stages)
                        if(stage.native_fragment->output_schema.size()==3 && consumers[stage.id].size()>1) {
                            check(!full_build_stage,"Full Join has ambiguous numbered build producers");full_build_stage=stage.id;
                        }
                    check(full_build_stage.has_value(),"Full Join numbered build is not shared across branches");
                    const auto proof=expand_native_execution_regions_for_validation(plan);
                    test::verify_exchange_reuse_recovery(proof,root/"full-match-recovery");
                    join_hooks.reserve=[&](const SchedulingWorker &,const TaskIdentity &identity) {
                        if(full_build_removed || !full_consumers[*full_build_stage].count(identity.stage_id))return true;
                        const auto producer=std::find_if(plan.stages.begin(),plan.stages.end(),
                            [&](const auto &stage){return stage.id==*full_build_stage;});
                        check(full_loss.lose(identity,*producer),"Full Join loss did not remove a selected numbered build output");return true;
                    };
                }
                test::RegisteredCoordinator coordinator(root/scenario.name, {first.endpoint(),second.endpoint()},{},join_hooks);
                if(!scenario.expected_error.empty()) {
                    bool oracle_failed=false,product_failed=false;
                    try{(void)rows(db,scenario.expected);}catch(const std::exception &error){
                        oracle_failed=std::string(error.what()).find(scenario.expected_error)!=std::string::npos;
                    }
                    try{(void)coordinator.execute(plan);}catch(const std::exception &error){
                        product_failed=std::string(error.what()).find(scenario.expected_error)!=std::string::npos;
                    }
                    check(oracle_failed && product_failed,scenario.name+": native frame error changed");
                    std::cout << "PASS " << scenario.name << std::endl;continue;
                }
                const auto result = coordinator.execute(plan);
                if(full_build_stage) {
                    check(full_build_removed,"Full Join repair scenario did not inject output loss");
                    const auto attempts=coordinator.attempts();
                    check(std::any_of(attempts.begin(),attempts.end(),[&](const auto &attempt) {
                        return attempt.identity.stage_id==*full_build_stage && attempt.identity.attempt_id>0;
                    }),"Full Join did not retry its lost numbered build");
                }
                auto actual = rows(db, "SELECT * FROM read_parquet(" + sql_string(result.string()) + ")");
                auto expected = rows(db, scenario.expected);
                if (scenario.name == "unordered_limit") {
                    check(actual.size() == 2, "unordered Limit did not consume one global slice");
                    for (const auto &row : actual) {
                        const auto found = std::find(expected.begin(), expected.end(), row);
                        check(found != expected.end(), "unordered Limit invented a row or duplicate");
                        expected.erase(found);
                    }
                } else {
                    if (!scenario.ordered) { std::sort(actual.begin(),actual.end()); std::sort(expected.begin(),expected.end()); }
                    check(actual == expected, scenario.name + ": result differs from DuckDB oracle");
                }
                std::cout << "PASS " << scenario.name << std::endl;
            }
        }
        fs::remove_all(root);
        return 0;
    } catch (const std::exception &error) {
        std::cerr << error.what() << "\nretained " << root << '\n';
        return 1;
    }
}
