#include "../expression_builders.hpp"
#include "../native_query_fixture.hpp"
#include "../native_task_fragment_fixture.hpp"
#include "fragment_port_contracts.hpp"
#include "private_state_contracts.hpp"
#include "grouping_input_contracts.hpp"
#include "cte_scope_contracts.hpp"
#include "exchange_reuse_contracts.hpp"
#include "exchange_reuse_recovery.hpp"
#include "evaluation_demand_contracts.hpp"
#include "optimizer_input_audit.hpp"
#include "source_statistics_contracts.hpp"
#include "state_codec_contracts.hpp"
#include "../registered_cluster_fixture.hpp"
#include "../../src/native_planning/row_domains.hpp"
#include <duckdb/main/database.hpp>
#include <duckdb/planner/logical_operator_visitor.hpp>
#include <duckdb/planner/expression_iterator.hpp>
#include <duckdb/planner/expression/bound_function_expression.hpp>
#include <duckdb/main/connection.hpp>
#include <duckdb/main/client_context.hpp>
#include <duckdb/planner/operator/logical_dummy_scan.hpp>
#include <duckdb/planner/operator/logical_get.hpp>
#include <duckdb/planner/expression/bound_constant_expression.hpp>
#include <duckdb/planner/operator/logical_comparison_join.hpp>
#include <duckdb/parser/statement/logical_plan_statement.hpp>
#include "cspark/cli/sql_execution.hpp"
#include "cspark/native_planning/physical.hpp"
#include "cspark/native_planning/task.hpp"
#include "cspark/executor/executor.hpp"
#include "cspark/table/table.hpp"
#include "cspark/worker/server.hpp"
#include <duckdb/common/types/data_chunk.hpp>
#include <algorithm>
#include <filesystem>
#include <iostream>
#include "cspark/master/planning.hpp"
#include "cspark/master/plan_comparison.hpp"
#include "cspark/master/coordinator_checkpoint.hpp"
#include "cspark/master/stage_execution.hpp"
#include "cspark/storage/immutable_file.hpp"
#include <map>
#include <optional>
#include <set>
#include <type_traits>
#include <unistd.h>

namespace {
using namespace cspark;
namespace fs = std::filesystem;
using Rows = std::vector<std::vector<std::optional<std::string>>>;
void check(bool value, const std::string &message) {
    if (!value) throw std::runtime_error(message);
}
// These fixtures have no business BLOBs. Every codec must belong to an
// external file column; a typed internal edge must contribute no codecs.
void verify_default_execution_regions(const TableCatalog &tables) {
    auto scan = test::scan_query_fixture("l",tables.at("l"));
    const auto k = test::query_column(scan,1,"k"), v = test::query_column(scan,1,"v");
    test::query_outputs(scan,{{"k",k},{"next",arithmetic_expression(ExpressionKind::Add,v,integer_expression(1))}});
    NativePlanningOptions options;
    options.optimizer.rules[NativeOptimizerRule::TopN] = false;
    const auto local = compile_native_query(scan,tables,3,options);
    check(local.stages.size() == 1 && local.stages.front().exchanges.empty() &&
        is_native_region(*local.stages.front().native_fragment), "Source/Project must execute in one default Stage");
    scan.native_blocks[0].order = {{k,false,false}};
    scan.native_blocks[0].has_slice = true; scan.native_blocks[0].limit = 2;
    const auto sorted = compile_native_query(scan,tables,3,options);
    check(sorted.stages.size() == 2, "Gather/Sort/Limit created an operator Stage");
    const auto sink = std::find_if(sorted.stages.begin(),sorted.stages.end(),
        [&](const auto &stage) { return stage.id == sorted.result_stage; });
    check(sink != sorted.stages.end() && is_native_region(*sink->native_fragment), "Sort and Limit did not share a region");
    const auto region = decode_native_region(*sink->native_fragment);
    check(region.nodes.size() >= 2 && sink->tasks.size() == 1, "complete sorted region lost its Single domain");
    const auto spec = plan_task_spec(sorted,*sink,sink->tasks.front(),{"region-contract",sink->id,0,0},"/region");
    check(required_task_protocol(spec) == 36 && !task_protocol_compatible(spec,35) &&
        task_protocol_compatible(spec,36), "region failed to gate old Workers");
    check(encode_task_spec(decode_task_spec(encode_task_spec(spec))) == encode_task_spec(spec), "region Task codec changed graph");
    const auto rejects = [&](auto action) {
        bool rejected = false; try { action(); } catch (const std::exception &) { rejected = true; }
        check(rejected,"invalid execution region was accepted");
    };
    rejects([&] {
        auto bad = region; bad.nodes.back().inputs.front().node = bad.nodes.size() + 1;
        bad.nodes.back().inputs.front().external = 0;
        (void)make_native_region(std::move(bad),sink->native_fragment->sources);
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
    std::cout << "PASS default execution regions and mandatory boundary contracts" << std::endl;
}
void verify_task_boundary_codecs(const ExecutionPlan &plan) {
    for (const auto &stage : plan.stages) {
        const auto verify = [&](const NativeTaskFragment &fragment) {
            duckdb::DuckDB database(nullptr); duckdb::Connection connection(database);
            auto body = restore_native_task_plan(connection, fragment);
            size_t packs = 0, unpacks = 0, input_blobs = 0, output_blobs = 0;
            const auto expression = [&](const auto &self, const duckdb::Expression &value) -> void {
                if (value.GetExpressionClass() == duckdb::ExpressionClass::BOUND_FUNCTION) {
                    const auto name = value.Cast<duckdb::BoundFunctionExpression>().Function().GetName().GetIdentifierName();
                    packs += name == native_state_pack || name == native_value_pack;
                    unpacks += name == native_state_unpack || name == native_value_unpack;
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
            for (const auto &source : fragment.sources) for (const auto &field : source.schema)
                input_blobs += field.type.kind == TypeKind::Blob;
            for (const auto &field : fragment.output_schema) output_blobs += field.type.kind == TypeKind::Blob;
            check(packs <= output_blobs && unpacks <= input_blobs,
                "Task contains transport codecs on an internal typed edge: stage=" + std::to_string(stage.id) +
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
struct Scenario {
    std::string name;
    NativeQuery query;
    std::string expected;
    bool ordered = false;
    NativePlanningOptions options;
};
void verify_fragment_local_ports(const TableCatalog &tables) {
    namespace p = cspark::physical;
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
    auto build=build_native_physical_query(query,tables);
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
    PhysicalBuildOptions options; options.buckets=3;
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
        check(wire.rfind("CSPARK_EXECUTION_PLAN 17\n",0)==0 &&
            encode_plan(decode_plan(wire,"composite-grouping"),"composite-grouping")==wire,
            "execution plan lost ordered composite Shuffle fields");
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
    // Check the actual selected phases, rather than requiring the old wide
    // transport limitation to reject every otherwise supported query.
    PhysicalBuildOptions states; states.state_aggregates = true;
    try {
        auto selected = build_native_physical_query(query, tables, states);
        std::set<p::PhysicalNodeKind> phases;
        for (const auto &entry : selected.plan.plan().nodes()) phases.insert(entry.second->kind());
        check(phases.count(p::PhysicalNodeKind::PartialAggregate) && phases.count(p::PhysicalNodeKind::MergeAggregate) &&
            phases.count(p::PhysicalNodeKind::FinalAggregate),
            "grouped finalization overrode an explicit state-aggregate selection");
    } catch (const p::PhysicalCapabilityUnavailable &error) {
        if (std::string(error.what()).find("aggregate has no selected native state codec") == std::string::npos) throw;
    }

}

NativeQuery aggregate_demand_query(const TableCatalog &tables, bool shared, const std::string &right="r",
                                 uint32_t precision=38, bool sorted=false) {
    auto query=test::scan_query_fixture("l",tables.at("l"));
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
        if(entry.second->kind()!=p::PhysicalNodeKind::SingleRegion)continue;
        const auto &node=dynamic_cast<const p::SingleRegionNode &>(*entry.second);
        if(node.parameters().semantic_families!=std::vector<std::string>{"aggregate_demand"})continue;
        ++domains;check(!node.inputs().empty(),"aggregate demand lost its finite business inputs");
        auto logical=build.session->copy_region(node.parameters().computation);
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
    auto build=build_native_physical_query(query,tables);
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
        if(request.kind==p::PhysicalNodeKind::CompleteAggregate) {
            check(request.partition_keys.size()==1,"wide grouping key lost its Hash requirement");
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
    query.native_blocks.push_back(std::move(outer)); query.native_root = 2; query.native_query_version = 20;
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
    reference.name = "__cspark_native_window"; reference.integer = 1;
    windowed.projections.push_back({"rk",std::make_shared<const BoundExpression>(reference)});
    windowed.output_schema.push_back({3,"rk",rank.type,true});
    test::verify_private_state_contracts(query,tables);
}

void reject_public_result_tampering(const TableCatalog &tables) {
    namespace p = cspark::physical;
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
    namespace p = cspark::physical;
    for (const auto kind : {p::PhysicalNodeKind::PartialAggregate,
                           p::PhysicalNodeKind::MergeAggregate, p::PhysicalNodeKind::FinalAggregate}) {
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
        else if (kind == p::PhysicalNodeKind::MergeAggregate)
            replacement = mutate(dynamic_cast<const p::MergeAggregateNode &>(*found->second));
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
    const auto found = std::find_if(build.plan.plan().nodes().begin(),build.plan.plan().nodes().end(),
        [](const auto &entry) { return entry.second->kind() == p::PhysicalNodeKind::MergeAggregate; });
    check(found != build.plan.plan().nodes().end(), "state fixture has no Merge phase");
    const auto &merge = dynamic_cast<const p::MergeAggregateNode &>(*found->second);
    std::vector<p::PhysicalNodePtr> replacements;
    replacements.push_back(std::make_unique<p::PartialAggregateNode>(merge.description(),merge.parameters()));
    build.plan.replace_nodes(std::move(replacements));
    auto prepared = p::prepare_physical_plan(std::move(build.plan));
    auto partitioned = p::lower_physical_partitions(prepared);
    bool rejected = false;
    try {
        p::lower_physical_stages(prepared,partitioned,[&](const p::FragmentRequest &request) {
            return encode_native_region(*build.session,request);
        });
    } catch (const p::InvalidPhysicalPlan &error) {
        if (std::string(error.what()) != "invalid_physical_plan: aggregate phase differs from native region") throw;
        rejected = true;
    }
    check(rejected, "Merge template accepted a forged Partial phase");
}
void verify_shared_read_identities(const TableCatalog &tables) {
    namespace p = cspark::physical;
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
    size_t reads = 0, boundaries = 0;
    for (const auto &entry : build.plan.plan().nodes()) {
        if (entry.second->kind() == p::PhysicalNodeKind::SharedBoundary) ++boundaries;
        if (entry.second->kind() != p::PhysicalNodeKind::SharedRead) continue;
        ++reads;
        const auto &node = *entry.second;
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
    check(reads == 2 && boundaries == 1,"shared identity fixture lost one producer or two reads");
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
    namespace p=cspark::physical;
    for(bool computed:{false,true}) {
        auto query=test::join_query_fixture(tables,"l","r");auto &block=query.native_blocks[0];
        auto key=test::query_column(query,1,"k");
        if(computed)key=arithmetic_expression(ExpressionKind::Add,key,integer_expression(1));
        block.aggregation=true;block.groups={key};block.grouping_sets={{0},{},{0}};
        block.aggregates={{"sum",{TypeKind::Double},{cast_expression(test::query_column(query,2,"v"),{TypeKind::Double})}}};
        test::query_outputs(query,{{"key",key},{"total",test::aggregate_reference({TypeKind::Double},1)}});
        auto build=build_native_physical_query(query,tables);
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
        auto build=build_native_physical_query(query,tables);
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
    BoundExpression reference{ExpressionKind::Scalar,{TypeKind::BigInt},true};reference.name="__cspark_native_subquery";reference.integer=1;
    outer.projections={{"n",std::make_shared<const BoundExpression>(reference)}};outer.output_schema=inner.output_schema;
    query.native_blocks={inner,outer};query.native_root=2;query.native_query_version=20;
    auto build=build_native_physical_query(query,tables);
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
    namespace p = cspark::physical;
    query.native_blocks.front().grouping_sets = {{0},{}};
    auto build = build_native_physical_query(query,tables);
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
                                const PhysicalBuildOptions &options = {}) {
    namespace p = cspark::physical;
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
                "invalid_physical_plan: typed parameter region is not declared by node") throw;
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
void verify_range_computation_contracts(const TableCatalog &tables) {
    namespace p = cspark::physical;
    auto query = test::scan_query_fixture("l",tables.at("l"));
    query.native_blocks[0].order = {{test::query_column(query,1,"v"),false,true}};
    PhysicalBuildOptions options; options.range_sort = true; options.buckets = 3;
    reject_changed_computation<p::RangeBoundsNode>(query,tables,p::PhysicalNodeKind::RangeBounds,
        [](auto &spec) { ++spec.bounds.value; },"Range Bounds identity",false,options);
    reject_changed_computation<p::RangeBoundsNode>(query,tables,p::PhysicalNodeKind::RangeBounds,
        [](auto &spec) { ++spec.buckets; },"Range Bounds buckets",false,options);
    reject_changed_computation<p::RangeRouteNode>(query,tables,p::PhysicalNodeKind::RangeRoute,
        [](auto &spec) { spec.order[0].descending = !spec.order[0].descending; },"Range Route direction",false,options);
    reject_changed_computation<p::RangeRouteNode>(query,tables,p::PhysicalNodeKind::RangeRoute,
        [](auto &spec) { spec.order[0].nulls_first = !spec.order[0].nulls_first; },"Range Route NULL order",false,options);
    auto build = build_native_physical_query(query,tables,options);
    auto prepared = p::prepare_physical_plan(std::move(build.plan)); auto partitions = p::lower_physical_partitions(prepared);
    p::lower_physical_stages(prepared,partitions,[&](const p::FragmentRequest &request) {
        if (request.kind == p::PhysicalNodeKind::RangeBounds || request.kind == p::PhysicalNodeKind::RangeRoute) {
            const auto reject = [&](p::FragmentRequest forged) {
                bool rejected = false;
                try { encode_native_region(*build.session,forged); } catch (const p::InvalidPhysicalPlan &) { rejected = true; }
                check(rejected,"Range request diverged from its selected Spec");
            };
            auto forged = request; forged.range->buckets++; reject(forged);
            forged = request; forged.range->keys[0].column_index = 99; reject(forged);
            forged = request; forged.range->data_port += 17; reject(forged);
            forged = request; forged.selected_node.reset(); reject(forged);
        }
        return encode_native_region(*build.session,request);
    });
}
void verify_remaining_computation_contracts(const TableCatalog &tables) {
    namespace p = cspark::physical;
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
    reject_changed_computation<p::SingleJoinNode>(single,tables,p::PhysicalNodeKind::SingleJoin,
        [](auto &spec) { spec.type = p::JoinType::Right; },"Single Join type");
    auto aggregate = aggregate_query(tables.at("l"),true);
    reject_changed_computation<p::CompleteAggregateNode>(aggregate,tables,p::PhysicalNodeKind::CompleteAggregate,
        [](auto &spec) {
            spec.groups.push_back(spec.groups[0]);
            // Keep the forged tuple structurally valid so this case still
            // reaches the frozen-computation boundary, not the width check.
            spec.hash->key_types.push_back(spec.hash->key_types.front());
            spec.hash->comparisons.push_back(spec.hash->comparisons.front());
        },"CompleteAggregate group list");
    reject_changed_computation<p::CompleteAggregateNode>(aggregate,tables,p::PhysicalNodeKind::CompleteAggregate,
        [](auto &spec) { ++spec.computation.region.value; },"CompleteAggregate computation",true);
    PhysicalBuildOptions states; states.state_aggregates = true;
    reject_changed_computation<p::PartialAggregateNode>(aggregate,tables,p::PhysicalNodeKind::PartialAggregate,
        [](auto &spec) { spec.groups.push_back(spec.groups[0]); },"PartialAggregate group list",false,states);
    reject_changed_computation<p::MergeAggregateNode>(aggregate,tables,p::PhysicalNodeKind::MergeAggregate,
        [](auto &spec) { spec.groups.push_back(spec.groups[0]); },"MergeAggregate group list",false,states);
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
    auto generator = values; generator.native_query_version = 22; auto &series = generator.native_blocks[0].inputs[0];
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
    namespace p = cspark::physical;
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
    query.native_blocks[0].order = {{test::query_column(query,1,"v"),false,false}};
    auto build = build_native_physical_query(query,tables);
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
                spec = node.parameters(); spec.input_order.clear();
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
    namespace p = cspark::physical;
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
    namespace p = cspark::physical;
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
    namespace p=cspark::physical;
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
    NativeQuery scalar;scalar.native_query_version=20;scalar.relational=LogicalPlan{};
    Schema schema={{1,"n",{TypeKind::BigInt},true}};
    NativeQueryBlock inner;inner.parent=2;
    NativeQueryInput values;values.alias="v";values.schema=schema;values.kind=NativeQueryInputKind::Values;
    values.rows={{integer_expression(1)},{integer_expression(2)}};
    inner.inputs={values};inner.joins={{1,0,0,NativeJoinKind::Inner,{}}};inner.join_root=1;
    inner.projections={{"n",bind_column(1,"v",schema,"n")}};inner.output_schema=schema;
    NativeQueryBlock outer;outer.subqueries={{NativeQuerySubqueryKind::Scalar,1,{}}};outer.output_schema=schema;
    BoundExpression reference{ExpressionKind::Scalar,{TypeKind::BigInt},true};reference.name="__cspark_native_subquery";reference.integer=1;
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
    namespace p=cspark::physical;
    auto query=test::scan_query_fixture("l",tables.at("l"));
    const auto computed=arithmetic_expression(ExpressionKind::Add,test::query_column(query,1,"k"),integer_expression(1));
    NativeQueryWindow call;call.function="count_star";call.type={TypeKind::BigInt};
    call.partitions={computed};call.order={{arithmetic_expression(ExpressionKind::Multiply,
        test::query_column(query,1,"v"),integer_expression(2)),true,false}};
    query.native_blocks[0].windows={call};
    BoundExpression reference{ExpressionKind::Scalar,call.type,true};
    reference.name="__cspark_native_window";reference.integer=1;
    test::query_outputs(query,{{"k",test::query_column(query,1,"k")},{"n",std::make_shared<const BoundExpression>(reference)}});
    auto build=build_native_physical_query(query,tables);
    const p::WindowNode *window=nullptr;
    for (const auto &entry:build.plan.plan().nodes())
        if(entry.second->kind()==p::PhysicalNodeKind::Window) window=&dynamic_cast<const p::WindowNode &>(*entry.second);
    check(window && window->inputs()[0].columns.size()>=4,"computed Window keys were not materialized");
    const auto &input=window->inputs()[0];const auto &spec=window->parameters();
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
    p::lower_physical_stages(prepared,partitioned,[&](const p::FragmentRequest &request) {
        if(request.kind==p::PhysicalNodeKind::Window) {
            auto forged=request;forged.inputs[0].bindings.pop_back();
            bool rejected=false;try { encode_native_region(*build.session,forged); }
            catch(const p::InvalidPhysicalPlan &) { rejected=true; }
            check(rejected,"encoder accepted missing computed-key binding");checked=true;
        }
        return encode_native_region(*build.session,request);
    });
    check(checked,"computed Window key encoder not exercised");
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
            {grouped,p::PhysicalNodeKind::CompleteAggregate},{sorted,p::PhysicalNodeKind::Sort},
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
    namespace p = cspark::physical;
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
        [](auto &spec) { spec.limit = 3; },"Limit count");
    reject_changed_computation<p::LimitNode>(limit,tables,p::PhysicalNodeKind::Limit,
        [](auto &spec) { ++spec.offset; },"Limit offset");
    reject_changed_computation<p::LimitNode>(limit,tables,p::PhysicalNodeKind::Limit,
        [](auto &spec) { spec.role = p::SliceRole::LocalCandidate; },"Limit role");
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
    reference.name = "__cspark_native_window"; reference.integer = 1;
    test::query_outputs(window,{{"k",test::query_column(window,1,"k")},
        {"n",std::make_shared<const BoundExpression>(reference)}});
    reject_changed_computation<p::WindowNode>(window,tables,p::PhysicalNodeKind::Window,
        [](auto &spec) { spec.order[0].descending = true; },"Window ordering");
    reject_changed_computation<p::WindowNode>(window,tables,p::PhysicalNodeKind::Window,
        [](auto &spec) { spec.partition_keys.clear(); },"Window partition keys");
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
    reject_changed_computation<p::DistinctNode>(distinct,tables,p::PhysicalNodeKind::Distinct,
        [](auto &spec) { spec.keys.pop_back(); },"Distinct key set");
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
    auto set = test::scan_query_fixture("l",tables.at("l"));
    NativeQueryBlock operation;
    operation.kind = NativeQueryKind::IntersectAll; operation.left = 1; operation.right = 2;
    operation.output_schema = set.native_blocks[0].output_schema;
    set.native_blocks = {set.native_blocks[0],set.native_blocks[0],operation}; set.native_root = 3;
    reject_changed_computation<p::SetOperationNode>(set,tables,p::PhysicalNodeKind::SetOperation,
        [](auto &spec) { spec.mode = p::SetMode::Except; },"SetOperation mode");
    reject_changed_computation<p::SetOperationNode>(set,tables,p::PhysicalNodeKind::SetOperation,
        [](auto &spec) { spec.all = !spec.all; },"SetOperation ALL");

    for (const auto &query : {sort,limit,window,distinct,ordered_distinct,set}) {
        auto build = build_native_physical_query(query,tables);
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
    namespace p = cspark::physical;
    check(NativePlanningOptions{}.auto_broadcast, "automatic broadcast default is disabled");
    tables.at("l").statistics = TableStatistics{7, 240};
    tables.at("r").statistics.reset();
    auto query = test::join_query_fixture(tables, "l", "r");
    for (bool enabled : {false, true}) {
        PhysicalBuildOptions options; options.join_strategy = JoinStrategy::Auto;
        auto build = build_native_physical_query(query, tables, options);
        size_t known = 0, missing = 0, joins = 0;
        for (const auto &entry : build.plan.plan().nodes()) {
            if (entry.second->kind() == p::PhysicalNodeKind::HashPartitionedJoin) {
                ++joins;
                check(!build.plan.plan().estimates().count({entry.first,0}), "Join inherited source statistics");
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
        auto optimized = p::optimize_physical_plan(std::move(build.plan), {enabled});
        auto prepared = p::prepare_physical_plan(std::move(optimized));
        check(prepared.plan().estimates().size() >= 2, "preparation lost source estimates");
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
    namespace p = cspark::physical;
    tables.at("l").statistics = TableStatistics{0, 240};
    tables.at("l").statistics->rows_known = false; // Size-only selection must not require rows.
    tables.at("r").statistics.reset();
    const auto query = test::join_query_fixture(tables, "l", "r");
    for (auto policy : {p::JoinSelectionPolicy::Auto,p::JoinSelectionPolicy::Shuffle,
                        p::JoinSelectionPolicy::BroadcastRight}) {
        for (bool enabled : {true,false}) {
            PhysicalBuildOptions options;
            options.join_strategy = policy == p::JoinSelectionPolicy::BroadcastRight ?
                JoinStrategy::BroadcastRight : JoinStrategy::Shuffle;
            auto build = build_native_physical_query(query, tables, options);
            p::PhysicalOptimizerOptions selection;
            selection.auto_broadcast = enabled; selection.join_policy = policy;
            const auto node_count = build.plan.plan().nodes().size();
            auto optimized = p::optimize_physical_plan(std::move(build.plan), selection);
            check(optimized.plan().nodes().size() == node_count &&
                optimized.plan().broadcast_candidates().size() == 1, "selection changed graph or lost candidate");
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
    auto unknown = build_native_physical_query(query, tables);
    auto optimized = p::optimize_physical_plan(std::move(unknown.plan));
    for (const auto &entry : optimized.plan().broadcast_candidates())
        check(!entry.second.build_port && entry.second.reason == "no-eligible-size",
            "unknown statistics did not retain Hash");
}
void verify_exchange_reuse_execution(TableCatalog tables, const fs::path &root,
    WorkerServer &first, WorkerServer &second, DuckDBExecutor &db, const std::string &left) {
    tables.at("l").statistics.reset();tables.at("r").statistics.reset();
    const auto file=tables.at("r").files.front();tables.at("r").files.push_back(file);
    const auto right="read_parquet(["+sql_string(file.string())+","+sql_string(file.string())+"])";
    for(bool broadcast:{false,true})for(bool null_safe:{false,true}) {
        auto query=test::join_query_fixture(tables,"l",broadcast?"r":"l",NativeJoinKind::Inner,null_safe);
        if(broadcast) {
            auto definition=tables.at("r");definition.files.clear();
            query.relational->relations.push_back({3,"r","t",definition});
            auto &block=query.native_blocks[0];block.inputs.push_back({3,0,"t",definition.schema});
            block.joins.push_back({3,0,0,NativeJoinKind::Inner,{}});
            block.joins.push_back({0,3,4,NativeJoinKind::Inner,test::join_key_fixture(
                test::query_column(query,2,"k"),test::query_column(query,3,"k"),null_safe)});
            block.join_root=5;
        }
        std::vector<BoundProjection> projections;
        for(unsigned input=1;input<=(broadcast?3u:2u);++input) {
            projections.push_back({"k"+std::to_string(input),test::query_column(query,input,"k")});
            projections.push_back({"v"+std::to_string(input),test::query_column(query,input,"v")});
        }
        test::query_outputs(query,projections);
        const std::string equality=null_safe?" IS NOT DISTINCT FROM ":" = ";
        const auto sql=broadcast ? "SELECT l.k,l.v,r.k,r.v,t.k,t.v FROM "+left+" l JOIN "+right+
            " r ON l.k"+equality+"r.k JOIN "+right+" t ON r.k"+equality+"t.k" :
            "SELECT l.k,l.v,r.k,r.v FROM "+left+" l JOIN "+left+" r ON l.k"+equality+"r.k";
        auto expected=rows(db,sql);std::sort(expected.begin(),expected.end());
        size_t baseline_stages=0,baseline_tasks=0,baseline_exchanges=0;
        for(bool enabled:{false,true})for(bool hash_reuse:{false,true}) {
            NativePlanningOptions options;options.exchange_reuse=enabled;options.reuse_hash_partitioning=hash_reuse;
            options.auto_broadcast=false;options.join_strategy=broadcast?JoinStrategy::BroadcastRight:JoinStrategy::Shuffle;
            options.optimizer.rules[NativeOptimizerRule::JoinOrder]=false;
            options.optimizer.rules[NativeOptimizerRule::BuildSideProbeSide]=false;
            options.optimizer.rules[NativeOptimizerRule::UnusedColumns]=false;
            const auto plan=compile_native_query(query,tables,3,options);
            size_t tasks=0,exchanges=0;
            for(const auto &stage:plan.stages){tasks+=stage.tasks.size();exchanges+=stage.exchanges.size();}
            if(!enabled){baseline_stages=plan.stages.size();baseline_tasks=tasks;baseline_exchanges=exchanges;}
            else {
                check(plan.stages.size()<baseline_stages && tasks<baseline_tasks && exchanges+1==baseline_exchanges,
                    "selected Exchange did not share its producer execution");
                check(plan.strategy_reason.find("exchange-reuse applied=1")!=std::string::npos,
                    "shared execution lost selected reference diagnostics");
            }
            const auto name="exchange-reuse-"+std::to_string(broadcast)+std::to_string(null_safe)+
                std::to_string(enabled)+std::to_string(hash_reuse);
            const auto persisted=decode_plan(encode_plan(plan,name),name);
            if (!null_safe && !hash_reuse) test::verify_exchange_reuse_recovery(persisted,root/(name+"-recovery"));
            test::RegisteredCoordinator coordinator(root/name,{first.endpoint(),second.endpoint()});
            const auto output=coordinator.execute(persisted);
            auto actual=rows(db,"SELECT * FROM read_parquet("+sql_string(output.string())+")");
            std::sort(actual.begin(),actual.end());
            check(actual==expected,"shared Exchange changed duplicate rows, NULL semantics or logical aliases");
        }
    }
}
void verify_hash_partition_reuse(TableCatalog tables, const fs::path &root,
    WorkerServer &first, WorkerServer &second, DuckDBExecutor &db, const std::string &left) {
    namespace p=physical;
    check(NativePlanningOptions{}.reuse_hash_partitioning,"Hash reuse default is disabled");
    tables.at("l").statistics.reset(); tables.at("r").statistics.reset();
    const auto file=tables.at("r").files.front();
    tables.at("r").files.push_back(file); // Bag multiplicity and repeated input occurrences.
    const auto right="read_parquet(["+sql_string(file.string())+","+sql_string(file.string())+"])";
    struct ReuseCase { bool null_safe,right_key,both,computed; };
    const std::vector<ReuseCase> cases{{false,false,false,false},{false,true,false,false},
        {true,false,false,false},{true,true,false,false},{false,true,true,false},
        {true,true,true,false},{false,false,false,true}};
    for(const auto &scenario:cases) {
        const auto null_safe=scenario.null_safe,right_key=scenario.right_key;
        auto query=test::join_query_fixture(tables,"l","r",NativeJoinKind::Inner,null_safe);
        auto retained_key=test::query_column(query,right_key?2:1,"k");
        if(scenario.computed)retained_key=arithmetic_expression(ExpressionKind::Add,retained_key,integer_expression(1));
        test::query_outputs(query,{{"key_alias",retained_key},
            {"v",test::query_column(query,1,"v")}});
        auto &inner=query.native_blocks[0]; inner.parent=2;
        inner.filter=comparison_expression(">",test::query_column(query,1,"v"),integer_expression(0));
        TableDefinition fixed({},tables.at("r").schema);fixed.snapshot=tables.at("r").snapshot;
        query.relational->relations.push_back({3,"r","t",fixed});
        NativeQueryBlock outer;outer.inputs={{0,1,"j",inner.output_schema},{3,0,"t",fixed.schema}};
        const auto key=bind_column(1,"j",inner.output_schema,"key_alias");
        const auto value=bind_column(1,"j",inner.output_schema,"v");
        const auto third=bind_column(2,"t",fixed.schema,"k");
        outer.joins={{1,0,0,NativeJoinKind::Inner,{}},{2,0,0,NativeJoinKind::Inner,{}},
            {0,1,2,NativeJoinKind::Inner,test::join_key_fixture(key,third,null_safe)}};
        outer.join_root=3;outer.projections={{"key_alias",key},{"v",value}};outer.output_schema=inner.output_schema;
        if(scenario.both) {
            auto other=inner;other.parent=3;inner.parent=3;
            query.relational->relations.back()={3,"l","s",TableDefinition({},tables.at("l").schema)};
            query.relational->relations.push_back({4,"r","r",fixed});
            other.inputs[0].source=3;other.inputs[1].source=4;
            outer.inputs[1]={0,2,"t",other.output_schema};
            const auto other_key=bind_column(2,"t",other.output_schema,"key_alias");
            outer.joins.back().condition=test::join_key_fixture(key,other_key,null_safe);
            query.native_blocks.push_back(other);
        }
        query.native_blocks.push_back(outer);query.native_root=scenario.both?3:2;query.native_query_version=20;
        size_t baseline=0;
        for(bool enabled:{false,true}) for(bool auto_broadcast:{false,true}) {
            NativePlanningOptions options; options.reuse_hash_partitioning=enabled;
            options.auto_broadcast=auto_broadcast;
            options.optimizer.rules[NativeOptimizerRule::JoinOrder]=false;
            options.optimizer.rules[NativeOptimizerRule::BuildSideProbeSide]=false;
            const auto plan=compile_native_query(query,tables,3,options);
            size_t exchanges=0;
            for(const auto &stage:plan.stages) for(const auto &exchange:stage.exchanges) if(exchange.kind==ExchangeKind::Hash) ++exchanges;
            if(!enabled) baseline=exchanges;
            else check(exchanges+(scenario.computed?0:scenario.both?2:1)==baseline,
                "retained key removed the wrong number of chained Join Shuffles");
            if(enabled && !scenario.computed && !auto_broadcast) {
                auto missing=expand_native_execution_regions_for_validation(plan); bool removed=false;
                for(auto &stage:missing.stages) if(!stage.native_fragment->output_lineage.empty()) {
                    stage.native_fragment->output_lineage.clear();stage.native_fragment->format_version=stage.native_fragment->join_keys?17:2;
                    removed=true;break;
                }
                bool rejected=false;try{validate_plan(missing);}catch(const std::exception &){rejected=true;}
                check(removed && rejected,"Narrow Hash input accepted missing lineage");
                auto wrong_buckets=expand_native_execution_regions_for_validation(plan);bool rotated=false;
                for(auto &stage:wrong_buckets.stages) {
                    if(stage.native_fragment->partitioning.scope!=NativePartitionScope::HashJoin)continue;
                    bool narrow=false;
                    for(auto &task:stage.tasks) for(const auto &port:task.input_ports) if(port.kind==PartitionReadKind::Narrow) {
                        for(auto index:port.inputs) task.inputs[index].producer->task_id=(task.inputs[index].producer->task_id+1)%3;
                        narrow=true;
                    }
                    if(narrow){rotated=true;break;}
                }
                rejected=false;try{validate_plan(wrong_buckets);}catch(const std::exception &){rejected=true;}
                check(rotated && rejected,"permuted Narrow buckets passed Hash Join validation");
                auto forged=expand_native_execution_regions_for_validation(plan);bool changed=false;
                for(auto &stage:forged.stages) if(!stage.native_fragment->output_lineage.empty()) {
                    auto &lineage=stage.native_fragment->output_lineage.front();
                    const auto &source=stage.native_fragment->sources.front();
                    const auto alternate=std::find_if(source.schema.begin(),source.schema.end(),[&](const auto &f){
                        return f.id!=lineage.source.field && f.type==stage.native_fragment->output_schema.front().type;});
                    if(alternate==source.schema.end())continue;
                    lineage.source={source.port,alternate->id};
                    duckdb::DuckDB database(nullptr);duckdb::Connection connection(database);
                    bool refused=false;try{(void)restore_native_task_plan(connection,*stage.native_fragment);}
                    catch(const std::exception &error){refused=std::string(error.what()).find("lineage")!=std::string::npos;}
                    check(refused,"native payload accepted forged direct column lineage");changed=true;break;
                }
                check(changed,"fixture did not test native lineage payload mismatch");
            }
            const auto name="hash-reuse-"+std::to_string(null_safe)+std::to_string(right_key)+
                std::to_string(enabled)+std::to_string(auto_broadcast)+std::to_string(scenario.both)+std::to_string(scenario.computed);
            test::RegisteredCoordinator coordinator(root/name,{first.endpoint(),second.endpoint()});
            const auto persisted=decode_plan(encode_plan(plan,name),name);
            const auto output=coordinator.execute(persisted);
            const auto equality=null_safe?" IS NOT DISTINCT FROM ":" = ";
            const std::string chosen=scenario.computed?"(l.k+1)":right_key?"r.k":"l.k";
            const auto other_sql=scenario.both?"(SELECT r.k AS k,l.v FROM "+left+" l JOIN "+right+
                " r ON l.k"+equality+"r.k WHERE l.v>0)":right;
            auto expected=rows(db,"SELECT "+chosen+",l.v FROM "+left+" l JOIN "+right+
                " r ON l.k"+equality+"r.k JOIN "+other_sql+" t ON "+chosen+equality+"t.k WHERE l.v>0");
            auto actual=rows(db,"SELECT * FROM read_parquet("+sql_string(output.string())+")");
            std::sort(expected.begin(),expected.end());std::sort(actual.begin(),actual.end());
            check(actual==expected,"Hash reuse changed NULL or duplicate row semantics");
        }
    }
}
void verify_narrow_map_execution(TableCatalog tables, const fs::path &root,
    WorkerServer &first, WorkerServer &second, DuckDBExecutor &db, const std::string &left) {
    tables.at("l").statistics.reset(); tables.at("r").statistics = TableStatistics{4,240};
    auto query = test::join_query_fixture(tables,"l","r");
    TableDefinition definition({},tables.at("r").schema); definition.snapshot = tables.at("r").snapshot;
    query.relational->relations.push_back({3,"r","t",definition});
    auto &block = query.native_blocks.front(); block.inputs.push_back({3,0,"t",definition.schema});
    block.joins.push_back({3,0,0,NativeJoinKind::Inner,{}});
    block.joins.push_back({0,3,4,NativeJoinKind::Inner,test::join_key_fixture(
        test::query_column(query,1,"k"),test::query_column(query,3,"k"))}); block.join_root = 5;
    test::query_outputs(query,{{"k",test::query_column(query,1,"k")},
        {"lv",test::query_column(query,1,"v")},{"rv",test::query_column(query,2,"v")},
        {"tv",test::query_column(query,3,"v")}});
    const auto right = "read_parquet("+sql_string(tables.at("r").files.front().string())+")";
    auto expected = rows(db,"SELECT l.k,l.v,r.v,t.v FROM "+left+" l JOIN "+right+
        " r ON l.k=r.k JOIN "+right+" t ON l.k=t.k"); std::sort(expected.begin(),expected.end());
    for (bool aggregate : {false,true}) {
        if (aggregate) {
            const auto key = test::query_column(query,1,"k");
            block.aggregation = true; block.groups = {key};
            block.aggregates = {{"sum",{TypeKind::Double},{cast_expression(test::query_column(query,1,"v"),{TypeKind::Double})}}};
            test::query_outputs(query,{{"k",key},{"total",test::aggregate_reference({TypeKind::Double},1)}});
            expected = rows(db,"SELECT l.k,sum(l.v::DOUBLE) FROM "+left+" l JOIN "+right+
                " r ON l.k=r.k JOIN "+right+" t ON l.k=t.k GROUP BY l.k");
            std::sort(expected.begin(),expected.end());
        }
        size_t unfused = 0;
        for (bool enabled : {true}) {
            NativePlanningOptions options; options.state_aggregates = aggregate;
            options.optimizer.rules[NativeOptimizerRule::JoinOrder] = false;
            options.optimizer.rules[NativeOptimizerRule::BuildSideProbeSide] = false;
            auto plan = compile_native_query(query,tables,3,options);
            const auto proof = expand_native_execution_regions_for_validation(plan);
            check(plan.stages.size() < proof.stages.size(), "default regions retained operator Stages");
            bool map = false, partial = false;
            for (const auto &stage : plan.stages) if (is_native_region(*stage.native_fragment)) {
                const auto region = decode_native_region(*stage.native_fragment);
                size_t builds = 0;
                for (const auto &node : region.nodes) {
                    builds += node.fragment.partitioning.scope == NativePartitionScope::BroadcastJoin;
                    partial |= node.fragment.partitioning.scope == NativePartitionScope::PartialAggregate;
                }
                if (builds == 2) {
                    map = true;
                    for (const auto &task : stage.tasks)
                        check(std::any_of(task.input_ports.begin(),task.input_ports.end(),[](const auto &port) {
                            return port.kind == PartitionReadKind::Source;
                        }), "region probe still requires an intermediate source file");
                }
            }
            check(map, "default region did not contain the two selected broadcast Joins");
            check(!aggregate || partial, "map-side aggregate retained a separate Join output");
            verify_task_boundary_codecs(plan);
            std::string query_id = "map-contract";
            const auto wire = encode_plan(plan,query_id);
            plan = decode_plan(wire,query_id);
            test::RegisteredCoordinator coordinator(root/((enabled?"map-pipeline-on":"map-pipeline-off")+std::string(aggregate?"-aggregate":"-join")),
                {first.endpoint(),second.endpoint()});
            const auto output = coordinator.execute(plan);
            auto actual = rows(db,"SELECT * FROM read_parquet("+sql_string(output.string())+")");
            std::sort(actual.begin(),actual.end());check(actual==expected,"Map pipeline changed duplicate/NULL Join semantics");
            if (enabled) {
                auto bad = plan;
                for (auto &stage : bad.stages) if (is_native_region(*stage.native_fragment)) {
                    for (auto &task : stage.tasks) for (auto &port : task.input_ports)
                        if (port.kind == PartitionReadKind::Broadcast) { port.kind=PartitionReadKind::Narrow; break; }
                    break;
                }
                bool rejected = false;try { validate_plan(bad); } catch (const std::invalid_argument &) { rejected=true; }
                check(rejected,"Map pipeline accepted an incomplete build domain");
            }
        }
    }
    std::cout << "PASS narrow Map Join/partial aggregate execution and proof boundaries" << std::endl;
}
void verify_union_pipeline_execution(const TableCatalog &tables, const fs::path &root,
    WorkerServer &first, WorkerServer &second, DuckDBExecutor &db, const std::string &left) {
    auto query = test::scan_query_fixture("l",tables.at("l"));
    auto a = query.native_blocks.front(), b = a;
    const auto key = test::query_column(query,1,"k");
    a.filter = comparison_expression(">",key,integer_expression(1));
    b.filter = comparison_expression("<",key,integer_expression(3));
    NativeQueryBlock combined; combined.kind = NativeQueryKind::UnionAll;
    combined.left = 1; combined.right = 2; combined.output_schema = a.output_schema;
    query.native_blocks = {a,b,combined}; query.native_root = 3;
    auto expected = rows(db,"SELECT * FROM "+left+" WHERE k>1 UNION ALL SELECT * FROM "+left+" WHERE k<3");
    std::sort(expected.begin(),expected.end());
    size_t unfused = 0;
    for (bool enabled : {true}) {
        NativePlanningOptions options; options.exchange_reuse = false;
        auto plan = compile_native_query(query,tables,3,options);
        if (!enabled) unfused = plan.stages.size();
        else {
            check(plan.stages.size() < expand_native_execution_regions_for_validation(plan).stages.size(),"Union region retained branch copy Stages");
            check(std::any_of(plan.stages.begin(),plan.stages.end(),[](const auto &stage){
                return !stage.native_variants.empty();}),"Union lost heterogeneous branch computations");
        }
        const std::string id = "union-pipeline";
        const auto wire = encode_plan(plan,id);
        if (enabled) check(wire.rfind("CSPARK_EXECUTION_PLAN 15\n",0)==0,"Union missing versioned Task computations");
        plan = decode_plan(wire,id);
        if (enabled) {
            auto sparse = plan; sparse.stages.back().tasks.front().partition_id = UINT32_MAX;
            const auto restored = decode_plan(encode_plan(sparse,id),id);
            check(restored.stages.back().tasks.front().partition_id == UINT32_MAX,
                "Union codec truncated a sparse parent partition identity");
            auto bad = plan; bad.stages.back().tasks.front().native_variant = 129;
            bool rejected = false; try { validate_plan(bad); } catch (const std::exception &) { rejected = true; }
            check(rejected,"Union accepted an unknown Task computation");
        }
        test::RegisteredCoordinator coordinator(root/(enabled?"union-pipeline-on":"union-pipeline-off"),
            {first.endpoint(),second.endpoint()});
        const auto output = coordinator.execute(plan);
        auto actual = rows(db,"SELECT * FROM read_parquet("+sql_string(output.string())+")");
        std::sort(actual.begin(),actual.end()); check(actual==expected,"Union pipeline changed branch filters or duplicate rows");
    }
    // Grouped branches retain independent bucket domains after Union
    // concatenates their Task computations.
    auto singleton = tables;
    auto grouped = aggregate_query(singleton.at("l"),true);
    auto ga = grouped.native_blocks.front(), gb = ga;
    const auto gk = test::query_column(grouped,1,"k");
    ga.filter = comparison_expression(">",gk,integer_expression(1));
    gb.filter = comparison_expression("<",gk,integer_expression(3));
    NativeQueryBlock gu; gu.kind = NativeQueryKind::UnionAll;
    gu.left = 1; gu.right = 2; gu.output_schema = ga.output_schema;
    grouped.native_blocks = {ga,gb,gu}; grouped.native_root = 3;
    NativePlanningOptions grouped_options; grouped_options.exchange_reuse = false;
    const auto complete = compile_native_query(grouped,singleton,3,grouped_options);
    bool complete_branch = false;
    for (const auto &stage : expand_native_execution_regions_for_validation(complete).stages) if (stage.tasks.size()>1)
        for (const auto &task : stage.tasks) if (plan_native_fragment(stage,task).partitioning.scope==NativePartitionScope::HashAggregate)
            complete_branch |= std::any_of(task.input_ports.begin(),task.input_ports.end(),[](const auto &port) {
                return port.kind==PartitionReadKind::Shuffle;
            });
    check(complete_branch,"Union did not exercise grouped aggregate branch domains");
    test::RegisteredCoordinator grouped_coordinator(root/"union-complete-branches",{first.endpoint(),second.endpoint()});
    const auto output = grouped_coordinator.execute(complete);
    const auto one = left;
    auto grouped_expected = rows(db,"SELECT k,sum(v::DOUBLE) FROM "+one+" WHERE k>1 GROUP BY k UNION ALL SELECT k,sum(v::DOUBLE) FROM "+one+" WHERE k<3 GROUP BY k");
    auto grouped_actual = rows(db,"SELECT * FROM read_parquet("+sql_string(output.string())+")");
    std::sort(grouped_expected.begin(),grouped_expected.end()); std::sort(grouped_actual.begin(),grouped_actual.end());
    check(grouped_actual==grouped_expected,"Union lost complete-group or branch multiplicity semantics");
    auto incomplete = expand_native_execution_regions_for_validation(complete);
    bool changed = false;
    for (auto &stage : incomplete.stages) if (!changed && std::all_of(stage.tasks.begin(),stage.tasks.end(),[](const auto &task) {
        return std::all_of(task.input_ports.begin(),task.input_ports.end(),[](const auto &port){return port.kind==PartitionReadKind::Source;});
    })) {
        auto extra = stage.tasks.front(); extra.id = 999;
        stage.tasks.push_back(std::move(extra)); changed = true;
    }
    check(changed,"complete branch fixture lost its source producer");
    bool rejected = false; try { validate_plan(incomplete); } catch (const std::invalid_argument &) { rejected = true; }
    check(rejected,"Union accepted an incomplete branch as a complete aggregate domain");
    std::cout << "PASS heterogeneous Union pipeline execution and saved Task variants" << std::endl;
}
void verify_composable_optimizations(const TableCatalog &tables, const fs::path &root,
    WorkerServer &first, WorkerServer &second, DuckDBExecutor &db,
    const std::string &left, const std::string &right) {
    // Three independently bound copies of a computation. Only the second and
    // third are build results: sharing them requires canonicalizing the Join.
    auto inner = test::join_query_fixture(tables,"l","r");
    auto query = test::join_query_fixture(tables,"l","l");
    auto outer = query.native_blocks.front();
    outer.inputs = {{0,1,"s",inner.native_blocks.front().output_schema},
        {0,2,"r",inner.native_blocks.front().output_schema}, {0,3,"t",inner.native_blocks.front().output_schema}};
    outer.joins.push_back({3,0,0,NativeJoinKind::Inner,{}});
    outer.joins.push_back({0,3,4,NativeJoinKind::Inner,
        comparison_expression("=",bind_column(2,"r",outer.inputs[1].schema,"k"),bind_column(3,"t",outer.inputs[2].schema,"k"))});
    outer.join_root = 5;
    query.relational = inner.relational;
    query.native_blocks = {inner.native_blocks.front(),inner.native_blocks.front(),inner.native_blocks.front(),outer};
    query.native_root = 4;
    for (bool changed : {false,true}) {
        auto candidate = query;
        if (changed) candidate.native_blocks[1].joins.back().condition = boolean_expression(ExpressionKind::And,
            {candidate.native_blocks[1].joins.back().condition,
             comparison_expression("<",test::query_column(inner,1,"v"),test::query_column(inner,2,"v"))});
        PhysicalBuildOptions options; options.buckets = 3; options.join_strategy = JoinStrategy::BroadcastRight;
        options.optimizer.rules[NativeOptimizerRule::JoinOrder] = false;
        options.optimizer.rules[NativeOptimizerRule::BuildSideProbeSide] = false;
        auto build = build_native_physical_query(candidate,tables,options);
        auto prepared = physical::prepare_physical_plan(std::move(build.plan));
        const auto partitions = physical::lower_physical_partitions(prepared);
        const auto analysis = analyze_native_exchange_reuse(*build.session,prepared,partitions);
        size_t joined_builds = 0;
        for (const auto &reuse : analysis.candidates) {
            auto id = prepared.plan().node(reuse.requested.node).inputs().front().producer.node;
            while (prepared.plan().node(id).kind() == physical::PhysicalNodeKind::PartitionLocal)
                id = prepared.plan().node(id).inputs().front().producer.node;
            joined_builds += prepared.plan().node(id).kind() == physical::PhysicalNodeKind::BroadcastJoin;
        }
        check(changed ? joined_builds == 0 : joined_builds > 0,
            "canonical Join result reuse ignored repeated computation or residual predicate");
    }
    const auto joined = "(SELECT l.k,l.v FROM "+left+" l JOIN "+right+" r ON l.k=r.k)";
    auto expected = rows(db,"SELECT a.k,a.v FROM "+joined+" a JOIN "+joined+" b ON a.k=b.k JOIN "+joined+" c ON b.k=c.k");
    std::sort(expected.begin(),expected.end());
    for (bool reuse : {false,true}) {
        NativePlanningOptions options; options.exchange_reuse = reuse; options.join_strategy = JoinStrategy::BroadcastRight;
        options.optimizer.rules[NativeOptimizerRule::JoinOrder] = false;
        options.optimizer.rules[NativeOptimizerRule::BuildSideProbeSide] = false;
        auto plan = compile_native_query(query,tables,3,options);
        test::RegisteredCoordinator coordinator(root/(reuse?"canonical-join-on":"canonical-join-off"),{first.endpoint(),second.endpoint()});
        const auto output = coordinator.execute(plan);
        auto actual = rows(db,"SELECT * FROM read_parquet("+sql_string(output.string())+")");
        std::sort(actual.begin(),actual.end()); check(actual==expected,"canonical Join reuse changed NULL/duplicate multiplicity");
    }
    // Union's grouped branch computations are independent read groups, even
    // after their result is attached directly to a new Shuffle writer.
    auto aggregate = aggregate_query(tables.at("l"),true);
    auto a = aggregate.native_blocks.front(), b = a;
    a.filter = comparison_expression(">",test::query_column(aggregate,1,"k"),integer_expression(1));
    b.filter = comparison_expression("<",test::query_column(aggregate,1,"k"),integer_expression(3));
    NativeQueryBlock united; united.kind = NativeQueryKind::UnionAll;
    united.left = 1; united.right = 2; united.output_schema = a.output_schema;
    auto final = test::scan_query_fixture("l",TableDefinition({},a.output_schema));
    auto &finish = final.native_blocks.front(); finish.aggregation = true;
    finish.groups = {test::query_column(final,1,"k")};
    finish.aggregates = {{"sum",{TypeKind::Double},{test::query_column(final,1,"total")}}};
    test::query_outputs(final,{{"k",test::query_column(final,1,"k")},{"total",test::aggregate_reference({TypeKind::Double},1)}});
    finish.inputs.front().source = 0; finish.inputs.front().query = 3;
    aggregate.native_blocks = {a,b,united,finish}; aggregate.native_root = 4;
    NativePlanningOptions options; options.exchange_reuse = false;
    const auto plan = compile_native_query(aggregate,tables,8,options);
    const auto branch = std::find_if(plan.stages.begin(),plan.stages.end(),[](const auto &stage){
        return stage.shuffle_reads.size()>1 && !stage.exchanges.empty();
    });
    check(branch != plan.stages.end(),"Union fusion lost independent read groups before output Exchange");
    auto corrupt = plan;
    auto &bad = *std::find_if(corrupt.stages.begin(),corrupt.stages.end(),[&](const auto &stage){return stage.id == branch->id;});
    ++bad.tasks.front().native_variant;
    const auto different = [&](const ExecutionPlan &candidate) {
        try { return !same_adaptive_plan(plan,candidate); }
        catch (const std::exception &) { return true; }
    };
    check(different(corrupt),"adaptive snapshot ignored Task variant selection");
    if (!bad.native_variants.empty()) {
        bad = *branch; bad.native_variants.front().output_schema.front().name += "_changed";
        check(different(corrupt),"adaptive snapshot ignored variant computations");
    }
    auto answer = rows(db,"SELECT k,sum(total) FROM (SELECT k,sum(v::DOUBLE) total FROM "+left+
        " WHERE k>1 GROUP BY k UNION ALL SELECT k,sum(v::DOUBLE) total FROM "+left+" WHERE k<3 GROUP BY k) x GROUP BY k");
    std::sort(answer.begin(),answer.end());
    for (bool enabled : {false,true}) {
        NetworkOptions runtime; runtime.aqe_rules.coalesce = enabled;
        std::set<uint32_t> dispatched;
        SchedulingHooks hooks; hooks.reserve = [&](const SchedulingWorker &,const TaskIdentity &id) {
            if (id.stage_id == branch->id) dispatched.insert(id.task_id); return true;
        };
        const auto job = root/(enabled?"branch-coalesce-on":"branch-coalesce-off");
        test::RegisteredCoordinator coordinator(job,{first.endpoint(),second.endpoint()},runtime,hooks);
        const auto output = coordinator.execute(decode_plan(encode_plan(plan,"branch-read"),"branch-read"));
        check(dispatched.size() == (enabled?branch->shuffle_reads.size():branch->tasks.size()),
            "independent branch Shuffle reads did not coalesce before output Exchange");
        auto actual = rows(db,"SELECT * FROM read_parquet("+sql_string(output.string())+")");
        std::sort(actual.begin(),actual.end()); check(actual == answer,"branch coalesce/output remapping changed results");
    }
    std::cout<<"PASS canonical Join builds and independent Union Shuffle reads with output Exchange"<<std::endl;
}
void verify_variable_size_broadcast(const fs::path &root, WorkerServer &first,
    WorkerServer &second, DuckDBExecutor &db) {
    namespace p = cspark::physical;
    const auto left = root/"size-left.parquet", right = root/"size-right.parquet";
    db.query("COPY (SELECT * FROM (VALUES (1::BIGINT,'one'::VARCHAR,'x'::BLOB),(1,'duplicate','y'),(2,'two','z'),(NULL,'null','n')) t(k,v,payload)) TO " + sql_string(left.string()) + " (FORMAT PARQUET)");
    db.query("COPY (SELECT * FROM (VALUES (1::BIGINT,'match'::VARCHAR,'p'::BLOB),(1,'again','q'),(3,'other','r')) t(k,v,payload)) TO " + sql_string(right.string()) + " (FORMAT PARQUET)");
    TableCatalog tables{{"l",discover_parquet_table({left,left})},{"r",discover_parquet_table({right})}};
    tables.at("l").statistics->data_bytes = 100000000;
    tables.at("r").statistics->data_bytes = 20000;
    ColumnStatistics text; text.type = tables.at("r").schema[1].type; text.average_width = 80;
    tables.at("r").statistics->columns[2] = text;
    auto scan = build_native_physical_query(test::scan_query_fixture("r",tables.at("r")),tables);
    const auto &scan_estimate = scan.plan.plan().estimates().at(scan.plan.plan().result().root);
    check(scan_estimate.average_widths.size() == 1 && scan_estimate.average_widths.begin()->second == 80,
        "provided source average length did not reach the physical estimate");
    for (bool enabled : {false,true}) {
        auto query = test::join_query_fixture(tables,"l","r");
        test::query_outputs(query,{{"k",test::query_column(query,1,"k")},
            {"lv",test::query_column(query,1,"v")},{"rv",test::query_column(query,2,"v")}});
        NativePlanningOptions options; options.auto_broadcast = enabled;
        options.optimizer.rules[NativeOptimizerRule::JoinOrder] = false;
        options.optimizer.rules[NativeOptimizerRule::BuildSideProbeSide] = false;
        const auto plan = compile_native_query(query,tables,3,options);
        size_t broadcasts = 0;
        for (const auto &stage : expand_native_execution_regions_for_validation(plan).stages) if (stage.native_fragment &&
            stage.native_fragment->partitioning.scope == NativePartitionScope::BroadcastJoin) ++broadcasts;
        check(broadcasts == (enabled ? 1U : 0U),"VARCHAR/BLOB source did not respect automatic broadcast selection");
        test::RegisteredCoordinator coordinator(root/(enabled ? "variable-broadcast-on" : "variable-broadcast-off"),
            {first.endpoint(),second.endpoint()});
        const auto output = coordinator.execute(plan);
        auto actual = rows(db,"SELECT * FROM read_parquet("+sql_string(output.string())+")");
        auto expected = rows(db,"SELECT l.k,l.v,r.v FROM read_parquet(["+sql_string(left.string())+","+
            sql_string(left.string())+"]) l JOIN read_parquet("+sql_string(right.string())+") r ON l.k=r.k");
        std::sort(actual.begin(),actual.end()); std::sort(expected.begin(),expected.end());
        check(actual == expected,"variable-size broadcast changed NULL/duplicate result bag");
    }
    // An IN subquery creates a real native Semi Join. Its result must retain a
    // usable estimate without claiming that every preserved-side row matched.
    auto query = test::join_query_fixture(tables,"l","r");
    auto owner = query.native_blocks.front();
    NativeQueryBlock inner; inner.parent = 2; inner.inputs = {owner.inputs[1]};
    inner.joins = {{1,0,0,NativeJoinKind::Inner,{}}}; inner.join_root = 1;
    inner.projections = {{"k",bind_column(1,"r",tables.at("r").schema,"k")}};
    inner.output_schema = {{1,"k",{TypeKind::BigInt},true}};
    owner.inputs.resize(1); owner.joins = {{1,0,0,NativeJoinKind::Inner,{}}}; owner.join_root = 1;
    BoundExpression rhs{ExpressionKind::Scalar,{TypeKind::BigInt},true};
    rhs.name = "__cspark_native_subquery_column"; rhs.integer = 1;
    owner.subqueries = {{NativeQuerySubqueryKind::Any,1,comparison_expression("=",
        test::query_column(query,1,"k"),std::make_shared<const BoundExpression>(rhs))}};
    BoundExpression reference{ExpressionKind::Scalar,{TypeKind::Boolean},true};
    reference.name = "__cspark_native_subquery"; reference.integer = 1;
    owner.filter = std::make_shared<const BoundExpression>(reference);
    query.native_blocks = {inner,owner}; query.native_root = 2; query.native_query_version = 20;
    PhysicalBuildOptions options;
    options.optimizer.rules[NativeOptimizerRule::JoinOrder] = false;
    options.optimizer.rules[NativeOptimizerRule::BuildSideProbeSide] = false;
    auto build = build_native_physical_query(query,tables,options);
    bool semi = false;
    for (const auto &entry : build.plan.plan().nodes()) {
        if (entry.second->kind() != p::PhysicalNodeKind::HashPartitionedJoin) continue;
        const auto &join = dynamic_cast<const p::HashPartitionedJoinNode &>(*entry.second).parameters();
        if (join.type != p::JoinType::LeftSemi && join.type != p::JoinType::RightSemi) continue;
        const auto &estimate = build.plan.plan().estimates().at({entry.first,0});
        check(estimate.bytes && !estimate.rows && estimate.row_upper == 8,
            "Semi Join lost its size or invented an exact output count");
        semi = true;
    }
    check(semi,"IN-subquery statistics fixture did not produce a Semi Join");
}
void verify_automatic_broadcast_execution(TableCatalog tables, const fs::path &root,
    WorkerServer &first, WorkerServer &second, DuckDBExecutor &db, const std::string &left) {
    // Repeated source occurrences exercise a multi-partition probe and bag multiplicity.
    const auto right_file = tables.at("r").files.front();
    tables.at("r").files.push_back(right_file);
    const auto right = "read_parquet([" + sql_string(right_file.string()) + "," + sql_string(right_file.string()) + "])";
    struct Case { NativeJoinKind kind; int build; bool enabled; JoinStrategy strategy; bool null_safe=false; bool residual=false; bool empty_build=false; };
    const std::vector<Case> cases{
        {NativeJoinKind::Inner,0,true,JoinStrategy::Auto},
        {NativeJoinKind::Inner,1,true,JoinStrategy::Auto},
        {NativeJoinKind::Inner,-1,true,JoinStrategy::Auto},
        {NativeJoinKind::Inner,0,false,JoinStrategy::Auto},
        {NativeJoinKind::Inner,0,true,JoinStrategy::Shuffle},
        {NativeJoinKind::Inner,-1,false,JoinStrategy::BroadcastRight},
        {NativeJoinKind::Left,1,true,JoinStrategy::Auto},
        {NativeJoinKind::Right,0,true,JoinStrategy::Auto},
        {NativeJoinKind::Inner,0,true,JoinStrategy::Auto,true},
        {NativeJoinKind::Inner,1,true,JoinStrategy::Auto,false,true},
        {NativeJoinKind::Inner,0,true,JoinStrategy::Auto,false,false,true},
        {NativeJoinKind::Left,1,true,JoinStrategy::Auto,false,false,true},
        {NativeJoinKind::Right,0,true,JoinStrategy::Auto,false,false,true}};
    for(size_t index=0;index<cases.size();++index) {
        const auto &scenario=cases[index];
        auto fixed=tables;
        fixed.at("l").statistics.reset(); fixed.at("r").statistics.reset();
        if(scenario.empty_build) {
            auto &source=fixed.at(scenario.build ? "r" : "l");
            source.files.clear(); source.empty_source=true;
        }
        if(scenario.build>=0) {
            auto &statistics=fixed.at(scenario.build ? "r" : "l").statistics;
            statistics=TableStatistics{0,240}; statistics->rows_known=false;
        }
        auto query=test::join_query_fixture(fixed,"l","r",scenario.kind,scenario.null_safe);
        test::query_outputs(query,{{"k",test::query_column(query,1,"k")},{"lv",test::query_column(query,1,"v")},{"rv",test::query_column(query,2,"v")}});
        if(scenario.residual) query.native_blocks[0].joins.back().condition=boolean_expression(ExpressionKind::And,
            {query.native_blocks[0].joins.back().condition,comparison_expression("<",test::query_column(query,1,"v"),test::query_column(query,2,"v"))});
        NativePlanningOptions options; options.join_strategy=scenario.strategy; options.auto_broadcast=scenario.enabled;
        options.reuse_hash_partitioning=index%2==0;
        options.optimizer.rules[NativeOptimizerRule::JoinOrder]=false;
        options.optimizer.rules[NativeOptimizerRule::BuildSideProbeSide]=false;
        const auto plan=compile_native_query(query,fixed,3,options);
        const bool broadcast=scenario.strategy==JoinStrategy::BroadcastRight ||
            (scenario.strategy==JoinStrategy::Auto && scenario.enabled && scenario.build>=0);
        size_t consumers=0;
        for(const auto &stage:expand_native_execution_regions_for_validation(plan).stages) {
            const auto &contract=stage.native_fragment->partitioning;
            if(contract.scope!=NativePartitionScope::BroadcastJoin && contract.scope!=NativePartitionScope::HashJoin)continue;
            ++consumers;
            check((contract.scope==NativePartitionScope::BroadcastJoin)==broadcast,"automatic plan selected wrong Join implementation");
            if(broadcast) {
                const int build=scenario.strategy==JoinStrategy::BroadcastRight ? 1 : scenario.build;
                check(contract.broadcast && contract.broadcast->build_port==contract.keys[build].port,
                    "installed broadcast lost logical side identity");
                check(stage.tasks.size()==2,"broadcast did not retain probe source partitions");
                for(const auto &task:stage.tasks)for(const auto &port:task.input_ports)
                    check(port.kind==(port.port==contract.broadcast->build_port ? PartitionReadKind::Broadcast : PartitionReadKind::Narrow),
                        "installed build/probe read kind mismatch");
            }
        }
        check(consumers==1,"automatic fixture lost Join consumer");
        auto forged=expand_native_execution_regions_for_validation(plan);
        if(broadcast) {
            for(auto &stage:forged.stages)if(stage.native_fragment->partitioning.broadcast)
                std::swap(stage.native_fragment->partitioning.broadcast->build_port,stage.native_fragment->partitioning.broadcast->probe_port);
            bool rejected=false;try{validate_plan(forged);}catch(const std::invalid_argument &){rejected=true;}
            check(rejected,"swapped broadcast roles accepted existing Task reads");
        }
        std::string join="JOIN";
        if(scenario.kind==NativeJoinKind::Left)join="LEFT JOIN";
        if(scenario.kind==NativeJoinKind::Right)join="RIGHT JOIN";
        const auto left_sql=scenario.empty_build && scenario.build==0 ? "(SELECT * FROM "+left+" WHERE false)" : left;
        const auto right_sql=scenario.empty_build && scenario.build==1 ? "(SELECT * FROM "+right+" WHERE false)" : right;
        const auto sql="SELECT l.k,l.v AS lv,r.v AS rv FROM "+left_sql+" l "+join+" "+right_sql+
            " r ON l.k "+(scenario.null_safe ? "IS NOT DISTINCT FROM" : "=")+" r.k"+(scenario.residual ? " AND l.v<r.v" : "");
        test::RegisteredCoordinator coordinator(root/("auto-broadcast-"+std::to_string(index)),{first.endpoint(),second.endpoint()});
        const auto result=coordinator.execute(plan);
        auto actual=rows(db,"SELECT * FROM read_parquet("+sql_string(result.string())+")");auto expected=rows(db,sql);
        std::sort(actual.begin(),actual.end());std::sort(expected.begin(),expected.end());
        check(actual==expected,"automatic broadcast differs from oracle: "+std::to_string(index));
    }
}
void verify_physical_coalesce(const TableCatalog &tables, const fs::path &root,
    WorkerServer &first, WorkerServer &second, DuckDBExecutor &db, const std::string &left) {
    auto query = aggregate_query(tables.at("l"), true);
    const auto plan = compile_native_query(query, tables, 8);
    const auto sink = std::find_if(plan.stages.begin(), plan.stages.end(),
        [](const auto &stage) { return !stage.shuffle_reads.empty(); });
    check(sink != plan.stages.end(), "physical grouped aggregate has no adaptive read contract");
    const auto wire = encode_plan(plan, "coalesce-contract");
    check(wire.rfind("CSPARK_EXECUTION_PLAN 16\n",0) == 0 &&
        same_adaptive_plan(plan,decode_plan(wire,"coalesce-contract")), "physical read codec round trip");
    NativePlanningOptions disabled_options; disabled_options.adaptive_coalesce = false;
    const auto disabled_plan = compile_native_query(query, tables, 8, disabled_options);
    check(std::none_of(disabled_plan.stages.begin(), disabled_plan.stages.end(),
        [](const auto &stage) { return !stage.shuffle_reads.empty(); }),
        "disabled compilation emitted AQE read contracts");
    check(encode_plan(disabled_plan,"coalesce-contract").rfind("CSPARK_EXECUTION_PLAN 13\n",0) == 0,
        "disabled compilation changed the original plan encoding version");
    // Compare lowering with exactly the same selected physical graph/session.
    // Off must differ only by the absent optional AQE descriptors.
    PhysicalBuildOptions build_options; build_options.buckets = 8;
    auto build = build_native_physical_query(query,tables,build_options);
    auto prepared = physical::prepare_physical_plan(std::move(build.plan));
    const auto partitioned = physical::lower_physical_partitions(prepared);
    const auto factory = [&](const physical::FragmentRequest &request) {
        return encode_native_region(*build.session,request);
    };
    auto reference = physical::lower_physical_stages(prepared,partitioned,factory).execution;
    const auto off = physical::lower_physical_stages(prepared,partitioned,factory,
        physical::PhysicalStageLoweringOptions{false}).execution;
    for (auto &stage : reference.stages) { stage.physical_read.reset(); stage.shuffle_reads.clear(); }
    check(encode_plan(reference,"coalesce-contract") == encode_plan(off,"coalesce-contract"),
        "disabled lowering changed computation, tasks, Exchange or input/output contracts");
    auto malformed = plan;
    auto &bad = std::find_if(malformed.stages.begin(),malformed.stages.end(),[&](const auto &s){return s.id==sink->id;})->shuffle_reads.front();
    bad.boundaries[1] = 0;
    bool rejected = false;
    try { validate_plan(malformed); } catch (const std::exception &) { rejected = true; }
    check(rejected,"physical read accepted an overlapping bucket interval");
    auto changed_fragment = plan;
    changed_fragment.stages.front().native_fragment->output_schema.front().name += "_changed";
    bool different = false;
    try { different = !same_adaptive_plan(plan,changed_fragment); }
    catch (const std::exception &) { different = true; } // A region envelope must also match its checked root.
    check(different, "adaptive snapshot ignored a changed native fragment");
    const auto parent_id = sink->tasks.front().inputs.front().producer->stage_id;
    const auto &parent = *std::find_if(plan.stages.begin(),plan.stages.end(),[&](const auto &s){return s.id==parent_id;});
    std::vector<ResultManifest> manifests;
    for (const auto &task : parent.tasks) {
        ResultManifest manifest{{"coalesce-contract",parent_id,task.id,0},{}};
        for (const auto &port : task.output_ports)
            for (uint32_t bucket=0;bucket<port.buckets;++bucket)
                manifest.outputs.push_back({bucket,"/tmp/coalesce-block-"+std::to_string(task.id)+"-"+std::to_string(bucket),1,10,port.port});
        manifests.push_back(std::move(manifest));
    }
    MaterializationState materialization(plan,"coalesce-contract",fingerprint_bytes(wire).sha256);
    const auto &view = materialization.commit(parent_id,manifests);
    auto stale = view; stale.generation = 0;
    rejected = false;
    try { (void)coalesce_stage_partitions(plan,sink->id,stale); }
    catch (const std::exception &) { rejected = true; }
    check(rejected,"physical coalesce accepted unversioned materialization");
    auto incomplete = view; incomplete.blocks.pop_back();
    rejected = false;
    try { (void)coalesce_stage_partitions(plan,sink->id,incomplete); }
    catch (const std::exception &) { rejected = true; }
    check(rejected,"physical coalesce accepted incomplete selected blocks");
    const auto decision = coalesce_stage_partitions(plan,sink->id,view);
    check(decision && decision->task_groups.size()==1,"native physical coalesce produced no reduction");
    AdaptivePlanState accepted(plan,"coalesce-contract");
    check(accepted.append(plan,view,*decision),"physical revision failed live proof validation");
    const auto validated=accepted.validated_plan();
    MaterializationState installed(plan,"coalesce-contract",fingerprint_bytes(wire).sha256);
    installed.replace_unstarted_tasks(decision->plan,decision->revised_stages,nullptr,&validated);
    StageExecutionState lifecycle(plan,"coalesce-contract");
    lifecycle.validate_unstarted_tasks(decision->plan,decision->revised_stages);
    auto forged = *decision;
    auto &changed = *std::find_if(forged.plan.stages.begin(),forged.plan.stages.end(),[&](const auto &s){return s.id==sink->id;});
    ++changed.shuffle_reads.front().id;
    rejected=false;
    try { AdaptivePlanState state(plan,"coalesce-contract"); state.append(plan,view,forged); } catch(const std::exception &) { rejected=true; }
    check(rejected,"adaptive proof accepted a different physical node");
    for (auto id : validate_plan(plan)) {
        const auto &stage=*std::find_if(plan.stages.begin(),plan.stages.end(),[&](const auto &s){return s.id==id;});
        std::vector<uint32_t> tasks; for(const auto &task:stage.tasks)tasks.push_back(task.id);
        const auto execution=lifecycle.begin(id,tasks);
        if(id==sink->id)break;
        lifecycle.complete(execution);
    }
    rejected=false;
    try { lifecycle.validate_unstarted_tasks(decision->plan,decision->revised_stages); }
    catch(const std::exception &) { rejected=true; }
    check(rejected,"physical coalesce accepted an already attempted Stage");
    auto expected=rows(db,"SELECT k,sum(v::DOUBLE) FROM "+left+" GROUP BY k");
    std::sort(expected.begin(),expected.end());
    for (bool empty : {false, true}) {
        auto sources = tables;
        if (empty) sources["l"] = tables.at("empty");
        const auto enabled_execution = empty ? compile_native_query(aggregate_query(sources.at("l"),true), sources,8) : plan;
        const auto disabled_execution = empty ? compile_native_query(aggregate_query(sources.at("l"),true),sources,8,disabled_options) : disabled_plan;
        for (unsigned mode = 0; mode < 5; ++mode) {
            const auto &execution = mode >= 3 ? disabled_execution : enabled_execution;
            NetworkOptions options;
            options.aqe_enabled = mode != 0 && mode != 3;
            options.aqe_rules.coalesce = mode != 2 && mode != 4;
            const auto job = root / ("physical-coalesce-" + std::to_string(empty) + "-" + std::to_string(mode));
            const auto consumer = std::find_if(execution.stages.begin(),execution.stages.end(),
                [&](const auto &stage){return stage.id == sink->id;});
            check(empty || consumer != execution.stages.end(), "grouped coalesce lost its consumer Stage");
            std::set<uint32_t> dispatched;
            SchedulingHooks hooks;
            hooks.reserve = [&](const SchedulingWorker &, const TaskIdentity &identity) {
                if (consumer != execution.stages.end() && identity.stage_id == consumer->id) dispatched.insert(identity.task_id);
                return true;
            };
            test::RegisteredCoordinator coordinator(job, {first.endpoint(), second.endpoint()}, options, hooks);
            const auto result = coordinator.execute(execution);
            const bool coalesced = mode == 1 && consumer != execution.stages.end() && !consumer->shuffle_reads.empty();
            check(dispatched.size() == (consumer == execution.stages.end() ? 0 : (coalesced ? 1 : consumer->tasks.size())),
                "physical coalesce dispatched the wrong task domain");
            auto actual = rows(db, "SELECT * FROM read_parquet(" + sql_string(result.string()) + ")");
            std::sort(actual.begin(), actual.end());
            check(actual == (empty ? Rows{} : expected), "physical coalesce on/off result mismatch");
        }
    }
    std::cout<<"PASS physical coalesce on/off/rule-off and proof boundaries"<<std::endl;
}

void verify_computed_join_keys(const fs::path &root, WorkerServer &first,
                                    WorkerServer &second, DuckDBExecutor &db) {
    const auto left=root/"computed-key-left.parquet",right=root/"computed-key-right.parquet";
    db.query("COPY (SELECT * FROM (VALUES ('MiXeD'::VARCHAR,1::BIGINT),('mixed',2),(NULL,3),('alone',4)) t(k,n)) TO "+sql_string(left.string())+" (FORMAT PARQUET)");
    db.query("COPY (SELECT * FROM (VALUES ('MIXED'::VARCHAR,1.25::DOUBLE),('mixed',2.5),(NULL,3.75),('other',5)) t(k,x)) TO "+sql_string(right.string())+" (FORMAT PARQUET)");
    const TableCatalog tables{{"l",discover_parquet_table({left,left})},{"r",discover_parquet_table({right})}};
    for(bool null_safe:{false,true})for(bool automatic:{false,true}) {
        NativePlanningOptions options;options.join_strategy=automatic?JoinStrategy::Auto:JoinStrategy::Shuffle;
        auto query=test::join_query_fixture(tables,"l","r");
        query.native_blocks.front().joins.back().condition=test::join_key_fixture(
            scalar_expression("lower",{test::query_column(query,1,"k")}),
            scalar_expression("lower",{test::query_column(query,2,"k")}),null_safe);
        test::query_outputs(query,{{"original_left",test::query_column(query,1,"k")},
            {"n",test::query_column(query,1,"n")},{"original_right",test::query_column(query,2,"k")},
            {"x",test::query_column(query,2,"x")}});
        const auto plan=compile_native_query(query,tables,3,options);
        // Current PP only distributes direct column keys. Computed keys
        // retain their complete Single domain in both requested strategies.
        auto build=build_native_physical_query(query,tables);
        bool single_join=false;
        for(const auto &node:build.plan.plan().nodes())
            single_join|=node.second->kind()==physical::PhysicalNodeKind::SingleJoin;
        check(single_join,"computed key lost its complete Join domain");
        for(const auto &stage:plan.stages)if(stage.native_fragment)
            check(stage.native_fragment->partitioning.scope!=NativePartitionScope::BroadcastJoin &&
                stage.native_fragment->partitioning.scope!=NativePartitionScope::HashJoin,
                "computed key unexpectedly entered a direct-key distributed Join");
        test::RegisteredCoordinator coordinator(root/("computed-key-"+std::to_string(null_safe)+"-"+std::to_string(automatic)),{first.endpoint(),second.endpoint()});
        const auto output=coordinator.execute(plan);
        auto actual=rows(db,"SELECT * FROM read_parquet("+sql_string(output.string())+")");
        auto expected=rows(db,"SELECT l.k,l.n,r.k,r.x FROM read_parquet(["+sql_string(left.string())+","+sql_string(left.string())+"]) l JOIN read_parquet("+sql_string(right.string())+") r ON lower(l.k) "+(null_safe?"IS NOT DISTINCT FROM":"=")+" lower(r.k)");
        std::sort(actual.begin(),actual.end());std::sort(expected.begin(),expected.end());
        check(actual==expected,"computed key Join changed NULL/duplicate bag or public output");
    }
}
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

void empty_output_nonnull_contracts() {
    NativeQuery query;query.native_query_version=21;query.native_root=1;query.relational=LogicalPlan{};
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
        NativeQuery query;query.native_query_version=22;query.native_root=1;query.relational=LogicalPlan{};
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
        BoundExpression reference{ExpressionKind::Scalar,{},false};reference.name="__cspark_native_window";reference.integer=1;
        test::query_outputs(query,{{"k",key},{"n",std::make_shared<const BoundExpression>(reference)}});
        for(auto &field:block.output_schema)field.nullable=false;
        BoundExpression sum_reference{ExpressionKind::Scalar,total.type,true};sum_reference.name="__cspark_native_window";sum_reference.integer=2;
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
        BoundExpression reference{ExpressionKind::Scalar,window.type,false};reference.name="__cspark_native_window";reference.integer=1;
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

#include "window_limit_contracts.hpp"

int main(int argc,char **argv) {
    if (const auto *audit = std::getenv("CSPARK_NATIVE_OPTIMIZER_AUDIT")) {
        try { test::audit_native_optimizer_inputs(audit); return 0; }
        catch (const std::exception &error) { std::cerr<<error.what()<<std::endl; return 1; }
    }
    const auto root = fs::temp_directory_path() / ("cspark-physical-pipeline-" + std::to_string(getpid()));
    try {
        check(fs::create_directory(root), "fixture directory already exists");
        DuckDBExecutor db((root / "oracle").string());
        if(argc==2 && std::string(argv[1])=="--window-group-limit") {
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
        verify_default_execution_regions(tables);
        window_nonnull_output_contracts(tables);
        null_safe_boolean_proof_contracts(tables);
        scalar_null_skipping_proof_contracts(tables);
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
        closed_window_proof_contracts(tables);
        integer_series_nonnull_contracts(tables);
        empty_output_nonnull_contracts();
        union_local_contracts(tables);
        grouped_union_proof_contract(tables);
        const auto left = "read_parquet([" + sql_string(a.string()) + "," + sql_string(b.string()) + "])";
        const auto right = "read_parquet(" + sql_string(r.string()) + ")";
        test::verify_native_source_statistics(tables);
        test::state_codec_contracts::aggregate_state_contracts();
        test::state_codec_contracts::wide_integer_contracts();
        std::vector<Scenario> scenarios;
        // One finest group spans both source files. Exporting its state must
        // not emit one independently finalized row per source partition.
        auto rollup_boundary=aggregate_query(tables.at("l"),true);
        rollup_boundary.native_blocks[0].grouping_sets={{0},{},{0}};
        {
            auto built=build_native_physical_query(rollup_boundary,tables);
            bool state=false;
            for(const auto &entry:built.plan.plan().nodes()) {
                check(entry.second->kind()!=physical::PhysicalNodeKind::PartialAggregate,
                    "logical GroupingSets export was mistaken for distributed Partial");
                for(const auto &output:entry.second->outputs())for(const auto &column:output.columns)
                    state |= column.role==physical::ValueRole::AggregateState;
            }
            check(state,"multi-file grouping fixture did not exercise native state export");
        }
        scenarios.push_back({"state_export_complete_groups_across_files",rollup_boundary,
            "SELECT k,sum(v::DOUBLE) FROM "+left+" GROUP BY GROUPING SETS ((k),(),(k))"});
        const auto partial_fact=root/"partial fact.parquet",partial_dim=root/"partial dim.parquet";
        const auto partial_fact_b=root/"partial fact b.parquet",partial_empty=root/"partial empty.parquet";
        const std::string partial_rows="SELECT CASE WHEN i%997=0 THEN NULL ELSE (i%1000)::BIGINT END k, "
            "CASE WHEN i%13=0 THEN NULL ELSE ((i*17)%100)::DOUBLE END v FROM range(100000) t(i)";
        db.query("COPY ("+partial_rows+" WHERE i<50000) TO "+sql_string(partial_fact.string())+" (FORMAT PARQUET)");
        db.query("COPY ("+partial_rows+" WHERE i>=50000) TO "+sql_string(partial_fact_b.string())+" (FORMAT PARQUET)");
        db.query("COPY ("+partial_rows+" WHERE false) TO "+sql_string(partial_empty.string())+" (FORMAT PARQUET)");
        db.query("COPY (SELECT (i%1000)::BIGINT k, ((i%1000)%7)::BIGINT a, ((i%1000)%11)::BIGINT b, ((i%1000)%13)::BIGINT c, ((i%1000)%17)::BIGINT d FROM range(2000) t(i)) TO "+
            sql_string(partial_dim.string())+" (FORMAT PARQUET)");
        Schema partial_fact_schema{{1,"k",{TypeKind::BigInt},true},{2,"v",{TypeKind::Double},true}};
        Schema partial_dim_schema{{1,"k",{TypeKind::BigInt},true},{2,"a",{TypeKind::BigInt},true},
            {3,"b",{TypeKind::BigInt},true},{4,"c",{TypeKind::BigInt},true},{5,"d",{TypeKind::BigInt},true}};
        tables.emplace("partial_fact",TableDefinition({partial_fact,partial_fact_b,partial_empty},partial_fact_schema));
        tables.emplace("partial_dim",TableDefinition({partial_dim},partial_dim_schema));
        for(const auto &entry:std::vector<std::pair<std::string,uint64_t>>{{"partial_fact",100000},{"partial_dim",2000}}) {
            auto &table=tables.at(entry.first);table.statistics=TableStatistics{};
            table.statistics->rows=entry.second;table.statistics->data_bytes_known=false;
        }
        auto partial_query=test::join_query_fixture(tables,"partial_fact","partial_dim");
        auto &partial_block=partial_query.native_blocks[0];partial_block.aggregation=true;
        std::vector<BoundProjection> partial_outputs;
        for(const auto &name:{"a","b","c","d"}) {
            const auto group=test::query_column(partial_query,2,name);
            partial_block.groups.push_back(group);partial_outputs.push_back({name,group});
        }
        partial_block.aggregates={{"sum",{TypeKind::Double},{test::query_column(partial_query,1,"v")}}};
        partial_outputs.push_back({"total",test::aggregate_reference({TypeKind::Double},1)});
        test::query_outputs(partial_query,partial_outputs);
        {
            auto build=build_native_physical_query(partial_query,tables);
            bool state=false;
            for(const auto &entry:build.plan.plan().nodes()) {
                check(entry.second->kind()!=physical::PhysicalNodeKind::SingleRegion,
                    "partial aggregate state transport forced Single");
                for(const auto &output:entry.second->description().outputs)
                    for(const auto &column:output.columns)state |= column.role==physical::ValueRole::AggregateState;
            }
            check(state,"real statistics did not exercise native aggregate state transport");
        }
        scenarios.push_back({"partial_aggregate_state_duplicate_dimension",partial_query,
            "SELECT r.a,r.b,r.c,r.d,sum(l.v) FROM read_parquet(["+sql_string(partial_fact.string())+","+
            sql_string(partial_fact_b.string())+","+sql_string(partial_empty.string())+"]) l JOIN read_parquet("+sql_string(partial_dim.string())+") r ON l.k=r.k GROUP BY r.a,r.b,r.c,r.d"});

        auto scan = test::scan_query_fixture("l", tables.at("l"));
        scenarios.push_back({"read", scan, "SELECT * FROM " + left});
        auto filter = scan;
        filter.native_blocks[0].filter = comparison_expression(">", test::query_column(filter,1,"v"), integer_expression(9));
        scenarios.push_back({"filter", filter, "SELECT * FROM " + left + " WHERE v>9"});
        auto project = filter;
        test::query_outputs(project, {{"value", test::query_column(project,1,"v")}});
        scenarios.push_back({"project", project, "SELECT v AS value FROM " + left + " WHERE v>9"});
        auto join = test::join_query_fixture(tables,"l","r");
        test::query_outputs(join, {{"k", test::query_column(join,1,"k")},
            {"lv", test::query_column(join,1,"v")}, {"rv", test::query_column(join,2,"v")}});
        scenarios.push_back({"inner_join", join, "SELECT l.k,l.v AS lv,r.v AS rv FROM " + left +
            " l JOIN " + right + " r ON l.k=r.k"});
        scenarios.push_back({"grouped_aggregate", aggregate_query(tables.at("l"),true),
            "SELECT k,sum(CAST(v AS DOUBLE)) AS total FROM " + left + " GROUP BY k"});
        scenarios.push_back({"global_aggregate", aggregate_query(tables.at("l"),false),
            "SELECT sum(CAST(v AS DOUBLE)) AS total FROM " + left});
        scenarios.push_back({"empty_read", test::scan_query_fixture("empty", empty),
            "SELECT * FROM " + left + " WHERE false"});
        auto empty_aggregate = aggregate_query(empty,false);
        empty_aggregate.relational->relations[0].table = "empty";
        scenarios.push_back({"empty_global_aggregate", empty_aggregate,
            "SELECT sum(CAST(v AS DOUBLE)) AS total FROM " + left + " WHERE false"});
        NativePlanningOptions broadcast; broadcast.join_strategy = JoinStrategy::BroadcastRight;
        scenarios.push_back({"broadcast_inner", join, "SELECT l.k,l.v AS lv,r.v AS rv FROM " + left +
            " l JOIN " + right + " r ON l.k=r.k", false, broadcast});
        for (const auto &kind : {NativeJoinKind::Left, NativeJoinKind::Right, NativeJoinKind::Full}) {
            auto outer = test::join_query_fixture(tables,"l","r",kind);
            test::query_outputs(outer, {{"k", test::query_column(outer,1,"k")},
                {"lv", test::query_column(outer,1,"v")}, {"rv", test::query_column(outer,2,"v")}});
            const std::string label = kind == NativeJoinKind::Left ? "left" : kind == NativeJoinKind::Right ? "right" : "full";
            scenarios.push_back({label + "_join", outer, "SELECT l.k,l.v AS lv,r.v AS rv FROM " + left +
                " l " + label + " JOIN " + right + " r ON l.k=r.k"});
            if (kind == NativeJoinKind::Left) scenarios.push_back({"broadcast_left", outer,
                "SELECT l.k,l.v AS lv,r.v AS rv FROM " + left + " l LEFT JOIN " + right + " r ON l.k=r.k", false, broadcast});
        }
        // Input non-nullness must not cross a selected outer Join adapter.
        // The former child binding identities let local statistics simplify
        // COALESCE/CASE before accounting for the Join's NULL extension.
        const auto nonnull_left = root / "nonnull-left.parquet", nonnull_right = root / "nonnull-right.parquet";
        write(nonnull_left,"(1,10),(3,30)"); write(nonnull_right,"(2,20),(3,300)");
        auto outer_nonnull_schema = schema;
        for (auto &field : outer_nonnull_schema) field.nullable = false;
        tables.emplace("nonnull_left",TableDefinition({nonnull_left},outer_nonnull_schema));
        tables.emplace("nonnull_right",TableDefinition({nonnull_right},outer_nonnull_schema));
        auto full_null_extended = test::join_query_fixture(tables,"nonnull_left","nonnull_right",NativeJoinKind::Full);
        auto left_column = *test::query_column(full_null_extended,1,"k"), right_column = *test::query_column(full_null_extended,2,"k");
        left_column.nullable = true; right_column.nullable = true;
        const auto null_left = std::make_shared<const BoundExpression>(left_column);
        const auto null_right = std::make_shared<const BoundExpression>(right_column);
        full_null_extended.native_blocks[0].joins.back().condition = comparison_expression("=",null_left,null_right);
        auto coalesced = std::make_shared<const BoundExpression>(BoundExpression{
            ExpressionKind::Coalesce,null_left->type,true,0,0,{},{},0,{null_left,null_right}});
        auto present = std::make_shared<const BoundExpression>(BoundExpression{
            ExpressionKind::IsNotNull,{TypeKind::Boolean},false,0,0,{},{},0,{null_left}});
        auto selected = std::make_shared<const BoundExpression>(BoundExpression{
            ExpressionKind::Case,null_left->type,true,0,0,{},{},0,{present,null_left,null_right}});
        test::query_outputs(full_null_extended,{{"coalesced",coalesced},{"selected",selected}});
        scenarios.push_back({"full_join_nonnull_input_null_extension",full_null_extended,
            "SELECT coalesce(l.k,r.k),CASE WHEN l.k IS NOT NULL THEN l.k ELSE r.k END FROM read_parquet("+
            sql_string(nonnull_left.string())+") l FULL JOIN read_parquet("+sql_string(nonnull_right.string())+") r ON l.k=r.k"});
        auto non_equi=test::join_query_fixture(tables,"l","r");
        non_equi.native_blocks[0].joins.back().condition=comparison_expression("<>",
            test::query_column(non_equi,1,"k"),test::query_column(non_equi,2,"k"));
        test::query_outputs(non_equi,{{"k",test::query_column(non_equi,1,"k")},
            {"lv",test::query_column(non_equi,1,"v")},{"rv",test::query_column(non_equi,2,"v")}});
        verify_partitioned_non_equi(non_equi,tables);
        scenarios.push_back({"partitioned_non_equi_duplicates_nulls",non_equi,
            "SELECT l.k,l.v,r.v FROM "+left+" l JOIN "+right+" r ON l.k<>r.k"});
        auto grouped_non_equi=non_equi;
        auto &non_equi_block=grouped_non_equi.native_blocks[0];non_equi_block.aggregation=true;
        const auto group_key=test::query_column(grouped_non_equi,1,"k");
        non_equi_block.groups={group_key};
        non_equi_block.aggregates={{"sum",{TypeKind::Double},{cast_expression(test::query_column(grouped_non_equi,1,"v"),{TypeKind::Double})}}};
        test::query_outputs(grouped_non_equi,{{"k",group_key},{"total",test::aggregate_reference({TypeKind::Double},1)}});
        scenarios.push_back({"non_equi_direct_shuffle_aggregate",grouped_non_equi,
            "SELECT l.k,sum(CAST(l.v AS DOUBLE)) FROM "+left+" l JOIN "+right+" r ON l.k<>r.k GROUP BY l.k"});
        auto repeated_source=test::join_query_fixture(tables,"l","l");
        repeated_source.native_blocks[0].joins.back().condition=comparison_expression("<>",
            test::query_column(repeated_source,1,"k"),test::query_column(repeated_source,2,"k"));
        test::query_outputs(repeated_source,{{"k",test::query_column(repeated_source,1,"k")},
            {"lv",test::query_column(repeated_source,1,"v")},{"rv",test::query_column(repeated_source,2,"v")}});
        verify_partitioned_non_equi(repeated_source,tables);
        scenarios.push_back({"partitioned_non_equi_repeated_source",repeated_source,
            "SELECT l.k,l.v,r.v FROM "+left+" l JOIN "+left+" r ON l.k<>r.k"});
        auto null_distinct=non_equi;
        null_distinct.native_blocks[0].joins.back().condition=scalar_expression("distinct_from",
            {test::query_column(null_distinct,1,"k"),test::query_column(null_distinct,2,"k")});
        verify_partitioned_non_equi(null_distinct,tables);
        scenarios.push_back({"partitioned_non_equi_null_distinct",null_distinct,
            "SELECT l.k,l.v,r.v FROM "+left+" l JOIN "+right+" r ON l.k IS DISTINCT FROM r.k"});
        for(const auto &side:{std::string("left"),std::string("right")}) {
            auto empty_join=test::join_query_fixture(tables,side=="left"?"empty":"l",side=="right"?"empty":"r");
            empty_join.native_blocks[0].joins.back().condition=comparison_expression("<",
                test::query_column(empty_join,1,"k"),test::query_column(empty_join,2,"k"));
            test::query_outputs(empty_join,{{"k",test::query_column(empty_join,1,"k")},
                {"lv",test::query_column(empty_join,1,"v")},{"rv",test::query_column(empty_join,2,"v")}});
            scenarios.push_back({"partitioned_non_equi_empty_"+side,empty_join,
                "SELECT l.k,l.v,r.v FROM "+left+" l JOIN "+right+" r ON l.k<r.k WHERE false"});
        }
        auto zero_non_equi=non_equi;zero_non_equi.native_blocks[0].has_slice=true;zero_non_equi.native_blocks[0].limit=0;
        scenarios.push_back({"partitioned_non_equi_zero",zero_non_equi,
            "SELECT l.k,l.v,r.v FROM "+left+" l JOIN "+right+" r ON l.k<>r.k LIMIT 0"});
        auto fallible_non_equi=non_equi;
        fallible_non_equi.native_blocks[0].joins.back().condition=comparison_expression("<",
            test::query_column(fallible_non_equi,1,"k"),
            cast_expression(cast_expression(test::query_column(fallible_non_equi,2,"v"),{TypeKind::TinyInt}),{TypeKind::BigInt}));
        verify_partitioned_non_equi(fallible_non_equi,tables);
        auto unused_non_equi=fallible_non_equi;unused_non_equi.native_blocks[0].has_slice=true;unused_non_equi.native_blocks[0].limit=0;
        scenarios.push_back({"partitioned_non_equi_unreached_cast",unused_non_equi,
            "SELECT l.k,l.v,r.v FROM "+left+" l JOIN "+right+" r ON l.k<CAST(r.v AS TINYINT) LIMIT 0"});
        auto null_extended = test::join_query_fixture(tables,"l","nn",NativeJoinKind::Left);
        auto right_key = *test::query_column(null_extended,2,"k"); right_key.nullable = true;
        null_extended.native_blocks[0].joins.back().condition = comparison_expression("=",
            test::query_column(null_extended,1,"k"),std::make_shared<const BoundExpression>(right_key));
        auto right_value = *test::query_column(null_extended,2,"v"); right_value.nullable = true;
        test::query_outputs(null_extended, {{"k",test::query_column(null_extended,1,"k")},
            {"rv",std::make_shared<const BoundExpression>(right_value)}});
        scenarios.push_back({"nonnull_null_extension",null_extended,"SELECT l.k,r.v AS rv FROM " + left +
            " l LEFT JOIN read_parquet(" + sql_string(nonnull_file.string()) + ") r ON l.k=r.k"});
        auto preserved = test::join_query_fixture(tables,"nn","l",NativeJoinKind::Left);
        test::query_outputs(preserved, {{"k",test::query_column(preserved,1,"k")},
            {"lv",test::query_column(preserved,1,"v")},{"rv",test::query_column(preserved,2,"v")}});
        scenarios.push_back({"nonnull_preserved",preserved,"SELECT l.k,l.v AS lv,r.v AS rv FROM read_parquet(" +
            sql_string(nonnull_file.string()) + ") l LEFT JOIN " + left + " r ON l.k=r.k"});
        NativePlanningOptions states; states.state_aggregates = true;
        scenarios.push_back({"state_grouped", aggregate_query(tables.at("l"),true),
            "SELECT k,sum(CAST(v AS DOUBLE)) AS total FROM " + left + " GROUP BY k", false, states});
        scenarios.push_back({"state_global", aggregate_query(tables.at("l"),false),
            "SELECT sum(CAST(v AS DOUBLE)) AS total FROM " + left, false, states});
        scenarios.push_back({"state_empty", empty_aggregate,
            "SELECT sum(CAST(v AS DOUBLE)) AS total FROM " + left + " WHERE false", false, states});
        auto sort = scan;
        sort.native_blocks[0].order = {{test::query_column(sort,1,"v"),true,true},
            {test::query_column(sort,1,"k"),false,false}};
        scenarios.push_back({"sort", sort, "SELECT * FROM " + left + " ORDER BY v DESC NULLS FIRST,k", true});
        NativePlanningOptions ranged; ranged.range_sort = true;
        auto range_query = scan;
        range_query.native_blocks[0].order = {{test::query_column(range_query,1,"v"),false,true}};
        scenarios.push_back({"range_sort", range_query, "SELECT * FROM " + left + " ORDER BY v NULLS FIRST", true, ranged});
        auto range_empty = test::scan_query_fixture("empty", empty);
        range_empty.native_blocks[0].order = {{test::query_column(range_empty,1,"v"),false,true}};
        scenarios.push_back({"range_empty", range_empty, "SELECT * FROM " + left + " WHERE false ORDER BY v NULLS FIRST", true, ranged});
        auto limit = sort;
        limit.native_blocks[0].has_slice = true;
        limit.native_blocks[0].limit = 3;
        limit.native_blocks[0].offset = 1;
        scenarios.push_back({"ordered_limit", limit, "SELECT * FROM " + left +
            " ORDER BY v DESC NULLS FIRST,k LIMIT 3 OFFSET 1", true});
        auto unordered = scan;
        unordered.native_blocks[0].has_slice = true;
        unordered.native_blocks[0].limit = 2;
        unordered.native_blocks[0].offset = 1;
        scenarios.push_back({"unordered_limit", unordered, "SELECT * FROM " + left});
        auto zero = scan;
        zero.native_blocks[0].has_slice = true;
        zero.native_blocks[0].limit = 0;
        scenarios.push_back({"zero_limit", zero, "SELECT * FROM " + left + " LIMIT 0"});
        test::verify_exchange_reuse_contracts(tables);
        verify_statistics_handoff(tables);
        verify_broadcast_selection(tables);
        verify_shared_read_identities(tables);
        test::verify_fragment_port_contracts();
        verify_fragment_local_ports(tables);
        test::verify_cte_scope_contracts();
        test::verify_evaluation_demand_contracts();
        test::verify_grouping_input_contracts(tables);
        verify_nested_grouping_states(tables);
        auto global=global_finalize_query(tables,"l");
        verify_global_aggregate_finalize(global,tables);
        auto limited_global=limited_global_finalize_query(tables,"l");
        verify_global_aggregate_finalize(limited_global,tables,true);
        scenarios.push_back({"global_finalize_through_limit",limited_global,
            "SELECT total::DECIMAL(38,0) FROM (SELECT sum(v) total FROM "+left+" LIMIT 100) a"});
        scenarios.push_back({"global_finalize_limit_allnull",limited_global_finalize_query(tables,"allnull"),
            "SELECT total::DECIMAL(38,0) FROM (SELECT sum(v) total FROM read_parquet("+
                sql_string(allnull.string())+") LIMIT 100) a"});
        scenarios.push_back({"global_finalize_limit_empty",limited_global_finalize_query(tables,"empty"),
            "SELECT total::DECIMAL(38,0) FROM (SELECT sum(v) total FROM "+left+" WHERE false LIMIT 100) a"});
        auto skipped_finalizer=limited_global_finalize_query(tables,"l",100,1,1);
        verify_global_aggregate_finalize(skipped_finalizer,tables,true);
        scenarios.push_back({"global_finalize_offset_skips_cast",skipped_finalizer,
            "SELECT total::DECIMAL(1,0) FROM (SELECT sum(v) total FROM "+left+" LIMIT 100 OFFSET 1) a"});
        scenarios.push_back({"global_finalize_zero_skips_cast",limited_global_finalize_query(tables,"l",0,0,1),
            "SELECT total::DECIMAL(1,0) FROM (SELECT sum(v) total FROM "+left+" LIMIT 0) a"});
        auto demand_join=aggregate_demand_query(tables,false);
        verify_aggregate_demand_contracts(demand_join,tables,false);
        scenarios.push_back({"aggregate_demand_join",demand_join,
            "SELECT a.k,a.total,b.v FROM (SELECT k,sum(v)::DECIMAL(38,0) total FROM "+left+
                " GROUP BY k) a JOIN "+right+" b ON a.k=b.k"});
        auto demand_shared=aggregate_demand_query(tables,true,"r",38,true);
        verify_aggregate_demand_contracts(demand_shared,tables,true);
        scenarios.push_back({"aggregate_demand_shared",demand_shared,
            "WITH g AS MATERIALIZED (SELECT k,sum(v)::DECIMAL(38,0) total FROM "+left+
                " GROUP BY k) SELECT a.k,a.total,b.total FROM g a JOIN g b ON a.k<b.k ORDER BY a.k,b.k LIMIT 3",true});
        auto complete_shared=aggregate_demand_query(tables,true);
        auto &complete_reader=complete_shared.native_blocks.back();
        complete_reader.inputs.resize(1);
        complete_reader.joins={{1,0,0,NativeJoinKind::Inner,{}}};complete_reader.join_root=1;
        complete_reader.projections.resize(2);complete_reader.output_schema.resize(2);
        verify_grouped_aggregate_finalize(complete_shared,tables);
        {
            auto ordinary=build_native_physical_query(complete_shared,tables);
            size_t shared=0;
            for(const auto &entry:ordinary.plan.plan().nodes()) {
                shared+=entry.second->kind()==physical::PhysicalNodeKind::SharedBoundary;
                if(entry.second->kind()==physical::PhysicalNodeKind::SingleRegion)
                    check(dynamic_cast<const physical::SingleRegionNode &>(*entry.second).parameters().semantic_families!=
                        std::vector<std::string>{"aggregate_demand"},"complete shared consumer acquired a demand closure");
            }
            check(shared==1,"complete shared producer lost its ordinary boundary");
        }
        scenarios.push_back({"aggregate_complete_shared",complete_shared,
            "WITH g AS MATERIALIZED (SELECT k,sum(v)::DECIMAL(38,0) total FROM "+left+
                " GROUP BY k) SELECT k,total FROM g"});
        auto unreached_aggregate=aggregate_demand_query(tables,true,"r",1);
        unreached_aggregate.native_blocks.back().has_slice=true;
        unreached_aggregate.native_blocks.back().limit=0;
        scenarios.push_back({"aggregate_demand_unreached_cast",unreached_aggregate,
            "WITH g AS MATERIALIZED (SELECT k,sum(v)::DECIMAL(1,0) total FROM "+left+
                " GROUP BY k) SELECT a.k,a.total,b.total FROM g a JOIN g b ON a.k<b.k LIMIT 0"});
        auto grouped=grouped_finalize_query(tables,"l");
        verify_grouped_aggregate_finalize(grouped,tables);
        scenarios.push_back({"grouped_finalize",grouped,
            "SELECT k,avg(v),count(v),stddev_samp(v::DOUBLE),stddev_samp(v::DOUBLE)/avg(v) FROM "+left+" GROUP BY k"});
        auto composite=grouped_finalize_query(tables,"l",true);
        verify_grouped_aggregate_finalize(composite,tables);
        scenarios.push_back({"grouped_finalize_composite",composite,
            "SELECT k,v+1,avg(v),count(v),stddev_samp(v::DOUBLE),stddev_samp(v::DOUBLE)/avg(v) FROM "+left+" GROUP BY k,v+1"});
        scenarios.push_back({"grouped_finalize_allnull",grouped_finalize_query(tables,"allnull"),
            "SELECT k,avg(v),count(v),stddev_samp(v::DOUBLE),stddev_samp(v::DOUBLE)/avg(v) FROM read_parquet("+
                sql_string(allnull.string())+") GROUP BY k"});
        scenarios.push_back({"grouped_finalize_empty",grouped_finalize_query(tables,"empty"),
            "SELECT k,avg(v),count(v),stddev_samp(v::DOUBLE),stddev_samp(v::DOUBLE)/avg(v) FROM "+left+" WHERE false GROUP BY k"});
        scenarios.push_back({"grouped_finalize_wide",grouped_finalize_query(tables,"wide"),
            "SELECT k,avg(v),count(v),stddev_samp(v::DOUBLE),stddev_samp(v::DOUBLE)/avg(v) FROM read_parquet(["+
                sql_string(wide_a.string())+","+sql_string(wide_b.string())+"]) GROUP BY k"});
        NativePlanningOptions typed_states; typed_states.state_aggregates = true;
        for (const auto &source : {std::string("l"), std::string("allnull"), std::string("empty"), std::string("wide")}) {
            const auto &definition = tables.at(source);
            std::string files = "[";
            for (const auto &file : definition.files) { if (files.size() > 1) files += ","; files += sql_string(file.string()); }
            files += "]";
            auto typed = aggregate_query(definition, true, true);
            typed.relational->relations.front().table = source;
            // Match the oracle's explicit cast. The nominal reference type is
            // Decimal, but DuckDB's actual SUM result is still HUGEINT.
            BoundExpression checked{ExpressionKind::Cast, {TypeKind::Decimal,38,0}, true};
            checked.children = {typed.native_blocks[0].projections.back().expression};
            typed.native_blocks[0].projections.back().expression = std::make_shared<const BoundExpression>(checked);
            scenarios.push_back({"typed_integer_phase_" + source, std::move(typed),
                "SELECT k,sum(v)::DECIMAL(38,0) FROM " +
                    (definition.files.empty() ? left + " WHERE false" : "read_parquet(" + files + ")") +
                    " GROUP BY k", false, typed_states});
        }
        auto grouped_zero=grouped; grouped_zero.native_blocks[0].has_slice=true; grouped_zero.native_blocks[0].limit=0;
        scenarios.push_back({"grouped_finalize_zero",grouped_zero,
            "SELECT k,avg(v),count(v),stddev_samp(v::DOUBLE),stddev_samp(v::DOUBLE)/avg(v) FROM "+left+" GROUP BY k LIMIT 0"});
        scenarios.push_back({"global_finalize",global,
            "SELECT avg(v),sum(v)::DECIMAL(38,0),count(v) FROM "+left});
        scenarios.push_back({"global_finalize_allnull",global_finalize_query(tables,"allnull"),
            "SELECT avg(v),sum(v)::DECIMAL(38,0),count(v) FROM read_parquet("+sql_string(allnull.string())+")"});
        scenarios.push_back({"global_finalize_empty",global_finalize_query(tables,"empty"),
            "SELECT avg(v),sum(v)::DECIMAL(38,0),count(v) FROM "+left+" WHERE false"});
        scenarios.push_back({"global_finalize_wide",global_finalize_query(tables,"wide"),
            "SELECT avg(v),sum(v)::DECIMAL(38,0),count(v) FROM read_parquet(["+
                sql_string(wide_a.string())+","+sql_string(wide_b.string())+"])"});
        for(const auto &source:{std::string("l"),std::string("allnull"),std::string("empty")}) {
            const auto input=source=="allnull"?"read_parquet("+sql_string(allnull.string())+")":left;
            for(bool grouped:{false,true}) {
                const auto sql=std::string("SELECT ")+(grouped?"k,":"")+
                    "avg(v),sum(v)::DECIMAL(38,0),count(v),count(*) FROM "+input+
                    (source=="empty"?" WHERE false":"")+(grouped?" GROUP BY k":"");
                scenarios.push_back({"nonnull_count_"+source+(grouped?"_grouped":"_global"),
                    nonnull_count_finalize_query(tables,source,grouped),sql});
            }
        }
        verify_global_aggregate_finalize(mixed_global_finalize_query(tables,"l"),tables);
        scenarios.push_back({"mixed_global_finalize",mixed_global_finalize_query(tables,"l"),
            "SELECT avg(v),sum(v)::DECIMAL(38,0),count(DISTINCT v) FROM "+left});
        scenarios.push_back({"mixed_global_finalize_allnull",mixed_global_finalize_query(tables,"allnull"),
            "SELECT avg(v),sum(v)::DECIMAL(38,0),count(DISTINCT v) FROM read_parquet("+sql_string(allnull.string())+")"});
        scenarios.push_back({"mixed_global_finalize_empty",mixed_global_finalize_query(tables,"empty"),
            "SELECT avg(v),sum(v)::DECIMAL(38,0),count(DISTINCT v) FROM "+left+" WHERE false"});
        scenarios.push_back({"mixed_global_finalize_wide",mixed_global_finalize_query(tables,"wide"),
            "SELECT avg(v),sum(v)::DECIMAL(38,0),count(DISTINCT v) FROM read_parquet(["+
                sql_string(wide_a.string())+","+sql_string(wide_b.string())+"])"});
        auto final_cast=global; const DataType narrow{TypeKind::Decimal,1,0};
        final_cast.native_blocks[0].projections[1].expression=cast_expression(
            test::aggregate_reference({TypeKind::Decimal,38,0},2),narrow);
        final_cast.native_blocks[0].output_schema[1].type=narrow;
        auto undemanded_cast=final_cast; undemanded_cast.native_blocks[0].has_slice=true;
        undemanded_cast.native_blocks[0].limit=0;
        scenarios.push_back({"global_finalize_zero_demand",undemanded_cast,
            "SELECT avg(v),sum(v)::DECIMAL(1,0),count(v) FROM "+left+" LIMIT 0"});
        auto compressed=compressed_aggregate_query(tables,"l");
        verify_compressed_aggregate(compressed,tables);
        scenarios.push_back({"compressed_aggregate",compressed,"SELECT channel,sum(amount) FROM (SELECT CASE WHEN k>1 THEN 'store_chan01' ELSE NULL END channel,v::DOUBLE amount FROM "+left+
            " UNION ALL SELECT CASE WHEN k>1 THEN 'catalog_ch02' ELSE NULL END,v::DOUBLE FROM "+left+") u GROUP BY channel"});
        scenarios.push_back({"compressed_aggregate_empty",compressed_aggregate_query(tables,"empty"),
            "SELECT NULL::VARCHAR channel,NULL::DOUBLE total WHERE false"});
        verify_closed_input_contracts(tables);
        verify_zero_column_row_domains();
        verify_seed_contracts(tables);
        verify_expression_key_contracts(tables);
        verify_input_read_contracts(join,tables);
        verify_frozen_computation_contracts(tables);
        verify_local_computation_contracts(tables);
        verify_remaining_computation_contracts(tables);
        verify_range_computation_contracts(tables);
        reject_public_result_tampering(tables);
        reject_state_codec_tampering(aggregate_query(tables.at("l"),true),tables);
        reject_grouping_sets_tampering(aggregate_query(tables.at("l"),true),tables);
        // Keep the unconnected wide-integer intermediate visible as a gap;
        // do not silently normalize it into a narrower public decimal.
        bool hugeint_rejected = false;
        try {
            compile_native_query(aggregate_query(tables.at("l"),true,true), tables, 3);
        } catch (const std::invalid_argument &error) {
            if (std::string(error.what()).find("unsupported encoded DuckDB type: HUGEINT") != 0) throw;
            hugeint_rejected = true;
        }
        check(hugeint_rejected, "SUM(BIGINT) intermediate capability changed; review this explicit gap");
        std::cout << "GAP SUM(BIGINT): unsupported encoded DuckDB type: HUGEINT" << std::endl;
        {
            WorkerServer first({"127.0.0.1",0},"127.0.0.1",root/"worker-a");
            WorkerServer second({"127.0.0.1",0},"127.0.0.1",root/"worker-b");
            first.start(); second.start();
            try { verify_exchange_reuse_execution(tables,root,first,second,db,left); }
            catch (const std::exception &error) { throw std::runtime_error(std::string("Exchange reuse execution: ") + error.what()); }
            verify_hash_partition_reuse(tables,root,first,second,db,left);
            verify_physical_coalesce(tables,root,first,second,db,left);
            verify_automatic_broadcast_execution(tables,root,first,second,db,left);
            verify_variable_size_broadcast(root,first,second,db);
            verify_narrow_map_execution(tables,root,first,second,db,left);
            verify_union_pipeline_execution(tables,root,first,second,db,left);
            verify_composable_optimizations(tables,root,first,second,db,left,right);
            verify_computed_join_keys(root,first,second,db);
            namespace p = cspark::physical;
            {
                auto query = test::join_query_fixture(tables,"l","r");
                query.native_blocks[0].joins.back().condition = comparison_expression("=",integer_expression(1),integer_expression(1));
                test::query_outputs(query,{{"lk",test::query_column(query,1,"k")},{"lv",test::query_column(query,1,"v")},
                    {"rk",test::query_column(query,2,"k")},{"rv",test::query_column(query,2,"v")}});
                auto build = build_native_physical_query(query,tables);
                auto contract = build.plan.plan().result(); const auto producer = contract.root;
                const auto wide = build.plan.plan().output(producer).columns;
                check(wide.size()==4,"heterogeneous Union wide source was pruned");
                p::OutputRef narrow;
                for (const auto &entry : build.plan.plan().nodes()) {
                    if (entry.second->kind()!=p::PhysicalNodeKind::Source) continue;
                    const auto &source = build.plan.plan().sources().at(dynamic_cast<const p::SourceNode &>(*entry.second).parameters().source);
                    if (source.ranges.size()==1 && source.ranges[0].location==r.string()) narrow={entry.first,0};
                }
                check(bool(narrow.node),"heterogeneous Union lost its narrow source");
                const auto small = build.plan.plan().output(narrow).columns;
                check(small.size()==2,"heterogeneous Union narrow source was pruned");
                p::InputPort a; a.port=0; a.producer=producer; a.columns={wide[3],wide[0]};
                a.bindings={{3,0,wide[3].value},{0,1,wide[0].value}};
                p::InputPort b; b.port=1; b.producer=narrow; b.columns={small[1],small[0]};
                b.bindings={{1,0,small[1].value},{0,1,small[0].value}};
                auto c=a; c.port=2; c.columns={wide[0],wide[3]}; c.bindings={{0,0,wide[0].value},{3,1,wide[3].value}};
                auto x=wide[0],y=wide[0]; x.value=p::ValueId(10000); y.value=p::ValueId(10001);
                x.name="first_value"; y.name="second_value";
                p::NodeDescription union_node{p::NodeId(101),{a,b,c},{{0,p::DatasetId(101),{x,y}}},{},{}};
                build.plan.add_node(std::make_unique<p::UnionAllNode>(union_node,p::UnionAllSpec{}));
                contract.root={p::NodeId(101),0}; contract.columns={x,y};
                contract.bindings={{0,0,x.value},{1,1,y.value}}; build.plan.set_result(contract);
                auto prepared = p::prepare_physical_plan(std::move(build.plan));
                auto partitioned = p::lower_physical_partitions(prepared);
                auto lowered = p::lower_physical_stages(prepared,partitioned,[&](const p::FragmentRequest &request) {
                    if (request.kind==p::PhysicalNodeKind::UnionAll) {
                        auto forged=request; forged.union_phase.reset(); bool rejected=false;
                        try { encode_native_region(*build.session,forged); } catch(const p::InvalidPhysicalPlan &) { rejected=true; }
                        check(rejected,"Union phase could be omitted from an adapted input");
                        forged=request;
                        if (*request.union_phase==p::UnionFragmentPhase::Concatenate)
                            std::swap(forged.inputs[0].source_columns[0],forged.inputs[0].source_columns[1]);
                        else std::swap(forged.inputs[0].bindings[0].source_ordinal,forged.inputs[0].bindings[1].source_ordinal);
                        rejected=false;
                        try { encode_native_region(*build.session,forged); } catch(const p::InvalidPhysicalPlan &) { rejected=true; }
                        check(rejected,"Union phase accepted a changed slot mapping");
                    }
                    return encode_native_region(*build.session,request);
                });
                test::RegisteredCoordinator coordinator(root/"heterogeneous-union",{first.endpoint(),second.endpoint()});
                const auto result = coordinator.execute(lowered.execution);
                auto actual = rows(db,"SELECT * FROM read_parquet("+sql_string(result.string())+")");
                const auto reference = "SELECT r.v,l.k FROM "+left+" l CROSS JOIN "+right+" r UNION ALL SELECT v,k FROM "+right+
                    " UNION ALL SELECT l.k,r.v FROM "+left+" l CROSS JOIN "+right+" r";
                auto expected=rows(db,reference); std::sort(actual.begin(),actual.end()); std::sort(expected.begin(),expected.end());
                check(actual==expected,"heterogeneous Union physical slot execution differs from oracle");
                std::cout<<"PASS heterogeneous Union input slots"<<std::endl;
            }
            for (int mode=0; mode<5; ++mode) {
                auto query = test::scan_query_fixture("l",tables.at("l"));
                if (mode==2) test::query_outputs(query,{{"value",cast_expression(test::query_column(query,1,"v"),{TypeKind::Double})},
                    {"key",test::query_column(query,1,"k")}});
                if (mode==4) {
                    query.native_blocks[0].order={{test::query_column(query,1,"v"),true,true},
                        {test::query_column(query,1,"k"),false,false}};
                    query.native_blocks[0].has_slice=true;query.native_blocks[0].limit=3;
                }
                auto build = build_native_physical_query(query,tables,{});
                auto contract = build.plan.plan().result();
                std::string expected_sql;
                if (mode<2) {
                    const auto original = contract.columns;
                    check(original.size()==2,"mapping fixture width");
                    contract.columns = mode==0 ? p::Columns{original[1],original[0]} : p::Columns{original[1]};
                    contract.bindings.clear();
                    for (size_t i=0;i<contract.columns.size();++i) {
                        contract.columns[i].name="mapped_"+std::to_string(i);
                        contract.bindings.push_back({static_cast<uint32_t>(i==0?1:0),static_cast<uint32_t>(i),contract.columns[i].value});
                    }
                    build.plan.set_result(contract);
                    expected_sql=mode==0?"SELECT v,k FROM "+left:"SELECT v FROM "+left;
                } else if (mode==2) {
                    const auto &node=dynamic_cast<const p::PartitionLocalNode &>(build.plan.plan().node(contract.root.node));
                    auto description=node.description();auto &input=description.inputs.front();
                    check(input.columns.size()==2,"permuted projection fixture width");
                    auto missing = build.plan.clone();
                    auto bad_description = description;
                    bad_description.inputs[0].columns={input.columns[1]};
                    bad_description.inputs[0].bindings={{1,0,input.columns[1].value}};
                    std::vector<p::PhysicalNodePtr> bad_nodes;
                    bad_nodes.push_back(std::make_unique<p::PartitionLocalNode>(bad_description,node.parameters()));
                    missing.replace_nodes(std::move(bad_nodes));
                    auto bad_prepared=p::prepare_physical_plan(std::move(missing));
                    auto bad_partitioned=p::lower_physical_partitions(bad_prepared);
                    bool rejected=false;
                    try {
                        p::lower_physical_stages(bad_prepared,bad_partitioned,[&](const p::FragmentRequest &request) {
                            return encode_native_region(*build.session,request);
                        });
                    } catch (const p::InvalidPhysicalPlan &error) {
                        if (std::string(error.what()) != "invalid_physical_plan: fragment input mapping omits a required column") throw;
                        rejected=true;
                    }
                    check(rejected,"mapped input silently omitted a referenced value");
                    std::swap(input.columns[0],input.columns[1]);
                    input.bindings={{0,1,input.columns[1].value},{1,0,input.columns[0].value}};
                    std::vector<p::PhysicalNodePtr> changed;
                    changed.push_back(std::make_unique<p::PartitionLocalNode>(description,node.parameters()));
                    build.plan.replace_nodes(std::move(changed));
                    expected_sql="SELECT CAST(v AS DOUBLE),k FROM "+left;
                } else if (mode==4) {
                    const auto &node=dynamic_cast<const p::TopNNode &>(build.plan.plan().node(contract.root.node));
                    auto description=node.description();auto &input=description.inputs.front();
                    check(input.columns.size()==2,"TopN mapping fixture width");
                    std::swap(input.columns[0],input.columns[1]);
                    input.bindings={{0,1,input.columns[1].value},{1,0,input.columns[0].value}};
                    std::vector<p::PhysicalNodePtr> changed;
                    changed.push_back(std::make_unique<p::TopNNode>(description,node.parameters()));
                    build.plan.replace_nodes(std::move(changed));
                    contract.columns={contract.columns[0]};contract.bindings={{0,0,contract.columns[0].value}};
                    build.plan.set_result(contract);
                    expected_sql="SELECT k FROM "+left+" ORDER BY v DESC NULLS FIRST,k NULLS LAST LIMIT 3";
                } else {
                    const auto producer=contract.root;
                    const auto original=build.plan.plan().output(producer).columns;
                    check(original.size()==2,"subset exchange fixture width");
                    p::InputPort input;input.port=0;input.producer=producer;input.columns={original[1]};
                    input.bindings={{1,0,original[1].value}};
                    p::NodeDescription exchange{p::NodeId(100),{input},{{0,p::DatasetId(100),{original[1]}}},{},{}};
                    p::ExchangeSpec exchange_spec;exchange_spec.mode=p::ExchangeMode::Gather;
                    build.plan.add_node(std::make_unique<p::ExchangeNode>(exchange,exchange_spec));
                    p::InputPort branch;branch.port=0;branch.producer={p::NodeId(100),0};branch.columns={original[1]};
                    branch.bindings={{0,0,original[1].value}};
                    auto repeated=branch;repeated.port=1;
                    auto output=original[1];output.value=p::ValueId(10000);output.name="mapped_value";
                    p::NodeDescription union_node{p::NodeId(101),{branch,repeated},{{0,p::DatasetId(101),{output}}},{},{}};
                    build.plan.add_node(std::make_unique<p::UnionAllNode>(union_node,p::UnionAllSpec{}));
                    contract.root={p::NodeId(101),0};contract.columns={output};contract.bindings={{0,0,output.value}};
                    build.plan.set_result(contract);
                    expected_sql="SELECT v FROM "+left+" UNION ALL SELECT v FROM "+left;
                }
                auto prepared=p::prepare_physical_plan(std::move(build.plan));
                auto partitioned=p::lower_physical_partitions(prepared);
                auto lowered=p::lower_physical_stages(prepared,partitioned,[&](const p::FragmentRequest &request) {
                    return encode_native_region(*build.session,request);
                });
                test::RegisteredCoordinator coordinator(root/("mapping-"+std::to_string(mode)),{first.endpoint(),second.endpoint()});
                const auto result=coordinator.execute(lowered.execution);
                auto actual=rows(db,"SELECT * FROM read_parquet("+sql_string(result.string())+")");
                auto expected=rows(db,expected_sql);
                if (mode!=4) {std::sort(actual.begin(),actual.end());std::sort(expected.begin(),expected.end());}
                if (actual!=expected) {
                    for (const auto &row : actual) {std::cerr<<"actual "<<mode;for(const auto &cell:row)std::cerr<<" "<<(cell?*cell:"NULL");std::cerr<<'\n';}
                    for (const auto &row : expected) {std::cerr<<"expected "<<mode;for(const auto &cell:row)std::cerr<<" "<<(cell?*cell:"NULL");std::cerr<<'\n';}
                }
                check(actual==expected,"mapped physical execution differs from oracle");
                std::cout<<"PASS physical mapping "<<mode<<std::endl;
            }
            for (const auto mode : {p::ExchangeMode::Hash,p::ExchangeMode::Gather,p::ExchangeMode::Broadcast}) {
                const auto lowered=broadcast_input_plan(join,tables,mode);
                test::RegisteredCoordinator coordinator(root/("probe-read-"+std::to_string(static_cast<int>(mode))),
                    {first.endpoint(),second.endpoint()});
                const auto output=coordinator.execute(lowered.execution);
                auto actual=rows(db,"SELECT * FROM read_parquet("+sql_string(output.string())+")");
                auto expected=rows(db,"SELECT l.k,l.v AS lv,r.v AS rv FROM "+left+" l JOIN "+right+" r ON l.k=r.k");
                std::sort(actual.begin(),actual.end());std::sort(expected.begin(),expected.end());
                check(actual==expected,"exchanged Broadcast probe differs from oracle");
                std::cout<<"PASS Broadcast probe read "<<static_cast<int>(mode)<<std::endl;
            }
            for (bool mixed:{false,true}) {
                auto checked_final=final_cast;
                checked_final.native_blocks.front().aggregates.back().distinct=mixed;
                bool oracle_failed=false,product_failed=false;
                try { (void)rows(db,"SELECT avg(v),sum(v)::DECIMAL(1,0),count("+std::string(mixed?"DISTINCT ":"")+"v) FROM "+left); }
                catch (const std::exception &error) {
                    oracle_failed=std::string(error.what()).find("DECIMAL(1,0)")!=std::string::npos;
                }
                const auto plan=compile_native_query(checked_final,tables,3);
                test::RegisteredCoordinator coordinator(root/(mixed?"mixed-global-finalize-cast-error":"global-finalize-cast-error"),{first.endpoint(),second.endpoint()});
                try { (void)coordinator.execute(plan); }
                catch (const std::exception &error) {
                    product_failed=std::string(error.what()).find("DECIMAL(1,0)")!=std::string::npos;
                }
                check(oracle_failed && product_failed,"global finalization lost its checked final CAST error");
            }
            {
                auto consumed=limited_global_finalize_query(tables,"l",100,0,1);
                bool reference_error=false,product_error=false;
                try{(void)rows(db,"SELECT total::DECIMAL(1,0) FROM (SELECT sum(v) total FROM "+left+" LIMIT 100) a");}
                catch(const std::exception &error){reference_error=std::string(error.what()).find("DECIMAL(1,0)")!=std::string::npos;}
                const auto plan=compile_native_query(consumed,tables,3);
                test::RegisteredCoordinator coordinator(root/"global-limit-cast-error",{first.endpoint(),second.endpoint()});
                try{(void)coordinator.execute(plan);}catch(const std::exception &error){product_error=std::string(error.what()).find("DECIMAL(1,0)")!=std::string::npos;}
                check(reference_error && product_error,"positive global Limit suppressed the final cast error");
            }
            {
                auto demanded=aggregate_demand_query(tables,false,"r",1);
                bool reference_error=false,product_error=false;
                try{(void)rows(db,"SELECT a.k,a.total,b.v FROM (SELECT k,sum(v)::DECIMAL(1,0) total FROM "+left+
                    " GROUP BY k) a JOIN "+right+" b ON a.k=b.k");}
                catch(const std::exception &error){reference_error=std::string(error.what()).find("DECIMAL(1,0)")!=std::string::npos;}
                auto plan=compile_native_query(demanded,tables,3);
                test::RegisteredCoordinator coordinator(root/"aggregate-demand-error",{first.endpoint(),second.endpoint()});
                try{(void)coordinator.execute(plan);}catch(const std::exception &error){product_error=std::string(error.what()).find("DECIMAL(1,0)")!=std::string::npos;}
                check(reference_error && product_error,"consumed aggregate cast error was suppressed");
            }
            {
                bool oracle_error=false,product_error=false;
                try{(void)rows(db,"SELECT l.k,l.v,r.v FROM "+left+" l JOIN "+right+" r ON l.k<CAST(r.v AS TINYINT)");}
                catch(const std::exception &error){oracle_error=std::string(error.what()).find("out of range")!=std::string::npos;}
                auto plan=compile_native_query(fallible_non_equi,tables,3);
                test::RegisteredCoordinator coordinator(root/"non-equi-cast-error",{first.endpoint(),second.endpoint()});
                try{(void)coordinator.execute(plan);}catch(const std::exception &error){product_error=std::string(error.what()).find("out of range")!=std::string::npos;}
                check(oracle_error && product_error,"partitioned non-equi Join lost its cast error");
            }
            {
                auto proof_options = broadcast;
                auto plan=expand_native_execution_regions_for_validation(compile_native_query(join,tables,3,proof_options));
                bool forged=false;
                for(auto &stage:plan.stages) {
                    auto &fragment=*stage.native_fragment;
                    if(fragment.partitioning.scope!=NativePartitionScope::BroadcastJoin)continue;
                    fragment.format_version=20;fragment.join_keys=false;fragment.partitioning.keys.clear();
                    fragment.partitioning.scope=NativePartitionScope::PartitionedNestedLoopJoin;forged=true;
                }
                check(forged,"worker non-equi proof fixture lost equi Join");
                validate_plan(plan); // Envelope/read proof is valid; the Worker must inspect the payload.
                bool rejected=false;
                test::RegisteredCoordinator coordinator(root/"non-equi-worker-proof",{first.endpoint(),second.endpoint()});
                try{(void)coordinator.execute(plan);}catch(const std::exception &error){
                    rejected=std::string(error.what()).find("non-equi Join has equality")!=std::string::npos;
                }
                check(rejected,"Worker accepted an equi payload under non-equi roles");
            }
            for (const auto &scenario : scenarios) {
                std::cout << "RUN " << scenario.name << std::endl;
                const auto plan = compile_native_query(scenario.query, tables, 3, scenario.options);
                check(!plan.stages.empty(), scenario.name + ": no stages");
                for (const auto &stage : plan.stages)
                    check(stage.native_fragment.has_value(),
                        scenario.name + ": computation bypassed native physical lowering");
                test::RegisteredCoordinator coordinator(root/scenario.name, {first.endpoint(),second.endpoint()});
                const auto result = coordinator.execute(plan);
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
