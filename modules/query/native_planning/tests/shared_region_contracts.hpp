#include "../../../../tests/native_fragment_binding_fixture.hpp"
#pragma once
#include "validation_view_contracts.hpp"
#include <duckdb/planner/operator/logical_limit.hpp>
#include "lemo/worker/task_execution.hpp"
// Exercise the Task region adapter, including nested owners and native demand.
inline void verify_shared_region_execution(const std::filesystem::path &directory) {
    namespace d = duckdb;
    namespace codec = lemo::test::state_codec_contracts;
    d::DuckDB database(nullptr); d::Connection compiler(database);
    const StorageSchema schema{{1,"k",{},false},{2,"v",{StorageTypeId::Double},true}};
    const auto file = directory/"shared-region.parquet";
    codec::execute(compiler,"COPY (SELECT i::BIGINT k, i::DOUBLE v FROM range(4097) t(i)) TO " +
        sql_string(file.string()) + " (FORMAT PARQUET)");
    for (uint32_t port : {1u,2u}) register_native_fragment_source(compiler,
        {port,"shared-region",{"k","v"},{d::LogicalType::BIGINT,d::LogicalType::DOUBLE}});
    const auto fragment = [&](const std::string &sql, std::vector<NativeTaskSource> inputs) {
        const bool zero = sql.size()>=8 && sql.substr(sql.size()-8)==" LIMIT 0";
        auto plan = lemo::test::bind_fragment(compiler,codec::parse(compiler,zero ? sql.substr(0,sql.size()-8) : sql));
        if (zero) {
            // Retain the dormant producer in the frozen template. Optimizing
            // LIMIT 0 before region assembly would prune the entire input.
            auto limit = d::make_uniq<d::LogicalLimit>(d::BoundLimitNode::ConstantValue(0),d::BoundLimitNode());
            limit->children.push_back(std::move(plan.root)); plan.root=std::move(limit);
            plan.root->ResolveOperatorTypes();
        }
        return native_task_fragment(serialize_native_fragment(compiler,plan),std::move(inputs),schema);
    };
    const auto producer = fragment("SELECT k,random() v FROM lemo_fragment_input_1()",{{1,"shared-region",schema}});
    const auto identity = fragment("SELECT k,v FROM lemo_fragment_input_1()",{{1,"shared-region",schema}});
    {
        NativeTaskRegion graph;
        graph.nodes = {{101,identity,{{1,0,1,{}}}}, {102,identity,{{1,0,2,{}}}},
            {103,identity,{{1,0,0,{}, {1,2}}}}};
        graph.outputs = {{0,3}};
        auto checked = make_native_region_base(graph,{{1,"shared-region",schema},{2,"shared-region",schema}});
        const auto &encoded = checked->fragment();
        auto decoded = decode_native_region(decode_native_task_fragment(encode_native_task_fragment(encoded)));
        check(decoded.version==4 && decoded.nodes[2].inputs[0].nodes==std::vector<uint32_t>({1,2}) &&
            checked->validation_class()==99 && native_task_validation_class(encoded)==99 &&
            native_fragment_requires_input_order(encoded), "ordered native concatenation lost its V4/Task contract");
        {
            d::Connection task(database);
            auto root=restore_native_task(task,encoded,
                {{1,{file.string()},false,{}},{2,{file.string()},false,{}}});
            auto result=task.Query(d::make_uniq<d::LogicalPlanStatement>(std::move(root)));
            auto rows=codec::collect(*result);
            check(rows.size()==8194,"native multi-parent concatenation lost bag multiplicity");
            for(size_t row=0;row<rows.size();++row)
                check(rows[row][0]==std::to_string(row%4097),"native multi-parent concatenation reordered parent occurrences");
        }
        auto repeated=decoded;repeated.nodes[2].inputs[0].nodes={1,1,2};
        codec::fails([&]{(void)make_native_region_base(repeated,encoded.sources);},"without native sharing");
        auto ambiguous=decoded;ambiguous.nodes[2].inputs[0].node=1;
        codec::fails([&]{(void)make_native_region_base(ambiguous,encoded.sources);},"one distinct internal or external");
        auto cycle=decoded;cycle.nodes[2].inputs[0].nodes={1,3};
        codec::fails([&]{(void)make_native_region_base(cycle,encoded.sources);},"not topological");
        auto legacy=make_native_region_base({{{1,identity,{{1,0,1,{}}}}},{{0,1}}},{{1,"shared-region",schema}});
        check(decode_native_region(legacy->fragment()).version==3 && legacy->fragment().payload.rfind("LEMO_REGION 3 ",0)==0,
            "ordinary one-to-one region changed its V3 payload");
    }
    {
        auto empty_plan=lemo::test::bind_fragment(compiler,codec::parse(compiler,
            "SELECT DISTINCT k,v FROM lemo_fragment_input_1() WHERE false"));
        auto empty=native_task_fragment(serialize_native_fragment(compiler,empty_plan),{},schema);
        auto empty_region=make_native_region_base({{{1,empty,{}},{2,identity,{{1,1,0,{}}}}},{{0,2}}},{})->fragment();
        d::Connection task(database);size_t count=0;
        auto root=restore_native_task(task,empty_region,{},[&](uint32_t,const d::vector<d::LogicalType> &) {
            return NativeTaskOutputSink{[&](d::DataChunk &chunk){count+=chunk.size();}};
        });
        auto result=task.Query(d::make_uniq<d::LogicalPlanStatement>(std::move(root)));codec::collect(*result);
        check(count==0,"empty region manufactured output rows");
    }
    for (bool reversed : {false,true}) {
        const StorageSchema selected_schema=reversed ? StorageSchema{{1,"a",{StorageTypeId::Double},true},{2,"b",{},false},{3,"c",{StorageTypeId::Double},true}} :
            StorageSchema{{1,"a",{},false},{2,"b",{StorageTypeId::Double},true},{3,"c",{},false}};
        auto selected=lemo::test::bind_fragment(compiler,codec::parse(compiler,
            std::string("SELECT ")+(reversed?"v AS a,k AS b,v AS c":"k AS a,v AS b,k AS c")+" FROM lemo_fragment_input_1()"));
        auto selected_fragment=native_task_fragment(serialize_native_fragment(compiler,selected),
            {{1,"shared-region",schema}},selected_schema);
        auto selected_region=make_native_region_base({{{1,identity,{{1,0,1,{}}},true},
            {2,selected_fragment,{{1,1,0,{}}}}},{{0,2},{1,1}}},{{1,"shared-region",schema}})->fragment();
        d::Connection task(database);std::vector<codec::Rows> outputs(2);
        auto root=restore_native_task(task,selected_region,{{1,{file.string()},false,{}}},
            [&](uint32_t port,const d::vector<d::LogicalType> &) {
                check(port<2,"selected region changed its output port");
                return NativeTaskOutputSink{[&,port](d::DataChunk &chunk) {
                    check(chunk.ColumnCount()==(port==0?3u:2u),"Shuffle sink lost its selected payload width");
                    for(size_t r=0;r<chunk.size();++r) {
                        std::vector<std::string> row;
                        for(size_t c=0;c<chunk.ColumnCount();++c)row.push_back(chunk.GetValue(c,r).ToString());
                        outputs[port].push_back(std::move(row));
                    }
                }};
            });
        auto result=task.Query(d::make_uniq<d::LogicalPlanStatement>(std::move(root)));codec::collect(*result);
        for(uint32_t port=0;port<2;++port) {
            auto expected_result=compiler.Query(std::string("SELECT ")+
                (port==1?"k,v":reversed?"v,k,v":"k,v,k")+" FROM read_parquet("+sql_string(file.string())+")");
            auto expected=codec::collect(*expected_result);
            std::sort(expected.begin(),expected.end());std::sort(outputs[port].begin(),outputs[port].end());
            check(outputs[port]==expected,"Shuffle sink changed selected payload values or multiplicity");
        }
    }
    const auto combine = [&](const std::string &suffix) {
        return fragment("SELECT * FROM (SELECT k,v FROM lemo_fragment_input_1() UNION ALL "
            "SELECT k,v FROM lemo_fragment_input_2()) u" + suffix,
            {{1,"shared-region",schema},{2,"shared-region",schema}});
    };
    const auto make = [&](const NativeTaskFragment &input, const std::string &suffix) {
        return make_native_region_base({{{1,input,{{1,0,1,{}}},true},
            {2,identity,{{1,1,0,{}}},true},{3,combine(suffix),{{1,2,0,{}},{2,2,0,{}}}}},{{0,3}}},
            {{1,"shared-region",schema}})->fragment();
    };
    const auto run = [&](const NativeTaskFragment &region) {
        d::Connection task(database);
        codec::Rows rows;
        auto root = restore_native_task(task,region,{{1,{file.string()},false,{}}},
            [&](uint32_t port,const d::vector<d::LogicalType> &) {
                check(port==0,"single region selected another output");
                return NativeTaskOutputSink{[&](d::DataChunk &chunk) {
                    for (size_t r=0;r<chunk.size();++r) {
                        std::vector<std::string> row;
                        for (size_t c=0;c<chunk.ColumnCount();++c) row.push_back(chunk.GetValue(c,r).ToString());
                        rows.push_back(std::move(row));
                    }
                }};
            });
        size_t owners = 0;
        const auto visit = [&](const auto &self, d::LogicalOperator &op) -> void {
            owners += op.type == d::LogicalOperatorType::LOGICAL_MATERIALIZED_CTE;
            for (auto &child : op.children) self(self,*child);
        };
        visit(visit,*root); check(owners==2,"shared region lost nested native CTE owners");
        auto result = task.Query(d::make_uniq<d::LogicalPlanStatement>(std::move(root)));
        codec::collect(*result); // Drain and surface execution errors from the sink envelope.
        return rows;
    };
    const auto region = make(producer,"");
    {
        d::Connection metadata(database);
        auto restored = restore_native_task_plan(metadata,region);
        check(restored.root && restored.types.size()==schema.size(),
            "shared metadata restoration lost its source registration");
    }
    const auto values = run(region);
    std::map<std::string,std::vector<std::string>> by_key;
    for (const auto &row : values) by_key[row[0]].push_back(row[1]);
    check(by_key.size()==4097 && values.size()==8194,"shared region changed bag multiplicity");
    for (const auto &entry : by_key) check(entry.second.size()==2 && entry.second[0]==entry.second[1],
        "shared producer evaluated random() twice");
    const auto throwing = fragment("SELECT k,CAST(CAST(v AS VARCHAR)||'bad' AS DOUBLE) v FROM lemo_fragment_input_1()",
        {{1,"shared-region",schema}});
    check(run(make(throwing," LIMIT 0")).empty(),"unconsumed shared producer was evaluated");
    codec::fails([&]{(void)run(make(throwing,""));},"Conversion");
    auto forged = decode_native_region(region); forged.nodes[1].shared=false;
    codec::fails([&]{(void)make_native_region_base(forged,region.sources)->fragment();},"without native sharing");
    // Two actual Shuffle outputs with different schemas and bucket domains.
    const StorageSchema text_schema{{1,"k",{},false},{2,"s",{StorageTypeId::Varchar},true}};
    auto text_plan=lemo::test::bind_fragment(compiler,codec::parse(compiler,
        "SELECT k,CAST(v AS VARCHAR) s FROM lemo_fragment_input_1()"));
    const auto text=native_task_fragment(serialize_native_fragment(compiler,text_plan),
        {{1,"shared-region",schema}},text_schema);
    auto multi=make_native_region_base({{{1,producer,{{1,0,1,{}}},true},
        {2,identity,{{1,1,0,{}}}},{3,text,{{1,1,0,{}}}}},{{0,2},{1,3}}},{{1,"shared-region",schema}})->fragment();
    TaskSpec task;task.identity={"shared-multi-output",1,0,0};task.output_directory=directory/"shared-multi-output";
    task.native_fragment=multi;task.inputs={{file,std::filesystem::file_size(file)}};
    task.input_ports={{1,{0}}};task.output_ports={{0,OutputLayout::Hash,7,0,1},{1,OutputLayout::Hash,3,0,1}};
    const auto roundtrip=decode_task_spec(encode_task_spec(task));
    check(roundtrip.native_fragment->payload==multi.payload && roundtrip.output_ports.size()==2,
        "multi-output Task protocol changed native output mapping");
    execute_task(task);const auto published=accept_result(task);
    check(published.outputs.size()==10,"multi-output Task lost a bucket or output");
    const auto read_port=[&](uint32_t port) {
        std::string files="[";
        for(const auto &output:published.outputs)if(output.port==port) {
            if(files.size()>1)files+=",";files+=sql_string(output.path.string());
        }
        files+="]";return "read_parquet("+files+")";
    };
    auto equal=compiler.Query("SELECT k,CAST(v AS VARCHAR) FROM "+read_port(0)+
        " EXCEPT ALL SELECT k,s FROM "+read_port(1));
    check(codec::collect(*equal).empty(),"shared multi-output producer evaluated random() twice");
    auto counts=compiler.Query("SELECT count(*) FROM "+read_port(0)+" UNION ALL SELECT count(*) FROM "+read_port(1));
    check(codec::collect(*counts)==codec::Rows{{"4097"},{"4097"}},"multi-output bags differ");
    // Incremental plan validation must keep aliases for cached nonzero ports.
    auto same_schema=decode_native_region(multi);same_schema.nodes[2].fragment=identity;
    ExecutionPlan plan;plan.partition_count=1;plan.result_stage=2;
    PlanStage shared;shared.id=1;shared.native_fragment=make_native_region_base(same_schema,multi.sources)->fragment();
    PlanTask shared_task;shared_task.id=0;shared_task.inputs={PlanInput{"file://"+file.string(),{},false}};
    shared_task.input_ports={{1,{0},PartitionReadKind::Source,0}};
    shared_task.output_ports={{0,OutputLayout::Single,1,0,0},{1,OutputLayout::Single,1,0,0}};shared.tasks={shared_task};
    const auto join_consumer=[&](const std::string &suffix) {
        return fragment("SELECT a.k,a.v FROM lemo_fragment_input_1() a JOIN lemo_fragment_input_2() b ON a.k=b.k"+suffix,
            {{1,"shared-region",schema},{2,"shared-region",schema}});
    };
    PlanStage consumer;consumer.id=2;consumer.native_fragment=join_consumer("");
    PlanTask consumer_task;consumer_task.id=0;consumer_task.inputs={
        PlanInput{{},ProducerPartition{1,0,0,0}},PlanInput{{},ProducerPartition{1,0,0,1}}};
    consumer_task.input_ports={{1,{0},PartitionReadKind::Narrow,0},{2,{1},PartitionReadKind::Narrow,0}};
    consumer_task.output_ports={{0,OutputLayout::Single,1,0,0}};consumer.tasks={consumer_task};
    plan.stages={shared,consumer};const auto base=make_plan_snapshot(plan,"multi-cache");
    const auto identical=make_plan_snapshot(plan,"multi-cache",base);
    check(identical->validation_reuse().checked_stages==0 &&
        identical->task_base(1,0)==base->task_base(1,0),"unchanged multi-output proof was rebuilt");
    const auto original_wire=encode_plan(plan,"multi-cache");
    auto expanded=expand_native_execution_regions_for_validation(plan);
    (void)validate_typed_execution_plan(expanded);
    const auto projected = std::find_if(expanded.stages.begin(), expanded.stages.end(),
        [&](const auto &stage) { return stage.id == consumer.id; });
    check(projected != expanded.stages.end() && projected->tasks.size() == 1,
        "inspection lost the multi-output consumer");
    const auto &inputs = projected->tasks.front().inputs;
    check(inputs.size() == 2 && inputs[0].producer && inputs[1].producer &&
        inputs[0].producer->stage_id == shared.id && inputs[0].producer->port == 0 &&
        inputs[1].producer->stage_id != shared.id && inputs[1].producer->port == 0,
        "inspection did not separate the two producer ports");
    {
        auto invalid_projection = plan;
        invalid_projection.stages.back().tasks.front().native_variant = 1;
        codec::fails([&] { (void)expand_native_execution_regions_for_validation(invalid_projection); }, "unknown Task variant");
        invalid_projection = plan;
        invalid_projection.stages.back().tasks.front().input_ports.front().inputs = {2};
        codec::fails([&] { (void)expand_native_execution_regions_for_validation(invalid_projection); }, "input index outside domain");
    }
    check(encode_plan(plan,"multi-cache")==original_wire,"validation expansion changed its caller");
    std::shared_ptr<const ExecutionPlanValidation> proof;
    PlanValidationReuse reuse;
    (void)validate_plan_reusing(plan,nullptr,proof,reuse);
    test::verify_validation_view(plan,proof);
    for(unsigned fault=0;fault<20;++fault) {
        auto candidate=plan;
        if(fault==0)candidate.stages[0].tasks[0].inputs[0].uri+="-revision";
        if(fault==1)candidate.stages[0].tasks.push_back(candidate.stages[0].tasks.front());
        if(fault==2)candidate.stages[1].tasks[0].inputs[0].producer->port=99;
        if(fault==3)candidate.stages[0].tasks[0].inputs.clear();
        if(fault==4)candidate.stages[0].tasks[0].native_variant=129;
        if(fault==5)candidate.result_port=99;
        if(fault==6)candidate.strategy_reason+=" header revision";
        if(fault==7)candidate.stages[1].tasks[0].inputs[0].producer->stage_id=candidate.stages[1].id;
        auto &binding=candidate.stages[0].tasks[0];
        if(fault==8)binding.input_ports.push_back(binding.input_ports.front());
        if(fault==9)binding.input_ports.front().inputs={0,0};
        if(fault==10)binding.input_ports.front().inputs={999};
        if(fault==11)binding.inputs.front().range=ParquetReadRange{3,2};
        if(fault==12)binding.inputs.front().empty=true;
        if(fault==13)binding.output_ports.clear();
        if(fault==14)binding.output_ports.front().buckets=0;
        if(fault==15)binding.output_ports.front().key_fields={99};
        if(fault==16)binding.output_ports.front().port=99;
        if(fault==17)binding.output_ports.front().partition=1;
        if(fault==18)binding.inputs.push_back(binding.inputs.front());
        if(fault==19)binding.input_ports.front().kind=static_cast<PartitionReadKind>(99);
        if(fault>=8) {
            bool rejected=false;try {(void)validate_plan(candidate);}catch(const std::exception &){rejected=true;}
            check(rejected,"binding view accepted malformed port/layout/input contract");
        }
        test::verify_validation_view(candidate,proof);
    }

    auto rejected_proof=proof;
    auto invalid=plan;invalid.stages[1].tasks[0].inputs[1].producer->port=99;
    codec::fails([&]{(void)validate_plan_reusing(invalid,proof,rejected_proof,reuse);},"port");
    check(rejected_proof==proof,"failed multi-output validation published partial evidence");
    const auto retained=make_plan_snapshot_from_validation(plan,"multi-cache",proof);
    check(retained->validation_reuse().checked_stages==0 && retained->sha256()==base->sha256(),
        "failed revision damaged retained multi-output evidence");
    plan.stages[1].native_fragment=join_consumer(" WHERE a.k>0");
    const auto revised=make_plan_snapshot(plan,"multi-cache",base);
    check(revised->task_base(1,0)==base->task_base(1,0) &&
        revised->validation_reuse().checked_stages==1,
        "consumer revision lost unchanged multi-output producer proof");
    check(describe_plan(*revised)==describe_plan(plan),"moved multi-output proof changed the plan");
    auto malformed=task;malformed.output_ports.pop_back();
    codec::fails([&]{validate_task_spec(malformed);},"output");
    // Explicit single-output Tasks use the same sink/publication boundary.
    auto single_graph=decode_native_region(multi);
    single_graph.nodes.pop_back();single_graph.outputs={{0,2}};
    auto single=task;single.identity.query_id="shared-single-output";
    single.output_directory=directory/"shared-single-output";single.output_ports.resize(1);
    single.native_fragment=make_native_region_base(single_graph,multi.sources)->fragment();
    execute_task(single);
    const auto single_result=accept_result(single);
    uint64_t single_rows=0;
    for (const auto &output : single_result.outputs) {
        check(output.port==0,"single output published another port");single_rows+=output.rows;
    }
    check(single_rows==4097 && single_result.outputs.size()==7,"single output lost rows or Hash buckets");
    single_graph.nodes.back().fragment=throwing;
    auto single_failed=single;single_failed.identity.attempt_id=1;
    single_failed.output_directory=directory/"shared-single-failed";
    single_failed.native_fragment=make_native_region_base(single_graph,multi.sources)->fragment();
    codec::fails([&]{execute_task(single_failed);},"Conversion");
    check(!std::filesystem::exists(single_failed.output_directory) &&
        !std::filesystem::exists(single_failed.output_directory.string()+".tmp"),"failed single Task exposed partial output");
    // Failure after any private output has begun must publish no partial port.
    auto failing_region=decode_native_region(multi);failing_region.nodes[2].fragment=throwing;
    auto failed=task;failed.identity.attempt_id=1;failed.output_directory=directory/"shared-multi-failed";
    failed.native_fragment=make_native_region_base(failing_region,multi.sources)->fragment();
    codec::fails([&]{execute_task(failed);},"Conversion");
    check(!std::filesystem::exists(failed.output_directory) &&
        !std::filesystem::exists(failed.output_directory.string()+".tmp"),"failed Task exposed partial output");
    DuckDBExecutor cancelled((directory/"shared-cancel-spill").string());cancelled.request_stop();
    auto single_stopped=single;single_stopped.identity.attempt_id=2;
    single_stopped.output_directory=directory/"shared-single-cancelled";
    bool single_interrupted=false;
    try {execute_task(single_stopped,&cancelled);}catch(const std::exception &) {single_interrupted=true;}
    check(single_interrupted && !std::filesystem::exists(single_stopped.output_directory) &&
        !std::filesystem::exists(single_stopped.output_directory.string()+".tmp"),"cancelled single Task exposed partial output");
    auto stopped=task;stopped.identity.attempt_id=2;stopped.output_directory=directory/"shared-multi-cancelled";
    bool interrupted=false;try {execute_task(stopped,&cancelled);}catch(const std::exception &) {interrupted=true;}
    check(interrupted && !std::filesystem::exists(stopped.output_directory) &&
        !std::filesystem::exists(stopped.output_directory.string()+".tmp"),"cancelled Task exposed partial output");
    d::Connection cancel_pipeline(database);size_t cancellation_batches=0;
    auto cancel_root=restore_native_task(cancel_pipeline,multi,{{1,{file.string()},false,{}}},
        [&](uint32_t,const d::vector<d::LogicalType> &) {
            return NativeTaskOutputSink{[&](d::DataChunk &) {
                ++cancellation_batches;cancel_pipeline.Interrupt();
            }};
        });
    auto cancelled_result=cancel_pipeline.Query(d::make_uniq<d::LogicalPlanStatement>(std::move(cancel_root)));
    if(!cancelled_result->HasError())while(auto batch=cancelled_result->Fetch())if(!batch->size())break;
    check(cancellation_batches && cancelled_result->HasError(),"multi-output native sinks ignored cancellation");
    std::filesystem::remove_all(task.output_directory);
    std::filesystem::remove(file);
    std::cout << "PASS shared region single evaluation, nested owners and demand errors" << std::endl;
}
