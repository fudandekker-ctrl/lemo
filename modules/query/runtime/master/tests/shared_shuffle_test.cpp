#include "lemo/common/wire_namespace.hpp"
#include "lemo/executor/executor.hpp"
#include "lemo/cli/query_planning.hpp"
#include "lemo/storage/immutable_file.hpp"
#include "../../../../../tests/schema_fixture.hpp"
#include "../../../../../tests/native_task_plan_fixture.hpp"
#include "../../../../../tests/registered_cluster_fixture.hpp"
#include "lemo/master/shuffle_metadata.hpp"
#include "lemo/adaptive/native_planning.hpp"
#include "lemo/compilation/table_output.hpp"
#include "lemo/master/stage_outputs.hpp"
#include "lemo/plan/capacity.hpp"
#include "lemo/worker/server.hpp"
#include "lemo/worker/client.hpp"
#include <transport.grpc.pb.h>
#include <grpcpp/grpcpp.h>
#include <atomic>
#include <chrono>
#include <iostream>
#include <thread>
#include <unistd.h>

using namespace lemo;
namespace fs=std::filesystem;
namespace {
void check(bool value,const char *message) {if(!value)throw std::runtime_error(message);}
template<class F> void rejects(F f) {bool failed=false;try{f();}catch(const std::exception &){failed=true;}check(failed,"invalid shared dependency accepted");}
NativeTaskFragment shape_fragment() {
    NativeTaskFragment f;f.format_version=2;f.engine_version="v2.0.0";f.build_id=native_fragment_build_id;
    f.payload="shared-domain-contract";f.sources={{1,"data",raw_schema()}};f.output_schema=raw_schema();
    f.partitioning={NativePartitionScope::RowLocal,{}};return f;
}
ExecutionPlan shape_plan(uint32_t maps,uint32_t buckets) {
    ExecutionPlan plan;plan.partition_count=buckets;plan.result_stage=7;
    PlanStage producer;producer.id=3;producer.native_fragment=shape_fragment();producer.exchanges={{5,0,ExchangeKind::Hash,buckets,1}};
    for(uint32_t i=0;i<maps;++i) {
        PlanTask task;task.id=i*3+7;task.inputs={{"file:///shared-shuffle-shape-"+std::to_string(i),{}}};
        task.input_ports={{1,{0},PartitionReadKind::Source,0}};task.output_ports={{0,OutputLayout::Hash,buckets,0,1}};producer.tasks.push_back(std::move(task));
    }
    PlanStage consumer;consumer.id=7;consumer.native_fragment=shape_fragment();
    for(uint32_t i=0;i<buckets;++i) {
        PlanTask task;task.id=i;PlanInput input;input.producer=ProducerPartition{3,7,i,0};input.shuffle=SharedShuffleRead{0,maps,i+1};
        task.inputs={input};task.input_ports={{1,{0},PartitionReadKind::Shuffle,5}};task.output_ports={{0,OutputLayout::Single,1,0,0}};consumer.tasks.push_back(std::move(task));
    }
    plan.stages={std::move(producer),std::move(consumer)};return plan;
}
void shape_contracts() {
    {
        auto zero=shape_plan(0,3);
        for(auto &task:zero.stages.back().tasks)task.inputs[0].producer->task_id=0;
        validate_plan(zero);
        const auto wire=encode_plan(zero,"zero-map");
        check(encode_plan(decode_plan(wire,"zero-map"),"zero-map")==wire,"zero-map Exchange codec lost its domain");
        auto bad=zero;bad.stages.back().tasks[0].inputs[0].producer->task_id=7;rejects([&]{validate_plan(bad);});
        bad=zero;bad.stages.back().tasks[0].inputs[0].shuffle->map_end=1;rejects([&]{validate_plan(bad);});
        bad=zero;bad.stages.back().tasks.erase(bad.stages.back().tasks.begin()+1);rejects([&]{validate_plan(bad);});
        bad=zero;bad.stages.back().tasks[0].inputs[0].shuffle->bucket_end=4;rejects([&]{validate_plan(bad);});
        bad=zero;bad.partition_count=0;rejects([&]{validate_plan(bad);});
        auto empty=zero;empty.stages.resize(1);empty.stages.front().exchanges.clear();
        empty.result_stage=3;empty.partition_count=0;validate_plan(empty);
        const auto empty_wire=encode_plan(empty,"zero-result");
        check(encode_plan(decode_plan(empty_wire,"zero-result"),"zero-result")==empty_wire,
            "zero-partition result codec lost its domain");
    }
    for(const auto dimensions:{std::pair<uint32_t,uint32_t>{1280,256},{4096,256},{10001,1}}) {
        const auto plan=shape_plan(dimensions.first,dimensions.second);validate_plan(plan);
        const auto wire=encode_plan(plan,"shared-shape");check(wire.rfind("LEMO_EXECUTION_PLAN 26\n",0)==0,"shared plan lost codec capability");
        check(encode_plan(decode_plan(wire,"shared-shape"),"shared-shape")==wire,"shared plan codec changed domain");
        size_t records=0;for(const auto &stage:plan.stages)for(const auto &task:stage.tasks)records+=task.inputs.size();
        check(records==uint64_t(dimensions.first)+dimensions.second,"plan contains a Cartesian dependency expansion");
    }
    {
        auto insert = shape_plan(2, 2);
        plan_table_output(insert, insert.stages.back().native_fragment->output_schema);
        const auto encoded = encode_plan(insert, "shared-table-output");
        check(encode_plan(decode_plan(encoded, "shared-table-output"), "shared-table-output") == encoded,
            "shared plan codec changed table output");
    }
    // The admission budget measures stored metadata, not the Map x bucket product.
    {
        auto oversized=shape_plan(1,1);
        oversized.stages.back().tasks.front().input_ports.front().inputs.resize(max_rdd_partition_entries + 1, 0);
        bool capacity=false;
        try {validate_plan(oversized);} catch(const PlanCapacityExceeded &) {capacity=true;}
        check(capacity,"stored metadata did not retain a bounded capacity guard");
    }
    const auto valid=shape_plan(5,3);
    for(unsigned fault=0;fault<6;++fault) {
        auto bad=valid;auto &task=bad.stages.back().tasks.front();auto &input=task.inputs.front();
        if(fault==0)--input.shuffle->map_end;
        if(fault==1)input.shuffle->map_begin=1;
        if(fault==2){task.inputs.push_back(input);task.input_ports[0].inputs.push_back(1);}
        if(fault==3)bad.stages.back().tasks.erase(bad.stages.back().tasks.begin()+1);
        if(fault==4)task.input_ports[0].exchange=6;
        if(fault==5){input.producer.reset();input.uri="file:///forged-source";task.input_ports[0].kind=PartitionReadKind::Source;task.input_ports[0].exchange=0;}
        rejects([&]{validate_plan(bad);});
    }
    PlanTask task;PlanInputPort port;
    for(uint32_t b=0;b<3;++b)append_shared_plan_input(task,port,valid.stages.back().tasks[b].inputs.front());
    check(task.inputs.size()==1 && task.inputs[0].shuffle->bucket_end==3,"coalesce expanded input records");
    const PlanShuffleDomains domains(valid);SharedShuffleCoverage complete;complete.add(domains.check(task.inputs[0]),task.inputs[0],0);
    check(complete.complete(0,3,true),"merged range lost complete map domain");
}
void description_contracts() {
    const auto plan=shape_plan(1280,256);
    const auto wire=encode_plan(plan,"description-contract");
    const auto snapshot=make_plan_snapshot(plan,"description-contract");
    const auto text=describe_plan(*snapshot);
    check(text==describe_plan(plan),"snapshot and value descriptions differ");
    check(text.size()<=max_plan_description_bytes && text.find('\0')==std::string::npos,"description crossed text envelope");
    check(text.find("task_count 1280\n")!=std::string::npos && text.find("task_count 256\n")!=std::string::npos,
        "description sampled away actual Task counts");
    check(text.find("maps 0 1280 buckets 0 256")!=std::string::npos && text.find("exchange 5 output_port 0 kind 0 buckets 256")!=std::string::npos,
        "Stage summary lost shared Exchange domain");
    check(text.find("task_details shown 4 omitted 1532")!=std::string::npos,"description lost omitted Task accounting");
    check(encode_plan(snapshot->plan(),"description-contract")==wire,"display changed executable plan encoding");
    for(size_t budget:{size_t(256),size_t(1024),size_t(32768)}) {
        const auto clipped=describe_plan(*snapshot,budget);
        check(clipped.size()<=budget && clipped.rfind("LEMO_PLAN 1\n",0)==0,"bounded description broke header/budget");
        if(budget==256)check(clipped.find("description_truncated")!=std::string::npos,"byte truncation was silent");
    }
    rejects([&]{describe_plan(*snapshot,255);});
    auto wide=shape_plan(1,1);wide.strategy_reason="\n"+std::string(1024*1024,'x');
    wide.stages[0].tasks[0].inputs[0].uri+=std::string(4096,'y');
    const auto fields=describe_plan(wide);
    check(fields.size()<32768 && fields.find("[field_truncated]")!=std::string::npos && fields.find("\\x0a")!=std::string::npos,
        "large/control-character fields escaped the display budget");
    auto chain=shape_plan(1,1);uint32_t previous=7;
    for(uint32_t id=8;id<208;++id) {
        auto stage=chain.stages[1];stage.id=id;
        auto &task=stage.tasks.front();task.inputs.front().producer=ProducerPartition{previous,0,0,0};task.inputs.front().shuffle.reset();
        task.input_ports.front().kind=PartitionReadKind::Narrow;task.input_ports.front().exchange=0;
        chain.stages.push_back(std::move(stage));previous=id;
    }
    chain.result_stage=previous;const auto many=make_plan_snapshot(chain,"many-stages");
    const auto clipped=describe_plan(*many,4096);
    check(clipped.size()<=4096 && clipped.find("description_truncated omitted_stages ")!=std::string::npos,
        "many Stage summaries escaped total budget");
    auto bad=plan;bad.stages.back().tasks[0].inputs[0].shuffle->map_end=0;
    rejects([&]{describe_plan(bad);});
}
void recovery_contracts(const fs::path &root) {
    const auto plan=shape_plan(2,1);
    StageOutputTracker outputs(plan,"shared-recovery",std::string(64,'a'),root);
    const auto selected=[&](uint32_t map,uint32_t attempt) {
        SelectedTaskOutput value;value.local.identity={"shared-recovery",3,map,attempt};
        value.local.outputs={{0,root/(std::to_string(map)+"-"+std::to_string(attempt)+".parquet"),4,100,0}};value.worker.endpoint={"127.0.0.1",1234};value.worker.incarnation="producer-v1";
        value.sha256={std::string(64,'b')};value.sources={{value.worker.endpoint,remote_task_key(value.local.identity)+output_suffix(0,0),100,{}, {},InputOrigin::ExchangeOutput}};
        return value;
    };
    outputs.register_selected(selected(7,0));outputs.register_selected(selected(10,0));outputs.commit(3);
    RemoteTask request;request.spec.identity={"shared-recovery",7,0,0};request.files={{}};
    request.shuffle_reads={{0,{"127.0.0.1",2345},std::string(64,'c'),3,0,5,0,2,0,1}};
    ShuffleBlockIdentity failure{{"shared-recovery",3,10,0},"producer-v1",0,0,std::string(64,'c')};
    const auto loss=outputs.input_lost(request,0,failure);
    check(loss && loss->identity && *loss->identity==failure.producer,"shared FetchFailed selected wrong producer");
    check(outputs.invalidate(failure.producer),"shared producer invalidation missing");
    check(!outputs.ready(3) && outputs.input_lost(request,0,failure) && !outputs.input_lost(request,0,failure)->identity,
        "duplicate shared failure did not join existing Stage repair");
    outputs.register_selected(selected(10,1));outputs.commit(3);
    check(!outputs.input_lost(request,0,failure),"late shared failure invalidated replacement Attempt");
    auto foreign=failure;foreign.snapshot=std::string(64,'d');rejects([&]{outputs.input_lost(request,0,foreign);});
    foreign=failure;foreign.producer.task_id=13;rejects([&]{outputs.input_lost(request,0,foreign);});
    foreign=failure;foreign.bucket=1;rejects([&]{outputs.input_lost(request,0,foreign);});
    rejects([&]{outputs.input_lost(request,0);});
}
void compact_empty_contracts(const fs::path &root) {
    const auto plan = shape_plan(2, 65); // Cross the bitmap word boundary.
    const auto query = "compact-empty";
    const auto hash = std::string(64, 'a');
    StageOutputTracker outputs(plan, query, hash, root);
    const auto receipt = [&](size_t map, uint32_t attempt, bool payload) {
        const auto &task = plan.stages.front().tasks.at(map);
        const TaskIdentity id{query, 3, task.id, attempt};
        SelectedTaskOutput output;
        output.local.identity = id;
        output.worker.endpoint = {"127.0.0.1", 1234};
        output.worker.incarnation = map ? "stable" : attempt ? "replacement" : "lost";
        output.worker.registration = output.worker.incarnation;
        for (uint32_t bucket = 0; bucket < 65; ++bucket) {
            const auto key = remote_task_key(id) + output_suffix(0, bucket);
            const bool present = payload && bucket == 64;
            output.local.outputs.push_back({bucket, fs::path("/objects") / key, present ? 2u : 0u,
                present ? 101u : 0u, 0});
            output.sources.push_back({output.worker.endpoint, key, present ? 101u : 0u, {}, {},
                InputOrigin::ExchangeOutput});
            output.sha256.push_back(present ? std::string(64, 'b') : fingerprint_bytes("").sha256);
        }
        auto spec = StageTaskBase(plan.stages.front(), 0).bind(task, id, "/validate");
        spec.sparse_shuffle = true;
        return std::make_pair(std::move(spec), std::move(output));
    };
    const auto dense_receipt = receipt(0, 0, true);
    const auto &spec = dense_receipt.first;
    const auto &dense = dense_receipt.second;
    auto incomplete = dense;
    incomplete.local.outputs.pop_back();
    rejects([&] { OutputTracker::prepare_selected(spec, incomplete); });
    auto wrong_location = dense;
    wrong_location.local.outputs[0].path = "/objects/foreign";
    rejects([&] { OutputTracker::prepare_selected(spec, wrong_location); });
    auto wrong_digest = dense;
    wrong_digest.sha256[0] = std::string(64, 'c');
    rejects([&] { OutputTracker::prepare_selected(spec, wrong_digest); });

    auto first = OutputTracker::prepare_selected(spec, dense);
    auto [other_spec, other_dense] = receipt(1, 0, false);
    auto other = OutputTracker::prepare_selected(other_spec, other_dense);
    check(first.local.outputs.size() == 1 && first.sources.size() == 1 && first.sha256.size() == 1 &&
        other.local.outputs.empty() && other.sources.empty() && other.sha256.empty(), "empty buckets retain dense metadata");
    check(first.is_compact_empty(0, 63) && !first.is_compact_empty(0, 64) &&
        other.is_compact_empty(0, 64) && !other.is_compact_empty(0, 65) &&
        !other.is_compact_empty(1, 64), "bitmap confused missing coordinates with empty buckets");

    const auto lost_worker = first.worker;
    const auto old = first.local.identity;
    outputs.selected(std::move(first));
    outputs.selected(std::move(other));
    const auto lost = outputs.on_worker(lost_worker);
    check(lost == std::vector<TaskIdentity>{old}, "unfinished Stage lost the compact selection identity");
    check(outputs.invalidate(old), "lost pending compact selection survived");
    outputs.collect(3, {{other_dense.local.identity, {}}});
    check(outputs.missing(3) == std::vector<uint32_t>{old.task_id}, "healthy sibling was lost or missing producer looked empty");

    auto [retry_spec, retry_dense] = receipt(0, 1, true);
    outputs.selected(OutputTracker::prepare_selected(retry_spec, retry_dense));
    outputs.collect(3, {{retry_dense.local.identity, {}}});
    outputs.commit(3);
    const auto &materialization = *outputs.materialization(3);
    const auto expected = summarize_stage(plan, query, hash, 3, {retry_dense.local, other_dense.local});
    check(encode_stage_statistics(materialization.statistics) == encode_stage_statistics(expected) &&
        encode_stage_statistics(summarize_materialized_stage(plan, materialization)) == encode_stage_statistics(expected),
        "compact selection changed stage statistics or omitted an all-empty producer");

    ShuffleMetadataRegistry registry;
    const PlanShuffleDomains domains(plan);
    const auto &domain = domains.domain({3, 7, 0, 0});
    const auto view = registry.publish(query, domain, outputs.inputs(7));
    RemoteShuffleRead read{0, {"127.0.0.1", 2345}, view->token, 3, 0, 5, 0, 2, 63, 65};
    const auto page = registry.page({query, read, 0, 4});
    check(page.blocks.size() == 4 && page.blocks[0].empty && page.blocks[1].empty &&
        !page.blocks[2].empty && page.blocks[2].file.bytes == 101 && page.blocks[3].empty &&
        page.blocks[0].identity.producer == retry_dense.local.identity &&
        page.blocks[3].sha256 == fingerprint_bytes("").sha256,
        "metadata page lost empty proofs, payload, or replacement attempt");
    const auto wire = protobuf::from_wire(protobuf::to_wire(page.blocks[3]));
    check(wire.empty && wire.sha256 == page.blocks[3].sha256 &&
        wire.identity.producer == other_dense.local.identity, "wire changed compact empty proof");
    check(!outputs.invalidate(old), "stale Worker loss erased replacement");
    check(outputs.invalidate(retry_dense.local.identity) && !outputs.ready(3), "published compact selection survived loss");
    rejects([&] { outputs.inputs(7); });
}
class MetadataPeer : private wire::Cluster::CallbackService {
public:
    explicit MetadataPeer(const fs::path &root):transport({"127.0.0.1",0},"127.0.0.1",root,ServerOptions{128,32,2}) {
        transport.add_service(this);transport.start();
    }
    ~MetadataPeer(){transport.stop();transport.join();}
    NetworkServer transport;ShuffleMetadataRegistry registry;std::atomic<size_t> pages{0};
private:
    grpc::ServerUnaryReactor *ShuffleMetadata(grpc::CallbackServerContext *context,
        const wire::ShuffleMetadataRequest *request,wire::ShuffleMetadataPage *response) override {
        return transport.dispatch(context,[this,request,response] {
            ++pages;check(request->count()<=128,"unbounded metadata page");
            const auto page=registry.page({request->query(),protobuf::from_wire(request->read()),request->offset(),request->count()});
            response->set_snapshot(page.snapshot);response->set_offset(page.offset);response->set_total(page.total);
            for(const auto &block:page.blocks)*response->add_blocks()=protobuf::to_wire(block);
        });
    }
};
RemoteStatus wait(NetworkClient &client,const std::string &incarnation,const TaskIdentity &identity) {
    const auto deadline=std::chrono::steady_clock::now()+std::chrono::seconds(30);
    while(std::chrono::steady_clock::now()<deadline) {
        auto status=client.status(incarnation,identity);if(terminal_task_status(status.state))return status;
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    throw std::runtime_error("shared Shuffle Worker timeout");
}
int64_t scalar(DuckDBExecutor &db,const std::string &sql) {
    int64_t value=-1;db.query(sql,[&](duckdb_data_chunk chunk){if(duckdb_data_chunk_get_size(chunk))value=*static_cast<int64_t *>(duckdb_vector_get_data(duckdb_data_chunk_get_vector(chunk,0)));return true;});return value;
}
void worker_contracts(const fs::path &root,DuckDBExecutor &db) {
    const auto data=root/"data.parquet";
    db.query("COPY (SELECT * FROM (VALUES (1::BIGINT,10::BIGINT),(2::BIGINT,20::BIGINT),(NULL::BIGINT,NULL::BIGINT),(1::BIGINT,10::BIGINT)) t(user_id,amount)) TO "+sql_string(data.string())+" (FORMAT PARQUET)");
    const auto receipt=fingerprint_local_file(data);
    MetadataPeer peer(root/"metadata");peer.transport.publish("payload",data);
    WorkerServer worker({"127.0.0.1",0},"127.0.0.1",root/"worker");worker.start();
    NetworkClient client(worker.endpoint(),1000);
    constexpr uint32_t maps=10001;
    auto ids=std::make_shared<std::vector<uint32_t>>();for(uint32_t i=0;i<maps;++i)ids->push_back(i*3+7);
    PlanShuffleDomains::Domain domain{3,0,5,1,ExchangeKind::Hash,ids};
    OutputTracker::InputSnapshot selected;
    for(uint32_t i=0;i<maps;++i) {
        auto output=std::make_shared<SelectedTaskOutput>();output->local.identity={"shared-reader",3,ids->at(i),0};
        output->worker.incarnation=peer.transport.incarnation();output->worker.endpoint=peer.transport.endpoint();
        const bool payload=i==0 || i+1==maps;
        output->local.outputs={{0,{},payload?4u:0u,payload?receipt.bytes:0u,0}};output->output_indices.emplace(std::make_pair(0u,0u),0);
        output->sources={payload?RemoteFile{peer.transport.endpoint(),i?"payload":"missing",receipt.bytes,{}, {},InputOrigin::ExchangeOutput}:RemoteFile{}};
        output->sha256={payload?receipt.sha256:fingerprint_bytes("").sha256};selected.emplace(std::make_pair(3u,ids->at(i)),std::move(output));
    }
    auto first=peer.registry.publish("shared-reader",domain,selected);
    RemoteTask request;request.spec.identity={"shared-reader",7,0,0};request.spec.output_directory="/network/output";
    const TableDefinition source({data},raw_schema());auto query=test::scan_query_fixture("data",source);
    request.spec.native_fragment=test::fixed_task_fragment(query,{{"data",source}});request.spec.inputs={{{},0,{},true}};request.files={{}};
    request.spec.input_ports={{request.spec.native_fragment->sources.front().port,{0}}};request.spec.output_ports={{0,OutputLayout::Single,1,0,0}};
    request.shuffle_reads={{0,peer.transport.endpoint(),first->token,3,0,5,0,maps,0,1}};
    const auto encoded=encode_remote_task(request);
    check(encoded.rfind("LEMO_REMOTE 12\n",0)==0 && encode_remote_task(decode_remote_task(encoded))==encoded,"shared Remote codec changed selection");
    check(encode_remote_task(protobuf::from_wire(protobuf::to_wire(request)))==encoded,"shared read lost on typed wire");
    client.submit(worker.incarnation(),request);const auto failed=wait(client,worker.incarnation(),request.spec.identity);
    check(failed.state=="fetch_failed" && failed.failure && failed.failure->input==0 && failed.failure->shuffle &&
        failed.failure->shuffle->producer==selected.begin()->second->local.identity && failed.failure->shuffle->snapshot==first->token,
        "shared fetch failure lost logical input/selected producer identity");
    auto replacement=std::make_shared<SelectedTaskOutput>(*selected.begin()->second);replacement->local.identity.attempt_id=1;replacement->sources[0].key="payload";selected.begin()->second=replacement;
    auto second=peer.registry.publish("shared-reader",domain,selected);check(first->token!=second->token,"retry reused old selected snapshot");
    request.spec.identity.attempt_id=1;request.shuffle_reads[0].snapshot=second->token;
    client.submit(worker.incarnation(),request);const auto success=wait(client,worker.incarnation(),request.spec.identity);
    check(success.state=="succeeded" && success.result,"compact Worker read failed");
    const auto output=root/"result.parquet";
    const auto &file=success.result->outputs.front();client.download(remote_task_key(success.result->identity)+output_suffix(file.port,file.partition),file.bytes,output);
    const auto actual="read_parquet("+sql_string(output.string())+")";
    const auto expected="read_parquet(["+sql_string(data.string())+","+sql_string(data.string())+"])";
    check(scalar(db,"WITH expected AS (SELECT * FROM "+expected+"), actual AS (SELECT * FROM "+actual+") SELECT count(*)::BIGINT FROM ((SELECT * FROM expected EXCEPT ALL SELECT * FROM actual) UNION ALL (SELECT * FROM actual EXCEPT ALL SELECT * FROM expected)) t")==0,
        "shared read changed the independent duplicate-preserving row bag");
    check(peer.pages.load()>=(maps+127)/128+1,"Worker did not use bounded metadata pages");
    // The same selected read can use receiver-owned Broadcast caching without
    // expanding its logical TaskSpec. A second reader reuses its ready object.
    request.shuffle_reads[0].broadcast=true;
    for(uint32_t attempt=2;attempt<4;++attempt) {
        request.spec.identity.attempt_id=attempt;client.submit(worker.incarnation(),request);
        const auto reused=wait(client,worker.incarnation(),request.spec.identity);
        check(reused.state=="succeeded" && reused.result && reused.result->outputs.front().rows==8,
            "shared Broadcast cache changed payload multiplicity");
    }
    auto bad=request;bad.shuffle_reads[0].map_end=0;rejects([&]{make_remote_task_snapshot(bad);});
    auto read=request.shuffle_reads[0];read.snapshot=first->token;
    check(peer.registry.page({"shared-reader",read,0,1}).blocks.front().identity.producer.attempt_id==0,"old reader mixed replacement Attempt");
    first.reset();rejects([&]{peer.registry.page({"shared-reader",read,0,1});});
    const auto deadline=std::chrono::steady_clock::now()+std::chrono::seconds(5);
    while(!client.close_query(worker.incarnation(),"shared-reader")) {
        check(std::chrono::steady_clock::now()<deadline,"shared read cleanup did not drain");std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    // A tiny production lowering/selection/dispatch path complements the large
    // reader fixture, which intentionally does not launch 10,001 map Tasks.
    const TableCatalog tables{{"data",source}};const auto grouped=test::grouped_sum_query_fixture("data",source);
    for(bool aqe:{false,true}) {
        NativePlanningOptions options;options.auto_broadcast=false;
        const auto plan=compile_native_query(grouped,tables,3,options);
        size_t shared=0;
        for(const auto &stage:plan.stages)for(const auto &task:stage.tasks)for(const auto &port:task.input_ports)if(port.exchange)
            for(auto index:port.inputs){check(bool(task.inputs.at(index).shuffle),"production lowering retained expanded Exchange inputs");++shared;}
        check(shared,"production fixture did not exercise a shared Exchange");
        NetworkOptions runtime;runtime.aqe_enabled=aqe;
        test::RegisteredCoordinator coordinator(root/(aqe?"aqe-on":"aqe-off"),{worker.endpoint()},runtime);
        const auto result=coordinator.execute(plan);
        // The production source contains one occurrence, independently of the
        // two-occurrence bag used above for the receiver fixture.
        check(scalar(db,"SELECT count(*)::BIGINT FROM ((SELECT user_id,sum(amount)::DECIMAL(38,0) FROM read_parquet("+sql_string(data.string())+") GROUP BY user_id EXCEPT ALL SELECT * FROM read_parquet("+sql_string(result.string())+")) UNION ALL (SELECT * FROM read_parquet("+sql_string(result.string())+") EXCEPT ALL SELECT user_id,sum(amount)::DECIMAL(38,0) FROM read_parquet("+sql_string(data.string())+") GROUP BY user_id)) t")==0,"production shared aggregation changed independent result");
    }
}
}
int main(int argc, char **argv) {
    const bool contracts_only=argc==2 && std::string(argv[1])=="--result-contracts";
    if(argc!=1 && !contracts_only)return 2;
    char name[]="/tmp/lemo-shared-shuffle-XXXXXX";const auto *directory=mkdtemp(name);if(!directory)return 1;const fs::path root=directory;
    try {shape_contracts();description_contracts();recovery_contracts(root/"recovery");compact_empty_contracts(root/"compact");if(contracts_only){fs::remove_all(root);std::cout<<"PASS shared output layout, selected Attempt recovery and compact empty contracts\n";return 0;}DuckDBExecutor db((root/"spill").string());worker_contracts(root,db);fs::remove_all(root);std::cout<<"PASS shared Shuffle shape, bounded Worker metadata, selected Attempt failure/retry, NULL/duplicate bag and AQE on/off\n";return 0;}
    catch(const std::exception &error){std::cerr<<error.what()<<"\nretained "<<root<<'\n';return 1;}
}
