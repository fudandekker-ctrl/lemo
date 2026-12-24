#include "lemo/protocol/task_analysis.hpp"
#include "gtest_runner.hpp"
#include "lemo/common/wire_namespace.hpp"
#include "lemo/protocol/execution_capacity.hpp"
#include "lemo/common/wire_size.hpp"
#include "../../../../tests/saved_artifact_fixture.hpp"
#include "../../../../tests/native_resource_fixture.hpp"
#include "lemo/protocol/worker_wire.hpp"
#include "../src/task_replay.hpp"
#include "lemo/worker/task_execution.hpp"
#include "lemo/worker/client.hpp"
#include "lemo/transport/server.hpp"
#include "lemo/master/scheduler_backend.hpp"
#include "transport.grpc.pb.h"
#include <atomic>
#include <filesystem>
#include <iostream>
#include <limits>
#include <chrono>
#include <type_traits>
#include <unistd.h>

using namespace lemo;
using lemo::test::read_task_spec;
namespace fs = std::filesystem;
namespace {
void require(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
void check_fragment_size(const NativeTaskFragment &fragment) {
    const auto wire = encode_native_task_fragment(fragment);
    const auto size = native_task_fragment_wire_size(fragment);
    require(size.bytes == wire.size() && size.quotes == uint64_t(std::count(wire.begin(), wire.end(), '"')) &&
        size.backslashes == uint64_t(std::count(wire.begin(), wire.end(), '\\')),
        "native wire sizing differs from actual bytes/escaping");
}
template<class F> void rejects(F action, int line = __builtin_LINE()) {
    bool rejected = false;
    try { action(); } catch (const std::exception &) { rejected = true; }
    if (!rejected) throw std::runtime_error("unsupported task accepted at line " + std::to_string(line));
}
void failure_roundtrip() {
    RemoteStatus status{"failed",1,TaskFailure{TaskFailureCategory::Execution,"original message",{},
        EngineDiagnostic{"duckdb","v2.0.0",EngineErrorPhase::Fetch,2}}, {}, {},19};
    const auto roundtrip=protobuf::from_wire(protobuf::to_wire(status));
    require(roundtrip.failure && roundtrip.detail()=="original message" && roundtrip.observation_sequence==19 &&
        roundtrip.failure->engine && roundtrip.failure->engine->engine=="duckdb" &&
        roundtrip.failure->engine->version=="v2.0.0" && roundtrip.failure->engine->phase==EngineErrorPhase::Fetch &&
        roundtrip.failure->engine->code==2,"Task failure lost engine diagnostic or original message");
    status.failure->engine->code.reset();
    require(!protobuf::from_wire(protobuf::to_wire(status)).failure->engine->code,"absent engine code invented a value");
    status.failure->engine.reset();
    require(!protobuf::from_wire(protobuf::to_wire(status)).failure->engine,"generic error invented engine diagnostic");
    status.state="fetch_failed";status.failure=TaskFailure{TaskFailureCategory::Fetch,"input",0,{}};
    require(protobuf::from_wire(protobuf::to_wire(status)).failed_input()==0,"fetch input zero lost presence");
    status.failure->input.reset();rejects([&]{protobuf::to_wire(status);});
    status.state="lost";status.failure=TaskFailure{TaskFailureCategory::Infrastructure,"network",{}, {}};
    require(protobuf::from_wire(protobuf::to_wire(status)).failure->category==TaskFailureCategory::Infrastructure,
        "infrastructure failure changed category");
    status.failure->engine=EngineDiagnostic{"duckdb","v2.0.0",EngineErrorPhase::Fetch,2};
    rejects([&]{protobuf::to_wire(status);});
    status.state="cancelled";status.failure.reset();status.cancellation_reason="user cancellation";
    const auto cancelled=protobuf::from_wire(protobuf::to_wire(status));
    require(!cancelled.failure && cancelled.cancellation_reason==status.cancellation_reason,"cancellation acquired failure facts");
    status.failure=TaskFailure{TaskFailureCategory::Execution,"late error",{}, {}};
    rejects([&]{protobuf::to_wire(status);});
    status={"running",0,{}, {},{},0};
    auto malformed=protobuf::to_wire(status);malformed.mutable_failure()->set_message("unexpected");
    rejects([&]{protobuf::from_wire(malformed);});
    status={"failed",1,TaskFailure{TaskFailureCategory::Execution,"error",{},EngineDiagnostic{"duckdb","v2.0.0",EngineErrorPhase::Prepare,{}}},{},{}};
    malformed=protobuf::to_wire(status);malformed.mutable_failure()->set_category(static_cast<wire::TaskFailure::Category>(99));
    rejects([&]{protobuf::from_wire(malformed);});
    malformed=protobuf::to_wire(status);malformed.mutable_failure()->mutable_engine()->set_phase(static_cast<wire::EngineDiagnostic::Phase>(99));
    rejects([&]{protobuf::from_wire(malformed);});
    status.result=ResultManifest{};rejects([&]{protobuf::to_wire(status);});
    status={"succeeded",1,{},{},{}};rejects([&]{protobuf::to_wire(status);});
}
void result_port_roundtrip(TaskSpec task) {
    static bool mapped_checked=false;
    // Sample the ordinary family here. Specialized families exercise their
    // mapped-read contracts in their own cases; result intent alone does not
    // qualify an otherwise unsupported input binding.
    const auto *fragment=task_native_fragment(task);
    const bool mapped_eligible=fragment && native_task_validation_class(*fragment)<=76 && !is_native_range_external(*fragment) &&
        !task.result_port && !task.table_output && !task.sparse_shuffle;
    if(!mapped_checked && mapped_eligible && !task.inputs.empty()) {
        mapped_checked=true;auto mapped=task;for(auto &input:mapped.inputs)input.parquet_read_schema={{7,"x",{StorageTypeId::BigInt},true}};
        const auto wire=encode_task_spec(mapped);
        if(mapped.computation_base) {const auto parts=task_text_parts(mapped);require(parts.prefix+*parts.computation+parts.suffix==wire,"mapped replay parts lost wrapper");}
        require(required_task_protocol(mapped)==lemo::current_task_protocol && !task_protocol_compatible(mapped, lemo::current_task_protocol + 1),
            "mapped input admitted old Worker");
        require(encode_task_spec(decode_task_spec(wire))==wire && encode_task_spec(protobuf::from_wire(protobuf::to_wire(mapped)))==wire &&
                encode_task_spec(make_task_spec_snapshot(mapped))==wire,"mapped read contract lost in codec");
    }
    const auto ordinary=encode_task_spec(task);
    task.result_port=task.output_ports.front().port;
    const auto encoded=encode_task_spec(task);
    require(required_task_protocol(task)==lemo::current_task_protocol && !task_protocol_compatible(task, lemo::current_task_protocol + 1),"query-result intent accepted an old Worker");
    require(encode_task_spec(decode_task_spec(encoded))==encoded &&
        encode_task_spec(protobuf::from_wire(protobuf::to_wire(task)))==encoded &&
        encode_task_spec(make_task_spec_snapshot(task))==encoded,"query-result port was lost in a codec");
    auto decoded=decode_task_spec(encoded);decoded.result_port.reset();
    require(encode_task_spec(decoded)==ordinary,"result intent changed the computation or Shuffle layout");
    task.result_port=UINT32_MAX;rejects([&]{validate_task_spec(task);});
}
void sparse_roundtrip(TaskSpec task) {
    result_port_roundtrip(task);
    task.sparse_shuffle=true;
    const auto wire=encode_task_spec(task);
    require(required_task_protocol(task)==lemo::current_task_protocol && !task_protocol_compatible(task, lemo::current_task_protocol + 1),
        "sparse Shuffle lost required computation capability");
    require(encode_task_spec(decode_task_spec(wire))==wire &&
        encode_task_spec(protobuf::from_wire(protobuf::to_wire(task)))==wire &&
        encode_task_spec(make_task_spec_snapshot(task))==wire,"sparse Shuffle changed wrapped computation");
    auto wrong=wire;
    const auto at=wrong.find("sparse_shuffle ");
    require(at!=std::string::npos,"sparse Shuffle flag missing");
    const auto end=wrong.find('\n',at);
    wrong.replace(at,end-at,"sparse_shuffle 2");
    if(wrong!=wire) rejects([&]{(void)decode_task_spec(wrong);});
}
void check_range_sample_base(const NativeTaskFragment &input, const NativeRangeSampleSpec &sample, bool general) {
    const auto child = make_task_computation_base(input);
    const auto direct = make_native_range_sample_base(child, sample, general);
    const auto raw = make_native_range_sample(input, sample, general);
    const auto received = protobuf::definition_from_wire(protobuf::definition_to_wire(*direct));
    require(direct->children().size() == 1 && direct->children().front() == child,
        "Range sampler rebuilt its checked input");
    for (const auto &base : {direct, received}) {
        require(base->encoded_fragment() == encode_native_task_fragment(raw) &&
            base->validation_class() == native_task_validation_class(raw) &&
            base->metrics() == child->metrics() && base->metric_expectations().size() == child->metric_expectations().size() &&
            base->range_sample() && !base->range_map() && !base->sample(),
            "Range sampler changed its canonical envelope, metrics or role");
        const auto &controls = *base->range_sample();
        require(controls.resample == sample.resample && controls.partitions == sample.partitions &&
            controls.seed == sample.seed && controls.fraction == sample.fraction &&
            controls.sample_size == sample.sample_size && controls.keys == sample.keys,
            "Range sampler changed its sketch or resampling controls");
    }
}
void check_range_map_base(const NativeTaskFragment &input, const NativeRangeMapSpec &map, bool general) {
    const auto child = make_task_computation_base(input);
    const auto direct = make_native_range_map_base(child, map, general);
    const auto decoded = make_task_computation_base(make_native_range_map(input, map, general));
    require(direct->children().size() == 1 && direct->children().front() == child &&
        direct->range_map() && direct->range_map()->bounds == map.bounds &&
        direct->encoded_fragment() == decoded->encoded_fragment() &&
        direct->validation_class() == decoded->validation_class() &&
        direct->metrics() == decoded->metrics() &&
        direct->metric_expectations().size() == decoded->metric_expectations().size(),
        "checked Range map changed its child, wire bytes or validation contract");
    const auto received = protobuf::definition_from_wire(protobuf::definition_to_wire(*direct));
    require(received->encoded_fragment() == direct->encoded_fragment() &&
        received->metrics() == direct->metrics(), "checked Range map changed at Worker receipt");
}
// Ordinary Spark Range Exchange uses immutable source transforms; original
// split zero must keep presence through both cached and transport paths.
void range_transform_roundtrip(const TaskSpec &seed) {
    NativeRangeSampleSpec sample;sample.partitions=1;sample.sample_size=3;sample.seed=17;sample.keys={{0,true,true}};
    const auto sampled=make_native_range_sample(*seed.native_fragment,sample);
    NativeRangeMapSpec map;map.input_partitions=1;map.buckets=3;map.keys=sample.keys;
    map.bounds={std::string("a\0b",3),std::string("b\xff",2)};
    const auto mapped=make_native_range_map(*seed.native_fragment,map);
    check_range_map_base(*seed.native_fragment, map, false);
    check_range_sample_base(*seed.native_fragment, sample, false);
    rejects([&] { make_native_range_sample_base({}, sample, false); });
    rejects([&] { make_native_range_sample_base(make_task_computation_base(mapped), sample, true); });
    rejects([&] { make_native_range_sample_base(make_task_computation_base(sampled), sample, true); });
    const auto child = make_task_computation_base(*seed.native_fragment);
    rejects([&] { make_native_range_map_base({}, map, false); });
    rejects([&] { make_native_range_map_base(make_task_computation_base(sampled), map, true); });
    rejects([&] { make_native_range_map_base(make_task_computation_base(mapped), map, true); });
    auto invalid_map = map;
    invalid_map.bounds[1] = invalid_map.bounds[0];
    rejects([&] { make_native_range_map_base(child, invalid_map, false); });
    invalid_map = map;
    invalid_map.keys.front().column_index = UINT32_MAX;
    rejects([&] { make_native_range_map_base(child, invalid_map, false); });
    for(bool route:{false,true}) {
        auto task=seed;task.native_fragment=route?mapped:sampled;task.input_partition=0;
        if(route)task.output_ports={{0,OutputLayout::Range,3,0,seed.native_fragment->output_schema.front().id}};
        check_fragment_size(*task.native_fragment);
        const auto wire=encode_task_spec(task);
        require(required_task_protocol(task)==lemo::current_task_protocol && !task_protocol_compatible(task, lemo::current_task_protocol + 1),
            "Range transform admitted old Worker");
        for(bool cached:{false,true}) {
            auto value=task;
            if(cached) {value.computation_base=make_task_computation_base(*value.native_fragment);value.native_fragment.reset();}
            require(encode_task_spec(value)==wire && encode_task_spec(make_task_spec_snapshot(value))==wire &&
                encode_task_spec(protobuf::from_wire(protobuf::to_wire(value)))==wire &&
                encode_task_spec(decode_task_spec(wire))==wire,"Range transform lost split zero or checked child");
            RemoteTask remote;remote.spec=value;
            require(encode_remote_task(decode_remote_task(encode_remote_task(remote)))==encode_remote_task(remote) &&
                encode_remote_task(make_remote_task_snapshot(remote))==encode_remote_task(remote),"Range transform Remote drift");
        }
        auto invalid=task;invalid.input_partition.reset();rejects([&]{validate_task_spec(invalid);});
        invalid=task;invalid.input_partition=1;rejects([&]{validate_task_spec(invalid);});
        invalid=seed;invalid.input_partition=0;rejects([&]{validate_task_spec(invalid);});
        if(route)sparse_roundtrip(task);else result_port_roundtrip(task);
        auto downgraded=wire;const auto header=downgraded.find(std::string("LEMO_TASK 3"));
        require(header!=std::string::npos,"Range transform Task header missing");
        downgraded.replace(header,std::string("LEMO_TASK 3").size(),"LEMO_TASK 0");
        rejects([&]{decode_task_spec(downgraded);});
    }
    auto bad=map;bad.bounds={"b","a"};rejects([&]{make_native_range_map(*seed.native_fragment,bad);});
    bad=map;bad.bounds.pop_back();rejects([&]{make_native_range_map(*seed.native_fragment,bad);});
    bad=map;bad.bounds={"a","a"};rejects([&]{make_native_range_map(*seed.native_fragment,bad);});
    rejects([&]{make_native_range_map(sampled,map);});
    rejects([&]{make_native_range_sample(mapped,sample);});
    auto wrong=sampled;wrong.output_schema=seed.native_fragment->output_schema;rejects([&]{validate_native_task_fragment(wrong);});
    auto bernoulli=sample;bernoulli.resample=true;bernoulli.sample_size=0;bernoulli.fraction=1;
    require(decode_native_range_sample(make_native_range_sample(*seed.native_fragment,bernoulli)).sample.fraction==1,
        "Bernoulli full sampling rate drift");
    bernoulli.fraction = 0.12345678901234567;
    check_range_sample_base(*seed.native_fragment, bernoulli, false);
    bernoulli.fraction=0;rejects([&]{make_native_range_sample(*seed.native_fragment,bernoulli);});
    rejects([&] { make_native_range_sample_base(child, bernoulli, false); });
}
void range_external_roundtrip(const TaskSpec &seed,const NativeTaskFragment &input) {
    require(input.sources.size()==1,"external Range fixture requires one real source");
    NativeRangeSampleSpec sample;sample.partitions=7;sample.sample_size=3;sample.seed=31;sample.keys={{0,false,true}};
    NativeRangeMapSpec map;map.input_partitions=7;map.buckets=3;map.keys=sample.keys;map.bounds={std::string("a\0",2),"b"};
    check_range_map_base(input, map, false);
    check_range_sample_base(input, sample, false);
    for(bool route:{false,true})for(bool mapped:{false,true}) {
        auto task=seed;task.native_fragment=route?make_native_range_map(input,map):make_native_range_sample(input,sample);
        task.input_partition=0;TaskInput empty;empty.empty=true;if(mapped)empty.parquet_read_schema=input.sources.front().schema;task.inputs={empty};task.input_ports={{input.sources[0].port,{0}}};
        if(route)task.output_ports={{0,OutputLayout::Range,3,0,input.output_schema.front().id}};
        require(task.native_fragment->format_version==(route?87u:86u) && required_task_protocol(task)==lemo::current_task_protocol &&
            !is_native_tail(*task.native_fragment) && !native_fragment_requires_input_order(*task.native_fragment) &&
            !task_protocol_compatible(task, lemo::current_task_protocol + 1),"external Range capability must be distinct from source-free/Expand/Tail");
        const auto encoded=encode_task_spec(task);
        require(encode_task_spec(make_task_spec_snapshot(task))==encoded,"uncached external Range snapshot drift");
        RemoteTask raw_remote;raw_remote.spec=task;raw_remote.files.resize(task.inputs.size());
        require(encode_remote_task(make_remote_task_snapshot(raw_remote))==encode_remote_task(raw_remote),"uncached external Range Remote drift");
        task.computation_base=make_task_computation_base(*task.native_fragment);task.native_fragment.reset();
        const auto parts=task_text_parts(task);
        require(parts.prefix+*parts.computation+parts.suffix==encoded,"external mapped Range replay parts drift");
        require(encode_task_spec(task)==encoded && encode_task_spec(make_task_spec_snapshot(task))==encoded &&
            encode_task_spec(protobuf::from_wire(protobuf::to_wire(task)))==encoded &&
            encode_task_spec(decode_task_spec(encoded))==encoded,"external Range lost checked child or original split zero");
        RemoteTask remote;remote.spec=task;remote.files.resize(task.inputs.size());
        require(encode_remote_task(make_remote_task_snapshot(remote))==encode_remote_task(remote) &&
            encode_remote_task(decode_remote_task(encode_remote_task(remote)))==encode_remote_task(remote),"external Range Remote drift");
        auto wrong=task;wrong.input_partition=7;rejects([&]{validate_task_spec(wrong);});
        wrong=task;wrong.input_ports.clear();rejects([&]{validate_task_spec(wrong);});
        auto old=*task_native_fragment(task);old.format_version=route?85:84;rejects([&]{validate_native_task_fragment(old);});
        if(route)sparse_roundtrip(task);else result_port_roundtrip(task);
    }
    auto repeated=input;auto second=input.sources.front();++second.port;second.identity+="-second";repeated.sources.push_back(second);
    rejects([&]{make_native_range_sample(repeated,sample);});
}
void remote_snapshots(const TaskSpec &seed, const fs::path &root) {
    static_assert(!std::is_copy_constructible_v<TaskComputationBase> &&
        !std::is_copy_assignable_v<TaskComputationBase>, "base must not acquire a mutable shared alias");
    const auto equivalent = [](const RemoteTask &request) {
        const auto old = decode_remote_task(encode_remote_task(request));
        const auto snapshot = make_remote_task_snapshot(request);
        require(protobuf::to_wire(old).SerializeAsString() == protobuf::to_wire(snapshot).SerializeAsString(),
            "local snapshot differs from Remote codec snapshot");
        require(encode_remote_task(old) == encode_remote_task(snapshot), "snapshot canonical text changed");
        const auto checked = CheckedRemoteTaskSnapshot::prepare(request);
        const auto before = encode_remote_task(*checked.task());
        for (uint32_t attempt : {0u, 9u, 10u, UINT32_MAX}) {
            auto expected = snapshot;
            expected.spec.identity.attempt_id = attempt;
            expected.registration = "attempt-registration";
            expected.log_context = {"attempt-context", 3, "master"};
            auto candidate = checked.bind_attempt(attempt, expected.registration, expected.log_context);
            require(candidate.task().spec.identity == expected.spec.identity,
                "restricted Attempt binding changed logical Task identity");
            const auto actual = std::move(candidate).finish();
            require(encode_remote_task(*actual) == encode_remote_task(make_remote_task_snapshot(expected)) &&
                actual->spec.computation_base == snapshot.spec.computation_base &&
                actual->log_context.request_id == expected.log_context.request_id,
                "checked Attempt differs from full canonical normalization");
        }
        require(encode_remote_task(*checked.task()) == before, "Attempt binding mutated its prepared source");
        rejects([&] { (void)std::move(checked.bind_attempt(1, "invalid/registration", {})).finish(); });
        return snapshot;
    };
    const auto rejected = [](const RemoteTask &request) {
        rejects([&] { (void)decode_remote_task(encode_remote_task(request)); });
        rejects([&] { (void)make_remote_task_snapshot(request); });
    };
    RemoteTask request; request.spec = seed;
    equivalent(request);
    // Admission may change the owned representation, never canonical content
    // or per-Task validation. Compare with the public raw codec as the oracle.
    for(bool regional:{false,true}) {
        auto raw=request;
        if(regional) {
            const auto leaf=*raw.spec.native_fragment;
            NativeExecutionRegionNode node;node.identity=1;node.fragment=leaf;
            for(const auto &source:leaf.sources)node.inputs.push_back({source.port,0,source.port,{}});
            raw.spec.native_fragment=make_native_region_base({{node},{{0,1}}},leaf.sources)->fragment();
            raw.spec.sparse_shuffle=true;
        }
        const auto expected=encode_remote_task(raw);
        auto owned=protobuf::from_wire(protobuf::to_wire(raw));
        owned.spec.computation_base=make_task_computation_base(*owned.spec.native_fragment);
        owned.spec.native_fragment.reset();
        validate_task_spec(owned.spec);
        if(!owned.spec.inputs.empty()) {
            auto mapped=owned.spec;for(auto &input:mapped.inputs)input.parquet_read_schema={{7,"x",{StorageTypeId::BigInt},true}};
            for(bool table:{false,true}) {
                auto intent=mapped;intent.table_output.reset();intent.result_port.reset();
                if(table)intent.table_output=TableOutput{intent.output_ports.front().port,logical_scalar_schema(owned.spec.computation_base->fragment().output_schema),"/iceberg/data/operation"};
                else intent.result_port=intent.output_ports.front().port;
                const auto parts=task_text_parts(intent);
                require(parts.prefix+*parts.computation+parts.suffix==encode_task_spec(intent),"77 and result/table shared replay differed");
                require(encode_task_spec(decode_task_spec(parts.prefix+*parts.computation+parts.suffix))==encode_task_spec(intent),"mapped intent replay rejected");
                if(table) {
                    const auto &schema=intent.table_output->schema;
                    const auto field=std::find_if(schema.begin(),schema.end(),[](const auto &column){
                        return column.type.kind==LogicalTypeId::BigInt;
                    });
                    if(field!=schema.end()) {
                        intent.table_output->identity_partition_source=field->id;
                        const auto text=encode_task_spec(intent);
                        const auto partitioned=task_text_parts(intent);
                        require(required_task_protocol(intent)==lemo::current_task_protocol && !task_protocol_compatible(intent, lemo::current_task_protocol + 1),
                                "partitioned table output admitted old Worker");
                        require(partitioned.prefix+*partitioned.computation+partitioned.suffix==text &&
                                encode_task_spec(decode_task_spec(text))==text &&
                                encode_task_spec(protobuf::from_wire(protobuf::to_wire(intent)))==text,
                                "partition source lost in Task codec");
                        ResultManifest files{intent.identity,{},true};
                        for(uint32_t index=0;index<2;++index)
                            files.outputs.push_back({index,output_file_name(intent.table_output->port,index),1,20,
                                intent.table_output->port,table_candidate_uri(*intent.table_output,intent.identity,index),
                                std::string(64,'a')});
                        validate_result_layout(intent,files);
                        files.outputs[1].partition=0;
                        rejects([&]{validate_result_layout(intent,files);});
                        intent.table_output->destination="hdfs://warehouse/tables/t/data/op";
                        intent.table_output->upload_registry="127.0.0.1:7001";
                        const auto registered=encode_task_spec(intent);
                        const auto registered_parts=task_text_parts(intent);
                        require(required_task_protocol(intent)==lemo::current_task_protocol && !task_protocol_compatible(intent, lemo::current_task_protocol + 1),
                                "upload intent admitted old Worker");
                        require(registered_parts.prefix+*registered_parts.computation+registered_parts.suffix==registered &&
                                encode_task_spec(decode_task_spec(registered))==registered &&
                                encode_task_spec(protobuf::from_wire(protobuf::to_wire(intent)))==registered,
                                "upload registry lost in Task codec");
                        auto fixed_spec = intent;
                        fixed_spec.table_output->identity_partition_source = 0;
                        fixed_spec.table_output->partition_spec = IcebergWritePartitionSpec{7, field->id, 1000,
                            field->name, "identity"};
                        const auto fixed_text = encode_task_spec(fixed_spec);
                        const auto fixed_parts = task_text_parts(fixed_spec);
                        require(required_task_protocol(fixed_spec) == lemo::current_task_protocol &&
                                !task_protocol_compatible(fixed_spec, lemo::current_task_protocol + 1),
                                "fixed partition specification admitted an older Worker");
                        require(fixed_parts.prefix + *fixed_parts.computation + fixed_parts.suffix == fixed_text &&
                                encode_task_spec(decode_task_spec(fixed_text)) == fixed_text &&
                                encode_task_spec(protobuf::from_wire(protobuf::to_wire(fixed_spec))) == fixed_text,
                                "fixed partition specification lost in Task codec");
                        const auto second = std::find_if(schema.begin(), schema.end(), [&](const auto &column) {
                            return column.id != field->id && column.type.kind == LogicalTypeId::BigInt;
                        });
                        if (second != schema.end()) {
                            auto multi = fixed_spec;
                            multi.table_output->partition_spec->additional_fields.push_back(
                                {second->id, 1001, second->name, "identity"});
                            const auto multi_text = encode_task_spec(multi);
                            require(required_task_protocol(multi) == lemo::current_task_protocol &&
                                    !task_protocol_compatible(multi, lemo::current_task_protocol + 1),
                                    "multi-field partition specification admitted an older Worker");
                            require(encode_task_spec(decode_task_spec(multi_text)) == multi_text &&
                                    encode_task_spec(protobuf::from_wire(protobuf::to_wire(multi))) == multi_text,
                                    "multi-field partition specification lost in Task codec");
                            multi.table_output->partition_spec->additional_fields.front().source_id = field->id;
                            rejects([&]{ (void)encode_task_spec(multi); });
                        }
                        auto mismatched_source = fixed_text;
                        const auto spec_prefix = "\npartition 7 " + std::to_string(field->id) + " ";
                        const auto spec_offset = mismatched_source.find(spec_prefix);
                        require(spec_offset != std::string::npos, "fixed partition specification prefix missing");
                        mismatched_source.replace(spec_offset, spec_prefix.size(),
                            "\npartition 7 " + std::to_string(0) + " ");
                        rejects([&]{ (void)decode_task_spec(mismatched_source); });
                        fixed_spec.table_output->partition_spec->transform = "day";
                        rejects([&]{ encode_task_spec(fixed_spec); });
                        auto single_upload = intent;
                        single_upload.table_output->identity_partition_source = 0;
                        const auto single_wire = encode_task_spec(single_upload);
                        const auto single_parts = task_text_parts(single_upload);
                        require(required_task_protocol(single_upload) == lemo::current_task_protocol &&
                                !task_protocol_compatible(single_upload, lemo::current_task_protocol + 1) &&
                                task_protocol_compatible(single_upload, lemo::current_task_protocol), "single-file upload Task capability differs");
                        require(single_parts.prefix + *single_parts.computation + single_parts.suffix == single_wire &&
                                encode_task_spec(decode_task_spec(single_wire)) == single_wire &&
                                encode_task_spec(protobuf::from_wire(protobuf::to_wire(single_upload))) == single_wire,
                                "single-file upload registry lost in Task codec");
                        auto old_wrapper = single_wire;
                        old_wrapper.replace(0, std::string("LEMO_TASK 3").size(), "LEMO_TASK 0");
                        rejects([&]{decode_task_spec(old_wrapper);});
                        rejects([&]{decode_task_spec(single_wire + "unexpected_field 1\n");});
                    }
                }
            }
        }

        require(encode_remote_task(owned)==expected,"admission base changed canonical replay bytes");
        require(required_task_protocol(owned.spec)==lemo::current_task_protocol,
            "admission base changed sparse wrapper or computation capability");
        auto bad_binding=owned;bad_binding.spec.output_ports.front().buckets=0;
        rejects([&]{validate_task_spec(bad_binding.spec);});
        rejects([&]{(void)encode_remote_task(bad_binding);});
        raw.spec.native_fragment->payload.front()^=1;
        require(encode_remote_task(owned)==expected,"admission base retained mutable payload alias");
    }
    auto retired=protobuf::to_wire(request);
    retired.GetReflection()->MutableUnknownFields(&retired)->AddLengthDelimited(3,"retired publication");
    rejects([&]{(void)protobuf::from_wire(retired);});
    auto classified=request;classified.registration="registered";
    auto publication_text=encode_remote_task(classified);
    const auto flag=publication_text.find("has_publication 0");
    require(flag!=std::string::npos,"missing reserved publication slot");
    publication_text.replace(flag,std::string("has_publication 0").size(),"has_publication 1");
    rejects([&]{(void)decode_remote_task(publication_text);});
    const auto canonical=encode_remote_task(request);
    request.log_context={"observed-request",9,"master-session","00-11111111111111111111111111111111-2222222222222222-01"};
    const auto diagnostic_snapshot=make_remote_task_snapshot(request);
    require(encode_remote_task(diagnostic_snapshot)==canonical,"diagnostic context changed canonical task replay");
    require(diagnostic_snapshot.log_context.trace_parent==request.log_context.trace_parent,"local snapshot lost RPC context");
    TaskStatusUpdate update{1,request.spec.identity,"succeeded",request.log_context.trace_parent};
    const auto received=protobuf::from_wire(protobuf::to_wire(update));
    require(received.trace_parent==update.trace_parent && received.identity==update.identity && received.state==update.state,
        "Task notification lost RPC submission link");
    update.trace_parent.clear();
    require(protobuf::from_wire(protobuf::to_wire(update)).trace_parent.empty(),"legacy notification invented a trace");
    const auto wire_context=protobuf::to_wire(diagnostic_snapshot);
    const auto decoded_context=protobuf::from_wire(wire_context);
    require(decoded_context.log_context.request_id=="observed-request" && decoded_context.log_context.stage_round==9 && decoded_context.log_context.master_session=="master-session",
        "typed task context lost at wire boundary");
    auto old_sender=wire_context;old_sender.clear_log_context();
    require(protobuf::from_wire(old_sender).log_context.request_id.empty() &&
        protobuf::from_wire(old_sender).log_context.stage_round==0,"absent context invented identity");
    auto malformed=wire_context;malformed.mutable_log_context()->set_request_id(std::string(241,'x'));
    require(protobuf::from_wire(malformed).log_context.request_id.empty() &&
        encode_remote_task(protobuf::from_wire(malformed))==canonical,"advisory text changed computation acceptance");
    request.log_context={};

    const TableDefinition source({root/"input.parquet"}, logical_scalar_schema(seed.native_fragment->output_schema));
    const auto query = test::scan_query_fixture("snapshot_input", source);
    request.spec.native_fragment = test::fixed_task_fragment(query, {{"snapshot_input", source}});
    request.spec.inputs = {{root/"input.parquet", 123}};
    request.spec.input_ports = {{request.spec.native_fragment->sources.front().port, {0}}};
    request.files = {{{"localhost", 1234}, "block-1", 123}};
    equivalent(request); // Remote1, no registration or classification.
    {
        auto cached = request;
        cached.files.front().key = "disk-cache-1-0-1-data";
        rejected(cached);
        cached.input_sha256 = {{0, std::string(64, 'a')}};
        const auto verified = equivalent(cached);
        require(verified.input_sha256 == cached.input_sha256 &&
            verified.files.front().origin == InputOrigin::Unknown, "cache digest or origin changed in Remote roundtrip");
        auto invalid = cached;
        invalid.files.front().key = "disk-cache-1-4096-1-data";
        rejected(invalid);
        invalid = cached;
        invalid.files.front().fallback = {"localhost", 1235};
        invalid.files.front().fallback_key = "fallback-1";
        rejected(invalid);
        invalid = request;
        invalid.files.front().fallback = {"localhost", 1235};
        invalid.files.front().fallback_key = cached.files.front().key;
        rejected(invalid);
        invalid = cached;
        invalid.broadcast_inputs = cached.input_sha256;
        rejected(invalid);
    }
    request.registration = "registration-1";
    request.files.front().origin = InputOrigin::ExchangeOutput;
    request.files.front().fallback = {"localhost", 1235};
    request.files.front().fallback_key = "fallback-1";
    equivalent(request);
    request.broadcast_inputs = {{0, std::string(64, 'a')}};
    const auto broadcast = equivalent(request); // Remote7 fills selected digests.
    require(broadcast.input_sha256 == request.broadcast_inputs, "snapshot lost legacy digest normalization");
    request.input_sha256 = request.broadcast_inputs;
    {
        auto qualified = request;
        qualified.input_checks.emplace(0,ShuffleOutputCheck{{"127.0.0.1",9000},
            {{request.spec.identity.query_id,4,5,6},"producer-instance",0,7,{}}});
        const auto checked = equivalent(qualified);
        const auto text = encode_remote_task(checked);
        require(text.find("LEMO_REMOTE 15\n")==0 &&
            encode_remote_task(protobuf::from_wire(protobuf::to_wire(checked)))==text,
            "qualified Shuffle identity lost in canonical or protobuf roundtrip");
        auto invalid = qualified; invalid.input_checks.begin()->second.block.producer.query_id="foreign";
        rejected(invalid);
        invalid=qualified; invalid.input_checks.begin()->second.block.incarnation.clear(); rejected(invalid);
        invalid=qualified; invalid.input_checks.emplace(99,invalid.input_checks.begin()->second); rejected(invalid);
        auto wire = protobuf::to_wire(qualified); *wire.add_input_checks()=wire.input_checks(0);
        rejects([&] { (void)protobuf::from_wire(wire); });
    }

    auto snapshot = equivalent(request); // Remote8.
    {
    BroadcastObject object;object.id=std::string(64,'b');object.port=request.spec.input_ports.front().port;
    object.schema=request.spec.native_fragment->sources.front().schema;
    object.blocks={{0,{request.spec.identity.query_id,7,3,2},"producer-incarnation",0,0}};
    object.version=broadcast_version(request,object);request.broadcasts={object};
    snapshot=equivalent(request);
    require(encode_remote_task(snapshot).find("LEMO_REMOTE 9\n")==0,"broadcast identity missing from Remote9");
    auto changed=request;changed.files[0].owner={"localhost",2345};changed.files[0].key="replica";
    require(broadcast_version(changed,object)==object.version,"broadcast identity depends on replica address");
    equivalent(changed);
    changed=request;changed.broadcasts.front().blocks.front().producer.attempt_id++;
    rejected(changed);
    changed=request;changed.broadcasts.front().blocks.clear();rejected(changed);
    changed=request;changed.broadcasts.front().schema.front().nullable=!object.schema.front().nullable;
    changed.broadcasts.front().version=broadcast_version(changed,changed.broadcasts.front());rejected(changed);
    changed=request;changed.broadcasts.front().version=std::string(64,'c');rejected(changed);
    changed=request;changed.spec.inputs.push_back(changed.spec.inputs.front());changed.files.push_back(changed.files.front());
    changed.spec.input_ports.front().inputs.push_back(1);changed.input_sha256[1]=changed.input_sha256[0];
    changed.broadcast_inputs[1]=changed.broadcast_inputs[0];
    auto occurrence=object.blocks.front();occurrence.input=1;changed.broadcasts.front().blocks.push_back(occurrence);
    changed.broadcasts.front().version=broadcast_version(changed,changed.broadcasts.front());equivalent(changed);
    changed.broadcasts.front().blocks.pop_back();rejected(changed);

    changed=request;changed.broadcasts.push_back(object);rejected(changed);
    changed=request;changed.broadcasts.front().blocks.front().producer.query_id="another-query";rejected(changed);
    changed=request;changed.spec.inputs[0]={};changed.spec.inputs[0].empty=true;changed.files[0]={};
    changed.input_sha256.clear();changed.broadcast_inputs.clear();changed.broadcasts.front().blocks.clear();
    changed.broadcasts.front().version=broadcast_version(changed,changed.broadcasts.front());equivalent(changed);
    }

    request.spec.native_fragment->payload.front() ^= 1;
    request.files.front().key = "changed";
    require(snapshot.files.front().key == "block-1" &&
        snapshot.spec.native_fragment->payload != request.spec.native_fragment->payload,
        "snapshot retained caller-mutable data");
    request = snapshot;
    auto invalid = request; invalid.files.front().owner.host = "bad host"; rejected(invalid);
    invalid = request; invalid.files.front().fallback.host = "bad host"; rejected(invalid);
    invalid = request; invalid.files.front().bytes++; rejected(invalid);
    invalid = request; invalid.input_sha256[0] = "invalid"; rejected(invalid);
    invalid = request; invalid.broadcast_inputs[0] = std::string(64, 'b'); rejected(invalid);
    invalid = request; invalid.registration = "bad registration"; rejected(invalid);
    invalid = request; invalid.spec.native_fragment.reset(); rejected(invalid);
    invalid = request; invalid.spec.native_fragment->payload.resize(1024*1024+1); rejected(invalid);
    // Tasks retain only a shared immutable computation plus their own bindings.
    auto based = request;
    based.spec.computation_base = make_task_computation_base(*request.spec.native_fragment);
    based.spec.native_fragment.reset();
    TaskSpecValidator base_validator;
    base_validator.validate(request.spec);
    base_validator.validate(based.spec);
    auto invalid_envelope=based.spec;invalid_envelope.identity.query_id.clear();
    rejects([&]{validate_task_spec(invalid_envelope);});
    invalid_envelope=based.spec;invalid_envelope.output_directory="relative-output";
    rejects([&]{validate_task_spec(invalid_envelope);});
    invalid_envelope=based.spec;invalid_envelope.inputs.front().uri.clear();
    invalid_envelope.inputs.front().empty=false;invalid_envelope.inputs.front().path="relative-input";
    rejects([&]{validate_task_spec(invalid_envelope);});
    invalid_envelope=based.spec;invalid_envelope.result_port=UINT32_MAX;
    rejects([&]{validate_task_spec(invalid_envelope);});
    auto invalid_binding = based.spec; invalid_binding.input_ports.front().inputs = {1};
    rejects([&] { base_validator.validate(invalid_binding); });
    base_validator.validate(request.spec);
    // The Task payload limit includes the immutable base and the decimal
    // Attempt identity. Growing 9 -> 10 must reject the same one-byte overflow.
    {
        auto near = based; near.spec.identity.attempt_id = 9; near.spec.output_directory = "/x";
        constexpr size_t limit = 16 * 1024 * 1024;
        const auto size = encode_task_spec(near.spec).size();
        require(size < limit, "payload boundary fixture has no remaining budget");
        near.spec.output_directory = "/" + std::string(limit - size + 1, 'x');
        require(encode_task_spec(near.spec).size() == limit, "payload boundary fixture did not reach exact limit");
        const auto checked = CheckedRemoteTaskSnapshot::prepare(near);
        require(std::move(checked.bind_attempt(8, near.registration, {})).finish()->spec.identity.attempt_id == 8,
            "same-width Attempt was rejected at the exact payload limit");
        auto overflow = near; overflow.spec.identity.attempt_id = 10;
        rejects([&] { (void)make_remote_task_snapshot(overflow); });
        rejects([&] { (void)std::move(checked.bind_attempt(10, near.registration, {})).finish(); });
    }
    auto first = equivalent(based), second = make_remote_task_snapshot(based);
    require(!first.spec.native_fragment && first.spec.computation_base == based.spec.computation_base &&
        second.spec.computation_base == first.spec.computation_base &&
        task_native_fragment(first.spec) == task_native_fragment(second.spec), "Task snapshots copied the base");
    second.spec.identity.task_id++;
    second.files.front().key = "second-task";
    require(first.spec.identity.task_id != second.spec.identity.task_id && first.files.front().key == "block-1",
        "Tasks share mutable bindings");
    auto changed = *request.spec.native_fragment; changed.payload.front() ^= 1;
    require(based.spec.computation_base->fragment().payload != changed.payload, "base matched a different computation version");
    auto replacement = make_task_computation_base(changed);
    require(replacement != first.spec.computation_base && first.spec.computation_base->fragment().payload == request.spec.native_fragment->payload,
        "new computation changed an in-flight base");
    require(required_task_protocol(based.spec)==lemo::current_task_protocol,
        "shared computation changed admission capability requirements");
    auto ranged=based.spec;ranged.inputs.front().range=ParquetReadRange{0,1};
    auto ranged_value=request.spec;ranged_value.inputs.front().range=ranged.inputs.front().range;
    require(required_task_protocol(ranged)==lemo::current_task_protocol,
        "shared computation lost Task-local range capability");
    invalid = based; invalid.spec.native_fragment = *request.spec.native_fragment; rejected(invalid);
    invalid = based; invalid.spec.inputs.front().bytes++; rejected(invalid);
    invalid = based; invalid.spec.input_ports.front().inputs = {1}; rejected(invalid);
    invalid = based; invalid.spec.inputs.front().range = ParquetReadRange{5,4}; rejected(invalid);
    invalid = based; invalid.spec.output_ports.front().buckets = 0; rejected(invalid);
    // The omitted base still counts against the public TaskSpec byte budget.
    invalid = based; invalid.spec.output_directory = "/" + std::string(16*1024*1024,'x'); rejected(invalid);
    {
        PlanStage stage; stage.id = 1; stage.native_fragment = *seed.native_fragment;
        PlanTask task; task.id = 0; task.output_ports = seed.output_ports;
        StageTaskBase base(stage, 0);
        const auto original = base.bind(task,{"base",1,0,0},root/"output");
        const auto sibling = base.bind(task,{"base",1,1,0},root/"output");
        require(original.computation_base == sibling.computation_base && !original.native_fragment, "planner expanded the base");
        stage.native_variants.push_back(changed); task.native_variant = 1;
        rejects([&] { (void)base.bind(task,{"base",1,0,0},root/"output"); });
        StageTaskBase variant_base(stage, 1);
        const auto variant = variant_base.bind(task,{"base",1,0,0},root/"output");
        require(encode_native_task_fragment(variant.computation_base->fragment()) == encode_native_task_fragment(changed), "planner lost the task variant base");
        rejects([&] { (void)variant_base.bind(task,{"base",2,0,0},root/"output"); });
    }
    // Remote8 requires every selected Exchange block to have its digest.
    invalid = request; invalid.spec.inputs.push_back(invalid.spec.inputs.front());
    invalid.spec.input_ports.front().inputs.push_back(1); invalid.files.push_back(invalid.files.front());
    rejected(invalid);
    request.input_sha256.clear(); request.broadcast_inputs.clear(); request.broadcasts.clear(); request.files = {{}};
    request.files.front().owner.host = "ignored-source-placeholder";
    request.spec.inputs = {{{}, 0, "file:///snapshot/input.parquet"}};
    snapshot = equivalent(request);
    require(snapshot.files.front().owner.host == Endpoint{}.host, "source placeholder was not cleared");
    request.spec.inputs = {{{}, 0, {}, true}}; equivalent(request);
    request = broadcast; request.files.front().fallback_key.clear();
    snapshot = equivalent(request);
    require(snapshot.files.front().fallback.host == Endpoint{}.host && !snapshot.files.front().fallback.port,
        "absent fallback was not cleared");
    // Report local codec cost without a timing assertion or a SQL speed claim.
    {
        request.spec.native_fragment->payload.assign(128*1024, 'x');
        const auto base_begin = std::chrono::steady_clock::now();
        auto shared = request;
        shared.spec.computation_base = make_task_computation_base(*request.spec.native_fragment);
        shared.spec.native_fragment.reset();
        const auto base_ms = std::chrono::duration<double,std::milli>(std::chrono::steady_clock::now()-base_begin).count();
        const auto measure = [&](bool legacy) {
            const auto begin = std::chrono::steady_clock::now();
            for (unsigned i = 0; i < 8; ++i) {
                const auto value = legacy ? decode_remote_task(encode_remote_task(request)) : make_remote_task_snapshot(shared);
                require(task_native_fragment(value.spec)->payload == request.spec.native_fragment->payload, "benchmark payload changed");
            }
            return std::chrono::duration<double,std::milli>(std::chrono::steady_clock::now()-begin).count()/8;
        };
        const auto legacy_ms = measure(true), snapshot_ms = measure(false);
        std::cout << "SNAPSHOT 128KiB payload, 8 iterations: legacy_ms=" << legacy_ms
            << " base_once_ms=" << base_ms << " task_binding_ms=" << snapshot_ms << '\n';
    }
}
}
void scan_key_capability_fallback(const RemoteTask &request) {
    for(uint32_t capability:{0U,1U,2U}) {
        NetworkServer server({"127.0.0.1",0},"127.0.0.1",request.spec.output_directory.parent_path()/("scan-peer-"+std::to_string(capability)));
        class Peer final : public wire::Worker::CallbackService {
        public:
            Peer(NetworkServer &server,uint32_t capability):server_(server),capability_(capability){server_.add_service(this);}
            ~Peer(){server_.stop();server_.join();}
            std::atomic<size_t> received{0};
            grpc::ServerUnaryReactor *Inventory(grpc::CallbackServerContext *context,const wire::WorkerSession *,wire::WorkerInventory *reply) override {
                return server_.dispatch(context,[=] {
                    WorkerInventory value;value.worker_id="scan-peer";value.duckdb_version="v2.0.0";
                    value.slots=2;value.threads=4;value.memory_bytes=512000000;value.scan_preparation_protocol=capability_;
                    *reply=protobuf::to_wire(value);
                });
            }
            grpc::ServerUnaryReactor *SubmitTask(grpc::CallbackServerContext *context,const wire::SubmitTaskRequest *request,wire::Ack *reply) override {
                return server_.dispatch(context,[=] {
                    const auto value=protobuf::from_wire(request->task());
                    require(value.scan_keys.size()==(capability_==1?1U:0U),"optional scan input was not negotiated");
                    ++received;reply->set_state("accepted");
                });
            }
        private:
            NetworkServer &server_;
            uint32_t capability_;
        } peer(server,capability);
        server.start();
        NetworkClient client(server.endpoint(),1000);
        client.submit(server.incarnation(),request);
        require(client.submit_async(server.incarnation(),request,[]{return std::make_shared<char>();},[]{}).get()==0,
            "optional scan fallback changed submission admission");
        SchedulingHooks hooks;
        hooks.discover=[&] {SchedulingWorker worker{server.endpoint(),server.incarnation(),"registered-peer",2};
            worker.task_protocol=lemo::current_task_protocol;worker.scan_preparation_protocol=capability;return std::vector<SchedulingWorker>{worker};};
        hooks.valid=[](const auto &){return true;};
        NetworkSchedulerBackend backend(1000,hooks);backend.initialize();
        auto registered=request;registered.registration="registered-peer";
        require(backend.submit_async(0,registered,[]{return std::make_shared<char>();},[]{}).get()==0,
            "registered optional scan fallback changed submission admission");
        require(peer.received==3,"scan capability fixture lost a submission");
    }
}
RemoteTask scan_key_request(TaskSpec task) {
    const auto &source=task_native_fragment(task)->sources.front();
    RemoteTask request;request.spec=std::move(task);request.files.resize(request.spec.inputs.size());
    ScanKeyDomain domain;domain.target_port=source.port;domain.schema=source.schema;
    ScanKeyBlock block;block.producer={request.spec.identity.query_id,99,0,2};block.incarnation="producer-incarnation";
    block.file={{"127.0.0.1",9},"selected-key-domain",32,{}, {},InputOrigin::ExchangeOutput};block.sha256=std::string(64,'a');
    domain.blocks.push_back(block);request.scan_keys.push_back(domain);
    return request;
}
void scan_key_roundtrip(TaskSpec task) {
    auto request=scan_key_request(std::move(task));
    const auto canonical=encode_remote_task(request);
    require(canonical.rfind("LEMO_REMOTE 11\n",0)==0,"scan preparation lost protocol gate");
    require(encode_remote_task(decode_remote_task(canonical))==canonical &&
        encode_remote_task(protobuf::from_wire(protobuf::to_wire(request)))==canonical &&
        encode_remote_task(make_remote_task_snapshot(request))==canonical,"scan preparation changed on replay/wire");
    for(unsigned fault=0;fault<6;++fault) {
        auto invalid=request;
        auto &value=invalid.scan_keys.front();
        if(fault==0)value.target_port=99999;
        if(fault==1)value.target_column=UINT32_MAX;
        if(fault==2)value.blocks.front().producer.query_id="other-query";
        if(fault==3)value.blocks.front().sha256="bad";
        if(fault==4)value.blocks.push_back(value.blocks.front());
        if(fault==5)value.blocks.front().file.bytes=1024*1024+1;
        rejects([&]{encode_remote_task(invalid);});
        rejects([&]{make_remote_task_snapshot(invalid);});
    }
    request.scan_keys.front().blocks.front().empty=true;
    request.scan_keys.front().blocks.front().file={};
    const auto empty=encode_remote_task(request);
    require(encode_remote_task(decode_remote_task(empty))==empty,"empty key domain became unavailable");
    rejects([]{decode_scan_key_domains("SCAN_KEYS 1 99999");});
    rejects([&]{decode_scan_key_domains(encode_scan_key_domains(request.scan_keys)+"junk");});
}
namespace {
struct TaskProtocolFixture {
    const fs::path root;
    TaskSpec task;

    explicit TaskProtocolFixture(const char *name)
        : root(fs::temp_directory_path() /
               ("lemo-native-task-" + std::to_string(getpid()) + "-" + name)) {
        fs::create_directories(root);
        task.identity = {"native \"task\"", 3, 8, 2};
        task.output_directory = root / "output";
        task.native_fragment = test::resource_fragment_fixture();
        task.output_ports = {{0, OutputLayout::Single, 1, 0, 0}};
    }

    ~TaskProtocolFixture() {
        std::error_code error;
        fs::remove_all(root, error);
    }
};
} // namespace


TEST(TaskProtocol, StructuredEnvelopeAndExactGeneration) {
    TaskProtocolFixture fixture("structured-envelope");
    auto task = fixture.task;
    const auto ordinary = encode_task_spec(task);
    require(ordinary.rfind("LEMO_TASK 3\n", 0) == 0, "Task schema must have one current envelope");
    require(ordinary.find("ordinary_task") == std::string::npos &&
            ordinary.find("computation_task_protocol") == std::string::npos,
            "Task options must not create nested protocol wrappers");
    require(ordinary.find("result_port 0\n") != std::string::npos, "absent optional field must be explicit");
    task.result_port = 0;
    const auto result = encode_task_spec(task);
    require(result.find("result_port 1 0\n") != std::string::npos &&
            decode_task_spec(result).result_port == std::optional<uint32_t>(0),
            "present zero-valued optional field lost");
    require(task_protocol_compatible(task, lemo::current_task_protocol) &&
            !task_protocol_compatible(task, 0) &&
            !task_protocol_compatible(task, lemo::current_task_protocol + 1),
            "Worker must match the exact Task schema generation");
    auto base = task;
    base.computation_base = make_task_computation_base(*base.native_fragment);
    base.native_fragment.reset();
    require(encode_task_spec(make_task_spec_snapshot(base)) == result,
            "checked computation snapshot changed structured fields");
    const auto parts = task_text_parts(base);
    require(parts.prefix + *parts.computation + parts.suffix == result,
            "replay parts must reconstruct the same Task");
    const auto schema = task.native_fragment->output_schema;
    const TableDefinition definition({fixture.root / "read.parquet"}, logical_scalar_schema(schema));
    const auto query = test::scan_query_fixture("structured_read", definition);
    auto reading = fixture.task;
    reading.native_fragment = test::fixed_task_fragment(query, {{"structured_read", definition}});
    reading.inputs = {{fixture.root / "read.parquet", 12}};
    reading.input_ports = {{reading.native_fragment->sources.front().port, {0}}};
    const auto read_wire = encode_task_spec(reading);
    require(read_wire.find("read_schema 0\n") != std::string::npos &&
            decode_task_spec(read_wire).inputs.front().parquet_read_schema.empty(),
            "ordinary input must round-trip an empty read mapping");
    reading.inputs.front().parquet_read_schema = reading.native_fragment->sources.front().schema;
    const auto mapped = decode_task_spec(encode_task_spec(reading));
    require(mapped.inputs.front().parquet_read_schema == reading.inputs.front().parquet_read_schema,
            "mapped input must retain its explicit read Schema");
    // Table partition sources refer to target fields in the signed format domain.
    auto boundary = reading;
    auto boundary_fragment = *boundary.native_fragment;
    boundary_fragment.format_version = 2;
    boundary_fragment.output_lineage.clear();
    boundary_fragment.output_schema.front().id = INT32_MAX;
    boundary.native_fragment = std::move(boundary_fragment);
    boundary.inputs.front().parquet_read_schema.clear();
    boundary.table_output = TableOutput{0, logical_scalar_schema(boundary.native_fragment->output_schema), "/iceberg/data/operation"};
    boundary.table_output->identity_partition_source = INT32_MAX;
    validate_task_spec(boundary);
    require(decode_task_spec(encode_task_spec(boundary)).table_output->identity_partition_source == INT32_MAX,
            "identity partition source lost the maximum signed field ID");
    for (const auto source : {uint32_t{0}, uint32_t{INT32_MAX}}) {
        auto s3 = boundary;
        s3.table_output->identity_partition_source = source;
        s3.table_output->destination = "s3://warehouse/tables/t/data/op";
        s3.table_output->upload_registry = "127.0.0.1:7001";
        validate_task_spec(s3);
        const auto text = encode_task_spec(s3);
        require(!task_protocol_compatible(s3, 2), "pre-S3 Worker admitted S3 table output");
        auto old = text;
        old.replace(0, std::string("LEMO_TASK 3").size(), "LEMO_TASK 2");
        rejects([&] { decode_task_spec(old); });
        require(encode_task_spec(decode_task_spec(text)) == text &&
                encode_task_spec(protobuf::from_wire(protobuf::to_wire(s3))) == text,
                "S3 upload registry lost in Task codec");
        s3.table_output->upload_registry.clear();
        rejects([&] { validate_task_spec(s3); });
    }
    auto stored = boundary;
    stored.table_output->storage_schema = scalar_storage_schema(stored.table_output->schema);
    require(decode_task_spec(encode_task_spec(stored)).table_output->storage_schema == scalar_storage_schema(stored.table_output->schema),
            "table storage Schema did not survive Task transport");
    require(protobuf::from_wire(protobuf::to_wire(stored)).table_output->storage_schema==stored.table_output->storage_schema,
            "table storage Schema did not survive typed Worker transport");
    auto preserved = stored;
    preserved.table_output->preserve_input_file=true;
    rejects([&] {validate_task_spec(preserved);}); // Partitioning changes the file contract.
    preserved.table_output->identity_partition_source=0;
    require(protobuf::from_wire(protobuf::to_wire(preserved)).table_output->preserve_input_file &&
        decode_task_spec(encode_task_spec(preserved)).table_output->preserve_input_file,
        "preserved table output lost its typed/text contract");
    auto sliced_preserved=preserved;sliced_preserved.inputs.front().range=ParquetReadRange{0,1};
    rejects([&] {validate_task_spec(sliced_preserved);});
    auto wrong_storage = stored;
    wrong_storage.table_output->storage_schema.front().id = 1;
    rejects([&] { validate_task_spec(wrong_storage); });
    wrong_storage = stored;
    wrong_storage.table_output->storage_schema.front().type = {StorageTypeId::Boolean};
    rejects([&] { validate_task_spec(wrong_storage); });
    auto high = boundary;
    high.table_output->schema.front().id = 0x80000000u;
    high.table_output->identity_partition_source = 0x80000000u;
    rejects([&] { validate_task_spec(high); });
    auto missing = result;
    const auto at = missing.find("result_port 1 0\n");
    missing.erase(at, std::string("result_port 1 0\n").size());
    rejects([&] { decode_task_spec(missing); });
    auto malformed = result;
    malformed.replace(at, std::string("result_port 1 0").size(), "result_port 2 0");
    rejects([&] { decode_task_spec(malformed); });
    rejects([&] { decode_task_spec(result + "extra 1\n"); });
    for (const auto version : {0u, 1u, 2u, lemo::current_task_protocol + 1}) {
        auto mismatch = result;
        mismatch.replace(0, std::string("LEMO_TASK 3").size(), "LEMO_TASK " + std::to_string(version));
        rejects([&] { decode_task_spec(mismatch); });
    }
}

TEST(TaskProtocol, FailureRoundTrip) {
    failure_roundtrip();
}


TEST(TaskProtocol, RangeTransformRoundTrip) {
    TaskProtocolFixture fixture("range-transform");
    range_transform_roundtrip(fixture.task);
}


TEST(TaskProtocol, SampleReusesCheckedInputAndRejectsForeignControls) {
    TaskProtocolFixture fixture("sample-checked");
    const auto definition = TableDefinition({fixture.root / "sample.parquet"},
        logical_scalar_schema(fixture.task.native_fragment->output_schema));
    const auto query = test::scan_query_fixture("sample_input", definition);
    const auto input = test::fixed_task_fragment(query, {{"sample_input", definition}});
    const auto child = make_task_computation_base(input);
    const NativeSampleSpec spec{0.12345678901234567, INT64_MAX - 2, 3};
    const auto sample = make_native_sample(input, spec);
    const auto direct = make_native_sample_base(child, spec);
    ASSERT_EQ(direct->children().size(), 1u);
    EXPECT_EQ(direct->children().front(), child);
    EXPECT_FALSE(child->sample());
    EXPECT_EQ(direct->encoded_fragment(), encode_native_task_fragment(sample));
    const auto parsed = make_task_computation_base(decode_native_task_fragment(direct->encoded_fragment()));
    for (const auto &base : {direct, parsed}) {
        ASSERT_TRUE(base->sample());
        EXPECT_EQ(base->sample()->fraction, spec.fraction);
        EXPECT_EQ(base->sample()->seed, spec.seed);
        EXPECT_EQ(base->sample()->partitions, spec.partitions);
        EXPECT_EQ(base->validation_class(), 109u);
        ASSERT_EQ(base->children().size(), 1u);
        EXPECT_EQ(base->children().front()->encoded_fragment(), child->encoded_fragment());
        EXPECT_TRUE(same_native_task_fragment(base->fragment(), sample));
    }
    const auto reject_envelope = [](const NativeTaskFragment &fragment) {
        rejects([&] { validate_native_task_fragment(fragment); });
        rejects([&] { make_task_computation_base(fragment); });
    };
    auto wrong = sample;
    wrong.sources.front().identity += "_foreign";
    reject_envelope(wrong);
    wrong = sample;
    wrong.payload.insert(wrong.payload.find("native_fragment"), " ");
    EXPECT_TRUE(same_native_task_fragment(decode_native_sample(wrong).input, input));
    reject_envelope(wrong);
    wrong = sample;
    wrong.payload += " extra";
    reject_envelope(wrong);
    rejects([&] { make_native_sample_base(nullptr, spec); });
    rejects([&] { make_native_sample_base(direct, spec); });
    for (const auto &bad : {NativeSampleSpec{1.1, 1, 1}, NativeSampleSpec{-0.1, 1, 1},
            NativeSampleSpec{std::numeric_limits<double>::quiet_NaN(), 1, 1},
            NativeSampleSpec{0.5, -1, 1}, NativeSampleSpec{0.5, INT64_MAX, 2}, NativeSampleSpec{0.5, 1, 10001}}) {
        rejects([&] { make_native_sample(input, bad); });
        rejects([&] { make_native_sample_base(child, bad); });
    }

    const auto port = input.sources.front().port;
    NativeTaskRegion region;
    region.nodes.push_back({1, sample, {{port, 0, port, {}}}, false, 2, 7});
    region.outputs = {{0, 1}};
    const auto checked = make_native_region_base(region, input.sources, {direct});
    const auto restored = make_task_computation_base(checked->fragment());
    EXPECT_EQ(checked->children().at(0), direct);
    EXPECT_EQ(restored->children().at(0)->sample().value().partitions, 3u);
    EXPECT_EQ(decode_native_region(checked->fragment()).nodes.at(0).partition_id, 2u);
    const auto foreign = make_native_sample_base(child, {spec.fraction, 42, 3});
    rejects([&] { make_native_region_base(region, input.sources, {foreign}); });
    region.nodes.front().partition_id = 3;
    rejects([&] { make_native_region_base(region, input.sources, {direct}); });
}

TEST(TaskProtocol, RegionGraphCapabilitiesAndReceipts) {
    TaskProtocolFixture fixture("region-graph");
    const auto &root = fixture.root;
    const auto &task = fixture.task;
    const auto seed = *task.native_fragment;
    auto definition = TableDefinition({root/"region-input.parquet"},logical_scalar_schema(seed.output_schema));
    const auto query = test::scan_query_fixture("region_input",definition);
    const auto identity = test::fixed_task_fragment(query,{{"region_input",definition}});
    require(identity.sources.size() == 1, "region protocol fixture lost identity source");
    range_external_roundtrip(task,identity);
    const auto add_transport_metrics = [&](NativeTaskFragment fragment) {
        auto merge = identity; merge.sources[0].schema = identity.output_schema;
        MetricsAggregationDefinition definition;
        definition.input_columns = uint32_t(identity.sources[0].schema.size());
        definition.update = encode_native_task_fragment(identity);
        definition.merge = definition.result = encode_native_task_fragment(merge);
        definition.identity = metrics_aggregation_identity(definition);
        fragment.metrics.push_back({{1,std::move(definition)}, {}});
        return fragment;
    };
    const auto metric_roundtrip = [&](TaskSpec spec) {
        // Metadata transport only: do not execute this synthetic tap.
        spec.native_fragment = add_transport_metrics(*spec.native_fragment);
        require(required_task_protocol(spec) == lemo::current_task_protocol && !task_protocol_compatible(spec, lemo::current_task_protocol + 1),
            "Task metadata wrapper hid the computation's newer capability");
        const auto wire = encode_task_spec(spec);
        require(encode_task_spec(decode_task_spec(wire)) == wire &&
            encode_task_spec(make_task_spec_snapshot(spec)) == wire &&
            encode_task_spec(protobuf::from_wire(protobuf::to_wire(spec))) == wire,
            "new computation capability lost metric metadata in Task codecs");
        RemoteTask metric_task; metric_task.spec = spec; metric_task.files.resize(spec.inputs.size());
        for (size_t i = 0; i < spec.inputs.size(); ++i)
            if (!spec.inputs[i].empty && spec.inputs[i].uri.empty())
                metric_task.files[i] = {{"localhost", 1234}, "metric-input-" + std::to_string(i), spec.inputs[i].bytes};
        for (bool base : {false, true}) {
            if (base) {
                metric_task.spec.computation_base = make_task_computation_base(*metric_task.spec.native_fragment);
                metric_task.spec.native_fragment.reset();
            }
            const auto checked = CheckedRemoteTaskSnapshot::prepare(metric_task);
            auto expected = *checked.task(); expected.spec.identity.attempt_id = 10;
            const auto actual = std::move(checked.bind_attempt(10, expected.registration, {})).finish();
            require(encode_remote_task(*actual) == encode_remote_task(make_remote_task_snapshot(expected)),
                "metrics fallback changed canonical Attempt binding");
        }
        const auto raw_metrics = task_metrics_bindings(*spec.native_fragment);
        spec.computation_base = make_task_computation_base(*spec.native_fragment);spec.native_fragment.reset();
        require(required_task_protocol(spec) == lemo::current_task_protocol && encode_task_spec(spec) == wire,
            "cached metric computation lowered the Worker qualification");
        require(spec.computation_base->metrics()==raw_metrics && task_has_metrics(spec) &&
            spec.computation_base->metric_expectations().size()==raw_metrics.size(),
            "immutable base lost metric receipt expectations");
        ResultManifest receipt{spec.identity,{}};
        for (const auto &port : spec.output_ports)
            for (uint32_t bucket=0; bucket<(partitioned_output(port.layout)?port.buckets:1); ++bucket)
                receipt.outputs.push_back({partitioned_output(port.layout)?bucket:port.partition,
                    fs::path("/objects")/output_file_name(port.port,bucket),1,12,port.port});
        for (const auto &metric : raw_metrics)
            receipt.metrics.push_back({metric.accumulator,metric.definition.identity,true,{}});
        auto raw=spec;raw.native_fragment=spec.computation_base->fragment();raw.computation_base.reset();
        auto malformed = raw;
        malformed.native_fragment->metrics.front().binding.definition.update = "not a native fragment";
        rejects([&] { validate_result_receipt(malformed, receipt); });
        for (const auto &binding : {raw,spec}) {
            validate_result_layout(binding,receipt);
            validate_result_receipt(binding,receipt);
            auto bad=receipt;bad.metrics.clear();
            rejects([&]{validate_result_receipt(binding,bad);});
            bad=receipt;bad.metrics.push_back(bad.metrics.front());
            rejects([&]{validate_result_receipt(binding,bad);});
            bad=receipt;bad.metrics.front().definition=std::string(64,'f');
            rejects([&]{validate_result_receipt(binding,bad);});
            bad = receipt;
            bad.metrics.front().zero = false;
            rejects([&] { validate_result_receipt(binding, bad); });
            auto with_file = receipt;
            auto &state = with_file.metrics.front();
            state.zero = false;
            state.path = "/objects/metric-state";
            state.bytes = 12;
            state.sha256 = std::string(64, 'a');
            validate_result_receipt(binding, with_file);
            bad = with_file;
            bad.metrics.front().zero = true;
            rejects([&] { validate_result_receipt(binding, bad); });
            bad = with_file;
            bad.metrics.front().sha256.back() = 'g';
            rejects([&] { validate_result_receipt(binding, bad); });
        }
        RemoteTask remote; remote.spec = spec; remote.files.resize(spec.inputs.size());
        bool shared = false;
        const auto replay = make_task_replay(remote, [&](const std::string &text,bool quoted) {
            shared = true; return std::make_shared<const std::string>(replay_bytes(text,quoted));
        });
        require(!shared && replay.flatten() == encode_remote_task(remote),
            "metric Task replay must retain the full canonical envelope for new capabilities");

    };

    {
        // Transport-only capability fixture. Native ordered-candidate
        // graph proof is independently checked by the native codec.
        auto ordered=identity;ordered.format_version=89;ordered.window=true;
        const auto port=ordered.sources.front().port;
        ordered.partitioning={NativePartitionScope::PartialWindow,{{port,ordered.sources.front().schema.front().id}}};
        check_fragment_size(ordered);
        require(native_task_validation_class(ordered)==100,"ordered Window candidate lost Task");
        for (const bool regional : {false,true}) for (const bool cached : {false,true}) {
            auto selected=task;
            if(regional) {
                NativeTaskRegion program{{{1,ordered,{{port,0,port,{}}}}},{{0,1}}};
                program.version=4;
                selected.native_fragment=make_native_region_base(std::move(program),ordered.sources)->fragment();
            } else selected.native_fragment=ordered;
            TaskInput empty;empty.empty=true;selected.inputs={empty};selected.input_ports={{port,{0}}};
            if(cached) {
                selected.computation_base=make_task_computation_base(*selected.native_fragment);
                selected.native_fragment.reset();
            }
            require(required_task_protocol(selected)==lemo::current_task_protocol && !task_protocol_compatible(selected, lemo::current_task_protocol + 1) &&
                task_protocol_compatible(selected, lemo::current_task_protocol),"ordered candidate or Region admitted old Worker");
            sparse_roundtrip(selected);result_port_roundtrip(selected);
            const auto wire=encode_task_spec(selected);
            require(encode_task_spec(decode_task_spec(wire))==wire &&
                encode_task_spec(protobuf::from_wire(protobuf::to_wire(selected)))==wire &&
                encode_task_spec(make_task_spec_snapshot(selected))==wire,"ordered candidate Task roundtrip changed capability");
            auto old=wire;const auto at=old.find("LEMO_TASK 3");
            require(at!=std::string::npos,"ordered candidate lacks Task header");
            old.replace(at,std::string("LEMO_TASK 3").size(),"LEMO_TASK 0");
            rejects([&] { decode_task_spec(old); });
            auto forged=wire;const auto marker=forged.find("sparse_shuffle ");
            require(marker!=std::string::npos,"ordered candidate lacks exact capability marker");
            forged.replace(marker,forged.find('\n',marker)-marker,"sparse_shuffle 2");
            rejects([&] { decode_task_spec(forged); });
        }
        auto wrong=ordered;wrong.composition=true;
        rejects([&] { validate_native_task_fragment(wrong); });
        wrong=ordered;wrong.window=false;rejects([&] { validate_native_task_fragment(wrong); });
        wrong=ordered;wrong.partitioning.scope=NativePartitionScope::Single;
        rejects([&] { validate_native_task_fragment(wrong); });
        wrong=ordered;wrong.partitioning.broadcast=NativeBroadcastJoin{port,port};
        rejects([&] { validate_native_task_fragment(wrong); });
        wrong=ordered;wrong.collection_partitions=1;rejects([&] { validate_native_task_fragment(wrong); });
        wrong=ordered;wrong.partitioning.keys.clear();rejects([&] { validate_native_task_fragment(wrong); });
        wrong=ordered;wrong.partitioning.keys.push_back(wrong.partitioning.keys.front());
        rejects([&] { validate_native_task_fragment(wrong); });
        auto legacy=ordered;legacy.format_version=25;legacy.partitioning.keys.clear();
        validate_native_task_fragment(legacy);
        require(native_task_validation_class(legacy)==35,"ordered qualification changed legacy format25 capability");
    }

    {
        auto input = identity;
        input.output_schema = input.sources.front().schema;
        auto tail = make_native_tail(input, 3, false);
        const auto marked_input = add_transport_metrics(input);
        const auto marked_tail = make_native_tail(marked_input, 3, false);
        const auto checked_tail = make_task_computation_base(marked_tail);
        const auto &expected = checked_tail->metric_expectations();
        require(checked_tail->encoded_fragment() == encode_native_task_fragment(marked_tail) &&
            checked_tail->children().empty() && native_fragment_requires_input_order(*checked_tail) &&
            checked_tail->metrics() == task_metrics_bindings(marked_input) &&
            expected.size() == 1 && expected[0].accumulator == 1 && !expected[0].empty_state &&
            expected[0].definition == marked_input.metrics.front().binding.definition.identity,
            "Tail lost the checked child metric or changed its canonical envelope");
        const auto marked = make_task_computation_base(marked_input);
        // An input accepted for direct embedding must also survive the
        // bounded native_fragment reader inside the received envelope.
        auto boundary = marked_input;
        boundary.metrics.front().path = {128};
        const auto edge = make_task_computation_base(boundary);
        const auto edge_tail = make_native_tail_base(edge, 3, false);
        EXPECT_EQ(protobuf::definition_from_wire(protobuf::definition_to_wire(*edge_tail))->metrics(),
            edge->metrics());
        NativeRangeSampleSpec sketch;
        sketch.sample_size = 3;
        sketch.keys = {{0, false, true}};
        check_range_sample_base(boundary, sketch, true);
        boundary.metrics.front().path = {129};
        EXPECT_ANY_THROW(validate_native_task_fragment(boundary));
        EXPECT_ANY_THROW(make_native_tail_base(make_task_computation_base(boundary), 3, false));
        EXPECT_ANY_THROW(make_native_range_sample_base(make_task_computation_base(boundary), sketch, true));
        auto legacy = input;
        legacy.format_version = 2;
        check_range_sample_base(legacy, sketch, true);
        legacy.partitioning.scope = NativePartitionScope::RangeRoute;
        EXPECT_ANY_THROW(validate_native_task_fragment(legacy));
        EXPECT_ANY_THROW(make_native_range_sample_base(make_task_computation_base(legacy), sketch, true));
        for (bool final : {false, true}) {
            const auto direct = make_native_tail_base(marked, 3, final);
            const auto raw = make_native_tail(marked_input, 3, final);
            const auto received = protobuf::definition_from_wire(protobuf::definition_to_wire(*direct));
            for (const auto &base : {direct, received}) {
                require(base->children().empty() && base->encoded_fragment() == encode_native_task_fragment(raw) &&
                    base->validation_class() == native_task_validation_class(raw) && native_fragment_requires_input_order(*base) &&
                    base->metrics() == marked->metrics() && base->metric_expectations().size() == 1 &&
                    base->metric_expectations().front().definition == expected.front().definition,
                    "Tail changed phase, input ownership or metric expectations");
            }
        }
        rejects([&] { make_native_tail_base({}, 3, false); });
        rejects([&] { make_native_tail_base(checked_tail, 3, true); });
        rejects([&] { make_native_tail_base(marked, uint64_t(INT32_MAX) + 1, true); });
        auto damaged = marked_tail;
        const auto digest_at = damaged.payload.find(expected.front().definition);
        require(digest_at != std::string::npos, "missing embedded Tail metric identity");
        damaged.payload[digest_at] = 'g';
        rejects([&] { (void)make_task_computation_base(damaged); });
        rejects([&] { validate_native_task_fragment(damaged); });
        check_fragment_size(tail);
        require(native_fragment_requires_input_order(*make_task_computation_base(tail)),
            "checked Tail lost its input ordering requirement");
        require(tail.format_version==88 && native_task_validation_class(tail) == 98 && native_fragment_requires_input_order(tail) &&
            !is_native_range_external(tail) && !is_native_range_sample(tail) && !is_native_range_map(tail),
            "Tail protocol/order capability overlaps a Range transformation");
        require(native_fragment_payload_limit(88)==3u*1024u*1024u &&
            native_fragment_payload_limit(86)==3u*1024u*1024u && native_fragment_payload_limit(87)==5u*1024u*1024u,
            "Tail renumbering changed a fixed-source Range payload bound");
        for (const bool cached : {false, true}) {
            auto selected = task; selected.native_fragment = tail;
            TaskInput empty; empty.empty = true; selected.inputs = {empty};
            selected.input_ports = {{tail.sources.front().port, {0}}};
            if (cached) { selected.computation_base = make_task_computation_base(tail); selected.native_fragment.reset(); }
            require(required_task_protocol(selected) == lemo::current_task_protocol && !task_protocol_compatible(selected, lemo::current_task_protocol + 1), "Tail admitted old Worker");
            result_port_roundtrip(selected);
            auto mapped=selected;
            mapped.inputs.front().parquet_read_schema=tail.sources.front().schema;
            require(decode_task_spec(encode_task_spec(mapped)).inputs.front().parquet_read_schema ==
                mapped.inputs.front().parquet_read_schema, "Tail lost its ordinary input read mapping");
            auto invalid_mapping=mapped;
            invalid_mapping.inputs.front().parquet_read_schema.push_back(
                invalid_mapping.inputs.front().parquet_read_schema.front());
            rejects([&] { (void)decode_task_spec(encode_task_spec(invalid_mapping)); });
            const auto wire = encode_task_spec(selected);
            require(encode_task_spec(decode_task_spec(wire)) == wire &&
                encode_task_spec(protobuf::from_wire(protobuf::to_wire(selected))) == wire &&
                encode_task_spec(make_task_spec_snapshot(selected)) == wire, "Tail lost a canonical recipe in Task codec");
            auto old = wire;
            const auto header = old.find("LEMO_TASK 3");
            require(header != std::string::npos, "Tail Task wire has no version gate");
            old.replace(header, std::string("LEMO_TASK 3").size(), "LEMO_TASK 0");
            rejects([&] { decode_task_spec(old); });
        }
        auto forged = tail; forged.partitioning.scope = NativePartitionScope::Single;
        rejects([&] { validate_native_task_fragment(forged); });
        forged = tail; forged.payload += "junk";
        rejects([&] { validate_native_task_fragment(forged); });
        rejects([&] { make_native_tail(tail, 3, true); });
    }

    for(uint32_t phase:{1u,2u}) {
        auto full=identity;full.format_version=94+phase;full.output_lineage.clear();
        full.partitioning={NativePartitionScope::Single,{}};full.window=phase==1;
        auto selected=task;selected.native_fragment=full;
        TaskInput empty;empty.empty=true;selected.inputs={empty};selected.input_ports={{full.sources[0].port,{0}}};
        require(required_task_protocol(selected)==lemo::current_task_protocol && !task_protocol_compatible(selected, lemo::current_task_protocol + 1) &&
            task_protocol_compatible(selected, lemo::current_task_protocol),"Full BNLJ phase admitted old Worker");
        sparse_roundtrip(selected);result_port_roundtrip(selected);metric_roundtrip(selected);
        for(bool cached:{false,true}) {
            auto bound=selected;
            if(cached){bound.computation_base=make_task_computation_base(full);bound.native_fragment.reset();}
            const auto wire=encode_task_spec(bound);
            require(encode_task_spec(decode_task_spec(wire))==wire &&
                encode_task_spec(make_task_spec_snapshot(bound))==wire &&
                encode_task_spec(protobuf::from_wire(protobuf::to_wire(bound)))==wire,
                "Full BNLJ phase changed through Task/base/snapshot/Protobuf");
        }
        const auto port=full.sources[0].port;
        auto region=make_native_region_base({{{1,full,{{port,0,port,{}}}}},{{0,1}}},full.sources)->fragment();
        require(native_task_validation_class(region)==106,"Region hid Full BNLJ phase capability");
        auto wrapped=selected;wrapped.native_fragment=region;result_port_roundtrip(wrapped);
        auto old=encode_task_spec(selected);old.replace(0,std::string("LEMO_TASK 3").size(),"LEMO_TASK 0");
        rejects([&]{decode_task_spec(old);});
        auto bad=full;bad.partitioning.scope=NativePartitionScope::RowLocal;
        rejects([&]{validate_native_task_fragment(bad);});
        bad=full;bad.window=!full.window;rejects([&]{validate_native_task_fragment(bad);});
        bad=full;bad.generators=true;rejects([&]{validate_native_task_fragment(bad);});
        bad=full;bad.format_version=97;rejects([&]{validate_native_task_fragment(bad);});
    }

    {
        auto merge = identity;
        merge.format_version = 100;
        merge.partitioning = {NativePartitionScope::RowLocal, {}};
        const auto port = merge.sources.front().port;
        auto selected = task;
        selected.native_fragment = merge;
        TaskInput empty;
        empty.empty = true;
        selected.inputs = {empty};
        selected.input_ports = {{port, {0}}};
        require(required_task_protocol(selected) == lemo::current_task_protocol && !task_protocol_compatible(selected, lemo::current_task_protocol + 1) &&
            task_protocol_compatible(selected, lemo::current_task_protocol), "MERGE requires a Worker advertising Task");
        const auto encoded = encode_task_spec(selected);
        require(encode_task_spec(decode_task_spec(encoded)) == encoded, "MERGE Task must round trip");
        auto downgraded = encoded;
        downgraded.replace(0, std::string("LEMO_TASK 3").size(), "LEMO_TASK 0");
        rejects([&] { decode_task_spec(downgraded); });
        auto region = make_native_region_base({{{1, merge, {{port, 0, port, {}}}}}, {{0, 1}}}, merge.sources);
        require(region->validation_class() == 111, "Region must advertise its MERGE child's protocol");
        auto checked = merge;
        checked.window = true;
        rejects([&] { validate_native_task_fragment(checked); });

        auto numbered = merge;
        numbered.format_version = 101;
        numbered.window = true;
        numbered.output_schema = {{1, "__row_id", {StorageTypeId::BigInt}, false}};
        auto standalone = selected;
        standalone.native_fragment = numbered;
        rejects([&] { encode_task_spec(standalone); });
        NativeTaskRegion numbering{{{1, numbered, {{port, 0, port, {}}}}}, {{0, 1}}};
        rejects([&] { make_native_region_base(numbering, numbered.sources); });
        numbering.nodes.front().partition_id = 0;
        numbering.nodes.front().computation_identity = 1;
        auto bound = make_native_region_base(numbering, numbered.sources);
        require(bound->validation_class() == 112 && bound->region()->nodes.front().partition_id == 0,
            "MERGE target numbering retains the actual partition including partition zero");
        auto numbered_task = selected;
        numbered_task.native_fragment = bound->fragment();
        require(!task_protocol_compatible(numbered_task, lemo::current_task_protocol + 1) && task_protocol_compatible(numbered_task, lemo::current_task_protocol),
            "MERGE target numbering cannot be sent to a Task Worker");
        numbering.nodes.front().partition_id = 10000;
        rejects([&] { make_native_region_base(numbering, numbered.sources); });
    }

    for (bool replicate : {false,true}) {
        const uint32_t required = replicate ? 105u : 93u;
        // Metadata-only fixture. spark_native_expand independently
        // proves the payload's generated row shape and builtin identities.
        auto expand=identity;expand.format_version=replicate?94:82;expand.generators=replicate;
        expand.partitioning={NativePartitionScope::RowLocal,{}};
        const auto port=expand.sources[0].port;
        auto selected=task;selected.native_fragment=expand;
        TaskInput empty;empty.empty=true;selected.inputs={empty};selected.input_ports={{port,{0}}};
        check_fragment_size(expand);
        require(native_task_validation_class(expand)==required && required_task_protocol(selected)==lemo::current_task_protocol &&
            !task_protocol_compatible(selected, lemo::current_task_protocol + 1) && task_protocol_compatible(selected, lemo::current_task_protocol),
            "Expand admitted a Worker without its native proof capability");
        sparse_roundtrip(selected);result_port_roundtrip(selected);
        if(replicate)metric_roundtrip(selected);
        const auto region=make_native_region_base({{{1,expand,{{port,0,port,{}}}}},{{0,1}}},expand.sources)->fragment();
        require(native_task_validation_class(region)==required,"region hid Expand's required capability");
        auto wrapped=selected;wrapped.native_fragment=region;result_port_roundtrip(wrapped);
        for(bool cached:{false,true}) {
            auto bound=selected;
            if(cached){bound.computation_base=make_task_computation_base(expand);bound.native_fragment.reset();}
            const auto wire=encode_task_spec(bound);
            require(encode_task_spec(decode_task_spec(wire))==wire &&
                encode_task_spec(make_task_spec_snapshot(bound))==wire &&
                encode_task_spec(protobuf::from_wire(protobuf::to_wire(bound)))==wire,
                "Expand changed in Task/base/snapshot/Protobuf codecs");
        }
        auto downgraded=encode_task_spec(selected);
        downgraded.replace(0,std::string(std::string("LEMO_TASK 3")).size(),"LEMO_TASK 0");
        rejects([&]{decode_task_spec(downgraded);});
        auto mixed=expand;mixed.values=true;rejects([&]{validate_native_task_fragment(mixed);});
        mixed=expand;mixed.sources.push_back(mixed.sources[0]);rejects([&]{validate_native_task_fragment(mixed);});
        auto mapped=selected;mapped.inputs[0].parquet_read_schema=expand.sources[0].schema;
        const auto mapped_wire=encode_task_spec(mapped);
        require(encode_task_spec(decode_task_spec(mapped_wire))==mapped_wire &&
            encode_task_spec(protobuf::from_wire(protobuf::to_wire(mapped)))==mapped_wire &&
            encode_task_spec(make_task_spec_snapshot(mapped))==mapped_wire,
            "Expand lost its field-ID read mapping");
    }
    {
        for(unsigned kind:{0u,1u,2u,3u,4u,5u,6u,7u,8u,9u}) {
            // Metadata transport only; the codec suite independently proves
            // both sorted inputs and the actual Inner/LEFT/output Order graph.
            const bool outer_lineage = kind >= 8;
            const bool lineage = kind == 6 || outer_lineage;
            const bool mark = kind == 7;
            const uint32_t required = outer_lineage ? ordered_outer_join_lineage_validation_class :
                mark ? ordered_mark_join_validation_class : lineage ? ordered_inner_join_lineage_validation_class :
                kind >= 4 ? 104 : kind >= 2 ? 90 : kind == 1 ? 88 : 86;
            auto ordered = identity;
            ordered.format_version = outer_lineage ?
                (kind == 8 ? ordered_left_join_lineage_format : ordered_right_join_lineage_format) :
                mark ? ordered_mark_join_format : lineage ? ordered_inner_join_lineage_format :
                kind >= 4 ? 88 + kind : kind >= 2 ? 74 + kind : kind == 1 ? 72 : 65;
            ordered.join_keys = true;
            ordered.subqueries=mark;
            auto right=ordered.sources.front();right.port=ordered.sources.front().port+1;right.identity+="-right";
            ordered.sources.push_back(right);
            const auto l=ordered.sources[0].port,r=ordered.sources[1].port;
            const auto key=ordered.sources[0].schema.front().id;
            ordered.partitioning={NativePartitionScope::HashJoin,{{l,key},{r,key}}};
            if (lineage) ordered.output_lineage={{ordered.output_schema.front().id,{kind == 9 ? r : l,key}}};
            check_fragment_size(ordered);
            auto selected=task;selected.native_fragment=ordered;
            TaskInput empty;empty.empty=true;selected.inputs={empty,empty};selected.input_ports={{l,{0}},{r,{1}}};
            require(native_task_validation_class(ordered)==required && required_task_protocol(selected)==lemo::current_task_protocol &&
                !task_protocol_compatible(selected, lemo::current_task_protocol + 1) && task_protocol_compatible(selected, lemo::current_task_protocol),"ordered Join admitted Worker85");
            sparse_roundtrip(selected);result_port_roundtrip(selected);
            if (ordered_join_wide_payload_format(ordered.format_version)) {
                auto wide = selected;
                wide.native_fragment->state_codec = true;
                const auto wire = encode_task_spec(wide);
                require(encode_task_spec(decode_task_spec(wire)) == wire &&
                    !task_protocol_compatible(wide, lemo::current_task_protocol + 1) &&
                    task_protocol_compatible(wide, lemo::current_task_protocol),
                    "ordered Join wide payload bypassed the Worker capability gate");
                sparse_roundtrip(wide);
                result_port_roundtrip(wide);
                auto downgraded = wire;
                const auto header = std::string("LEMO_TASK 3");
                downgraded.replace(0, header.size(), "LEMO_TASK 0");
                rejects([&] { decode_task_spec(downgraded); });
                auto region = make_native_region_base(
                    {{{1, *wide.native_fragment, {{l, 0, l, {}}, {r, 0, r, {}}}}}, {{0, 1}}},
                    wide.native_fragment->sources);
                require(region->validation_class() == ordered_join_wide_payload_validation_class,
                    "region hid ordered Join payload capability");
                wide.computation_base = std::move(region);
                wide.native_fragment.reset();
                result_port_roundtrip(wide);
            }
            if (outer_lineage) {
                auto round_robin = selected;
                round_robin.output_ports = {{0, OutputLayout::RoundRobin, 4, 0, 0}};
                auto encoded = encode_task_spec(round_robin);
                const auto decoded = decode_task_spec(encoded);
                require(decoded.output_ports.front().layout == OutputLayout::RoundRobin &&
                    required_task_protocol(decoded) == lemo::current_task_protocol &&
                    !task_protocol_compatible(decoded, lemo::current_task_protocol + 1),
                    "ordered outer Join RoundRobin lost its wrapper or capability");
                const auto header = std::string("LEMO_TASK ") + std::to_string(lemo::current_task_protocol);
                require(encoded.find(header) == 0, "missing ordered outer Join RoundRobin header");
                encoded.replace(0, header.size(), "LEMO_TASK 0");
                rejects([&]{decode_task_spec(encoded);});
            }
            if(kind>=4)metric_roundtrip(selected);
            if (lineage) {
                auto forged=ordered;forged.output_lineage.clear();
                rejects([&]{validate_native_task_fragment(forged);});
                if (outer_lineage) {
                    forged = ordered;
                    forged.output_lineage.front().source.port = kind == 9 ? l : r;
                    rejects([&]{validate_native_task_fragment(forged);});
                }
            }
            auto downgraded=encode_task_spec(selected);
            const auto header=downgraded.find(std::string("LEMO_TASK 3"));
            require(header!=std::string::npos,"ordered Join lost Task envelope");
            downgraded.replace(header,std::string(std::string("LEMO_TASK 3")).size(),"LEMO_TASK 0");
            rejects([&]{decode_task_spec(downgraded);});

            auto mapped=selected;mapped.inputs.front().parquet_read_schema=ordered.sources.front().schema;
            require(!task_protocol_compatible(mapped, lemo::current_task_protocol + 1),"mapped wrapper hid ordered Join capability");
            const auto mapped_wire=encode_task_spec(mapped);
            require(encode_task_spec(decode_task_spec(mapped_wire))==mapped_wire &&
                encode_task_spec(protobuf::from_wire(protobuf::to_wire(mapped)))==mapped_wire &&
                encode_task_spec(make_task_spec_snapshot(mapped))==mapped_wire,
                "ordered Join lost its field-ID read mapping");
            auto region=make_native_region_base({{{1,ordered,{{l,0,l,{}},{r,0,r,{}}}}},{{0,1}}},ordered.sources)->fragment();
            selected.native_fragment=region;sparse_roundtrip(selected);
            auto writing = selected;
            writing.table_output = TableOutput{0, logical_scalar_schema(ordered.output_schema)};
            if (kind == 0 || kind == 6) {
                const auto wire = encode_task_spec(writing);
                const auto decoded = decode_task_spec(wire);
                require(encode_task_spec(decoded) == wire && required_task_protocol(decoded) == lemo::current_task_protocol &&
                    decoded.table_output && decoded.table_output->schema == logical_scalar_schema(ordered.output_schema),
                    "internal ordered Inner Join write lost its capability or target schema");
                writing.table_output->destination = "/table/data";
            }
            rejects([&]{encode_task_spec(writing);});
            selected.computation_base=make_task_computation_base(region);selected.native_fragment.reset();sparse_roundtrip(selected);
            auto with_codec = ordered;
            with_codec.state_codec = true;
            if (ordered.format_version == 72 || ordered.format_version == ordered_left_join_lineage_format) {
                validate_native_task_fragment(with_codec);
                check_fragment_size(with_codec);
                const auto decoded = decode_native_task_fragment(encode_native_task_fragment(with_codec));
                require(decoded.state_codec && decoded.format_version == ordered.format_version &&
                    native_task_validation_class(decoded) == required,
                    "ordered left Join lost its codec or protocol capability");
            } else if (!ordered_join_wide_payload_format(ordered.format_version)) {
                rejects([&] { validate_native_task_fragment(with_codec); });
            }
    }
    }
    // Protocol metadata only; native restore independently proves the
    // source-free tree is an actual EmptyResult, not a global operator.
    auto empty=identity;empty.sources.clear();empty.partitioning={NativePartitionScope::RowLocal,{}};
    for(bool regional:{false,true}) {
        auto selected=task;
        selected.native_fragment=regional?make_native_region_base({{{1,empty,{}}},{{0,1}}},{})->fragment():empty;
        require(native_task_validation_class(*selected.native_fragment)==83 && required_task_protocol(selected)==lemo::current_task_protocol &&
            !task_protocol_compatible(selected, lemo::current_task_protocol + 1) && task_protocol_compatible(selected, lemo::current_task_protocol),
            "source-free empty computation admitted an old Worker");
        sparse_roundtrip(selected);
        auto based=selected;based.computation_base=make_task_computation_base(*selected.native_fragment);
        based.native_fragment.reset();sparse_roundtrip(based);
        RemoteTask remote;remote.spec=based;
        const auto wire=encode_remote_task(remote);
        require(encode_remote_task(make_remote_task_snapshot(remote))==wire &&
            encode_remote_task(decode_remote_task(wire))==wire &&
            encode_remote_task(protobuf::from_wire(protobuf::to_wire(remote)))==wire,
            "source-free Task changed in Remote/base/snapshot codecs");
        auto downgraded=encode_task_spec(selected);
        downgraded.replace(0,std::string("LEMO_TASK 3").size(),"LEMO_TASK 0");
        rejects([&]{decode_task_spec(downgraded);});
        auto table=selected;table.table_output=TableOutput{0,logical_scalar_schema(empty.output_schema),"/iceberg/data/operation"};
        rejects([&]{encode_task_spec(table);});
    }
    {
        auto collection=identity;collection.format_version=68;collection.sources.clear();
        collection.partitioning={NativePartitionScope::RowLocal,{}};collection.collection_partitions=3;
        check_fragment_size(collection);
        auto selected=task;selected.native_fragment=collection;selected.collection_partition=0;
        require(native_task_validation_class(collection)==84 && !task_protocol_compatible(selected, lemo::current_task_protocol + 1),
            "parallel collection admitted a Worker without Partition binding support");
        result_port_roundtrip(selected);
        for(bool cached:{false,true}) {
            auto bound=selected;
            if(cached){bound.computation_base=make_task_computation_base(collection);bound.native_fragment.reset();}
            const auto wire=encode_task_spec(bound);
            require(encode_task_spec(decode_task_spec(wire))==wire &&
                encode_task_spec(make_task_spec_snapshot(bound))==wire &&
                encode_task_spec(protobuf::from_wire(protobuf::to_wire(bound)))==wire,
                "collection Partition zero lost presence in Task codecs");
            RemoteTask remote;remote.spec=bound;
            const auto encoded=encode_remote_task(remote);
            require(encode_remote_task(make_remote_task_snapshot(remote))==encoded &&
                encode_remote_task(protobuf::from_wire(protobuf::to_wire(remote)))==encoded,
                "collection Partition lost in Remote/base codecs");
        }
        auto invalid=selected;invalid.collection_partition.reset();rejects([&]{encode_task_spec(invalid);});
        invalid=selected;invalid.collection_partition=3;rejects([&]{encode_task_spec(invalid);});
        invalid=selected;invalid.native_fragment=identity;rejects([&]{encode_task_spec(invalid);});
        auto downgraded=encode_task_spec(selected);
        downgraded.replace(0,std::string("LEMO_TASK 3").size(),"LEMO_TASK 0");
        rejects([&]{decode_task_spec(downgraded);});
        for(uint32_t format:{68u,70u,74u}) {
            auto mixed=collection;mixed.format_version=format;mixed.values=true;
            rejects([&]{validate_native_task_fragment(mixed);});
        }
        collection.collection_partitions=0;rejects([&]{validate_native_task_fragment(collection);});
    }
    {
        auto range=identity;range.format_version=69;range.sources.clear();range.generators=true;
        range.partitioning={NativePartitionScope::RowLocal,{}};
        range.range_input=NativeRangeInputContract{INT64_MIN,INT64_MAX,INT64_MAX,100};
        check_fragment_size(range);
        auto selected=task;selected.native_fragment=range;selected.range_partition=0;
        require(native_task_validation_class(range)==85 && required_task_protocol(selected)==lemo::current_task_protocol && !task_protocol_compatible(selected, lemo::current_task_protocol + 1),
            "Range input admitted an old Worker");
        result_port_roundtrip(selected);
        auto hash_output=selected;
        const auto range_key=range.output_schema.front().id;
        hash_output.output_ports={{0,OutputLayout::Hash,3,0,range_key,{range_key}}};
        const auto dense_wire=encode_task_spec(hash_output);
        require(encode_task_spec(decode_task_spec(dense_wire))==dense_wire,
            "Range Task preserves its partition and dense Hash output through the wire");
        hash_output.sparse_shuffle=true;
        rejects([&]{encode_task_spec(hash_output);});
        for(bool cached:{false,true}) {
            auto bound=selected;
            if(cached){bound.computation_base=make_task_computation_base(range);bound.native_fragment.reset();}
            const auto wire=encode_task_spec(bound);
            require(encode_task_spec(decode_task_spec(wire))==wire &&
                encode_task_spec(make_task_spec_snapshot(bound))==wire &&
                encode_task_spec(protobuf::from_wire(protobuf::to_wire(bound)))==wire,
                "Range Partition zero or signed parameters lost in Task codecs");
            RemoteTask remote;remote.spec=bound;
            const auto encoded=encode_remote_task(remote);
            require(encode_remote_task(make_remote_task_snapshot(remote))==encoded &&
                encode_remote_task(protobuf::from_wire(protobuf::to_wire(remote)))==encoded,
                "Range Partition lost in Remote/base/snapshot codecs");
        }
        auto invalid=selected;invalid.range_partition.reset();rejects([&]{encode_task_spec(invalid);});
        invalid=selected;invalid.range_partition=100;rejects([&]{encode_task_spec(invalid);});
        invalid=selected;invalid.native_fragment=identity;rejects([&]{encode_task_spec(invalid);});
        auto downgraded=encode_task_spec(selected);
        downgraded.replace(0,std::string("LEMO_TASK 3").size(),"LEMO_TASK 0");rejects([&]{decode_task_spec(downgraded);});
        auto malformed=range;malformed.range_input->step=0;rejects([&]{validate_native_task_fragment(malformed);});
        malformed=range;malformed.range_input->partitions=0;rejects([&]{validate_native_task_fragment(malformed);});
        malformed=range;malformed.generators=false;rejects([&]{validate_native_task_fragment(malformed);});
        rejects([&]{make_native_region_base({{{1,range,{}}},{{0,1}}},{});});
    }
    for(int evaluator:{0,1,2,3}) for(bool is_range:{false,true}) {
        const bool with_limit=evaluator!=0;const bool with_topk=evaluator==2;const bool with_sort=evaluator==3;
        auto pipeline=identity;pipeline.sources.clear();pipeline.partitioning={NativePartitionScope::RowLocal,{}};
        pipeline.format_version=with_sort?(is_range?81:80):with_topk?(is_range?79:78):with_limit?(is_range?75:74):(is_range?71:70);pipeline.generators=is_range;
        if(is_range)pipeline.range_input=NativeRangeInputContract{0,10,1,3};else pipeline.collection_partitions=3;
        check_fragment_size(pipeline);
        auto selected=task;selected.native_fragment=pipeline;
        if(is_range)selected.range_partition=0;else selected.collection_partition=0;
        require(required_task_protocol(selected)==lemo::current_task_protocol && !task_protocol_compatible(selected, lemo::current_task_protocol + 1),
            "input evaluator admitted a Worker that only supports pure leaves");
        result_port_roundtrip(selected);
        for(bool cached:{false,true}) {
            auto bound=selected;
            if(cached){bound.computation_base=make_task_computation_base(pipeline);bound.native_fragment.reset();}
            const auto encoded=encode_task_spec(bound);
            require(encode_task_spec(decode_task_spec(encoded))==encoded &&
                encode_task_spec(make_task_spec_snapshot(bound))==encoded &&
                encode_task_spec(protobuf::from_wire(protobuf::to_wire(bound)))==encoded,
                "input evaluator changed partition kind/index in Task codecs");
            RemoteTask remote;remote.spec=bound;const auto wire=encode_remote_task(remote);
            require(encode_remote_task(make_remote_task_snapshot(remote))==wire &&
                encode_remote_task(protobuf::from_wire(protobuf::to_wire(remote)))==wire,
                "input evaluator changed partition binding in Remote/cache/snapshot codecs");
        }
        auto invalid=selected;invalid.range_partition.reset();invalid.collection_partition.reset();
        rejects([&]{validate_task_spec(invalid);});
        auto downgraded=encode_task_spec(selected);
        downgraded.replace(0,std::string("LEMO_TASK 3").size(),"LEMO_TASK 0");rejects([&]{decode_task_spec(downgraded);});
    }
    auto scan=task;scan.native_fragment=identity;
    scan.inputs={{{},0,{},true}};scan.input_ports={{identity.sources.front().port,{0}}};
    RemoteTask wide;
    wide.spec = scan;
    wide.files = {{}};
    wide.shuffle_reads = {{0, {"127.0.0.1", 2345}, std::string(64, 'a'),
                           3, 0, 5, 0, max_execution_partitions, 0, 1}};
    const auto wide_wire = encode_remote_task(wide);
    require(decode_remote_task(wide_wire).shuffle_reads[0].map_end == max_execution_partitions,
            "shared Shuffle map range lost at execution partition limit");
    ++wide.shuffle_reads[0].map_end;
    rejects([&] { make_remote_task_snapshot(wide); });
    scan_key_roundtrip(std::move(scan));
    for(bool codec:{false,true}) {
        auto window=identity;window.format_version=55;window.state_codec=codec;window.window=true;window.window_frames=true;
        const auto port=window.sources.front().port,field=window.sources.front().schema.front().id;
        window.partitioning={NativePartitionScope::HashWindow,{{port,field},{port,field}}};
        const auto wire=encode_native_task_fragment(window);
        require(same_native_task_fragment(window,decode_native_task_fragment(wire)) && native_task_validation_class(window)==66,"Window tuple text capability roundtrip");
        auto selected=task;selected.native_fragment=window;
        TaskInput empty;empty.empty=true;selected.inputs={empty};selected.input_ports={{port,{0}}};
        sparse_roundtrip(selected);
        auto region=make_native_region_base({{{1,window,{{port,0,port,{}}}}},{{0,1}}},window.sources)->fragment();
        require(native_task_validation_class(region)==66,"region hid composite Window capability");
        auto old=encode_task_spec(selected);old.replace(0,std::string("LEMO_TASK 3").size(),"LEMO_TASK 0");
        rejects([&]{(void)decode_task_spec(old);});
        auto wrong=window;wrong.partitioning.keys.resize(1);rejects([&]{validate_native_task_fragment(wrong);});
        wrong=window;wrong.format_version=9;rejects([&]{validate_native_task_fragment(wrong);});
    }
    for(bool codec:{false,true}) {
        auto distinct=identity;distinct.format_version=57;distinct.composition=true;distinct.state_codec=codec;
        const auto port=distinct.sources.front().port,field=distinct.sources.front().schema.front().id;
        distinct.partitioning={NativePartitionScope::HashDistinct,{{port,field},{port,field}}};
        require(native_task_validation_class(distinct)==68 && same_native_task_fragment(distinct,
            decode_native_task_fragment(encode_native_task_fragment(distinct))),"Distinct tuple text capability roundtrip");
        auto selected=task;selected.native_fragment=distinct;TaskInput empty;empty.empty=true;
        selected.inputs={empty};selected.input_ports={{port,{0}}};sparse_roundtrip(selected);
        const auto region=make_native_region_base({{{1,distinct,{{port,0,port,{}}}}},{{0,1}}},distinct.sources)->fragment();
        require(native_task_validation_class(region)==68,"region hid composite Distinct capability");
        auto old=encode_task_spec(selected);old.replace(0,std::string("LEMO_TASK 3").size(),"LEMO_TASK 0");
        rejects([&]{(void)decode_task_spec(old);});
        auto bad=distinct;bad.partitioning.keys.resize(1);rejects([&]{validate_native_task_fragment(bad);});
        bad=distinct;bad.format_version=7;rejects([&]{validate_native_task_fragment(bad);});
        bad=distinct;bad.set_operations=true;rejects([&]{validate_native_task_fragment(bad);});
        bad=distinct;bad.partitioning.keys.resize(10001,bad.partitioning.keys.front());rejects([&]{validate_native_task_fragment(bad);});
        auto ordered=distinct;ordered.format_version=58;
        require(native_task_validation_class(ordered)==69 && same_native_task_fragment(ordered,
            decode_native_task_fragment(encode_native_task_fragment(ordered))),"DISTINCT ON tuple capability roundtrip");
        selected.native_fragment=ordered;sparse_roundtrip(selected);
        const auto ordered_region=make_native_region_base({{{1,ordered,{{port,0,port,{}}}}},{{0,1}}},ordered.sources)->fragment();
        require(native_task_validation_class(ordered_region)==69,"region hid DISTINCT ON tuple capability");
        old=encode_task_spec(selected);old.replace(0,std::string("LEMO_TASK 3").size(),"LEMO_TASK 0");
        rejects([&]{(void)decode_task_spec(old);});
        bad=ordered;bad.format_version=36;rejects([&]{validate_native_task_fragment(bad);});

    }
    for(bool codec:{false,true}) {
        auto set=identity;set.format_version=59;set.composition=true;set.set_operations=true;set.state_codec=codec;
        const auto left=set.sources.front();auto right=left;right.port=left.port+1;right.identity="tuple-set-right";set.sources.push_back(right);
        const auto field=left.schema.front().id;
        set.partitioning={NativePartitionScope::HashSet,{{left.port,field},{left.port,field},{right.port,field},{right.port,field}}};
        require(native_task_validation_class(set)==70 && same_native_task_fragment(set,
            decode_native_task_fragment(encode_native_task_fragment(set))),"Set tuple text capability roundtrip");
        auto selected=task;selected.native_fragment=set;TaskInput empty;empty.empty=true;
        selected.inputs={empty,empty};selected.input_ports={{left.port,{0}},{right.port,{1}}};sparse_roundtrip(selected);
        const auto region=make_native_region_base({{{1,set,{{left.port,0,left.port,{}},{right.port,0,right.port,{}}}}},{{0,1}}},set.sources)->fragment();
        require(native_task_validation_class(region)==70,"region hid composite Set capability");
        auto old=encode_task_spec(selected);old.replace(0,std::string("LEMO_TASK 3").size(),"LEMO_TASK 0");
        rejects([&]{(void)decode_task_spec(old);});
        auto bad=set;bad.partitioning.keys.pop_back();rejects([&]{validate_native_task_fragment(bad);});
        bad=set;bad.format_version=30;rejects([&]{validate_native_task_fragment(bad);});
        bad=set;bad.partitioning.keys.resize(10002,bad.partitioning.keys.front());rejects([&]{validate_native_task_fragment(bad);});
    }
    for(bool codec:{false,true}) {
        auto aggregate=identity;aggregate.format_version=54;aggregate.state_codec=codec;
        const auto source=aggregate.sources.front().port,field=aggregate.sources.front().schema.front().id;
        aggregate.partitioning={NativePartitionScope::HashAggregate,{{source,field}}};
        aggregate.output_lineage={{aggregate.output_schema.front().id,{source,field}}};
        const auto wire=encode_native_task_fragment(aggregate);
        require(same_native_task_fragment(aggregate,decode_native_task_fragment(wire)) && native_task_validation_class(aggregate)==65,"aggregate text capability roundtrip");
        auto selected=task;selected.native_fragment=aggregate;
        TaskInput empty;empty.empty=true;selected.inputs={empty};selected.input_ports={{source,{0}}};
        sparse_roundtrip(selected);
        auto region=make_native_region_base({{{1,aggregate,{{source,0,source,{}}}}},{{0,1}}},aggregate.sources)->fragment();
        require(native_task_validation_class(region)==65,"region hid aggregate output capability");
        auto old=encode_task_spec(selected);old.replace(0,std::string("LEMO_TASK 3").size(),"LEMO_TASK 0");
        rejects([&]{(void)decode_task_spec(old);});
        auto bad=aggregate;bad.output_lineage.clear();rejects([&]{validate_native_task_fragment(bad);});
        bad=aggregate;bad.format_version=21;rejects([&]{validate_native_task_fragment(bad);});
        if(codec) {
            auto partial=aggregate;partial.format_version=56;
            partial.partitioning={NativePartitionScope::PartialAggregate,{}};
            require(native_task_validation_class(partial)==67 && same_native_task_fragment(partial,
                decode_native_task_fragment(encode_native_task_fragment(partial))),"partial aggregate lineage capability roundtrip");
            selected.native_fragment=partial;sparse_roundtrip(selected);
            auto wrapped=make_native_region_base({{{1,partial,{{source,0,source,{}}}}},{{0,1}}},partial.sources)->fragment();
            require(native_task_validation_class(wrapped)==67,"region hid partial aggregate lineage capability");
            auto downgraded=encode_task_spec(selected);downgraded.replace(0,std::string("LEMO_TASK 3").size(),"LEMO_TASK 0");
            rejects([&]{(void)decode_task_spec(downgraded);});
            bad=partial;bad.format_version=54;rejects([&]{validate_native_task_fragment(bad);});
            bad=partial;bad.state_codec=false;rejects([&]{validate_native_task_fragment(bad);});
            bad=partial;bad.output_lineage.clear();rejects([&]{validate_native_task_fragment(bad);});
        }
    }
    for(bool set:{false,true})for(bool tuple:{false,true}) {
        auto dedup=identity;dedup.format_version=63;dedup.composition=true;dedup.set_operations=set;
        const auto left=dedup.sources.front();const NativeHashKey key{left.port,left.schema.front().id};
        std::vector<NativeHashKey> keys{key};if(tuple)keys.push_back(key);
        if(set) {
            auto right=left;right.port=left.port+1;right.identity="dedup-right";dedup.sources.push_back(right);
            const auto width=keys.size();for(size_t i=0;i<width;++i)keys.push_back({right.port,key.field});
        }
        dedup.partitioning={set?NativePartitionScope::HashSet:NativePartitionScope::HashDistinct,keys};
        dedup.output_lineage={{dedup.output_schema.front().id,key}};
        auto selected=task;selected.native_fragment=dedup;TaskInput empty;empty.empty=true;selected.inputs={empty};selected.input_ports={{left.port,{0}}};
        if(set){selected.inputs.push_back(empty);selected.input_ports.push_back({dedup.sources.back().port,{1}});}
        require(native_task_validation_class(dedup)==74 && !task_protocol_compatible(selected, lemo::current_task_protocol + 1),"dedup proof accepted old Worker");sparse_roundtrip(selected);
        std::vector<NativeExecutionRegionInput> inputs;for(const auto &source:dedup.sources)inputs.push_back({source.port,0,source.port,{}});
        auto region=make_native_region_base({{{1,dedup,inputs}},{{0,1}}},dedup.sources)->fragment();require(native_task_validation_class(region)==74,"region hid dedup proof");
        selected.native_fragment=region;sparse_roundtrip(selected);
        const auto wire=encode_task_spec(selected);require(encode_task_spec(protobuf::from_wire(protobuf::to_wire(selected)))==wire,"dedup protobuf roundtrip");
        auto old=wire;old.replace(0,std::string("LEMO_TASK 3").size(),"LEMO_TASK 0");rejects([&]{(void)decode_task_spec(old);});
        auto wrong=dedup;wrong.output_lineage.clear();rejects([&]{validate_native_task_fragment(wrong);});
        wrong=dedup;wrong.window=true;rejects([&]{validate_native_task_fragment(wrong);});
    }
    for(auto scope:{NativePartitionScope::HashAggregate,NativePartitionScope::PartialAggregate,NativePartitionScope::PartialGroups}) {
        auto aggregate=identity;aggregate.format_version=62;aggregate.state_codec=scope==NativePartitionScope::PartialAggregate;
        const NativeHashKey key{aggregate.sources.front().port,aggregate.sources.front().schema.front().id};
        aggregate.partitioning={scope,{key,key}};aggregate.output_lineage={{aggregate.output_schema.front().id,key}};
        auto selected=task;selected.native_fragment=aggregate;
        TaskInput empty;empty.empty=true;selected.inputs={empty};selected.input_ports={{key.port,{0}}};
        require(native_task_validation_class(aggregate)==73 && !task_protocol_compatible(selected, lemo::current_task_protocol + 1),"aggregate tuple accepted old Worker");
        sparse_roundtrip(selected);
        auto region=make_native_region_base({{{1,aggregate,{{key.port,0,key.port,{}}}}},{{0,1}}},aggregate.sources)->fragment();
        require(native_task_validation_class(region)==73,"region hid aggregate tuple proof");selected.native_fragment=region;sparse_roundtrip(selected);
        const auto wire=encode_task_spec(selected);
        require(encode_task_spec(protobuf::from_wire(protobuf::to_wire(selected)))==wire,"aggregate tuple protobuf roundtrip");
        auto old=wire;old.replace(0,std::string("LEMO_TASK 3").size(),"LEMO_TASK 0");rejects([&]{(void)decode_task_spec(old);});
        auto wrong=aggregate;wrong.partitioning.keys.pop_back();rejects([&]{validate_native_task_fragment(wrong);});
        wrong=aggregate;wrong.output_lineage.clear();rejects([&]{validate_native_task_fragment(wrong);});
        wrong=aggregate;wrong.window=true;rejects([&]{validate_native_task_fragment(wrong);});
    }
    for(bool codec:{false,true})for(bool tuple:{false,true}) {
        auto window=identity;window.format_version=61;window.window=true;window.window_frames=true;window.state_codec=codec;
        const auto source=window.sources.front().port,field=window.sources.front().schema.front().id;
        window.partitioning={NativePartitionScope::HashWindow,{{source,field}}};
        if(tuple)window.partitioning.keys.push_back({source,field});
        window.output_lineage={{window.output_schema.front().id,{source,field}}};
        auto selected=task;selected.native_fragment=window;
        TaskInput empty;empty.empty=true;selected.inputs={empty};selected.input_ports={{source,{0}}};
        require(native_task_validation_class(window)==72 && !task_protocol_compatible(selected, lemo::current_task_protocol + 1),"Window proof accepted old Worker");
        sparse_roundtrip(selected);
        auto region=make_native_region_base({{{1,window,{{source,0,source,{}}}}},{{0,1}}},window.sources)->fragment();
        require(native_task_validation_class(region)==72,"region hid Window proof capability");
        selected.native_fragment=region;sparse_roundtrip(selected);
        const auto wire=encode_task_spec(selected);
        require(encode_task_spec(protobuf::from_wire(protobuf::to_wire(selected)))==wire,"Window proof protobuf roundtrip");
        auto old=wire;old.replace(0,std::string("LEMO_TASK 3").size(),"LEMO_TASK 0");rejects([&]{(void)decode_task_spec(old);});
        auto wrong=window;wrong.output_lineage.clear();rejects([&]{validate_native_task_fragment(wrong);});
        wrong=window;wrong.window=false;rejects([&]{validate_native_task_fragment(wrong);});
        wrong=window;wrong.partitioning.scope=NativePartitionScope::RowLocal;rejects([&]{validate_native_task_fragment(wrong);});
    }
    for(bool codec:{false,true}) {
        auto nested=identity;nested.format_version=64;nested.state_codec=codec;
        const auto left=nested.sources.front();auto right=left;right.port=left.port+1;right.identity="nested-right";
        nested.sources.push_back(right);nested.partitioning={NativePartitionScope::PartitionedNestedLoopJoin,{}};
        nested.partitioning.broadcast=NativeBroadcastJoin{left.port,right.port};
        require(native_task_validation_class(nested)==76 && same_native_task_fragment(nested,
            decode_native_task_fragment(encode_native_task_fragment(nested))),"left-build fragment roundtrip");
        auto selected=task;selected.native_fragment=nested;
        TaskInput empty;empty.empty=true;selected.inputs={empty,empty};
        selected.input_ports={{left.port,{0}},{right.port,{1}}};
        require(!task_protocol_compatible(selected, lemo::current_task_protocol + 1) && task_protocol_compatible(selected, lemo::current_task_protocol),"left-build accepted old Worker");
        sparse_roundtrip(selected);
        auto based=selected;based.native_fragment.reset();based.computation_base=make_task_computation_base(nested);
        sparse_roundtrip(based);
        auto region=make_native_region_base({{{1,nested,{{left.port,0,left.port,{}},{right.port,0,right.port,{}}}}},{{0,1}}},nested.sources)->fragment();
        require(native_task_validation_class(region)==76,"region hid left-build capability");
        selected.native_fragment=region;sparse_roundtrip(selected);
        auto wire=encode_task_spec(selected);wire.replace(0,std::string("LEMO_TASK 3").size(),"LEMO_TASK 0");
        rejects([&]{(void)decode_task_spec(wire);});
        auto wrong=nested;wrong.partition_pairs=true;rejects([&]{validate_native_task_fragment(wrong);});
        wrong=nested;wrong.join_keys=true;rejects([&]{validate_native_task_fragment(wrong);});
    }
    for(bool codec:{false,true}) {
        auto tuple=identity;tuple.format_version=51;tuple.state_codec=codec;tuple.join_keys=true;
        const auto left=tuple.sources.front();auto right=left;right.port=left.port+1;right.identity="tuple-right";
        tuple.sources.push_back(right);
        const NativeHashKey lk{left.port,left.schema.front().id},rk{right.port,right.schema.front().id};
        tuple.partitioning={NativePartitionScope::HashJoin,{lk,lk,rk,rk}};
        auto region=make_native_region_base({{{1,tuple,{{left.port,0,left.port,{}},{right.port,0,right.port,{}}}}},{{0,1}}},tuple.sources)->fragment();
        auto selected=task;selected.native_fragment=region;
        TaskInput empty;empty.empty=true;selected.inputs={empty,empty};
        selected.input_ports={{left.port,{0}},{right.port,{1}}};
        require(native_task_validation_class(tuple)==62 && required_task_protocol(selected)==lemo::current_task_protocol,
            "composite Join lost its computation protocol");
        const auto encoded=encode_task_spec(selected);
        require(encode_task_spec(decode_task_spec(encoded))==encoded &&
            encode_task_spec(protobuf::from_wire(protobuf::to_wire(selected)))==encoded,
            "composite Join Task text/protobuf roundtrip");
        sparse_roundtrip(selected);
        auto old=encoded;old.replace(0,std::string("LEMO_TASK 3").size(),"LEMO_TASK 0");
        rejects([&]{(void)decode_task_spec(old);});
        for(bool proof:{false,true}) {
            auto inherited=tuple;inherited.format_version=60;
            if(proof)inherited.output_lineage={{inherited.output_schema.front().id,lk}};
            auto wrapped=make_native_region_base({{{1,inherited,{{left.port,0,left.port,{}},{right.port,0,right.port,{}}}}},{{0,1}}},inherited.sources)->fragment();
            selected.native_fragment=wrapped;
            require(native_task_validation_class(inherited)==71 && required_task_protocol(selected)==lemo::current_task_protocol,"inherited tuple lost its computation protocol");
            sparse_roundtrip(selected);
            const auto wire=encode_task_spec(selected);
            require(encode_task_spec(decode_task_spec(wire))==wire &&
                encode_task_spec(protobuf::from_wire(protobuf::to_wire(selected)))==wire,"inherited tuple text/protobuf roundtrip");
            auto downgraded=wire;downgraded.replace(0,std::string("LEMO_TASK 3").size(),"LEMO_TASK 0");
            rejects([&]{(void)decode_task_spec(downgraded);});
            auto wrong=inherited;wrong.partitioning.scope=NativePartitionScope::BroadcastJoin;
            rejects([&]{validate_native_task_fragment(wrong);});
        }
        auto wrong=tuple;wrong.partitioning.keys.pop_back();rejects([&]{validate_native_task_fragment(wrong);});
        // Both sources have the same schema, so field/type validation alone
        // cannot distinguish a tuple whose positions cross the source ports.
        wrong=tuple;wrong.partitioning.keys={lk,rk,rk,lk};
        rejects([&]{validate_native_task_fragment(wrong);});
        wrong=tuple;wrong.format_version=17;rejects([&]{validate_native_task_fragment(wrong);});
        wrong=tuple;wrong.partitioning.keys.resize(10002,lk);rejects([&]{validate_native_task_fragment(wrong);});
    }
    for (bool codec : {false,true}) {
        auto retained=identity; retained.format_version=50; retained.state_codec=codec;
        retained.partitioning={NativePartitionScope::RowLocal,{}};
        retained.output_lineage={{retained.output_schema.front().id,
            {retained.sources.front().port,retained.sources.front().schema.front().id}}};
        auto region=make_native_region_base({{{1,retained,{{retained.sources.front().port,0,1,{}}}}},{{0,1}}},retained.sources)->fragment();
        auto selected=task; selected.native_fragment=region;
        TaskInput empty; empty.empty=true; selected.inputs={empty}; selected.input_ports={{1,{0}}};
        require(native_task_validation_class(retained)==61 && native_task_validation_class(region)==61 &&
            required_task_protocol(selected)==lemo::current_task_protocol,
            "preserved Join lineage lost its Region computation protocol");
        const auto wire=encode_task_spec(selected);
        require(encode_task_spec(decode_task_spec(wire))==wire &&
            encode_task_spec(protobuf::from_wire(protobuf::to_wire(selected)))==wire,
            "preserved Join lineage text/protobuf roundtrip");
        sparse_roundtrip(selected);
        auto old=wire; old.replace(0,std::string("LEMO_TASK 3").size(),"LEMO_TASK 0");
        rejects([&]{(void)decode_task_spec(old);});
        auto wrong=retained; wrong.output_lineage.clear();
        rejects([&]{validate_native_task_fragment(wrong);});
        wrong=retained; wrong.partitioning.scope=NativePartitionScope::Single;
        rejects([&]{validate_native_task_fragment(wrong);});
    }
    {
        // Wire capability fixture; actual payload/type proofs are exercised
        // by native_fragment_codec and the production Worker restore.
        auto codec=identity;codec.format_version=28;codec.state_codec=true;
        codec.partitioning={NativePartitionScope::RowLocal,{}};
        codec.output_lineage={{codec.output_schema.front().id,
            {codec.sources.front().port,codec.sources.front().schema.front().id}}};
        auto encoded=encode_native_task_fragment(codec);
        require(encode_native_task_fragment(decode_native_task_fragment(encoded))==encoded,
            "codec lineage text roundtrip lost flags or fields");
        auto region=make_native_region_base({{{1,codec,{{codec.sources.front().port,0,1,{}}}}},{{0,1}}},codec.sources)->fragment();
        require(native_task_validation_class(region)==38 && native_task_validation_class(decode_native_region(region).nodes.front().fragment)==38,
            "region hid codec lineage capability");
        auto codec_task=task;codec_task.native_fragment=region;
        codec_task.input_ports={{1,{0}}};
        TaskInput empty;empty.empty=true;codec_task.inputs={empty};
        // No data is executed here: empty input is still a complete binding.
        require(required_task_protocol(codec_task)==lemo::current_task_protocol,
            "codec lineage lost its Region computation protocol");
        const auto task_wire=encode_task_spec(codec_task);
        require(encode_task_spec(decode_task_spec(task_wire))==task_wire &&
            encode_task_spec(protobuf::from_wire(protobuf::to_wire(codec_task)))==task_wire,
            "Task text/protobuf roundtrip changed codec lineage");
        auto old=task_wire;old.replace(0,std::string("LEMO_TASK 3").size(),"LEMO_TASK 0");
        rejects([&]{(void)decode_task_spec(old);});
        StorageType inner{StorageTypeId::InternalStruct};
        inner.child_names = {"value"}; inner.children = {{StorageTypeId::UBigInt}};
        StorageType nested{StorageTypeId::InternalStruct};
        nested.child_names = {"a\"b", "inner"}; nested.children = {{StorageTypeId::Uuid}, inner};
        auto stored = codec;
        stored.output_schema.front().type = nested;
        stored.sources.front().schema.front().type = nested;
        codec_task.native_fragment = stored;
        const auto nested_wire = encode_task_spec(codec_task);
        require(nested_wire.rfind("LEMO_TASK 3\n",0)==0 &&
            !task_protocol_compatible(codec_task, lemo::current_task_protocol + 1) && task_protocol_compatible(codec_task, lemo::current_task_protocol),
            "STRUCT storage lost Task capability fence");
        require(encode_task_spec(decode_task_spec(nested_wire)) == nested_wire &&
            encode_task_spec(protobuf::from_wire(protobuf::to_wire(codec_task))) == nested_wire,
            "nested storage text/protobuf identity changed");
        check_fragment_size(stored);
        auto old_storage = nested_wire;
        old_storage.replace(0,std::string("LEMO_TASK 3").size(),"LEMO_TASK 0");
        rejects([&]{(void)decode_task_spec(old_storage);});
        rejects([&]{validate_table_storage_schema(stored.output_schema);});
        auto invalid_storage = stored; invalid_storage.output_schema.front().type.child_names.pop_back();
        rejects([&]{(void)encode_native_task_fragment(invalid_storage);});
    }

    {
        auto window=identity;window.format_version=29;window.window=true;window.state_codec=true;
        window.output_lineage.clear();
        window.partitioning={NativePartitionScope::HashWindow,{{window.sources.front().port,window.sources.front().schema.front().id}}};
        check_fragment_size(window);
        auto window_task=task;window_task.native_fragment=make_native_region_base({{{1,window,{{window.sources.front().port,0,1,{}}}}},{{0,1}}},window.sources)->fragment();
        window_task.input_ports={{1,{0}}};TaskInput empty;empty.empty=true;window_task.inputs={empty};
        require(native_task_validation_class(*window_task.native_fragment)==39 && required_task_protocol(window_task)==lemo::current_task_protocol,
            "codec Window protocol did not reach the Region");
        const auto wire=encode_task_spec(window_task);
        require(encode_task_spec(decode_task_spec(wire))==wire &&
            encode_task_spec(protobuf::from_wire(protobuf::to_wire(window_task)))==wire,
            "codec Window Task roundtrip changed fields");
        auto old=wire;old.replace(0,std::string("LEMO_TASK 3").size(),"LEMO_TASK 0");
        rejects([&]{(void)decode_task_spec(old);});
        auto legacy=window;legacy.format_version=8;rejects([&]{validate_native_task_fragment(legacy);});
        auto missing=window;missing.state_codec=false;rejects([&]{validate_native_task_fragment(missing);});
        missing=window;missing.window=false;rejects([&]{validate_native_task_fragment(missing);});
        missing=window;missing.partitioning={};rejects([&]{validate_native_task_fragment(missing);});
    }

    {
        auto candidate=identity;candidate.format_version=32;candidate.state_codec=true;candidate.output_lineage.clear();
        candidate.partitioning={NativePartitionScope::RowLocal,{}};
        candidate.topn=NativeTopNContract{NativeTopNRole::Local,4,0,{{0,true,false}}};
        check_fragment_size(candidate);
        auto top_task=task;top_task.native_fragment=make_native_region_base({{{1,candidate,{{1,0,1,{}}}}},{{0,1}}},candidate.sources)->fragment();
        TaskInput empty;empty.empty=true;top_task.inputs={empty};top_task.input_ports={{1,{0}}};
        sparse_roundtrip(top_task);
        const auto wire=encode_task_spec(top_task);
        require(native_task_validation_class(*top_task.native_fragment)==42,
            "codec TopN lost its Task gate");
        require(encode_task_spec(decode_task_spec(wire))==wire &&
            encode_task_spec(protobuf::from_wire(protobuf::to_wire(top_task)))==wire,"codec TopN roundtrip changed fields");
        auto old=wire;old.replace(0,std::string("LEMO_TASK 3").size(),"LEMO_TASK 0");
        rejects([&]{(void)decode_task_spec(old);});
        auto wrong=candidate;wrong.state_codec=false;rejects([&]{validate_native_task_fragment(wrong);});
        wrong=candidate;wrong.topn->role=NativeTopNRole::Global;rejects([&]{validate_native_task_fragment(wrong);});
        wrong=candidate;wrong.topn->offset=1;rejects([&]{validate_native_task_fragment(wrong);});
    }
    for (const bool codec : {false,true}) {
        auto generator=identity; generator.format_version=codec?42:41;
        generator.output_lineage.clear(); generator.generators=true; generator.state_codec=codec;
        generator.partitioning={NativePartitionScope::RowLocal,{}};
        auto selected=task; selected.native_fragment=generator;
        TaskInput empty;empty.empty=true;selected.inputs={empty};selected.input_ports={{generator.sources.front().port,{0}}};
        const auto version=codec?52u:51u;sparse_roundtrip(selected);
        const auto wire=encode_task_spec(selected);
        require(native_task_validation_class(generator)==version && !task_protocol_compatible(selected, lemo::current_task_protocol + 1),"partitioned Generator capability gate");
        require(encode_task_spec(decode_task_spec(wire))==wire &&
            encode_task_spec(protobuf::from_wire(protobuf::to_wire(selected)))==wire,"partitioned Generator roundtrip");
        auto old=wire;const auto prefix=std::string("LEMO_TASK 3");
        old.replace(0,prefix.size(),"LEMO_TASK 0");rejects([&]{(void)decode_task_spec(old);});
        auto wrong=generator;wrong.generators=false;rejects([&]{validate_native_task_fragment(wrong);});
        wrong=generator;wrong.partitioning.scope=NativePartitionScope::Single;rejects([&]{validate_native_task_fragment(wrong);});
        wrong=generator;wrong.state_codec=!codec;rejects([&]{validate_native_task_fragment(wrong);});
        wrong=generator;wrong.format_version=16;rejects([&]{validate_native_task_fragment(wrong);});
    }
    for (const bool codec : {false,true}) {
        auto local=identity; local.format_version=codec?40:39; local.state_codec=codec;
        local.output_lineage.clear(); local.partitioning={NativePartitionScope::RowLocal,{}};
        auto selected=task; selected.native_fragment=local;
        TaskInput empty; empty.empty=true; selected.inputs={empty}; selected.input_ports={{local.sources.front().port,{0}}};
        const auto version=codec?50u:49u; sparse_roundtrip(selected);
        const auto wire=encode_task_spec(selected);
        require(native_task_validation_class(local)==version && !task_protocol_compatible(selected, lemo::current_task_protocol + 1),"local pipeline version gate");
        require(encode_task_spec(decode_task_spec(wire))==wire &&
            encode_task_spec(protobuf::from_wire(protobuf::to_wire(selected)))==wire,"local pipeline roundtrip");
        auto old=wire; const auto prefix=std::string("LEMO_TASK 3");
        old.replace(0,prefix.size(),"LEMO_TASK 0"); rejects([&]{(void)decode_task_spec(old);});
        auto wrong=local; wrong.partitioning.scope=NativePartitionScope::Single; rejects([&]{validate_native_task_fragment(wrong);});
        wrong=local; wrong.state_codec=!codec; rejects([&]{validate_native_task_fragment(wrong);});
        wrong=local; wrong.subqueries=true; rejects([&]{validate_native_task_fragment(wrong);});
        wrong=local; wrong.sources.push_back(local.sources.front()); wrong.sources.back().port=2;
        rejects([&]{validate_native_task_fragment(wrong);});
        auto zero=local;zero.format_version=67;selected.native_fragment=zero;
        require(native_task_validation_class(zero)==83 && !task_protocol_compatible(selected, lemo::current_task_protocol + 1),
            "zero-bound local pipeline admitted an old Worker");
        sparse_roundtrip(selected);
        auto region=make_native_region_base({{{1,zero,{{zero.sources.front().port,0,zero.sources.front().port,{}}}}},{{0,1}}},zero.sources)->fragment();
        selected.native_fragment=region;sparse_roundtrip(selected);
        selected.computation_base=make_task_computation_base(region);selected.native_fragment.reset();
        sparse_roundtrip(selected);
    }
    for(const bool codec:{false,true}) {
        // Protocol metadata only: native restore separately authenticates
        // the opaque Sort graph and direct bound-slot mapping.
        auto sorted=identity;sorted.format_version=66;sorted.state_codec=codec;
        const auto port=sorted.sources.front().port,field=sorted.sources.front().schema.front().id;
        sorted.partitioning={NativePartitionScope::RowLocal,{}};
        sorted.output_lineage={{sorted.output_schema.front().id,{port,field}}};
        const auto fragment_wire=encode_native_task_fragment(sorted);
        require(native_task_validation_class(sorted)==82 && same_native_task_fragment(sorted,
            decode_native_task_fragment(fragment_wire)),"local Sort lineage flags/text roundtrip");
        check_fragment_size(sorted);
        auto selected=task;selected.native_fragment=sorted;
        TaskInput empty;empty.empty=true;selected.inputs={empty};selected.input_ports={{port,{0}}};
        require(required_task_protocol(selected)==lemo::current_task_protocol && !task_protocol_compatible(selected, lemo::current_task_protocol + 1) &&
            task_protocol_compatible(selected, lemo::current_task_protocol),"local Sort lineage admitted Worker81");
        sparse_roundtrip(selected);
        auto region=make_native_region_base({{{1,sorted,{{port,0,port,{}}}}},{{0,1}}},sorted.sources)->fragment();
        require(native_task_validation_class(region)==82,"region hid local Sort lineage capability");
        const auto parsed_region=decode_native_region(region);
        require(parsed_region.nodes.size()==1 && same_native_task_fragment(parsed_region.nodes.front().fragment,sorted),
            "raw region text parser lost the format66 leaf");
        const auto decoded_region=decode_native_task_fragment(encode_native_task_fragment(region));
        require(same_native_task_fragment(region,decoded_region) &&
            decode_native_region(decoded_region).nodes.front().fragment.format_version==66,
            "region envelope roundtrip bypassed or changed the raw format66 leaf parser");
        for(const auto forbidden:{65u,67u,26u,43u,44u,47u,48u}) {
            auto bad_region=region;
            const std::string leaf_header="native_fragment 66 ";
            const auto at=bad_region.payload.find(leaf_header);
            require(at!=std::string::npos,"format66 region fixture lost its encoded leaf header");
            bad_region.payload.replace(at,leaf_header.size(),"native_fragment "+std::to_string(forbidden)+" ");
            rejects([&]{(void)decode_native_region(bad_region);});
        }
        auto retired_region=region;
        retired_region.payload.replace(0,std::string("LEMO_REGION 3").size(),"LEMO_REGION 4");
        rejects([&]{(void)decode_native_region(retired_region);});
        selected.native_fragment=region;sparse_roundtrip(selected);
        auto result_selected=selected;result_selected.result_port=result_selected.output_ports.front().port;
        const auto result_wire=encode_task_spec(result_selected);
        const auto result_decoded=decode_task_spec(result_wire);
        require(result_decoded.result_port==result_selected.result_port && required_task_protocol(result_decoded)==lemo::current_task_protocol &&
            same_native_task_fragment(*result_decoded.native_fragment,region) &&
            encode_task_spec(result_decoded)==result_wire,
            "result wrapper lost its raw decoded format66 region or capability");
        auto old=encode_task_spec(selected);
        old.replace(0,std::string("LEMO_TASK 3").size(),"LEMO_TASK 0");
        rejects([&]{decode_task_spec(old);});
        auto wrong=sorted;wrong.format_version=65;rejects([&]{validate_native_task_fragment(wrong);});
        wrong=sorted;wrong.output_lineage.clear();rejects([&]{validate_native_task_fragment(wrong);});
        wrong=sorted;wrong.partitioning.scope=NativePartitionScope::Single;rejects([&]{validate_native_task_fragment(wrong);});
        wrong=sorted;wrong.partitioning.keys={{port,field}};rejects([&]{validate_native_task_fragment(wrong);});
        wrong=sorted;wrong.sources.push_back(sorted.sources.front());wrong.sources.back().port=port+1;
        rejects([&]{validate_native_task_fragment(wrong);});
        wrong=sorted;wrong.output_lineage.front().source.port=port+1;rejects([&]{validate_native_task_fragment(wrong);});
        wrong=sorted;wrong.output_lineage.front().source.field=UINT32_MAX;rejects([&]{validate_native_task_fragment(wrong);});
        wrong=sorted;wrong.output_lineage.push_back(wrong.output_lineage.front());rejects([&]{validate_native_task_fragment(wrong);});
        wrong=sorted;wrong.window=true;rejects([&]{validate_native_task_fragment(wrong);});
        wrong=sorted;wrong.partitioning.probe_port=port;rejects([&]{validate_native_task_fragment(wrong);});
        // Existing local pipelines must not acquire lineage by a label change.
        wrong=sorted;wrong.format_version=codec?40:39;rejects([&]{validate_native_task_fragment(wrong);});
    }
    for(const bool codec:{false,true}) {
        auto subquery=identity;subquery.format_version=codec?38:37;subquery.output_lineage.clear();
        subquery.subqueries=true;subquery.state_codec=codec;
        auto build=subquery.sources.front();build.port=2;build.identity+="-subquery-build";subquery.sources.push_back(build);
        subquery.partitioning={NativePartitionScope::MapPipeline,{}};
        subquery.partitioning.probe_port=subquery.sources.front().port;subquery.partitioning.build_ports={2};
        auto selected_task=task;selected_task.native_fragment=subquery;
        TaskInput empty;empty.empty=true;selected_task.inputs={empty,empty};
        selected_task.input_ports={{subquery.sources.front().port,{0}},{2,{1}}};
        const auto version=codec?48u:47u;const auto wire=encode_task_spec(selected_task);
        require(native_task_validation_class(subquery)==version && !task_protocol_compatible(selected_task, lemo::current_task_protocol + 1),"partitioned subquery lost its capability gate");
        require(encode_task_spec(decode_task_spec(wire))==wire &&
            encode_task_spec(protobuf::from_wire(protobuf::to_wire(selected_task)))==wire,"partitioned subquery protocol roundtrip");
        auto old=wire;const auto prefix=std::string("LEMO_TASK 3");
        old.replace(0,prefix.size(),"LEMO_TASK 0");rejects([&]{(void)decode_task_spec(old);});
        auto wrong=subquery;wrong.format_version=22;rejects([&]{validate_native_task_fragment(wrong);});
        wrong=subquery;wrong.join_keys=true;rejects([&]{validate_native_task_fragment(wrong);});
        wrong=subquery;wrong.partitioning.probe_port=2;rejects([&]{validate_native_task_fragment(wrong);});
        wrong=subquery;wrong.state_codec=!codec;rejects([&]{validate_native_task_fragment(wrong);});
        auto region=make_native_region_base({{{1,subquery,{{subquery.sources.front().port,0,subquery.sources.front().port,{}},{2,0,2,{}}}}},{{0,1}}},subquery.sources)->fragment();
        require(native_task_validation_class(region)==version && decode_native_region(region).nodes.front().fragment.format_version==subquery.format_version,
            "region hid partitioned subquery capability");
    }
    for(const bool codec:{false,true}) {
        auto join=identity;join.format_version=codec?35:34;join.output_lineage.clear();join.state_codec=codec;
        auto right=join.sources.front();right.port=2;right.identity+="-right";join.sources.push_back(right);
        join.partitioning={NativePartitionScope::PartitionedNestedLoopJoin,{}};
        join.partitioning.broadcast=NativeBroadcastJoin{2,join.sources.front().port};
        join.any_join=true;
        const auto wire=encode_native_task_fragment(join);
        require(encode_native_task_fragment(decode_native_task_fragment(wire))==wire,"nested-loop extended protocol roundtrip");
        auto region=make_native_region_base({{{1,join,{{join.sources.front().port,0,join.sources.front().port,{}},{2,0,2,{}}}}},{{0,1}}},join.sources)->fragment();
        require(native_task_validation_class(region)==(codec?45u:44u),"region hid extended nested-loop capability");
        require(decode_native_region(region).nodes.front().fragment.format_version==join.format_version,"region rejected an extended nested-loop leaf");
        auto pairs=join;pairs.format_version=53;pairs.partition_pairs=true;
        const auto pair_wire=encode_native_task_fragment(pairs);
        require(same_native_task_fragment(decode_native_task_fragment(pair_wire),pairs) && native_task_validation_class(pairs)==64,
            "Cartesian format/Task capability roundtrip");
        auto pair_task=task;pair_task.native_fragment=pairs;
        TaskInput empty_pair;empty_pair.empty=true;pair_task.inputs={empty_pair,empty_pair};
        pair_task.input_ports={{pairs.sources.front().port,{0}},{2,{1}}};
        sparse_roundtrip(pair_task);
        auto downgrade=encode_task_spec(pair_task);
        downgrade.replace(0,std::string("LEMO_TASK 3").size(),"LEMO_TASK 0");
        rejects([&]{(void)decode_task_spec(downgrade);});
        auto pair_region=make_native_region_base({{{1,pairs,{{pairs.sources.front().port,0,pairs.sources.front().port,{}},{2,0,2,{}}}}},{{0,1}}},pairs.sources)->fragment();
        require(native_task_validation_class(pair_region)==64,"region hid Cartesian capability");
        auto invalid_pairs=pairs;invalid_pairs.partition_pairs=false;rejects([&]{validate_native_task_fragment(invalid_pairs);});
        invalid_pairs=pairs;invalid_pairs.format_version=34;rejects([&]{validate_native_task_fragment(invalid_pairs);});
        auto wrong=join;wrong.partitioning.broadcast->probe_port=2;rejects([&]{validate_native_task_fragment(wrong);});
        wrong=join;wrong.format_version=20;rejects([&]{validate_native_task_fragment(wrong);});
    }
    {
        auto selection=identity;selection.format_version=36;selection.output_lineage.clear();
        selection.composition=true;selection.state_codec=false;
        const auto port=selection.sources.front().port;
        selection.partitioning={NativePartitionScope::HashDistinct,{{port,selection.sources.front().schema.front().id}}};
        auto selected_task=task;selected_task.native_fragment=selection;
        TaskInput empty;empty.empty=true;selected_task.inputs={empty};selected_task.input_ports={{port,{0}}};
        const auto wire=encode_task_spec(selected_task);
        require(native_task_validation_class(selection)==46 && !task_protocol_compatible(selected_task, lemo::current_task_protocol + 1),"DISTINCT ON lost Task gate");
        require(encode_task_spec(decode_task_spec(wire))==wire &&
            encode_task_spec(protobuf::from_wire(protobuf::to_wire(selected_task)))==wire,"DISTINCT ON protocol roundtrip");
        auto old=wire;old.replace(0,std::string("LEMO_TASK 3").size(),"LEMO_TASK 0");rejects([&]{(void)decode_task_spec(old);});
        auto wrong=selection;wrong.partitioning.keys.clear();rejects([&]{validate_native_task_fragment(wrong);});
        wrong=selection;wrong.composition=false;rejects([&]{validate_native_task_fragment(wrong);});
    }
    for(bool codec:{false,true})for(auto role:{NativeRankRole::Local,NativeRankRole::Count,NativeRankRole::Prefix,NativeRankRole::Apply}) {
        auto ranked=identity;ranked.format_version=codec?48:47;ranked.state_codec=codec;ranked.output_lineage.clear();
        const auto metadata=[](uint32_t width){StorageSchema schema;for(uint32_t i=1;i<=width;++i)schema.push_back({i,"rank_meta_"+std::to_string(i),{},false});return schema;};
        StorageSchema data{{1,"value",{},true}};
        for(uint32_t i=0;i<4;++i)data.push_back({i+2,"rank_helper_"+std::to_string(i),{},false});
        const bool local=role==NativeRankRole::Local,prefix=role==NativeRankRole::Prefix,apply=role==NativeRankRole::Apply;
        ranked.rank=NativeRankContract{role,ranked.sources[0].port,0,1,{}, {},{{NativeRankKind::RowNumber,0}}};
        ranked.sources[0].schema=prefix?metadata(3):local?StorageSchema{data[0]}:data;
        ranked.output_schema=prefix?metadata(4):role==NativeRankRole::Count?metadata(3):data;
        if(apply) {
            ranked.sources.push_back({2,"rank-metadata",metadata(4)});ranked.rank->metadata_port=2;
            ranked.output_schema={data[0],{2,"rank",{},true}};
        }
        ranked.window=local || prefix;ranked.window_frames=prefix;
        ranked.partitioning={prefix?NativePartitionScope::Single:apply?NativePartitionScope::MapPipeline:NativePartitionScope::RowLocal,{}};
        if(apply){ranked.partitioning.probe_port=ranked.rank->data_port;ranked.partitioning.build_ports={2};}
        auto selected=task;selected.native_fragment=ranked;selected.inputs.clear();selected.input_ports.clear();selected.table_output.reset();
        for(const auto &source:ranked.sources){TaskInput empty;empty.empty=true;const auto i=uint32_t(selected.inputs.size());selected.inputs.push_back(empty);selected.input_ports.push_back({source.port,{i}});}
        for(bool sparse:{false,true}) {
            selected.sparse_shuffle=sparse;const auto wire=encode_task_spec(selected);const auto version=codec?59u:58u;
            require(required_task_protocol(selected)==lemo::current_task_protocol && !task_protocol_compatible(selected, lemo::current_task_protocol + 1),"GlobalRank capability lost under sparse wrapper");
            require(encode_task_spec(decode_task_spec(wire))==wire && encode_task_spec(protobuf::from_wire(protobuf::to_wire(selected)))==wire && encode_task_spec(make_task_spec_snapshot(selected))==wire,"GlobalRank roundtrip changed capability/formula");
            auto downgraded=wire;downgraded.replace(0,std::string("LEMO_TASK 3").size(),"LEMO_TASK 0");rejects([&]{(void)decode_task_spec(downgraded);});
        }
        check_fragment_size(ranked);
        auto wrong=ranked;wrong.rank.reset();rejects([&]{validate_native_task_fragment(wrong);});
        wrong=ranked;wrong.rank->functions[0].kind=NativeRankKind::Ntile;rejects([&]{validate_native_task_fragment(wrong);});
    }
    for(bool hashed:{false,true}) {
        auto scan=identity;scan.format_version=49;scan.state_codec=true;scan.window=true;
        scan.window_frames=true;scan.window_values=true;scan.output_lineage.clear();
        scan.partitioning={hashed?NativePartitionScope::HashWindow:NativePartitionScope::Single,{}};
        if(hashed)scan.partitioning.keys={{scan.sources[0].port,scan.sources[0].schema[0].id}};
        auto selected=task;selected.native_fragment=scan;selected.inputs.clear();selected.input_ports.clear();selected.table_output.reset();
        TaskInput empty;empty.empty=true;selected.inputs={empty};selected.input_ports={{scan.sources[0].port,{0}}};
        for(bool sparse:{false,true}) {
            selected.sparse_shuffle=sparse;const auto wire=encode_task_spec(selected);
            require(required_task_protocol(selected)==lemo::current_task_protocol && !task_protocol_compatible(selected, lemo::current_task_protocol + 1),"state Window lost Task gate");
            require(encode_task_spec(decode_task_spec(wire))==wire && encode_task_spec(protobuf::from_wire(protobuf::to_wire(selected)))==wire &&
                encode_task_spec(make_task_spec_snapshot(selected))==wire,"state Window protocol roundtrip");
            auto old=wire;old.replace(0,std::string("LEMO_TASK 3").size(),"LEMO_TASK 0");rejects([&]{(void)decode_task_spec(old);});
        }
        auto wrong=scan;wrong.state_codec=false;rejects([&]{validate_native_task_fragment(wrong);});
        wrong=scan;wrong.partitioning={NativePartitionScope::RowLocal,{}};rejects([&]{validate_native_task_fragment(wrong);});
    }
    for(const bool codec:{false,true})for(const auto role:{NativeOffsetRole::Count,NativeOffsetRole::Prefix,NativeOffsetRole::Apply}) {
        auto offset=identity;offset.format_version=codec?44:43;offset.output_lineage.clear();offset.state_codec=codec;
        const auto port=offset.sources[0].port;
        const StorageSchema metadata{{1,"partition",{},false},{2,"skip",{},false}};
        offset.partitioning={role==NativeOffsetRole::Count?NativePartitionScope::RowLocal:
            role==NativeOffsetRole::Prefix?NativePartitionScope::Single:NativePartitionScope::MapPipeline,{}};
        offset.offset=NativeOffsetContract{role,4,port,0,{},{}};
        if(role==NativeOffsetRole::Prefix){offset.sources[0].schema=metadata;offset.window=true;}
        if(role!=NativeOffsetRole::Apply)offset.output_schema=metadata;
        else {
            offset.sources.push_back({2,"offset-metadata",metadata});offset.offset->metadata_port=2;
            offset.offset->keys={{0,false,false}};offset.offset->key_types={"duckdb-v2.0.0:BIGINT"};
            offset.partitioning.probe_port=port;offset.partitioning.build_ports={2};
        }
        auto selected=task;selected.native_fragment=offset;selected.inputs.clear();selected.input_ports.clear();
        selected.output_ports={{0,OutputLayout::Single,1,0,0}};selected.table_output.reset();
        for(const auto &source:offset.sources){TaskInput empty;empty.empty=true;
            const auto index=static_cast<uint32_t>(selected.inputs.size());selected.inputs.push_back(empty);selected.input_ports.push_back({source.port,{index}});}
        check_fragment_size(offset);sparse_roundtrip(selected);
        const auto wire=encode_task_spec(selected);const auto version=codec?54u:53u;
        require(native_task_validation_class(offset)==version && !task_protocol_compatible(selected, lemo::current_task_protocol + 1),"Offset old Worker gate");
        require(encode_task_spec(decode_task_spec(wire))==wire &&
            encode_task_spec(protobuf::from_wire(protobuf::to_wire(selected)))==wire,"Offset text/protobuf roundtrip");
        auto old=wire;const auto prefix=std::string("LEMO_TASK 3");old.replace(0,prefix.size(),"LEMO_TASK 0");
        rejects([&]{(void)decode_task_spec(old);});
        auto wrong=offset;wrong.offset.reset();rejects([&]{validate_native_task_fragment(wrong);});
        wrong=offset;wrong.state_codec=!codec;rejects([&]{validate_native_task_fragment(wrong);});
        wrong=offset;wrong.partitioning.scope=NativePartitionScope::HashJoin;rejects([&]{validate_native_task_fragment(wrong);});
        rejects([&]{(void)make_native_region_base({{{1,offset,{{port,0,port,{}}}}},{{0,1}}},offset.sources)->fragment();});
    }
    {
        auto sorted=identity;sorted.format_version=45;sorted.output_lineage.clear();sorted.state_codec=false;
        sorted.partitioning={NativePartitionScope::RangeSort,{}};const auto port=sorted.sources[0].port;
        auto field=sorted.sources[0].schema[0];field.type={};
        auto bucket=field;bucket.id=field.id+1;bucket.name="bucket";bucket.nullable=false;
        sorted.sources[0].schema={field,bucket};sorted.output_schema={field};
        sorted.range=NativeRangeContract{NativeRangeRole::Sort,3,port,0,1,{{0,false,false}},"duckdb-v2.0.0:BIGINT",{{0,false,false}}};
        auto selected=task;selected.native_fragment=sorted;TaskInput empty;empty.empty=true;
        selected.inputs={empty};selected.input_ports={{port,{0}}};selected.output_ports={{0,OutputLayout::Single,1,0,0}};
        selected.table_output.reset();check_fragment_size(sorted);sparse_roundtrip(selected);
        const auto wire=encode_task_spec(selected);
        require(native_task_validation_class(sorted)==55 && !task_protocol_compatible(selected, lemo::current_task_protocol + 1),"Range output proof old Worker gate");
        require(encode_task_spec(decode_task_spec(wire))==wire &&
            encode_task_spec(protobuf::from_wire(protobuf::to_wire(selected)))==wire,"Range output proof text/protobuf roundtrip");
        auto wrong=sorted;wrong.format_version=33;rejects([&]{validate_native_task_fragment(wrong);});
        wrong=sorted;wrong.range->output_keys.clear();rejects([&]{validate_native_task_fragment(wrong);});
        wrong=sorted;wrong.range->output_keys[0].column_index=1;rejects([&]{validate_native_task_fragment(wrong);});
        selected.native_fragment=make_native_region_base({{{1,sorted,{{port,0,port,{}}}}},{{0,1}}},sorted.sources)->fragment();
        const auto nested=encode_task_spec(selected);
        require(encode_task_spec(decode_task_spec(nested))==nested && required_task_protocol(selected)==lemo::current_task_protocol,"Range output proof region contract");
    }
    {
        auto summary=identity;summary.format_version=33;summary.output_lineage.clear();summary.state_codec=false;
        summary.partitioning={NativePartitionScope::RangePartialBounds,{}};
        const auto port=summary.sources.front().port;
        auto low=summary.sources.front().schema.front();low.id=1;low.name="low";low.nullable=true;
        auto high=low;high.id=2;high.name="high";summary.output_schema={low,high};
        summary.range=NativeRangeContract{NativeRangeRole::LocalBounds,3,port,0,0,{{0,false,true}},"duckdb-v2.0.0:BIGINT"};
        auto sample_task=task;sample_task.native_fragment=summary;
        TaskInput empty;empty.empty=true;sample_task.inputs={empty};sample_task.input_ports={{port,{0}}};
        sparse_roundtrip(sample_task);
        const auto wire=encode_task_spec(sample_task);
        require(native_task_validation_class(summary)==43 && !task_protocol_compatible(sample_task, lemo::current_task_protocol + 1),"local extrema lost Task gate");
        require(encode_task_spec(decode_task_spec(wire))==wire &&
            encode_task_spec(protobuf::from_wire(protobuf::to_wire(sample_task)))==wire,"local extrema protocol roundtrip");
        auto old=wire;old.replace(0,std::string("LEMO_TASK 3").size(),"LEMO_TASK 0");rejects([&]{(void)decode_task_spec(old);});
        auto wrong=summary;wrong.range->role=NativeRangeRole::MergedBounds;
        rejects([&]{validate_native_task_fragment(wrong);});
        auto codec=summary;codec.format_version=33;codec.state_codec=true;
        codec.sources.front().schema.front().type={StorageTypeId::Blob};
        for(auto &column:codec.output_schema)column.type={StorageTypeId::Blob};
        sample_task.native_fragment=codec;
        const auto typed=encode_task_spec(sample_task);
        require(encode_task_spec(decode_task_spec(typed))==typed &&
            encode_task_spec(protobuf::from_wire(protobuf::to_wire(sample_task)))==typed,"typed Range protocol roundtrip");
        codec.format_version=19;rejects([&]{validate_native_task_fragment(codec);});
        auto sampled=summary;sampled.format_version=52;sampled.range->sampled=true;
        sampled.output_schema[0].type={StorageTypeId::Blob};sampled.output_schema[0].name="sample";
        sampled.output_schema[1].type={StorageTypeId::Double};sampled.output_schema[1].name="weight";
        sample_task.native_fragment=sampled;
        require(native_task_validation_class(sampled)==63 && !task_protocol_compatible(sample_task, lemo::current_task_protocol + 1),
            "sampled Range accepted old Worker");
        const auto sampled_wire=encode_task_spec(sample_task);
        require(encode_task_spec(decode_task_spec(sampled_wire))==sampled_wire &&
            encode_task_spec(protobuf::from_wire(protobuf::to_wire(sample_task)))==sampled_wire,
            "sampled Range text/protobuf roundtrip");
        sparse_roundtrip(sample_task);
        auto large=sampled;large.payload.assign(2*1024*1024,'x');
        sample_task.native_fragment=large;
        const auto large_wire=encode_task_spec(sample_task);
        require(encode_task_spec(decode_task_spec(large_wire))==large_wire &&
            encode_task_spec(protobuf::from_wire(protobuf::to_wire(sample_task)))==large_wire,
            "2 MiB sampled Range text/protobuf budget");
        require(decode_native_task_fragment(encode_native_task_fragment(large)).payload==large.payload,
            "2 MiB sampled Range native envelope");
        auto over=large;over.payload.push_back('x');rejects([&]{validate_native_task_fragment(over);});
        auto over_wire=protobuf::to_wire(sample_task);over_wire.mutable_native_fragment()->set_payload(over.payload);
        rejects([&]{(void)protobuf::from_wire(over_wire);});
        auto legacy=summary;legacy.payload.assign(1024*1024+1,'x');
        rejects([&]{validate_native_task_fragment(legacy);});
        sample_task.native_fragment=sampled;
        auto downgrade=sampled_wire;downgrade.replace(0,std::string("LEMO_TASK 3").size(),"LEMO_TASK 0");
        rejects([&]{(void)decode_task_spec(downgrade);});
        auto missing=sampled;missing.range->sampled=false;rejects([&]{validate_native_task_fragment(missing);});
        missing=sampled;missing.format_version=33;rejects([&]{validate_native_task_fragment(missing);});

    }
    {
        auto groups=identity;groups.format_version=46;groups.state_codec=false;groups.output_lineage.clear();
        groups.partitioning={NativePartitionScope::PartialGroups,{}};
        check_fragment_size(groups);
        auto grouped_task=task;grouped_task.native_fragment=make_native_region_base({{{1,groups,{{1,0,1,{}}}}},{{0,1}}},groups.sources)->fragment();
        TaskInput empty;empty.empty=true;grouped_task.inputs={empty};grouped_task.input_ports={{1,{0}}};
        sparse_roundtrip(grouped_task);
        const auto wire=encode_task_spec(grouped_task);
        require(native_task_validation_class(*grouped_task.native_fragment)==56,
            "local groups lost its old Worker gate");
        require(encode_task_spec(decode_task_spec(wire))==wire &&
            encode_task_spec(protobuf::from_wire(protobuf::to_wire(grouped_task)))==wire,"local groups roundtrip changed fields");
        auto nested_groups = groups;
        StorageType group_type{StorageTypeId::InternalStruct};
        group_type.child_names = {"key"}; group_type.children = {{StorageTypeId::BigInt}};
        nested_groups.sources[0].schema[0].type = group_type;
        nested_groups.output_schema[0].type = group_type;
        const auto nested_region = make_native_region_base({{{1,nested_groups,{{1,0,1,{}}}}},{{0,1}}},nested_groups.sources)->fragment();
        require(native_task_validation_class(nested_region)==56,
            "nested storage masked the region leaf capability");
        auto old=wire;old.replace(0,std::string("LEMO_TASK 3").size(),"LEMO_TASK 0");
        rejects([&]{(void)decode_task_spec(old);});
        auto wrong=groups;wrong.state_codec=true;rejects([&]{validate_native_task_fragment(wrong);});
        wrong=groups;wrong.format_version=2;rejects([&]{validate_native_task_fragment(wrong);});
        wrong=groups;wrong.partitioning.keys={{1,groups.sources.front().schema.front().id}};
        rejects([&]{validate_native_task_fragment(wrong);});
    }
    {
        auto set=identity;set.format_version=30;set.composition=true;set.set_operations=true;
        set.output_lineage.clear();set.state_codec=false;
        auto right=set.sources.front();right.port=2;right.identity="set-right";set.sources.push_back(right);
        set.partitioning={NativePartitionScope::HashSet,{{set.sources[0].port,set.sources[0].schema.front().id},
            {set.sources[1].port,set.sources[1].schema.front().id}}};
        check_fragment_size(set);
        auto set_task=task;set_task.native_fragment=make_native_region_base({{{1,set,{{1,0,1,{}},{2,0,2,{}}}}},{{0,1}}},set.sources)->fragment();
        TaskInput empty;empty.empty=true;set_task.inputs={empty,empty};set_task.input_ports={{1,{0}},{2,{1}}};
        const auto wire=encode_task_spec(set_task);
        require(native_task_validation_class(*set_task.native_fragment)==40,"HashSet lost its Task computation protocol");
        require(encode_task_spec(decode_task_spec(wire))==wire &&
            encode_task_spec(protobuf::from_wire(protobuf::to_wire(set_task)))==wire,"HashSet text/protobuf roundtrip changed fields");
        auto downgraded=wire;downgraded.replace(0,std::string("LEMO_TASK 3").size(),"LEMO_TASK 0");
        rejects([&]{(void)decode_task_spec(downgraded);});
        auto legacy=set;legacy.format_version=11;rejects([&]{validate_native_task_fragment(legacy);});
        auto missing=set;missing.partitioning.keys.pop_back();rejects([&]{validate_native_task_fragment(missing);});
        missing=set;missing.partitioning.keys[1].port=1;rejects([&]{validate_native_task_fragment(missing);});
        missing=set;missing.set_operations=false;rejects([&]{validate_native_task_fragment(missing);});
    }

    NativeTaskRegion graph;
    graph.nodes.push_back({1,seed,{}});
    graph.nodes.push_back({2,identity,{{identity.sources.front().port,1,0,{}}}});
    NativeTaskRegion leaf; leaf.nodes.push_back({1,seed,{}});leaf.outputs={{0,1}};
    require(decode_native_region(make_native_region_base(leaf,{})->fragment()).nodes.size() == 1,
        "single-computation Union task variant was rejected");
    rejects([&]{(void)make_native_region_base(graph,{});});
    auto explicit_graph=graph;
    explicit_graph.outputs={{0,static_cast<uint32_t>(graph.nodes.size())}};
    const auto explicit_region=make_native_region_base(explicit_graph,{})->fragment();
    {
        const auto encoded = encode_native_task_fragment(explicit_region);
        std::ostringstream payload;
        payload << wire_quoted_hex(explicit_region.payload);
        const auto start = encoded.find(payload.str());
        require(start != std::string::npos, "Region payload absent from encoded fragment");
        auto escaped = encoded;
        escaped.insert(start + 1, 1, '\\');
        escaped.insert(start + payload.str().size() - 1, 1, '\\');
        require(encode_native_task_fragment(decode_native_task_fragment(escaped)) == encoded,
            "escaped hex digit changed the canonical fragment");
        auto missing_quote = encoded.substr(0, start + payload.str().size() - 1);
        rejects([&] { (void)decode_native_task_fragment(missing_quote); });
        auto escaped_nul = explicit_region;
        escaped_nul.payload.insert(escaped_nul.payload.find('"') + 1, "\\\0", 2);
        rejects([&] { (void)decode_native_region(escaped_nul); });
        for (const char invalid : {'A', 'g', '\0'}) {
            auto bad = encoded;
            bad[start + 1] = invalid;
            rejects([&] { (void)decode_native_task_fragment(bad); });
        }
        auto odd = encoded;
        odd.erase(start + 1, 1);
        rejects([&] { (void)decode_native_task_fragment(odd); });
        auto truncated = explicit_region;
        truncated.payload.resize(truncated.payload.find('"') + 1);
        truncated.payload.push_back('\\');
        rejects([&] { (void)decode_native_region(truncated); });
    }
    {
        const auto with_metrics = add_transport_metrics(explicit_region);
        auto wire = protobuf::definition_to_wire(*make_task_computation_base(with_metrics));
        require(protobuf::definition_from_wire(wire)->metrics() == task_metrics_bindings(with_metrics),
            "checked Region lost its metric definition");
        wire.mutable_metrics(0)->mutable_definition()->set_identity("invalid");
        rejects([&] { (void)protobuf::definition_from_wire(wire); });
    }
    // A checked Range definition must retain the exact verified Region and its
    // ordered children, including embedded NULs in binary partition bounds.
    {
        NativeRangeSampleSpec sample;
        sample.sample_size = 3;
        sample.keys = {{0, true, false}};
        NativeRangeMapSpec map;
        map.buckets = 2;
        map.keys = sample.keys;
        map.bounds = {std::string("a\0b", 3)};
        check_range_sample_base(explicit_region, sample, true);
        check_range_sample_base(add_transport_metrics(explicit_region), sample, true);
        rejects([&] { make_native_range_sample_base(make_task_computation_base(explicit_region), sample, false); });
        check_range_map_base(explicit_region, map, true);
        check_range_map_base(add_transport_metrics(explicit_region), map, true);
        rejects([&] { make_native_range_map_base(make_task_computation_base(explicit_region), map, false); });
        for (bool route : {false, true}) {
            const auto outer = route ? make_native_range_map(explicit_region, map, true) :
                make_native_range_sample(explicit_region, sample, true);
            auto wire = protobuf::definition_to_wire(*make_task_computation_base(outer));
            const auto checked = protobuf::definition_from_wire(wire);
            require(checked->encoded_fragment() == encode_native_task_fragment(outer) &&
                checked->validation_class() == native_task_validation_class(outer) &&
                checked->children().size() == 1, "Range definition changed canonical bytes or child count");
            require(native_fragment_requires_input_order(*checked) == native_fragment_requires_input_order(outer) &&
                checked->metrics() == task_metrics_bindings(outer), "checked Range analysis differs from the wire tree");
            const auto &child = *checked->children().front();
            require(child.region() && child.children().size() == 2 &&
                child.encoded_fragment() == encode_native_task_fragment(explicit_region) &&
                same_native_task_fragment(child.children()[0]->fragment(), seed) &&
                same_native_task_fragment(child.children()[1]->fragment(), identity),
                "Range definition lost ordered Region children");
            require(route ? (checked->range_map() && checked->range_map()->bounds == map.bounds) :
                (checked->range_sample() && checked->range_sample()->sample_size == 3), "Range recipe drift");
            auto bad = wire;
            bad.set_engine_version("foreign");
            rejects([&] { (void)protobuf::definition_from_wire(bad); });
            bad = wire;
            bad.add_metrics()->set_accumulator(1);
            rejects([&] { (void)protobuf::definition_from_wire(bad); });
            bad = wire;
            bad.set_payload(wire.payload() + " trailing");
            rejects([&] { (void)protobuf::definition_from_wire(bad); });
            // Whitespace is accepted by the child parser, but changing it must
            // invalidate the enclosing canonical Range definition.
            auto noncanonical = outer;
            const auto pos = noncanonical.payload.find("native_fragment 26 ");
            require(pos != std::string::npos, "missing embedded Region");
            noncanonical.payload.insert(pos + std::string("native_fragment").size(), " ");
            const auto parsed = route ? decode_native_range_map(noncanonical).input :
                decode_native_range_sample(noncanonical).input;
            require(same_native_task_fragment(parsed, explicit_region), "whitespace changed child semantics");
            rejects([&] { validate_native_task_fragment(noncanonical); });
            rejects([&] { make_task_computation_base(noncanonical); });
            bad.set_payload(noncanonical.payload);
            rejects([&] { (void)protobuf::definition_from_wire(bad); });
        }
    }
    // Exercise the aggregate marker budget across nodes, not just per fragment.
    {
        auto marked = explicit_graph;
        const auto marker = add_transport_metrics(seed).metrics.front();
        for (uint32_t i = 0; i < 64; ++i) {
            auto item = marker;
            item.binding.accumulator = 64 - i;
            item.path = {i % 32};
            marked.nodes[i / 32].fragment.metrics.push_back(std::move(item));
        }
        const auto region = make_native_region_base(marked, {});
        NativeRangeSampleSpec sample;
        sample.sample_size = 3;
        sample.keys = {{0, false, false}};
        const auto outer = make_native_range_sample(region->fragment(), sample, true);
        const auto checked = make_task_computation_base(outer);
        auto wire = protobuf::definition_to_wire(*checked);
        const auto restored = protobuf::definition_from_wire(wire);
        require(restored->metrics().size() == 64 && restored->metrics() == task_metrics_bindings(outer),
            "Range child metrics changed order");
        for (const auto &base : {region, checked, restored}) {
            const auto &expected = base->metric_expectations();
            require(expected.size() == 64, "lost nested metric receipt expectations");
            for (size_t i = 0; i < expected.size(); ++i)
                require(expected[i].accumulator == 64 - int64_t(i) && !expected[i].empty_state &&
                    expected[i].definition == marker.binding.definition.identity, "nested metric receipt expectation changed");
        }
        wire = protobuf::definition_to_wire(*region);
        auto extra = protobuf::definition_to_wire(*make_task_computation_base(add_transport_metrics(seed)));
        *wire.add_metrics() = extra.metrics(0);
        wire.mutable_metrics(0)->set_accumulator(65);
        rejects([&] { (void)protobuf::definition_from_wire(wire); });
    }
    const auto rejects_version = [&](auto action) {
        bool rejected=false;
        try {action();} catch(const std::exception &error) {
            rejected=std::string(error.what()).find("Region version")!=std::string::npos;
        }
        require(rejected,"invalid Region version was not rejected at the version check");
    };
    // Retired V0/V1/V2 tags must fail before reading a V3/V4 graph.
    for(unsigned version:{0u,1u,2u}) {
        auto invalid_region=explicit_region;
        invalid_region.payload="LEMO_REGION "+std::to_string(version)+"\n";
        rejects_version([&]{(void)decode_native_region(invalid_region);});
        rejects_version([&]{(void)make_task_computation_base(invalid_region);});
        auto valid=task;valid.native_fragment=explicit_region;
        auto proto=protobuf::to_wire(valid);
        proto.mutable_native_fragment()->set_payload(invalid_region.payload);
        rejects_version([&]{(void)protobuf::from_wire(proto);});
        auto definition=protobuf::definition_to_wire(*make_task_computation_base(explicit_region));
        definition.set_payload(invalid_region.payload);
        rejects_version([&]{(void)protobuf::definition_from_wire(definition);});
        auto text=encode_task_spec(valid);
        std::ostringstream current_payload,old_payload;
        current_payload<<wire_quoted_hex(explicit_region.payload);old_payload<<wire_quoted_hex(invalid_region.payload);
        const auto where=text.find(current_payload.str());
        require(where!=std::string::npos,"invalid_region Task fixture did not replace a payload");
        text.replace(where,current_payload.str().size(),old_payload.str());
        rejects_version([&]{(void)decode_task_spec(text);});
    }
    require(decode_native_region(explicit_region).outputs.size()==1 &&
        same_native_task_fragment(native_output_fragment(explicit_region,0),identity),
        "explicit single output changed selected leaf");
    auto region_task = task;
    region_task.native_fragment = explicit_region;
    check_fragment_size(*region_task.native_fragment);
    TaskSpecValidator validator;
    validator.validate(region_task);
    auto changed = region_task;
    changed.identity.task_id++;
    validator.validate(changed);
    // Same object address, different payload: never reuse stale validity.
    changed.native_fragment->payload += " trailing";
    rejects([&]{validator.validate(changed);});
    changed = region_task;
    changed.native_fragment->composition = true;
    rejects([&]{validator.validate(changed);});
    changed = region_task;
    changed.native_fragment->output_schema.front().name += " changed";
    rejects([&]{validator.validate(changed);});
    changed = region_task;
    changed.output_ports.front().buckets = 2;
    rejects([&]{validator.validate(changed);});
    validator.validate(region_task);
    result_port_roundtrip(region_task); // Keep the old V3 result wrapper contract.
    {
        NativeTaskRegion grouped;
        grouped.nodes={{1,seed,{}},{2,seed,{}},
            {3,identity,{{identity.sources.front().port,0,0,{}, {1,2}}}}};
        grouped.outputs={{0,3}};
        auto v4_task=region_task;
        v4_task.native_fragment=make_native_region_base(grouped,{})->fragment();
        require(decode_native_region(*v4_task.native_fragment).version==4 &&
            required_task_protocol(v4_task)==lemo::current_task_protocol && !task_protocol_compatible(v4_task, lemo::current_task_protocol + 1),
            "V4 region result fixture lost its capability gate");
        result_port_roundtrip(v4_task);
        const auto plain=encode_task_spec(v4_task);
        require(encode_task_spec(decode_task_spec(plain))==plain &&
            encode_task_spec(protobuf::from_wire(protobuf::to_wire(v4_task)))==plain &&
            encode_task_spec(make_task_spec_snapshot(v4_task))==plain,
            "V4 ordinary Task changed across text/protobuf/snapshot codecs");
        auto downgraded=plain;
        downgraded.replace(0,std::string("LEMO_TASK 3").size(),"LEMO_TASK 0");
        rejects([&]{(void)decode_task_spec(downgraded);});
        v4_task.result_port=0;
        const auto wrapped=encode_task_spec(v4_task);
        require(wrapped.rfind("LEMO_TASK 3\n",0)==0,"V4 result fixture lost the result wrapper");
        auto invalid=wrapped;
        const auto inner=invalid.find("LEMO_TASK 3");
        require(inner!=std::string::npos,"V4 result fixture lost its ordinary Task");
        invalid.replace(inner,std::string("LEMO_TASK 3").size(),"LEMO_TASK 0");
        rejects([&]{(void)decode_task_spec(invalid);});
    }
    const auto encoded = encode_task_spec(region_task);
    require(encoded.rfind("LEMO_TASK 3\n",0)==0 && required_task_protocol(region_task)==lemo::current_task_protocol,
        "region Task missing minimum capability");
    require(encode_task_spec(decode_task_spec(encoded))==encoded &&
        encode_task_spec(protobuf::from_wire(protobuf::to_wire(region_task)))==encoded,
        "region text/protobuf codec changed computation graph");
    RemoteTask region_request; region_request.spec = region_task;
    require(encode_remote_task(make_remote_task_snapshot(region_request)) ==
        encode_remote_task(decode_remote_task(encode_remote_task(region_request))),
        "local snapshot changed native region");
    auto region_base = make_task_computation_base(*region_task.native_fragment);
    region_request.spec.computation_base = region_base;
    region_request.spec.native_fragment.reset();
    const auto structured=make_native_region_base(explicit_graph,{});
    require(structured->encoded_fragment()==region_base->encoded_fragment(),"structured region changed wire contract");
    const auto rebuilt=make_native_region_base(explicit_graph,{},structured->children());
    require(rebuilt->children()==structured->children(),"region construction rebuilt checked child computations");
    auto wrong_child=explicit_graph;wrong_child.nodes.front().fragment.payload+=" changed";
    rejects([&]{(void)make_native_region_base(wrong_child,{},structured->children());});
    auto bad_edge=explicit_graph;bad_edge.nodes.back().inputs.front().node=bad_edge.nodes.size();
    rejects([&]{(void)make_native_region_base(bad_edge,{});});
    const auto parsed = region_base->region();
    require(parsed && parsed->nodes.size() == graph.nodes.size(), "immutable base lost parsed region");
    for (uint32_t partition=0; partition<128; ++partition) {
        auto binding=region_request.spec; binding.identity.task_id=partition;
        validate_task_spec(binding);
        require(binding.computation_base->region()==parsed, "Task binding replaced parsed computation");
    }
    auto bad_output=region_request.spec;bad_output.output_ports.front().port=127;
    rejects([&]{validate_task_spec(bad_output);});
    auto bad_base=*region_task.native_fragment;bad_base.payload+=" trailing";
    rejects([&]{(void)make_task_computation_base(bad_base);});
    // Result acceptance uses the admitted layout, independently of the
    // computation/input admission checks (Spark TaskResultGetter boundary).
    ResultManifest receipt{region_request.spec.identity,{}};
    for (const auto &port : region_request.spec.output_ports)
        for (uint32_t bucket=0; bucket<(partitioned_output(port.layout)?port.buckets:1); ++bucket)
            receipt.outputs.push_back({partitioned_output(port.layout)?bucket:port.partition,
                fs::path("/objects")/output_file_name(port.port,bucket),1,12,port.port});
    for (const auto &binding : {region_task,region_request.spec}) {
        validate_task_spec(binding);
        validate_result_layout(binding,receipt);
        validate_result_receipt(binding,receipt);
        const auto rejects_identity = [&](const TaskIdentity &identity) {
            auto bad = receipt;
            bad.identity = identity;
            try {
                validate_result_receipt(binding,bad);
            } catch (const std::exception &error) {
                require(std::string(error.what()) == "task protocol: result identity mismatch",
                    "receipt was rejected outside the identity check");
                return;
            }
            throw std::runtime_error("receipt accepted a mismatched task identity");
        };
        auto identity = receipt.identity;
        identity.query_id += "-other";
        rejects_identity(identity);
        identity = receipt.identity;
        ++identity.stage_id;
        rejects_identity(identity);
        identity = receipt.identity;
        ++identity.task_id;
        rejects_identity(identity);
        identity = receipt.identity;
        ++identity.attempt_id;
        rejects_identity(identity);
        auto bad=receipt;bad.outputs.clear();
        rejects([&]{validate_result_receipt(binding,bad);});
        bad=receipt;bad.outputs.push_back(bad.outputs.front());
        rejects([&]{validate_result_receipt(binding,bad);});
        bad=receipt;bad.table_output=true;
        rejects([&]{validate_result_receipt(binding,bad);});
        auto unadmitted=binding;unadmitted.output_directory.clear();
        rejects([&]{validate_task_spec(unadmitted);});
        rejects([&]{validate_result_layout(unadmitted,receipt);});
        // This boundary checks receipts only; it never admits unadmitted.
        validate_result_receipt(unadmitted,receipt);
    }
    auto partitioned_binding = region_request.spec;
    partitioned_binding.output_ports = {{0, OutputLayout::Hash, 2, 0, explicit_region.output_schema.front().id}};
    ResultManifest two_outputs{partitioned_binding.identity, {
        {0, "/objects/part-0", 1, 12}, {1, "/objects/part-1", 1, 12}}};
    validate_result_layout(partitioned_binding, two_outputs);
    auto duplicate_coordinate = two_outputs;
    duplicate_coordinate.outputs.back().partition = 0;
    rejects([&] { validate_result_receipt(partitioned_binding, duplicate_coordinate); });
    auto duplicate_path = two_outputs;
    duplicate_path.outputs.back().path = duplicate_path.outputs.front().path;
    rejects([&] { validate_result_receipt(partitioned_binding, duplicate_path); });
    const auto region_snapshot = make_remote_task_snapshot(region_request);
    require(region_snapshot.spec.computation_base == region_base &&
        encode_task_spec(region_snapshot.spec) == encoded && required_task_protocol(region_snapshot.spec) == lemo::current_task_protocol,
        "region base changed wire/capability or was expanded");
    auto downgraded = encoded; downgraded.replace(0,std::string("LEMO_TASK 3").size(),"LEMO_TASK 0");
    rejects([&]{(void)decode_task_spec(downgraded);});
    auto cyclic = explicit_graph; cyclic.nodes.back().inputs.front().node = 2;
    rejects([&]{(void)make_native_region_base(cyclic,{})->fragment();});
    auto nested = explicit_graph; nested.nodes.front().fragment = *region_task.native_fragment;
    rejects([&]{(void)make_native_region_base(nested,{})->fragment();});
    auto dangling = explicit_graph; dangling.nodes.push_back({3,seed,{}});
    rejects([&]{(void)make_native_region_base(dangling,{})->fragment();});
}


TEST(TaskProtocol, TaskRemoteAndResultWireLifecycle) {
    TaskProtocolFixture fixture("wire-lifecycle");
    const auto &root = fixture.root;
    auto &task = fixture.task;
    const auto wire=encode_task_spec(task);
    require(encode_task_spec(decode_task_spec(wire))==wire,"native task canonical roundtrip");
    require(encode_task_spec(protobuf::from_wire(protobuf::to_wire(task)))==wire,"native task protobuf roundtrip");
    // Wire identities after the retired scope must never shift.
    static_assert(static_cast<int>(NativePartitionScope::BroadcastJoin) == 8);
    static_assert(static_cast<int>(NativePartitionScope::RangeRoute) == 10);
    static_assert(static_cast<int>(NativePartitionScope::PartialWindow) == 16);
    static_assert(static_cast<int>(NativePartitionScope::HashSet) == 17);
    static_assert(static_cast<int>(NativePartitionScope::RangePartialBounds) == 18);
    static_assert(static_cast<int>(NativePartitionScope::PartialGroups) == 19);
    static_assert(lemo::wire::NATIVE_PARTITION_HASH_SET == 17);
    static_assert(lemo::wire::NATIVE_PARTITION_RANGE_ROUTE == 10);
    require(!lemo::wire::NativePartitionScopeValue_IsValid(9),"retired protobuf scope is still declared");
    auto retired_fragment = *task.native_fragment;
    retired_fragment.format_version = 18;
    rejects([&]{validate_native_task_fragment(retired_fragment);});
    check_fragment_size(*task.native_fragment);
    auto escaped_fragment = *task.native_fragment;
    escaped_fragment.output_schema.front().name = "quoted\"name\\with\nnewline";
    check_fragment_size(escaped_fragment);
    const auto fragment_wire = encode_native_task_fragment(*task.native_fragment);
    auto retired_text = fragment_wire;
    const auto format_end = retired_text.find(' ', std::string("native_fragment ").size());
    retired_text.replace(std::string("native_fragment ").size(),
        format_end - std::string("native_fragment ").size(), "18");
    rejects([&]{decode_native_task_fragment(retired_text);});
    auto retired_scope = protobuf::to_wire(task);
    retired_scope.mutable_native_fragment()->set_format_version(18);
    rejects([&]{protobuf::from_wire(retired_scope);});
    retired_scope = protobuf::to_wire(task);
    retired_scope.mutable_native_fragment()->mutable_partitioning()->set_scope(
        static_cast<lemo::wire::NativePartitionScopeValue>(9));
    rejects([&]{protobuf::from_wire(retired_scope);});
    retired_fragment = *task.native_fragment;
    retired_fragment.partitioning.scope = static_cast<NativePartitionScope>(9);
    rejects([&]{validate_native_task_fragment(retired_fragment);});
    auto composite = task;
    const auto key = task.native_fragment->output_schema.front().id;
    composite.output_ports = {{0,OutputLayout::Hash,3,0,0,{key,key}}};
    const auto tuple_wire = encode_task_spec(composite);
    require(tuple_wire.rfind("LEMO_TASK 3\n",0)==0, "composite output requires Task");
    require(tuple_wire.find("native_task ")==std::string::npos, "retired computation switch returned");
    require(encode_task_spec(decode_task_spec(tuple_wire))==tuple_wire, "composite text roundtrip");
    require(encode_task_spec(protobuf::from_wire(protobuf::to_wire(composite)))==tuple_wire, "composite protobuf roundtrip");
    auto unknown_output=protobuf::to_wire(composite);
    auto *unknown_port=unknown_output.mutable_output_ports(0);
    unknown_port->GetReflection()->MutableUnknownFields(unknown_port)->AddVarint(5,key);
    rejects([&]{(void)protobuf::from_wire(unknown_output);});
    auto single_key=composite;single_key.output_ports.front().key_fields={key};
    const auto single_wire=protobuf::to_wire(single_key);
    require(single_wire.output_ports(0).key_fields_size()==1 &&
        single_wire.output_ports(0).key_fields(0)==key,"single Hash key not carried as a list");
    const auto single_text=encode_task_spec(single_key);
    require(encode_task_spec(decode_task_spec(single_text))==single_text &&
        encode_task_spec(protobuf::from_wire(single_wire))==single_text,"single Hash key roundtrip");
    require(protobuf::to_wire(task).output_ports(0).key_fields_size()==0,"Single output carries keys");
    for(const auto &port:std::vector<TaskOutputPort>{
            {0,OutputLayout::Single,1,0,0}, {0,OutputLayout::Hash,3,0,key},
            {0,OutputLayout::Hash,3,0,0,{key,key+1}}, {0,OutputLayout::Range,3,0,key}}) {
        const auto encoded=protobuf::to_wire(port);
        require(static_cast<size_t>(encoded.key_fields_size())==port.key_fields.size() &&
            protobuf::from_wire(encoded).key_fields==port.key_fields,"output key list changed shape or order");
    }
    require(!task_protocol_compatible(composite, lemo::current_task_protocol + 1) && task_protocol_compatible(composite, lemo::current_task_protocol), "composite capability gate");
    auto invalid = composite; invalid.output_ports.front().key_fields.clear();
    rejects([&]{validate_task_spec(invalid);});
    invalid=composite;invalid.output_ports.front().key_fields={key,999};
    rejects([&]{validate_task_spec(invalid);});
    invalid=composite;invalid.output_ports.front().layout=OutputLayout::Single;
    rejects([&]{validate_task_spec(invalid);});
    write_task_spec(root/"task",task);require(encode_task_spec(read_task_spec(root/"task"))==wire,"saved native task changed");
    rejects([&]{write_task_spec(root/"task",task);});
    auto retired=protobuf::to_wire(task);
    retired.GetReflection()->MutableUnknownFields(&retired)->AddLengthDelimited(5,"old graph");
    rejects([&]{protobuf::from_wire(retired);});
    auto missing=task;missing.native_fragment.reset();rejects([&]{validate_task_spec(missing);});
    for (const auto version : {0u, 1u, 2u, lemo::current_task_protocol + 1})
        rejects([&] { decode_task_spec("LEMO_TASK " + std::to_string(version) + "\n"); });
    RemoteTask remote;remote.spec=task;const auto canonical=encode_remote_task(remote);
    require(encode_remote_task(decode_remote_task(canonical))==canonical,"native remote canonical roundtrip");
    remote_snapshots(task, root);
    wire::RemoteFile retired_source;
    retired_source.set_origin(static_cast<wire::InputOriginValue>(1));
    rejects([&]{protobuf::from_wire(retired_source);});
    execute_task(task);
    const auto result=read_result_manifest(task.output_directory/"manifest.txt");
    require(result.identity==task.identity && result.outputs.size()==1 && result.outputs[0].rows==1,"native task result mismatch");
    validate_result_layout(task,result);
    require(encode_result_manifest(decode_result_manifest(encode_result_manifest(result)))==encode_result_manifest(result),"native result roundtrip");
    auto table_result = result;
    table_result.table_output = true;
    const auto local_table_result = encode_result_manifest(table_result);
    require(local_table_result.find("LEMO_RESULT 3\n") == 0 &&
        decode_result_manifest(local_table_result).table_output, "local table result intent lost");
    auto &candidate = table_result.outputs.front();
    candidate.uri = "hdfs://warehouse/table/data/operation/candidate.parquet";
    candidate.sha256 = std::string(64, 'a');
    const auto direct_table_result = encode_result_manifest(table_result);
    const auto direct = decode_result_manifest(direct_table_result);
    require(direct_table_result.find("LEMO_RESULT 4\n") == 0 && direct.table_output &&
        direct.outputs.front().uri == candidate.uri && direct.outputs.front().sha256 == candidate.sha256,
        "direct table result intent or candidate identity lost");
    table_result.table_output = false;
    require(!decode_result_manifest(encode_result_manifest(table_result)).table_output,
        "URI-bearing result without table intent changed");
    auto invalid_table_result = direct_table_result;
    invalid_table_result.replace(invalid_table_result.find("table_output 1"),
        std::string("table_output 1").size(), "table_output 0");
    rejects([&] { decode_result_manifest(invalid_table_result); });
    auto native_block = result.outputs.front();
    native_block.format = ShuffleFormat::DuckDB;
    auto native_result = result;
    native_result.outputs.front() = native_block;
    require(decode_result_manifest(encode_result_manifest(native_result)).outputs.front().format ==
        ShuffleFormat::DuckDB, "native result format lost in manifest");
    require(protobuf::from_wire(protobuf::to_wire(native_result)).outputs.front().format ==
        ShuffleFormat::DuckDB, "native result format lost on wire");
    RemoteFile native_file{{"127.0.0.1", 12001}, "native-shuffle", native_block.bytes,
        {}, "", InputOrigin::ExchangeOutput, {}, ShuffleFormat::DuckDB};
    require(protobuf::from_wire(protobuf::to_wire(native_file)).format == ShuffleFormat::DuckDB,
        "native Shuffle input format lost on wire");
}

TEST(TaskProtocol, ScanKeyCapabilityNetwork) {
    TaskProtocolFixture fixture("scan-capability-network");
    auto definition=TableDefinition({fixture.root/"region-input.parquet"},logical_scalar_schema(fixture.task.native_fragment->output_schema));
    const auto query=test::scan_query_fixture("region_input",definition);
    const auto identity=test::fixed_task_fragment(query,{{"region_input",definition}});
    auto scan=fixture.task;scan.native_fragment=identity;
    scan.inputs={{{},0,{},true}};scan.input_ports={{identity.sources.front().port,{0}}};
    scan_key_capability_fallback(scan_key_request(std::move(scan)));
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    if (testing::GTEST_FLAG(filter) == "*") testing::GTEST_FLAG(filter) = "-TaskProtocol.ScanKeyCapabilityNetwork";
    return RUN_ALL_TESTS();
}
