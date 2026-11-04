#include "../saved_artifact_fixture.hpp"
#include "../native_resource_fixture.hpp"
#include "../../src/protocol/worker_wire.hpp"
#include "cspark/worker/task_execution.hpp"
#include <filesystem>
#include <iostream>
#include <chrono>
#include <type_traits>
#include <unistd.h>

using namespace cspark;
using cspark::test::read_task_spec;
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
template<class F> void rejects(F action) {
    bool rejected = false;
    try { action(); } catch (const std::exception &) { rejected = true; }
    require(rejected, "unsupported task accepted");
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
        return snapshot;
    };
    const auto rejected = [](const RemoteTask &request) {
        rejects([&] { (void)decode_remote_task(encode_remote_task(request)); });
        rejects([&] { (void)make_remote_task_snapshot(request); });
    };
    RemoteTask request; request.spec = seed;
    equivalent(request);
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

    const TableDefinition source({root/"input.parquet"}, seed.native_fragment->output_schema);
    const auto query = test::scan_query_fixture("snapshot_input", source);
    request.spec.native_fragment = test::fixed_task_fragment(query, {{"snapshot_input", source}});
    request.spec.inputs = {{root/"input.parquet", 123}};
    request.spec.input_ports = {{request.spec.native_fragment->sources.front().port, {0}}};
    request.files = {{{"localhost", 1234}, "block-1", 123}};
    equivalent(request); // Remote1, no registration or classification.
    request.registration = "registration-1";
    request.files.front().origin = InputOrigin::ExchangeOutput;
    request.files.front().fallback = {"localhost", 1235};
    request.files.front().fallback_key = "fallback-1";
    equivalent(request);
    request.broadcast_inputs = {{0, std::string(64, 'a')}};
    const auto broadcast = equivalent(request); // Remote7 fills selected digests.
    require(broadcast.input_sha256 == request.broadcast_inputs, "snapshot lost legacy digest normalization");
    request.input_sha256 = request.broadcast_inputs;
    auto snapshot = equivalent(request); // Remote8.
    {
    BroadcastObject object;object.id=std::string(64,'b');object.port=request.spec.input_ports.front().port;
    object.schema=request.spec.native_fragment->sources.front().schema;
    object.blocks={{0,{request.spec.identity.query_id,7,3,2},"producer-incarnation",0,0}};
    object.version=broadcast_version(request,object);request.broadcasts={object};
    snapshot=equivalent(request);
    require(encode_remote_task(snapshot).find("CSPARK_REMOTE 9\n")==0,"broadcast identity missing from Remote9");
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
    auto invalid_binding = based.spec; invalid_binding.input_ports.front().inputs = {1};
    rejects([&] { base_validator.validate(invalid_binding); });
    base_validator.validate(request.spec);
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
    require(required_task_protocol(based.spec)==required_task_protocol(request.spec),
        "shared computation changed admission capability requirements");
    auto ranged=based.spec;ranged.inputs.front().range=ParquetReadRange{0,1};
    auto ranged_value=request.spec;ranged_value.inputs.front().range=ranged.inputs.front().range;
    require(required_task_protocol(ranged)==required_task_protocol(ranged_value),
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
int main() {
    const auto root = fs::temp_directory_path() / ("cspark-native-task-" + std::to_string(getpid()));
    struct Cleanup { fs::path path; ~Cleanup() { std::error_code error; fs::remove_all(path,error); } } cleanup{root};
    try {
        fs::create_directories(root);
        TaskSpec task; task.identity={"native \"task\"",3,8,2}; task.output_directory=root/"output";
        task.native_fragment=test::resource_fragment_fixture(); task.output_ports={{0,OutputLayout::Single,1,0,0}};
        {
            const auto seed = *task.native_fragment;
            auto definition = TableDefinition({root/"region-input.parquet"},seed.output_schema);
            const auto query = test::scan_query_fixture("region_input",definition);
            const auto identity = test::fixed_task_fragment(query,{{"region_input",definition}});
            require(identity.sources.size() == 1, "region protocol fixture lost identity source");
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
                auto region=make_native_region({{{1,codec,{{codec.sources.front().port,0,1,{}}}}}},codec.sources);
                require(native_task_protocol(region)==38 && native_task_protocol(decode_native_region(region).nodes.front().fragment)==38,
                    "region hid codec lineage capability");
                auto codec_task=task;codec_task.native_fragment=region;
                codec_task.input_ports={{1,{0}}};
                TaskInput empty;empty.empty=true;codec_task.inputs={empty};
                // No data is executed here: empty input is still a complete binding.
                require(!task_protocol_compatible(codec_task,37) && task_protocol_compatible(codec_task,38),
                    "codec lineage accepted an old Worker");
                const auto task_wire=encode_task_spec(codec_task);
                require(encode_task_spec(decode_task_spec(task_wire))==task_wire &&
                    encode_task_spec(protobuf::from_wire(protobuf::to_wire(codec_task)))==task_wire,
                    "Task38 text/protobuf roundtrip changed codec lineage");
                auto old=task_wire;old.replace(0,std::string("CSPARK_TASK 38").size(),"CSPARK_TASK 37");
                rejects([&]{(void)decode_task_spec(old);});
                DataType inner{TypeKind::InternalStruct};
                inner.child_names = {"value"}; inner.children = {{TypeKind::UBigInt}};
                DataType nested{TypeKind::InternalStruct};
                nested.child_names = {"a\"b", "inner"}; nested.children = {{TypeKind::Uuid}, inner};
                auto stored = codec;
                stored.output_schema.front().type = nested;
                stored.sources.front().schema.front().type = nested;
                codec_task.native_fragment = stored;
                const auto nested_wire = encode_task_spec(codec_task);
                require(nested_wire.rfind("CSPARK_TASK 41\n",0)==0 &&
                    !task_protocol_compatible(codec_task,40) && task_protocol_compatible(codec_task,41),
                    "STRUCT storage lost Task41 capability fence");
                require(encode_task_spec(decode_task_spec(nested_wire)) == nested_wire &&
                    encode_task_spec(protobuf::from_wire(protobuf::to_wire(codec_task))) == nested_wire,
                    "nested storage text/protobuf identity changed");
                check_fragment_size(stored);
                auto old_storage = nested_wire;
                old_storage.replace(0,std::string("CSPARK_TASK 41").size(),"CSPARK_TASK 40");
                rejects([&]{(void)decode_task_spec(old_storage);});
                rejects([&]{validate_schema(stored.output_schema);});
                auto invalid_storage = stored; invalid_storage.output_schema.front().type.child_names.pop_back();
                rejects([&]{(void)encode_native_task_fragment(invalid_storage);});
            }

            {
                auto window=identity;window.format_version=29;window.window=true;window.state_codec=true;
                window.output_lineage.clear();
                window.partitioning={NativePartitionScope::HashWindow,{{window.sources.front().port,window.sources.front().schema.front().id}}};
                check_fragment_size(window);
                auto window_task=task;window_task.native_fragment=make_native_region({{{1,window,{{window.sources.front().port,0,1,{}}}}}},window.sources);
                window_task.input_ports={{1,{0}}};TaskInput empty;empty.empty=true;window_task.inputs={empty};
                require(native_task_protocol(*window_task.native_fragment)==39 &&
                    !task_protocol_compatible(window_task,38) && task_protocol_compatible(window_task,39),
                    "codec Window capability did not reach the region/Worker gate");
                const auto wire=encode_task_spec(window_task);
                require(encode_task_spec(decode_task_spec(wire))==wire &&
                    encode_task_spec(protobuf::from_wire(protobuf::to_wire(window_task)))==wire,
                    "codec Window Task39 roundtrip changed fields");
                auto old=wire;old.replace(0,std::string("CSPARK_TASK 39").size(),"CSPARK_TASK 38");
                rejects([&]{(void)decode_task_spec(old);});
                auto legacy=window;legacy.format_version=8;rejects([&]{validate_native_task_fragment(legacy);});
                auto missing=window;missing.state_codec=false;rejects([&]{validate_native_task_fragment(missing);});
                missing=window;missing.window=false;rejects([&]{validate_native_task_fragment(missing);});
                missing=window;missing.partitioning={};rejects([&]{validate_native_task_fragment(missing);});
            }

            {
                auto set=identity;set.format_version=30;set.composition=true;set.set_operations=true;
                set.output_lineage.clear();set.state_codec=false;
                auto right=set.sources.front();right.port=2;right.identity="set-right";set.sources.push_back(right);
                set.partitioning={NativePartitionScope::HashSet,{{set.sources[0].port,set.sources[0].schema.front().id},
                    {set.sources[1].port,set.sources[1].schema.front().id}}};
                check_fragment_size(set);
                auto set_task=task;set_task.native_fragment=make_native_region({{{1,set,{{1,0,1,{}},{2,0,2,{}}}}}},set.sources);
                TaskInput empty;empty.empty=true;set_task.inputs={empty,empty};set_task.input_ports={{1,{0}},{2,{1}}};
                const auto wire=encode_task_spec(set_task);
                require(native_task_protocol(*set_task.native_fragment)==40 && !task_protocol_compatible(set_task,39) &&
                    task_protocol_compatible(set_task,40),"HashSet lost its Task40 gate");
                require(encode_task_spec(decode_task_spec(wire))==wire &&
                    encode_task_spec(protobuf::from_wire(protobuf::to_wire(set_task)))==wire,"HashSet text/protobuf roundtrip changed fields");
                auto downgraded=wire;downgraded.replace(0,std::string("CSPARK_TASK 40").size(),"CSPARK_TASK 39");
                rejects([&]{(void)decode_task_spec(downgraded);});
                auto legacy=set;legacy.format_version=11;rejects([&]{validate_native_task_fragment(legacy);});
                auto missing=set;missing.partitioning.keys.pop_back();rejects([&]{validate_native_task_fragment(missing);});
                missing=set;missing.partitioning.keys[1].port=1;rejects([&]{validate_native_task_fragment(missing);});
                missing=set;missing.set_operations=false;rejects([&]{validate_native_task_fragment(missing);});
            }

            NativeTaskRegion graph;
            graph.nodes.push_back({1,seed,{}});
            graph.nodes.push_back({2,identity,{{identity.sources.front().port,1,0,{}}}});
            NativeTaskRegion leaf; leaf.nodes.push_back({1,seed,{}});
            require(decode_native_region(make_native_region(leaf,{})).nodes.size() == 1,
                "single-computation Union task variant was rejected");
            auto region_task = task;
            region_task.native_fragment = make_native_region(graph,{});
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
            const auto encoded = encode_task_spec(region_task);
            require(encoded.rfind("CSPARK_TASK 36\n",0)==0 && !task_protocol_compatible(region_task,35),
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
            const auto structured=make_native_region_base(graph,{});
            require(structured->encoded_fragment()==region_base->encoded_fragment(),"structured region changed wire contract");
            const auto rebuilt=make_native_region_base(graph,{},structured->children());
            require(rebuilt->children()==structured->children(),"region construction rebuilt checked child computations");
            auto wrong_child=graph;wrong_child.nodes.front().fragment.payload+=" changed";
            rejects([&]{(void)make_native_region_base(wrong_child,{},structured->children());});
            auto bad_edge=graph;bad_edge.nodes.back().inputs.front().node=bad_edge.nodes.size();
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
            const auto region_snapshot = make_remote_task_snapshot(region_request);
            require(region_snapshot.spec.computation_base == region_base &&
                encode_task_spec(region_snapshot.spec) == encoded && required_task_protocol(region_snapshot.spec) == 36,
                "region base changed wire/capability or was expanded");
            auto downgraded = encoded; downgraded.replace(0,std::string("CSPARK_TASK 36").size(),"CSPARK_TASK 35");
            rejects([&]{(void)decode_task_spec(downgraded);});
            auto cyclic = graph; cyclic.nodes.back().inputs.front().node = 2;
            rejects([&]{(void)make_native_region(cyclic,{});});
            auto nested = graph; nested.nodes.front().fragment = *region_task.native_fragment;
            rejects([&]{(void)make_native_region(nested,{});});
            auto dangling = graph; dangling.nodes.push_back({3,seed,{}});
            rejects([&]{(void)make_native_region(dangling,{});});
        }
        const auto wire=encode_task_spec(task);
        require(encode_task_spec(decode_task_spec(wire))==wire,"native task canonical roundtrip");
        require(encode_task_spec(protobuf::from_wire(protobuf::to_wire(task)))==wire,"native task protobuf roundtrip");
        // Wire identities after the retired scope must never shift.
        static_assert(static_cast<int>(NativePartitionScope::BroadcastJoin) == 8);
        static_assert(static_cast<int>(NativePartitionScope::RangeRoute) == 10);
        static_assert(static_cast<int>(NativePartitionScope::PartialWindow) == 16);
        static_assert(static_cast<int>(NativePartitionScope::HashSet) == 17);
        static_assert(cspark::wire::NATIVE_PARTITION_HASH_SET == 17);
        static_assert(cspark::wire::NATIVE_PARTITION_RANGE_ROUTE == 10);
        require(!cspark::wire::NativePartitionScopeValue_IsValid(9),"retired protobuf scope is still declared");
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
            static_cast<cspark::wire::NativePartitionScopeValue>(9));
        rejects([&]{protobuf::from_wire(retired_scope);});
        retired_fragment = *task.native_fragment;
        retired_fragment.partitioning.scope = static_cast<NativePartitionScope>(9);
        rejects([&]{validate_native_task_fragment(retired_fragment);});
        auto composite = task;
        const auto key = task.native_fragment->output_schema.front().id;
        composite.output_ports = {{0,OutputLayout::Hash,3,0,0,{key,key}}};
        const auto tuple_wire = encode_task_spec(composite);
        require(tuple_wire.rfind("CSPARK_TASK 34\n",0)==0, "composite output requires Task34");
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
        require(!task_protocol_compatible(composite,33) && task_protocol_compatible(composite,34), "composite capability gate");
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
        for(unsigned version=1;version<=5;++version)
            rejects([&]{decode_task_spec("CSPARK_TASK "+std::to_string(version)+"\n");});
        rejects([&]{decode_task_spec("CSPARK_TASK 27\n");});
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
        std::cout << "PASS native Task/Remote/Result and retired computation rejection\n";
        return 0;
    } catch(const std::exception &error) {std::cerr<<error.what()<<'\n';return 1;}
}
