#include "../saved_artifact_fixture.hpp"
#include "../native_resource_fixture.hpp"
#include "../../src/protocol/worker_wire.hpp"
#include "cspark/worker/task_execution.hpp"
#include <filesystem>
#include <iostream>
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
        require(!task_protocol_compatible(composite,33) && task_protocol_compatible(composite,34), "composite capability gate");
        auto invalid = composite; invalid.output_ports.front().key_field=key;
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
