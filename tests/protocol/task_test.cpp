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
        const auto wire=encode_task_spec(task);
        require(encode_task_spec(decode_task_spec(wire))==wire,"native task canonical roundtrip");
        require(encode_task_spec(protobuf::from_wire(protobuf::to_wire(task)))==wire,"native task protobuf roundtrip");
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
