#include "task_plan_fixture.hpp"
#include <sstream>
#include <iomanip>
// Test-only conversion between saved/local fixture formats and generated messages.
#include "../src/protocol/worker_wire.hpp"
#include "legacy_query_wire.hpp"
#include "native_query_fixture.hpp"
#include "cspark/plan/statement.hpp"
#include <transport.pb.h>
#include <iostream>
#include <iterator>
using namespace cspark;
template<class Message,class Decode>void decode(const std::string &text,Decode fn){auto value=fn(text);auto result=protobuf::to_wire(value);if(!result.SerializeToOstream(&std::cout))throw std::runtime_error("cannot write fixture message");}
template<class Message,class Encode>void encode(const std::string &data,Encode fn){Message message;if(!message.ParseFromString(data))throw std::runtime_error("invalid fixture protobuf");std::cout<<fn(protobuf::from_wire(message));}
int main(int argc,char **argv) {
    try {
        if(argc!=2)throw std::invalid_argument("expected fixture conversion mode");
        const std::string mode=argv[1],data((std::istreambuf_iterator<char>(std::cin)),{});
        if(mode=="resource-task") {
            std::istringstream in(data);std::string query,kind;
            if(!(in>>std::quoted(query)>>kind))throw std::invalid_argument("expected resource query/mode");
            in>>std::ws;if(!in.eof())throw std::invalid_argument("trailing resource fixture arguments");
            const Schema schema{{1,"value",{},true}};
            auto fragment=test::constant_rows(schema,{integer_expression(42)});
            if(kind=="long")test::slow_fragment(fragment,1000000000000LL);
            else if(kind=="oom") {
                fragment.version=63;LocalPlanNode series;series.id=0;series.kind=LocalNodeKind::IntegerSeries;
                series.schema={{1,"value",{},false}};
                series.expressions={integer_expression(0),integer_expression(999999),integer_expression(1)};
                LocalPlanNode groups;groups.id=1;groups.kind=LocalNodeKind::Aggregate;groups.children={0};
                groups.schema=series.schema;groups.expressions={test::field(series.schema[0])};
                fragment.nodes={series,groups};fragment.outputs={{0,1,true}};
            } else if(kind!="constant")throw std::invalid_argument("unknown resource fixture mode");
            RemoteTask remote;remote.spec=test::task({query,0,0,0},{},"/unused",fragment);
            std::cout<<encode_remote_task(remote);
        }
        else if(mode=="decode-remote")decode<wire::RemoteTask>(data,decode_remote_task);
        else if(mode=="encode-remote")encode<wire::RemoteTask>(data,encode_remote_task);
        else if(mode=="decode-plan")decode<wire::NativeQuery>(data,test::decode_service_query_fixture);
        else if(mode=="encode-plan")encode<wire::NativeQuery>(data,encode_native_query);
        else if(mode=="encode-source-binding")encode<wire::SourceBinding>(data,encode_source_binding);
        else if(mode=="decode-manifest")decode<wire::ResultManifest>(data,decode_result_manifest);
        else if(mode=="encode-manifest")encode<wire::ResultManifest>(data,encode_result_manifest);
        else if(mode=="decode-inventory")decode<wire::WorkerInventory>(data,decode_worker_inventory);
        else if(mode=="decode-resources")decode<wire::WorkerResourceConfig>(data,decode_worker_resources);
        else if(mode=="encode-resources")encode<wire::WorkerResourceConfig>(data,encode_worker_resources);
        else if(mode=="decode-resource-status")decode<wire::WorkerResourceStatus>(data,decode_worker_resource_status);
        else if(mode=="encode-resource-status")encode<wire::WorkerResourceStatus>(data,encode_worker_resource_status);
        else if(mode=="decode-statement") {
            auto plan=decode_statement(data);wire::SubmitWritePlanRequest request;*request.mutable_query()=protobuf::to_wire(plan.query);
            if(plan.insert_target)*request.mutable_target()=protobuf::to_wire(*plan.insert_target);request.SerializeToOstream(&std::cout);
        } else throw std::invalid_argument("unknown fixture conversion mode");
        return 0;
    }catch(const std::exception &e){std::cerr<<e.what()<<'\n';return 1;}
}
