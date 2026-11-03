#pragma once
#include "worker_inventory_fixture.hpp"
// Test-local command notation. Only generated typed messages cross the network.
#include "cspark/client/cluster.hpp"
#include "cspark/plan/native_query.hpp"
#include "worker_commands_fixture.hpp"
#include "cspark/master/registry.hpp"
#include "cspark/transport/server.hpp"
#include "../src/protocol/cluster_detail.hpp"
#include "../src/protocol/worker_wire.hpp"
#include "../src/plan/query_wire.hpp"
#include "../src/protocol/result_wire.hpp"
#include "cspark/protocol/read_context.hpp"
#include "cspark/common/wire_text.hpp"
#include <thread>
#include <algorithm>
#include <mutex>
#include <map>
namespace cspark {
inline std::string cluster_request(const std::string &body) { return "CSPARK_CLUSTER 1 " + body; }
namespace cluster_protocol {
struct Reader {
    std::istringstream in;
    explicit Reader(const std::string &wire) : in(wire) {
        require(wire.size() <= 1024 * 1024, "request too large");
        require(word()=="CSPARK_CLUSTER" && word()=="1", "unsupported protocol version");
    }
    std::string word() { std::string s; require(bool(in>>s), "truncated protocol"); return s; }
    std::string text(size_t maximum=65536) {
        in >> std::ws; require(in.peek()=='"', "expected quoted text"); std::string s;
        require(bool(in>>std::quoted(s)) && s.size()<=maximum && s.find('\0')==std::string::npos, "invalid text"); return s;
    }
    uint32_t number(uint32_t maximum) {
        const auto s=word(); uint32_t value=0;
        const auto p=std::from_chars(s.data(),s.data()+s.size(),value);
        require(p.ec==std::errc{} && p.ptr==s.data()+s.size() && value<=maximum,"invalid number"); return value;
    }
    void end() { in>>std::ws; require(in.eof(),"trailing protocol data"); }
};
}
struct RpcResponse { uint8_t status=0;std::string body; };
namespace test_rpc {
inline std::string quote(const std::string &text){std::ostringstream out;out<<std::quoted(text);return out.str();}
// Decode the same generated responses used by production clients. No legacy text codec.
template<class Message> Message response(const std::string &bytes) {
    Message value;wire_text::require(value.ParseFromString(bytes),"invalid typed fixture response");return value;
}
inline QueryStatus query_status(const std::string &bytes) {
    return protobuf::from_wire(response<wire::QueryStatus>(bytes));
}
inline ResultDescriptor result_descriptor(const std::string &bytes) {
    return protobuf::from_wire(response<wire::ResultDescriptor>(bytes));
}
inline bool result_pending(const std::string &bytes,uint64_t sequence) {
    const auto value=response<wire::FetchBatchResponse>(bytes);
    if(!value.has_pending())return false;
    wire_text::require(value.sequence()==sequence,"pending response sequence mismatch");return true;
}
inline ResultBatch result_batch(const std::string &bytes,const ResultLimits &limits) {
    const auto value=response<wire::FetchBatchResponse>(bytes);
    if(value.has_error())throw ResultFetchError(value.error().sqlstate(),value.error().message());
    wire_text::require(value.has_batch(),"expected result batch");
    return protobuf::from_wire(value.batch(),limits);
}
class EchoService : public wire::Worker::CallbackService {
    NetworkServer &server_;
    std::function<std::string(const std::string &)> handler_;
public:
    EchoService(NetworkServer &server,std::function<std::string(const std::string &)> handler):server_(server),handler_(std::move(handler)){server.add_service(this);}
    ~EchoService(){server_.stop();server_.join();}
    grpc::ServerUnaryReactor *CancelTask(grpc::CallbackServerContext *context,const wire::TaskRequest *,wire::Ack *response) override {
        return server_.dispatch(context,[=]{response->set_state("accepted");},true);
    }
    grpc::ServerUnaryReactor *CloseQuery(grpc::CallbackServerContext *context,const wire::QueryRequest *request,wire::Ack *response) override {
        return server_.dispatch(context,[=]{response->set_state(handler_(request->query_id()));});
    }
};
inline std::string echo(const RpcClient &client,const std::string &text) {
    wire::QueryRequest request;request.set_query_id(text);
    return invoke_rpc<wire::Ack,wire::Worker::Stub>(client.endpoint(),client.timeout_ms(),request,&wire::Worker::Stub::CloseQuery).state();
}
}
class FixtureClient : public RpcClient {
public:
    using RpcClient::RpcClient;
    // Human-readable fixture labels never cross the submission protocol.
    inline static std::mutex labels_mutex_;
    inline static std::map<std::pair<std::string,std::string>,std::string> labels_;
    std::string query_id(const std::string &label) const {
        std::lock_guard<std::mutex> lock(labels_mutex_);
        const auto found=labels_.find({endpoint_.str(),label});return found==labels_.end()?label:found->second;
    }
    std::string label_text(std::string text) const {
        std::lock_guard<std::mutex> lock(labels_mutex_);
        std::vector<std::pair<std::string,std::string>> replacements;
        for(const auto &item:labels_)if(item.first.first==endpoint_.str())replacements.emplace_back(item.second,item.first.second);
        std::sort(replacements.begin(),replacements.end(),[](const auto &a,const auto &b){return a.first.size()>b.first.size();});
        for(const auto &item:replacements)for(size_t pos=0;(pos=text.find(item.first,pos))!=std::string::npos;pos+=item.second.size())
            text.replace(pos,item.first.size(),item.second);
        return text;
    }
    std::string service(const std::string &text) {
        if(text.rfind("CSPARK_CLUSTER ",0)!=0)return test_rpc::echo(*this,text);
        cluster_protocol::Reader in(text);const auto command=in.word();ClusterClient client(endpoint_,timeout_ms_);std::ostringstream out;
        if(command=="diagnostics"){in.end();return label_text(client.diagnostics());}
        if(command=="observe") {
            in.end();auto value=client.observe();out<<"CSPARK_OBSERVATIONS 2 "<<value.observed_at_ms()<<' '<<value.queries_size();
            for(const auto &q:value.queries())out<<'\n'<<test_rpc::quote(q.id())<<' '<<test_rpc::quote(q.state())<<' '<<test_rpc::quote(q.phase())<<' '
                <<q.created_ms()<<' '<<q.started_ms()<<' '<<q.finished_ms()<<' '<<test_rpc::quote(q.detail())<<' '<<test_rpc::quote(q.execution_plan())<<' '
                <<test_rpc::quote(q.events())<<' '<<test_rpc::quote(q.coordinator_timings())<<' '<<test_rpc::quote(q.stage_statistics())<<' '<<test_rpc::quote(q.task_timings());return label_text(out.str());
        }
        if(command=="sources") {
            in.end();auto value=client.sources();out<<"CSPARK_SOURCES 1 "<<value.sources_size();
            for(const auto &v:value.sources())out<<'\n'<<test_rpc::quote(v.source())<<' '<<test_rpc::quote(v.endpoint())<<' '<<test_rpc::quote(v.table());return out.str();
        }
        if(command=="register" || command=="register_with_lease") {
            auto id=in.text(80),incarnation=in.text(80),endpoint=in.text(256);in.end();
            auto value=client.register_worker(id,incarnation,Endpoint::parse(endpoint));
            out<<test_rpc::quote(value.registration());if(command=="register_with_lease")out<<' '<<value.lease_ms();return out.str();
        }
        if(command=="read_context") {
            wire_text::require(in.number(1)==1,"fixture context version");auto principal=in.text(256);auto count=in.number(129);std::vector<std::string> names;
            for(uint32_t i=0;i<count;++i)names.push_back(in.text(256));in.end();std::vector<std::string> bindings;
            for(const auto &binding:client.read_context(principal,names))bindings.push_back(encode_source_binding(binding));return encode_read_context(bindings);
        }
        if(command=="submit_plan" || command=="submit_cursor_plan" || command=="submit_write_plan") {
            wire_text::require(in.number(1)==1,"fixture submit version");
            auto id=in.text(80);auto partitions=in.number(10000);auto principal=in.text(256);auto plan=in.text(512*1024);in.end();
            const auto assigned=command=="submit_write_plan"?client.submit_write(id,partitions,principal,decode_statement(plan)):
                client.submit_plan(partitions,principal,decode_native_query(plan),command=="submit_cursor_plan");
            {std::lock_guard<std::mutex> lock(labels_mutex_);labels_[{endpoint_.str(),id}]=assigned;}
            return "accepted";
        }
        if(command=="open_result" || command=="fetch_batch" || command=="close_result") {
            const auto version=in.number(command=="fetch_batch"?2:1);wire_text::require(version>=1,"fixture result version");
            const auto id=query_id(in.text(80)),cursor=in.text(80);
            if(command=="open_result") {
                ResultLimits limits{in.number(1024),in.number(1024*1024)};in.end();auto result=client.open_result(id,cursor,limits);return protobuf::to_wire(result).SerializeAsString();
            }
            if(command=="close_result"){in.end();client.close_result(id,cursor);return "closed";}
            auto sequence=wire_text::integer(in.word(),UINT64_MAX);in.end();
            const auto until=std::chrono::steady_clock::now()+std::chrono::milliseconds(timeout_ms_);
            try {for(;;){auto value=client.fetch_batch(id,cursor,sequence);
                if(!value.has_pending() || version==2)return value.SerializeAsString();
                if(std::chrono::steady_clock::now()>=until)throw NetworkError("fixture synchronous fetch deadline");
                std::this_thread::sleep_for(std::chrono::milliseconds(5));}}
            catch(const ResultFetchError &error){wire::FetchBatchResponse value;value.mutable_error()->set_sqlstate(error.sqlstate);value.mutable_error()->set_message(error.what());return value.SerializeAsString();}
        }
        if(command=="write_result"){wire_text::require(in.number(1)==1,"fixture write result version");auto id=in.text(80);in.end();return encode_write_result(client.write_result(query_id(id)));}
        if(command=="status" || command=="query_status" || command=="cancel" || command=="release") {
            auto id=in.text(80);in.end();
            if(command=="query_status"){auto value=client.query_status(query_id(id));value.id=id;return protobuf::to_wire(value).SerializeAsString();}
            if(command=="cancel")return client.cancel_query(query_id(id))?"accepted":"terminal";
            if(command=="release"){client.release_query(query_id(id));return "released";}
            const auto r=client.query_artifact(query_id(id));out<<"CSPARK_QUERY 1 "<<r.state()<<' '<<std::quoted(r.detail())<<' '<<std::quoted(r.key())<<' '<<r.bytes()<<' '<<std::quoted(r.sha256());return out.str();
        }
        throw std::invalid_argument("unsupported fixture cluster command: "+command);
    }
};
class WorkerFixture : public wire::Worker::CallbackService {
    NetworkServer &server_;
    std::function<RpcResponse(uint8_t,const std::string &)> handler_;
    template<class Action>grpc::ServerUnaryReactor *dispatch(grpc::CallbackServerContext *context,Action action){return server_.dispatch(context,std::move(action));}
    std::string call(uint8_t command,const std::string &incarnation,const std::string &body={}) {
        auto result=handler_(command,test_rpc::quote(incarnation)+"\n"+body);
        if(result.status==2)throw NetworkError(result.body);if(result.status==3)throw WorkerBusy(result.body);
        if(result.status)throw std::invalid_argument(result.body);return result.body;
    }
public:
    WorkerFixture(NetworkServer &server,std::function<RpcResponse(uint8_t,const std::string &)> handler):server_(server),handler_(std::move(handler)){server.add_service(this);}
    ~WorkerFixture(){server_.stop();server_.join();}
    grpc::ServerUnaryReactor *Inventory(grpc::CallbackServerContext *c,const wire::WorkerSession *q,wire::WorkerInventory *r) override {
        return dispatch(c,[=]{*r=protobuf::to_wire(test_fixture::decode_fixture_worker_inventory(call(worker_rpc::inventory_command,q->incarnation())));});
    }
    grpc::ServerUnaryReactor *Capacity(grpc::CallbackServerContext *c,const wire::WorkerSession *q,wire::WorkerCapacity *r) override {
        return dispatch(c,[=]{std::istringstream in(call(worker_rpc::capacity_command,q->incarnation()));uint32_t s,n,w;wire_text::require(bool(in>>s>>n>>w),"fixture capacity");wire_text::finish(in);r->set_slots(s);r->set_running(n);r->set_queued(w);});
    }
    grpc::ServerUnaryReactor *SubmitTask(grpc::CallbackServerContext *c,const wire::SubmitTaskRequest *q,wire::Ack *r) override {
        return dispatch(c,[=]{r->set_state(call(worker_rpc::submit_command,q->incarnation(),encode_remote_task(protobuf::from_wire(q->task()))));});
    }
    grpc::ServerUnaryReactor *TaskStatus(grpc::CallbackServerContext *c,const wire::TaskRequest *q,wire::RemoteStatus *r) override {
        return dispatch(c,[=]{std::istringstream in(call(worker_rpc::status_command,q->incarnation(),remote_task_key(protobuf::from_wire(q->identity()))));
            RemoteStatus status;wire_text::require(bool(in>>status.state>>status.executions),"fixture status");status.detail=wire_text::quoted(in);auto manifest=wire_text::quoted(in);
            if(!manifest.empty())status.result=decode_result_manifest(manifest);if(status.state=="fetch_failed"){uint32_t index;wire_text::require(bool(in>>index),"fixture failed input");status.failed_input=index;}
            wire_text::finish(in);*r=protobuf::to_wire(status);});
    }
    grpc::ServerUnaryReactor *CancelTask(grpc::CallbackServerContext *c,const wire::TaskRequest *q,wire::Ack *r) override {
        return dispatch(c,[=]{r->set_state(call(worker_rpc::cancel_command,q->incarnation(),remote_task_key(protobuf::from_wire(q->identity()))));});
    }
    grpc::ServerUnaryReactor *CloseQuery(grpc::CallbackServerContext *c,const wire::QueryRequest *q,wire::Ack *r) override {
        return dispatch(c,[=]{r->set_state(call(worker_rpc::close_query_command,q->incarnation(),test_rpc::quote(q->query_id())));});
    }
    grpc::ServerUnaryReactor *OutputMetadata(grpc::CallbackServerContext *c,const wire::OutputMetadataRequest *q,wire::OutputMetadataResponse *r) override {
        return dispatch(c,[=]{std::istringstream in(call(worker_rpc::output_metadata_command,q->incarnation(),encode_result_manifest(protobuf::from_wire(q->result()))));std::string magic;unsigned version,count;
            wire_text::require(bool(in>>magic>>version>>count) && magic=="CSPARK_OUTPUT_HASHES" && version==1 && count<=10000,"fixture output metadata");
            while(count--)r->add_sha256(wire_text::quoted(in));wire_text::finish(in);});
    }
    grpc::ServerUnaryReactor *RetainResult(grpc::CallbackServerContext *c,const wire::RetainResultRequest *q,wire::Ack *r) override {
        return dispatch(c,[=]{std::ostringstream out;out<<"hold "<<q->lease_ms()<<' '<<q->output()<<' '<<test_rpc::quote(q->sha256())<<' '<<test_rpc::quote(encode_result_manifest(protobuf::from_wire(q->result())));r->set_state(call(worker_rpc::result_lease_command,q->incarnation(),out.str()));});
    }

static WorkerTimings timings_value(const std::string &reply) {
    std::istringstream in(reply);
    std::string magic, version, count, total, fetch, execute, publish;
    wire_text::require(bool(in >> magic >> version >> count >> total >> fetch >> execute >> publish) &&
        magic == "CSPARK_WORKER_TIMINGS" && (version == "1" || version == "2" || version == "3" || version == "4" || version == "5"), "bad timings response");
    WorkerTimings result{wire_text::integer(count, UINT64_MAX), wire_text::integer(total, UINT64_MAX), wire_text::integer(fetch, UINT64_MAX),
        wire_text::integer(execute, UINT64_MAX), wire_text::integer(publish, UINT64_MAX)};
    if (version == "2" || version == "3" || version == "4" || version == "5") {
        std::string source_ns, exchange_ns, unknown_ns, source_bytes, exchange_bytes, unknown_bytes;
        wire_text::require(bool(in >> source_ns >> exchange_ns >> unknown_ns >> source_bytes >> exchange_bytes >> unknown_bytes), "missing classified timings");
        result.source_fetch_ns = wire_text::integer(source_ns, UINT64_MAX); result.exchange_fetch_ns = wire_text::integer(exchange_ns, UINT64_MAX);
        result.unknown_fetch_ns = wire_text::integer(unknown_ns, UINT64_MAX); result.source_bytes = wire_text::integer(source_bytes, UINT64_MAX);
        result.exchange_bytes = wire_text::integer(exchange_bytes, UINT64_MAX); result.unknown_bytes = wire_text::integer(unknown_bytes, UINT64_MAX);
    } else result.unknown_fetch_ns = result.input_fetch_ns;
    if (version == "3" || version == "4" || version == "5") {
        std::string user, system;
        wire_text::require(bool(in >> user >> system), "missing process CPU counters");
        result.process_user_ns = wire_text::integer(user, UINT64_MAX);
        result.process_system_ns = wire_text::integer(system, UINT64_MAX);
        result.process_cpu_available = true;
    }
    wire_text::finish(in);
    // v5 also permits downloads hidden behind execution. Outer phases remain
    // disjoint; classified counters are elapsed sums from at most four readers.
    const auto fetch_wall = version == "5" ? result.input_fetch_ns +
        std::min(result.task_execute_ns, UINT64_MAX - result.input_fetch_ns) : result.input_fetch_ns;
    const auto fetch_limit = (version == "4" || version == "5") ?
        (fetch_wall > UINT64_MAX/4 ? UINT64_MAX : fetch_wall*4) : fetch_wall;
    wire_text::require(result.source_fetch_ns <= fetch_limit && result.exchange_fetch_ns <= fetch_limit - result.source_fetch_ns &&
        result.unknown_fetch_ns <= fetch_limit - result.source_fetch_ns - result.exchange_fetch_ns, "invalid classified fetch timings");
    wire_text::require(result.input_fetch_ns <= result.total_ns && result.task_execute_ns <= result.total_ns - result.input_fetch_ns &&
        result.publication_ns <= result.total_ns - result.input_fetch_ns - result.task_execute_ns, "overlapping timing totals");
    return result;
}
    grpc::ServerUnaryReactor *Timings(grpc::CallbackServerContext *c,const wire::Empty *,wire::WorkerTimings *r) override {
        return dispatch(c,[=]{auto response=handler_(worker_rpc::timings_command,"");if(response.status)throw std::invalid_argument(response.body);*r=protobuf::to_wire(timings_value(response.body));});
    }
    grpc::ServerUnaryReactor *AttemptTimings(grpc::CallbackServerContext *c,const wire::TaskRequest *q,wire::AttemptTimingsResponse *r) override {
        return dispatch(c,[=]{std::istringstream in(call(worker_rpc::attempt_timings_command,q->incarnation(),remote_task_key(protobuf::from_wire(q->identity()))));
            std::string magic;unsigned version;bool ready;wire_text::require(bool(in>>magic>>version>>ready) && magic=="CSPARK_ATTEMPT_TIMINGS" && version==1,"fixture timings");r->set_ready(ready);
            uint64_t start=0,end=0,total=0,fetch=0,execute=0,publish=0;in>>start>>end>>total>>fetch>>execute>>publish;
            r->set_started_ms(start);r->set_finished_ms(end);r->set_total_ns(total);r->set_input_fetch_ns(fetch);r->set_task_execute_ns(execute);r->set_publication_ns(publish);});
    }
    grpc::ServerUnaryReactor *RenewResult(grpc::CallbackServerContext *c,const wire::ResultLeaseRequest *q,wire::Ack *r) override {
        return dispatch(c,[=]{std::ostringstream out;out<<"renew ";out<<q->lease_ms()<<' ';out<<test_rpc::quote(q->key());r->set_state(call(worker_rpc::result_lease_command,q->incarnation(),out.str()));});
    }
    grpc::ServerUnaryReactor *ReleaseResult(grpc::CallbackServerContext *c,const wire::ResultLeaseRequest *q,wire::Ack *r) override {
        return dispatch(c,[=]{std::ostringstream out;out<<"release ";out<<test_rpc::quote(q->key());r->set_state(call(worker_rpc::result_lease_command,q->incarnation(),out.str()));});
    }
    grpc::ServerUnaryReactor *RenewResults(grpc::CallbackServerContext *c,const wire::ResultLeaseRequest *q,wire::Ack *r) override {
        return dispatch(c,[=]{std::ostringstream out;out<<"renew_query ";out<<q->lease_ms()<<' ';out<<test_rpc::quote(q->query_id());r->set_state(call(worker_rpc::result_lease_command,q->incarnation(),out.str()));});
    }
    grpc::ServerUnaryReactor *ReleaseResults(grpc::CallbackServerContext *c,const wire::ResultLeaseRequest *q,wire::Ack *r) override {
        return dispatch(c,[=]{std::ostringstream out;out<<"release_query ";out<<test_rpc::quote(q->query_id());r->set_state(call(worker_rpc::result_lease_command,q->incarnation(),out.str()));});
    }
};
inline bool handle_membership_request(ClusterRegistry &registry,const std::string &request,std::string &response) {
    cluster_protocol::Reader in(request); const auto command=in.word(); std::ostringstream out;
    if (command=="heartbeat_report") {
        const auto id=in.text(80), incarnation=in.text(80), registration=in.text(80), inventory=in.text(1024*1024); in.end();
        out << (registry.heartbeat_report(id,incarnation,registration,test_fixture::decode_fixture_worker_inventory(inventory)) ? "accepted" : "reregister");
    } else if (command=="register" || command=="register_with_lease") {
        const auto id=in.text(80), incarnation=in.text(80), endpoint=in.text(256); in.end();
        out << std::quoted(registry.register_worker(id,incarnation,Endpoint::parse(endpoint)));
        if (command=="register_with_lease") out << ' ' << registry.lease_ms();
    } else if (command=="heartbeat") {
        const auto id=in.text(80), incarnation=in.text(80), registration=in.text(80); in.end();
        registry.heartbeat(id,incarnation,registration); out << "accepted";
    } else if (command=="drain" || command=="resume") {
        const auto id=in.text(80); cluster_protocol::identity(id); in.end(); registry.drain(id,command=="drain"); out << "accepted";
    } else if (command=="members") {
        in.end(); const auto members=registry.members(); out << "CSPARK_MEMBERS 1 " << members.size();
        for (const auto &m:members) out << '\n' << std::quoted(m.worker_id) << ' ' << std::quoted(m.worker.incarnation)
            << ' ' << std::quoted(m.worker.registration) << ' ' << std::quoted(m.worker.endpoint.str()) << ' ' << m.state
            << ' ' << m.worker.slots << ' ' << m.inventory.threads << ' ' << m.inventory.memory_bytes
            << ' ' << m.reserved << ' ' << m.occupied;
    } else return false;
    response=out.str(); return true;
}
class ClusterFixture : public wire::Cluster::CallbackService {
    NetworkServer &server_;
    std::function<std::string(const std::string &)> handler_;
    std::function<std::string(const wire::TaskStatusUpdatesRequest &)> status_handler_;
    static std::string inventory(const wire::WorkerInventory &value) {
        auto v=protobuf::from_wire(value);std::ostringstream out;
        out<<"CSPARK_WORKER_INVENTORY 5 "<<test_rpc::quote(v.worker_id)<<' '<<test_rpc::quote(v.duckdb_version)<<' '<<v.task_protocol<<' '<<v.remote_protocol
            <<' '<<test_rpc::quote(v.hash_semantics)<<' '<<v.slots<<' '<<v.threads<<' '<<v.memory_bytes<<' '<<v.active_attempts.size();
        for(const auto &key:v.active_attempts)out<<' '<<test_rpc::quote(key);
        out<<' '<<v.resource_revision<<' '<<v.resource_ready<<' '<<test_rpc::quote(encode_worker_resources(v.resource_config))<<' '<<v.result_lease_protocol<<' '<<v.task_status_protocol<<' '<<v.snapshot_sequence
            <<" registration_v1 "<<v.registration_protocol<<' '<<test_rpc::quote(v.installed_registration)<<' '<<v.registration_ready<<' '<<v.retiring_attempts;
        return out.str();
    }
public:
    ClusterFixture(NetworkServer &server,std::function<std::string(const std::string &)> handler,
        std::function<std::string(const wire::TaskStatusUpdatesRequest &)> status_handler = {})
        :server_(server),handler_(std::move(handler)),status_handler_(std::move(status_handler)){server.add_service(this);}
    ~ClusterFixture(){server_.stop();server_.join();}
    grpc::ServerUnaryReactor *RegisterWorker(grpc::CallbackServerContext *c,const wire::WorkerRegistrationRequest *q,wire::WorkerRegistrationResponse *r) override {
        return server_.dispatch(c,[=]{std::istringstream in(handler_(cluster_request("register_with_lease "+test_rpc::quote(q->worker_id())+" "+test_rpc::quote(q->incarnation())+" "+test_rpc::quote(protobuf::from_wire(q->endpoint()).str()))));
            auto registration=wire_text::quoted(in);uint32_t lease;wire_text::require(bool(in>>lease),"fixture registration lease");wire_text::finish(in);r->set_registration(registration);r->set_lease_ms(lease);});
    }
    grpc::ServerUnaryReactor *HeartbeatReport(grpc::CallbackServerContext *c,const wire::HeartbeatReportRequest *q,wire::Ack *r) override {
        return server_.dispatch(c,[=]{r->set_state(handler_(cluster_request("heartbeat_report "+test_rpc::quote(q->worker_id())+" "+test_rpc::quote(q->incarnation())+" "+test_rpc::quote(q->registration())+" "+test_rpc::quote(inventory(q->inventory())))));},true);
    }
    grpc::ServerUnaryReactor *TaskStatusUpdates(grpc::CallbackServerContext *c,const wire::TaskStatusUpdatesRequest *q,wire::Ack *r) override {
        return server_.dispatch(c,[=]{
            wire_text::require(bool(status_handler_),"fixture has no task status handler");
            r->set_state(status_handler_(*q));},true);
    }
};
} // namespace cspark
