#include "lemo/common/environment.hpp"
#include "lemo/common/wire_namespace.hpp"
#include "lemo/common/startup_trace.hpp"
#include "lemo/frontend/pg_bridge.h"
#include "pg_plan_handle.hpp"
#include "lemo/plan/query_wire.hpp"
#include "lemo/plan/statement.hpp"
#include "lemo/plan/native_analysis.hpp"
#include "lemo/protocol/write_result.hpp"
#include "lemo/common/fingerprint.hpp"
#include <google/protobuf/json/json.h>
#include "lemo/protocol/read_context.hpp"
#include "lemo/protocol/query_status.hpp"
#include "lemo/protocol/result_batch.hpp"
#include "lemo/client/cluster.hpp"
#include "lemo/protocol/result_wire.hpp"
#include <algorithm>
#include <map>
#include <atomic>
#include <chrono>
#include <cerrno>
#include <condition_variable>
#include <cstring>
#include <future>
#include <fcntl.h>
#include <filesystem>
#include <fstream>
#include <cstdlib>
#include <charconv>
#include <iomanip>
#include <random>
#include <sstream>
#include <thread>
#include <pthread.h>
#include <signal.h>
#include <unistd.h>
#include <sys/resource.h>

namespace lemo {
namespace {
struct GatewayError:std::runtime_error {std::string state;GatewayError(std::string s,std::string m):std::runtime_error(std::move(m)),state(std::move(s)){} };
void error(LemoPgError *out,const char *state,const char *message) noexcept {
    if(!out)return;std::strncpy(out->sqlstate,state,5);out->sqlstate[5]=0;std::strncpy(out->message,message,4096);out->message[4096]=0;
}
template<class F> void *guard(LemoPgError *out,F action) noexcept {
    try{return action();}catch(const GatewayError &e){error(out,e.state.c_str(),e.what());}
    catch(const ResultFetchError &e){error(out,e.sqlstate.c_str(),e.what());}
    catch(const std::bad_alloc &){error(out,"53200","frontend allocation failed");}
    catch(const NetworkError &e){error(out,"08006",e.what());}
    catch(const WorkerBusy &e){error(out,"53300",e.what());}
    catch(const std::invalid_argument &e){error(out,"0A000",e.what());}
    catch(const std::exception &e){error(out,"XX000",e.what());}catch(...){error(out,"XX000","unknown frontend exception");}return nullptr;
}
void require(bool ok,const char *message){if(!ok)throw GatewayError("0A000",message);}
int rpc_timeout() {
    const auto text=lemo::get_environment("LEMO_FRONTEND_PG_RPC_TIMEOUT_MS");
    if (!text || !*text) return 500;
    int value=0;const auto parsed=std::from_chars(text,text+std::strlen(text),value);
    require(parsed.ec==std::errc{} && *parsed.ptr=='\0' && value>=1 && value<=3600000,
            "LEMO_FRONTEND_PG_RPC_TIMEOUT_MS must be 1..3600000");
    return value;
}
std::string token(){std::random_device random;std::ostringstream out;out<<"pg-"<<getpid()<<"-";for(int i=0;i<4;++i)out<<std::hex<<std::setw(8)<<std::setfill('0')<<random();return out.str();}
std::string scoped_write_operation(const char *scope, const char *operation) {
    require(scope && *scope && operation, "missing write operation scope");
    const std::string id(operation);
    if (id.size() != 32 || id.find_first_not_of("0123456789abcdef") != id.npos)
        throw GatewayError("22023", "write operation must be 32 lowercase hexadecimal characters");
    return "pg-receipt-" + fingerprint_bytes(std::string(scope) + ":" + id).sha256;
}
// PG signal handlers belong to its backend thread. Network helpers inherit a
// blocked mask; restore the creator before returning across the C ABI.
struct HelperSignalMask {
    sigset_t previous;
    HelperSignalMask(){sigset_t all;sigfillset(&all);if(pthread_sigmask(SIG_BLOCK,&all,&previous)!=0)throw GatewayError("XX000","cannot block helper thread signals");}
    ~HelperSignalMask(){pthread_sigmask(SIG_SETMASK,&previous,nullptr);}
};
// The helper never touches PG state. A level-triggered pipe byte remains
// readable even when completion precedes the backend's interruptible wait.
struct RpcCompletion {
    int descriptors[2]{-1,-1};
    RpcCompletion() {
        if(::pipe(descriptors)!=0)throw GatewayError("58030","cannot create frontend RPC completion pipe");
        for(const auto fd:descriptors) {
            const auto flags=::fcntl(fd,F_GETFL,0);
            if(flags<0 || ::fcntl(fd,F_SETFL,flags|O_NONBLOCK)<0 || ::fcntl(fd,F_SETFD,FD_CLOEXEC)<0) {
                ::close(descriptors[0]);::close(descriptors[1]);descriptors[0]=descriptors[1]=-1;
                throw GatewayError("58030","cannot configure frontend RPC completion pipe");
            }
        }
    }
    ~RpcCompletion(){for(const auto fd:descriptors)if(fd>=0)::close(fd);}
    void reset() noexcept {
        char bytes[64];ssize_t count;
        do {count=::read(descriptors[0],bytes,sizeof(bytes));}while(count>0 || (count<0 && errno==EINTR));
    }
    void notify() noexcept {
        const char byte=1;ssize_t written;
        do {written=::write(descriptors[1],&byte,1);}while(written<0 && errno==EINTR);
        // EAGAIN already means readable. Descriptors remain owned until
        // the notifying helper exits; RPC state is published before this byte.
    }
};
std::future<void> launch_rpc(std::string endpoint,std::function<std::string(ClusterClient &)> request,
    std::shared_ptr<std::promise<std::string>> promise,std::shared_ptr<RpcCompletion> completion){
    const auto timeout=rpc_timeout();const auto trace=new_rpc_trace_parent(current_rpc_trace_parent());HelperSignalMask mask;
    return std::async(std::launch::async,[endpoint=std::move(endpoint),request=std::move(request),timeout,promise,completion,trace]{
        RpcTraceContext trace_context(trace);
        try {ClusterClient client(Endpoint::parse(endpoint),timeout);promise->set_value(request(client));}
        catch(...) {promise->set_exception(std::current_exception());}
        // Publish value/exception first: readiness notification cannot race
        // ahead of future state, and it carries no response authority itself.
        completion->notify();
    });
}
struct RpcHandle {
    std::shared_ptr<RpcCompletion> completion=std::make_shared<RpcCompletion>();
    std::shared_ptr<std::promise<std::string>> promise=std::make_shared<std::promise<std::string>>();
    std::future<std::string> future=promise->get_future();
    // Destroy/join the helper before closing its pipe. Captured shared ownership
    // also keeps notification descriptors alive during constructor failure.
    std::future<void> worker;
    std::string response;LemoPgError failure{};int state=0;
    bool explanation=false;
    bool analysis=false;
    RpcHandle(std::string endpoint,std::function<std::string(ClusterClient &)> request,bool explain=false,bool describe=false)
        :worker(launch_rpc(std::move(endpoint),std::move(request),promise,completion)),explanation(explain),analysis(describe){}
    int poll(LemoPgError *out,const char **result) noexcept {
        if(!state && future.wait_for(std::chrono::milliseconds(0))==std::future_status::ready){
            if(guard(&failure,[&]()->void *{
                response=future.get();
                if(explanation || analysis) {
                    require(response.size()<=512*1024 && response.find('\0')==std::string::npos &&
                        (analysis || response.rfind("planning_path ",0)==0),"invalid metadata response");
                    if(analysis)(void)decode_native_analysis_result(response);
                }
                state=1;return this;
            })==nullptr)state=-1;
        }
        if(state==1 && result)*result=response.c_str();if(state<0 && out)*out=failure;return state;
    }
};
struct Context {std::vector<std::string> bindings;};
std::atomic<unsigned> active_sessions{0};
struct Session {
    ClusterClient client;StatementPlan statement;NativeQuery &plan;std::string principal,id,operation=token(),cursor=token();
    uint32_t partitions;ResultLimits limits;Schema schema;ResultBatch batch;
    std::mutex mutex;std::condition_variable wake;std::atomic<bool> stopping{false};
    CancellationSource cancellation;
    bool pg_receipt=false;
    bool ready=false,want=true,opened=false;int failed=0;LemoPgError failure{};
    RpcCompletion completion;
    std::string trace_parent=new_rpc_trace_parent(current_rpc_trace_parent());
    std::thread thread;uint64_t sequence=0,affected=0;

    Session(std::string endpoint,std::string wire,std::string role,uint32_t count,ResultLimits bounds,std::string write_operation={})
        :client(Endpoint::parse(endpoint),rpc_timeout()),statement(decode_statement(wire)),plan(statement.query),principal(std::move(role)),partitions(count),limits(bounds){
        limits.validate();require(partitions && partitions<=10000 && !principal.empty() && principal.size()<=256,"invalid session options");
        if (!write_operation.empty()) {
            require(statement.insert_target.has_value(), "operation identity requires an INSERT target");
            operation = std::move(write_operation);
            pg_receipt = true;
        }
        if(!statement.insert_target)schema=statement_query_schema(plan);
        if(active_sessions.load()>=32)throw GatewayError("54000","too many active business Portals");
        HelperSignalMask mask;thread=std::thread([this]{RpcTraceContext trace_context(trace_parent);run();});++active_sessions;
    }
    ~Session(){{std::lock_guard<std::mutex> lock(mutex);stopping=true;}cancellation.cancel();wake.notify_all();if(thread.joinable())thread.join();--active_sessions;}
    template<class Action> auto call(Action action) -> decltype(action()) {
        if(stopping)throw GatewayError("57014","query cancelled");
        std::exception_ptr last;
        for(int i=0;i<2;++i){if(stopping)throw GatewayError("57014","query cancelled");try{return action();}catch(const NetworkError &){last=std::current_exception();}}
        std::rethrow_exception(last);
    }
    void refresh(){
        std::vector<std::string> names;
        if(const auto *relations=bound_relations(plan)){for(const auto &r:*relations)if(std::find(names.begin(),names.end(),r.table)==names.end())names.push_back(r.table);}
        if(statement.insert_target && std::find(names.begin(),names.end(),statement.insert_target->source_name)==names.end())names.push_back(statement.insert_target->source_name);
        if(names.empty()) {
            require((!plan.native_analysis_only && plan.relational && plan.relational->relations.empty()),
                "source-less plan requires owned literal/empty relation");
            return; // Submission still checks the principal; there is no source to refresh.
        }
        auto bindings=call([&]{return client.read_context(principal,names);});
        require(bindings.size()==names.size(),"read context count mismatch");std::map<std::string,SourceBinding> fixed;
        for(size_t i=0;i<names.size();++i){auto seed=std::move(bindings[i]);require(seed.source_name==names[i],"read context source mismatch");fixed.emplace(names[i],std::move(seed));}
        auto bind=[&](const std::string &name,const Schema &expected,std::optional<SourceSnapshot> &snapshot){
            const auto &seed=fixed.at(name);require(seed.source_schema==expected,"business Schema changed; reprepare the statement after refreshing its foreign table mapping");
            require(!snapshot || (seed.snapshot && snapshot->table_id==seed.snapshot->table_id),"source table identity changed; rebind and reprepare");snapshot=seed.snapshot;
        };
        if(auto *relations=bound_relations(plan))for(auto &r:*relations)bind(r.table,r.definition.schema,r.definition.snapshot);
        if(statement.insert_target)bind(statement.insert_target->source_name,statement.insert_target->source_schema,statement.insert_target->snapshot);
    }
    QueryStatus status(bool wait_terminal=false) {
        // QueryStatus is an idempotent observation/renewal of this identity.
        // A missed response says nothing about the remote execution outcome.
        // Bound consecutive communication failure independently of SQL runtime;
        // only the master can accept renewal or declare an expired consumer.
        const auto deadline=std::chrono::steady_clock::now()+std::chrono::seconds(10);
        auto backoff=std::chrono::milliseconds(50);
        std::string last_transport_error;
        for(;;) {
            if(stopping)throw GatewayError("57014","query cancelled");
            const auto remaining=std::chrono::duration_cast<std::chrono::milliseconds>(
                deadline-std::chrono::steady_clock::now()).count();
            if(remaining<=0)throw NetworkError("QueryStatus unavailable for 10000ms; execution status unknown; last transport error: "+last_transport_error);
            try {
                ClusterClient probe(client.endpoint(),static_cast<int>(std::min<int64_t>(client.timeout_ms(),remaining)));
                auto s=wait_terminal?probe.wait_query(id,static_cast<uint32_t>(std::min(1000,std::max(1,probe.timeout_ms()/2))),
                    CancellationContext{}.with(cancellation.token())):probe.query_status(id,CancellationContext{}.with(cancellation.token()));
                require(s.id==id,"query status identity");
                if(s.state=="failed" || s.state=="cancelled")
                    throw GatewayError(s.sqlstate,s.message.empty()?"remote query cancelled":s.message);
                return s;
            } catch(const NetworkError &error) {
                last_transport_error=std::string(error.what()).substr(0,1024);
                // Retry this observation, not Submit, OpenResult or FetchBatch.
            } catch(const WorkerBusy &error) {
                last_transport_error=std::string(error.what()).substr(0,1024);
                // The master did not acquire its short registry critical section.
            }
            std::unique_lock<std::mutex> lock(mutex);
            const auto delay=std::min(backoff,std::chrono::duration_cast<std::chrono::milliseconds>(
                std::max(deadline-std::chrono::steady_clock::now(),std::chrono::steady_clock::duration::zero())));
            wake.wait_for(lock,delay,[this]{return bool(stopping);});
            backoff=std::min(backoff*2,std::chrono::milliseconds(250));
        }
    }
    using Clock = std::chrono::steady_clock;
    void renew_if_due(Clock::time_point &next_renewal) {
        if(Clock::now()<next_renewal)return;
        status();next_renewal=Clock::now()+std::chrono::seconds(1);
    }
    wire::FetchBatchResponse fetch_next(Clock::time_point &next_renewal) {
        // One Fetch stays in flight while this helper services lease deadlines.
        // Completion owns no PG state and is drained before local state exits.
        for(unsigned attempt=0;;++attempt) {
            bool done=false;
            CancellationSource stop;
            auto future=client.fetch_batch_async(id,cursor,sequence,
                CancellationContext{}.with(cancellation.token()).with(stop.token()),[this,&done] {
                    std::lock_guard<std::mutex> lock(mutex);done=true;wake.notify_all();
                });
            struct Drain {
                Session &session;CancellationSource &stop;bool &done;
                ~Drain() {
                    stop.cancel();std::unique_lock<std::mutex> lock(session.mutex);
                    session.wake.wait(lock,[&] {return done;});
                }
            } drain{*this,stop,done};
            try {
                std::unique_lock<std::mutex> lock(mutex);
                while(!done) {
                    if(stopping)throw Cancelled();
                    wake.wait_until(lock,next_renewal,[&] {return done || bool(stopping);});
                    if(stopping)throw Cancelled();
                    lock.unlock();renew_if_due(next_renewal);lock.lock();
                }
                lock.unlock();
                if(stopping)throw Cancelled();
                return future.get();
            } catch(const NetworkError &) {if(attempt)throw;}
        }
    }
    void execute(){
        {lemo::StartupTrace timing("frontend","frontend.execution_refresh");refresh();}
        if(stopping)throw GatewayError("57014","query cancelled");
        {

            // Preserve master-assigned identity and non-replayed submission.
            const auto assigned=[&] { lemo::StartupTrace timing("frontend","frontend.submit");
                return statement.insert_target?client.submit_write(operation,partitions,principal,statement,pg_receipt):
                client.submit_plan(partitions,principal,plan,true); }();
            {std::lock_guard<std::mutex> lock(mutex);id=assigned;completion.notify();}

        }
        {

            while(status(true).state!="succeeded") {}
        }
        if(statement.insert_target){
            auto result=call([&]{return client.write_result(id);});
            const bool permits_empty_receipt = !statement.overwrite_partitions.empty() ||
                statement.overwrite_scope || statement.cow_delete ||
                (!statement.cow_update && statement.rewrite_files.empty());
            require(result.operation==operation && result.table_id==statement.insert_target->snapshot->table_id &&
                    (result.revision>statement.insert_target->snapshot->catalog_revision ||
                     (permits_empty_receipt && result.rows==0 &&
                      result.revision==statement.insert_target->snapshot->catalog_revision &&
                      result.metadata==statement.insert_target->snapshot->metadata_uri)),"INSERT confirmation mismatch");
            std::lock_guard<std::mutex> lock(mutex);affected=result.rows;batch.end=true;ready=true;completion.notify();return;
        }
        auto d=[&]{return call([&]{return client.open_result(id,cursor,limits);});}();
        require(d.schema==schema && d.limits.rows==limits.rows && d.limits.bytes==limits.bytes,"result descriptor mismatch");opened=true;
        auto next_renewal=Clock::now()+std::chrono::seconds(1);
        for(;;) {
            renew_if_due(next_renewal);
            {
                std::unique_lock<std::mutex> lock(mutex);
                wake.wait_until(lock,next_renewal,[this] {return bool(stopping) || want;});
                if(stopping)break;
                if(!want)continue;
                want=false;
            }
            const auto response=fetch_next(next_renewal);
            auto next=protobuf::from_wire(response.batch(),limits);
            require(next.sequence==sequence && next.columns==schema.size(),"result batch identity/schema mismatch");++sequence;
            {
                std::lock_guard<std::mutex> lock(mutex);
                if(stopping)throw Cancelled();
                batch=std::move(next);ready=true;completion.notify();
            }
        }
    }

    void cleanup() noexcept {
        // A lost Submit response leaves no known query handle. Its consumer
        // lease owns cleanup; never submit again or invent a cancellation ID.
        if(id.empty())return;
        try{client.cancel_query(id);}catch(...){}
        if(opened)try{client.close_result(id,cursor);}catch(...){}
        for(int i=0;i<3;++i)try{client.release_query(id);break;}catch(...){}
    }
    void run() noexcept {
        LemoPgError result{};
        if(guard(&result,[&]()->void *{
            try{execute();}catch(const Cancelled &){throw GatewayError("57014","query cancelled");}catch(const NetworkError &e){if(statement.insert_target)throw GatewayError("08007",std::string("internal INSERT result unknown; operation=")+operation+"; "+e.what());throw;}
            return this;
        })==nullptr){std::lock_guard<std::mutex> lock(mutex);failure=result;failed=-1;completion.notify();}
        cleanup();

    }
};
}
} // namespace lemo
extern "C" {
int lemo_pg_new_identity(char *out,uint32_t capacity,LemoPgError *error) {
    return lemo::guard(error,[&]()->void *{auto id=lemo::token();lemo::require(out && id.size()<capacity,"identity buffer too small");std::memcpy(out,id.c_str(),id.size()+1);return out;})?1:0;
}
void *lemo_pg_ddl_start(const char *endpoint,const char *principal,const char *source,const char *action,
    const char *origin,const char *mapping,const char *operation,const char *table_id,
    const char *column,uint32_t type,uint32_t precision,uint32_t scale,int drop_table,uint32_t namespace_identity,uint32_t owner_identity,const LemoPgField *columns,uint32_t count,uint32_t partition_source,int partition_day,const LemoPgPartitionField *partition_fields,uint32_t partition_count,LemoPgError *error) {
    return lemo::guard(error,[&]()->void *{
        lemo::wire::SchemaControlRequest request;
        lemo::require(endpoint && principal && source && action && origin && mapping && operation && table_id && column,"invalid DDL arguments");
        for(const auto *value:{principal,source,action,origin,mapping,operation,table_id,column})lemo::require(std::strlen(value)<=16384,"DDL argument too large");
        request.set_principal(principal);request.set_source(source);request.set_action(action);request.set_origin(origin);request.set_mapping(mapping);request.set_operation(operation);request.set_table_id(table_id);request.set_column_name(column);request.set_drop_table(drop_table!=0);
        request.mutable_column_type()->set_kind(static_cast<lemo::wire::TypeKindValue>(type));
        request.mutable_column_type()->set_precision(precision);request.mutable_column_type()->set_scale(scale);
        if(namespace_identity) {
            lemo::require(count<=1000 && (!count || columns),"invalid CREATE columns");
            request.mutable_create()->set_namespace_identity(namespace_identity);
            request.mutable_create()->set_owner_identity(owner_identity);
            if (partition_count) {
                lemo::require(partition_fields && partition_count <= count, "invalid CREATE partition fields");
                for (size_t i = 0; i < partition_count; ++i) {
                    auto *field = request.mutable_create()->add_partition_fields();
                    field->set_source_id(partition_fields[i].source_id);
                    field->set_day(partition_fields[i].day != 0);
                }
            } else if (partition_day)
                request.mutable_create()->set_day_partition_source(partition_source);
            else
                request.mutable_create()->set_identity_partition_source(partition_source);
            for(uint32_t i=0;i<count;++i) {
                const auto &column=columns[i];
                auto *field=request.mutable_create()->add_columns();
                field->set_id(column.id);
                field->set_name(column.name);
                field->set_nullable(column.nullable!=0);
                field->mutable_type()->set_kind(static_cast<lemo::wire::TypeKindValue>(column.type));
                field->mutable_type()->set_precision(column.precision);
                field->mutable_type()->set_scale(column.scale);
            }
        }
        return new lemo::RpcHandle(endpoint,[request=std::move(request)](lemo::ClusterClient &client){
            lemo::wire::SchemaControlResponse result;
            try {result=client.call<lemo::wire::SchemaControlResponse>(request,&lemo::wire::Cluster::Stub::SchemaControl);}
            catch(const lemo::RpcStatusError &e){if(e.status.error_code()==grpc::StatusCode::UNIMPLEMENTED)throw lemo::GatewayError("0A000","SQL Schema control unavailable");throw;}
            if(result.has_error())throw lemo::GatewayError(result.error().sqlstate(),result.error().message());
            lemo::require(result.ByteSizeLong()<=1024*1024 && result.items_size()<=1000,"DDL response too large");return result.SerializeAsString();
        });
    });
}
void *lemo_pg_ddl_reply(void *rpc,LemoPgError *error) {
    return lemo::guard(error,[&]()->void *{auto reply=std::make_unique<lemo::wire::SchemaControlResponse>();lemo::require(rpc && reply->ParseFromString(static_cast<lemo::RpcHandle *>(rpc)->response),"invalid DDL reply");return reply.release();});
}
uint32_t lemo_pg_ddl_count(const void *reply) {return reply?static_cast<const lemo::wire::SchemaControlResponse *>(reply)->items_size():0;}
const char *lemo_pg_ddl_text(const void *reply,uint32_t index,uint32_t field) {
    if(!reply || index>=lemo_pg_ddl_count(reply))return "";
    const auto &item=static_cast<const lemo::wire::SchemaControlResponse *>(reply)->items(index);
    if(field==5)return item.create_owner().c_str();
    if(field==4)return item.has_drop()?item.drop().table_id().c_str():item.create_namespace_identity()?item.base().table_id().c_str():"";
    return field==0?item.operation().c_str():field==1?item.mapping().c_str():field==2?item.source().c_str():item.state().c_str();
}
uint32_t lemo_pg_ddl_create_namespace(const void *reply,uint32_t index) {
    if(!reply || index>=lemo_pg_ddl_count(reply))return 0;
    return static_cast<const lemo::wire::SchemaControlResponse *>(reply)->items(index).create_namespace_identity();
}
uint32_t lemo_pg_ddl_create_owner(const void *reply,uint32_t index) {
    if(!reply || index>=lemo_pg_ddl_count(reply))return 0;
    return static_cast<const lemo::wire::SchemaControlResponse *>(reply)->items(index).create_owner_identity();
}
int lemo_pg_ddl_create_superseded(const void *reply,uint32_t index) {
    return reply && index<lemo_pg_ddl_count(reply) &&
        static_cast<const lemo::wire::SchemaControlResponse *>(reply)->items(index).create_superseded();
}
void *lemo_pg_ddl_binding(const void *reply,uint32_t index,int result,LemoPgError *error) {
    return lemo::guard(error,[&]()->void *{
        lemo::require(reply && index<lemo_pg_ddl_count(reply),"missing DDL binding");const auto &item=static_cast<const lemo::wire::SchemaControlResponse *>(reply)->items(index);const auto &read=result?item.result():item.base();
        lemo::wire::SourceBinding binding;binding.set_source_name(item.source());for(const auto &field:read.schema())*binding.add_source_schema()=field;
        auto *snapshot=binding.mutable_snapshot();snapshot->set_table_id(read.table_id());snapshot->set_catalog_revision(read.revision());snapshot->set_metadata_uri(read.metadata());snapshot->set_snapshot_id(read.snapshot());
        auto owned=std::make_unique<lemo::PlanHandle>();owned->binding=lemo::protobuf::from_wire(binding);owned->schema=owned->binding->source_schema;return owned.release();
    });
}
void lemo_pg_ddl_free(void *reply) {delete static_cast<lemo::wire::SchemaControlResponse *>(reply);}
void *lemo_pg_read_context_start(const char *endpoint,const char *principal,
                                   const char *const *sources,uint32_t count,LemoPgError *error) {
    return lemo::guard(error,[&]()->void *{
        lemo::require(endpoint && principal && *principal && std::strlen(principal)<=256 &&
                        sources && count>=1 && count<=129,"invalid read context input");
        std::vector<std::string> names;
        for(uint32_t i=0;i<count;++i){
            lemo::require(sources[i] && *sources[i] && std::strlen(sources[i])<=256,"invalid read context source");
            names.emplace_back(sources[i]);
        }
        return new lemo::RpcHandle(endpoint,[principal=std::string(principal),names=std::move(names)](lemo::ClusterClient &client) {
            std::vector<std::string> bindings;
            for(const auto &binding:client.read_context(principal,names))bindings.push_back(lemo::encode_source_binding(binding));
            return lemo::encode_read_context(bindings); // Local C ABI, never an RPC payload.
        });
    });
}
void *lemo_pg_explain_start(const char *endpoint,const char *wire,const char *principal,
                              uint32_t partitions,LemoPgError *error) {
    return lemo::guard(error,[&]()->void *{
        lemo::require(endpoint && wire && principal && *principal && std::strlen(principal)<=256 &&
            std::strlen(wire)<=512*1024 && partitions>=1 && partitions<=10000,"invalid plan explanation input");
        const auto statement=lemo::decode_statement(wire);
        const auto query=lemo::encode_native_query(statement.query);
        return new lemo::RpcHandle(endpoint,[principal=std::string(principal),wire=query,partitions](lemo::ClusterClient &client) {
            return client.explain_plan(principal,partitions,wire);
        },true);
    });
}
uint64_t lemo_pg_startup_clock_ns(void) {
    if(!lemo_query_trace_enabled())return 0;
    return static_cast<uint64_t>(std::chrono::duration_cast<std::chrono::nanoseconds>(
        std::chrono::steady_clock::now().time_since_epoch()).count());
}
LemoPgStartupCost lemo_pg_startup_cost_begin(void) {
    LemoPgStartupCost result{};result.wall_ns=lemo_pg_startup_clock_ns();
    if(result.wall_ns){rusage u{};if(getrusage(RUSAGE_SELF,&u)==0)result.cpu_ns=
        uint64_t(u.ru_utime.tv_sec+u.ru_stime.tv_sec)*1000000000ULL+uint64_t(u.ru_utime.tv_usec+u.ru_stime.tv_usec)*1000ULL;}
    return result;
}
void lemo_pg_startup_cost_end(const char *phase,LemoPgStartupCost begin,uint64_t bytes,uint32_t slots,uint32_t used) {
    if(!begin.wall_ns)return;const auto end=lemo_pg_startup_cost_begin();
    lemo::capture_log([&] {lemo::LogRecord record("frontend","startup","DEBUG","startup_cost");
        record.field("phase",phase).field("begin_steady_ns",begin.wall_ns).field("duration_ns",end.wall_ns-begin.wall_ns)
            .field("cpu_ns",end.cpu_ns>=begin.cpu_ns?end.cpu_ns-begin.cpu_ns:0).field("requested_bytes",bytes)
            .field("slots",uint64_t(slots)).field("used",uint64_t(used)).field("pid",uint64_t(getpid()));
        lemo::emit_log(std::cerr,std::move(record));});
}
void lemo_pg_startup_phase(const char *phase,uint64_t begin,uint32_t sources,uint32_t blocks) {
    if(!begin)return;
    const auto end=lemo_pg_startup_clock_ns();
    if(!end || end<begin)return;
    lemo::capture_log([&] {
        lemo::LogRecord record("frontend","startup","DEBUG","startup_timing");
        record.field("phase",phase).field("begin_steady_ns",begin).field("duration_ns",end-begin)
            .field("pid",uint64_t(getpid())).field("sources",uint64_t(sources)).field("blocks",uint64_t(blocks))
            .field("completed",uint64_t(1));
        lemo::emit_log(std::cerr,std::move(record));
    });
}
void *lemo_pg_describe_native_start(const char *endpoint,const char *principal,const char *wire,LemoPgError *error) {
    return lemo::guard(error,[&]()->void *{
        lemo::require(endpoint && principal && *principal && std::strlen(principal)<=256 && wire &&
            std::strlen(wire)<=512*1024,"invalid native description input");
        const auto empty=lemo_pg_startup_cost_begin();
        lemo_pg_startup_cost_end("frontend.cost_probe_empty",empty,0,0,0);
        const auto cost=lemo_pg_startup_cost_begin();
        lemo::decode_native_analysis(wire);
        lemo_pg_startup_cost_end("frontend.analysis_request_decode",cost,0,0,0);
        return new lemo::RpcHandle(endpoint,[principal=std::string(principal),wire=std::string(wire)](lemo::ClusterClient &client) {
            return client.describe_native(principal,wire);
        },false,true);
    });
}
// Only an owned analysis handle produced by the validated adapter can use
// this path. Raw string callers retain full decoding in the entry above.
void *lemo_pg_describe_native_plan_start(const char *endpoint,const char *principal,const void *request,LemoPgError *error) {
    return lemo::guard(error,[&]()->void *{
        lemo::require(endpoint && principal && *principal && std::strlen(principal)<=256 && request,"invalid owned native description input");
        const auto &plan=*static_cast<const lemo::PlanHandle *>(request);
        lemo::require(plan.plan.native_analysis_only && !plan.binding && !plan.wire.empty() && plan.wire.size()<=512*1024,"expected owned native analysis handle");
        const auto empty=lemo_pg_startup_cost_begin();
        lemo_pg_startup_cost_end("frontend.cost_probe_empty",empty,0,0,0);
        return new lemo::RpcHandle(endpoint,[principal=std::string(principal),wire=plan.wire](lemo::ClusterClient &client) {
            return client.describe_native(principal,wire);
        },false,true);
    });
}
int lemo_pg_rpc_poll(void *p,const char **response,LemoPgError *error){if(!p)return -1;return static_cast<lemo::RpcHandle *>(p)->poll(error,response);}
int lemo_pg_rpc_wait_fd(const void *p){return p?static_cast<const lemo::RpcHandle *>(p)->completion->descriptors[0]:-1;}
void lemo_pg_rpc_free(void *p){delete static_cast<lemo::RpcHandle *>(p);}
void *lemo_pg_context(const char *wire,LemoPgError *error){return lemo::guard(error,[&]()->void *{lemo::require(wire,"missing read context");auto result=std::make_unique<lemo::Context>();result->bindings=lemo::decode_read_context(wire);for(const auto &s:result->bindings)lemo::decode_source_binding(s);return result.release();});}
uint32_t lemo_pg_context_count(const void *p){return p?static_cast<const lemo::Context *>(p)->bindings.size():0;}
const char *lemo_pg_context_binding(const void *p,uint32_t i){if(!p)return nullptr;const auto &v=static_cast<const lemo::Context *>(p)->bindings;return i<v.size()?v[i].c_str():nullptr;}
void lemo_pg_context_free(void *p){delete static_cast<lemo::Context *>(p);}
void *lemo_pg_session_start(const char *endpoint,const char *wire,const char *principal,uint32_t partitions,uint32_t rows,uint32_t bytes,LemoPgError *error){return lemo::guard(error,[&]()->void *{lemo::require(endpoint && wire && principal,"missing session input");return new lemo::Session(endpoint,wire,principal,partitions,{rows,bytes});});}
void *lemo_pg_write_session_start(const char *endpoint, const char *wire, const char *principal,
    const char *scope, const char *operation, uint32_t partitions, uint32_t rows, uint32_t bytes, LemoPgError *error) {
    return lemo::guard(error,[&]()->void * {
        lemo::require(endpoint && wire && principal, "missing write session input");
        return new lemo::Session(endpoint, wire, principal, partitions, {rows,bytes},
            lemo::scoped_write_operation(scope, operation));
    });
}
void *lemo_pg_write_receipt_start(const char *endpoint, const char *principal,
    const char *scope, const char *operation, LemoPgError *error) {
    return lemo::guard(error,[&]()->void * {
        lemo::require(endpoint && *endpoint && principal, "missing write receipt input");
        lemo::wire::WriteReceiptRequest request;
        request.set_operation(lemo::scoped_write_operation(scope, operation));
        request.set_principal(principal);
        return new lemo::RpcHandle(endpoint,[request=std::move(request), operation=std::string(operation)](lemo::ClusterClient &client) {
            auto result = client.call<lemo::wire::WriteReceiptResponse>(request, &lemo::wire::Cluster::Stub::LookupWriteReceipt);
            if (result.has_error())
                throw lemo::GatewayError(result.error().sqlstate(), result.error().message());
            lemo::require(result.state() == "committed" ? result.has_receipt() &&
                result.receipt().operation() == request.operation() : !result.has_receipt() &&
                (result.state() == "unknown" || result.state() == "preparing" || result.state() == "ready" ||
                 result.state() == "committing" || result.state() == "aborted"), "invalid write receipt");
            if (result.has_receipt()) result.mutable_receipt()->set_operation(operation);
            std::string json;
            google::protobuf::json::PrintOptions options;
            options.preserve_proto_field_names = true;
            options.always_print_fields_with_no_presence = true;
            lemo::require(google::protobuf::json::MessageToJsonString(result, &json, options).ok(), "write receipt encoding failed");
            return json;
        });
    });
}
int lemo_pg_session_wait_fd(const void *p){return p?static_cast<const lemo::Session *>(p)->completion.descriptors[0]:-1;}
int lemo_pg_session_poll(void *p,LemoPgError *error){if(!p)return -1;auto &s=*static_cast<lemo::Session *>(p);std::lock_guard<std::mutex> lock(s.mutex);if(s.failed){if(error)*error=s.failure;return -1;}if(!s.ready)s.completion.reset();return s.ready?1:0;}
uint64_t lemo_pg_session_affected(const void *p){return p?static_cast<const lemo::Session *>(p)->affected:0;}
const char *lemo_pg_session_query_id(void *p){if(!p)return nullptr;auto &s=*static_cast<lemo::Session *>(p);std::lock_guard<std::mutex> lock(s.mutex);return s.id.empty()?nullptr:s.id.c_str();}
const char *lemo_pg_session_operation(const void *p){return p?static_cast<const lemo::Session *>(p)->operation.c_str():nullptr;}
uint32_t lemo_pg_session_rows(const void *p){return p?static_cast<const lemo::Session *>(p)->batch.rows.size():0;}
int lemo_pg_session_end(const void *p){return p && static_cast<const lemo::Session *>(p)->batch.end;}
int lemo_pg_session_cell(const void *p,uint32_t row,uint32_t col,const char **value,uint32_t *bytes){
    if(!p || !value || !bytes)return -1;const auto &batch=static_cast<const lemo::Session *>(p)->batch;
    if(row>=batch.rows.size() || col>=batch.columns)return -1;const auto &cell=batch.rows[row][col];if(!cell){*value=nullptr;*bytes=0;return 0;}
    *value=cell->data();*bytes=cell->size();return 1;
}
void lemo_pg_session_next(void *p){if(!p)return;auto &s=*static_cast<lemo::Session *>(p);{std::lock_guard<std::mutex> lock(s.mutex);s.completion.reset();s.ready=false;s.batch=lemo::ResultBatch{};s.want=true;}s.wake.notify_all();}
void lemo_pg_session_free(void *p){delete static_cast<lemo::Session *>(p);}
}
