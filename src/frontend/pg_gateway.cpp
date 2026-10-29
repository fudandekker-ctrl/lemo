#include "cspark/frontend/pg_bridge.h"
#include "cspark/common/wall_intervals.hpp"
#include "cspark/plan/statement.hpp"
#include "cspark/plan/native_analysis.hpp"
#include "cspark/protocol/write_result.hpp"
#include "cspark/protocol/cluster.hpp"
#include "cspark/protocol/read_context.hpp"
#include "cspark/protocol/query_status.hpp"
#include "cspark/protocol/result_batch.hpp"
#include "cspark/transport/client.hpp"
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

namespace cspark {
namespace {
struct GatewayError:std::runtime_error {std::string state;GatewayError(std::string s,std::string m):std::runtime_error(std::move(m)),state(std::move(s)){} };
void error(CsparkPgError *out,const char *state,const char *message) noexcept {
    if(!out)return;std::strncpy(out->sqlstate,state,5);out->sqlstate[5]=0;std::strncpy(out->message,message,4096);out->message[4096]=0;
}
template<class F> void *guard(CsparkPgError *out,F action) noexcept {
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
    const auto text=std::getenv("CSPARK_PG_RPC_TIMEOUT_MS");
    if (!text || !*text) return 500;
    int value=0;const auto parsed=std::from_chars(text,text+std::strlen(text),value);
    require(parsed.ec==std::errc{} && *parsed.ptr=='\0' && value>=1 && value<=3600000,
            "CSPARK_PG_RPC_TIMEOUT_MS must be 1..3600000");
    return value;
}
std::string quote(const std::string &s){std::ostringstream out;out<<std::quoted(s);return out.str();}
std::string token(){std::random_device random;std::ostringstream out;out<<"pg-"<<getpid()<<"-";for(int i=0;i<4;++i)out<<std::hex<<std::setw(8)<<std::setfill('0')<<random();return out.str();}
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
    void notify() noexcept {
        const char byte=1;ssize_t written;
        do {written=::write(descriptors[1],&byte,1);}while(written<0 && errno==EINTR);
        // EAGAIN already means readable; other failures retain the bounded
        // periodic fallback. Neither notification nor its absence is RPC state.
    }
};
std::future<void> launch_rpc(std::string endpoint,std::string request,
    std::shared_ptr<std::promise<std::string>> promise,std::shared_ptr<RpcCompletion> completion){
    const auto timeout=rpc_timeout();HelperSignalMask mask;
    return std::async(std::launch::async,[endpoint=std::move(endpoint),request=std::move(request),timeout,promise,completion]{
        try {promise->set_value(RpcClient(Endpoint::parse(endpoint),timeout).service(request));}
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
    std::string response;CsparkPgError failure{};int state=0;
    bool explanation=false;
    bool analysis=false;
    RpcHandle(std::string endpoint,std::string request,bool explain=false,bool describe=false)
        :worker(launch_rpc(std::move(endpoint),std::move(request),promise,completion)),explanation(explain),analysis(describe){}
    int poll(CsparkPgError *out,const char **result) noexcept {
        if(!state && future.wait_for(std::chrono::milliseconds(0))==std::future_status::ready){
            if(guard(&failure,[&]()->void *{
                response=future.get();
                if(explanation || analysis) {
                    if(response.rfind("CSPARK_RESULT_ERROR ",0)==0)throw decode_result_error(response);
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
    RpcClient client;StatementPlan statement;BoundPlan &plan;std::string principal,id=token(),cursor=token();
    uint32_t partitions;ResultLimits limits;Schema schema;ResultBatch batch;
    std::mutex mutex;std::condition_variable wake;std::atomic<bool> stopping{false};
    bool ready=false,want=true,opened=false;int failed=0;CsparkPgError failure{};
    std::thread thread;uint64_t sequence=0,affected=0;
    WallIntervals intervals;
    uint64_t refresh_ns=0,submit_ns=0,query_wait_ns=0,open_ns=0,fetch_rpc_ns=0,fetch_calls=0,cleanup_ns=0;
    static uint64_t elapsed(std::chrono::steady_clock::time_point start) {
        return std::chrono::duration_cast<std::chrono::nanoseconds>(std::chrono::steady_clock::now()-start).count();
    }
    Session(std::string endpoint,std::string wire,std::string role,uint32_t count,ResultLimits bounds)
        :client(Endpoint::parse(endpoint),rpc_timeout()),statement(decode_statement(wire)),plan(statement.query),principal(std::move(role)),partitions(count),limits(bounds){
        limits.validate();require(partitions && partitions<=10000 && !principal.empty() && principal.size()<=256,"invalid session options");
        if(!statement.insert_target)schema=statement_query_schema(plan);
        if(active_sessions.load()>=32)throw GatewayError("54000","too many active business Portals");
        HelperSignalMask mask;thread=std::thread([this]{run();});++active_sessions;
    }
    ~Session(){stopping=true;wake.notify_all();if(thread.joinable())thread.join();--active_sessions;}
    std::string call(const std::string &body){
        if(stopping)throw GatewayError("57014","query cancelled");
        std::exception_ptr last;
        for(int i=0;i<2;++i){if(stopping)throw GatewayError("57014","query cancelled");try{return client.service(cluster_request(body));}catch(const NetworkError &){last=std::current_exception();}}
        std::rethrow_exception(last);
    }
    void refresh(){
        std::vector<std::string> names;
        if(const auto *relations=bound_relations(plan)){for(const auto &r:*relations)if(std::find(names.begin(),names.end(),r.table)==names.end())names.push_back(r.table);}
        else names.push_back(plan.source_name);
        if(statement.insert_target && std::find(names.begin(),names.end(),statement.insert_target->source_name)==names.end())names.push_back(statement.insert_target->source_name);
        if(names.empty()) {
            require((plan.graph && plan.graph->operators.version>=35 && plan.graph->operators.inputs.empty()) ||
                (plan.native_query && plan.native_query_version>=18 && !plan.native_analysis_only && plan.relational && plan.relational->relations.empty()),
                "source-less plan requires owned literal/empty relation");
            return; // Submission still checks the principal; there is no source to refresh.
        }
        std::string request="read_context 1 "+quote(principal)+" "+std::to_string(names.size());for(const auto &name:names)request+=' '+quote(name);
        auto bindings=decode_read_context(call(request));require(bindings.size()==names.size(),"read context count mismatch");std::map<std::string,BoundPlan> fixed;
        for(size_t i=0;i<names.size();++i){auto seed=decode_bound_plan(bindings[i]);require(seed.source_name==names[i] && !seed.relational,"read context source mismatch");fixed.emplace(names[i],std::move(seed));}
        auto bind=[&](const std::string &name,const Schema &expected,std::optional<SourceSnapshot> &snapshot){
            const auto &seed=fixed.at(name);require(seed.source_schema==expected,"business Schema changed; reprepare the statement after refreshing its foreign table mapping");snapshot=seed.snapshot;
        };
        if(auto *relations=bound_relations(plan))for(auto &r:*relations)bind(r.table,r.definition.schema,r.definition.snapshot);
        else bind(plan.source_name,plan.source_schema,plan.snapshot);
        if(statement.insert_target)bind(statement.insert_target->source_name,statement.insert_target->source_schema,statement.insert_target->snapshot);
    }
    QueryStatus status(){auto s=decode_query_status(call("query_status "+quote(id)));require(s.id==id,"query status identity");if(s.state=="failed" || s.state=="cancelled")throw GatewayError(s.sqlstate,s.message.empty()?"remote query cancelled":s.message);return s;}
    void execute(){
        auto phase=std::chrono::steady_clock::now();
        refresh();
        refresh_ns=elapsed(phase);intervals.record("refresh",phase);phase=std::chrono::steady_clock::now();
        require(call(std::string(statement.insert_target?"submit_write_plan 1 ":"submit_cursor_plan 1 ")+quote(id)+" "+std::to_string(partitions)+" "+quote(principal)+" "+quote(encode_statement(statement)))=="accepted","plan not accepted");
        submit_ns=elapsed(phase);intervals.record("submit",phase);phase=std::chrono::steady_clock::now();
        for(;;){auto s=status();if(s.state=="succeeded")break;std::unique_lock<std::mutex> lock(mutex);wake.wait_for(lock,std::chrono::milliseconds(25),[this]{return bool(stopping);});}
        query_wait_ns=elapsed(phase);intervals.record("query_wait",phase);
        if(statement.insert_target){
            auto result=decode_write_result(call("write_result 1 "+quote(id)));
            require(result.operation==id && result.table_id==statement.insert_target->snapshot->table_id &&
                    result.revision>statement.insert_target->snapshot->catalog_revision,"INSERT confirmation mismatch");
            std::lock_guard<std::mutex> lock(mutex);affected=result.rows;batch.end=true;ready=true;return;
        }
        phase=std::chrono::steady_clock::now();
        auto d=decode_result_descriptor(call("open_result 1 "+quote(id)+" "+quote(cursor)+" "+std::to_string(limits.rows)+" "+std::to_string(limits.bytes)));
        open_ns=elapsed(phase);intervals.record("open",phase);
        require(d.schema==schema && d.limits.rows==limits.rows && d.limits.bytes==limits.bytes,"result descriptor mismatch");opened=true;
        auto heartbeat=std::chrono::steady_clock::now();
        while(!stopping){
            bool fetch=false;{
                std::unique_lock<std::mutex> lock(mutex);wake.wait_for(lock,std::chrono::milliseconds(100),[this]{return bool(stopping) || want;});
                if(stopping)break;fetch=want;want=false;
            }
            if(fetch){
                phase=std::chrono::steady_clock::now();
                const auto response=call("fetch_batch 2 "+quote(id)+" "+quote(cursor)+" "+std::to_string(sequence));
                fetch_rpc_ns+=elapsed(phase);intervals.record("fetch_rpc",phase);++fetch_calls;
                if(decode_result_pending(response,sequence)) {
                    std::unique_lock<std::mutex> lock(mutex);want=true;
                    wake.wait_for(lock,std::chrono::milliseconds(25),[this]{return bool(stopping);});
                    continue;
                }
                auto next=decode_result_batch(response,limits);
                require(next.sequence==sequence && next.columns==schema.size(),"result batch identity/schema mismatch");++sequence;
                {std::lock_guard<std::mutex> lock(mutex);batch=std::move(next);ready=true;}
            }
            if(std::chrono::steady_clock::now()-heartbeat>=std::chrono::seconds(1)){status();heartbeat=std::chrono::steady_clock::now();}
        }
    }
    void cleanup() noexcept {
        // Always fence the request, even when Submit's response was lost. Every
        // cleanup RPC is bounded; failed cleanup is covered by the remote lease.
        try{client.service(cluster_request("cancel "+quote(id)));}catch(...){}
        if(opened)try{client.service(cluster_request("close_result 1 "+quote(id)+" "+quote(cursor)));}catch(...){}
        for(int i=0;i<3;++i)try{client.service(cluster_request("release "+quote(id)));break;}catch(...){}
    }
    void run() noexcept {
        const auto started=std::chrono::steady_clock::now();
        CsparkPgError result{};
        if(guard(&result,[&]()->void *{
            try{execute();}catch(const NetworkError &e){if(statement.insert_target)throw GatewayError("08007",std::string("internal INSERT result unknown; operation=")+id+"; "+e.what());throw;}
            return this;
        })==nullptr){std::lock_guard<std::mutex> lock(mutex);failure=result;failed=-1;}
        const auto cleanup_started=std::chrono::steady_clock::now();
        cleanup();cleanup_ns=elapsed(cleanup_started);intervals.record("cleanup",cleanup_started);
        intervals.record("session",started);
        if (const auto sink=std::getenv("CSPARK_AQE_TELEMETRY_DIR"); sink && *sink) {
            try {
                const auto directory=std::filesystem::path(sink)/id;
                std::filesystem::create_directories(directory);
                std::ofstream out(directory/"gateway-timings.json");
                out << "{\"version\":1,\"session_ns\":" << elapsed(started)
                    << ",\"refresh_ns\":" << refresh_ns << ",\"submit_ns\":" << submit_ns
                    << ",\"query_wait_ns\":" << query_wait_ns << ",\"open_ns\":" << open_ns
                    << ",\"fetch_rpc_ns\":" << fetch_rpc_ns << ",\"fetch_calls\":" << fetch_calls
                    << ",\"cleanup_ns\":" << cleanup_ns << ",\"timeline\":";
                intervals.write_json(out);out << "}\n";
            } catch (...) {}
        }
    }
};
}
} // namespace cspark
extern "C" {
void *cspark_pg_read_context_start(const char *endpoint,const char *principal,
                                   const char *const *sources,uint32_t count,CsparkPgError *error) {
    return cspark::guard(error,[&]()->void *{
        cspark::require(endpoint && principal && *principal && std::strlen(principal)<=256 &&
                        sources && count>=1 && count<=129,"invalid read context input");
        std::string request="read_context 1 "+cspark::quote(principal)+" "+std::to_string(count);
        for(uint32_t i=0;i<count;++i){
            cspark::require(sources[i] && *sources[i] && std::strlen(sources[i])<=256,"invalid read context source");
            request+=" "+cspark::quote(sources[i]);
        }
        return new cspark::RpcHandle(endpoint,cspark::cluster_request(request));
    });
}
void *cspark_pg_explain_start(const char *endpoint,const char *wire,const char *principal,
                              uint32_t partitions,CsparkPgError *error) {
    return cspark::guard(error,[&]()->void *{
        cspark::require(endpoint && wire && principal && *principal && std::strlen(principal)<=256 &&
            std::strlen(wire)<=512*1024 && partitions>=1 && partitions<=10000,"invalid plan explanation input");
        cspark::decode_bound_plan(wire);
        const auto request="explain_plan 1 "+std::to_string(partitions)+" "+cspark::quote(principal)+" "+cspark::quote(wire);
        return new cspark::RpcHandle(endpoint,cspark::cluster_request(request),true);
    });
}
void *cspark_pg_describe_native_start(const char *endpoint,const char *principal,const char *wire,CsparkPgError *error) {
    return cspark::guard(error,[&]()->void *{
        cspark::require(endpoint && principal && *principal && std::strlen(principal)<=256 && wire &&
            std::strlen(wire)<=512*1024,"invalid native description input");
        cspark::decode_native_analysis(wire);
        const auto request="describe_native 1 "+cspark::quote(principal)+" "+cspark::quote(wire);
        return new cspark::RpcHandle(endpoint,cspark::cluster_request(request),false,true);
    });
}
int cspark_pg_rpc_poll(void *p,const char **response,CsparkPgError *error){if(!p)return -1;return static_cast<cspark::RpcHandle *>(p)->poll(error,response);}
int cspark_pg_rpc_wait_fd(const void *p){return p?static_cast<const cspark::RpcHandle *>(p)->completion->descriptors[0]:-1;}
void cspark_pg_rpc_free(void *p){delete static_cast<cspark::RpcHandle *>(p);}
void *cspark_pg_context(const char *wire,CsparkPgError *error){return cspark::guard(error,[&]()->void *{cspark::require(wire,"missing read context");auto result=std::make_unique<cspark::Context>();result->bindings=cspark::decode_read_context(wire);for(const auto &s:result->bindings)cspark::decode_bound_plan(s);return result.release();});}
uint32_t cspark_pg_context_count(const void *p){return p?static_cast<const cspark::Context *>(p)->bindings.size():0;}
const char *cspark_pg_context_binding(const void *p,uint32_t i){if(!p)return nullptr;const auto &v=static_cast<const cspark::Context *>(p)->bindings;return i<v.size()?v[i].c_str():nullptr;}
void cspark_pg_context_free(void *p){delete static_cast<cspark::Context *>(p);}
void *cspark_pg_session_start(const char *endpoint,const char *wire,const char *principal,uint32_t partitions,uint32_t rows,uint32_t bytes,CsparkPgError *error){return cspark::guard(error,[&]()->void *{cspark::require(endpoint && wire && principal,"missing session input");return new cspark::Session(endpoint,wire,principal,partitions,{rows,bytes});});}
int cspark_pg_session_poll(void *p,CsparkPgError *error){if(!p)return -1;auto &s=*static_cast<cspark::Session *>(p);std::lock_guard<std::mutex> lock(s.mutex);if(s.failed){if(error)*error=s.failure;return -1;}return s.ready?1:0;}
uint64_t cspark_pg_session_affected(const void *p){return p?static_cast<const cspark::Session *>(p)->affected:0;}
const char *cspark_pg_session_id(const void *p){return p?static_cast<const cspark::Session *>(p)->id.c_str():nullptr;}
uint32_t cspark_pg_session_rows(const void *p){return p?static_cast<const cspark::Session *>(p)->batch.rows.size():0;}
int cspark_pg_session_end(const void *p){return p && static_cast<const cspark::Session *>(p)->batch.end;}
int cspark_pg_session_cell(const void *p,uint32_t row,uint32_t col,const char **value,uint32_t *bytes){
    if(!p || !value || !bytes)return -1;const auto &batch=static_cast<const cspark::Session *>(p)->batch;
    if(row>=batch.rows.size() || col>=batch.columns)return -1;const auto &cell=batch.rows[row][col];if(!cell){*value=nullptr;*bytes=0;return 0;}
    *value=cell->data();*bytes=cell->size();return 1;
}
void cspark_pg_session_next(void *p){if(!p)return;auto &s=*static_cast<cspark::Session *>(p);{std::lock_guard<std::mutex> lock(s.mutex);s.ready=false;s.batch=cspark::ResultBatch{};s.want=true;}s.wake.notify_all();}
void cspark_pg_session_free(void *p){delete static_cast<cspark::Session *>(p);}
}
