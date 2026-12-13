#pragma once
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

namespace lemo::pg_detail {
struct GatewayError:std::runtime_error {std::string state;GatewayError(std::string s,std::string m):std::runtime_error(std::move(m)),state(std::move(s)){} };
inline void error(LemoPgError *out,const char *state,const char *message) noexcept {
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
inline void require(bool ok,const char *message){if(!ok)throw GatewayError("0A000",message);}
inline int rpc_timeout() {
    const auto text=lemo::get_environment("LEMO_FRONTEND_PG_RPC_TIMEOUT_MS");
    if (!text || !*text) return 500;
    int value=0;const auto parsed=std::from_chars(text,text+std::strlen(text),value);
    require(parsed.ec==std::errc{} && *parsed.ptr=='\0' && value>=1 && value<=3600000,
            "LEMO_FRONTEND_PG_RPC_TIMEOUT_MS must be 1..3600000");
    return value;
}
inline std::string token(){std::random_device random;std::ostringstream out;out<<"pg-"<<getpid()<<"-";for(int i=0;i<4;++i)out<<std::hex<<std::setw(8)<<std::setfill('0')<<random();return out.str();}
inline std::string scoped_write_operation(const char *scope, const char *operation) {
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
inline std::future<void> launch_rpc(std::string endpoint,std::function<std::string(ClusterClient &)> request,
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
} // namespace lemo::pg_detail
