#include "cspark/transport/client.hpp"
#include "grpc_detail.hpp"
#include <atomic>
#include <algorithm>
#include <iomanip>

namespace cspark {
namespace fs = std::filesystem;
using namespace transport_detail;
RpcClient::RpcClient(Endpoint endpoint, int timeout_ms) : endpoint_(std::move(endpoint)), timeout_ms_(timeout_ms) {
    require(timeout_ms > 0, "timeout must be positive");
}
std::string RpcClient::health() {
    wire::HealthResponse response;
    unary(endpoint_,timeout_ms_,[&](auto channel,auto &context){return wire::Transport::NewStub(channel)->Health(&context,wire::Empty{},&response);});
    return response.incarnation();
}
NetworkStats RpcClient::stats() {
    wire::TransportStats response;
    unary(endpoint_,timeout_ms_,[&](auto channel,auto &context){return wire::Transport::NewStub(channel)->Stats(&context,wire::Empty{},&response);});
    return {response.files_sent(),response.bytes_sent(),response.executions()};
}
void RpcClient::read_artifact(const std::string &key, uint64_t bytes,
    const std::function<void(const char *,size_t)> &consume,
    const std::function<void()> &check_cancelled) {
    if (check_cancelled) check_cancelled();
    require(valid_key(key), "invalid artifact key");
    const auto started=std::chrono::steady_clock::now();
    grpc::ClientContext context;
    context.set_wait_for_ready(true);
    // A large artifact has an idle-progress timeout, not a short whole-file
    // deadline. The watchdog also bounds connection/header waits.
    struct ProgressTimeout {
        grpc::ClientContext &context;
        std::mutex mutex;
        std::condition_variable changed;
        std::chrono::steady_clock::time_point progress = std::chrono::steady_clock::now();
        bool done = false;
        std::atomic<bool> expired{false};
        std::thread thread;
        ProgressTimeout(grpc::ClientContext &value, int timeout) : context(value), thread([this, timeout] {
            std::unique_lock<std::mutex> lock(mutex);
            while (!done) {
                const auto expires = progress + std::chrono::milliseconds(timeout);
                if (changed.wait_until(lock, expires) == std::cv_status::timeout &&
                    !done && std::chrono::steady_clock::now() >= progress + std::chrono::milliseconds(timeout)) {
                    expired.store(true);
                    context.TryCancel(); return;
                }
            }
        }) {}
        void received() {
            std::lock_guard<std::mutex> lock(mutex);
            progress = std::chrono::steady_clock::now(); changed.notify_one();
        }
        ~ProgressTimeout() {
            { std::lock_guard<std::mutex> lock(mutex); done = true; }
            changed.notify_one(); thread.join();
        }
    } progress(context, timeout_ms_);
    const auto phase_ms=[&]{return std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now()-started).count();};
    RpcLookupTrace lookup;
    const auto stub_begin_ms=phase_ms();
    auto stub = stub_for(endpoint_, true, &lookup);
    const auto stub_ready_ms=phase_ms();
    int64_t call_begin_ms=-1,reader_ready_ms=-1,first_read_complete_ms=-1,first_data_ms=-1;
    wire::ArtifactRequest request;
    request.set_key(key); request.set_expected_bytes(bytes);
    try {
        call_begin_ms=phase_ms();
        auto reader = stub->Download(&context, request);
        reader_ready_ms=phase_ms();
        wire::ArtifactChunk chunk;
        uint64_t remaining = bytes;
        bool first_read=true;
        while (true) {
            const bool received=reader->Read(&chunk);
            if(first_read){first_read_complete_ms=phase_ms();first_read=false;}
            if(!received)break;
            if(first_data_ms<0)first_data_ms=phase_ms();
            progress.received();
            if (check_cancelled) check_cancelled();
            require(!chunk.data().empty() && chunk.data().size() <= 65536 && chunk.data().size() <= remaining,
                    "invalid artifact chunk");
            consume(chunk.data().data(),chunk.data().size());
            remaining -= chunk.data().size();
        }
        const auto status=reader->Finish();
        if(!status.ok()) {
            std::string debug=context.debug_error_string();
            std::replace(debug.begin(),debug.end(),'\n',' ');
            if(debug.size()>1024)debug.resize(1024);
            std::ostringstream detail;
            detail<<status.error_message()<<" [artifact_download endpoint="<<std::quoted(endpoint_.str())
                <<" key="<<std::quoted(key)<<" expected="<<bytes<<" received="<<(bytes-remaining)
                <<" statuscode="<<static_cast<int>(status.error_code())
                <<" watchdog_expired="<<(progress.expired.load()?1:0)
                <<" stub_begin_ms="<<stub_begin_ms<<" stub_ready_ms="<<stub_ready_ms
                <<" cache_hit="<<lookup.cache_hit<<" cache_lock_ms="<<lookup.lock_wait_ms
                <<" cache_eviction_ms="<<lookup.eviction_ms<<" channel_create_ms="<<lookup.create_ms
                <<" evicted_endpoint="<<std::quoted(lookup.evicted_endpoint)
                <<" call_begin_ms="<<call_begin_ms<<" reader_ready_ms="<<reader_ready_ms
                <<" first_read_complete_ms="<<first_read_complete_ms<<" first_data_ms="<<first_data_ms
                <<" elapsed_ms="<<std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now()-started).count()
                <<" peer="<<std::quoted(context.peer())<<" debug="<<std::quoted(debug)<<']';
            // Reuse the same status classifier; callbacks and local file errors
            // continue through the original catch/cleanup without translation.
            check_status(grpc::Status(status.error_code(),detail.str(),status.error_details()));
        }
        require(remaining == 0, "artifact size mismatch");
        if (check_cancelled) check_cancelled();

    } catch (...) {
        context.TryCancel();

        throw;
    }
}

void RpcClient::download(const std::string &key,uint64_t bytes,const fs::path &destination,
    const std::function<void()> &check_cancelled) {
    if(check_cancelled)check_cancelled();
    const fs::path temporary=destination.string()+".download";
    require(!fs::exists(destination),"download destination exists");
    std::ofstream out(temporary,std::ios::binary|std::ios::trunc);
    require(bool(out),"cannot create download destination");
    try {
        read_artifact(key,bytes,[&](const char *data,size_t size) {
            out.write(data,static_cast<std::streamsize>(size));require(bool(out),"cannot write download");
        },check_cancelled);
        out.close();require(bool(out),"cannot finish download");fs::rename(temporary,destination);
    } catch(...) {
        out.close();std::error_code ignored;fs::remove(temporary,ignored);throw;
    }
}

} // namespace cspark
