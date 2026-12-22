#include "lemo/common/wire_namespace.hpp"
#include "lemo/transport/client.hpp"
#include "lemo/transport/detail/grpc.hpp"
#include "download_timeout.hpp"
#include <algorithm>
#include <iomanip>
#include <system_error>

namespace lemo {
namespace fs = std::filesystem;
using namespace transport_detail;
namespace {
void check_artifact_status(const grpc::Status &status,bool idle_expired=false) {
    if(status.error_code()==grpc::StatusCode::UNAVAILABLE ||
        status.error_code()==grpc::StatusCode::DEADLINE_EXCEEDED ||
        (status.error_code()==grpc::StatusCode::CANCELLED && idle_expired))
        throw RetryableNetworkError(status.error_message());
    check_status(status);
}
}
RpcClient::RpcClient(Endpoint endpoint, int timeout_ms) : endpoint_(std::move(endpoint)), timeout_ms_(timeout_ms) {
    require(timeout_ms > 0, "timeout must be positive");
}
std::string RpcClient::health() {
    const auto response = invoke_rpc<wire::HealthResponse, wire::Transport::Stub>(
        endpoint_, timeout_ms_, wire::Empty{}, &wire::Transport::Stub::Health);
    return response.incarnation();
}
NetworkStats RpcClient::stats() {
    const auto response = invoke_rpc<wire::TransportStats, wire::Transport::Stub>(
        endpoint_, timeout_ms_, wire::Empty{}, &wire::Transport::Stub::Stats);
    return {response.files_sent(),response.bytes_sent(),response.executions()};
}
void RpcClient::read_artifact(const std::string &key, uint64_t bytes,
    const std::function<void(const char *,size_t)> &consume,
    const CancellationContext &check_cancelled) {
    if (check_cancelled) check_cancelled();
    require(valid_key(key), "invalid artifact key");
    grpc::ClientContext context;
    context.set_wait_for_ready(true);
    DownloadTimeout progress(context, timeout_ms_);
    // Registration drains before context destruction, including cancellation
    // before stream creation and concurrent cancellation during Finish().
    auto cancellation = check_cancelled.subscribe([&context] { context.TryCancel(); });
    auto stub = stub_for(endpoint_, true);
    wire::ArtifactRequest request;
    request.set_key(key); request.set_expected_bytes(bytes);
    auto reader = stub->Download(&context, request);
    bool finished = false;
    try {
        wire::ArtifactChunk chunk;
        uint64_t remaining = bytes;
        while (true) {
            const bool received=reader->Read(&chunk);
            if(!received)break;
            progress.received();
            if (check_cancelled) check_cancelled();
            require(!chunk.data().empty() && chunk.data().size() <= 65536 && chunk.data().size() <= remaining,
                    "invalid artifact chunk");
            consume(chunk.data().data(),chunk.data().size());
            remaining -= chunk.data().size();
            if (check_cancelled) check_cancelled();
            progress.resume();
        }
        const auto status=reader->Finish();
        finished = true;
        progress.rethrow_error();
        if (check_cancelled) check_cancelled();
        if(!status.ok()) {
            std::string debug=context.debug_error_string();
            std::replace(debug.begin(),debug.end(),'\n',' ');
            if(debug.size()>1024)debug.resize(1024);
            std::ostringstream detail;
            detail<<status.error_message()<<" [artifact_download endpoint="<<std::quoted(endpoint_.str())
                <<" key="<<std::quoted(key)<<" expected="<<bytes<<" received="<<(bytes-remaining)
                <<" statuscode="<<static_cast<int>(status.error_code())
                <<" watchdog_expired="<<(progress.expired()?1:0)
                <<" peer="<<std::quoted(context.peer())<<" debug="<<std::quoted(debug)<<']';
            // Reuse the same status classifier; callbacks and local file errors
            // continue through the original catch/cleanup without translation.
            check_artifact_status(grpc::Status(status.error_code(),detail.str(),status.error_details()),progress.expired());
        }
        require(remaining == 0, "artifact size mismatch");
        if (check_cancelled) check_cancelled();

    } catch (...) {
        context.TryCancel();
        // Local validation/consumer errors must drain this call as well.
        if (!finished) reader->Finish();
        throw;
    }
}

void RpcClient::read_artifacts(const std::vector<ArtifactReadRequest> &requests,
    const std::function<void(size_t,const char *,size_t)> &consume,
    const std::function<void(size_t,std::exception_ptr)> &completed,const CancellationContext &cancelled) {
    cancelled();require(!requests.empty() && requests.size()<=2,"invalid artifact batch count");
    wire::ArtifactBatchRequest request;uint64_t total=0;
    for(const auto &item:requests) {
        require(valid_key(item.key) && item.bytes<=1024*1024-total,"invalid artifact batch size/key");
        total+=item.bytes;auto *part=request.add_artifacts();part->set_key(item.key);part->set_expected_bytes(item.bytes);
    }
    grpc::ClientContext context;context.set_wait_for_ready(true);
    DownloadTimeout progress(context,timeout_ms_);
    auto subscription=cancelled.subscribe([&context]{context.TryCancel();});
    auto stub=stub_for(endpoint_,true);auto reader=stub->DownloadBatch(&context,request);
    std::vector<uint64_t> remaining;for(const auto &item:requests)remaining.push_back(item.bytes);
    size_t slot=0;bool drained=false;
    try {
        wire::ArtifactBatchChunk chunk;
        while(reader->Read(&chunk)) {
            cancelled();progress.received();
            require(slot<requests.size() && chunk.slot()==slot,"invalid artifact batch slot/order");
            if(chunk.end()) {
                require(chunk.data().empty() && chunk.error().size()<=4096 && chunk.status_code()>=0 && chunk.status_code()<=16,
                    "invalid artifact batch end");
                std::exception_ptr error;
                if(chunk.status_code()) {
                    try {check_artifact_status(grpc::Status(static_cast<grpc::StatusCode>(chunk.status_code()),chunk.error()));}
                    catch(...) {error=std::current_exception();}
                } else require(remaining[slot]==0 && chunk.error().empty(),"artifact batch size mismatch");
                const auto done=slot++;completed(done,error);
            } else {
                require(!chunk.status_code() && chunk.error().empty() && !chunk.data().empty() &&
                    chunk.data().size()<=65536 && chunk.data().size()<=remaining[slot],"invalid artifact batch chunk");
                consume(slot,chunk.data().data(),chunk.data().size());remaining[slot]-=chunk.data().size();
            }
            progress.resume();
        }
        const auto status=reader->Finish();drained=true;progress.rethrow_error();cancelled();
        // Older peers reject the new method before emitting any frame. Reuse
        // the single-artifact path without retrying ambiguous network failures.
        if(status.error_code()==grpc::StatusCode::UNIMPLEMENTED && slot==0 && remaining.front()==requests.front().bytes) {
            for(size_t i=0;i<requests.size();++i) {
                std::exception_ptr error;
                try {read_artifact(requests[i].key,requests[i].bytes,[&](const char *data,size_t bytes){consume(i,data,bytes);},cancelled);}
                catch(const NetworkError &){error=std::current_exception();}
                completed(i,error);
            }
            return;
        }
        if(!status.ok() && slot<requests.size())check_artifact_status(status,progress.expired());
        require(slot==requests.size(),"artifact batch missing completion");
    } catch(...) {
        context.TryCancel();if(!drained)reader->Finish();throw;
    }
}

void RpcClient::download(const std::string &key,uint64_t bytes,const fs::path &destination,
    const CancellationContext &check_cancelled,
    const std::function<void(const char *,size_t)> &observe) {
    if(check_cancelled)check_cancelled();
    require(!fs::exists(fs::symlink_status(destination)),"download destination exists");
    const fs::path temporary=destination.parent_path()/(".lemo-download-"+token());
    Socket out(::open(temporary.c_str(),O_WRONLY|O_CREAT|O_EXCL|O_CLOEXEC,0600));
    const auto file_error=[&](const char *operation) {
        return fs::filesystem_error(operation,temporary,std::error_code(errno,std::generic_category()));
    };
    if(out.fd<0)throw file_error("cannot create download destination");
    struct Cleanup {
        const fs::path &path;
        ~Cleanup() {
            std::error_code error;
            fs::remove(path,error);
            if(error)fs::remove(path,error);
        }
    } cleanup{temporary};
    read_artifact(key,bytes,[&](const char *data,size_t size) {
        size_t offset=0;
        while(offset<size) {
            const auto written=::write(out.fd,data+offset,size-offset);
            if(written<0 && errno==EINTR)continue;
            if(written<0)throw file_error("cannot write download");
            require(written>0,"zero-length download write");offset+=static_cast<size_t>(written);
        }
        if(observe)observe(data,size);
    },check_cancelled);
    const auto fd=out.fd;out.fd=-1;
    if(::close(fd)<0)throw file_error("cannot finish download");
    // Both names are in the destination directory. link atomically refuses any
    // existing entry, including one created after the initial fast rejection.
    // Once linked, the caller owns the destination. Staging cleanup must
    // never turn a successful publication into a failed download.
    fs::create_hard_link(temporary,destination);
}

} // namespace lemo
