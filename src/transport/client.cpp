#include "cspark/transport/client.hpp"
#include "grpc_detail.hpp"
#include "download_timeout.hpp"
#include <algorithm>
#include <iomanip>
#include <system_error>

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
            check_status(grpc::Status(status.error_code(),detail.str(),status.error_details()));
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

void RpcClient::download(const std::string &key,uint64_t bytes,const fs::path &destination,
    const CancellationContext &check_cancelled,
    const std::function<void(const char *,size_t)> &observe) {
    if(check_cancelled)check_cancelled();
    require(!fs::exists(fs::symlink_status(destination)),"download destination exists");
    const fs::path temporary=destination.parent_path()/(".cspark-download-"+token());
    Socket out(::open(temporary.c_str(),O_WRONLY|O_CREAT|O_EXCL|O_CLOEXEC,0600));
    const auto file_error=[&](const char *operation) {
        return fs::filesystem_error(operation,temporary,std::error_code(errno,std::generic_category()));
    };
    if(out.fd<0)throw file_error("cannot create download destination");
    struct Cleanup {
        const fs::path &path;
        ~Cleanup() {try {std::error_code ignored;fs::remove(path,ignored);}catch(...) {}}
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
    fs::create_hard_link(temporary,destination);
    fs::remove(temporary);
}

} // namespace cspark
