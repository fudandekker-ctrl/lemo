#include "lemo/common/wire_namespace.hpp"
#include "lemo/transport/rpc_trace.hpp"
#include "lemo/common/query_trace.h"
#include "lemo/common/async_log.hpp"
#include "lemo/common/log_record.hpp"
#include "lemo/transport/server.hpp"
#include "lemo/common/fingerprint.hpp"
#include "lemo/common/cancellation.hpp"
#include "lemo/transport/detail/grpc.hpp"
#include "work_pool.hpp"
#include <iostream>
#include <sys/stat.h>

namespace lemo {
namespace fs = std::filesystem;
using namespace transport_detail;
namespace {
struct FileStamp {
    uint64_t device=0,inode=0,bytes=0;
    int64_t modified=0,modified_ns=0,changed=0,changed_ns=0;
    bool same_content_stamp(const FileStamp &other) const {
        return device==other.device && inode==other.inode && bytes==other.bytes &&
            modified==other.modified && modified_ns==other.modified_ns;
    }
    bool operator==(const FileStamp &other) const {
        return same_content_stamp(other) && changed==other.changed && changed_ns==other.changed_ns;
    }
};
FileStamp file_stamp(const fs::path &path) {
    struct stat value{};
    require(::lstat(path.c_str(),&value)==0 && S_ISREG(value.st_mode),"published artifact is not a regular file");
#ifdef __APPLE__
    const auto modified=value.st_mtimespec,changed=value.st_ctimespec;
#else
    const auto modified=value.st_mtim,changed=value.st_ctim;
#endif
    return {uint64_t(value.st_dev),uint64_t(value.st_ino),uint64_t(value.st_size),
        modified.tv_sec,modified.tv_nsec,changed.tv_sec,changed.tv_nsec};
}
// Callback reactions never perform blocking role or disk operations.
ServerOptions checked_options(ServerOptions options) {
    require(options.connection_limit > 0 && options.connection_limit <= 131072 && options.pending_limit > 0 &&
        options.pending_limit <= options.connection_limit && options.rpc_threads > 0 && options.rpc_threads <= 128 && options.lifecycle_threads > 0 && options.lifecycle_threads <= 128 &&
        options.lifecycle_pending_limit > 0 && options.lifecycle_pending_limit <= options.connection_limit &&
        options.heartbeat_threads <= 128 && (!options.heartbeat_threads ||
            (options.heartbeat_pending_limit > 0 && options.heartbeat_pending_limit <= options.connection_limit)) &&
        options.artifact_read_bytes>=65536 && options.artifact_read_bytes<=1024*1024 && options.artifact_read_bytes%65536==0,
        "invalid RPC server limits");
    return options;
}

}
struct NetworkServer::Impl : wire::Transport::CallbackService {
    Endpoint address;
    fs::path root;
    std::string session = token();
    std::function<uint64_t()> execution_count;
    std::atomic<bool> stopping{false}, recovering{false};
    std::atomic<uint64_t> files_sent{0}, bytes_sent{0}, requests{0};
    std::mutex mutex;
    struct Artifact { fs::path file; uint64_t offset = 0; std::optional<uint64_t> bytes; size_t readers = 0; bool retiring = false; std::shared_ptr<const LogContext> log_context = {}; std::string sha256; FileStamp stamp; FileSegmentList segments; std::shared_ptr<const ManagedBuffer> buffer; };
    std::map<std::string, Artifact> objects;
    std::function<void(const std::string &)> artifact_drained;
    std::atomic<size_t> active{0}, active_files{0};
    ServerOptions options;
    WorkPool controls, lifecycle, files{4};
    std::unique_ptr<WorkPool> heartbeat;
    std::vector<grpc::Service *> services;
    std::unique_ptr<grpc::Server> server;

    Impl(Endpoint bind, const std::string &advertise, fs::path directory,
         ServerOptions config)
        : root(fs::absolute(directory).lexically_normal()),
          options(checked_options(config)), controls(options.rpc_threads, options.pending_limit),
          lifecycle(options.lifecycle_threads, options.lifecycle_pending_limit),
          heartbeat(options.heartbeat_threads ?
              std::make_unique<WorkPool>(options.heartbeat_threads,options.heartbeat_pending_limit) : nullptr) {
        fs::create_directories(root);
        (void)Endpoint::parse(advertise + ":1");
        address = {advertise, bind.port};
        bind_ = std::move(bind);
    }
    Endpoint bind_;
    void release_reader(const std::string &key) noexcept {
        try {
            bool drained = false;
            {
                std::lock_guard<std::mutex> lock(mutex);
                auto found = objects.find(key);
                if (found == objects.end() || !found->second.readers) return;
                drained = !--found->second.readers && found->second.retiring;
            }
            if (drained && artifact_drained) artifact_drained(key);
        } catch (...) { /* Owner retains revoked registration for cleanup retry. */ }
    }
    grpc::ServerUnaryReactor *dispatch(grpc::CallbackServerContext *context,
        std::function<void()> work,RpcDispatch kind=RpcDispatch::Control) {
        auto *reactor = context->DefaultReactor();
        if (recovering) {
            reactor->Finish({grpc::StatusCode::UNAVAILABLE, "server recovering"});
            return reactor;
        }
        if (kind == RpcDispatch::Heartbeat && !heartbeat) {
            reactor->Finish({grpc::StatusCode::INTERNAL,"heartbeat executor not configured"});
            return reactor;
        }
        auto &pool = kind == RpcDispatch::Heartbeat ? *heartbeat :
            kind == RpcDispatch::Lifecycle ? lifecycle : controls;
        if (stopping || !pool.submit([this, context, reactor, work = std::move(work), trace = server_rpc_trace_parent(context)] {
            RpcTraceContext trace_context(trace);
            ++active;
            grpc::Status status;
            if (context->IsCancelled()) status = {grpc::StatusCode::CANCELLED, "request cancelled before dispatch"};
            else try {
                ++requests;
                work();
            } catch (const RpcStatusError &error) { status = error.status; }
            catch (const WorkerBusy &error) { status = {grpc::StatusCode::RESOURCE_EXHAUSTED, error.what()}; }
            catch (const NetworkError &error) { status = {grpc::StatusCode::UNAVAILABLE, error.what()}; }
            catch (const std::exception &error) { status = {grpc::StatusCode::INVALID_ARGUMENT, error.what()}; }
            catch (...) { status = {grpc::StatusCode::INTERNAL, "unknown handler failure"}; }
            --active;
            reactor->Finish(status);
        })) reactor->Finish({grpc::StatusCode::RESOURCE_EXHAUSTED, "RPC dispatch queue full or stopping"});
        return reactor;
    }
    grpc::ServerUnaryReactor *Health(grpc::CallbackServerContext *context,const wire::Empty *,wire::HealthResponse *response) override {
        auto *reactor=context->DefaultReactor();
        if(stopping || recovering)reactor->Finish({grpc::StatusCode::UNAVAILABLE,"server stopping"});
        else {++requests;response->set_incarnation(session);reactor->Finish(grpc::Status::OK);}
        return reactor;
    }
    grpc::ServerUnaryReactor *Stats(grpc::CallbackServerContext *context,const wire::Empty *,wire::TransportStats *response) override {
        return dispatch(context,[this,response] {
            response->set_files_sent(files_sent);response->set_bytes_sent(bytes_sent);
            response->set_executions(execution_count?execution_count():0);
        });
    }

    grpc::ServerUnaryReactor *ProcessInfo(grpc::CallbackServerContext *context,const wire::Empty *,wire::ProcessInfoResponse *response) override {
        auto *reactor=context->DefaultReactor();
        if(stopping || recovering)reactor->Finish({grpc::StatusCode::UNAVAILABLE,"server stopping"});
        else {++requests;response->set_pid(getpid());response->set_incarnation(session);response->set_logging_status(logging_status_json());reactor->Finish(grpc::Status::OK);}
        return reactor;
    }
    struct FileStream : grpc::ServerWriteReactor<wire::ArtifactChunk> {
        Impl &owner;
        std::string key;
        uint64_t remaining, total;
        std::ifstream source;
        FileSegmentList segments;
        std::shared_ptr<const ManagedBuffer> buffer;
        wire::ArtifactChunk chunk;
        std::string buffered;
        size_t cursor=0;
        bool held = false;
        std::atomic<bool> cancelled{false};
        FileStream(Impl &server, const wire::ArtifactRequest &request)
            : owner(server), key(request.key()), remaining(request.expected_bytes()), total(remaining) {
            const auto active=owner.active_files.fetch_add(1);
            if (owner.stopping) {
                Finish({grpc::StatusCode::UNAVAILABLE, "artifact server stopping"});
                return;
            }
            if (active >= 36) {
                Finish({grpc::StatusCode::RESOURCE_EXHAUSTED, "too many artifact streams"});
                return;
            }
            schedule(true);
        }
        void schedule(bool initial) {
            if (!owner.files.submit([this, initial] { next(initial); }))
                Finish({grpc::StatusCode::RESOURCE_EXHAUSTED, "file dispatch queue full"});
        }
        void write_buffered() {
            if(cancelled || owner.stopping){Finish({grpc::StatusCode::CANCELLED,"artifact transfer cancelled"});return;}
            const auto count=std::min<size_t>(buffered.size()-cursor,65536);
            chunk.mutable_data()->assign(buffered.data()+cursor,count);
            cursor+=count;remaining-=count;
            StartWrite(&chunk);
        }
        void next(bool initial) {

            try {
                if (cancelled || owner.stopping) {
                    Finish({grpc::StatusCode::CANCELLED, "artifact transfer cancelled"}); return;
                }
                if (initial) {
                    fs::path file;
                    uint64_t offset = 0;
                    std::optional<uint64_t> bytes;
                    {
                        std::lock_guard<std::mutex> lock(owner.mutex);
                        auto found = owner.objects.find(key);
                        if (!valid_key(key) || found == owner.objects.end() || found->second.retiring) {
                            Finish({grpc::StatusCode::NOT_FOUND, "unknown or retired artifact"}); return;
                        }
                        file = found->second.file; offset = found->second.offset; bytes = found->second.bytes;segments=found->second.segments;buffer=found->second.buffer;
                        ++found->second.readers; held = true;
                    }
                    if(buffer) {
                        if(buffer->size()!=total) { Finish({grpc::StatusCode::DATA_LOSS,"artifact size mismatch"});return; }
                    } else {
                        source.open(file, std::ios::binary);
                        if (!source) { Finish({grpc::StatusCode::DATA_LOSS, "artifact unavailable"}); return; }
                        const auto file_bytes = fs::file_size(file);
                        if (segments ? (!bytes || offset || validate_file_segments(*segments,file_bytes)!=total || *bytes!=total) :
                            (offset>file_bytes || bytes.value_or(file_bytes)>file_bytes-offset || bytes.value_or(file_bytes)!=total)) {
                            Finish({grpc::StatusCode::DATA_LOSS, "artifact size mismatch"}); return;
                        }
                        source.seekg(static_cast<std::streamoff>(offset));
                        if (!source) { Finish({grpc::StatusCode::DATA_LOSS, "artifact seek failed"}); return; }
                    }
                }
                if (!remaining) {
                    ++owner.files_sent; owner.bytes_sent.fetch_add(total);
                    Finish(grpc::Status::OK); return;
                }
                const auto size = static_cast<size_t>(std::min<uint64_t>(remaining,owner.options.artifact_read_bytes));
                buffered.resize(size);cursor=0;
                if(buffer)buffer->read(total-remaining,buffered.data(),size);
                else if(segments) {
                    visit_file_segments(*segments,total-remaining,size,[&](uint64_t physical,uint64_t count,uint64_t copied) {
                        if(cancelled || owner.stopping)throw Cancelled();
                        source.seekg(static_cast<std::streamoff>(physical));
                        source.read(buffered.data()+copied,static_cast<std::streamsize>(count));
                        require(source.gcount()==static_cast<std::streamsize>(count),"artifact changed during segmented download");
                    });
                } else {
                    source.read(buffered.data(),static_cast<std::streamsize>(size));
                    if(source.gcount()!=static_cast<std::streamsize>(size)) {
                        Finish({grpc::StatusCode::DATA_LOSS,"artifact changed during download"});return;
                    }
                }
                write_buffered();
            } catch(const Cancelled &) {
                Finish({grpc::StatusCode::CANCELLED,"artifact transfer cancelled"});
            } catch (const std::exception &error) {
                Finish({grpc::StatusCode::INTERNAL, error.what()});
            }
        }
        void OnWriteDone(bool ok) override {
            if (!ok) { Finish({grpc::StatusCode::CANCELLED, "artifact stream closed"}); return; }
            try {
                if(cursor<buffered.size())write_buffered();
                else if(!remaining) {
                    // No more disk work. Publish stream completion directly
                    // after the last successful write, outside the file queue.
                    ++owner.files_sent;owner.bytes_sent.fetch_add(total);
                    Finish(grpc::Status::OK);
                } else schedule(false);
            }
            catch(const std::exception &error){Finish({grpc::StatusCode::INTERNAL,error.what()});}
        }
        void OnCancel() override { cancelled = true; }
        void OnDone() override {
            if (!held) { --owner.active_files; delete this; return; }
            owner.files.finalize([this] {
                source.close();
                owner.release_reader(key);
                --owner.active_files;
                delete this;
            });
        }
    };
    grpc::ServerWriteReactor<wire::ArtifactChunk> *Download(grpc::CallbackServerContext *,
                                                          const wire::ArtifactRequest *request) override {
        return new FileStream(*this, *request);
    }
    struct BatchStream : grpc::ServerWriteReactor<wire::ArtifactBatchChunk> {
        Impl &owner;std::vector<wire::ArtifactRequest> items;
        size_t slot=0,charged=0,cursor=0;uint64_t remaining=0,total=0;
        bool held=false,ending=false;std::atomic<bool> cancelled{false};
        std::ifstream source;FileSegmentList segments;
        std::shared_ptr<const ManagedBuffer> buffer;
        std::string buffered;wire::ArtifactBatchChunk chunk;
        BatchStream(Impl &server,const wire::ArtifactBatchRequest &request):owner(server) {
            uint64_t bytes=0;
            if(request.artifacts_size()<1 || request.artifacts_size()>2) {
                Finish({grpc::StatusCode::INVALID_ARGUMENT,"invalid artifact batch count"});return;
            }
            for(const auto &item:request.artifacts()) {
                if(!valid_key(item.key()) || item.expected_bytes()>1024*1024-bytes) {
                    Finish({grpc::StatusCode::INVALID_ARGUMENT,"invalid artifact batch size/key"});return;
                }
                bytes+=item.expected_bytes();items.push_back(item);
            }
            charged=items.size();
            if(owner.active_files.fetch_add(charged)+charged>36 || owner.stopping) {
                Finish({grpc::StatusCode::RESOURCE_EXHAUSTED,"too many artifact blocks or stopping"});return;
            }
            schedule();
        }
        void schedule() {
            if(!owner.files.submit([this]{next();}))
                Finish({grpc::StatusCode::RESOURCE_EXHAUSTED,"file dispatch queue full"});
        }
        void release_block() {
            source.close();source.clear();buffer.reset();segments.reset();buffered.clear();cursor=0;
            if(held){owner.release_reader(items[slot].key());held=false;}
        }
        void end(const grpc::Status &status) {
            chunk.Clear();chunk.set_slot(static_cast<uint32_t>(slot));chunk.set_end(true);
            chunk.set_status_code(static_cast<int>(status.error_code()));
            chunk.set_error(status.error_message().substr(0,4096));ending=true;StartWrite(&chunk);
        }
        void write_buffered() {
            if(cancelled || owner.stopping){Finish({grpc::StatusCode::CANCELLED,"artifact transfer cancelled"});return;}
            const auto count=std::min<size_t>(buffered.size()-cursor,65536);
            chunk.Clear();chunk.set_slot(static_cast<uint32_t>(slot));chunk.mutable_data()->assign(buffered.data()+cursor,count);
            cursor+=count;remaining-=count;StartWrite(&chunk);
        }
        void next() {
            try {
                if(ending) {
                    if(chunk.status_code()==0){++owner.files_sent;owner.bytes_sent.fetch_add(total);}
                    release_block();--charged;--owner.active_files;++slot;ending=false;
                }
                if(cancelled || owner.stopping){Finish({grpc::StatusCode::CANCELLED,"artifact transfer cancelled"});return;}
                if(slot==items.size()){Finish(grpc::Status::OK);return;}
                if(!held) {
                    total=remaining=items[slot].expected_bytes();fs::path file;uint64_t offset=0;std::optional<uint64_t> bytes;
                    {
                        std::lock_guard<std::mutex> lock(owner.mutex);
                        const auto found=owner.objects.find(items[slot].key());
                        if(found==owner.objects.end() || found->second.retiring) {
                            end({grpc::StatusCode::NOT_FOUND,"unknown or retired artifact"});return;
                        }
                        file=found->second.file;offset=found->second.offset;bytes=found->second.bytes;
                        segments=found->second.segments;buffer=found->second.buffer;++found->second.readers;held=true;
                    }
                    if(buffer) {
                        if(buffer->size()!=total){end({grpc::StatusCode::DATA_LOSS,"artifact size mismatch"});return;}
                    } else {
                        source.open(file,std::ios::binary);
                        if(!source){end({grpc::StatusCode::DATA_LOSS,"artifact unavailable"});return;}
                        const auto file_bytes=fs::file_size(file);
                        if(segments?(!bytes || offset || validate_file_segments(*segments,file_bytes)!=total || *bytes!=total):
                            (offset>file_bytes || bytes.value_or(file_bytes)>file_bytes-offset || bytes.value_or(file_bytes)!=total)) {
                            end({grpc::StatusCode::DATA_LOSS,"artifact size mismatch"});return;
                        }
                        source.seekg(static_cast<std::streamoff>(offset));
                        if(!source){end({grpc::StatusCode::DATA_LOSS,"artifact seek failed"});return;}
                    }
                }
                if(!remaining){end(grpc::Status::OK);return;}
                const auto size=static_cast<size_t>(std::min<uint64_t>(remaining,owner.options.artifact_read_bytes));
                buffered.resize(size);cursor=0;
                if(buffer)buffer->read(total-remaining,buffered.data(),size);
                else if(segments)visit_file_segments(*segments,total-remaining,size,[&](uint64_t physical,uint64_t count,uint64_t copied) {
                    if(cancelled || owner.stopping)throw Cancelled();
                    source.seekg(static_cast<std::streamoff>(physical));source.read(buffered.data()+copied,static_cast<std::streamsize>(count));
                    require(source.gcount()==static_cast<std::streamsize>(count),"artifact changed during segmented download");
                });
                else {
                    source.read(buffered.data(),static_cast<std::streamsize>(size));
                    if(source.gcount()!=static_cast<std::streamsize>(size)){end({grpc::StatusCode::DATA_LOSS,"artifact changed during download"});return;}
                }
                write_buffered();
            } catch(const Cancelled &){Finish({grpc::StatusCode::CANCELLED,"artifact transfer cancelled"});}
            catch(const std::exception &error){end({grpc::StatusCode::INTERNAL,error.what()});}
        }
        void OnWriteDone(bool ok) override {
            if(!ok){Finish({grpc::StatusCode::CANCELLED,"artifact stream closed"});return;}
            try {if(ending || cursor==buffered.size())schedule();else write_buffered();}
            catch(const std::exception &error){Finish({grpc::StatusCode::INTERNAL,error.what()});}
        }
        void OnCancel() override {cancelled=true;}
        void OnDone() override {
            owner.files.finalize([this]{if(slot<items.size())release_block();owner.active_files.fetch_sub(charged);delete this;});
        }
    };
    grpc::ServerWriteReactor<wire::ArtifactBatchChunk> *DownloadBatch(grpc::CallbackServerContext *,
        const wire::ArtifactBatchRequest *request) override {return new BatchStream(*this,*request);}
    void start(const std::function<void()> &recover) {
        require(!stopping && !server, "server already started or stopped");
        grpc::ServerBuilder builder;
        install_rpc_trace(builder);
        builder.SetMaxReceiveMessageSize(static_cast<int>(metadata_limit + 1024));
        builder.SetMaxSendMessageSize(static_cast<int>(metadata_limit + 1024));
        // Each advertised endpoint identifies exactly one live incarnation.
        builder.AddChannelArgument(GRPC_ARG_ALLOW_REUSEPORT, 0);
        builder.AddChannelArgument(GRPC_ARG_MAX_CONCURRENT_STREAMS, 128);
        builder.AddChannelArgument(GRPC_ARG_MAX_ALLOWED_INCOMING_CONNECTIONS, static_cast<int>(options.connection_limit));
        int port = 0;
        builder.AddListeningPort(bind_.str(), grpc::InsecureServerCredentials(), &port);
        builder.RegisterService(this);
        for (auto *service : services) builder.RegisterService(service);
        recovering = bool(recover);
        server = builder.BuildAndStart();
        require(bool(server) && port > 0, "cannot start gRPC server");
        address.port = static_cast<uint16_t>(port);
        if (recover) {
            try { recover(); }
            catch (...) { stop(); join(); throw; }
            recovering = false;
        }
        const auto temporary = root / "endpoint.tmp";
        { std::ofstream out(temporary); out << address.str() << ' ' << session << '\n'; }
        fs::rename(temporary, root / "endpoint");
    }
    void stop() {
        if (!stopping.exchange(true) && server) server->Shutdown(std::chrono::system_clock::now());
    }
    void join() {
        if (server) server->Wait();
        // Business owners can destroy their locks/state after join returns.
        // gRPC OnDone has queued every finalizer, but does not run it itself.
        controls.wait_idle(); lifecycle.wait_idle();
        if (heartbeat) heartbeat->wait_idle();
        files.wait_idle();
    }
    ~Impl() { stop(); join(); }
};
NetworkServer::NetworkServer(Endpoint bind, std::string host, fs::path root,
                           ServerOptions options)
    : impl_(std::make_unique<Impl>(bind, host, std::move(root), options)) {}
NetworkServer::~NetworkServer() = default;
Endpoint NetworkServer::endpoint() const { return impl_->address; }
std::string NetworkServer::incarnation() const { return impl_->session; }
ConnectionStats NetworkServer::connection_stats() const {
    return {impl_->requests.load(), impl_->active.load(), impl_->active_files.load()};
}
void NetworkServer::set_execution_counter(std::function<uint64_t()> executions) {
    impl_->execution_count=std::move(executions);
}
void NetworkServer::add_service(grpc::Service *service) {
    require(service && !impl_->server, "register service before start");
    impl_->services.push_back(service);
}
grpc::ServerUnaryReactor *NetworkServer::dispatch(grpc::CallbackServerContext *context,
    std::function<void()> work, RpcDispatch kind) {
    return impl_->dispatch(context,std::move(work),kind);
}

void NetworkServer::publish(const std::string &key, const fs::path &file, std::shared_ptr<const LogContext> log_context) {
    publish_segments({{key, file, 0, {}, std::move(log_context)}});
}
void NetworkServer::publish_segment(const std::string &key, const fs::path &file, uint64_t offset, uint64_t bytes,
    std::shared_ptr<const LogContext> log_context) {
    publish_segments({{key, file, offset, bytes, std::move(log_context)}});
}
void NetworkServer::publish_buffer(const std::string &key,std::shared_ptr<const ManagedBuffer> buffer,
        std::string sha256,std::shared_ptr<const LogContext> context) {
    require(bool(buffer),"missing managed artifact buffer");
    const auto bytes=buffer->size();
    publish_segments({{key,{},0,bytes,std::move(context),std::move(sha256),{},std::move(buffer)}});
}
void NetworkServer::publish_batch(const std::vector<std::pair<std::string, fs::path>> &files) {
    std::vector<ArtifactPublication> publications;
    publications.reserve(files.size());
    for (const auto &file : files) publications.push_back({file.first, file.second, 0, {}});
    publish_segments(publications);
}
void NetworkServer::publish_segments(const std::vector<ArtifactPublication> &files) {
    require(!files.empty(), "empty publication batch");
    std::map<std::string, Impl::Artifact> staged;
    for (const auto &file : files) {
        require(valid_key(file.key), "invalid published artifact key");
        if(file.buffer)require(file.file.empty() && !file.offset && !file.segments && file.bytes &&
            *file.bytes==file.buffer->size(),"invalid managed artifact bounds");
        else require(fs::is_regular_file(file.file),"invalid published file");
        const auto size = file.buffer ? file.buffer->size() : fs::file_size(file.file);
        require(file.segments ? (file.bytes && !file.offset && validate_file_segments(*file.segments,size)==*file.bytes) :
            (file.offset<=size && file.offset<=uint64_t(INT64_MAX) && file.bytes.value_or(size)<=size-file.offset),
            "invalid published segment bounds");
        require(file.sha256.empty() || (file.sha256.size()==64 && file.sha256.find_first_not_of("0123456789abcdef")==std::string::npos),
            "invalid immutable artifact receipt");
        require(staged.emplace(file.key, Impl::Artifact{file.file, file.offset, file.bytes, 0, false, file.log_context,
            file.sha256,(file.buffer || file.sha256.empty())?FileStamp{}:file_stamp(file.file),file.segments,file.buffer}).second,
            "duplicate artifact key in batch");
    }
    std::lock_guard<std::mutex> lock(impl_->mutex);
    for (const auto &file : staged)
        require(!impl_->objects.count(file.first), "artifact key already registered");
    impl_->objects.merge(staged);
}

bool NetworkServer::erase_artifacts(const std::string &prefix) {
    std::lock_guard<std::mutex> lock(impl_->mutex);
    bool drained = true;
    for (auto it = impl_->objects.lower_bound(prefix);
         it != impl_->objects.end() && it->first.compare(0,prefix.size(),prefix)==0;) {
        it->second.retiring = true;
        if (it->second.readers) { drained = false; ++it; }
        else it = impl_->objects.erase(it);
    }
    return drained;
}
std::optional<LocalArtifact> NetworkServer::acquire_local_artifact(const std::string &key,uint64_t expected_bytes,
        const std::function<void()> &check_cancelled, const std::function<void(std::string_view)> &observe) {
    if(check_cancelled)check_cancelled();
    require(valid_key(key),"invalid local artifact key");
    // The lease must outlive the lock on exceptional paths: its release may lock
    // transport again and notify the Worker outside that lock.
    struct Lease {
        Impl *owner;std::string key;bool admitted=false;
        ~Lease(){if(admitted)owner->release_reader(key);}
    };
    auto lease=std::make_shared<Lease>();lease->owner=impl_.get();lease->key=key;
    std::unique_lock<std::mutex> lock(impl_->mutex);
    const auto found=impl_->objects.find(key);
    if(impl_->stopping || found==impl_->objects.end() || found->second.retiring)return {};
    auto &object=found->second;
    const auto size=object.bytes ? *object.bytes : fs::file_size(object.file);
    require(size==expected_bytes,"local artifact size differs");
    const auto before=(object.buffer || object.sha256.empty()) ? FileStamp{} : file_stamp(object.file);
    require(object.buffer || object.sha256.empty() || before.same_content_stamp(object.stamp),
        "immutable local artifact changed after publication");
    LocalArtifact result{object.file,object.offset,size,lease,object.sha256,object.segments,object.buffer};
    // Equal file stamps are not content proof: same-size writes can share
    // a timestamp tick, including when mtime has been restored.
    const bool verify=!object.buffer && !object.sha256.empty();
    ++object.readers;lease->admitted=true;
    lock.unlock();
    if(verify) {
        // Hold the original reader while checking the published logical bytes.
        // The publication stamp stays fixed. Link/unlink may change ctime
        // between reads, but all stamp fields must be stable during this scan.
        const auto fingerprint=result.segments ? fingerprint_local_segments(result.file,*result.segments,check_cancelled,observe) :
            fingerprint_local_segment(result.file,result.offset,result.bytes,check_cancelled,observe);
        require(fingerprint.sha256==result.sha256 && file_stamp(result.file)==before,
            "immutable local artifact changed after publication");
    }
    return result;
}
void NetworkServer::set_artifact_drained_handler(std::function<void(const std::string &)> handler) {
    impl_->artifact_drained = std::move(handler);
}
void NetworkServer::start(std::function<void()> recover) { start_logging(); impl_->start(recover); }
void NetworkServer::stop() { impl_->stop(); }
void NetworkServer::join() { impl_->join(); }
void NetworkServer::wait() { impl_->join(); }
} // namespace lemo
