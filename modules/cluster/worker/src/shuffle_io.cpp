#include "lemo/common/environment.hpp"
#include "lemo/common/query_trace.h"
#include "lemo/common/rpc_trace.hpp"
#include "shuffle_inputs.hpp"
#include "output_file.hpp"
#include <cstring>
#include <array>
#include <cstdlib>
#include <fcntl.h>
#include <unistd.h>
#include "lemo/protocol/log_context.hpp"
#include "lemo/worker/shuffle_io.hpp"
#include "staging_cleanup.hpp"
#include "lemo/transport/client.hpp"
#include "lemo/transport/grpc.hpp"
#include "lemo/worker/client.hpp"
#include <algorithm>
#include <atomic>
#include <thread>
#include <chrono>
#include <map>
#include <optional>
#include <sstream>
#include <iomanip>
#include <fstream>
#include <set>
#include <tuple>
#include <type_traits>
#include <limits>
#include "lemo/common/cancellation.hpp"
#include "lemo/storage/immutable_file.hpp"

namespace lemo {
MaterializedShuffleMode parse_materialized_shuffle_mode(const std::string &value) {
    if (value == "direct") return MaterializedShuffleMode::Direct;
    if (value == "consolidated") return MaterializedShuffleMode::Consolidated;
    throw std::invalid_argument("Shuffle storage must be direct or consolidated");
}
std::vector<MaterializedShuffleBlock> materialize_shuffle_outputs(const TaskSpec &spec,
    const ResultManifest &manifest, const CancellationContext &check_cancelled,
    MaterializedShuffleMode mode,
    const std::vector<std::string> &written_hashes,
    std::vector<MaterializedShuffleBlock> written_blocks) {
    // Preserve publication error precedence for a malformed manifest.
    validate_result_layout(spec, manifest);
    check_cancelled();
    if (mode != MaterializedShuffleMode::Direct && mode != MaterializedShuffleMode::Consolidated)
        throw std::invalid_argument("invalid Shuffle storage mode");
    if(written_blocks.size()!=manifest.outputs.size() || written_hashes.size()!=written_blocks.size())
        throw std::runtime_error("incomplete direct Shuffle receipts");
    std::map<std::filesystem::path,std::vector<FileSegment>> spans;
    for(size_t i=0;i<written_blocks.size();++i) {
        check_cancelled();const auto &block=written_blocks[i];const auto &output=manifest.outputs[i];
        if(empty_shuffle_output(spec,output)) {
            if(!block.file.empty() || block.offset || block.bytes || block.segmented || block.segments ||
                block.sha256!=empty_sha256() || block.sha256!=written_hashes[i])
                throw std::runtime_error("invalid empty Shuffle receipt");
            continue;
        }
        if(block.buffer) {
            if(!block.file.empty() || block.offset || block.segmented || block.segments ||
                block.bytes!=output.bytes || block.buffer->size()!=block.bytes ||
                block.sha256!=written_hashes[i] || block.sha256.size()!=64 ||
                block.sha256.find_first_not_of("0123456789abcdef")!=std::string::npos)
                throw std::runtime_error("invalid managed Shuffle receipt");
            continue;
        }
        if(block.file.parent_path()!=spec.output_directory || block.bytes!=output.bytes ||
            block.sha256!=written_hashes[i] || block.sha256.size()!=64 ||
            block.sha256.find_first_not_of("0123456789abcdef")!=std::string::npos)
            throw std::runtime_error("invalid direct Shuffle receipt");
        const auto size = worker_detail::regular_output_file_size(block.file);
        if(!size || block.offset>uint64_t(INT64_MAX) || block.bytes>uint64_t(INT64_MAX)-block.offset)
            throw std::runtime_error("invalid direct Shuffle receipt");
        if(block.segments) {
            if(!block.segmented || block.offset || validate_file_segments(*block.segments,*size)!=block.bytes)
                throw std::runtime_error("invalid scattered Shuffle receipt");
            auto &parts=spans[block.file];parts.insert(parts.end(),block.segments->begin(),block.segments->end());
        } else spans[block.file].push_back({0,block.offset,block.bytes});
        if(!block.segmented && (block.offset || block.file!=output.path))
            throw std::runtime_error("invalid direct Shuffle file");
        if(block.segmented && mode!=MaterializedShuffleMode::Consolidated)
            throw std::runtime_error("unexpected Shuffle container receipt");
    }
    for(auto &file:spans) {
        auto &parts=file.second;std::sort(parts.begin(),parts.end(),[](const auto &a,const auto &b){return a.offset<b.offset;});
        uint64_t end=0;
        for(const auto &part:parts) {
            if(part.offset!=end || part.bytes>uint64_t(INT64_MAX)-end)throw std::runtime_error("Shuffle segments overlap or have gaps");
            end+=part.bytes;
        }
        if(std::filesystem::file_size(file.first)!=end)throw std::runtime_error("direct Shuffle output missing or resized");
    }
    return written_blocks;
}

namespace {
struct ReadLease {
    std::function<void()> release;
    bool active = false;
    ~ReadLease() { if (active) release(); }
};
}
struct BroadcastInputCache::Impl {
    struct Entry {
        LogContext context;
        std::filesystem::path directory;
        std::vector<BroadcastInputLease> blocks;
        uint64_t disk_bytes = 0;
        size_t demands = 0;
        bool loading = true, ready = false, removing = false, evicting = false, cleanup_reported = false;
        CancellationSource cancellation;
        std::exception_ptr failure;
        std::optional<size_t> failed_block;
        CancellationEvent changed;
        std::thread loader;
        ~Entry() { if(loader.joinable())loader.join(); }
    };
    using Key = std::tuple<std::string,std::string,std::string>;
    std::filesystem::path root;
    LogContext context;
    uint64_t capacity, used = 0, next = 0;
    bool stopping = false;
    std::mutex mutex;
    std::map<Key,std::shared_ptr<Entry>> entries;
    std::set<Key> retired;
    Impl(std::filesystem::path directory, uint64_t bytes, LogContext log_context)
        : root(std::filesystem::absolute(directory).lexically_normal()), context(std::move(log_context)), capacity(bytes) {
        std::filesystem::create_directories(root.parent_path());
        if(!std::filesystem::create_directory(root))throw std::invalid_argument("broadcast cache requires a new private directory");
    }
    ~Impl() {
        {
            std::lock_guard<std::mutex> lock(mutex);stopping=true;
            for(auto &item:entries)item.second->cancellation.cancel();
        }
        // No loader outlives the read budget, cache, or payload reservations.
        for(auto &item:entries)if(item.second->loader.joinable())item.second->loader.join();
        entries.clear();
        const auto error=worker_detail::remove_private_files(root);
        if(error)worker_detail::log_cleanup_error(root,error,context);
    }
    size_t identity_count() const {
        // A resident retired object and its tombstone are one identity. Reserve
        // its retirement slot at admission, so a full cache can still destroy it.
        return entries.size()+std::count_if(retired.begin(),retired.end(),
            [&](const auto &key) {return !entries.count(key);});
    }
    bool erase(const Key &key, std::unique_lock<std::mutex> &lock) {
        auto it=entries.find(key);if(it==entries.end())return true;
        if(it->second->loading || it->second->removing || it->second.use_count()!=1)return false;
        auto entry=it->second;entry->removing=true;
        lock.unlock();
        const auto error=worker_detail::remove_private_files(entry->directory);
        if(error && !entry->cleanup_reported)worker_detail::log_cleanup_error(entry->directory,error,entry->context);
        lock.lock();
        if(error) {entry->removing=false;entry->cleanup_reported=true;return false;}
        used-=entry->disk_bytes;entries.erase(key);return true;
    }
    bool release(const std::string *query) {
        std::unique_lock<std::mutex> lock(mutex);
        std::vector<Key> keys;
        const Key first{query ? *query : std::string{}, {}, {}};
        auto it = query ? entries.lower_bound(first) : entries.begin();
        for (; it != entries.end(); ++it) {
            if (query && std::get<0>(it->first) != *query) break;
            if (!query && !it->second->evicting) continue;
            it->second->evicting = true;
            if (query) it->second->cancellation.cancel();
            keys.push_back(it->first);
        }
        bool done=true;
        for(const auto &key:keys)if(!erase(key,lock))done=false;
        // The server has already fenced this query and drained its Attempts.
        if (query && done) {
            auto mark = retired.lower_bound(first);
            while (mark != retired.end() && std::get<0>(*mark) == *query) mark = retired.erase(mark);
        }
        return done;
    }
};
BroadcastInputCache::BroadcastInputCache(std::filesystem::path root, uint64_t bytes, LogContext context)
    : impl_(std::make_unique<Impl>(std::move(root),bytes,std::move(context))) {}
BroadcastInputCache::~BroadcastInputCache() = default;

std::shared_ptr<worker_detail::ShuffleInputBlock> borrow_local_shuffle_input(NetworkServer &server,
        const ShuffleReadRequest &request,const CancellationContext &check,
        const std::shared_ptr<worker_detail::ShuffleInputStore> &memory) {
    check();
    if(request.source.owner.str()!=server.endpoint().str() || request.source.origin!=InputOrigin::ExchangeOutput)return {};
    try {
        // File-backed artifacts already pass through the digest reader. Only
        // reserve on its first chunk, never for resident or spilled buffers.
        std::shared_ptr<worker_detail::LocalInputSnapshot> snapshot;
        uint64_t seen = 0;
        std::function<void(std::string_view)> stage;
        if (memory) stage = [&](std::string_view chunk) {
            if (chunk.size() > request.source.bytes - seen)
                throw std::runtime_error("local Shuffle verification exceeded selected size");
            if (!seen) snapshot = memory->try_snapshot(request.source.bytes);
            if (snapshot && !snapshot->write(chunk.data(), seen, chunk.size())) snapshot.reset();
            seen += chunk.size();
        };
        auto local=server.acquire_local_artifact(request.source.key,request.source.bytes,check,stage);
        if(!local)return {};
        const auto actual=[&]() -> FileFingerprint {
            if(!local->sha256.empty())return {local->bytes,local->sha256};
            if(!local->buffer)return local->segments ? fingerprint_local_segments(local->file,*local->segments,check,stage) :
                fingerprint_local_segment(local->file,local->offset,local->bytes,check,stage);
            FingerprintStream hash;std::vector<char> scratch(65536);
            for(uint64_t offset=0;offset<local->bytes;) {
                check();const auto bytes=std::min<uint64_t>(scratch.size(),local->bytes-offset);
                local->buffer->read(offset,scratch.data(),bytes);hash.append(scratch.data(),bytes);offset+=bytes;
            }
            return hash.finish();
        }();
        if(actual.bytes!=request.source.bytes || actual.sha256!=request.expected_sha256)
            throw ShuffleFetchFailure(request.input,"local Shuffle input digest differs from selected output");
        if (snapshot && seen != actual.bytes) throw std::runtime_error("incomplete local Shuffle snapshot");
        auto block = std::make_shared<worker_detail::ShuffleInputBlock>();
        block->snapshot = std::move(snapshot);
        block->bytes=local->bytes;block->local=std::move(*local);
        if (block->local.buffer) worker_detail::bind_local_buffer_reader(*block, memory);
        return block;
    } catch(const Cancelled &) {throw;}
    catch(const std::bad_alloc &) {throw;}
    catch(const std::exception &error) {
        check();if(request.source.fallback_key.empty())throw ShuffleFetchFailure(request.input,error.what());
        return {};
    }
}

std::optional<BroadcastObjectLease> BroadcastInputCache::acquire(const RemoteTask &task, const BroadcastObject &object,
    ShuffleReadBudget &budget, std::shared_ptr<worker_detail::ShuffleInputStore> memory,
    const CancellationContext &check_cancelled, const LogContext &context,const LocalShuffleInputResolver &local) {
    check_cancelled();
    if(task.spec.identity.query_id.empty() || object.id.empty() || object.version!=broadcast_version(task,object))
        throw std::invalid_argument("broadcast object requires selected content identity");
    for(const auto &block:object.blocks) {
        const auto &source=task.files.at(block.input);
        const auto &digest=task.input_sha256.at(block.input);
        if(source.origin!=InputOrigin::ExchangeOutput || digest.size()!=64 || digest.find_first_not_of("0123456789abcdef")!=std::string::npos)
            throw std::invalid_argument("broadcast object requires selected Exchange block proof");
    }
    const Impl::Key key{task.spec.identity.query_id,object.id,object.version};
    std::shared_ptr<Impl::Entry> entry;
    bool created=false,local_checked=!local,prepared=false;
    std::vector<ShuffleReadRequest> requests;
    std::vector<std::shared_ptr<worker_detail::ShuffleInputBlock>> local_blocks;
    {
        std::unique_lock<std::mutex> lock(impl_->mutex);
        if(impl_->stopping)throw Cancelled();
        if(impl_->retired.count(key))throw std::runtime_error("broadcast object version retired");
        while(true) {
            if(impl_->stopping)throw Cancelled();
            if(impl_->retired.count(key))throw std::runtime_error("broadcast object version retired");
            const auto found=impl_->entries.find(key);
            if(found!=impl_->entries.end()) {
                if(found->second->evicting || found->second->removing)return {};
                entry=found->second;
                break;
            }
            if(!prepared) {
                // Hits and loading waiters do not need private loading requests.
                // Construct outside the cache lock, then repeat identity/lifecycle
                // and same-key admission checks before borrowing or reserving.
                lock.unlock();
                requests.reserve(object.blocks.size());
                for(const auto &block:object.blocks) {
                    requests.push_back({block.input,task.files.at(block.input),{},task.input_sha256.at(block.input)});
                    if (const auto found = task.input_checks.find(block.input); found != task.input_checks.end())
                        requests.back().output_check = found->second;
                }
                local_blocks.resize(requests.size());prepared=true;
                lock.lock();continue;
            }
            if(!local_checked) {
                // Borrow/check outside the cache lock: cancellation and artifact
                // lifetime use the Worker's locks, in the established order.
                lock.unlock();
                for(size_t i=0;i<requests.size();++i)local_blocks[i]=local(requests[i],check_cancelled);
                check_cancelled();lock.lock();local_checked=true;continue;
            }
            if(impl_->next==UINT64_MAX)return {};
            const bool metadata_full=impl_->identity_count()>=4096;
            if(std::count_if(impl_->entries.begin(),impl_->entries.end(),
                [](const auto &item){return item.second->loading;})>=64)return {};
            if(!metadata_full) {
                entry=std::make_shared<Impl::Entry>();
                entry->context=context;entry->context.query_id=task.spec.identity.query_id;
                entry->context.stage_id.reset();entry->context.task_id.reset();entry->context.attempt_id.reset();entry->context.stage_round.reset();
                entry->directory=impl_->root/std::to_string(impl_->next++);
                for(size_t i=0;i<requests.size();++i) {
                    BroadcastInputLease block;
                    block.local=local_blocks[i];
                    if(!block.local && memory)block.memory=memory->allocate(requests[i].source.bytes);
                    if(!block.local && !block.memory) {
                        if(requests[i].source.bytes>UINT64_MAX-entry->disk_bytes)throw std::runtime_error("broadcast byte count overflow");
                        entry->disk_bytes+=requests[i].source.bytes;
                        block.path=entry->directory/(std::to_string(i)+".parquet");
                    }
                    entry->blocks.push_back(std::move(block));
                }
            }
            const bool disk_full=entry && entry->disk_bytes>impl_->capacity-impl_->used;
            const bool wants_memory=entry && memory && std::any_of(entry->blocks.begin(),entry->blocks.end(),
                [](const auto &block){return !block.local && !block.memory;});
            const auto can_evict = [&](const auto &item) {
                const auto &value=item.second;
                if(value->loading || value->evicting || value->removing || value.use_count()!=1)return false;
                if(metadata_full)return !impl_->retired.count(item.first);
                if (disk_full && value->disk_bytes > 0) return true;
                return wants_memory && std::any_of(value->blocks.begin(),value->blocks.end(),
                    [](const auto &block){return bool(block.memory);});
            };
            const auto victim = metadata_full || disk_full || wants_memory
                ? std::find_if(impl_->entries.begin(), impl_->entries.end(), can_evict)
                : impl_->entries.end();
            if(victim!=impl_->entries.end()) {
                const auto old=victim->first;
                victim->second->evicting=true;
                // Drop tentative memory reservations before deleting an idle
                // copy. erase performs IO unlocked: restart every check after it,
                // including retirement, same-key admission and both quotas.
                entry.reset();
                impl_->erase(old,lock);
                lock.unlock();check_cancelled();lock.lock();
                continue;
            }
            if(metadata_full || disk_full)return {};
            impl_->entries.emplace(key,entry);impl_->used+=entry->disk_bytes;created=true;
            break;
        }
        ++entry->demands;
        if(created && std::all_of(entry->blocks.begin(),entry->blocks.end(),[](const auto &block){return bool(block.local);})) {
            // Local blocks were already borrowed and verified before admission.
            // Publish under the same cache lock; there is no remote loader work.
            entry->loading=false;entry->ready=true;
        } else if(created) {
            auto *state=impl_.get();auto *value=entry.get();
            try {
                entry->loader=std::thread([state,value,requests=std::move(requests),&budget,
                    check=CancellationContext{}.with(value->cancellation.token())] {
                    std::exception_ptr failure;std::optional<size_t> failed;
                    try {
                        std::vector<ShuffleReadRequest> remote;
                        for(size_t i=0;i<requests.size();++i) {
                            check();if(value->blocks[i].local)continue;
                            auto request=requests[i];request.memory=value->blocks[i].memory;
                            request.destination=value->blocks[i].path;
                            if(!request.memory)std::filesystem::create_directories(value->directory);
                            remote.push_back(std::move(request));
                        }
                        try {ShuffleReader{}.fetch_many(remote,budget,check,{});}
                        catch(const ShuffleFetchFailure &error) {
                            const auto found=std::find_if(requests.begin(),requests.end(),[&](const auto &r){return r.input==error.input;});
                            if(found!=requests.end())failed=std::distance(requests.begin(),found);
                            throw;
                        }
                        check();
                    } catch(...) {failure=std::current_exception();}
                    std::lock_guard<std::mutex> lock(state->mutex);
                    value->failure=failure;value->failed_block=failed;value->loading=false;value->ready=!failure;
                    if(failure)value->evicting=true;
                    value->changed.notify_all();
                });
            } catch(...) {
                --entry->demands;impl_->used-=entry->disk_bytes;impl_->entries.erase(key);throw;
            }
        }
    }
    // Each caller owns its demand, not the loader. Cancelling the first caller
    // cannot cancel a load still needed by another waiter.
    const auto leave=[&] {
        std::lock_guard<std::mutex> lock(impl_->mutex);
        if(!--entry->demands && entry->loading) {entry->cancellation.cancel();entry->evicting=true;}
    };
    try {
        auto waiting=check_cancelled.with(entry->cancellation.token()).subscribe(entry->changed.notifier());
        std::unique_lock<std::mutex> lock(impl_->mutex);
        while(entry->loading) {
            const auto generation=entry->changed.version();
            lock.unlock();check_cancelled();lock.lock();
            if(impl_->retired.count(key))throw std::runtime_error("broadcast object version retired");
            if(entry->cancellation.cancelled())throw Cancelled();
            if(entry->loading)entry->changed.wait(lock,generation);
        }
        lock.unlock();check_cancelled();lock.lock();
        if(impl_->retired.count(key))throw std::runtime_error("broadcast object version retired");
        const auto failure=entry->failure;const auto failed=entry->failed_block;
        if(failure) {
            lock.unlock();
            if(failed) {
                try {std::rethrow_exception(failure);}catch(const ShuffleFetchFailure &error) {
                    throw ShuffleFetchFailure(object.blocks.at(*failed).input,error.what());
                }
            }
            std::rethrow_exception(failure);
        }
        BroadcastObjectLease result;
        for(auto block:entry->blocks) {block.hold=entry;block.downloaded=created && !block.local;result.blocks.push_back(std::move(block));}
        lock.unlock();leave();return result;
    } catch(...) {leave();throw;}
}

std::vector<std::optional<BroadcastObjectLease>> BroadcastInputCache::acquire_many(const RemoteTask &task,
        ShuffleReadBudget &budget,std::shared_ptr<worker_detail::ShuffleInputStore> memory,
        const CancellationContext &check_cancelled,const LogContext &context,const LocalShuffleInputResolver &local) {
    check_cancelled();
    std::vector<std::optional<BroadcastObjectLease>> result(task.broadcasts.size());
    if(result.empty())return result;
    if(result.size()==1) {
        result[0]=acquire(task,task.broadcasts[0],budget,std::move(memory),check_cancelled,context,local);return result;
    }
    std::atomic<size_t> next{0};std::atomic<bool> stopped{false};
    CancellationSource group_cancel;
    std::exception_ptr failure,launch_failure;
    const auto check=check_cancelled.with(group_cancel.token());
    const auto parent=current_rpc_trace_parent();
    const auto run=[&] {
        RpcTraceContext trace(parent);
        try {
            for(;;) {
                check();const auto index=next.fetch_add(1);if(index>=result.size())break;
                result[index]=acquire(task,task.broadcasts[index],budget,memory,check,context,local);
            }
        } catch(...) {if(!stopped.exchange(true)){failure=std::current_exception();group_cancel.cancel();}}
    };
    std::vector<std::thread> workers;workers.reserve(std::min<size_t>(4,result.size())-1);
    try {
        // The caller already waits for the group; let it acquire one lane.
        for(size_t worker=1;worker<std::min<size_t>(4,result.size());++worker)workers.emplace_back(run);
        run();
    } catch(...) {launch_failure=std::current_exception();stopped=true;group_cancel.cancel();}
    for(auto &worker:workers)worker.join();
    check_cancelled();
    if(launch_failure)std::rethrow_exception(launch_failure);
    if(failure)std::rethrow_exception(failure);
    return result;
}

bool BroadcastInputCache::unpersist(const std::string &query, const std::string &id, const std::string &version) {
    std::unique_lock<std::mutex> lock(impl_->mutex);const Impl::Key key{query,id,version};
    const auto found=impl_->entries.find(key);
    if(found!=impl_->entries.end())found->second->evicting=true;
    return impl_->erase(key,lock);
}
bool BroadcastInputCache::destroy(const std::string &query, const std::string &id, const std::string &version) {
    std::unique_lock<std::mutex> lock(impl_->mutex);const Impl::Key key{query,id,version};
    if(!impl_->retired.count(key) && !impl_->entries.count(key) && impl_->identity_count()>=4096)
        throw std::runtime_error("broadcast retirement budget exceeded");
    impl_->retired.insert(key);
    const auto found=impl_->entries.find(key);
    if(found!=impl_->entries.end()) {found->second->evicting=true;found->second->cancellation.cancel();}
    return impl_->erase(key,lock);
}
bool BroadcastInputCache::release_query(const std::string &query) {return impl_->release(&query);}
bool BroadcastInputCache::reap_failed() {return impl_->release(nullptr);}

namespace {
void check_failed_shuffle_output(const ShuffleReadRequest &request, const CancellationContext &cancelled) {
    if (!request.output_check || !request.source.fallback_key.empty()) return;
    cancelled();
    auto state = ShuffleOutputState::Unknown;
    try {
        state = NetworkClient(request.output_check->tracker,500).check_shuffle_output(request.output_check->block,cancelled);
    } catch (const NetworkError &) { /* Uncertainty preserves the ordinary transfer retry. */ }
      catch (const RpcStatusError &) { /* Unsupported/retired/unknown RPC qualification is inconclusive. */ }
      catch (const WorkerBusy &) { /* Control-plane admission is not output revocation. */ }
    cancelled();
    if (state == ShuffleOutputState::Revoked)
        throw ShuffleFetchFailure(request.input,"selected Shuffle output revoked by Master");
}
void download_shuffle_file(const ShuffleReadRequest &request,const Endpoint &owner,const std::string &key,
    const CancellationContext &check) {
    if (request.expected_sha256.empty()) {
        RpcClient(owner,3000).download(key,request.source.bytes,request.destination,check);
        return;
    }
    FingerprintStream fingerprint;
    RpcClient(owner,3000).download(key,request.source.bytes,request.destination,check,
        [&](const char *data,size_t bytes){fingerprint.append(data,bytes);});
    const auto actual=fingerprint.finish();check();
    if(actual.bytes!=request.source.bytes || actual.sha256!=request.expected_sha256) {
        std::error_code ignored;std::filesystem::remove(request.destination,ignored);
        throw NetworkError("Shuffle input digest differs from selected output");
    }
}
void download_shuffle_memory(const ShuffleReadRequest &request,const Endpoint &owner,const std::string &key,
    const CancellationContext &check) {
    uint64_t position=0;FingerprintStream hash;
    RpcClient(owner,3000).read_artifact(key,request.source.bytes,[&](const char *data,size_t bytes) {
        if(position>request.memory->bytes || bytes>request.memory->bytes-position)
            throw NetworkError("Shuffle memory input size differs");
        std::memcpy(request.memory->memory.get()+position,data,bytes);hash.append(data,bytes);position+=bytes;
    },check);
    const auto actual=hash.finish();check();
    if(actual.bytes!=request.source.bytes || actual.sha256!=request.expected_sha256)
        throw NetworkError("Shuffle input digest differs from selected output");
}
// Two independent sinks: the wire batch never concatenates Parquet files or
// shares their digest/publication identity. Temporary files stay RAII-owned.
void download_shuffle_batch(const std::array<const ShuffleReadRequest *,2> &requests,const Endpoint &owner,
    const std::array<std::string,2> &keys,const CancellationContext &check,
    const std::function<void(size_t,std::exception_ptr)> &finished) {
    struct Sink {
        const ShuffleReadRequest &request;
        std::optional<FingerprintStream> hash;
        uint64_t position=0;
        int fd=-1;std::filesystem::path temporary;
        explicit Sink(const ShuffleReadRequest &value):request(value) {
            if (!request.expected_sha256.empty()) hash.emplace();
        }
        void cleanup() {
            if(fd>=0){::close(fd);fd=-1;}
            if(!temporary.empty()){std::error_code ignored;std::filesystem::remove(temporary,ignored);temporary.clear();}
        }
        ~Sink(){cleanup();}
        void open() {
            if(request.memory || fd>=0)return;
            if(std::filesystem::exists(std::filesystem::symlink_status(request.destination)))throw std::runtime_error("download destination exists");
            auto name=(request.destination.parent_path()/".lemo-download-XXXXXX").string();
            fd=::mkstemp(name.data());if(fd>=0){temporary=name;if(::fcntl(fd,F_SETFD,FD_CLOEXEC)<0)throw std::filesystem::filesystem_error("cannot protect download descriptor",temporary,std::error_code(errno,std::generic_category()));}
            if(fd<0)throw std::filesystem::filesystem_error("cannot create download destination",temporary,std::error_code(errno,std::generic_category()));
        }
        void append(const char *data,size_t bytes) {
            if(position>request.source.bytes || bytes>request.source.bytes-position)throw NetworkError("Shuffle input size differs");
            if(request.memory) {
                if(position>request.memory->bytes || bytes>request.memory->bytes-position)throw NetworkError("Shuffle memory input size differs");
                std::memcpy(request.memory->memory.get()+position,data,bytes);
            } else {
                open();size_t offset=0;
                while(offset<bytes) {
                    const auto count=::write(fd,data+offset,bytes-offset);
                    if(count<0 && errno==EINTR)continue;
                    if(count<=0)throw std::filesystem::filesystem_error("cannot write download",temporary,std::error_code(errno?errno:EIO,std::generic_category()));
                    offset+=static_cast<size_t>(count);
                }
            }
            if (hash) hash->append(data,bytes);
            position+=bytes;
        }
        void finish() {
            if (position != request.source.bytes || (hash && hash->finish().sha256 != request.expected_sha256))
                throw NetworkError("Shuffle input digest differs from selected output");
            if(request.memory)return;
            open();const auto closing=fd;fd=-1;
            if(::close(closing)<0 || ::link(temporary.c_str(),request.destination.c_str())<0)
                throw std::filesystem::filesystem_error("cannot finish download",request.destination,std::error_code(errno,std::generic_category()));
        }
    };
    std::array<Sink,2> sinks{{Sink(*requests[0]),Sink(*requests[1])}};
    std::array<bool,2> done{{false,false}},notified{{false,false}};std::array<std::exception_ptr,2> errors{};
    const auto complete=[&](size_t slot,std::exception_ptr error) {
        if(done[slot])return;
        if(!error)try {check();sinks[slot].finish();check();}catch(...) {error=std::current_exception();}
        done[slot]=true;errors[slot]=error;
        // Keep the final logical permit through Finish()/cancellation drain.
        // Failed primary locations are also requeued only after that drain.
        if(slot==0 && (!error || requests[slot]->source.fallback_key.empty())){notified[slot]=true;finished(slot,error);}
    };
    try {
        RpcClient(owner,3000).read_artifacts({{keys[0],requests[0]->source.bytes},{keys[1],requests[1]->source.bytes}},
            [&](size_t slot,const char *data,size_t bytes){sinks[slot].append(data,bytes);},
            [&](size_t slot,std::exception_ptr error){complete(slot,error);},check);
    } catch(...) {
        const auto error=std::current_exception();
        for(size_t slot=0;slot<2;++slot)if(!done[slot]){done[slot]=true;errors[slot]=error;}
    }
    for(auto &sink:sinks)sink.cleanup();
    for(size_t slot=0;slot<2;++slot)if(!notified[slot])finished(slot,errors[slot]);
}

}
struct ShuffleReadBudget::Executor {
    static constexpr size_t none=std::numeric_limits<size_t>::max();
    using Clock = std::chrono::steady_clock;
    static constexpr unsigned max_transfer_retries = 3;
    static constexpr auto transfer_retry_wait = std::chrono::seconds(5);
    struct Source {std::string owner;size_t first=none,last=none;Clock::time_point ready={};};
    struct Link {size_t next=none,primary=none,backup=none;bool fallback=false;unsigned transfer_retries=0;};
    struct Batch : std::enable_shared_from_this<Batch> {
        const std::vector<ShuffleReadRequest> &requests;
        CancellationContext cancelled;
        std::function<void(uint32_t,bool)> finished;
        const std::string trace=current_rpc_trace_parent();
        std::atomic<bool> stopped{false};
        CancellationSource cancellation;
        std::exception_ptr failure;
        size_t remaining,active=0,running=0,source_cursor=0; // budget mutex
        Batch *previous=nullptr,*next=nullptr; // Intrusive ring, borrowed until caller drains.
        std::vector<Source> sources;
        std::vector<Link> links;
        bool retain_read;
        std::shared_ptr<void> hold;
        Batch(const std::vector<ShuffleReadRequest> &reads,CancellationContext check,
            std::function<void(uint32_t,bool)> done,bool retain)
            :requests(reads),cancelled(std::move(check)),finished(std::move(done)),
             remaining(reads.size()),links(reads.size()),retain_read(retain) {
            // Index the caller's existing backlog, not another global job queue.
            // Prepare all primary/fallback groups before lending state to readers.
            std::map<std::string,size_t> owners;
            const auto source=[&](const Endpoint &endpoint) {
                auto key=endpoint.str();auto found=owners.find(key);
                if(found!=owners.end())return found->second;
                const auto index=sources.size();owners.emplace(key,index);
                sources.push_back({std::move(key)});return index;
            };
            for(size_t i=0;i<reads.size();++i) {
                links[i].primary=source(reads[i].source.owner);
                if(!reads[i].source.fallback_key.empty())links[i].backup=source(reads[i].source.fallback);
                enqueue(i,false);
            }
        }
        void enqueue(size_t index,bool fallback) noexcept {
            auto &link=links[index];link.fallback=fallback;link.next=none;
            auto &source=sources[fallback?link.backup:link.primary];
            if(source.last!=none)links[source.last].next=index;else source.first=index;
            source.last=index;
        }
        void pop(Source &source) noexcept {
            source.first=links[source.first].next;if(source.first==none)source.last=none;
        }
    };
    struct Job {std::shared_ptr<Batch> batch;size_t index;Source *source;bool fallback;bool owner_counted=true;};
    static_assert(std::is_nothrow_copy_constructible<Job>::value &&
        std::is_nothrow_move_constructible<Job>::value && std::is_nothrow_move_assignable<Job>::value,
        "preallocated queue operations must not allocate or throw");
    ShuffleReadBudget &budget;
    std::vector<Job> pending;
    size_t admitted=0,running=0,batches=0;
    uint64_t busy_retries=0;
    Batch *cursor=nullptr; // Last admitted batch; the next scan starts at cursor->next.
    std::map<std::string,size_t> owner_admitted;
    size_t batch_share() const {return std::min<size_t>(4,std::max<size_t>(1,budget.pending_reads_/2));}
    size_t owner_share() const {return std::min<size_t>(budget.owner_limit_,std::max<size_t>(1,budget.pending_reads_/2));}
    void add(Batch &batch) noexcept {
        if(!cursor) {batch.next=batch.previous=&batch;cursor=&batch;}
        else {
            batch.previous=cursor->previous;batch.next=cursor;
            cursor->previous->next=&batch;cursor->previous=&batch;
        }
        ++batches;
    }
    void remove(Batch &batch) noexcept {
        if(batch.next==&batch)cursor=nullptr;
        else {
            batch.previous->next=batch.next;batch.next->previous=batch.previous;
            if(cursor==&batch)cursor=batch.previous;
        }
        --batches;
    }
    void release_owner(Job &job) noexcept {
        if(!job.owner_counted)return;
        auto owner=owner_admitted.find(job.source->owner);
        if(!--owner->second)owner_admitted.erase(owner);
        job.owner_counted=false;
    }
    void release(Job &job) noexcept {
        --job.batch->active;--admitted;release_owner(job);
    }
    void discard_stopped() noexcept {
        for(auto it=pending.begin();it!=pending.end();) {
            if(it->batch->stopped){release(*it);it=pending.erase(it);}
            else ++it;
        }
    }
    // One admission per batch turn; eligibility and all accounting share the
    // original budget mutex. No thread waits while owning a partial read permit.
    void admit_waiters() {
        while(cursor && admitted<budget.pending_reads_) {
            auto *first=cursor->next,*batch=first;bool progress=false;
            do {
                if(!batch->stopped && batch->active<batch_share())try {
                    for(size_t n=0;n<batch->sources.size();++n) {
                        const auto index=(batch->source_cursor+n)%batch->sources.size();
                        auto &source=batch->sources[index];if(source.first==none || source.ready>Clock::now())continue;
                        const auto used=owner_admitted.find(source.owner);
                        if(used!=owner_admitted.end() && used->second>=owner_share())continue;
                        const auto reading=budget.owner_reads_.find(source.owner);
                        if(reading!=budget.owner_reads_.end() && reading->second>=budget.owner_limit_)continue;
                        const auto request=source.first;
                        auto keep=batch->shared_from_this();
                        auto &count=owner_admitted[source.owner]; // Last potentially allocating step.
                        pending.push_back({std::move(keep),request,&source,batch->links[request].fallback});
                        ++count;++admitted;++batch->active;batch->pop(source);
                        batch->source_cursor=(index+1)%batch->sources.size();cursor=batch;progress=true;break;
                    }
                } catch(...) {
                    if(!batch->failure)batch->failure=std::current_exception();
                    batch->stopped=true;batch->cancellation.cancel();budget.changed_.notify_all();
                }
                if(progress)break;
                batch=batch->next;
            } while(batch!=first);
            if(!progress)break;
        }
    }
    bool batch_fetch=true;
    Clock::time_point next_retry() {
        auto next = Clock::time_point::max();
        if(cursor) {
            auto *batch=cursor;
            do {
                for(auto &source:batch->sources)if(source.ready!=Clock::time_point{}) {
                    next=std::min(next,source.ready);
                    // Return an expired deadline once, then rescan admission.
                    // Otherwise expiry between admission and wait can lose its wakeup.
                    if(source.ready<=Clock::now())source.ready={};
                }
                batch=batch->next;
            } while(batch!=cursor);
        }
        return next;
    }
    std::atomic<bool> stopping{false};
    std::vector<std::thread> threads;
    explicit Executor(ShuffleReadBudget &owner):budget(owner) {
        if(const auto *setting=lemo::get_environment("LEMO_WORKER_SHUFFLE_BATCH_FETCH_ENABLED")) {
            if(std::string(setting)!="0" && std::string(setting)!="1")throw std::invalid_argument("invalid LEMO_WORKER_SHUFFLE_BATCH_FETCH_ENABLED");
            batch_fetch=std::string(setting)=="1";
        }
        if (lemo_query_trace_enabled()) capture_log([&] {
            LogRecord record("worker", "shuffle_io", "DEBUG", "shuffle_fetch_policy");
            record.field("worker_shuffle_batch_fetch_enabled", batch_fetch);
            emit_log(std::clog, std::move(record));
        });
        try {
            // Job storage is bounded and allocated before readers start.
            // Per-owner admission accounting allocation failures are caught
            // before linking a job; fallback backlog links do not allocate.
            pending.reserve(budget.pending_reads_);
            threads.reserve(budget.read_limit_);
            for(uint32_t i=0;i<budget.read_limit_;++i)threads.emplace_back([this]{run();});
        } catch(...) {stop();throw;}
    }
    void stop() {
        {
            std::lock_guard<std::mutex> lock(budget.mutex_);stopping=true;
            if(cursor) {
                auto *batch=cursor;
                do {
                    batch->stopped=true;
                    if(!batch->failure)batch->failure=std::make_exception_ptr(Cancelled());
                    batch->cancellation.cancel();
                    batch=batch->next;
                } while(batch!=cursor);
            }
            discard_stopped();
        }
        budget.changed_.notify_all();
        for(auto &thread:threads)if(thread.joinable())thread.join();
    }
    ~Executor(){stop();}
    void run_group(std::array<Job,2> jobs,std::array<std::shared_ptr<void>,2> permits) {
        auto batch=jobs[0].batch;CancellationContext check;
        std::array<bool,2> settled{{false,false}};
        const auto settle=[&](size_t slot,std::exception_ptr error) {
            if(settled[slot])return;settled[slot]=true;
            auto &job=jobs[slot];const auto &request=batch->requests[job.index];bool fallback=false,retry=false,busy_retry=false;
            std::exception_ptr failure;
            try {
                check();
                if(error)try {std::rethrow_exception(error);}
                catch(const WorkerBusy &cause) {
                    check();
                    if(batch->links[job.index].transfer_retries>=max_transfer_retries) {
                        if(!job.fallback && !request.source.fallback_key.empty())fallback=true;
                        else throw ShuffleFetchFailure(request.input,cause.what());
                    } else {retry=true;busy_retry=true;}
                }
                catch(const RetryableNetworkError &cause) {
                    check();
                    if (!job.fallback) check_failed_shuffle_output(request,check);
                    if(batch->links[job.index].transfer_retries>=max_transfer_retries) {
                        if(!job.fallback && !request.source.fallback_key.empty())fallback=true;
                        else throw ShuffleFetchFailure(request.input,cause.what());
                    } else retry=true;
                }
                catch(const NetworkError &cause) {
                    if(!job.fallback && !request.source.fallback_key.empty())fallback=true;
                    else throw ShuffleFetchFailure(request.input,cause.what());
                }
            } catch(...){failure=std::current_exception();}
            permits[slot].reset();
            if(!fallback && !retry && batch->finished) {
                {std::lock_guard<std::mutex> lock(budget.mutex_);release_owner(job);}
                budget.changed_.notify_all();
                try {batch->finished(request.input,!failure);}catch(...){failure=std::current_exception();}
            }
            {
                std::lock_guard<std::mutex> lock(budget.mutex_);
                --running;--batch->running;
                if(failure) {
                    if(!batch->failure)batch->failure=failure;
                    batch->stopped=true;batch->cancellation.cancel();
                }
                release(job);
                if((fallback || retry) && !batch->stopped && !stopping) {
                    if(fallback)batch->links[job.index].transfer_retries=0;
                    if(retry) {
                        ++batch->links[job.index].transfer_retries;if(busy_retry)++busy_retries;
                        job.source->ready=Clock::now()+transfer_retry_wait;
                    }
                    batch->enqueue(job.index,fallback || job.fallback);
                }
                else --batch->remaining;
            }
            budget.changed_.notify_all();
        };
        const auto &a=batch->requests[jobs[0].index],&b=batch->requests[jobs[1].index];
        const auto &owner=jobs[0].fallback?a.source.fallback:a.source.owner;
        try {
            check=batch->cancelled.with(batch->cancellation.token());
            RpcTraceContext trace(batch->trace);
            download_shuffle_batch({&a,&b},owner,{jobs[0].fallback?a.source.fallback_key:a.source.key,
                jobs[1].fallback?b.source.fallback_key:b.source.key},check,settle);
        } catch(...) {
            const auto error=std::current_exception();for(size_t slot=0;slot<2;++slot)if(!settled[slot])settle(slot,error);
        }
    }
    void run() {
        for(;;) {
            Job job;std::optional<Job> companion;std::shared_ptr<void> permit,companion_permit;std::exception_ptr admission_failure;
            {
                std::unique_lock<std::mutex> lock(budget.mutex_);
                for(;;) {
                    if(stopping)return;
                    discard_stopped();admit_waiters();
                    auto selected=pending.end();
                    for(auto it=pending.begin();it!=pending.end();) {
                        if(it->batch->stopped || it->source->ready>Clock::now()) {++it;continue;}
                        if(it->batch->running<4) {
                            try {
                                permit=budget.try_reserve_read_locked(it->source->owner);
                            } catch(...) {admission_failure=std::current_exception();}
                        }
                        if(permit || admission_failure){selected=it;break;}
                        ++it;
                    }
                    // Erasing stopped jobs invalidates the old end iterator.
                    // Only successful admission identifies a live selection.
                    if(permit || admission_failure) {
                        job=*selected;
                        // Only the next ordinary eligible turn may join. Never
                        // scan past another caller/source or draw extra backlog.
                        const auto next=std::next(selected);
                        if(batch_fetch && !admission_failure && !job.batch->retain_read && next!=pending.end() &&
                            next->batch==job.batch && next->source==job.source && next->fallback==job.fallback && job.batch->running+2<=4) {
                            const auto a=job.batch->requests[job.index].source.bytes,b=job.batch->requests[next->index].source.bytes;
                            if(a<=1024*1024 && b<=1024*1024-a) {
                                try {companion_permit=budget.try_reserve_read_locked(job.source->owner);}
                                catch(...) {admission_failure=std::current_exception();}
                                if(companion_permit){companion=*next;pending.erase(next);}
                            }
                        }
                        pending.erase(selected);
                        const auto count=companion?2u:1u;running+=count;job.batch->running+=count;break;
                    }
                    // No operation has started. Quota release, new work and
                    // cancellation all share this predicate mutex and wakeup.
                    const auto next=next_retry();
                    if(next==Clock::time_point::max())budget.changed_.wait(lock);
                    else budget.changed_.wait_until(lock,next);
                }
            }
            if(companion){run_group({job,*companion},{std::move(permit),std::move(companion_permit)});continue;}
            auto batch=job.batch;const auto &request=batch->requests[job.index];
            CancellationContext check;
            const auto finish=[&](bool success) {
                // The read permit is already returned. Do not make a completed
                // owner hold up another batch requested by a completion callback.
                {std::lock_guard<std::mutex> lock(budget.mutex_);release_owner(job);}
                budget.changed_.notify_all();
                batch->finished(request.input,success);
            };
            std::exception_ptr failure;bool fallback=false,retry=false,busy_retry=false,started=bool(admission_failure);
            try {
                // Trace setup, permit allocation and download failures all
                // become a batch failure, never an exception escaping a reader.
                if(admission_failure)std::rethrow_exception(admission_failure);
                check=batch->cancelled.with(batch->cancellation.token());
                RpcTraceContext trace(batch->trace);
                check();started=true;
                const auto &owner=job.fallback?request.source.fallback:request.source.owner;
                const auto &key=job.fallback?request.source.fallback_key:request.source.key;
                if(owner.host.empty() || !owner.port)throw std::invalid_argument("missing Shuffle read owner");
                try {
                    if(request.memory)download_shuffle_memory(request,owner,key,check);
                    else download_shuffle_file(request,owner,key,check);
                } catch(const WorkerBusy &error) {
                    check();
                    if(batch->links[job.index].transfer_retries>=max_transfer_retries) {
                        if(!job.fallback && !request.source.fallback_key.empty())fallback=true;
                        else throw ShuffleFetchFailure(request.input,error.what());
                    } else {retry=true;busy_retry=true;}
                } catch(const RetryableNetworkError &error) {
                    check();
                    if (!job.fallback) check_failed_shuffle_output(request,check);
                    if(batch->links[job.index].transfer_retries>=max_transfer_retries) {
                        if(!job.fallback && !request.source.fallback_key.empty())fallback=true;
                        else throw ShuffleFetchFailure(request.input,error.what());
                    } else retry=true;
                } catch(const NetworkError &error) {
                    check();
                    if(!job.fallback && !request.source.fallback_key.empty())fallback=true;
                    else throw ShuffleFetchFailure(request.input,error.what());
                }
                if(retry || (!fallback && !batch->retain_read))permit.reset();
                if(!fallback && !retry && batch->finished) {
                    started=false; // A successful callback failure is not a second failed-input callback.
                    finish(true);
                }
            } catch(...) {
                failure=std::current_exception();permit.reset();
                if(started && batch->finished) {
                    try {finish(false);}catch(...) {failure=std::current_exception();}
                }
            }
            // Fallback returns both primary read/admission shares, then joins
            // its owner's caller-local backlog for another ordinary fair turn.
            if(fallback)permit.reset();
            {
                std::lock_guard<std::mutex> lock(budget.mutex_);
                --running;--batch->running;
                if(failure) {
                    if(!batch->failure)batch->failure=failure;
                    batch->stopped=true;
                    batch->cancellation.cancel();
                }
                release(job);
                if((fallback || retry) && !batch->stopped && !stopping) {
                    if(fallback)batch->links[job.index].transfer_retries=0;
                    if(retry) {
                        ++batch->links[job.index].transfer_retries;if(busy_retry)++busy_retries;
                        job.source->ready=Clock::now()+transfer_retry_wait;
                    }
                    batch->enqueue(job.index,fallback || job.fallback);
                } else {
                    if(permit)batch->hold=std::move(permit);
                    --batch->remaining;
                }
            }
            budget.changed_.notify_all();
        }
    }
};
ShuffleReadBudget::~ShuffleReadBudget()=default;
ShuffleReadBudget::Executor &ShuffleReadBudget::executor() {
    std::lock_guard<std::mutex> lock(executor_init_);
    if(!executor_)executor_=std::make_unique<Executor>(*this);
    return *executor_;
}
ShuffleReadExecutionStats ShuffleReadBudget::execution_stats() {
    std::lock_guard<std::mutex> init(executor_init_);
    std::lock_guard<std::mutex> lock(mutex_);
    ShuffleReadExecutionStats stats{executor_?executor_->threads.size():0,executor_?executor_->pending.size():0,
        executor_?executor_->running:0,pending_reads_};
    if(executor_) {
        auto &pool=*executor_;stats.batches=pool.batches;
        stats.batch_share=pool.batch_share();stats.owner_share=pool.owner_share();
        stats.busy_retries=pool.busy_retries;
        if(pool.cursor) {
            auto *batch=pool.cursor;
            do {stats.max_batch_admitted=std::max(stats.max_batch_admitted,batch->active);batch=batch->next;}
            while(batch!=pool.cursor);
        }
        for(const auto &owner:pool.owner_admitted)stats.max_owner_admitted=std::max(stats.max_owner_admitted,owner.second);
    }
    return stats;
}
std::shared_ptr<void> ShuffleReadBudget::execute_reads(const std::vector<ShuffleReadRequest> &requests,
    const CancellationContext &check,const std::function<void(uint32_t,bool)> &finished,bool retain) {
    check();if(requests.empty())return {};
    auto &pool=executor();
    auto batch=std::make_shared<Executor::Batch>(requests,check,finished,retain);
    auto waiting=check.subscribe(changed_.notifier());
    std::unique_lock<std::mutex> lock(mutex_);
    pool.add(*batch);changed_.notify_all();
    for(;;) {
        // Cancellation may acquire Worker/cache locks; run it outside this lock.
        const auto generation=changed_.version();
        lock.unlock();std::exception_ptr cancelled;
        try {check();}catch(...) {cancelled=std::current_exception();}
        lock.lock();
        if((cancelled || pool.stopping) && !batch->stopped) {
            if(!batch->failure)batch->failure=cancelled?cancelled:std::make_exception_ptr(Cancelled());
            batch->stopped=true;
            batch->cancellation.cancel();
            changed_.notify_all();
        }
        if(batch->stopped)pool.discard_stopped();
        if(!batch->active && (batch->stopped || !batch->remaining))break;
        changed_.wait(lock,generation);
    }
    pool.remove(*batch);changed_.notify_all();
    auto failure=batch->failure;auto hold=std::move(batch->hold);lock.unlock();
    if(failure)std::rethrow_exception(failure);
    check();return hold;
}

ShuffleReadBudget::ShuffleReadBudget(uint64_t staging_bytes, uint32_t concurrent_reads, uint32_t reads_per_owner, size_t pending_reads)
    : staging_limit_(staging_bytes), read_limit_(concurrent_reads), owner_limit_(std::min(reads_per_owner,concurrent_reads)),pending_reads_(pending_reads) {
    if (!staging_bytes || !concurrent_reads || concurrent_reads > 64 || !reads_per_owner || reads_per_owner > 64 || !pending_reads || pending_reads>65536)
        throw std::invalid_argument("invalid Shuffle read budget");
}
std::shared_ptr<void> ShuffleReadBudget::reserve_staging(uint64_t bytes, const CancellationContext &check_cancelled) {
    return reserve_staging_for(bytes,true,check_cancelled);
}
ShuffleStagingReservation ShuffleReadBudget::reserve_task_staging(uint64_t total,uint64_t largest,uint64_t disk_available,
    const CancellationContext &check_cancelled,const LogContext &context) {
    if(largest>total || (total && !largest) || largest>staging_limit_)
        throw worker_detail::ShuffleStagingError("selected Shuffle block exceeds Worker staging budget");
    if(total<=staging_limit_ && total<=disk_available) {
        auto hold=reserve_staging_for(total,false,check_cancelled);
        if(hold)return {total,std::move(hold)};
    }
    const auto bytes=std::min(total,std::max(largest,std::min<uint64_t>(staging_limit_,64ULL*1024*1024)));
    if(bytes>disk_available)throw worker_detail::ShuffleStagingError("insufficient free disk for task inputs");
    return {bytes,reserve_staging_for(bytes,true,check_cancelled,context)};
}
std::shared_ptr<void> ShuffleReadBudget::reserve_staging_for(uint64_t bytes,bool wait,
    const CancellationContext &check_cancelled,const LogContext &context) {
    if (bytes > staging_limit_) throw std::runtime_error("task inputs exceed Worker Shuffle staging budget");
    auto lease = std::make_shared<ReadLease>();
    lease->release = [this, bytes] {
        { std::lock_guard<std::mutex> guard(mutex_); staged_ -= bytes; }
        changed_.notify_all();
    };
    auto waiting=check_cancelled.subscribe(changed_.notifier());
    std::unique_lock<std::mutex> lock(mutex_);
    std::optional<std::chrono::steady_clock::time_point> wait_started;
    const auto report_wait = [&](const char *state, uint64_t used) noexcept {
        if (!wait_started) return;
        capture_log([&] {
            const auto elapsed = std::chrono::duration_cast<std::chrono::nanoseconds>(
                std::chrono::steady_clock::now() - *wait_started).count();
            LogRecord record("worker", "shuffle_io", "INFO", "shuffle_staging_wait");
            record.context(context).field("state", state).field("reason", "staging_capacity")
                .field("requested_bytes", bytes).field("used_bytes", used)
                .field("limit_bytes", staging_limit_).field("wait_ns", uint64_t(elapsed));
            emit_log(std::clog, std::move(record));
        });
    };
    try {
        while (true) {
            const auto generation=changed_.version();
            lock.unlock(); check_cancelled(); lock.lock();
            if (bytes <= staging_limit_ - staged_) break;
            if(!wait)return {};
            if (!wait_started) {
                wait_started = std::chrono::steady_clock::now();
                const auto used = staged_;
                lock.unlock();
                report_wait("waiting", used);
                lock.lock();
            }
            changed_.wait(lock,generation);
        }
    } catch (...) {
        if (!lock.owns_lock()) lock.lock();
        const auto used = staged_;
        lock.unlock();
        report_wait("interrupted", used);
        throw;
    }
    staged_ += bytes;
    lease->active = true;
    const auto used = staged_;
    lock.unlock();
    report_wait("acquired", used);
    return lease;
}
std::shared_ptr<void> ShuffleReadBudget::reserve_read(const CancellationContext &check_cancelled) {
    return reserve_read_for({},check_cancelled);
}
std::shared_ptr<void> ShuffleReadBudget::reserve_read(const Endpoint &owner, const CancellationContext &check_cancelled) {
    if (owner.host.empty() || !owner.port) throw std::invalid_argument("missing Shuffle read owner");
    return reserve_read_for(owner.str(),check_cancelled);
}
std::shared_ptr<void> ShuffleReadBudget::try_reserve_read_locked(const std::string &owner) {
    const auto found=owner_reads_.find(owner);
    if(reading_>=read_limit_ || (!owner.empty() && found!=owner_reads_.end() && found->second>=owner_limit_))return {};
    auto lease=std::make_shared<ReadLease>();
    lease->release=[this,owner] {
        {std::lock_guard<std::mutex> lock(mutex_);--reading_;
            if(!owner.empty()){auto entry=owner_reads_.find(owner);if(!--entry->second)owner_reads_.erase(entry);}}
        changed_.notify_all();
    };
    if(!owner.empty())++owner_reads_[owner];
    ++reading_;lease->active=true;return lease;
}
std::shared_ptr<void> ShuffleReadBudget::reserve_read_for(std::string owner,const CancellationContext &check) {
    auto waiting=check.subscribe(changed_.notifier());
    std::unique_lock<std::mutex> lock(mutex_);
    for(;;) {
        const auto generation=changed_.version();
        lock.unlock();check();lock.lock();
        if(auto lease=try_reserve_read_locked(owner))return lease;
        changed_.wait(lock,generation);
    }
}
std::shared_ptr<void> ShuffleReader::fetch(const ShuffleReadRequest &request, const CancellationContext &check,
    ShuffleReadBudget &budget) const {
    check();
    return budget.execute_reads({request},check,{},true);
}
std::shared_ptr<void> ShuffleReader::fetch(uint32_t input,const RemoteFile &source,const std::filesystem::path &destination,
    const CancellationContext &check,ShuffleReadBudget &budget,const std::string &digest) const {
    return fetch(ShuffleReadRequest{input,source,destination,digest},check,budget);
}

void ShuffleReader::fetch_many(const std::vector<ShuffleReadRequest> &requests,ShuffleReadBudget &budget,
    const CancellationContext &check,const std::function<void(uint32_t,bool)> &finished) const {
    budget.execute_reads(requests,check,finished,false);
}
struct ShufflePrefetch::Impl {
    mutable std::mutex mutex;
    mutable CancellationEvent changed;
    std::map<uint32_t,bool> ready;
    std::exception_ptr failure;
    bool done=false;
    CancellationSource cancellation;
    CancellationContext check_cancelled;
    std::thread loader;
    void check() const {check_cancelled();}
};
ShufflePrefetch::ShufflePrefetch(std::vector<ShuffleReadRequest> requests,ShuffleReadBudget &budget,
        CancellationContext check_cancelled):impl_(std::make_unique<Impl>()) {
    impl_->check_cancelled=check_cancelled.with(impl_->cancellation.token());
    for(const auto &request:requests)if(!impl_->ready.emplace(request.input,false).second)
        throw std::invalid_argument("duplicate prefetched Shuffle input");
    if(requests.empty()) {impl_->done=true;return;}
    const auto trace_parent=current_rpc_trace_parent();
    impl_->loader=std::thread([state=impl_.get(),requests=std::move(requests),&budget,trace_parent] {
        RpcTraceContext trace_context(trace_parent);
        try {
            ShuffleReader{}.fetch_many(requests,budget,state->check_cancelled,[state](uint32_t input,bool success) {
                if(success) {
                    {std::lock_guard<std::mutex> lock(state->mutex);state->ready.at(input)=true;}
                    state->changed.notify_all();
                }
            });
        } catch(...) {std::lock_guard<std::mutex> lock(state->mutex);state->failure=std::current_exception();}
        {std::lock_guard<std::mutex> lock(state->mutex);state->done=true;}
        state->changed.notify_all();
    });
}
ShufflePrefetch::~ShufflePrefetch() {
    impl_->cancellation.cancel();
    if(impl_->loader.joinable())impl_->loader.join();
}
void ShufflePrefetch::wait(uint32_t input) const {
    auto &state=*impl_;
    auto waiting=state.check_cancelled.subscribe(state.changed.notifier());
    std::unique_lock<std::mutex> lock(state.mutex);
    if(!state.ready.count(input))throw std::invalid_argument("unknown prefetched Shuffle input");
    while(!state.ready.at(input) && !state.done) {
        const auto generation=state.changed.version();
        lock.unlock();state.check();lock.lock();
        if(!state.ready.at(input) && !state.done)state.changed.wait(lock,generation);
    }
    if(state.failure)std::rethrow_exception(state.failure);
    const bool ready=state.ready.at(input);lock.unlock();state.check();
    if(!ready)throw std::runtime_error("Shuffle input was not fetched");
}
void ShufflePrefetch::finish() {
    if(impl_->loader.joinable())impl_->loader.join();
    impl_->check();
    if(impl_->failure)std::rethrow_exception(impl_->failure);
}
} // namespace lemo
