#include "cspark/common/rpc_trace.hpp"
#include "shuffle_inputs.hpp"
#include <cstring>
#include "cspark/protocol/log_context.hpp"
#include "cspark/worker/shuffle_io.hpp"
#include "staging_cleanup.hpp"
#include "cspark/transport/client.hpp"
#include <algorithm>
#include <atomic>
#include <thread>
#include <chrono>
#include <map>
#include <sstream>
#include <iomanip>
#include <fstream>
#include <set>
#include <tuple>
#include "cspark/common/cancellation.hpp"
#include "cspark/storage/immutable_file.hpp"

namespace cspark {
namespace {
void fetch_memory(const ShuffleReadRequest &, ShuffleReadBudget &, const std::function<void()> &);
}
MaterializedShuffleMode parse_materialized_shuffle_mode(const std::string &value) {
    if (value == "direct") return MaterializedShuffleMode::Direct;
    if (value == "consolidated") return MaterializedShuffleMode::Consolidated;
    throw std::invalid_argument("Shuffle storage must be direct or consolidated");
}
std::vector<MaterializedShuffleBlock> materialize_shuffle_outputs(const TaskSpec &spec,
    const ResultManifest &manifest, const std::function<void()> &check_cancelled,
    MaterializedShuffleMode mode, ShuffleMaterializationMetrics *metrics, const std::vector<std::string> &written_hashes, const LogContext &log_context,
    const std::vector<MaterializedShuffleBlock> &written_blocks) {
    if (metrics) *metrics = {};
    check_cancelled();
    if (mode != MaterializedShuffleMode::Direct && mode != MaterializedShuffleMode::Consolidated)
        throw std::invalid_argument("invalid Shuffle storage mode");
    validate_result_layout(spec, manifest);
    if(!written_blocks.empty()) {
        if(written_blocks.size()!=manifest.outputs.size() || written_hashes.size()!=written_blocks.size())
            throw std::runtime_error("incomplete direct Shuffle receipts");
        std::map<std::filesystem::path,std::vector<FileSegment>> spans;
        for(size_t i=0;i<written_blocks.size();++i) {
            check_cancelled();const auto &block=written_blocks[i];const auto &output=manifest.outputs[i];
            if(empty_shuffle_output(spec,output)) {
                if(!block.file.empty() || block.offset || block.bytes || block.segmented || block.segments ||
                    block.sha256!=fingerprint_bytes("").sha256 || block.sha256!=written_hashes[i])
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
                block.sha256.find_first_not_of("0123456789abcdef")!=std::string::npos ||
                !std::filesystem::is_regular_file(std::filesystem::symlink_status(block.file)) ||
                block.offset>uint64_t(INT64_MAX) || block.bytes>uint64_t(INT64_MAX)-block.offset)
                throw std::runtime_error("invalid direct Shuffle receipt");
            if(block.segments) {
                if(!block.segmented || block.offset || validate_file_segments(*block.segments,std::filesystem::file_size(block.file))!=block.bytes)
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
    // Legacy callers may still provide ordinary closed files. Consolidation is
    // performed only by the writer, never by copying completed Parquet payloads.
    if(mode==MaterializedShuffleMode::Consolidated && !is_table_output(manifest) &&
        std::any_of(spec.output_ports.begin(),spec.output_ports.end(),[](const auto &port) {
            return partitioned_output(port.layout) && port.buckets>1;
        }))throw std::runtime_error("Consolidated Shuffle requires writer segment receipts");
    std::vector<MaterializedShuffleBlock> blocks;
    if (!written_hashes.empty() && written_hashes.size() != manifest.outputs.size())
        throw std::runtime_error("Shuffle output digest count differs from manifest");
    for(const auto &output : manifest.outputs) {
        check_cancelled();
        if(output.path.parent_path()!=spec.output_directory ||
            !std::filesystem::is_regular_file(std::filesystem::symlink_status(output.path)) ||
            std::filesystem::file_size(output.path)!=output.bytes)
            throw std::runtime_error("materialized output missing or resized");
        const auto hash=written_hashes.empty()?fingerprint_local_file(output.path,check_cancelled).sha256:written_hashes.at(blocks.size());
        if(hash.size()!=64 || hash.find_first_not_of("0123456789abcdef")!=std::string::npos)
            throw std::runtime_error("invalid written output fingerprint");
        blocks.push_back({output.path,0,output.bytes,false,hash});
    }
    return blocks;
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
        std::string query, id, version;
        LogContext context;
        std::filesystem::path directory;
        std::vector<BroadcastInputLease> blocks;
        uint64_t disk_bytes = 0;
        size_t demands = 0;
        bool loading = true, ready = false, removing = false, evicting = false, cleanup_reported = false;
        std::atomic<bool> cancelled{false};
        std::exception_ptr failure;
        std::optional<size_t> failed_block;
        std::condition_variable changed;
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
            for(auto &item:entries)item.second->cancelled=true;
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
    bool release(const std::optional<std::string> &query) {
        std::unique_lock<std::mutex> lock(mutex);
        std::vector<Key> keys;
        for(auto &item:entries)if(query ? item.second->query==*query : item.second->evicting) {
            item.second->evicting=true;
            if(query)item.second->cancelled=true;
            keys.push_back(item.first);
        }
        bool done=true;
        for(const auto &key:keys)if(!erase(key,lock))done=false;
        // The server has already fenced this query and drained its Attempts.
        if(query && done)for(auto it=retired.begin();it!=retired.end();) {
            if(std::get<0>(*it)==*query)it=retired.erase(it);else ++it;
        }
        return done;
    }
};
BroadcastInputCache::BroadcastInputCache(std::filesystem::path root, uint64_t bytes, LogContext context)
    : impl_(std::make_unique<Impl>(std::move(root),bytes,std::move(context))) {}
BroadcastInputCache::~BroadcastInputCache() = default;

std::shared_ptr<worker_detail::ShuffleInputBlock> borrow_local_shuffle_input(NetworkServer &server,
        const ShuffleReadRequest &request,const std::function<void()> &check) {
    check();
    if(request.source.owner.str()!=server.endpoint().str() || request.source.origin!=InputOrigin::ExchangeOutput)return {};
    try {
        auto local=server.acquire_local_artifact(request.source.key,request.source.bytes);
        if(!local)return {};
        const auto actual=[&]() -> FileFingerprint {
            if(!local->sha256.empty())return {local->bytes,local->sha256};
            if(!local->buffer)return local->segments ? fingerprint_local_segments(local->file,*local->segments,check) :
                fingerprint_local_segment(local->file,local->offset,local->bytes,check);
            FingerprintStream hash;std::vector<char> scratch(65536);
            for(uint64_t offset=0;offset<local->bytes;) {
                check();const auto bytes=std::min<uint64_t>(scratch.size(),local->bytes-offset);
                local->buffer->read(offset,scratch.data(),bytes);hash.append(scratch.data(),bytes);offset+=bytes;
            }
            return hash.finish();
        }();
        if(actual.bytes!=request.source.bytes || actual.sha256!=request.expected_sha256)
            throw ShuffleFetchFailure(request.input,"local Shuffle input digest differs from selected output");
        auto block=std::make_shared<worker_detail::ShuffleInputBlock>();block->bytes=local->bytes;block->local=std::move(*local);
        if(block->local.buffer) {
            const auto buffer=block->local.buffer;
            block->read_at=[buffer](void *destination,int64_t bytes,uint64_t offset) {
                if(bytes<0)throw std::invalid_argument("negative managed Shuffle read");
                buffer->read(offset,destination,static_cast<uint64_t>(bytes));
            };
        }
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
    const std::function<void()> &check_cancelled, const LogContext &context,const LocalShuffleInputResolver &local) {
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
                for(const auto &block:object.blocks)
                    requests.push_back({block.input,task.files.at(block.input),{},task.input_sha256.at(block.input)});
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
                entry=std::make_shared<Impl::Entry>();entry->query=task.spec.identity.query_id;
                entry->id=object.id;entry->version=object.version;entry->context=context;entry->context.query_id=entry->query;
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
            const auto victim=std::find_if(impl_->entries.begin(),impl_->entries.end(),[&](const auto &item) {
                const auto &value=item.second;
                if(value->loading || value->evicting || value->removing || value.use_count()!=1)return false;
                if(metadata_full)return !impl_->retired.count(item.first);
                if(disk_full)return value->disk_bytes>0 || (wants_memory && std::any_of(value->blocks.begin(),value->blocks.end(),
                    [](const auto &block){return bool(block.memory);}));
                return wants_memory && std::any_of(value->blocks.begin(),value->blocks.end(),
                    [](const auto &block){return bool(block.memory);});
            });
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
                entry->loader=std::thread([state,value,requests=std::move(requests),&budget] {
                    std::exception_ptr failure;std::optional<size_t> failed;
                    const auto check=[value] {if(value->cancelled)throw Cancelled();};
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
        if(!--entry->demands && entry->loading) {entry->cancelled=true;entry->evicting=true;}
    };
    try {
        std::unique_lock<std::mutex> lock(impl_->mutex);
        while(entry->loading) {
            lock.unlock();check_cancelled();lock.lock();
            if(entry->loading)entry->changed.wait_for(lock,std::chrono::milliseconds(20));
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
        const std::function<void()> &check_cancelled,const LogContext &context,const LocalShuffleInputResolver &local) {
    check_cancelled();
    std::vector<std::optional<BroadcastObjectLease>> result(task.broadcasts.size());
    if(result.empty())return result;
    if(result.size()==1) {
        result[0]=acquire(task,task.broadcasts[0],budget,std::move(memory),check_cancelled,context,local);return result;
    }
    std::atomic<size_t> next{0};std::atomic<bool> stopped{false};
    std::exception_ptr failure,launch_failure;
    const auto check=[&] {if(stopped)throw Cancelled();check_cancelled();};
    const auto parent=current_rpc_trace_parent();
    const auto run=[&] {
        RpcTraceContext trace(parent);
        try {
            for(;;) {
                check();const auto index=next.fetch_add(1);if(index>=result.size())break;
                result[index]=acquire(task,task.broadcasts[index],budget,memory,check,context,local);
            }
        } catch(...) {if(!stopped.exchange(true))failure=std::current_exception();}
    };
    std::vector<std::thread> workers;workers.reserve(std::min<size_t>(4,result.size())-1);
    try {
        // The caller already waits for the group; let it acquire one lane.
        for(size_t worker=1;worker<std::min<size_t>(4,result.size());++worker)workers.emplace_back(run);
        run();
    } catch(...) {launch_failure=std::current_exception();stopped=true;}
    for(auto &worker:workers)worker.join();
    check_cancelled();
    if(launch_failure)std::rethrow_exception(launch_failure);
    if(failure)std::rethrow_exception(failure);
    return result;
}

// Compatibility for explicit block-cache users. Production Broadcast domains
// use the complete descriptor overload above; legacy reads never gain a new
// output authority or cross-query reuse.
std::optional<BroadcastInputLease> BroadcastInputCache::acquire(const std::string &query, const ShuffleReadRequest &request,
    ShuffleReadBudget &budget, const std::function<void()> &check, const LogContext &context) {
    if(request.input>=10000)throw std::invalid_argument("broadcast input index exceeds budget");
    RemoteTask task;task.spec.identity.query_id=query;task.files.resize(request.input+1);
    task.files[request.input]=request.source;task.input_sha256.emplace(request.input,request.expected_sha256);
    BroadcastObject object;object.id=fingerprint_bytes(request.source.owner.str()+" "+request.source.key).sha256;
    object.blocks.push_back({request.input,{query,0,0,0},"legacy",0,0});object.version=broadcast_version(task,object);
    auto lease=acquire(task,object,budget,{},check,context);
    if(!lease)return {};return std::move(lease->blocks.front());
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
    if(found!=impl_->entries.end()) {found->second->evicting=true;found->second->cancelled=true;}
    return impl_->erase(key,lock);
}
bool BroadcastInputCache::release_query(const std::string &query) {return impl_->release(query);}
bool BroadcastInputCache::reap_failed() {return impl_->release(std::nullopt);}

ShuffleReadBudget::ShuffleReadBudget(uint64_t staging_bytes, uint32_t concurrent_reads, uint32_t reads_per_owner)
    : staging_limit_(staging_bytes), read_limit_(concurrent_reads), owner_limit_(std::min(reads_per_owner,concurrent_reads)) {
    if (!staging_bytes || !concurrent_reads || concurrent_reads > 64 || !reads_per_owner || reads_per_owner > 64)
        throw std::invalid_argument("invalid Shuffle read budget");
}
std::shared_ptr<void> ShuffleReadBudget::reserve_staging(uint64_t bytes, const std::function<void()> &check_cancelled) {
    return reserve_staging_for(bytes,true,check_cancelled);
}
ShuffleStagingReservation ShuffleReadBudget::reserve_task_staging(uint64_t total,uint64_t largest,uint64_t disk_available,
    const std::function<void()> &check_cancelled) {
    if(largest>total || (total && !largest) || largest>staging_limit_)
        throw worker_detail::ShuffleStagingError("selected Shuffle block exceeds Worker staging budget");
    if(total<=staging_limit_ && total<=disk_available) {
        auto hold=reserve_staging_for(total,false,check_cancelled);
        if(hold)return {total,std::move(hold)};
    }
    const auto bytes=std::min(total,std::max(largest,std::min<uint64_t>(staging_limit_,64ULL*1024*1024)));
    if(bytes>disk_available)throw worker_detail::ShuffleStagingError("insufficient free disk for task inputs");
    return {bytes,reserve_staging_for(bytes,true,check_cancelled)};
}
std::shared_ptr<void> ShuffleReadBudget::reserve_staging_for(uint64_t bytes,bool wait,
    const std::function<void()> &check_cancelled) {
    if (bytes > staging_limit_) throw std::runtime_error("task inputs exceed Worker Shuffle staging budget");
    auto lease = std::make_shared<ReadLease>();
    lease->release = [this, bytes] {
        { std::lock_guard<std::mutex> guard(mutex_); staged_ -= bytes; }
        changed_.notify_all();
    };
    std::unique_lock<std::mutex> lock(mutex_);
    while (true) {
        lock.unlock(); check_cancelled(); lock.lock();
        if (bytes <= staging_limit_ - staged_) break;
        if(!wait)return {};
        changed_.wait_for(lock, std::chrono::milliseconds(50));
    }
    staged_ += bytes;
    lease->active = true;
    return lease;
}
std::shared_ptr<void> ShuffleReadBudget::reserve_read(const std::function<void()> &check_cancelled) {
    return reserve_read_for({},check_cancelled);
}
std::shared_ptr<void> ShuffleReadBudget::reserve_read(const Endpoint &owner, const std::function<void()> &check_cancelled) {
    if (owner.host.empty() || !owner.port) throw std::invalid_argument("missing Shuffle read owner");
    return reserve_read_for(owner.str(),check_cancelled);
}
std::shared_ptr<void> ShuffleReadBudget::reserve_read_for(std::string owner, const std::function<void()> &check_cancelled) {
    auto lease = std::make_shared<ReadLease>();
    lease->release = [this, owner] {
        {
            std::lock_guard<std::mutex> guard(mutex_); --reading_;
            if (!owner.empty()) { auto entry = owner_reads_.find(owner); if (!--entry->second) owner_reads_.erase(entry); }
        }
        changed_.notify_all();
    };
    std::unique_lock<std::mutex> lock(mutex_);
    while (true) {
        lock.unlock(); check_cancelled(); lock.lock();
        const auto found = owner_reads_.find(owner);
        if (reading_ < read_limit_ && (owner.empty() || found == owner_reads_.end() || found->second < owner_limit_)) break;
        changed_.wait_for(lock, std::chrono::milliseconds(50));
    }
    if (!owner.empty()) ++owner_reads_[owner];
    ++reading_;
    lease->active = true;
    return lease;
}
std::shared_ptr<void> ShuffleReader::fetch(uint32_t input, const RemoteFile &source, const std::filesystem::path &destination,
    const std::function<void()> &check_cancelled, ShuffleReadBudget *budget, const std::string &expected_sha256) const {
    check_cancelled();
    const auto download = [&](const Endpoint &owner, const std::string &key) {
        auto lease = budget ? budget->reserve_read(owner,check_cancelled) : std::shared_ptr<void>{};
        FingerprintStream fingerprint;
        RpcClient(owner,3000).download(key,source.bytes,destination,check_cancelled,
            [&](const char *data,size_t bytes){if(!expected_sha256.empty())fingerprint.append(data,bytes);});
        if (!expected_sha256.empty()) {
            const auto actual = fingerprint.finish();
            check_cancelled();
            if (actual.bytes != source.bytes || actual.sha256 != expected_sha256) {
                std::error_code ignored; std::filesystem::remove(destination, ignored);
                throw NetworkError("Shuffle input digest differs from selected output");
            }
        }
        return lease;
    };
    try {
        try { return download(source.owner,source.key); }
        catch (const NetworkError &) {
            check_cancelled();
            if (source.fallback_key.empty()) throw;
            return download(source.fallback,source.fallback_key);
        }
    } catch (const NetworkError &error) {
        check_cancelled();
        throw ShuffleFetchFailure(input,error.what());
    }
}
namespace {
void fetch_memory(const ShuffleReadRequest &request,ShuffleReadBudget &budget,const std::function<void()> &check) {
    const auto download=[&](const Endpoint &owner,const std::string &key) {
        auto permit=budget.reserve_read(owner,check);uint64_t position=0;FingerprintStream hash;
        RpcClient(owner,3000).read_artifact(key,request.source.bytes,[&](const char *data,size_t bytes) {
            if(position>request.memory->bytes || bytes>request.memory->bytes-position)throw NetworkError("Shuffle memory input size differs");
            std::memcpy(request.memory->memory.get()+position,data,bytes);hash.append(data,bytes);position+=bytes;
        },check);
        const auto actual=hash.finish();check();
        if(actual.bytes!=request.source.bytes || actual.sha256!=request.expected_sha256)
            throw NetworkError("Shuffle input digest differs from selected output");
    };
    try {
        try {download(request.source.owner,request.source.key);}
        catch(const NetworkError &) {check();if(request.source.fallback_key.empty())throw;download(request.source.fallback,request.source.fallback_key);}
    } catch(const NetworkError &error) {check();throw ShuffleFetchFailure(request.input,error.what());}
}
}
void ShuffleReader::fetch_many(const std::vector<ShuffleReadRequest> &requests, ShuffleReadBudget &budget,
    const std::function<void()> &check_cancelled, const std::function<void(uint32_t, bool)> &finished) const {
    std::atomic<size_t> next{0};
    std::atomic<bool> stopped{false};
    std::mutex failure_mutex;
    std::exception_ptr failure;
    const auto check = [&] { check_cancelled(); if (stopped.load()) throw Cancelled(); };
    const auto trace_parent=current_rpc_trace_parent();
    const auto run = [&] {
        RpcTraceContext trace_context(trace_parent);
        try {
            while (true) {
                check();
                const auto index = next.fetch_add(1);
                if (index >= requests.size()) return;
                const auto &request = requests[index];
                try {
                    if(request.memory)fetch_memory(request,budget,check);
                    else {auto lease = fetch(request.input, request.source, request.destination, check, &budget, request.expected_sha256);}
                }
                catch (...) { if(finished)finished(request.input, false); throw; }
                if(finished)finished(request.input, true);
            }
        } catch (...) {
            std::lock_guard<std::mutex> lock(failure_mutex);
            if (!failure) failure = std::current_exception();
            stopped.store(true);
        }
    };
    if (requests.size() == 1) {
        // The caller already waits for completion; in production it is the
        // prefetch/cache loader. Keep the same guarded fetch on that thread.
        run();
    } else {
        std::vector<std::thread> readers;
        try {
            // The caller is already waiting (normally the background loader).
            // Let it be one of the same bounded fetch lanes instead of creating
            // an extra child solely to keep this thread idle in join().
            for (size_t i = 1; i < std::min<size_t>(4, requests.size()); ++i) readers.emplace_back(run);
            if (!requests.empty()) run();
        } catch (...) {
            { std::lock_guard<std::mutex> lock(failure_mutex); if (!failure) failure = std::current_exception(); }
            stopped.store(true);
        }
        for (auto &reader : readers) reader.join();
    }
    if (failure) std::rethrow_exception(failure);
    check_cancelled();
}
struct ShufflePrefetch::Impl {
    mutable std::mutex mutex;
    mutable std::condition_variable changed;
    std::map<uint32_t,bool> ready;
    std::exception_ptr failure;
    bool done=false;
    std::atomic<bool> stopped{false};
    std::function<void()> check_cancelled;
    std::thread loader;
    void check() const {if(stopped)throw Cancelled();if(check_cancelled)check_cancelled();}
};
ShufflePrefetch::ShufflePrefetch(std::vector<ShuffleReadRequest> requests,ShuffleReadBudget &budget,
        std::function<void()> check_cancelled):impl_(std::make_unique<Impl>()) {
    impl_->check_cancelled=std::move(check_cancelled);
    for(const auto &request:requests)if(!impl_->ready.emplace(request.input,false).second)
        throw std::invalid_argument("duplicate prefetched Shuffle input");
    if(requests.empty()) {impl_->done=true;return;}
    const auto trace_parent=current_rpc_trace_parent();
    impl_->loader=std::thread([state=impl_.get(),requests=std::move(requests),&budget,trace_parent] {
        RpcTraceContext trace_context(trace_parent);
        try {
            ShuffleReader{}.fetch_many(requests,budget,[state]{state->check();},[state](uint32_t input,bool success) {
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
    impl_->stopped=true;
    if(impl_->loader.joinable())impl_->loader.join();
}
void ShufflePrefetch::wait(uint32_t input) const {
    auto &state=*impl_;std::unique_lock<std::mutex> lock(state.mutex);
    if(!state.ready.count(input))throw std::invalid_argument("unknown prefetched Shuffle input");
    while(!state.ready.at(input) && !state.done) {
        lock.unlock();state.check();lock.lock();
        state.changed.wait_for(lock,std::chrono::milliseconds(10));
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
} // namespace cspark
