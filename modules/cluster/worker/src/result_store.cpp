#include "lemo/common/wire_namespace.hpp"
#include "result_store.hpp"
#include "lemo/protocol/result_journal.hpp"
#include "lemo/storage/uri.hpp"
#include "lemo/worker/hdfs_results.hpp"
#include "staging_cleanup.hpp"
#include "lemo/common/durable_metadata.hpp"
#include "lemo/common/wire_text.hpp"
#include "lemo/storage/immutable_file.hpp"
#include "lemo/storage/hdfs.hpp"
#include <algorithm>
#include <array>
#include <fstream>

namespace lemo::worker_detail {
namespace fs = std::filesystem;
using wire_text::require;
using wire_text::valid_key;
namespace {
void validate_lease(uint32_t lease_ms) {
    require(lease_ms<=3600000,"result lease too long");
    require(lease_ms>=100,"result lease too short");
}
bool same_segments(const FileSegmentList &left,const FileSegmentList &right) {
    if(!left || !right)return !left && !right;
    return left->size()==right->size() && std::equal(left->begin(),left->end(),right->begin(),
        [](const FileSegment &a,const FileSegment &b) {
            return a.logical_offset==b.logical_offset && a.offset==b.offset && a.bytes==b.bytes;
        });
}
}
ResultStore::ResultStore(fs::path directory, std::mutex &state, std::mutex &cleanup,
    const std::atomic<bool> &stop, NetworkServer &network, CursorFactory open_cursor, Diagnostic diagnostic, Storage storage)
    : directory_(std::move(directory)), mutex_(state), cleanup_mutex_(cleanup), stopping_(stop),
      transport_(network), open_cursor_(std::move(open_cursor)), diagnostic_(std::move(diagnostic)), storage_(std::move(storage)) {}
void ResultStore::save_archive(const wire::ArchivedResultRecord &record) {
    if (journal_) journal_->save(record.key(), record);
    else durable_metadata::write(archive_directory_ / (record.key() + ".pb"), record.SerializeAsString());
}
void ResultStore::erase_archive(const std::string &key) {
    if (journal_) journal_->erase("a-" + key);
    durable_metadata::erase(archive_directory_ / (key + ".pb"));
}
void ResultStore::restore_archives(fs::path directory,std::string worker,std::string storage_root, ResultJournalPtr journal) {
    journal_ = std::move(journal);
    archive_directory_=std::move(directory);archive_worker_=std::move(worker);archive_root_=std::move(storage_root);
    if(!journal_ && archive_root_.rfind("hdfs://",0)!=0)return;
    fs::create_directories(archive_directory_);durable_metadata::sync_directory(archive_directory_.parent_path());
    for(const auto &file:fs::directory_iterator(archive_directory_)) {
        if(file.path().extension()!=".pb")continue;
        wire::ArchivedResultRecord record;
        require(record.ParseFromString(durable_metadata::read(file.path())),"invalid archived result metadata");
        require(valid_key(record.key()) && record.worker_id()==archive_worker_ &&
            file.path().filename()==record.key()+".pb" && record.uri().rfind(archive_root_+"/",0)==0 &&
            record.sha256().size()==64 && record.manifest_sha256().size()==64,"archived result ownership mismatch");
        const QueryLookup query(record.query_id());
        if (archive_root_.rfind("s3://", 0) == 0) validate_s3_uri(record.uri());
        else validate_hdfs_uri(record.uri());
        if (record.key().compare(0, query.prefix.size(), query.prefix) != 0) grouped_by_query_ = false;
        require(retained_results_.size()<4096 && record.bytes()<=retained_limit_-retained_bytes_,"archived result capacity exhausted");
        RetainedResult held{};held.bytes=held.storage_bytes=record.bytes();held.sha256=record.sha256();
        held.manifest_sha256=record.manifest_sha256();held.query=record.query_id();held.remote_uri=record.uri();
        held.remote_confirmed=record.confirmed();held.publishing=false;held.durable=true;
        held.archived=!record.pending_publication();held.retiring=record.pending_publication();held.archive_expiry=record.expires_at_ms();
        held.deadline=std::chrono::steady_clock::now();held.log_context=std::make_shared<const LogContext>();
        retained_bytes_+=held.storage_bytes;retained_results_.emplace(record.key(),std::move(held));
    }
}
wire::ArchivedResultRecord ResultStore::archive(const std::string &key,uint64_t expires,bool discard) {
    require(valid_key(key) && !archive_directory_.empty() && (journal_ || archive_root_.rfind("hdfs://",0)==0),"durable results not configured");
    std::unique_lock<std::mutex> lock(mutex_);
    const auto found=retained_results_.find(key);
    if(discard && found==retained_results_.end())return {};
    require(!stopping_ && found!=retained_results_.end() && !found->second.publishing && (!found->second.retiring || discard),"result unavailable for archive");
    auto &held=found->second;
    require(!held.archived || held.archive_expiry==expires || (discard && held.archive_expiry==0),"result retention identity conflict");
    require(discard || (expires>durable_metadata::now_ms() && expires-durable_metadata::now_ms()<=7ULL*24*3600000),"invalid result retention deadline");
    require(held.remote_confirmed && held.remote_uri.rfind(archive_root_+"/",0)==0,"result is not a confirmed remote output");
    CleanupClaim cleanup(lock,cleanup_mutex_);if(!cleanup)throw WorkerBusy("result cleanup busy; retry archive");
    wire::ArchivedResultRecord record;record.set_key(key);record.set_query_id(held.query);record.set_uri(held.remote_uri);
    record.set_bytes(held.bytes);record.set_sha256(held.sha256);record.set_manifest_sha256(held.manifest_sha256);
    record.set_worker_id(archive_worker_);record.set_expires_at_ms(discard?0:expires);record.set_confirmed(true);
    // Install responsibility before persistence: an uncertain fsync cannot make
    // a possibly durable record disposable or refund its payload charge.
    const bool first_archive=!held.archived;
    held.archived=true;held.durable=true;held.archive_expiry=record.expires_at_ms();
    if(first_archive || discard)held.deadline=std::chrono::steady_clock::now()+
        (held.cursor && !discard?std::chrono::seconds(60):std::chrono::seconds(0));
    if(discard)held.retiring=true;
    cleanup.run([&]{save_archive(record);return true;});
    return record;
}
bool ResultStore::release_locked(const std::string &key, std::unique_lock<std::mutex> &lock, bool background) {
    const auto found=retained_results_.find(key);
    if(found==retained_results_.end())return true;
    if(found->second.archived && found->second.archive_expiry>durable_metadata::now_ms())return false;
    if(found->second.archived && std::chrono::steady_clock::now()<found->second.deadline)return false;
    found->second.retiring=true;
    found->second.publication_stop->store(true);
    if(found->second.publishing)return false;
    if(!found->second.remote_uri.empty() && !background)return false;
    if(!transport_.erase_artifacts(key))return false;
    worker_detail::CleanupClaim cleanup(lock,cleanup_mutex_);
    if(!cleanup)return false;
    const auto path=found->second.path;
    auto cursor=found->second.cursor;
    if(cursor)cleanup.run([&] {cursor->close();return true;});
    const auto log_context=found->second.log_context;
    if(found->second.hdfs_candidate) {
        found->second.candidate_pin.reset();
        if(!hdfs_result_deleted(*found->second.hdfs_candidate))return false;
        found->second.remote_uri.clear();
    }
    if(!found->second.remote_uri.empty()) {
        const auto uri=found->second.remote_uri;
        const FileFingerprint receipt{found->second.bytes,found->second.sha256};
        const bool confirmed=found->second.remote_confirmed;
        bool removed=false;
        try {removed=cleanup.run([&] {return storage_.erase(uri,receipt,confirmed);});}
        catch(const std::exception &error) {
            if(!found->second.cleanup_reported) {
                found->second.cleanup_reported=true;
                const std::string detail=error.what();
                cleanup.run([&] {diagnostic_(key,"result_cleanup_failed",detail,*log_context);return true;});
            }
        }
        if(!removed)return false;
        found->second.remote_uri.clear();
    }
    std::error_code error;if(!path.empty())cleanup.run([&]{return fs::remove(path,error);});
    if(error) {
        if(!found->second.cleanup_reported) {
            found->second.cleanup_reported=true;
            cleanup.run([&] {diagnostic_(key,"result_cleanup_failed",path.string()+": "+error.message(),*log_context);return true;});
        }
        return false;
    }
    if(found->second.cleanup_reported)
        cleanup.run([&] {diagnostic_(key,"result_cleanup_completed",path.string(),*log_context);return true;});
    if (found->second.durable) {
        try { cleanup.run([&] { erase_archive(key); return true; }); }
        catch (const std::exception &error) {
            if (!found->second.cleanup_reported) {
                found->second.cleanup_reported = true;
                const std::string detail = error.what();
                cleanup.run([&] { diagnostic_(key, "result_cleanup_failed", detail, *log_context); return true; });
            }
            return false;
        }
    }
    retained_bytes_-=found->second.storage_bytes;retained_results_.erase(found);return true;
}
void ResultStore::reap_locked(std::unique_lock<std::mutex> &lock) {
    const auto now=std::chrono::steady_clock::now();
    std::vector<std::string> keys;
    for(const auto &entry:retained_results_)
        if(entry.second.archived ? (durable_metadata::now_ms()>=entry.second.archive_expiry ||
                (entry.second.cursor && now>=entry.second.deadline)) :
            (entry.second.retiring || now>=entry.second.deadline))keys.push_back(entry.first);
    for (const auto &key : keys) {
        auto it = retained_results_.find(key);
        if (it == retained_results_.end()) continue;
        auto &held = it->second;
        if (held.archived && held.cursor && now >= held.deadline) {
            // A lost Master cannot close its cursor. Fence the old reader
            // before releasing the lock and drain it independently of the TTL.
            CleanupClaim cleanup(lock, cleanup_mutex_);
            if (!cleanup) continue;
            const auto cursor = held.cursor;
            held.closed_readers.insert(held.cursor_id);
            cleanup.run([&] { cursor->close(); return true; });
            if (held.cursor == cursor) {
                held.cursor.reset();
                held.cursor_id.clear();
                held.cursor_descriptor.clear();
            }
        }
        release_locked(key,lock,true);
    }
}

void ResultStore::artifact_drained_locked(const std::string &key, std::unique_lock<std::mutex> &lock) {
    const auto found=retained_results_.find(key);
    if(found!=retained_results_.end() && (found->second.retiring ||
        std::chrono::steady_clock::now()>=found->second.deadline))release_locked(key,lock);
}
std::vector<std::shared_ptr<ResultCursor>> ResultStore::readers_locked() const {
    std::vector<std::shared_ptr<ResultCursor>> readers;
    for(const auto &item:retained_results_)if(item.second.cursor)readers.push_back(item.second.cursor);
    return readers;
}
void ResultStore::stop_locked() {
    for(auto &item:retained_results_) {
        if(!item.second.archived)item.second.retiring=true;
        item.second.publication_stop->store(true);
    }
}
std::pair<ResultStore::Results::iterator, ResultStore::Results::iterator>
ResultStore::query_range_locked(std::string prefix) {
    if (!grouped_by_query_) return {retained_results_.begin(), retained_results_.end()};
    const auto first = retained_results_.lower_bound(prefix);
    ++prefix.back(); // Exclusive upper bound for every suffix after '-'.
    return {first, retained_results_.lower_bound(prefix)};
}
void ResultStore::cancel_publications_locked(const QueryLookup &query) {
    if (retained_results_.empty()) return;
    auto [it, end] = query_range_locked(query.prefix);
    for (; it != end; ++it) {
        auto &held = it->second;
        if (held.query != query.id || !held.publishing) continue;
        held.retiring = true;
        held.publication_stop->store(true);
    }
}
bool ResultStore::release(const std::string &key) {
    require(valid_key(key),"invalid result lease key");
    std::unique_lock<std::mutex> lock(mutex_);
    return release_locked(key,lock);
}
bool ResultStore::release_query(const std::string &query) {
    const QueryLookup lookup(query);
    std::unique_lock<std::mutex> lock(mutex_);bool drained=true;
    auto [it, end] = query_range_locked(lookup.prefix);
    while (it != end) {
        const auto current=it++;
        if(current->second.query==query && !release_locked(current->first,lock))drained=false;
    }
    return drained;
}
void ResultStore::renew(const std::string &key, uint32_t lease_ms) {
    validate_lease(lease_ms);require(valid_key(key),"invalid result lease key");
    std::unique_lock<std::mutex> lock(mutex_);
    const auto found=retained_results_.find(key);
    if(found==retained_results_.end() || found->second.retiring || found->second.publishing ||
        (!found->second.archived && std::chrono::steady_clock::now()>=found->second.deadline))
        throw NetworkError("result lease expired or unavailable");
    found->second.deadline=std::chrono::steady_clock::now()+std::chrono::milliseconds(lease_ms);
}
void ResultStore::renew_query(const std::string &query, uint32_t lease_ms) {
    validate_lease(lease_ms);
    const QueryLookup lookup(query);
    std::unique_lock<std::mutex> lock(mutex_);
    const auto now=std::chrono::steady_clock::now();bool found=false;
    const auto [first, end] = query_range_locked(lookup.prefix);
    for (auto it = first; it != end; ++it) {
        const auto &held = it->second;
        if (held.query != query) continue;
        require(!held.retiring && !held.publishing && (held.archived || now < held.deadline), "query result lease expired");
        found = true;
    }
    require(found,"query result lease unavailable");
    const auto deadline = now + std::chrono::milliseconds(lease_ms);
    for (auto it = first; it != end; ++it)
        if (it->second.query == query) it->second.deadline = deadline;
}
std::string ResultStore::hold(const ResultManifest &manifest, uint32_t index, const std::string &digest,
    uint32_t lease_ms, const SourceFactory &acquire_source) {
    validate_lease(lease_ms);
    require(digest.size()==64 && digest.find_first_not_of("0123456789abcdef")==std::string::npos,"invalid result digest");
    const auto wire=encode_result_manifest(manifest);
    const auto manifest_digest=fingerprint_bytes(wire).sha256;
    require(index<manifest.outputs.size() && !is_table_output(manifest),"invalid retained result output");
    const auto task=remote_task_key(manifest.identity);
    const auto key=task+"-result-"+std::to_string(index)+"-held";
    const auto &file=manifest.outputs[index];
    const auto renew_locked = [&](bool concurrent) {
        const auto held = retained_results_.find(key);
        if (held == retained_results_.end()) return false;
        auto &result = held->second;
        require(result.bytes == file.bytes && result.sha256 == digest && result.manifest_sha256 == manifest_digest,
            concurrent ? "concurrent result lease identity conflict" : "result lease identity conflict");
        if (result.retiring || result.publishing || std::chrono::steady_clock::now() >= result.deadline)
            throw NetworkError(concurrent ? "concurrent result lease expired or retiring" : "result lease expired or retiring");
        result.deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(lease_ms);
        return true;
    };
    // Validate the ordinary output outside Worker state locking, then recheck
    // the same Attempt before transferring an independent result hold.
    std::unique_ptr<ResultSource> source_pin;
    {
        std::unique_lock<std::mutex> lock(mutex_);
        if(stopping_) {throw NetworkError("Worker stopping_");}
        if (renew_locked(false)) return key;
        source_pin=acquire_source(manifest,index);
    }
    const auto &block=source_pin->block;
    const auto &source = block.file;
    FileFingerprint fingerprint{};
    try {
        const auto check=[&] {source_pin->check_cancelled();};
        auto local=transport_.acquire_local_artifact(task+output_suffix(file.port,file.partition),file.bytes,check);
        if(local && !local->sha256.empty()) {
            require(local->buffer==block.buffer && local->file==block.file && local->offset==block.offset && local->bytes==block.bytes &&
                same_segments(local->segments,block.segments),"retained result receipt layout differs");
            fingerprint={local->bytes,local->sha256};
        } else {
            fingerprint=block.segments ? fingerprint_local_segments(block.file,*block.segments,check) :
                block.segmented ? fingerprint_local_segment(block.file,block.offset,block.bytes,check) : fingerprint_local_file(block.file,check);
        }
        check();
    } catch(const std::bad_alloc &) {throw;}
    catch(const std::exception &error) {throw NetworkError(error.what());}
    if(fingerprint.bytes!=file.bytes || fingerprint.sha256!=digest) {throw NetworkError("retained result fingerprint differs");}
    std::unique_lock<std::mutex> lock(mutex_);
    if(!source_pin->valid_locked())throw NetworkError("result attempt retired during retention");
    if (renew_locked(true)) return key;
    const auto remote_candidate=std::dynamic_pointer_cast<const HdfsResultBuffer>(block.buffer);
    const auto storage_bytes = (block.buffer || block.segmented) ? file.bytes : fs::file_size(source);
    require(retained_results_.size()<4096 && storage_bytes<=retained_limit_-retained_bytes_,"retained result capacity exhausted");
    const auto path=directory_/(key+".parquet");
    require(!fs::exists(fs::symlink_status(path)),"retained result path already exists");
    retained_results_.emplace(key,RetainedResult{path,file.bytes,storage_bytes,digest,manifest_digest,manifest.identity.query_id,
        std::chrono::steady_clock::now()+std::chrono::milliseconds(lease_ms),
        false,false,true,{},{},{},source_pin->log_context});
    retained_bytes_+=storage_bytes;
    bool linked=false;
    try {
        if(remote_candidate) {
            auto &result=retained_results_.at(key);
            result.path.clear();result.hdfs_candidate=remote_candidate->entry();result.candidate_pin=block.buffer;
            result.remote_uri=hdfs_result_uri(*result.hdfs_candidate);result.remote_confirmed=true;
            promote_hdfs_result(*result.hdfs_candidate);result.publishing=false;return key;
        }
        if(block.buffer || block.segmented) {
            // The unique publishing entry owns this private file. Its source
            // pin and publishing flag fence retirement while copying, so
            // unrelated result cleanup must not serialize these writes.
            linked=true; // Own a partially written file on every failure path.
            lock.unlock();
            try {
                std::ifstream input;
                if (!block.buffer) input.open(source, std::ios::binary);
                std::ofstream output(path,std::ios::binary|std::ios::trunc);
                require((block.buffer || bool(input)) && bool(output),"cannot extract retained result segment");
                std::array<char,65536> buffer;
                const auto copy=[&](uint64_t physical,uint64_t remaining,uint64_t) {
                    if(!block.buffer)input.seekg(static_cast<std::streamoff>(physical));
                    while(remaining) {
                        source_pin->check_cancelled();
                        const auto count=static_cast<std::streamsize>(std::min<uint64_t>(remaining,buffer.size()));
                        if(block.buffer)block.buffer->read(physical,buffer.data(),static_cast<uint64_t>(count));
                        else {input.read(buffer.data(),count);require(input.gcount()==count,"short retained segment");}
                        physical+=static_cast<uint64_t>(count);
                        output.write(buffer.data(),count);require(bool(output),"cannot write retained segment");remaining-=count;
                    }
                };
                if(block.segments)visit_file_segments(*block.segments,0,block.bytes,copy);
                else copy(block.offset,block.bytes,0);
                output.close();require(bool(output),"cannot close retained segment");
            } catch (...) { lock.lock();throw; }
            lock.lock();
            require(!retained_results_.at(key).retiring && source_pin->valid_locked(),"result retired during publication");
        } else {fs::create_hard_link(source,path);linked=true;}
        if(storage_.location) {
            auto &result=retained_results_.at(key);
            result.remote_uri=storage_.location(key);
            const auto uri=result.remote_uri;
            const auto stop=result.publication_stop;
            bool dispatched=false;
            // publishing pins the entry while network I/O runs without the
            // Worker state or global cleanup lock. Release only marks it retiring.
            const bool journal=!archive_directory_.empty() && (journal_ || uri.rfind("hdfs://",0)==0);
            wire::ArchivedResultRecord intent;
            if(journal) {
                intent.set_key(key);intent.set_query_id(result.query);intent.set_uri(uri);intent.set_bytes(file.bytes);
                intent.set_sha256(digest);intent.set_manifest_sha256(result.manifest_sha256);intent.set_worker_id(archive_worker_);
                intent.set_pending_publication(true);result.durable=true;
            }
            lock.unlock();
            try {
                if(journal)save_archive(intent);
                storage_.publish(path,uri,{file.bytes,digest},*stop,dispatched);
                if(journal) {
                    intent.set_confirmed(true);
                    save_archive(intent);
                }
            }
            catch(...) {
                // Only a proof that no CREATE was dispatched can retire an
                // intent without remote deletion. Otherwise recovery retains it.
                lock.lock();
                if (!dispatched) result.remote_uri.clear();
                // release_locked will retry the durable erase independently.
                throw;
            }
            lock.lock();
            result.remote_confirmed=true;
            require(!result.retiring && !stopping_ && source_pin->valid_locked(),"result retired during remote publication");
            // The remote object is now the only retained payload. The Task
            // still owns its original name until the normal Attempt cleanup.
            fs::remove(path);
            result.path.clear();
        } else {
            transport_.publish(key,path,source_pin->log_context);
        }
        retained_results_.at(key).publishing=false;
    } catch (...) {
        retained_results_.at(key).publishing=false;
        if(linked)release_locked(key,lock);
        else {retained_results_.erase(key);retained_bytes_-=storage_bytes;}
        throw;
    }
    return key;
}
std::shared_ptr<ResultCursor> ResultStore::reader(const std::string &key, const std::string &cursor_id,
    const ResultDescriptor &descriptor, const std::string &canonical, uint64_t sequence) {
    std::shared_ptr<ResultCursor> cursor;
    std::string path;uint64_t bytes=0;std::string digest;
    // Opening a cursor releases the lock. Resolve the lease anew on each side.
    const auto readable_locked = [&]() -> RetainedResult & {
        const auto found=retained_results_.find(key);
        if(stopping_ || found==retained_results_.end() || found->second.retiring || found->second.publishing ||
            (!found->second.archived && std::chrono::steady_clock::now()>=found->second.deadline) ||
            (found->second.archived && durable_metadata::now_ms()>=found->second.archive_expiry &&
                (!found->second.cursor || std::chrono::steady_clock::now()>=found->second.deadline)))
            throw ResultLeaseUnavailable("result lease unavailable");
        return found->second;
    };
    {
        std::lock_guard<std::mutex> lock(mutex_);
        auto &held = readable_locked();
        require(!held.closed_readers.count(cursor_id), "result cursor already closed or sequence gap");
        cursor=held.cursor;
        if(!cursor) {
            require(sequence==0 && held.cursor_id.empty(),"result cursor already closed or sequence gap");
            path=held.remote_uri.empty()?held.path.string():held.remote_uri;bytes=held.bytes;digest=held.sha256;
        } else {
            require(held.cursor_id==cursor_id && held.cursor_descriptor==canonical,"result cursor identity conflict");
            if(held.archived)held.deadline=std::chrono::steady_clock::now()+std::chrono::seconds(60);
        }
    }
    if(!cursor) {
        // Instance reconfiguration may wait for active work. Never wait
        // on its mutex_ while owning Worker admission/cancellation state.
        auto candidate=open_cursor_(path,descriptor,bytes,digest);
        std::lock_guard<std::mutex> lock(mutex_);
        auto &held = readable_locked();
        if(!held.cursor) {
            require(!held.closed_readers.count(cursor_id) && held.closed_readers.size()<4096,"result reader closed or history full");
            require(held.cursor_id.empty(),"result cursor already closed");
            size_t readers=0;for(const auto &item:retained_results_)if(item.second.cursor)++readers;
            if(readers>=64)return {};
            held.cursor_id=cursor_id;held.cursor_descriptor=canonical;held.cursor=std::move(candidate);
        }
        require(held.cursor_id==cursor_id && held.cursor_descriptor==canonical,"result cursor identity conflict");
        if(held.archived)held.deadline=std::chrono::steady_clock::now()+std::chrono::seconds(60);
        cursor=held.cursor;
    }
    return cursor;
}
void ResultStore::close_reader(const std::string &key, const std::string &cursor_id) {
    std::shared_ptr<ResultCursor> cursor;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        auto found=retained_results_.find(key);
        if(found!=retained_results_.end()) {
            auto &held=found->second;
            if(held.closed_readers.count(cursor_id))return;
            if(held.cursor_id.empty())held.cursor_id=cursor_id;
            require(held.cursor_id==cursor_id,"result cursor identity conflict");cursor=held.cursor;
        }
    }
    if(cursor)cursor->close();
    {
        std::lock_guard<std::mutex> lock(mutex_);auto found=retained_results_.find(key);
        if(found!=retained_results_.end() && found->second.cursor==cursor && found->second.cursor_id==cursor_id) {
            auto &held=found->second;held.cursor.reset();
            require(held.closed_readers.size()<4096,"result reader history exhausted");
            held.closed_readers.insert(cursor_id);held.cursor_id.clear();held.cursor_descriptor.clear();
            if (held.archived) held.deadline=std::chrono::steady_clock::now();
        }
    }
}
} // namespace lemo::worker_detail
