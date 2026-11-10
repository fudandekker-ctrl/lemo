#include "result_store.hpp"
#include "cspark/worker/hdfs_results.hpp"
#include "staging_cleanup.hpp"
#include "cspark/common/wire_text.hpp"
#include "cspark/storage/immutable_file.hpp"
#include <algorithm>
#include <array>
#include <fstream>

namespace cspark::worker_detail {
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
bool ResultStore::release_locked(const std::string &key, std::unique_lock<std::mutex> &lock, bool background) {
    const auto found=retained_results_.find(key);
    if(found==retained_results_.end())return true;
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
    retained_bytes_-=found->second.storage_bytes;retained_results_.erase(found);return true;
}
void ResultStore::reap_locked(std::unique_lock<std::mutex> &lock) {
    const auto now=std::chrono::steady_clock::now();
    std::vector<std::string> keys;
    for(const auto &entry:retained_results_)
        if(entry.second.retiring || now>=entry.second.deadline)keys.push_back(entry.first);
    for(const auto &key:keys) {
        const auto found=retained_results_.find(key);
        if(found!=retained_results_.end() && (found->second.retiring ||
            std::chrono::steady_clock::now()>=found->second.deadline))release_locked(key,lock,true);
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
        item.second.retiring=true;
        item.second.publication_stop->store(true);
    }
}
void ResultStore::cancel_publications_locked(const std::string &query) {
    for(auto &item:retained_results_)if(item.second.query==query && item.second.publishing) {
        item.second.retiring=true;item.second.publication_stop->store(true);
    }
}
bool ResultStore::release(const std::string &key) {
    require(valid_key(key),"invalid result lease key");
    std::unique_lock<std::mutex> lock(mutex_);
    return release_locked(key,lock);
}
bool ResultStore::release_query(const std::string &query) {
    remote_task_key({query,0,0,0});
    std::unique_lock<std::mutex> lock(mutex_);bool drained=true;
    for(auto it=retained_results_.begin();it!=retained_results_.end();) {
        const auto current=it++;
        if(current->second.query==query && !release_locked(current->first,lock))drained=false;
    }
    return drained;
}
void ResultStore::renew(const std::string &key, uint32_t lease_ms) {
    validate_lease(lease_ms);require(valid_key(key),"invalid result lease key");
    std::unique_lock<std::mutex> lock(mutex_);
    const auto found=retained_results_.find(key);
    if(found==retained_results_.end() || found->second.retiring || found->second.publishing || std::chrono::steady_clock::now()>=found->second.deadline)
        throw NetworkError("result lease expired or unavailable");
    found->second.deadline=std::chrono::steady_clock::now()+std::chrono::milliseconds(lease_ms);
}
void ResultStore::renew_query(const std::string &query, uint32_t lease_ms) {
    validate_lease(lease_ms);remote_task_key({query,0,0,0});
    std::unique_lock<std::mutex> lock(mutex_);
    const auto now=std::chrono::steady_clock::now();bool found=false;
    for(const auto &item:retained_results_)if(item.second.query==query) {
        require(!item.second.retiring && !item.second.publishing && now<item.second.deadline,"query result lease expired");found=true;
    }
    require(found,"query result lease unavailable");
    for(auto &item:retained_results_)if(item.second.query==query)
        item.second.deadline=now+std::chrono::milliseconds(lease_ms);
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
    // Validate the ordinary output outside Worker state locking, then recheck
    // the same Attempt before transferring an independent result hold.
    std::unique_ptr<ResultSource> source_pin;
    {
        std::unique_lock<std::mutex> lock(mutex_);
        if(stopping_) {throw NetworkError("Worker stopping_");}
        const auto held=retained_results_.find(key);
        if(held!=retained_results_.end()) {
            require(held->second.bytes==file.bytes && held->second.sha256==digest &&
                held->second.manifest_sha256==manifest_digest,"result lease identity conflict");
            if((held->second.retiring || held->second.publishing) || std::chrono::steady_clock::now()>=held->second.deadline) {
                throw NetworkError("result lease expired or retiring");
            }
            held->second.deadline=std::chrono::steady_clock::now()+std::chrono::milliseconds(lease_ms);
            return key;
        }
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
    const auto held=retained_results_.find(key);
    if(held!=retained_results_.end()) {
        require(held->second.bytes==file.bytes && held->second.sha256==digest && held->second.manifest_sha256==manifest_digest,
            "concurrent result lease identity conflict");
        if((held->second.retiring || held->second.publishing) || std::chrono::steady_clock::now()>=held->second.deadline) {
            throw NetworkError("concurrent result lease expired or retiring");
        }
        held->second.deadline=std::chrono::steady_clock::now()+std::chrono::milliseconds(lease_ms);
        return key;
    }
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
            transport_.publish_segments({{key,{},0,file.bytes,source_pin->log_context,digest,{},block.buffer}});
            promote_hdfs_result(*result.hdfs_candidate);result.publishing=false;return key;
        }
        if(block.buffer || block.segmented) {
            worker_detail::CleanupClaim cleanup(lock,cleanup_mutex_);
            require(bool(cleanup),"result publication cleanup busy; retry");
            linked=true; // Own a partially written file on every failure path.
            cleanup.run([&] {
                std::ifstream input(source,std::ios::binary);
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
                output.close();require(bool(output),"cannot close retained segment");return true;
            });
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
            lock.unlock();
            try {storage_.publish(path,uri,{file.bytes,digest},*stop,dispatched);}
            catch(...) {lock.lock();if(!dispatched)result.remote_uri.clear();throw;}
            lock.lock();
            result.remote_confirmed=true;
            require(!result.retiring && !stopping_ && source_pin->valid_locked(),"result retired during remote publication");
        }
        transport_.publish(key,path,source_pin->log_context);retained_results_.at(key).publishing=false;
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
    {
        std::lock_guard<std::mutex> lock(mutex_);
        const auto found=retained_results_.find(key);
        if(stopping_ || found==retained_results_.end() || found->second.retiring || found->second.publishing ||
            std::chrono::steady_clock::now()>=found->second.deadline)
            throw ResultLeaseUnavailable("result lease unavailable");
        auto &held=found->second;cursor=held.cursor;
        if(!cursor) {
            require(sequence==0 && held.cursor_id.empty(),"result cursor already closed or sequence gap");
            path=held.remote_uri.empty()?held.path.string():held.remote_uri;bytes=held.bytes;digest=held.sha256;
        } else require(held.cursor_id==cursor_id && held.cursor_descriptor==canonical,"result cursor identity conflict");
    }
    if(!cursor) {
        // Instance reconfiguration may wait for active work. Never wait
        // on its mutex_ while owning Worker admission/cancellation state.
        auto candidate=open_cursor_(path,descriptor,bytes,digest);
        std::lock_guard<std::mutex> lock(mutex_);
        const auto found=retained_results_.find(key);
        if(stopping_ || found==retained_results_.end() || found->second.retiring || found->second.publishing ||
            std::chrono::steady_clock::now()>=found->second.deadline)
            throw ResultLeaseUnavailable("result lease unavailable");
        auto &held=found->second;
        if(!held.cursor) {
            require(held.cursor_id.empty(),"result cursor already closed");
            size_t readers=0;for(const auto &item:retained_results_)if(item.second.cursor)++readers;
            if(readers>=64)return {};
            held.cursor_id=cursor_id;held.cursor_descriptor=canonical;held.cursor=std::move(candidate);
        }
        require(held.cursor_id==cursor_id && held.cursor_descriptor==canonical,"result cursor identity conflict");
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
            if(held.cursor_id.empty())held.cursor_id=cursor_id;
            require(held.cursor_id==cursor_id,"result cursor identity conflict");cursor=held.cursor;
        }
    }
    if(cursor)cursor->close();
    {
        std::lock_guard<std::mutex> lock(mutex_);auto found=retained_results_.find(key);
        if(found!=retained_results_.end() && found->second.cursor==cursor)found->second.cursor.reset();
    }
}
} // namespace cspark::worker_detail
