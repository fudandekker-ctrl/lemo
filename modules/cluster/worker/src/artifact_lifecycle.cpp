#include "artifact_lifecycle.hpp"
#include "output_file.hpp"
#include "lemo/common/wire_text.hpp"
#include "lemo/common/fingerprint.hpp"
#include "lemo/worker/hdfs_results.hpp"
#include <algorithm>

namespace lemo::worker_detail {
namespace fs=std::filesystem;
using wire_text::require;
ArtifactLifecycle::ArtifactLifecycle(fs::path tasks,std::mutex &state,NetworkServer &transport,
    Diagnostic diagnostic,ReaderReleased released)
    : tasks_(std::move(tasks)),state_(state),transport_(transport),diagnostic_(std::move(diagnostic)),
      reader_released_(std::move(released)) {}
ArtifactLifecycle::MetadataRead::MetadataRead(ArtifactLifecycle &owner,Record record,const std::string &query)
    : owner_(owner),record_(std::move(record)),
      manifest_(record_->result_ ? &*record_->result_ : nullptr),query_(query) {}
const ResultManifest &ArtifactLifecycle::MetadataRead::manifest() const {
    require(manifest_!=nullptr,"metadata reader has no published manifest");
    return *manifest_;
}
ArtifactLifecycle::MetadataRead::~MetadataRead() {owner_.release_reader(record_,query_);}
std::unique_ptr<ArtifactLifecycle::MetadataRead> ArtifactLifecycle::read_metadata_locked(const Record &record,const std::string &query) {
    // Complete allocations before arming the reader, so an allocation failure
    // cannot run a locking destructor while state locking is still held.
    auto reader=std::unique_ptr<MetadataRead>(new MetadataRead(*this,record,query));
    ++record->metadata_readers_;
    return reader;
}
void ArtifactLifecycle::release_reader(const Record &record,const std::string &query) noexcept {
    try {
        std::unique_lock<std::mutex> lock(state_);--record->metadata_readers_;
        reader_released_(query,lock);
    } catch(...) { /* Original maintenance owner retains any failed cleanup. */ }
}
ArtifactLifecycle::CacheSource::CacheSource(TaskIdentity identity, fs::path path,
        std::shared_ptr<const ManagedBuffer> buffer, FileFingerprint fingerprint)
    : identity_(std::move(identity)), path_(std::move(path)), buffer_(std::move(buffer)),
      fingerprint_(std::move(fingerprint)) {}

bool ArtifactLifecycle::CacheSource::publish(DiskCachePartitions &cache, const DiskCachePartitions::Ticket &ticket) const {
    if (buffer_) return cache.publish_selected(ticket, identity_, *buffer_, fingerprint_);
    return cache.publish_selected(ticket, identity_, path_, fingerprint_);
}

std::unique_ptr<ArtifactLifecycle::CacheSource> ArtifactLifecycle::pin_cache_source_locked(const Record &record,
        const TaskIdentity &identity, uint32_t port, uint32_t partition, const FileFingerprint &fingerprint) {
    if (!record || record->cleanup_pending_locked() || !record->result_ ||
        !(record->result_->identity == identity) || record->result_->table_output) return {};
    const auto &outputs = record->result_->outputs;
    const auto output = std::find_if(outputs.begin(), outputs.end(), [&](const auto &entry) {
        return entry.port == port && entry.partition == partition;
    });
    if (output == outputs.end() || !output->uri.empty() || output->format != ShuffleFormat::Parquet ||
        !output->parquet_parts.empty() || !output->bytes || output->bytes != fingerprint.bytes) return {};
    const auto &block = record->output_blocks_.at(output - outputs.begin());
    if (block.file.empty() != bool(block.buffer) || block.segmented || block.segments || block.offset ||
        block.bytes != output->bytes || block.sha256.size() != 64 || block.sha256 != fingerprint.sha256) return {};
    if (block.buffer && (dynamic_cast<const HdfsResultBuffer *>(block.buffer.get()) ||
            block.buffer->size() != fingerprint.bytes)) return {};

    // Allocate first. Arming a MetadataRead before construction is complete
    // would allow an allocation failure to reacquire the held Worker mutex.
    auto source = std::unique_ptr<CacheSource>(new CacheSource(identity, block.file, block.buffer, fingerprint));
    source->reading_ = read_metadata_locked(record, identity.query_id);
    return source;
}

MaterializedShuffleBlock ArtifactLifecycle::output_block_locked(const Record &record,uint32_t index) const {
    return record->output_blocks_.at(index);
}
std::vector<std::string> ArtifactLifecycle::output_hashes(const MetadataRead &reader,const ResultManifest &expected,
    const std::function<void()> &check_cancelled) const {
    std::vector<std::string> hashes;
    for(size_t i=0;i<expected.outputs.size();++i) {
        const auto &file=expected.outputs[i];
        const auto &block=reader.record_->output_blocks_.at(i);
        check_cancelled();
        if(!file.rows && !file.bytes && block.file.empty()) {
            require(block.sha256==empty_sha256(),"invalid empty Shuffle receipt");
            hashes.push_back(block.sha256);continue;
        }
        if(block.buffer) {
            require(block.file.empty() && block.buffer->size()==file.bytes && block.bytes==file.bytes &&
                block.sha256.size()==64,"invalid managed output receipt");
            hashes.push_back(block.sha256);continue;
        }
        const auto observed = regular_output_file_size(block.file);
        require(observed.has_value(), "output size changed");
        const auto size = *observed;
        if (block.segments) {
            require(validate_file_segments(*block.segments, size) == file.bytes, "output size changed");
        } else {
            require(block.offset <= size && block.bytes <= size - block.offset &&
                (block.segmented || size == file.bytes), "output size changed");
        }
        require(block.bytes==file.bytes && block.sha256.size()==64,"missing published output fingerprint");
        hashes.push_back(block.sha256);
    }
    return hashes;
}
void ArtifactLifecycle::publish_locked(const std::string &key,const Record &record,const TaskSpec &spec,ResultManifest result,
    std::vector<MaterializedShuffleBlock> blocks,std::shared_ptr<const LogContext> log_context) {
    require(record && !record->result_ && !record->metadata_readers_,"output metadata already published or being read");
    std::vector<ArtifactPublication> artifacts;
    artifacts.reserve(result.outputs.size());
    for (size_t i = 0; i < result.outputs.size(); ++i) {
        auto &file = result.outputs[i];
        const auto object = key + output_suffix(file.port, file.partition);
        if(file.uri.empty() && !empty_shuffle_output(spec,file))artifacts.push_back({object, blocks[i].file, blocks[i].offset,
            (blocks[i].buffer || blocks[i].segmented) ? std::optional<uint64_t>(blocks[i].bytes) : std::nullopt,log_context,blocks[i].sha256,blocks[i].segments,blocks[i].buffer});
        file.path = fs::path("/objects") / object;
    }
    for (size_t i = 0; i < result.metrics.size(); ++i) {
        auto &metric = result.metrics[i];
        if (metric.path.empty()) continue;
        const auto object = key + "-metric-" + std::to_string(i);
        artifacts.push_back({object, metric.path, 0, metric.bytes, log_context, metric.sha256, {}, {}});
        metric.path = fs::path("/objects") / object;
    }
    if(!artifacts.empty())transport_.publish_segments(artifacts);
    record->output_blocks_ = std::move(blocks);
    record->result_ = std::move(result);
}
bool ArtifactLifecycle::revoke_locked(const std::string &key) {
    const auto outputs = transport_.erase_artifacts(key + "-port-");
    const auto metrics = transport_.erase_artifacts(key + "-metric-");
    return outputs && metrics;
}
bool ArtifactLifecycle::remove_locked(const std::string &key,Record &record,bool whole_task,CleanupClaim &cleanup,const LogContext &context) {
    if(record && record->metadata_readers_)return false;
    if (!record) return true;
    if(whole_task) {
        record->result_.reset();
        auto blocks=std::move(record->output_blocks_);
        cleanup.run([&] {blocks.clear();return true;});
    }
    const auto folder=tasks_/key;
    const auto path=whole_task?folder:folder/"inputs";
    const auto error=cleanup.run([&] {return worker_detail::remove_private_files(path);});
    cleanup.run([&] {report_cleanup(record,path,error,context);return true;});
    if(error) {
        record->cleanup_pending_=true;
        if(!record->cleanup_reported_) {
            record->cleanup_reported_=true;
            cleanup.run([&] {diagnostic_(key,"cleanup_failed",path.string()+": "+error.message(),context);return true;});
        }
        return false;
    }
    if(record->cleanup_reported_)
        cleanup.run([&] {diagnostic_(key,"cleanup_completed",path.string(),context);return true;});
    record->staging_lease_.reset();
    record->staging_bytes_=0;
    record->cleanup_pending_=false;record->cleanup_reported_=false;
    if (whole_task) record.reset();
    return true;
}
ArtifactLifecycle::InputCleanup::InputCleanup(fs::path path,Record record,std::shared_ptr<const LogContext> context)
    : path_(std::move(path)),record_(std::move(record)),context_(std::move(context)) {}
ArtifactLifecycle::InputCleanup::~InputCleanup() {ArtifactLifecycle::release_inputs(path_,record_,*context_);}
void ArtifactLifecycle::release_inputs(const fs::path &path,const Record &record,const LogContext &context) {
    const auto error=remove_private_files(path);
    report_cleanup(record,path,error,context);
    if(error) {log_cleanup_error(path,error,context);return;}
    record->staging_lease_.reset();
    record->staging_bytes_=0;
}
void ArtifactLifecycle::report_cleanup(const Record &record,const fs::path &path,
    const std::error_code &error,const LogContext &context) noexcept {
    capture_log([&] {
        if(!error && !record->cleanup_failed_since_)return;
        const auto now=std::chrono::steady_clock::now();
        const auto message=error ? error.message() : std::string{};
        if(error && record->cleanup_failed_since_ && record->cleanup_error_==error && record->cleanup_path_==path)return;
        if(!record->cleanup_failed_since_)record->cleanup_failed_since_=now;
        record->cleanup_error_=error;
        record->cleanup_path_=path;
        const auto elapsed=std::chrono::duration_cast<std::chrono::nanoseconds>(
            now-*record->cleanup_failed_since_).count();
        LogRecord event("worker","artifact_lifecycle",error ? "WARN" : "INFO","artifact_cleanup");
        event.context(context).field("state",error ? "failed" : "recovered")
            .field("path",path.string()).field("staging_reserved_bytes",record->staging_bytes_)
            .field("cleanup_wait_ns",uint64_t(elapsed)).field("error",message)
            .field("error_code",uint64_t(error.value())).field("error_category",error.category().name());
        emit_log(std::clog,std::move(event));
        if(!error)record->cleanup_failed_since_.reset();
    });
}
std::unique_ptr<ArtifactLifecycle::InputCleanup> ArtifactLifecycle::stage_inputs(const std::string &key,const Record &record,
    ShuffleStagingReservation reservation,std::shared_ptr<const LogContext> context) {
    record->staging_bytes_=reservation.bytes;
    record->staging_lease_=std::move(reservation.hold);
    return std::unique_ptr<InputCleanup>(new InputCleanup(tasks_/key/"inputs",record,std::move(context)));
}
} // namespace lemo::worker_detail
