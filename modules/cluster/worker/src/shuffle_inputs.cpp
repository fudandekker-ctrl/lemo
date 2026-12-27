#include "shuffle_input_filesystem.hpp"
#include "lemo/worker/shuffle_io.hpp"
#include "lemo/common/query_trace.h"
#include "lemo/common/log_record.hpp"
#include "lemo/common/async_log.hpp"
#include <algorithm>
#include <chrono>
#include <iostream>
#include <cstring>
#include <limits>
#include <stdexcept>

namespace lemo::worker_detail {
bool LocalInputSnapshot::read(void *out, uint64_t offset, uint64_t count) const {
    std::lock_guard<std::mutex> lock(mutex_);
    if (!data_ || offset > size_ || count > size_ - offset) return false;
    if (count) std::memcpy(out, data_.get() + offset, count);
    return true;
}
bool LocalInputSnapshot::write(const char *data, uint64_t offset, uint64_t count) {
    std::lock_guard<std::mutex> lock(mutex_);
    if (!data_ || offset > size_ || count > size_ - offset) return false;
    if (count) std::memcpy(data_.get() + offset, data, count);
    return true;
}
ShuffleInputStore::ShuffleInputStore(uint64_t capacity,std::string identity):budget_(std::make_shared<Budget>()),
    prefix_("lemo-shuffle://"+identity+"/") {budget_->capacity=capacity;}
std::shared_ptr<ShuffleInputBlock> ShuffleInputStore::allocate(uint64_t bytes) {
    if (bytes > budget_->capacity) return {};
    std::lock_guard<std::mutex> admission(admission_);
    // Never force a remote download onto disk for an optional local copy.
    // No I/O or callback runs under admission_ or a snapshot lock.
    while (!snapshots_.empty() && bytes > budget_->capacity - used()) {
        auto snapshot = snapshots_.front().lock();
        snapshots_.pop_front();
        if (snapshot) {
            std::lock_guard<std::mutex> lock(snapshot->mutex_);
            snapshot->data_.reset();
        }
    }
    return allocate_bytes(bytes);
}
std::shared_ptr<LocalInputSnapshot> ShuffleInputStore::try_snapshot(uint64_t bytes) {
    if (!bytes || bytes > budget_->capacity) return {};
    std::lock_guard<std::mutex> admission(admission_);
    if (snapshots_.size() >= 4096) {
        snapshots_.erase(std::remove_if(snapshots_.begin(), snapshots_.end(),
            [](const auto &item) { return item.expired(); }), snapshots_.end());
        if (snapshots_.size() >= 4096) return {};
    }
    try {
        auto block = allocate_bytes(bytes);
        if (!block) return {};
        auto snapshot = std::make_shared<LocalInputSnapshot>();
        snapshot->data_ = std::move(block->memory);
        snapshot->size_ = bytes;
        snapshots_.push_back(snapshot);
        return snapshot;
    } catch (const std::bad_alloc &) { return {}; }
}
std::shared_ptr<ShuffleInputBlock> ShuffleInputStore::allocate_bytes(uint64_t bytes) {
    if(bytes>std::numeric_limits<size_t>::max() || bytes>INT64_MAX)return {};
    struct Reservation {
        std::shared_ptr<Budget> budget;uint64_t bytes=0;bool admitted=false;
        ~Reservation(){if(admitted){std::lock_guard<std::mutex> lock(budget->mutex);budget->used-=bytes;}}
    };
    auto reservation=std::make_shared<Reservation>();reservation->budget=budget_;reservation->bytes=bytes;
    {
        std::lock_guard<std::mutex> lock(budget_->mutex);
        if(!budget_->capacity || bytes>budget_->capacity-budget_->used)return {};
        budget_->used+=bytes;reservation->admitted=true;
    }
    try {
        auto block=std::make_shared<ShuffleInputBlock>();block->bytes=bytes;
        // A Task route can share the byte array independently of its cache
        // entry. Keep the quota until the last array owner frees the actual
        // allocation, rather than just until the original block is destroyed.
        block->memory=std::shared_ptr<char[]>(new char[static_cast<size_t>(bytes)],
            [reservation](char *data) mutable {
                delete[] data;
                // A weak array reference may keep the shared_ptr control block
                // alive. It must not retain quota after the bytes are freed.
                reservation.reset();
            });
        return block;
    } catch(const std::bad_alloc &) {return {};}
}
uint64_t ShuffleInputStore::used() const {std::lock_guard<std::mutex> lock(budget_->mutex);return budget_->used;}
std::string ShuffleInputStore::register_block(const std::shared_ptr<ShuffleInputBlock> &block) {
    std::lock_guard<std::mutex> lock(mutex_);
    if(next_==UINT64_MAX)throw std::runtime_error("Shuffle input identity exhausted");
    auto path=prefix_+std::to_string(++next_)+".parquet";blocks_.emplace(path,block);return path;
}
void ShuffleInputStore::erase(const std::string &path) {std::lock_guard<std::mutex> lock(mutex_);blocks_.erase(path);}
std::shared_ptr<ShuffleInputBlock> ShuffleInputStore::find(const std::string &path) {
    std::lock_guard<std::mutex> lock(mutex_);auto found=blocks_.find(path);
    return found==blocks_.end() ? nullptr : found->second.lock();
}
ShuffleTaskInputs::~ShuffleTaskInputs() {
    for (const auto &input : inputs) store->erase(input.second.first);
    for (const auto &input : parts_)
        for (const auto &part : input.second) store->erase(part.first);
}
void ShuffleTaskInputs::add(uint32_t input,const std::shared_ptr<ShuffleInputBlock> &block) {
    if(inputs.count(input))throw std::invalid_argument("duplicate Shuffle input binding");
    const auto path=store->register_block(block);
    try {inputs.emplace(input,std::make_pair(path,block));}catch(...){store->erase(path);throw;}
}
void ShuffleTaskInputs::register_parquet_parts(uint32_t input, const std::vector<uint64_t> &parts) {
    if (parts.empty()) return;
    const auto &backing=block(input);
    validate_parquet_parts(parts, backing->bytes);
    const auto inserted=parts_.try_emplace(input);
    if (!inserted.second) throw std::invalid_argument("duplicate multipart Shuffle binding");
    auto &registered=inserted.first->second;
    registered.reserve(parts.size());
    uint64_t offset=0;
    for (const auto bytes : parts) {
        auto part=std::make_shared<ShuffleInputBlock>(*backing);
        part->physical_identity=std::make_shared<const char>(0);
        part->bytes=bytes;
        part->payload_offset=offset;
        auto path=store->register_block(part);
        registered.emplace_back(std::move(path),std::move(part));
        offset+=bytes;
    }
}
void ShuffleTaskInputs::record_failure(uint32_t input,const std::string &message,std::optional<ShuffleBlockIdentity> identity) {
    std::lock_guard<std::mutex> lock(failure_mutex_);if(!failure_){failure_=std::make_pair(input,message.substr(0,4096));shuffle_failure_=std::move(identity);}
}
std::optional<std::pair<uint32_t,std::string>> ShuffleTaskInputs::failure() const {
    std::lock_guard<std::mutex> lock(failure_mutex_);return failure_;
}
std::optional<ShuffleBlockIdentity> ShuffleTaskInputs::shuffle_failure() const {
    std::lock_guard<std::mutex> lock(failure_mutex_);return shuffle_failure_;
}
namespace {
class InputFileSystem final : public duckdb::FileSystem {
    struct Handle final : duckdb::FileHandle {
        std::shared_ptr<ShuffleInputBlock> block;
        duckdb::unique_ptr<duckdb::FileHandle> file;
        uint64_t position=0;
        const bool trace=lemo_query_trace_enabled();
        std::atomic<uint64_t> read_ns{0},read_bytes{0},await_ns{0};
        uint64_t stamp() const {return trace?static_cast<uint64_t>(std::chrono::duration_cast<std::chrono::nanoseconds>(std::chrono::steady_clock::now().time_since_epoch()).count()):0;}
        Handle(InputFileSystem &fs,const std::string &path,duckdb::FileOpenFlags flags,
            std::shared_ptr<ShuffleInputBlock> value):FileHandle(fs,path,flags),block(std::move(value)) {}
        void Close() override {
            if(!block)return;
            if(trace)capture_log([&] {
                LogRecord record("worker","shuffle_inputs","DEBUG","shuffle_input_io");
                record.field("message","").field("input_path",path).field("handle_id",stamp())
                    .field("read_ns",read_ns.load()).field("read_bytes",read_bytes.load()).field("await_ns",await_ns.load());
                emit_log(std::cout,std::move(record));
            });
            file.reset();block.reset();
        }
        ~Handle() override {Close();}
    };
    std::shared_ptr<ShuffleInputStore> store_;
    duckdb::unique_ptr<duckdb::FileSystem> local_=CreateLocal();
public:
    explicit InputFileSystem(std::shared_ptr<ShuffleInputStore> store):store_(std::move(store)) {}
    std::string GetName() const override {return "lemo_shuffle_inputs";}
    bool CanHandleFile(const std::string &path) override {return path.rfind(store_->prefix(),0)==0;}
    bool IsLocalFileSystem() const override {return true;}
    bool CanSeek() override {return true;}
    duckdb::unique_ptr<duckdb::FileHandle> OpenFile(const std::string &path,duckdb::FileOpenFlags flags,
        duckdb::optional_ptr<duckdb::FileOpener> opener=nullptr) override {
        if(!flags.OpenForReading() || flags.OpenForWriting())throw std::invalid_argument("Shuffle inputs are read-only");
        auto block=store_->find(path);
        if (!block && flags.ReturnNullIfNotExists()) return nullptr;
        if (!block) throw std::runtime_error("Shuffle input registration expired: " + path);
        if(block->check_cancelled)block->check_cancelled();
        auto handle=duckdb::make_uniq<Handle>(*this,path,flags,std::move(block));
        const auto await_begin=handle->stamp();
        if(handle->block->await_ready)handle->block->await_ready();
        if(handle->trace)handle->await_ns=handle->stamp()-await_begin;
        // Pin the original file even on a snapshot hit. Eviction must not
        // redirect an open reader to a new file at the same path.
        if(!handle->block->memory && !handle->block->read_at)try {
            handle->file=local_->OpenFile(handle->block->local.file.string(),duckdb::FileFlags::FILE_FLAGS_READ,opener);
        } catch(const std::bad_alloc &) {throw;}
        catch(const std::exception &error) {if(handle->block->read_failed)handle->block->read_failed(error.what());throw;}
        return std::move(handle);
    }
    void Read(duckdb::FileHandle &file,void *buffer,int64_t bytes,duckdb::idx_t offset) override {
        auto &handle=file.Cast<Handle>();auto &block=*handle.block;
        const auto begin=handle.stamp();
        try {
            if(block.check_cancelled)block.check_cancelled();
            if(bytes<0 || offset>block.bytes || static_cast<uint64_t>(bytes)>block.bytes-offset)
                throw std::runtime_error("Shuffle input read outside selected block");
            offset+=block.payload_offset;
            if(block.memory) {if(bytes)std::memcpy(buffer,block.memory.get()+offset,static_cast<size_t>(bytes));}
            else if(block.read_at)block.read_at(buffer,bytes,offset);
            else if (!block.snapshot || !block.snapshot->read(buffer, offset, bytes)) {
                if(block.local.segments)visit_file_segments(*block.local.segments,offset,static_cast<uint64_t>(bytes),
                    [&](uint64_t physical,uint64_t count,uint64_t copied) {
                        local_->Read(*handle.file,static_cast<char *>(buffer)+copied,static_cast<int64_t>(count),physical);
                    });
                else local_->Read(*handle.file,buffer,bytes,block.local.offset+offset);
            }
        } catch(const Cancelled &) {throw;}
        catch(const std::bad_alloc &) {throw;}
        catch(const ShuffleStagingError &) {throw;}
        // A window-wide failure already names its actual selected input;
        // recording it against this logical handle would revoke another map.
        catch(const ShuffleFetchFailure &) {throw;}
        catch(const std::exception &error) {if(block.read_failed)block.read_failed(error.what());throw;}
        if(handle.trace){handle.read_ns+=handle.stamp()-begin;handle.read_bytes+=static_cast<uint64_t>(bytes);}

    }
    int64_t Read(duckdb::FileHandle &file,void *buffer,int64_t bytes) override {
        auto &handle=file.Cast<Handle>();
        if(bytes<0)throw std::runtime_error("negative Shuffle input read");
        const auto count=std::min<uint64_t>(bytes,handle.block->bytes-handle.position);
        Read(file,buffer,static_cast<int64_t>(count),handle.position);handle.position+=count;return static_cast<int64_t>(count);
    }
    int64_t GetFileSize(duckdb::FileHandle &file) override {return static_cast<int64_t>(file.Cast<Handle>().block->bytes);}
    duckdb::timestamp_t GetLastModifiedTime(duckdb::FileHandle &) override {return duckdb::timestamp_t(0);}
    duckdb::FileType GetFileType(duckdb::FileHandle &) override {return duckdb::FileType::FILE_TYPE_REGULAR;}
    bool OnDiskFile(duckdb::FileHandle &file) override {const auto &block=*file.Cast<Handle>().block;return !block.memory && !block.local.buffer;}
    void Seek(duckdb::FileHandle &file,duckdb::idx_t offset) override {
        auto &handle=file.Cast<Handle>();if(offset>handle.block->bytes)throw std::runtime_error("Shuffle seek outside block");handle.position=offset;
    }
    duckdb::idx_t SeekPosition(duckdb::FileHandle &file) override {return file.Cast<Handle>().position;}
    bool FileExists(const std::string &path,duckdb::optional_ptr<duckdb::FileOpener> =nullptr) override {return bool(store_->find(path));}
    duckdb::vector<duckdb::OpenFileInfo> Glob(const std::string &path,duckdb::FileOpener * =nullptr) override {
        if(!store_->find(path))return {};return {duckdb::OpenFileInfo(path)};
    }
    duckdb::FileMetadata Stats(duckdb::FileHandle &file) override {
        duckdb::FileMetadata metadata;metadata.file_size=GetFileSize(file);metadata.file_type=duckdb::FileType::FILE_TYPE_REGULAR;
        metadata.last_modification_time=duckdb::timestamp_t(0);metadata.version_tag=file.GetPath();return metadata;
    }
    duckdb::optional<duckdb::FileMetadata> GetStatsIfExists(const duckdb::OpenFileInfo &file,
        duckdb::optional_ptr<duckdb::FileOpener> =nullptr) override {
        auto block=store_->find(file.path);if(!block)return duckdb::optional<duckdb::FileMetadata>();
        duckdb::FileMetadata metadata;metadata.file_size=static_cast<int64_t>(block->bytes);
        metadata.file_type=duckdb::FileType::FILE_TYPE_REGULAR;metadata.last_modification_time=duckdb::timestamp_t(0);metadata.version_tag=file.path;
        return metadata;
    }
};
}
duckdb::unique_ptr<duckdb::FileSystem> shuffle_input_file_system(std::shared_ptr<ShuffleInputStore> store) {
    return duckdb::make_uniq<InputFileSystem>(std::move(store));
}
}
