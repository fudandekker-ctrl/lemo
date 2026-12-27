#include "lemo/worker/block_store.hpp"
#include "lemo/common/query_trace.h"
#include "lemo/common/fingerprint.hpp"
#include "lemo/common/async_log.hpp"
#include "lemo/common/log_record.hpp"
#include <algorithm>
#include <array>
#include <cerrno>
#include <vector>
#include <atomic>
#include <condition_variable>
#include <list>
#include <optional>
#include <fstream>
#include <functional>
#include <chrono>
#include <iostream>
#include <limits>
#include <mutex>
#include <map>
#include <thread>
#include <fcntl.h>
#include <unistd.h>
#include <sys/stat.h>

namespace lemo {
namespace fs=std::filesystem;
namespace {
constexpr uint64_t page_bytes=65536;
struct StoreTrace {
    const bool enabled=lemo_query_trace_enabled();
    uint64_t copy_ns=0, copy_bytes=0, page_ns=0, owner_wait_ns=0,
        disk_budget_ns=0, disk_write_ns=0, disk_write_bytes=0, disk_open_ns=0;
    uint64_t now() const {
        return enabled?static_cast<uint64_t>(std::chrono::duration_cast<std::chrono::nanoseconds>(
            std::chrono::steady_clock::now().time_since_epoch()).count()):0;
    }
    void add(uint64_t &counter,uint64_t begin) {if(enabled)counter+=now()-begin;}
};
struct Budget {
    mutable std::mutex mutex;
    uint64_t capacity=0,used=0;
    std::map<fs::path,uint64_t> pending_delete;
    std::mutex reap_mutex;
    void reap() {
        std::unique_lock<std::mutex> cleanup(reap_mutex,std::try_to_lock);
        if(!cleanup.owns_lock())return;
        std::map<fs::path,uint64_t> pending;
        {std::lock_guard<std::mutex> lock(mutex);pending=pending_delete;}
        for(const auto &entry:pending) {
            std::error_code error;fs::remove(entry.first,error);
            if(!error) {
                std::lock_guard<std::mutex> lock(mutex);
                const auto found=pending_delete.find(entry.first);
                if(found!=pending_delete.end()){used-=found->second;pending_delete.erase(found);}
            }
        }
    }
    void retire(const fs::path &path,uint64_t bytes) noexcept {
        std::error_code error;fs::remove(path,error);
        if(!error){release(bytes);return;}
        try {
            std::lock_guard<std::mutex> lock(mutex);pending_delete.emplace(path,bytes);
            std::cerr<<"Shuffle spill deletion pending: "<<path<<": "<<error.message()<<'\n';
        } catch(...) { /* Retain the charged quota if cleanup metadata cannot be recorded. */ }
    }
    bool reserve(uint64_t bytes) {
        reap();
        std::lock_guard<std::mutex> lock(mutex);
        if(bytes>capacity-used)return false;
        used+=bytes;return true;
    }
    void release(uint64_t bytes) {std::lock_guard<std::mutex> lock(mutex);used-=bytes;}
    uint64_t size() const {std::lock_guard<std::mutex> lock(mutex);return used;}
};
struct Page {
    std::shared_ptr<Budget> budget;
    std::array<char,page_bytes> data;
    uint64_t used=0;
    explicit Page(std::shared_ptr<Budget> value) : budget(std::move(value)) {}
    ~Page(){budget->release(page_bytes);}
};
struct Memory {
    std::vector<std::shared_ptr<Page>> pages;
};
void write_all(int fd,const void *source,uint64_t bytes) {
    auto data=static_cast<const char *>(source);
    while(bytes) {
        const auto count=::write(fd,data,static_cast<size_t>(std::min<uint64_t>(bytes,1024*1024)));
        if(count<0 && errno==EINTR)continue;
        if(count<=0)throw std::runtime_error("cannot write Shuffle spill");
        data+=count;bytes-=static_cast<uint64_t>(count);
    }
}
struct Disk {
    fs::path path;
    std::shared_ptr<Budget> budget;
    uint64_t charged=0;
    int fd=-1;
    bool sealed=false;
    struct stat stamp{};
    // Private integrity metadata for encoded bytes, not a payload format or
    // another output identity. Sealed readers only access these immutable hashes.
    std::vector<std::array<char,64>> page_hashes;
    std::unique_ptr<FingerprintStream> page_hash;
    uint64_t page_hash_bytes=0;
    void finish_page_hash() {
        const auto value=page_hash->finish().sha256;
        std::array<char,64> hash;
        std::copy(value.begin(),value.end(),hash.begin());
        page_hashes.push_back(hash);
        page_hash.reset();page_hash_bytes=0;
    }
    Disk(fs::path value,std::shared_ptr<Budget> capacity):path(std::move(value)),budget(std::move(capacity)) {
        fd=::open(path.c_str(),O_CREAT|O_EXCL|O_RDWR|O_CLOEXEC,0600);
        if(fd<0)throw std::runtime_error("cannot create private Shuffle spill");
    }
    ~Disk() {
        if(fd>=0)::close(fd);
        budget->retire(path,charged);
    }
    void append(const void *source,uint64_t bytes,StoreTrace *trace=nullptr) {
        const auto budget_begin=trace?trace->now():0;
        if(sealed || !budget->reserve(bytes))throw std::runtime_error("Shuffle spill budget exhausted or sealed");
        if(trace)trace->add(trace->disk_budget_ns,budget_begin);
        charged+=bytes;
        const auto write_begin=trace?trace->now():0;
        write_all(fd,source,bytes);
        if(trace && trace->enabled){trace->add(trace->disk_write_ns,write_begin);trace->disk_write_bytes+=bytes;}
        const auto *data=static_cast<const char *>(source);
        uint64_t remaining=bytes;
        while(remaining) {
            if(!page_hash)page_hash=std::make_unique<FingerprintStream>();
            const auto count=std::min<uint64_t>(remaining,page_bytes-page_hash_bytes);
            page_hash->append(data,static_cast<size_t>(count));
            page_hash_bytes+=count;data+=count;remaining-=count;
            if(page_hash_bytes==page_bytes)finish_page_hash();
        }
    }
    void seal() {
        if(sealed)return;
        if(page_hash_bytes)finish_page_hash();
        if(page_hashes.size()!=charged/page_bytes+(charged%page_bytes!=0))
            throw std::runtime_error("incomplete Shuffle spill checksums");
        if(::fstat(fd,&stamp)!=0 || !S_ISREG(stamp.st_mode) || stamp.st_size<0 || uint64_t(stamp.st_size)!=charged)
            throw std::runtime_error("cannot verify complete Shuffle spill writer");
        const auto writer=fd;fd=-1;
        if(::close(writer)!=0)throw std::runtime_error("cannot close Shuffle spill writer");
        sealed=true;
    }
    void check_stamp(int reader) const {
        struct stat current{};
        if(::fstat(reader,&current)!=0)throw std::runtime_error("cannot inspect Shuffle spill reader");
        if(!S_ISREG(current.st_mode) || current.st_dev!=stamp.st_dev || current.st_ino!=stamp.st_ino ||
            current.st_size!=stamp.st_size)
            throw std::runtime_error("immutable Shuffle spill identity or size changed");
    }
    void read(uint64_t offset,void *destination,uint64_t bytes) const {
        if(!sealed)throw std::logic_error("unsealed Shuffle spill read");
        const int reader=::open(path.c_str(),O_RDONLY|O_CLOEXEC|O_NOFOLLOW|O_NONBLOCK);
        if(reader<0)throw std::runtime_error("cannot open Shuffle spill reader");
        struct Close {int fd;~Close(){::close(fd);}} close{reader};
        check_stamp(reader);
        auto data=static_cast<char *>(destination);
        std::array<char,page_bytes> page;
        while(bytes) {
            const auto index=offset/page_bytes;
            const auto page_offset=index*page_bytes;
            const auto page_size=std::min<uint64_t>(page_bytes,charged-page_offset);
            uint64_t loaded=0;
            while(loaded<page_size) {
                const auto count=::pread(reader,page.data()+loaded,static_cast<size_t>(page_size-loaded),
                    static_cast<off_t>(page_offset+loaded));
                if(count<0 && errno==EINTR)continue;
                if(count<=0)throw std::runtime_error("Shuffle spill missing or truncated");
                loaded+=static_cast<uint64_t>(count);
            }
            const auto actual=fingerprint_bytes(std::string_view(page.data(),static_cast<size_t>(page_size))).sha256;
            const auto &expected=page_hashes.at(static_cast<size_t>(index));
            if(!std::equal(actual.begin(),actual.end(),expected.begin()))
                throw std::runtime_error("Shuffle spill checksum differs");
            // Copy from the verified snapshot, never reread unverified bytes.
            const auto within=offset-page_offset;
            const auto count=std::min<uint64_t>(bytes,page_size-within);
            std::memcpy(data,page.data()+within,static_cast<size_t>(count));
            offset+=count;data+=count;bytes-=count;
        }
        check_stamp(reader);
    }
};
class StoredBuffer final : public ManagedBuffer {
public:
    StoredBuffer(std::shared_ptr<Memory> memory,std::shared_ptr<Disk> disk,uint64_t bytes,fs::path directory)
        : memory_(std::move(memory)),disk_(std::move(disk)),bytes_(bytes),directory_(std::move(directory)) {}
    uint64_t size() const override {return bytes_;}
    const fs::path &directory() const {return directory_;}
    void read(uint64_t offset,void *destination,uint64_t bytes) const override {
        if(offset>bytes_ || bytes>bytes_-offset || (bytes && !destination))
            throw std::out_of_range("Shuffle block read outside logical payload");
        std::shared_ptr<Memory> memory;std::shared_ptr<Disk> disk;
        {std::lock_guard<std::mutex> lock(mutex_);memory=memory_;disk=disk_;}
        if(disk){disk->read(offset,destination,bytes);return;}
        auto output=static_cast<char *>(destination);
        while(bytes) {
            const auto index=static_cast<size_t>(offset/page_bytes);
            const auto within=offset%page_bytes;
            const auto &page=*memory->pages.at(index);
            const auto count=std::min<uint64_t>(bytes,page.used-within);
            if(!count)throw std::runtime_error("incomplete Shuffle memory page");
            std::memcpy(output,page.data.data()+within,static_cast<size_t>(count));
            output+=count;offset+=count;bytes-=count;
        }
    }
    bool spill(const fs::path &path,const std::shared_ptr<Budget> &budget,const std::function<bool()> &needed) {
        std::shared_ptr<Memory> memory;
        {std::lock_guard<std::mutex> lock(mutex_);if(disk_ || !memory_)return false;memory=memory_;}
        auto disk=std::make_shared<Disk>(path,budget);
        for(const auto &page:memory->pages) {
            if(!needed())return false;
            disk->append(page->data.data(),page->used);
        }
        disk->seal();
        // New reads select disk only after all writes completed. Readers of the
        // old residency keep its page reservations until their own reads finish.
        {std::lock_guard<std::mutex> lock(mutex_);disk_=std::move(disk);memory_.reset();}
        return true;
    }
private:
    mutable std::mutex mutex_;
    std::shared_ptr<Memory> memory_;
    std::shared_ptr<Disk> disk_;
    const uint64_t bytes_;
    const fs::path directory_;
};
}
struct ShuffleBlockStore::Impl {
    fs::path root;
    std::shared_ptr<Budget> memory=std::make_shared<Budget>(),disk=std::make_shared<Budget>();
    std::mutex mutex;
    std::condition_variable changed;
    std::list<std::weak_ptr<StoredBuffer>> candidates, pending;
    std::optional<uint64_t> spill_target;
    uint64_t sequence=0;
    bool stopping=false,working=false;
    std::mutex stop_mutex;
    std::thread maintenance;
    Impl(fs::path path,uint64_t mem,uint64_t storage) : root(std::move(path)) {
        if(mem>INT64_MAX || storage>INT64_MAX)throw std::invalid_argument("Shuffle store budget exceeds supported size");
        fs::create_directories(root);memory->capacity=mem;disk->capacity=storage;
        maintenance=std::thread([this]{
            try {run();}
            catch(...) {
                // A maintenance failure fences new writes; already published
                // immutable handles remain readable from their last residency.
                std::lock_guard<std::mutex> lock(mutex);
                stopping=true;spill_target.reset();working=false;changed.notify_all();
            }
        });
    }
    ~Impl(){stop();}
    void stop() {
        std::lock_guard<std::mutex> stopping_lock(stop_mutex);
        {std::lock_guard<std::mutex> lock(mutex);stopping=true;spill_target.reset();changed.notify_all();}
        if(maintenance.joinable())maintenance.join();
    }
    fs::path next_path(const fs::path &directory) {
        std::lock_guard<std::mutex> lock(mutex);
        if(sequence==UINT64_MAX)throw std::runtime_error("Shuffle storage identity exhausted");
        return directory/("block-"+std::to_string(++sequence)+".data");
    }
    uint64_t high_watermark() const { return memory->capacity - memory->capacity / 4; }
    // Caller holds mutex. Automatic pressure must never weaken a pending explicit spill.
    void request_locked(uint64_t target) {
        if (stopping) return;
        if (!spill_target || target < *spill_target) spill_target = target;
        changed.notify_all();
    }
    void ready(const std::shared_ptr<StoredBuffer> &buffer, bool resident) {
        std::lock_guard<std::mutex> lock(mutex);
        if(stopping)throw std::runtime_error("Shuffle store stopping");
        if (resident) {
            if (candidates.size() + pending.size() >= 65536) {
                const auto expired = [](const auto &p) { return p.expired(); };
                candidates.remove_if(expired);
                pending.remove_if(expired);
                if (candidates.size() + pending.size() >= 65536)
                    throw std::runtime_error("Shuffle resident block limit");
            }
            candidates.push_back(buffer);
        }
        if (memory->size() > high_watermark()) request_locked(high_watermark());
    }
    void run() {
        std::unique_lock<std::mutex> lock(mutex);
        while(true) {
            changed.wait_for(lock,std::chrono::milliseconds(100),[&]{return stopping || spill_target;});
            if(stopping)break;
            if(!spill_target){lock.unlock();disk->reap();lock.lock();continue;}
            const auto target = *spill_target;
            spill_target.reset();
            working = true;
            pending.swap(candidates);
            while (!stopping && !pending.empty() && memory->size() > target) {
                const auto weak = pending.front();
                auto buffer = weak.lock();
                if (!buffer) { pending.pop_front(); continue; }
                // The strong reference keeps the front entry alive during concurrent pruning.
                lock.unlock();
                bool retry = false;
                try{buffer->spill(next_path(buffer->directory()),disk,[&] {
                    std::lock_guard<std::mutex> guard(mutex);
                    return !stopping && weak.use_count()>1;
                });}
                catch(const std::exception &e){retry=true;std::cerr<<"Shuffle background spill retained memory: "<<e.what()<<'\n';}
                lock.lock();
                if (retry) candidates.splice(candidates.end(), pending, pending.begin());
                else pending.pop_front();
                lock.unlock();
                buffer.reset();
                lock.lock();
            }
            // Preserve unprocessed blocks ahead of newly sealed blocks for the next request.
            candidates.splice(candidates.begin(), pending);
            working=false;changed.notify_all();
        }
    }
    class Sink final : public BlockSink {
        std::shared_ptr<Impl> owner_;
        std::shared_ptr<Memory> memory_=std::make_shared<Memory>();
        std::shared_ptr<Disk> disk_;
        uint64_t bytes_=0;
        bool sealed_=false;
        bool failed_=false;
        fs::path directory_;
        std::string hint_;
        StoreTrace trace_;
        bool page() {
            if(!memory_->pages.empty() && memory_->pages.back()->used<page_bytes)return true;
            if(!owner_->memory->reserve(page_bytes))return false;
            std::shared_ptr<Page> allocated;
            try {
                allocated=std::make_shared<Page>(owner_->memory);
            } catch (...) {
                owner_->memory->release(page_bytes);
                throw;
            }
            memory_->pages.push_back(std::move(allocated));
            return true;
        }
    public:
        Sink(std::shared_ptr<Impl> owner,fs::path directory,std::string hint):owner_(std::move(owner)),directory_(std::move(directory)),hint_(std::move(hint)) {}
        void append_impl(const void *source,uint64_t bytes) {
            const auto owner_begin=trace_.now();
            {std::lock_guard<std::mutex> lock(owner_->mutex);
             trace_.add(trace_.owner_wait_ns,owner_begin);
             if(owner_->stopping)throw std::runtime_error("Shuffle store stopping");}
            if(sealed_ || failed_ || bytes>uint64_t(INT64_MAX)-bytes_ || (bytes && !source))
                throw std::invalid_argument("invalid Shuffle block append");
            auto data=static_cast<const char *>(source);
            while(bytes) {
                bool available=true;
                if(!disk_) {
                    const auto page_begin=trace_.now();available=page();trace_.add(trace_.page_ns,page_begin);
                }
                if(!disk_ && !available) {
                    {
                        std::lock_guard<std::mutex> lock(owner_->mutex);
                        const auto capacity = owner_->memory->capacity;
                        owner_->request_locked(std::min(owner_->high_watermark(), capacity - std::min(capacity, page_bytes)));
                    }
                    const auto open_begin=trace_.now();
                    disk_=std::make_shared<Disk>(owner_->next_path(directory_),owner_->disk);
                    trace_.add(trace_.disk_open_ns,open_begin);
                    for(const auto &part:memory_->pages)disk_->append(part->data.data(),part->used,&trace_);
                    memory_.reset();
                }
                if(disk_){disk_->append(data,bytes,&trace_);bytes_+=bytes;return;}
                auto &part=*memory_->pages.back();const auto count=std::min<uint64_t>(bytes,page_bytes-part.used);
                const auto copy_begin=trace_.now();
                std::memcpy(part.data.data()+part.used,data,static_cast<size_t>(count));
                trace_.add(trace_.copy_ns,copy_begin);if(trace_.enabled)trace_.copy_bytes+=count;
                part.used+=count;bytes_+=count;data+=count;bytes-=count;
            }
        }
        void append(const void *source,uint64_t bytes) override {
            try {append_impl(source,bytes);}
            catch(...) {failed_=true;throw;}
        }
        std::shared_ptr<const ManagedBuffer> seal() override {
            if(sealed_ || failed_)throw std::logic_error("Shuffle sink sealed or failed");
            if(disk_)disk_->seal();
            auto buffer=std::make_shared<StoredBuffer>(memory_,disk_,bytes_,directory_);
            owner_->ready(buffer, memory_ && bytes_);sealed_=true;memory_.reset();disk_.reset();
            if(trace_.enabled)capture_log([&] {
                LogRecord record("worker","shuffle_store","DEBUG","shuffle_store_timing");
                record.field("message","").field("output_path",hint_).field("bytes",bytes_)
                    .field("copy_ns",trace_.copy_ns).field("copy_bytes",trace_.copy_bytes)
                    .field("page_ns",trace_.page_ns).field("owner_wait_ns",trace_.owner_wait_ns)
                    .field("disk_budget_ns",trace_.disk_budget_ns).field("disk_write_ns",trace_.disk_write_ns)
                    .field("disk_write_bytes",trace_.disk_write_bytes).field("disk_open_ns",trace_.disk_open_ns);
                emit_log(std::cout,std::move(record));
            });
            return buffer;
        }
    };
    class ScopedFactory final : public BlockSinkFactory {
        std::shared_ptr<Impl> owner_;
        fs::path directory_;
    public:
        ScopedFactory(std::shared_ptr<Impl> owner,fs::path directory):owner_(std::move(owner)),directory_(std::move(directory)) {}
        std::unique_ptr<BlockSink> create(const std::string &hint) override {return std::make_unique<Sink>(owner_,directory_,hint);}
    };
};
ShuffleBlockStore::ShuffleBlockStore(fs::path root,uint64_t memory,uint64_t disk)
    :impl_(std::make_shared<Impl>(std::move(root),memory,disk)) {}
ShuffleBlockStore::~ShuffleBlockStore(){impl_->stop();}
std::unique_ptr<BlockSink> ShuffleBlockStore::create(const std::string &hint){return std::make_unique<Impl::Sink>(impl_,impl_->root,hint);}
std::shared_ptr<BlockSinkFactory> ShuffleBlockStore::scoped(const fs::path &directory) {
    fs::create_directories(directory);return std::make_shared<Impl::ScopedFactory>(impl_,directory);
}
uint64_t ShuffleBlockStore::memory_used() const{return impl_->memory->size();}
uint64_t ShuffleBlockStore::disk_used() const{return impl_->disk->size();}
void ShuffleBlockStore::request_spill(){std::lock_guard<std::mutex> lock(impl_->mutex);impl_->request_locked(0);}
void ShuffleBlockStore::wait_idle(){std::unique_lock<std::mutex> lock(impl_->mutex);impl_->changed.wait(lock,[&]{return !impl_->spill_target && !impl_->working;});}
} // namespace lemo
