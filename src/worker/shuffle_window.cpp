#include "shuffle_inputs.hpp"
#include "cspark/worker/shuffle_io.hpp"
#include "cspark/common/rpc_trace.hpp"
#include <algorithm>
#include <chrono>
#include <condition_variable>
#include <exception>
#include <fcntl.h>
#include <thread>
#include <unistd.h>
#include <cerrno>
#include <list>
#include <sys/stat.h>

namespace cspark::worker_detail {
namespace {
bool same_cache_identity(const struct stat &left,const struct stat &right) {
#ifdef __APPLE__
    const auto lm=left.st_mtimespec,rm=right.st_mtimespec,lc=left.st_ctimespec,rc=right.st_ctimespec;
#else
    const auto lm=left.st_mtim,rm=right.st_mtim,lc=left.st_ctim,rc=right.st_ctim;
#endif
    return S_ISREG(left.st_mode) && S_ISREG(right.st_mode) &&
        left.st_dev==right.st_dev && left.st_ino==right.st_ino && left.st_size==right.st_size &&
        lm.tv_sec==rm.tv_sec && lm.tv_nsec==rm.tv_nsec && lc.tv_sec==rc.tv_sec && lc.tv_nsec==rc.tv_nsec;
}
}
struct ShuffleReadWindow::Impl {
    struct Descriptor {
        int fd=-1;struct stat identity{};
        explicit Descriptor(const std::filesystem::path &path) {
            fd=::open(path.c_str(),O_RDONLY|O_CLOEXEC|O_NOFOLLOW);
            if(fd<0)throw ShuffleStagingError("cannot open verified Shuffle cache file");
            if(::fstat(fd,&identity)!=0 || !S_ISREG(identity.st_mode)) {
                ::close(fd);fd=-1;throw ShuffleStagingError("invalid Shuffle cache descriptor");
            }
        }
        ~Descriptor(){if(fd>=0)::close(fd);}
    };
    struct Entry {
        ShuffleReadRequest request;
        bool loading=false,resident=false,verified=false;
        bool idle=false;
        std::list<Entry *>::iterator idle_position{},descriptor_position{};
        std::shared_ptr<Descriptor> descriptor;
        struct stat verified_identity{};
        size_t readers=0;
    };
    struct Pin {
        Impl &owner;Entry &entry;bool active=false;
        Pin(Impl &owner,Entry &entry):owner(owner),entry(entry),active(true) {
            if(entry.idle){owner.active.splice(owner.active.end(),owner.idle,entry.idle_position);entry.idle=false;}
            ++entry.readers;
        }
        Pin(const Pin &)=delete;
        Pin(Pin &&other) noexcept:owner(other.owner),entry(other.entry),active(other.active) {other.active=false;}
        ~Pin() {
            if(!active)return;
            {std::lock_guard<std::mutex> lock(owner.mutex);
                if(!--entry.readers && entry.resident) {
                    owner.idle.splice(owner.idle.end(),owner.active,entry.idle_position);entry.idle=true;
                }
            }
            owner.changed.notify_all();
        }
    };
    ShuffleReadBudget &budget;
    uint64_t capacity,used=0,opens=0;
    size_t descriptor_limit;
    std::list<Entry *> idle,active,descriptors;
    std::map<uint32_t,Entry> entries;
    mutable std::mutex mutex;
    CancellationEvent changed;
    CancellationSource cancellation;
    CancellationContext check_cancelled;
    std::exception_ptr failure;
    std::thread loader;
    Impl(ShuffleReadBudget &budget,uint64_t capacity,CancellationContext check,size_t limit)
        :budget(budget),capacity(capacity),descriptor_limit(limit),check_cancelled(check.with(cancellation.token())) {}
    void check() const {check_cancelled();}
    std::shared_ptr<Descriptor> file_for(Entry &entry) {
        std::lock_guard<std::mutex> lock(mutex);
        if(entry.descriptor)return entry.descriptor;
        auto file=std::make_shared<Descriptor>(entry.request.destination);++opens;
        if(!descriptor_limit)return file;
        if(descriptors.size()>=descriptor_limit) {
            const auto victim=std::find_if(descriptors.begin(),descriptors.end(),[](const auto *value){return !value->readers;});
            if(victim==descriptors.end())return file; // Active reads retain their own bounded-lifetime handles.
            (*victim)->descriptor.reset();descriptors.erase(victim);
        }
        descriptors.push_back(&entry);entry.descriptor_position=std::prev(descriptors.end());entry.descriptor=file;
        return file;
    }
    Pin acquire(uint32_t input) {
        check();auto waiting=check_cancelled.subscribe(changed.notifier());
        std::unique_lock<std::mutex> lock(mutex);auto &entry=entries.at(input);
        for(;;) {
            const auto generation=changed.version();
            lock.unlock();check();lock.lock();
            if(failure)std::rethrow_exception(failure);
            if(entry.resident) {
                return Pin(*this,entry);
            }
            if(entry.loading){changed.wait(lock,generation);continue;}
            if(entry.request.source.bytes>capacity-used) {
                if(idle.empty()){changed.wait(lock,generation);continue;}
                auto &victim=*idle.front();
                std::error_code error;std::filesystem::remove(victim.request.destination,error);
                if(error)throw ShuffleStagingError("cannot evict Shuffle input: "+error.message());
                if(victim.descriptor){descriptors.erase(victim.descriptor_position);victim.descriptor.reset();}
                active.splice(active.end(),idle,victim.idle_position);victim.idle=false;victim.resident=false;used-=victim.request.source.bytes;continue;
            }
            entry.loading=true;used+=entry.request.source.bytes;lock.unlock();
            try {
                auto permit=ShuffleReader{}.fetch(input,entry.request.source,entry.request.destination,check_cancelled,&budget,
                    entry.request.expected_sha256);
                struct stat verified{};
                if(::lstat(entry.request.destination.c_str(),&verified)!=0 || !S_ISREG(verified.st_mode) ||
                    verified.st_size<0 || static_cast<uint64_t>(verified.st_size)!=entry.request.source.bytes)
                    throw ShuffleStagingError("invalid verified Shuffle cache file");
                check();lock.lock();entry.loading=false;entry.resident=true;entry.verified=true;
                entry.verified_identity=verified;
                changed.notify_all();return Pin(*this,entry);
            } catch(...) {
                const auto error=std::current_exception();if(!lock.owns_lock())lock.lock();
                entry.loading=false;used-=entry.request.source.bytes;if(!failure)failure=error;
                changed.notify_all();std::rethrow_exception(error);
            }
        }
    }
};
ShuffleReadWindow::ShuffleReadWindow(std::vector<ShuffleReadRequest> requests,ShuffleReadBudget &budget,
        uint64_t capacity,CancellationContext check,size_t descriptor_limit):impl_(std::make_unique<Impl>(budget,capacity,std::move(check),descriptor_limit)) {
    impl_->check();if(descriptor_limit>64)throw std::invalid_argument("Shuffle descriptor cache limit exceeds 64");uint64_t total=0;
    for(auto &request:requests) {
        if(request.memory || !request.source.bytes || request.source.bytes>capacity || request.source.bytes>UINT64_MAX-total)
            throw ShuffleStagingError("Shuffle block exceeds disk window capacity");
        total+=request.source.bytes;const auto input=request.input;
        const auto inserted=impl_->entries.emplace(input,Impl::Entry{std::move(request)});
        if(!inserted.second)throw std::invalid_argument("duplicate window input");
        impl_->active.push_back(&inserted.first->second);
        inserted.first->second.idle_position=std::prev(impl_->active.end());
    }
    // Small working sets keep prefetch overlap. Larger sets are demand-driven:
    // speculative loading must not occupy the only slot needed by a native read.
    if(!requests.empty() && total<=capacity) {
        const auto trace_parent=current_rpc_trace_parent();
        impl_->loader=std::thread([state=impl_.get(),trace_parent] {
            RpcTraceContext trace(trace_parent);
            try{for(const auto &item:state->entries){auto pin=state->acquire(item.first);}}
            catch(...) {std::lock_guard<std::mutex> lock(state->mutex);if(!state->failure)state->failure=std::current_exception();}
        });
    }
}
ShuffleReadWindow::~ShuffleReadWindow() {
    impl_->cancellation.cancel();impl_->changed.notify_all();if(impl_->loader.joinable())impl_->loader.join();
}
void ShuffleReadWindow::wait(uint32_t input) {auto pin=impl_->acquire(input);}
void ShuffleReadWindow::read(uint32_t input,void *buffer,int64_t bytes,uint64_t offset) {
    auto pin=impl_->acquire(input);const auto &request=pin.entry.request;
    if(bytes<0 || offset>request.source.bytes || static_cast<uint64_t>(bytes)>request.source.bytes-offset)
        throw ShuffleStagingError("Shuffle window read outside selected block");
    auto file=impl_->file_for(pin.entry);
    const auto check_identity=[&] {
        struct stat current{},opened{};
        if(::lstat(request.destination.c_str(),&current)!=0 || ::fstat(file->fd,&opened)!=0 ||
            !same_cache_identity(pin.entry.verified_identity,current) ||
            !same_cache_identity(pin.entry.verified_identity,opened))
            throw ShuffleStagingError("verified Shuffle cache identity changed");
    };
    check_identity();
    uint64_t done=0;
    while(done<static_cast<uint64_t>(bytes)) {
        impl_->check();ssize_t count;
        do {impl_->check();count=::pread(file->fd,static_cast<char *>(buffer)+done,
            static_cast<size_t>(std::min<uint64_t>(1024*1024,static_cast<uint64_t>(bytes)-done)),static_cast<off_t>(offset+done));}
        while(count<0 && errno==EINTR);
        if(count<=0)throw ShuffleStagingError("short verified Shuffle cache read");
        done+=static_cast<uint64_t>(count);
    }
    check_identity();
}
void ShuffleReadWindow::finish() {
    if(impl_->loader.joinable())impl_->loader.join();impl_->check();
    for(const auto &item:impl_->entries) {
        bool verified;
        {std::lock_guard<std::mutex> lock(impl_->mutex);if(impl_->failure)std::rethrow_exception(impl_->failure);verified=item.second.verified;}
        if(!verified){auto pin=impl_->acquire(item.first);}
    }
    impl_->check();
}
uint64_t ShuffleReadWindow::descriptor_opens() const {std::lock_guard<std::mutex> lock(impl_->mutex);return impl_->opens;}
uint64_t ShuffleReadWindow::resident_bytes() const {std::lock_guard<std::mutex> lock(impl_->mutex);return impl_->used;}
} // namespace cspark::worker_detail
