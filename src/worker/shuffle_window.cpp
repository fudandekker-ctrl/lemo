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

namespace cspark::worker_detail {
struct ShuffleReadWindow::Impl {
    struct Entry {
        ShuffleReadRequest request;
        bool loading=false,resident=false,verified=false;
        uint64_t last_used=0;
        size_t readers=0;
    };
    struct Pin {
        Impl &owner;Entry &entry;bool active=false;
        Pin(Impl &owner,Entry &entry):owner(owner),entry(entry),active(true) {++entry.readers;}
        Pin(const Pin &)=delete;
        Pin(Pin &&other) noexcept:owner(other.owner),entry(other.entry),active(other.active) {other.active=false;}
        ~Pin() {
            if(!active)return;
            {std::lock_guard<std::mutex> lock(owner.mutex);--entry.readers;}
            owner.changed.notify_all();
        }
    };
    ShuffleReadBudget &budget;
    uint64_t capacity,used=0,clock=0;
    std::map<uint32_t,Entry> entries;
    mutable std::mutex mutex;
    std::condition_variable changed;
    std::atomic<bool> stopped{false};
    std::function<void()> check_cancelled;
    std::exception_ptr failure;
    std::thread loader;
    Impl(ShuffleReadBudget &budget,uint64_t capacity,std::function<void()> check)
        :budget(budget),capacity(capacity),check_cancelled(std::move(check)) {}
    void check() const {if(stopped)throw Cancelled();if(check_cancelled)check_cancelled();}
    Pin acquire(uint32_t input) {
        check();std::unique_lock<std::mutex> lock(mutex);auto &entry=entries.at(input);
        for(;;) {
            lock.unlock();check();lock.lock();
            if(failure)std::rethrow_exception(failure);
            if(entry.resident) {
                entry.last_used=++clock;return Pin(*this,entry);
            }
            if(entry.loading){changed.wait_for(lock,std::chrono::milliseconds(10));continue;}
            if(entry.request.source.bytes>capacity-used) {
                auto victim=entries.end();
                for(auto it=entries.begin();it!=entries.end();++it)if(it->second.resident && !it->second.readers &&
                    (victim==entries.end() || it->second.last_used<victim->second.last_used))victim=it;
                if(victim==entries.end()){changed.wait_for(lock,std::chrono::milliseconds(10));continue;}
                std::error_code error;std::filesystem::remove(victim->second.request.destination,error);
                if(error)throw ShuffleStagingError("cannot evict Shuffle input: "+error.message());
                victim->second.resident=false;used-=victim->second.request.source.bytes;continue;
            }
            entry.loading=true;used+=entry.request.source.bytes;lock.unlock();
            try {
                auto permit=ShuffleReader{}.fetch(input,entry.request.source,entry.request.destination,[this]{check();},&budget,
                    entry.request.expected_sha256);
                check();lock.lock();entry.loading=false;entry.resident=true;entry.verified=true;entry.last_used=++clock;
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
        uint64_t capacity,std::function<void()> check):impl_(std::make_unique<Impl>(budget,capacity,std::move(check))) {
    impl_->check();uint64_t total=0;
    for(auto &request:requests) {
        if(request.memory || !request.source.bytes || request.source.bytes>capacity || request.source.bytes>UINT64_MAX-total)
            throw ShuffleStagingError("Shuffle block exceeds disk window capacity");
        total+=request.source.bytes;const auto input=request.input;
        if(!impl_->entries.emplace(input,Impl::Entry{std::move(request)}).second)throw std::invalid_argument("duplicate window input");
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
    impl_->stopped=true;impl_->changed.notify_all();if(impl_->loader.joinable())impl_->loader.join();
}
void ShuffleReadWindow::wait(uint32_t input) {auto pin=impl_->acquire(input);}
void ShuffleReadWindow::read(uint32_t input,void *buffer,int64_t bytes,uint64_t offset) {
    auto pin=impl_->acquire(input);const auto &request=pin.entry.request;
    if(bytes<0 || offset>request.source.bytes || static_cast<uint64_t>(bytes)>request.source.bytes-offset)
        throw ShuffleStagingError("Shuffle window read outside selected block");
    struct Descriptor {int fd;~Descriptor(){if(fd>=0)::close(fd);}} file{::open(request.destination.c_str(),O_RDONLY|O_CLOEXEC|O_NOFOLLOW)};
    if(file.fd<0)throw ShuffleStagingError("cannot open verified Shuffle cache file");
    uint64_t done=0;
    while(done<static_cast<uint64_t>(bytes)) {
        impl_->check();ssize_t count;
        do {impl_->check();count=::pread(file.fd,static_cast<char *>(buffer)+done,
            static_cast<size_t>(std::min<uint64_t>(1024*1024,static_cast<uint64_t>(bytes)-done)),static_cast<off_t>(offset+done));}
        while(count<0 && errno==EINTR);
        if(count<=0)throw ShuffleStagingError("short verified Shuffle cache read");
        done+=static_cast<uint64_t>(count);
    }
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
uint64_t ShuffleReadWindow::resident_bytes() const {std::lock_guard<std::mutex> lock(impl_->mutex);return impl_->used;}
} // namespace cspark::worker_detail
