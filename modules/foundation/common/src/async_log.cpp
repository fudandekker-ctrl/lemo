#include "lemo/common/temporary_cleanup.hpp"
#include "lemo/common/async_log.hpp"
#include <condition_variable>
#include <deque>
#include <fstream>
#include <map>
#include <thread>
#include <stdexcept>
#include <atomic>
#include <algorithm>
#include <exception>

namespace lemo {
namespace {std::atomic<uint64_t> capture_failures{0};}
void note_log_capture_failure() noexcept {++capture_failures;}
struct AsyncLogQueue::Impl {
    struct Work {size_t bytes;std::function<void()> action;};
    Limits limits;
    std::function<void()> flush;
    mutable std::mutex mutex;
    std::condition_variable wake,drained;
    std::deque<Work> queue;
    AsyncLogStatus counts;
    bool stopping=false;
    uint64_t requested=0,flushed=0;
    std::thread thread;
    Impl(Limits value,std::function<void()> output):limits(value),flush(std::move(output)) {
        if(!limits.records || !limits.bytes)throw std::invalid_argument("positive logging limits required");
        thread=std::thread([this]{run();});
    }
    void flush_output() noexcept {
        try {if(flush)flush();}catch(...) {std::lock_guard<std::mutex> guard(mutex);++counts.write_failures;}
    }
    void run() {
        unsigned batch=0;
        for(;;) {
            Work work;bool has_work=false,finish=false;uint64_t fence=0;
            {
                std::unique_lock<std::mutex> guard(mutex);
                wake.wait_for(guard,std::chrono::milliseconds(100),[&]{return stopping || !queue.empty() || requested>flushed;});
                if(!queue.empty()) {work=std::move(queue.front());queue.pop_front();has_work=true;}
                else {fence=requested;finish=stopping;}
            }
            if(has_work) {
                bool failed=false;try {work.action();}catch(...) {failed=true;}
                bool idle;
                {std::lock_guard<std::mutex> guard(mutex);idle=queue.empty();}
                if(++batch>=64 || idle) {flush_output();batch=0;}
                {
                    std::lock_guard<std::mutex> guard(mutex);
                    --counts.pending_records;counts.pending_bytes-=work.bytes;
                    if(failed)++counts.write_failures;
                }
                continue;
            }
            flush_output();
            {std::lock_guard<std::mutex> guard(mutex);flushed=std::max(flushed,fence);}
            drained.notify_all();
            if(finish)return;
        }
    }
};
AsyncLogQueue::AsyncLogQueue(Limits limits,std::function<void()> flush):impl_(std::make_unique<Impl>(limits,std::move(flush))) {}
AsyncLogQueue::~AsyncLogQueue() {
    {std::lock_guard<std::mutex> guard(impl_->mutex);impl_->stopping=true;}
    impl_->wake.notify_one();impl_->thread.join();
}
bool AsyncLogQueue::submit(size_t bytes,std::function<void()> action) noexcept {
    try {
        std::lock_guard<std::mutex> guard(impl_->mutex);
        auto &s=impl_->counts;
        if(impl_->stopping || s.pending_records>=impl_->limits.records || bytes>impl_->limits.bytes-s.pending_bytes) {++s.rejected;return false;}
        impl_->queue.push_back({bytes,std::move(action)});++s.accepted;++s.pending_records;s.pending_bytes+=bytes;
        impl_->wake.notify_one();return true;
    }catch(...) {std::lock_guard<std::mutex> guard(impl_->mutex);++impl_->counts.rejected;return false;}
}
void AsyncLogQueue::drain() {
    std::unique_lock<std::mutex> guard(impl_->mutex);const auto fence=++impl_->requested;
    impl_->wake.notify_one();impl_->drained.wait(guard,[&]{return impl_->flushed>=fence;});
}
AsyncLogStatus AsyncLogQueue::status() const {std::lock_guard<std::mutex> guard(impl_->mutex);return impl_->counts;}
PendingLog::PendingLog(LogRecord record):record_(std::move(record)),bytes_(record_->retained_bytes()) {}
PendingLog::PendingLog(std::string text):text_(std::move(text)),bytes_(sizeof(*this)+text_.capacity()+128) {}
PendingLog::PendingLog(std::function<std::string()> text,size_t bytes):deferred_(std::move(text)),bytes_(sizeof(*this)+bytes*7+128) {}
const std::string &PendingLog::text() const {
    std::call_once(encoded_,[this]{if(record_)text_=record_->str();else if(deferred_)text_=deferred_();});return text_;
}
LogMessage log_message(LogRecord record) {return std::make_shared<const PendingLog>(std::move(record));}
struct AsyncLogFile::State {
    std::filesystem::path path;
    size_t limit,rotate_bytes;
    ErrorHandler on_error;
    mutable std::mutex mutex;
    std::deque<LogMessage> pending;
    std::string encoded;
    bool sealed=false;
    bool boundary=false; // Writer-owned, survives handle eviction/reopening.
    State(std::filesystem::path p,size_t n,ErrorHandler error,size_t rotate):path(std::move(p)),limit(n),rotate_bytes(rotate),on_error(std::move(error)) {}
    void finish(const LogMessage &message,const std::string *line) {
        if(!limit)return;
        std::lock_guard<std::mutex> guard(mutex);
        auto found=std::find(pending.begin(),pending.end(),message);if(found!=pending.end())pending.erase(found);
        if(line) {encoded+=*line;encoded+='\n';if(encoded.size()>limit)encoded.erase(0,encoded.size()-limit);}
    }
};
struct LogFileBackend {
    struct File {std::weak_ptr<AsyncLogFile::State> owner;std::ofstream output;bool dirty=false;uint64_t touched=0,bytes=0;
        void reset() {output.close();output.clear();dirty=false;}};
    std::map<AsyncLogFile::State *,File> files;
    uint64_t clock=0;
    bool eviction_failed=false;
    void write(const std::shared_ptr<AsyncLogFile::State> &state,const LogMessage &message) {
        const std::string *text=nullptr;
        try {text=&message->text();}catch(...) {state->finish(message,nullptr);throw;}
        state->finish(message,text);
        auto found=files.find(state.get());
        if(found!=files.end() && found->second.owner.expired())files.erase(found);
        if(!files.count(state.get()) && files.size()>=128) {
            const auto oldest=std::min_element(files.begin(),files.end(),[](const auto &a,const auto &b){
                return a.second.touched<b.second.touched;
            });
            oldest->second.output.flush();
            if(!oldest->second.output) {
                eviction_failed=true;
                if(auto owner=oldest->second.owner.lock())owner->boundary=true;
            }
            files.erase(oldest);
        }
        auto &file=files[state.get()];file.touched=++clock;
        if(state->rotate_bytes && file.output.is_open() && file.bytes>=state->rotate_bytes) {
            file.output.flush();const bool failed=!file.output;file.output.close();
            if(failed){state->boundary=true;file.output.clear();throw std::runtime_error("diagnostic rotation flush failed");}
            const auto previous=std::filesystem::path(state->path.string()+".1");
            std::filesystem::remove(previous);std::filesystem::rename(state->path,previous);file.bytes=0;
        }
        if(!file.output.is_open()) {
            file.output.clear();file.owner=state;
            if(state->rotate_bytes && std::filesystem::exists(state->path) && std::filesystem::file_size(state->path)>=state->rotate_bytes) {
                const auto previous=std::filesystem::path(state->path.string()+".1");
                std::filesystem::remove(previous);std::filesystem::rename(state->path,previous);
            }
            file.bytes=std::filesystem::exists(state->path)?std::filesystem::file_size(state->path):0;
            file.output.open(state->path,std::ios::out|std::ios::app);
            // A failed record may have reached the sink partially. Isolate its
            // fragment from the next record rather than replaying it.
            if(file.output && state->boundary){file.output.put('\n');state->boundary=false;}
        }
        file.output<<*text<<'\n';file.dirty=true;file.bytes+=text->size()+1;
        if(!file.output){state->boundary=true;file.reset();throw std::runtime_error("diagnostic file write failed");}
    }
    void close(const std::shared_ptr<AsyncLogFile::State> &state) {
        const auto found=files.find(state.get());
        if(found==files.end())return;
        auto &output=found->second.output;
        if(!output.is_open()){files.erase(found);return;}
        output.flush();const bool failed=!output;
        output.close();const bool closed=bool(output);files.erase(found);
        if(failed || !closed)throw std::runtime_error("diagnostic file close failed");
    }
    void flush() {
        bool failed=eviction_failed;eviction_failed=false;
        for(auto it=files.begin();it!=files.end();) {
            auto &file=it->second;
            if(file.dirty) {
                file.output.flush();file.dirty=false;
                if(!file.output){failed=true;if(auto owner=file.owner.lock())owner->boundary=true;file.reset();}
            }
            if(file.owner.expired())it=files.erase(it);else ++it;
        }
        if(failed)throw std::runtime_error("diagnostic file flush failed");
    }
};
namespace {
struct Logging {
    LogFileBackend backend;
    bool process_dirty=false;
    AsyncLogQueue files{{8192,128ULL*1024*1024},[this]{backend.flush();}};
    AsyncLogQueue process{{8192,64ULL*1024*1024},[this]{if(process_dirty){flush_log_streams();process_dirty=false;}}};
    // The cleanup queue must outlive deferred retirements during final drain.
    Logging() { (void)temporary_cleanup(); }
    ~Logging() {files.drain();process.drain();}
};
Logging &logging() {static Logging value;return value;}
}
AsyncLogFile::AsyncLogFile(std::filesystem::path path,size_t tail_bytes,ErrorHandler on_error,size_t rotate_bytes) noexcept {
    try {(void)logging();state_=std::make_shared<State>(std::move(path),tail_bytes,std::move(on_error),rotate_bytes);}
    catch(...) {note_log_capture_failure();}
}
bool AsyncLogFile::append(LogMessage message) const noexcept {
    if(!state_)return false;
    try {
        auto state=state_;
        // Hold the tail lock through admission so the writer cannot finish a
        // record before its live-observation reference is registered.
        std::unique_lock<std::mutex> guard(state->mutex);
        if(state->sealed){note_log_capture_failure();return false;}
        if(state->limit)state->pending.push_back(message);
        const bool accepted=logging().files.submit(message->bytes(),[state,message]{
            try {logging().backend.write(state,message);}catch(...) {if(state->on_error)state->on_error(message);throw;}
        });
        if(!accepted && state->limit)state->pending.pop_back();
        guard.unlock();
        if(!accepted && state->on_error)state->on_error(message);
        return accepted;
    }catch(...) {note_log_capture_failure();return false;}
}
bool AsyncLogFile::append(LogRecord record) const noexcept {try{return append(log_message(std::move(record)));}catch(...){note_log_capture_failure();return false;}}
bool AsyncLogFile::append_text(std::string text) const noexcept {
    try{return append(std::make_shared<const PendingLog>(std::move(text)));}catch(...){note_log_capture_failure();return false;}
}
bool AsyncLogFile::append_deferred(std::function<std::string()> text,size_t bytes) const noexcept {
    try{return append(std::make_shared<const PendingLog>(std::move(text),bytes));}catch(...){note_log_capture_failure();return false;}
}
std::string AsyncLogFile::tail(size_t bytes) const {
    if(!state_ || !state_->limit)return {};
    std::string previous;std::deque<LogMessage> pending;
    {std::lock_guard<std::mutex> guard(state_->mutex);previous=state_->encoded;pending=state_->pending;}
    std::string suffix;
    for(auto it=pending.rbegin();it!=pending.rend() && suffix.size()<bytes;++it)suffix=(*it)->text()+'\n'+suffix;
    if(suffix.size()<bytes)suffix=previous+suffix;
    if(suffix.size()>bytes)suffix.erase(0,suffix.size()-bytes);
    return suffix;
}
void emit_log(std::ostream &sink,LogMessage message) noexcept {
    try {
        auto *output=&sink;
        logging().process.submit(message->bytes(),[output,message]{logging().process_dirty=true;write_log_line(*output,message->text());
            if(!*output)throw std::runtime_error("process log write failed");});
    }catch(...) {note_log_capture_failure();}
}
void emit_log(std::ostream &sink,LogRecord record) noexcept {try {emit_log(sink,log_message(std::move(record)));}catch(...) {note_log_capture_failure();}}
void log_stderr(const char *role,const char *component,const char *level,const char *event,const std::string &message,
    std::initializer_list<std::pair<const char *,std::string>> fields,const LogContext &context) noexcept {
    try {LogRecord record(role,component,level,event);record.context(context).field("message",message);
        for(const auto &field:fields)record.field(field.first,field.second);emit_log(std::cerr,std::move(record));}catch(...) {note_log_capture_failure();}
}
bool retire_log_files(std::vector<AsyncLogFile> files,std::filesystem::path directory,std::filesystem::path archive) noexcept {
    if(directory.empty())return true;
    try {
        std::vector<std::shared_ptr<AsyncLogFile::State>> states;
        size_t bytes=1024+directory.native().size()*7+archive.native().size()*7;
        for(auto &file:files)if(file.state_) {
            auto state=file.state_;
            {std::lock_guard<std::mutex> guard(state->mutex);state->sealed=true;}
            bytes+=state->path.native().size()*7+128;states.push_back(std::move(state));
        }
        const auto action=[states=std::move(states),directory,archive] {
            std::exception_ptr failure;
            const auto attempt=[&](auto operation) {try {operation();}catch(...) {if(!failure)failure=std::current_exception();}};
            for(const auto &state:states)attempt([&]{logging().backend.close(state);});
            if(!archive.empty()) {
                attempt([&]{std::filesystem::create_directories(archive);});
                for(const auto &state:states)attempt([&]{
                    const auto destination=archive/state->path.filename();
                    if(std::filesystem::absolute(state->path).lexically_normal()!=std::filesystem::absolute(destination).lexically_normal())
                        std::filesystem::copy_file(state->path,destination,std::filesystem::copy_options::overwrite_existing);
                });
            }
            attempt([&]{
                if (auto error = lemo::temporary_cleanup().remove(directory)) throw std::system_error(error);
            });
            if(failure)std::rethrow_exception(failure);
        };
        if(logging().files.submit(bytes,action))return true;
    }catch(...) {note_log_capture_failure();}
    // Queue pressure is already counted. Never leave unbounded retired spools
    // or wait for the logger on a release path when admission failed.
    auto error = lemo::temporary_cleanup().remove(directory);
    if(error)note_log_capture_failure();return false;
}
void start_logging() noexcept {try{(void)logging();}catch(...){note_log_capture_failure();}}
std::string logging_status_json() {
    const auto files=logging().files.status(),process=logging().process.status();
    const auto encode=[](const AsyncLogStatus &s){return "{\"accepted\":"+std::to_string(s.accepted)+",\"rejected\":"+std::to_string(s.rejected)+
        ",\"write_failures\":"+std::to_string(s.write_failures)+",\"pending_records\":"+std::to_string(s.pending_records)+
        ",\"pending_bytes\":"+std::to_string(s.pending_bytes)+"}";};
    return "{\"capture_failures\":"+std::to_string(capture_failures.load())+",\"files\":"+encode(files)+",\"process\":"+encode(process)+"}";
}
void drain_logging() {logging().files.drain();logging().process.drain();}
} // namespace lemo
