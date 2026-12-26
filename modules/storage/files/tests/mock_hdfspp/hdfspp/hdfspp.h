#pragma once
// Test-only consumed surface of Hadoop 3.4.2 libhdfspp, not an SDK install or
// ABI substitute. See UT-STORAGE evidence for the inspected official headers.
#include <algorithm>
#include <condition_variable>
#include <cstring>
#include <functional>
#include <memory>
#include <mutex>
#include <string>
#include <vector>
namespace boost::asio {class io_service;}
namespace hdfs {
class Status {
    int code_;
public:
    explicit Status(int code=0):code_(code) {}
    bool ok() const {return code_==0;}
    bool pathNotFound() const {return code_==2;}
    int code() const {return code_;}
};
struct Options {static constexpr int kNoRetry=0;int max_rpc_retries=3;};
struct StatInfo {
    enum {IS_DIR=1,IS_FILE=2};
    int file_type=IS_FILE;
    uint64_t length=3,modification_time=7,fileid=9;
    std::string path;
};
class FileBlockLocation {public:bool under_construction=false;bool isUnderConstruction() const {return under_construction;}};
class IoService {
public:
    virtual ~IoService()=default;
    static std::shared_ptr<IoService> MakeShared();
    virtual unsigned InitDefaultWorkers()=0;
    virtual unsigned InitWorkers(unsigned)=0;
    virtual bool AddWorkerThread()=0;
    virtual unsigned GetWorkerThreadCount()=0;
    virtual void PostTask(std::function<void()> task)=0;
    virtual void Run()=0;
    virtual void Stop()=0;
    virtual boost::asio::io_service &GetRaw()=0;
};
class FixtureIoService final : public IoService {
    std::mutex mutex_;
    std::condition_variable changed_;
    bool stopped_=false;
public:
    unsigned InitDefaultWorkers() override {return 0;}
    unsigned InitWorkers(unsigned n) override {return n;}
    bool AddWorkerThread() override {return true;}
    unsigned GetWorkerThreadCount() override {return 0;}
    void PostTask(std::function<void()> task) override {task();}
    void Run() override {std::unique_lock<std::mutex> lock(mutex_);changed_.wait(lock,[&]{return stopped_;});}
    void Stop() override {{std::lock_guard<std::mutex> lock(mutex_);stopped_=true;}changed_.notify_all();}
    boost::asio::io_service &GetRaw() override {throw std::logic_error("fixture does not provide asio");}
};
inline std::shared_ptr<IoService> IoService::MakeShared() {return std::make_shared<FixtureIoService>();}
struct FixtureState {
    std::string bytes="abc",path,host,port;
    StatInfo info;
    std::vector<StatInfo> listing;
    int listing_status = 0;
    bool stat_missing=false,delete_missing=false,construction=false,short_read=false,hold_read=false;
    bool fail_connect=false,fail_open=false,fail_blocks=false,hold_connect=false,hold_open=false,hold_blocks=false;
    unsigned connected=0,opened=0,reads=0,stats=0,removed=0,cancel_connect=0,cancel_files=0,freed=0;
    bool recursive=true;
    int retries=-1;
    size_t max_chunk=SIZE_MAX;
    std::mutex mutex;
    std::condition_variable entered;
    std::vector<std::function<void()>> pending,pending_connect,pending_open,pending_blocks;
};
inline std::shared_ptr<FixtureState> fixture;
class FileHandle {
    std::shared_ptr<FixtureState> state_;
public:
    explicit FileHandle(std::shared_ptr<FixtureState> state):state_(std::move(state)) {}
    virtual ~FileHandle() {++state_->freed;}
    void PositionRead(void *buffer,size_t size,uint64_t offset,const std::function<void(const Status &,size_t)> &handler) {
        std::unique_lock<std::mutex> lock(state_->mutex);++state_->reads;
        if(state_->hold_read) {state_->pending.push_back([handler]{handler(Status(3),0);});state_->entered.notify_all();return;}
        const auto count=state_->short_read?0:std::min<size_t>(size,std::min<size_t>(state_->max_chunk,state_->bytes.size()-std::min<uint64_t>(offset,state_->bytes.size())));
        if(count)std::memcpy(buffer,state_->bytes.data()+offset,count);lock.unlock();handler(Status{},count);
    }
    void CancelOperations() {
        std::vector<std::function<void()>> pending,pending_connect,pending_open,pending_blocks;
        {std::lock_guard<std::mutex> lock(state_->mutex);++state_->cancel_files;pending.swap(state_->pending);}
        for(auto &callback:pending)callback();
    }
};
class FileSystem {
    std::shared_ptr<FixtureState> state_;
    std::shared_ptr<IoService> io_;
public:
    FileSystem(std::shared_ptr<IoService> io,std::shared_ptr<FixtureState> state):state_(std::move(state)),io_(std::move(io)) {}
    virtual ~FileSystem() {io_->Stop();}
    static FileSystem *New(std::shared_ptr<IoService> io,const std::string &,const Options &options) {
        fixture->retries=options.max_rpc_retries;return new FileSystem(std::move(io),fixture);
    }
    void Connect(const std::string &host,const std::string &port,const std::function<void(const Status &,FileSystem *)> &handler) {
        ++state_->connected;state_->host=host;state_->port=port;
        std::unique_lock<std::mutex> lock(state_->mutex);
        if(state_->hold_connect) {
            state_->pending_connect.push_back([handler,this]{handler(Status(3),this);});state_->entered.notify_all();return;
        }
        const auto code=state_->fail_connect?5:0;lock.unlock();handler(Status(code),this);
    }
    bool CancelPendingConnect() {
        std::vector<std::function<void()>> pending;
        {std::lock_guard<std::mutex> lock(state_->mutex);++state_->cancel_connect;pending.swap(state_->pending_connect);}
        for(auto &callback:pending) callback();return true;
    }
    void Open(const std::string &path,const std::function<void(const Status &,FileHandle *)> &handler) {
        ++state_->opened;state_->path=path;
        std::unique_lock<std::mutex> lock(state_->mutex);
        if(state_->hold_open) {
            auto state=state_;
            state_->pending_open.push_back([handler,state]{handler(Status{},new FileHandle(state));});state_->entered.notify_all();return;
        }
        const bool failed=state_->fail_open;lock.unlock();handler(Status(failed?5:0),failed?nullptr:new FileHandle(state_));
    }
    Status GetListing(const std::string &path, std::vector<StatInfo> *entries) {
        state_->path = path;
        *entries = state_->listing;
        return Status(state_->listing_status);
    }
    void GetFileInfo(const std::string &path,const std::function<void(const Status &,const StatInfo &)> &handler) {
        ++state_->stats;state_->path=path;handler(Status(state_->stat_missing?2:0),state_->info);
    }
    void GetBlockLocations(const std::string &path,uint64_t,uint64_t,const std::function<void(const Status &,std::shared_ptr<FileBlockLocation>)> &handler) {
        state_->path=path;auto blocks=std::make_shared<FileBlockLocation>();blocks->under_construction=state_->construction;
        std::unique_lock<std::mutex> lock(state_->mutex);
        if(state_->hold_blocks) {
            state_->pending_blocks.push_back([handler,blocks]{handler(Status{},blocks);});state_->entered.notify_all();return;
        }
        const auto code=state_->fail_blocks?5:0;lock.unlock();handler(Status(code),blocks);
    }
    void Delete(const std::string &path,bool recursive,const std::function<void(const Status &)> &handler) {
        ++state_->removed;state_->recursive=recursive;state_->path=path;handler(Status(state_->delete_missing?2:0));
    }
};
}
