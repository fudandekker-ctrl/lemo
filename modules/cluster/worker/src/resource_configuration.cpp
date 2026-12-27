#include "resource_configuration.hpp"
#include "resource_publication.hpp"
#include "lemo/transport/detail/runtime.hpp"
#include <fstream>

namespace lemo::worker_detail {
namespace fs=std::filesystem;
using namespace transport_detail;
ResourceConfiguration::ResourceConfiguration(fs::path root,std::mutex &state,std::condition_variable &changed,
    const std::atomic<bool> &stopping,Hooks hooks,const std::function<WorkerResourceConfig()> &environment,
    std::size_t receipt_limit)
    : root_(std::move(root)),mutex_(state),task_ready_(changed),stopping_(stopping),hooks_(std::move(hooks)),
      receipt_limit_(receipt_limit) {
    const auto saved = root_ / "resources.state";
    if (fs::exists(saved)) {
        require(fs::is_regular_file(fs::symlink_status(saved)) && fs::file_size(saved)<=65536, "invalid saved resource state");
        std::ifstream in(saved); std::string wire((std::istreambuf_iterator<char>(in)), {});
        resource_status_ = decode_worker_resource_status(wire);
        if(resource_status_.request_id.empty()) resource_status_.effective=resource_status_.target=environment();
        if (resource_status_.state=="applying" || resource_status_.state=="draining") {
            resource_status_.effective=resource_status_.target;
            resource_status_.revision=resource_status_.target_revision;
            resource_status_.state="applied"; resource_status_.error.clear();
        }
    } else resource_status_.effective=resource_status_.target=environment();
}
void ResourceConfiguration::initialize() {
    resource_status_.confirmed_revision=resource_status_.revision;
    if (resource_status_.state=="unavailable") resource_status_.state="failed";
    save_resources(resource_status_);
    for (const auto &entry : fs::directory_iterator(root_)) {
        const auto name = entry.path().filename().string();
        if (name.rfind("resource-request-", 0) == 0 && entry.path().extension() == ".state")
            ++receipt_count_;
    }
}
ResourceConfiguration::~ResourceConfiguration() {join();}
void ResourceConfiguration::join() {if(resource_thread_.joinable())resource_thread_.join();}
WorkerResourceStatus ResourceConfiguration::snapshot() const {
    std::lock_guard<std::mutex> lock(mutex_);return resource_status_;
}
void ResourceConfiguration::registration_cleared_locked() {
    resource_status_.confirmed_revision=0;master_observed_request_.clear();
}
void ResourceConfiguration::confirm_locked(uint64_t revision,const std::string &update_id) {
    if(revision<=resource_status_.revision) {
        resource_status_.confirmed_revision=std::max(resource_status_.confirmed_revision,revision);
        if(!update_id.empty() && update_id==resource_status_.request_id)master_observed_request_=update_id;
        task_ready_.notify_all();
    }
}
bool ResourceConfiguration::ready_locked() const { return resource_status_.state=="applied" || resource_status_.state=="failed"; }
void ResourceConfiguration::save_resources(const WorkerResourceStatus &status) {
    const auto wire=encode_worker_resource_status(status);
    const auto write=[&](const fs::path &file) {
        const auto temporary=fs::path(file.string()+".tmp");
        { std::ofstream out(temporary);out<<wire;out.close();require(bool(out),"cannot persist resources"); }
        Socket fd(::open(temporary.c_str(),O_RDONLY|O_CLOEXEC));
        require(fd.fd>=0 && ::fsync(fd.fd)==0,"cannot sync resources");fs::rename(temporary,file);
    };
    write(root_/"resources.state");
    if(!status.request_id.empty())write(root_/("resource-request-"+status.request_id+".state"));
    Socket directory(::open(root_.c_str(),O_RDONLY|O_CLOEXEC));
    require(directory.fd>=0 && ::fsync(directory.fd)==0,"cannot sync resource directory");
}
void ResourceConfiguration::apply_resources(bool drain) {
    WorkerResourceConfig target, previous;
    uint64_t previous_revision=0;
    {
        std::unique_lock<std::mutex> lock(mutex_);
        target=resource_status_.target; previous=resource_status_.effective;previous_revision=resource_status_.revision;
        if (drain) task_ready_.wait(lock,[&] {
            if(stopping_)return true;
            if(hooks_.managed() && master_observed_request_!=resource_status_.request_id)return false;
            return hooks_.drained();
        });
        if(stopping_)return;
    }
    try {
        hooks_.configure(target);
        std::lock_guard<std::mutex> lock(mutex_);
        hooks_.grow_threads(target.slots);
        auto applied=resource_status_;
        applied.effective=target;applied.revision=applied.target_revision;
        applied.state="applied";
        if(!hooks_.managed())applied.confirmed_revision=applied.revision;
        worker_detail::publish_resource_status(resource_status_,std::move(applied),
            [this](const WorkerResourceStatus &candidate) { save_resources(candidate); });
        task_ready_.notify_all();
    } catch(const std::exception &error) {
        std::string message=error.what();bool restored=true;
        try { hooks_.configure(previous); } catch(const std::exception &rollback) { restored=false;message+="; restoration failed: "+std::string(rollback.what()); }
        std::lock_guard<std::mutex> lock(mutex_);
        resource_status_.effective=previous;resource_status_.revision=previous_revision;
        resource_status_.confirmed_revision=std::min(resource_status_.confirmed_revision,previous_revision);
        resource_status_.state=restored?"failed":"unavailable";
        resource_status_.error=message.substr(0,8192);
        try { save_resources(resource_status_); } catch(const std::exception &e) { resource_status_.state="unavailable";resource_status_.error=e.what(); }
        task_ready_.notify_all();
    }
}
WorkerResourceStatus ResourceConfiguration::update(uint64_t expected,const std::string &id,const WorkerResourceConfig &target) {
    require(valid_key(id) && id.size()<=80,"invalid resource request id");
    validate_worker_resources(target);
    std::lock_guard<std::mutex> request_lock(resource_request_mutex_);
    const auto receipt=root_/("resource-request-"+id+".state");
    if(fs::exists(receipt)) {
        require(fs::is_regular_file(fs::symlink_status(receipt)) && fs::file_size(receipt)<=65536,"invalid resource receipt");
        std::ifstream in(receipt);std::string wire((std::istreambuf_iterator<char>(in)),{});
        const auto saved=decode_worker_resource_status(wire);
        require(saved.request_id==id && saved.target==target && expected<UINT64_MAX && saved.target_revision==expected+1,"resource request id conflict");
        return saved;
    }
    {
        std::lock_guard<std::mutex> lock(mutex_);
        if (resource_status_.request_id==id) {
            require(resource_status_.target==target && resource_status_.target_revision==expected+1,"resource request id conflict");
            return resource_status_;
        }
        require(ready_locked(),"resource update already active or unavailable");
        require(expected==resource_status_.revision && expected<UINT64_MAX,"stale resource revision");
    }
    if (resource_thread_.joinable()) resource_thread_.join();
    {
        std::lock_guard<std::mutex> lock(mutex_);
        require(!stopping_,"Worker stopping");
        // Never evict an ID that a client could still retry in this session.
        require(receipt_count_ < receipt_limit_, "resource request receipt limit reached for Worker session");
        ++receipt_count_;
        // Preserve the existing thread-only drain: DuckDB rebuilds its pool
        // even on increases. Wait before entering the node/instance locks.
        const bool drain=resource_status_.effective.threads!=target.threads;
        resource_status_.target=target;resource_status_.target_revision=expected+1;
        resource_status_.request_id=id;resource_status_.error.clear();master_observed_request_.clear();
        resource_status_.state=drain?"draining":"applying";
        try {
            save_resources(resource_status_);
            resource_thread_=std::thread([this,drain] { apply_resources(drain); });
        } catch(const std::exception &error) {
            resource_status_.state="failed";resource_status_.error=std::string(error.what()).substr(0,8192);
            try { save_resources(resource_status_); } catch(...) { resource_status_.state="unavailable"; }
            throw;
        }
        return resource_status_;
    }
}
} // namespace lemo::worker_detail
