#include "internal_operations.hpp"
namespace lemo {
using namespace internal_transaction_detail;
InternalTransaction::InternalTransaction(CatalogClient &catalog, fs::path warehouse)
    : catalog_(catalog), warehouse_(initialize_warehouse(std::move(warehouse))) {}
void InternalTransaction::prepare(const InternalWrite &w) {
    return Core<CatalogClient>(catalog_,warehouse_,Initialized{}).prepare(w);
}
void InternalTransaction::prepare_for_commit(const InternalWrite &w) {
    return Core<CatalogClient>(catalog_,warehouse_,Initialized{}).prepare_for_commit(w);
}
void InternalTransaction::seal(const std::string &operation) {
    return Core<CatalogClient>(catalog_,warehouse_,Initialized{}).seal(operation);
}
CatalogSnapshot InternalTransaction::commit(const std::string &operation) {
    return Core<CatalogClient>(catalog_,warehouse_,Initialized{}).commit(operation);
}
std::optional<WriteState> InternalTransaction::status(const std::string &operation) {
    return Core<CatalogClient>(catalog_,warehouse_,Initialized{}).status(operation);
}
void InternalTransaction::abort(const std::string &operation) {
    return Core<CatalogClient>(catalog_,warehouse_,Initialized{}).abort(operation);
}
uint64_t InternalTransaction::reclaim(const std::string &operation) {
    return Core<CatalogClient>(catalog_,warehouse_,Initialized{}).reclaim(operation);
}
struct InternalTransactionCleanup::Impl {
    Endpoint endpoint;
    fs::path warehouse;
    std::mutex mutex;
    std::condition_variable changed;
    bool stopping = false, notified = true;
    std::thread thread;
    CatalogClient client;
    InternalTransaction tx;
    Impl(Endpoint endpoint_p, fs::path warehouse_p)
        : endpoint(std::move(endpoint_p)), client(endpoint, 3000), tx(client, warehouse_p) {
        warehouse = fs::canonical(warehouse_p);
    }
    void sweep() {
        sweep_abandoned(warehouse,tx,[this] {
            std::lock_guard<std::mutex> lock(mutex);
            return stopping;
        });
    }

    void run() {
        std::unique_lock<std::mutex> lock(mutex);
        while (!stopping) {
            changed.wait_for(lock, std::chrono::seconds(1), [&] { return stopping || notified; });
            if (stopping) break;
            notified = false;
            lock.unlock();
            try { sweep(); }
            catch (const std::exception &error) { log_stderr("master", "transaction", "WARN", "abandon_scan_unconfirmed", error.what()); }
            lock.lock();
        }
    }
};
InternalTransactionCleanup::InternalTransactionCleanup(Endpoint endpoint, fs::path warehouse)
    : impl_(std::make_unique<Impl>(std::move(endpoint), std::move(warehouse))) {
    impl_->thread = std::thread([this] { impl_->run(); });
}
InternalTransactionCleanup::~InternalTransactionCleanup() {
    { std::lock_guard<std::mutex> lock(impl_->mutex); impl_->stopping = true; }
    impl_->changed.notify_all();
    if (impl_->thread.joinable()) impl_->thread.join();
}
void InternalTransactionCleanup::wake() {
    { std::lock_guard<std::mutex> lock(impl_->mutex); impl_->notified = true; }
    impl_->changed.notify_all();
}
} // namespace lemo
