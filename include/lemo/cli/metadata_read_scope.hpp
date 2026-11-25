#pragma once
#include "lemo/catalog/metadata_client.hpp"
#include "lemo/master/compiled_query.hpp"
namespace lemo {
class MetadataReadScope : public ExecutionLifecycle {
public:
    virtual MetadataRead acquire(const MetadataTable &, int64_t revision, const std::string &expected_id,
                                 std::optional<MetadataIntegerEquality> equality = {},
                                 bool snapshot_only = false, const CancellationContext & = {}) = 0;
};
// Entry/transaction adapter owns identities and durable recovery. Master sees
// only ExecutionLifecycle; Registry owns all remote drain RPCs.
class MetadataReadManager {
public:
    using DrainObserver = std::function<void(const SchedulingWorker &,const std::string &,std::function<void()>)>;
    MetadataReadManager(Endpoint, std::filesystem::path);
    ~MetadataReadManager();
    void activate(DrainObserver);
    void stop();
    // The caller supplies a query obtained from a durable handoff in this root.
    bool query_drained(const std::string &query) const;
    std::shared_ptr<MetadataReadScope> create();
private:
    struct Impl;
    std::shared_ptr<Impl> impl_;
};
}
