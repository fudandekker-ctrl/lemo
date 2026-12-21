#pragma once
#include "lemo/catalog/metadata_model.hpp"
#include "lemo/common/ndv.hpp"
#include <filesystem>
#include <memory>
#include <functional>
namespace lemo { class NetworkServer; }
namespace lemo::metadata {
// Per attempt, at most one full column. The caller supplies observed demand.
struct NdvPolicy {
    bool enabled = false;
    uint64_t max_rows = 0;
    uint64_t max_files = 0;
    std::vector<uint32_t> key_fields;
    std::vector<uint32_t> other_fields;
};
enum class NdvReason {
    Disabled, Cancelled, InvalidInput, Empty, RowBudget, FileBudget, NoEligibleField,
    Cached, UnusableCache, Collect
};
struct NdvDecision {
    NdvReason reason;
    uint32_t field_id = 0;
};
class Service {
  public:
    explicit Service(std::filesystem::path root, std::function<void(bool)> publication_observer = {},
                     std::function<void(const std::string &)> description_observer = {},
                     std::string hudi_bridge = {});
    ~Service();
    void install_rpc(NetworkServer &server);

    // Internal only. The collector owns the completed, unfiltered input proof.
    // The service rechecks its pinned file bag and the store fences publication.
    NdvDecision plan_ndv(const MetadataRead &, const std::string &version, const NdvPolicy &,
                         const std::function<bool()> &cancelled = {});
    void publish_ndv(const MetadataRead &, const NdvEstimate &, uint64_t rows, uint64_t nulls);
    std::optional<Ndv> lookup_ndv(const MetadataRead &, uint32_t field_id, const std::string &version);

  private:
    struct Impl;
    std::unique_ptr<Impl> impl_;
};
} // namespace lemo::metadata
