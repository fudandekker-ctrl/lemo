#pragma once
#include "lemo/catalog/metadata_model.hpp"
#include "lemo/common/ndv.hpp"
#include <filesystem>
#include <memory>
#include <functional>
namespace lemo { class NetworkServer; }
namespace lemo::metadata {
class Service {
  public:
    explicit Service(std::filesystem::path root, std::function<void(bool)> publication_observer = {},
                     std::function<void(const std::string &)> description_observer = {},
                     std::string hudi_bridge = {});
    static void initialize(const std::filesystem::path &root);
    ~Service();
    void install_rpc(NetworkServer &server);

    // The collector owns the completed, unfiltered input proof.
    // The service rechecks its pinned file bag and the store fences publication.
    NdvDecision plan_ndv(const MetadataRead &, const std::string &version, const NdvPolicy &,
                         const std::function<bool()> &cancelled = {});
    void publish_ndv(const MetadataRead &, const NdvEstimate &, uint64_t rows, uint64_t nulls);
    std::optional<Ndv> lookup_ndv(const MetadataRead &, uint32_t field_id, const std::string &version);

  private:
    friend class ServiceFixture;
    Service(std::filesystem::path, std::function<void(bool)>, std::function<void(const std::string &)>,
            std::string, std::shared_ptr<class Warehouse>);
    struct Impl;
    std::unique_ptr<Impl> impl_;
};
} // namespace lemo::metadata
