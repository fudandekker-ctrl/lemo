#pragma once
#include "lemo/catalog/metadata_model.hpp"
#include "lemo/common/cancellation.hpp"
#include <functional>
#include <optional>
namespace lemo {
class MetadataClient;
struct Endpoint;
struct CompiledQuery;
struct PreparedClusterWrite;
struct StatementPlan;
class NativePlanningRuntime;
enum class MetadataRecoveryAction { Resume, Abort, Reclaim };
std::optional<MetadataRead> recover_metadata_output(MetadataClient &,
    const std::filesystem::path &job, MetadataRecoveryAction);
MetadataWrite read_metadata_write(const std::filesystem::path &job);
struct ManagedIcebergWriteTarget {
    LogicalSchema schema;
    std::string location;
    MetadataPartitionSpec partition_spec;
    std::optional<MetadataIntegerEquality> delete_equality;
    std::function<MetadataWrite(const std::string &)> make_write;
    StorageSchema storage_schema = {};
};
ManagedIcebergWriteTarget prepare_managed_iceberg_target(
    MetadataClient &, const MetadataTable &, const StatementPlan &, NativePlanningRuntime &,
    const std::string &operation, bool pg_receipt, const CancellationContext & = {});
// Connect the Master's selected-output callbacks to durable metadata handoff.
PreparedClusterWrite make_cluster_metadata_write(
    CompiledQuery &&, const Endpoint &, const std::filesystem::path &,
    const std::string &operation, const std::function<MetadataWrite(const std::string &)> &make_write);
}
