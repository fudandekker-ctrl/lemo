#pragma once
#include "lemo/rdd/call_site.hpp"
#include "lemo/rdd/rdd_info.hpp"
#include <cstdint>
#include <functional>
#include <memory>
#include <optional>
#include <variant>
#include <vector>

namespace lemo::executor { class TaskMetrics; }
namespace lemo::scheduler {
// Vector position is the dense execution partition. Task identity and the
// optional original anchor are separate; an anchor never proves read coverage.
struct NativeExecutionPartition {
    uint32_t task_id = 0;
    std::optional<uint32_t> original_partition;
};
// The master implementation retains the exact validated snapshot and proves
// complete read ranges against it. Metadata remains readable after retirement;
// this interface has no query-liveness or output-selection authority.
class NativeStageDomain {
public:
    virtual ~NativeStageDomain() = default;
    // The dense partition mapping is immutable. A binding can still be
    // refused at an observation boundary, including after metrics registration.
    virtual void validate_binding() const = 0;
    virtual const std::vector<NativeExecutionPartition> &partitions() const = 0;
};
struct RddOrigin {
    int32_t rdd_id;
    std::vector<std::shared_ptr<const storage::RDDInfo>> rdd_infos;
};
// Coordinates for diagnostics only. The Job owner authenticates the exact
// provenance object against its compilation before constructing a Stage.
struct FragmentOrigin {
    uint32_t execution_stage;
    uint32_t output_port;
    std::optional<int32_t> shuffle_id = {}; // Only a Shuffle writer owns an ID.
    bool broadcast = false; // Internal collection ResultStage, never the final result.
};
struct NativeStageProvenance {
    std::variant<RddOrigin, FragmentOrigin> origin;
    util::CallSite call_site;
    int32_t profile_id = 0;
    rdd::DeterministicLevel determinism = rdd::DeterministicLevel::DETERMINATE;
    // Must create fresh registered metrics from the real registration context,
    // without retaining the planning database. Registration is not collection.
    std::function<std::shared_ptr<executor::TaskMetrics>()> make_registered_metrics;
};
class NativeStageInput final {
public:
    NativeStageInput(NativeStageProvenance, std::shared_ptr<const NativeStageDomain>);
    const NativeStageProvenance &provenance() const { return provenance_; }
    const std::shared_ptr<const NativeStageDomain> &domain() const { return domain_; }
    int32_t num_partitions() const;
    std::shared_ptr<executor::TaskMetrics> make_registered_metrics() const;
private:
    // ShuffleMapStage supplies the full count to Stage, whose constructor
    // checks the binding before publishing its initial StageInfo.
    friend class ShuffleMapStage;
    const NativeStageProvenance provenance_;
    const std::shared_ptr<const NativeStageDomain> domain_;
    const int32_t partition_count_;
};
// A view of the existing output authority, never an output-status cache. Missing
// indices refer to dense execution partitions, not potentially sparse Task IDs.
class NativeStageOutputAvailability {
public:
    virtual ~NativeStageOutputAvailability() = default;
    // ShuffleMapStage checks the binding and Shuffle lifetime once immediately
    // before each read, including when every output is available.
    virtual void require_active() const = 0;
    virtual int32_t num_available_outputs() const = 0;
    virtual std::optional<std::vector<int32_t>> find_missing_partitions() const = 0;
};
}
