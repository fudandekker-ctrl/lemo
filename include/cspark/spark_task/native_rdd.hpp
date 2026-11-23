#pragma once
#include "cspark/execution/spark_plan_rdd_backend.hpp"
#include "cspark/execution/spark_plan.hpp"
#include "cspark/native_planning/fixed_scan.hpp"
#include "cspark/rdd/rdd.hpp"
#include <optional>
namespace duckdb { class Connection; }
namespace cspark {
class DuckDBExecutor;
// A real compilation connection with an exclusively owned session/catalog
// scope. Services must supply the query's actual binding environment.
class NativeRDDCompileSession {
public:
    virtual ~NativeRDDCompileSession() = default;
    virtual duckdb::Connection &connection() = 0;
};
// Every returned location remains valid for this typed lease's whole lifetime.
// A provider may locate only the supplied selected URIs, never resolve latest,
// resplit, substitute another snapshot, or discover additional input files.
class NativeRDDInputLease {
public:
    virtual ~NativeRDDInputLease() = default;
    virtual std::string resolve_selected_uri(const std::string &) = 0;
};
// Services/leases must not retain a TaskContext strongly: Context completion
// listeners retain input lifetime, so a Task back-reference would form a cycle.
class NativeRDDPlanningServices {
public:
    virtual ~NativeRDDPlanningServices() = default;
    virtual std::shared_ptr<SparkContext> spark_context() const = 0;
    virtual std::unique_ptr<NativeRDDCompileSession> open_compile_session() const = 0;
};
// Only task-local computation installs these services. Master EP compilation
// needs the planning base, never a dummy executor/lease provider.
class NativeRDDTaskServices : public NativeRDDPlanningServices {
public:
    // Unique ownership makes each compute attempt's executor independent.
    // TaskContext is borrowed only for this call; retain weak/token cancellation
    // associations, never a strong Context in services/executor/lease callbacks.
    virtual std::unique_ptr<DuckDBExecutor> create_executor(TaskContext &) const = 0;
    // selected_uris is borrowed for the call; the returned lease owns all
    // required locator values/resources until native stream closure.
    virtual std::unique_ptr<NativeRDDInputLease> open_input_lease(
        const std::vector<std::string> &selected_uris, std::shared_ptr<DuckDBExecutor>) const = 0;
};
class NativeBatchRDD;
class TaskComputationBase;
struct NativeRDDCompiledRegion {
    std::shared_ptr<const TaskComputationBase> computation;
    uint32_t source_port = 0;
};
// Pure synchronous whole-region compilation. Opens only the mandatory binding
// session; never requests partitions, opens input leases, executes or caches.
Schema native_rdd_task_output_schema(const NativeBatchRDD &, const std::optional<Schema> & = {});
NativeRDDCompiledRegion compile_native_rdd_region(const NativeBatchRDD &, const std::optional<Schema> & = {});
class NativeDataSourceRDD;
// Genuine RDD metadata and execution, not an alias to PhysicalRDDGraph. The
// region is a detached clone so SparkPlan's cached RDD cannot retain itself.
class NativeBatchRDD : public rdd::RDD<duckdb::DataChunk> {
public:
    const execution::SparkPlan::Ptr &region() const { return region_; }
    const std::shared_ptr<const execution::datasources::v2::BatchScanExec> &scan_boundary() const { return boundary_; }
    const std::shared_ptr<const NativeRDDPlanningServices> &services() const { return services_; }
    virtual const NativeDataSourceRDD &source_rdd() const = 0;
    IteratorPtr compute(const rdd::Partition &, TaskContext &) const final;
    std::string formatted_class_name() const override { return "NativeBatchRDD"; }
protected:
    NativeBatchRDD(std::shared_ptr<SparkContext>, Dependencies,
        execution::SparkPlan::Ptr detached, std::shared_ptr<const NativeRDDPlanningServices>);
private:
    const execution::SparkPlan::Ptr region_;
    const std::shared_ptr<const execution::datasources::v2::BatchScanExec> boundary_;
    const std::shared_ptr<const NativeRDDPlanningServices> services_;
};
class NativeSourceRDDPartition final : public rdd::Partition {
public:
    NativeSourceRDDPartition(int32_t index, std::shared_ptr<const NativeFixedInputPartition> input)
        : index_(index), input_(std::move(input)) {
        if (index_ < 0 || !input_) throw std::invalid_argument("native source RDD partition requires index and input");
    }
    int32_t index() const override { return index_; }
    const std::shared_ptr<const NativeFixedInputPartition> &input() const { return input_; }
private:
    const int32_t index_;
    const std::shared_ptr<const NativeFixedInputPartition> input_;
};
class NativeDataSourceRDD final : public NativeBatchRDD {
public:
    const NativeDataSourceRDD &source_rdd() const override { return *this; }
    const std::vector<uint32_t> &output_to_source_column() const { return mapping_; }
    const std::shared_ptr<const NativeFixedInput> &input() const { return input_; }
    std::string formatted_class_name() const override { return "NativeDataSourceRDD"; }
protected:
    Partitions get_partitions() const override { return partitions_; }
    std::vector<std::string> get_preferred_locations(const rdd::Partition &) const override;
private:
    friend class NativeSparkPlanRDDBackend;
    NativeDataSourceRDD(std::shared_ptr<SparkContext>, execution::SparkPlan::Ptr detached,
        catalyst::Batch::Partitions, std::shared_ptr<const NativeRDDPlanningServices>);
    Partitions partitions_;
    std::vector<uint32_t> mapping_;
    std::shared_ptr<const NativeFixedInput> input_;
};
class NativeNarrowRDD final : public NativeBatchRDD {
public:
    const std::shared_ptr<NativeBatchRDD> &parent() const { return parent_; }
    const NativeDataSourceRDD &source_rdd() const override { return parent_->source_rdd(); }
    std::string formatted_class_name() const override { return "NativeNarrowRDD"; }
protected:
    Partitions get_partitions() const override { return *parent_->partitions(); }
private:
    friend class NativeSparkPlanRDDBackend;
    NativeNarrowRDD(std::shared_ptr<NativeBatchRDD> parent, execution::SparkPlan::Ptr detached,
        std::shared_ptr<const NativeRDDPlanningServices>);
    const std::shared_ptr<NativeBatchRDD> parent_;
};
class NativeSparkPlanRDDBackend final : public execution::SparkPlanRDDBackend {
public:
    explicit NativeSparkPlanRDDBackend(std::shared_ptr<const NativeRDDPlanningServices>);
    BatchRDDPtr data_source(std::shared_ptr<const execution::datasources::v2::BatchScanExec>) const override;
    BatchRDDPtr project(std::shared_ptr<const execution::ProjectExec>, BatchRDDPtr) const override;
    BatchRDDPtr filter(std::shared_ptr<const execution::FilterExec>, BatchRDDPtr) const override;
private:
    BatchRDDPtr narrow(const execution::SparkPlan::Ptr &, BatchRDDPtr) const;
    const std::shared_ptr<const NativeRDDPlanningServices> services_;
    const std::shared_ptr<SparkContext> context_;
};
} // namespace cspark
