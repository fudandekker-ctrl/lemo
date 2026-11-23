#pragma once
#include "cspark/spark_task/native_rdd.hpp"
#include "cspark/execution/window/window_exec.hpp"

namespace cspark {
// Frozen semantic/layout certificate, not a Window evaluator or task state.
// The actual child has the original complete Single/Hash input and full ordering.
class NativeWindowBinding final {
public:
    const std::shared_ptr<const execution::window::WindowExec> &actual() const { return actual_; }
    const std::shared_ptr<const NativeRDDOutputLayout> &input_layout() const { return input_layout_; }
    const std::shared_ptr<const NativeHashShuffleBinding> &hash_binding() const { return hash_binding_; }
    void validate(const execution::window::WindowExec &, const NativeBatchRDD &) const;
    void revalidate(duckdb::Connection &, const execution::window::WindowExec &) const;
private:
    friend class NativeSparkPlanRDDBackend;
    NativeWindowBinding(duckdb::Connection &, const execution::window::WindowExec &,
        std::shared_ptr<const NativeBatchRDD>);
    const std::shared_ptr<const execution::window::WindowExec> actual_;
    const std::shared_ptr<const NativeRDDOutputLayout> input_layout_;
    const std::shared_ptr<const NativeHashShuffleBinding> hash_binding_;
};
// WindowExec.mapPartitions: one real OneToOne dependency. This initial native
// profile accepts ranking on the original complete Single or Hash Shuffle/Sort input.
class NativeWindowRDD final : public NativeBatchRDD {
public:
    const std::shared_ptr<NativeBatchRDD> &parent() const { return parent_; }
    const std::shared_ptr<const NativeWindowBinding> &window_binding() const { return binding_; }
    void validate() const;
    std::vector<NativeRDDTaskInput> task_inputs() const override;
    const NativeBatchRDD &boundary_rdd() const override { return parent_->boundary_rdd(); }
    const NativeDataSourceRDD &source_rdd() const override { return parent_->source_rdd(); }
    std::string formatted_class_name() const override { return "NativeWindowRDD"; }
protected:
    Partitions get_partitions() const override { return *parent_->partitions(); }
private:
    friend class NativeSparkPlanRDDBackend;
    NativeWindowRDD(std::shared_ptr<NativeBatchRDD>, execution::SparkPlan::Ptr,
        std::shared_ptr<const NativeRDDPlanningServices>, std::shared_ptr<const NativeWindowBinding>);
    const std::shared_ptr<NativeBatchRDD> parent_;
    const std::shared_ptr<const NativeWindowBinding> binding_;
};
// Closed Task compiler hook: compile the actual bound Window against the
// actual child, then restore its complete declared output ordering natively.
// All value evaluation, sorting, buffering and spill remain owned by DuckDB.
duckdb::unique_ptr<duckdb::LogicalOperator> compile_native_window(
    duckdb::Connection &, const execution::window::WindowExec &,
    duckdb::unique_ptr<duckdb::LogicalOperator>, duckdb::TableIndex);
} // namespace cspark
