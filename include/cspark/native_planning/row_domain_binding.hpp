#pragma once
#include <duckdb/planner/logical_operator.hpp>
#include <duckdb/planner/column_binding.hpp>
namespace duckdb { class Binder; }
namespace cspark {
// Synchronous proof issued by the existing native zero-tuple transformation.
// Borrows this exact owned root only until serialization; no rows or evaluator.
class NativeRowDomainBinding final {
public:
    bool carries_zero_column_rows() const { return zero_; }
    void validate(duckdb::LogicalOperator &) const;
private:
    NativeRowDomainBinding(duckdb::LogicalOperator &, bool);
    const duckdb::LogicalOperator *root_;
    duckdb::vector<duckdb::ColumnBinding> bindings_;
    duckdb::vector<duckdb::LogicalType> types_;
    bool zero_;
    friend NativeRowDomainBinding retain_native_row_domains(duckdb::unique_ptr<duckdb::LogicalOperator> &,duckdb::Binder &);
};
NativeRowDomainBinding retain_native_row_domains(duckdb::unique_ptr<duckdb::LogicalOperator> &,duckdb::Binder &);
} // namespace cspark
