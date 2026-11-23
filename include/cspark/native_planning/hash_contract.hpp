#pragma once
#include "cspark/plan/physical_types.hpp"
namespace cspark::native_physical {
// Existing native scalar comparison facts; the implementation is shared with
// physical builders. This declaration supplies no evaluator or hash registry.
physical::ComparisonSemantics comparison(const duckdb::LogicalType &);
// Native planning owns the actual hash family and its comparison facts. Task
// adapters bind key occurrences; only the EP adapter exports the physical
// descriptor. There is no evaluator, runtime layout or output registry here.
class NativeHashContract final {
public:
    explicit NativeHashContract(std::vector<duckdb::LogicalType> key_types);
    bool equals(const NativeHashContract &) const;
    const physical::HashContract &physical_contract() const { return contract_; }
private:
    const physical::HashContract contract_;
};
}
