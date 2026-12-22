#pragma once
#include "lemo/execution/native_rdd_attributes.hpp"
#include "lemo/execution/spark_plan.hpp"
#include "lemo/plan/physical_types.hpp"
#include <optional>
#include <unordered_map>
#include <vector>
namespace lemo { class NativeSortBinding; }
namespace lemo::native_rdd_execution_detail {
namespace p = physical;
namespace e = execution;
namespace c = catalyst;
struct ColumnFacts;
using ColumnScope=std::unordered_map<c::ExprId,p::PhysicalColumn,c::ExprIdHash>;
using InputReferences=std::vector<std::optional<p::PhysicalColumn>>;
uint32_t sort_key_ordinal(const NativeSortBinding &, const c::SortOrder::Ordering &, size_t, const e::SparkPlan::Attributes &);
bool supports_direct_order_type(const duckdb::LogicalType &);
using execution::native_rdd::same_key_reference;
InputReferences passthrough_references(const e::SparkPlan::Attributes &, const ColumnScope &);
InputReferences projected_references(const std::vector<c::NamedExpressionPtr> &,
    const e::SparkPlan::Attributes &, const InputReferences &);
// Facts and provenance only. Graph traversal remains the sole identity allocator.
class ColumnSemantics {
public:
    explicit ColumnSemantics(const ColumnFacts &facts) : facts_(facts) {}
    p::PhysicalColumn describe_column(const c::AttributePtr &) const;
    bool inherit(p::PhysicalColumn &, const p::PhysicalColumn *, bool preserve_group_keys) const;
private:
    const ColumnFacts &facts_;
};
} // namespace lemo::native_rdd_execution_detail
