#pragma once
#include "physical_builder.hpp"

namespace cspark::native_physical {
struct WindowLimitCandidate { uint32_t function; uint64_t limit; };
using WindowLimitSelections = std::map<const duckdb::LogicalOperator *, WindowLimitCandidate>;
using WindowSpecComparison = bool (*)(const duckdb::BoundWindowExpression &, const duckdb::BoundWindowExpression &);
WindowLimitSelections select_window_limits(duckdb::LogicalOperator &, const physical::WindowGroupLimitSelector &,
                                           WindowSpecComparison);
struct WindowBuildContext {
    duckdb::Connection &connection;
    std::function<physical::ValueId()> value_id;
    std::function<physical::NodeDescription(duckdb::LogicalOperator &, const std::vector<physical::OutputRef> &,
        physical::Columns, physical::DraftPhysicalPlan &)> describe;
    std::function<void(duckdb::LogicalOperator &, const physical::NodeDescription &, const std::vector<uint32_t> &)> cut;
    std::function<void(physical::RegionRef,
        const std::function<void(NativeRegionInfo &, NativeLogicalPlan &)> &)> edit_unfrozen_region;
    std::function<void(const physical::PhysicalNode &)> freeze;
    decltype(RegionBuildServices::value_ref) value_ref;
};
physical::OutputRef build_window_candidates(WindowBuildContext &, duckdb::LogicalOperator &, physical::OutputRef,
    physical::DraftPhysicalPlan &, const std::vector<uint32_t> &, const WindowLimitCandidate &);
}
