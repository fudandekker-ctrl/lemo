#pragma once
#include "rdd_graph/region_analysis.hpp"
#include "rdd_graph/encoding_records.hpp"
#include "lemo/plan/capacity.hpp"
#include "lemo/compilation/execution_regions.hpp"
namespace lemo::native_rdd_execution_detail {
bool same_comparison(const p::ComparisonSemantics &a,const p::ComparisonSemantics &b);
bool same_column(const p::PhysicalColumn &a,const p::PhysicalColumn &b);
bool same_columns(const p::Columns &a,const p::Columns &b);
bool same_bindings(const std::vector<p::SlotBinding> &a,const std::vector<p::SlotBinding> &b);
p::EncodedPhysicalFragment encode_selected_region(const p::FragmentRequest &, const Encoding &,
    p::PlanIdentity, p::SessionId, RangeCompilationReuse *);
} // namespace lemo::native_rdd_execution_detail
