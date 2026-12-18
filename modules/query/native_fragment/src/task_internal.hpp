#pragma once
#include "lemo/native_planning/task.hpp"

namespace duckdb { class QueryNode; }

namespace lemo::native_task_detail {
namespace d = duckdb;
using RegionPlans = std::map<uint32_t, std::shared_ptr<NativeLogicalPlan>>;
NativeFragmentSource native_source(const NativeTaskSource &source);
bool wire_type_matches(const DataType &wire,const d::LogicalType &type);
std::vector<NativeFragmentSource> task_sources(d::Connection &connection,const NativeTaskFragment &fragment);
NativeFragment native_fragment(d::Connection &connection,const NativeTaskFragment &fragment);
d::unique_ptr<d::LogicalOperator> restore_execution_region(d::Connection &connection,
    const NativeTaskFragment &fragment, const std::vector<NativeFileInput> &inputs, bool metadata,
    const NativeTaskOutputFactory &outputs = {}, const NativeTaskRegion *cached = nullptr,
    std::optional<NativeRegionRecipeSelection> recipe = {}, std::optional<uint32_t> sample_partition = {});
d::unique_ptr<d::LogicalOperator> restore_task_node(d::Connection &connection,
    const NativeTaskFragment &fragment, const std::vector<NativeFileInput> &inputs,
    const RegionPlans &internal, bool metadata, std::map<d::TableIndex,uint32_t> *shared_references = nullptr,
    std::optional<uint32_t> sample_partition = {}, bool *freeze_joins = nullptr);
d::unique_ptr<d::LogicalOperator> restore_task_tree(d::Connection &, const NativeTaskFragment &,
    const std::vector<NativeFileInput> &, const NativeTaskOutputFactory &, std::shared_ptr<const TaskComputationBase>,
    std::optional<uint32_t> collection_partition, std::optional<uint32_t> range_partition,
    std::optional<uint32_t> input_partition, std::optional<NativeRegionRecipeSelection>,
    std::optional<uint32_t> sample_partition, bool &freeze_joins);
d::unique_ptr<d::QueryNode> empty_file_query(const NativeFragmentSource &);
d::unique_ptr<d::QueryNode> private_file_query(d::Connection &, const NativeFragmentSource &, const NativeFileInput &);
void prepare_file_functions(d::Connection &, const NativeFragmentSource &, const NativeFileInput &);
std::shared_ptr<NativeLogicalPlan> bind_file_plan(d::Connection &, d::Binder &, const NativeFragmentSource &,
    const NativeFileInput &, d::unique_ptr<d::QueryNode> decoded_parquet);
std::shared_ptr<NativeLogicalPlan> mixed_private_file_plan(d::Connection &, const NativeFragmentSource &, const NativeFileInput &);
// Borrowed only during this synchronous Task restore. No file binding escapes
// to the public fragment descriptor or the immutable computation.
using FileInputs = std::map<uint32_t, const NativeFileInput *>;
d::unique_ptr<d::LogicalOperator> restore_task_fragment(d::Connection &, const NativeFragment &,
    const std::vector<NativeFragmentInput> &, std::map<d::TableIndex,uint32_t> *, const FileInputs &);
void lower_map_joins(d::unique_ptr<d::LogicalOperator> &root);
} // namespace lemo::native_task_detail
