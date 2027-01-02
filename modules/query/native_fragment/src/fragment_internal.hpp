#pragma once
#include "lemo/native_planning/fragment_compilation.hpp"
#include <duckdb/function/function.hpp>
#include <cstddef>
#include <set>
namespace duckdb {
class Serializer; class Deserializer; class BoundFunctionExpression;
class BoundColumnRefExpression; class LogicalGet;
class BoundWindowExpression; class ColumnBindingReplacer;
}
namespace lemo::native_task_detail { struct RestoreInputs; }
namespace lemo::native_fragment_detail {
namespace d = duckdb;
inline constexpr size_t max_payload = 8 * 1024 * 1024;
struct SourceData : d::FunctionData {
    explicit SourceData(NativeFragmentSource source_p);
    NativeFragmentSource source;
    uint64_t slice=UINT64_MAX;
    d::unique_ptr<d::FunctionData> Copy() const override;
    bool Equals(const d::FunctionData &other) const override;
};
struct PayloadSource {
    NativeFragmentSource value;
    void Serialize(d::Serializer &s) const;
    static PayloadSource Deserialize(d::Deserializer &s);
};
struct Payload {
    d::vector<PayloadSource> sources;
    d::vector<d::LogicalType> outputs;
    std::string plan;
    std::string environment;
    void Serialize(d::Serializer &s) const;
    static Payload Deserialize(d::Deserializer &s);
};
bool ordered_join_wide_payload_graph(duckdb::LogicalOperator &root);
void require(bool condition, const char *message);
void check_version();
std::string encode_plan_bytes(const d::LogicalOperator &);
void validate_source(const NativeFragmentSource &source);
// Borrow the ordered scan slots of an unoptimized projection during transfer.
d::vector<d::unique_ptr<d::LogicalOperator>> &projection_scans(d::LogicalOperator &root, bool paired);
bool same_types(const std::vector<d::LogicalType> &left, const std::vector<d::LogicalType> &right);
void check_source(const NativeFragmentSource &actual, const NativeFragmentSource &expected);
const NativeFragmentSource &registered_source(d::ClientContext &context, uint32_t port);
uint32_t unused_native_fragment_port(d::Connection &connection);
d::unique_ptr<d::FunctionData> bind_source(d::ClientContext &context, d::TableFunctionBindInput &input,
    d::vector<d::LogicalType> &types, d::vector<d::Identifier> &names);
d::unique_ptr<d::GlobalTableFunctionState> init_input(d::ClientContext &context,d::TableFunctionInitInput &input);
d::unique_ptr<d::LocalTableFunctionState> init_input_local(d::ExecutionContext &context,d::TableFunctionInitInput &input,d::GlobalTableFunctionState *global);
void execute_source(d::ClientContext &context, d::TableFunctionInput &input, d::DataChunk &output);
d::unique_ptr<d::NodeStatistics> source_cardinality(d::ClientContext &context, const d::FunctionData *data);
d::unique_ptr<d::BaseStatistics> source_statistics(d::ClientContext &context, const d::FunctionData *data,
        d::column_t column);
void serialize_source(d::Serializer &serializer, const d::optional_ptr<d::FunctionData> data,
    const d::BoundTableFunction &);
d::unique_ptr<d::FunctionData> deserialize_source(d::Deserializer &deserializer, d::BoundTableFunction &function);
const d::Expression &range_operand(const d::Expression &expression);
void validate_range_boundary_shape(const d::BoundWindowExpression &window,bool start);
void validate_range_boundary(const d::BoundWindowExpression &window,bool start);
bool integer_series_get(const d::LogicalGet &get);
bool validate_if_integer_series(const d::LogicalGet &get);
bool generators_graph(d::LogicalOperator &root);
bool state_window_graph(const d::LogicalOperator &op);
void prove_state_windows(d::ClientContext &context,d::LogicalOperator &op);
void validate_fragment(d::LogicalOperator &op, size_t depth = 0, std::vector<d::vector<d::LogicalType>> domains = {}, bool extended_nested_loop=true, bool state_window=false, bool sampled_range=false, bool expand=false);
void rebind_owned_sources(d::Connection &connection, d::unique_ptr<d::LogicalOperator> &root,
    const std::map<uint32_t, const NativeFragmentInput *> &by_port, const std::vector<d::LogicalType> &types,
    std::map<d::TableIndex,uint32_t> *shared_references = nullptr,
    const native_task_detail::RestoreInputs *inputs = nullptr);
bool row_local(d::LogicalOperator &op, std::vector<uint32_t> &ports, bool ordered_source=false);
std::optional<NativeHashKey> source_key(d::LogicalOperator &op, d::ColumnBinding binding,bool ordered_source=false);
std::optional<NativeHashKey> local_sort_source_key(d::LogicalOperator &node, d::ColumnBinding binding);
std::vector<NativeOutputLineage> local_sort_lineage(d::LogicalOperator &root);
bool composition_graph(d::LogicalOperator &root);
bool set_operations_graph(d::LogicalOperator &root);
bool window_graph(d::LogicalOperator &root);
bool any_join_graph(d::LogicalOperator &root);
bool subqueries_graph(d::LogicalOperator &root);
bool values_graph(d::LogicalOperator &root, const d::LogicalOperator *collection_input = nullptr);
bool window_ranges_graph(d::LogicalOperator &root);
bool window_values_graph(d::LogicalOperator &root);
bool window_frames_graph(d::LogicalOperator &root);
bool union_local(d::LogicalOperator &op, std::set<uint32_t> &ports, bool &has_union);
NativePartitionContract ordinary_aggregate_partition(d::LogicalOperator &root);
bool hash_window_order_wrapper(d::LogicalOperator &op);
NativePartitionContract hash_window_partition(d::LogicalOperator &root,bool composite_window_keys);
NativePartitionContract partition_contract(d::LogicalOperator &root,bool broad_join_keys=false,bool ordered_distinct=false,bool composite_join_keys=false,bool composite_window_keys=false,bool composite_distinct_keys=false,bool composite_set_keys=false,bool composite_aggregate=false,bool ordered_join=false,bool ordered_mark=false);
std::vector<NativeOutputLineage> ordered_join_lineage(d::LogicalOperator &, const NativePartitionContract &, bool left_outer, bool right_outer);
std::optional<NativeHashKey> ordered_join_source_key(d::LogicalOperator &op,d::ColumnBinding binding);
NativePartitionContract ordered_join_contract(d::LogicalOperator &root,bool left_outer=false,uint32_t existence=0,uint32_t outer=0);
std::optional<NativePartitionContract> complete_export_contract(d::LogicalOperator &root);
NativePartitionContract broadcast_contract(d::LogicalOperator &root,NativeBroadcastJoin roles,bool composite_join_keys=false);
NativePartitionContract map_contract(d::LogicalOperator &root, uint32_t probe,
                                     const std::vector<uint32_t> &builds);
bool scalar_cardinality_guard(d::ClientContext &context, const d::BoundFunctionExpression &call,
                              d::shared_ptr<const d::ScalarFunction> &builtin);
bool repeatable_subquery(d::ClientContext &context, d::LogicalOperator &root);
std::optional<std::vector<uint32_t>> subquery_probe_path(d::ClientContext &context, d::LogicalOperator &root);
NativePartitionContract partitioned_subquery_contract(d::ClientContext &context, d::LogicalOperator &root,uint32_t probe,const std::vector<uint32_t> &builds);
NativePartitionContract nested_loop_contract(d::LogicalOperator &root, NativeBroadcastJoin roles, bool extended=false,
                                            bool left_build=false);
NativePartitionContract seeded_generator_contract(d::LogicalOperator &root,
    const std::vector<NativeMetricsMarker> &metrics = {});
bool local_pipeline_zero_limit(d::LogicalOperator &root);
NativePartitionContract local_pipeline_contract(d::LogicalOperator &root, bool zero_limit = false);
NativeTopNContract topn_contract(d::LogicalOperator &root,NativeTopNRole role,bool codec_candidate=false);
NativePartitionContract topn_partition(d::LogicalOperator &root,NativeTopNRole role,bool codec_candidate=false);
bool range_ref(const d::Expression &expression,const d::ColumnBinding &binding,const d::LogicalType &type);
bool range_wire_ref(const d::Expression &expression,const d::ColumnBinding &binding,const d::LogicalType &type);
const SourceData &range_source(d::LogicalOperator &node,uint32_t port);
size_t range_functions(d::LogicalOperator &root);
std::optional<NativeHashKey> retained_source_key(d::LogicalOperator &node, d::ColumnBinding binding, bool preserved_join, bool aggregate_lineage = false, bool window_lineage = false, bool composite_aggregate = false, bool dedup_lineage = false);
std::vector<NativeOutputLineage> retained_lineage(d::LogicalOperator &root, std::optional<uint32_t> source_port = {}, bool preserved_join = false, bool aggregate_lineage = false, bool window_lineage = false, bool composite_aggregate = false, bool dedup_lineage = false);
std::optional<NativeHashKey> range_output_key(d::LogicalOperator &node,d::ColumnBinding binding);
std::string range_type_identity(const d::LogicalType &type);
void check_range_type(const NativeRangeContract &contract,const d::LogicalType &type);
NativePartitionContract range_partition(d::LogicalOperator &root,const NativeRangeContract &contract,d::LogicalOperator *canonical=nullptr);
void sampled_range_same_tree(d::LogicalOperator &actual,d::LogicalOperator &expected);
NativeFragment serialize_fragment(d::Connection &connection, NativeLogicalPlan &plan,const std::optional<NativeRangeContract> &range,bool extended_nested_loop=false,
        const d::LogicalOperator *collection_input=nullptr, bool expand=false, bool merge_rows=false, bool merge_target_id=false);
d::LogicalGet &range_input_scan(d::LogicalOperator &root, const NativeRangeInputContract &range, bool input_pipeline = false, bool input_limits = false, bool input_topk = false, bool input_sort = false);
bool partial_groups_graph(d::LogicalOperator &root);
NativeLogicalPlan native_range_keys(duckdb::Connection &connection,std::shared_ptr<NativeLogicalPlan> input,
        const std::vector<NativeTopNKey> &keys,bool retain_data);
const d::BoundFunctionExpression &expand_builtin(d::ClientContext &context,
        const d::Expression &expression, const char *name);
void validate_expand_binding(d::ClientContext &context, const d::BoundFunctionExpression &call,
        bool named_fields = false);
NativePartitionContract full_outer_stage_contract(d::LogicalOperator &,uint32_t,const d::Expression *);
NativePartitionContract replicate_rows_contract(d::LogicalOperator &root, bool wide_multiplier = false);
NativePartitionContract expand_contract(d::ClientContext &context, d::LogicalOperator &root);
struct MergeTargetIdBindings {
    d::unique_ptr<d::Expression> numbering;
    d::unique_ptr<d::Expression> identity;
};
MergeTargetIdBindings bind_merge_target_id_proof(d::Connection &);
NativePartitionContract merge_target_id_contract(d::LogicalOperator &, const MergeTargetIdBindings &);
struct MergeGuardBindings {
    d::unique_ptr<d::Expression> count;
    d::unique_ptr<d::Expression> failure;
};
MergeGuardBindings bind_merge_guard(d::Connection &);
NativePartitionContract merge_actions_contract(d::ClientContext &, d::LogicalOperator &, const MergeGuardBindings *);
bool window_candidate_graph(d::LogicalOperator &root, bool ordered_candidate = false, bool general_candidate = false);
NativePartitionContract ordered_window_candidate_contract(d::LogicalOperator &root, bool general_candidate = false);
std::vector<NativeOutputLineage> ordered_window_candidate_lineage(d::LogicalOperator &root);
size_t offset_partition_functions(d::LogicalOperator &root);
d::unique_ptr<d::Expression> offset_normalized(const d::Expression &expression, d::LogicalOperator &input);
bool offset_same_expression(const d::Expression &a,d::LogicalOperator &a_input,
        const d::Expression &b,d::LogicalOperator &b_input);
d::LogicalOperator &offset_carriers(d::LogicalOperator &root);
const d::BoundColumnRefExpression &offset_output_field(const d::Expression &expression);
NativePartitionContract offset_partition(d::LogicalOperator &root,const NativeOffsetContract &contract,
        d::LogicalOperator *canonical);
void rank_same_tree(d::LogicalOperator &actual,d::LogicalOperator &expected);
NativePartitionContract rank_partition(d::LogicalOperator &root,const NativeRankContract &rank,d::LogicalOperator &canonical);
} // namespace lemo::native_fragment_detail
