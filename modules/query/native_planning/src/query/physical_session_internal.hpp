#pragma once
#include "lemo/native_planning/physical.hpp"
#include "lemo/native_planning/compilation_identity.hpp"
#include "physical_closed.hpp"
#include "physical_window.hpp"
#include "lemo/native_planning/detail/row_domain_types.hpp"
#include <duckdb/optimizer/column_binding_replacer.hpp>
#include <duckdb/planner/bound_result_modifier.hpp>
#include <duckdb/planner/operator/logical_aggregate.hpp>
#include <mutex>
#include <limits>

namespace duckdb { class DuckDB; class ScalarFunction; enum class WindowBoundary : uint8_t; }
namespace lemo {
namespace d = duckdb;
namespace p = physical;
struct NativePlanningSession::Impl {
    ~Impl();
    struct Region {
        NativeRegionInfo info;
        NativeLogicalPlan plan;
        p::PhysicalNodePtr frozen_node = {};
    };
    // Compiler-owned, typed Task body. Wire adapters are never composed.
    struct TaskProgram {
        NativeLogicalPlan body;
        std::vector<NativeTaskSource> sources;
        Schema output_schema;
        bool hash_lineage = false, complete_aggregate = false, single_domain = false, ordered_distinct = false;
        bool nested_loop = false, partitioned_subquery = false, local_pipeline = false, local_sort_lineage = false, seeded_generator = false;
        bool window_group_limit = false, composite_window_keys = false, composite_distinct_keys = false, composite_set_keys = false;
        bool partial_groups = false, composite_join_keys = false, aggregate_lineage = false, window_lineage = false, composite_aggregate_lineage = false, dedup_lineage = false;
        std::optional<NativeBroadcastJoin> broadcast;
        std::optional<NativeRangeContract> range;
        std::optional<NativeOffsetContract> offset;
        std::optional<NativeRankContract> rank;
        std::optional<NativeTopNRole> topn;
        bool partition_pairs = false;
        uint32_t probe = 0;
        std::vector<uint32_t> builds;
    };

    d::LogicalType computational_type(const p::PhysicalColumn &column) const;

    d::shared_ptr<const d::ScalarFunction> bigint_add_definition;
    d::shared_ptr<const d::ScalarFunction> count_finalizer;

    bool builtin_bigint_add(const d::Expression &expression) const;

    std::shared_ptr<const TaskComputationBase> materialize(std::unique_ptr<TaskProgram> program, d::Connection &encoding);
    native_physical::WindowLimitSelections window_limits;
    p::WindowGroupLimitSelector window_group_limit_selector;
    void select_window_limits(d::LogicalOperator &op);
    p::OutputRef window_candidates(d::LogicalOperator &op, p::OutputRef parent, p::DraftPhysicalPlan &draft,
                                  const std::vector<uint32_t> &path, const native_physical::WindowLimitCandidate &candidate);
    p::PlanIdentity identity{p::PlanId(native_physical::compilation_identity()), 0};
    p::SessionId session{native_physical::compilation_identity()};
    // Destruction order: regions/logical plan, connection, then database.
    std::shared_ptr<NativePlanningRuntime> runtime;
    d::DuckDB *database = nullptr;
    std::unique_ptr<d::Connection> connection;
    NativeLogicalPlan logical;
    std::map<p::RegionId, Region> regions;
    std::map<p::ValueId, d::LogicalType> computational_types;
    std::map<p::NodeId, p::PhysicalNodePtr> shared_snapshots;
    std::map<uint32_t, NativeTaskSource> proxies;
    std::map<uint32_t, TableDefinition> fixed_sources;
    std::vector<NativePhysicalSource> source_bindings;
    uint64_t next_region = 1, next_node = 1, next_dataset = 1, next_value = 1, next_source = 1;
    uint32_t next_proxy = 1;
    mutable std::mutex copy_mutex;
    std::unique_ptr<native_physical::ClosedRegionBuilder> closed_regions_;
    std::unique_ptr<native_physical::SharedRegionBuilder> shared_regions_;
    uint32_t buckets = 2;
    bool range_sort = false;
    bool distributed_topn = true;
    bool state_aggregates = true;
    bool global_windows = true;
    bool independent_grouping_sets = true;
    bool closed_input_pushdown = true;
    std::optional<NativeQueryBlock> closed_grouping;
    d::vector<d::ColumnBinding> closed_grouping_outputs;
    bool building_closed_grouping = false;
    detail::RowWitnesses row_witnesses;
    std::set<const d::LogicalOperator *> order_stops;
    std::map<p::OutputRef, p::SortKeys> semantic_order;
    native_query_detail::EvaluationDemands evaluation;
    std::set<p::NodeId> finite_global_windows;
    std::set<const d::LogicalOperator *> separable_scalar_ancestors;
    std::set<const d::LogicalOperator *> complete_scalar_guards;
    std::vector<std::pair<const d::LogicalOperator *,const d::LogicalOperator *>> native_inline_dependencies;
    std::map<const d::LogicalOperator *,p::OutputRef> built_outputs;
    std::set<p::OutputRef> scalar_outputs;
    bool scalar_boundary_separation = true;
    NativeJoinConstruction join_construction;
    std::map<p::NodeId, p::BroadcastSelection> join_choices;

    std::optional<NativeLogicalPlan> build_logical_plan(const NativeQuery &, const TableCatalog &,
                                                       const PhysicalBuildOptions &);
    p::DraftPhysicalPlan build_physical_plan(NativeLogicalPlan, const Schema &, std::optional<NativeQueryBlock>);

    explicit Impl(const PhysicalBuildOptions &options, const NativeJoinConstruction &joins);
    void import_source(const NativeTaskSource &source, const TableDefinition &fixed);
    p::RegionRef region_id();
    p::PhysicalOutput output(p::Columns columns);
    NativeLogicalPlan copy(const NativeLogicalPlan &plan) const;
    const Region &get(p::RegionRef ref) const;
    void remember(NativeRegionInfo info, NativeLogicalPlan plan,
                  const d::vector<d::ColumnBinding> &logical_bindings);
    p::OutputRef source(d::LogicalOperator &op, p::DraftPhysicalPlan &draft,
                        const std::vector<uint32_t> &path);
    void freeze_computation(const p::PhysicalNode &node);
    void cut_region(d::LogicalOperator &op, const p::NodeDescription &description,
                    const std::vector<uint32_t> &path);
    p::NodeDescription describe(d::LogicalOperator &op, const std::vector<p::OutputRef> &parents,
                                p::Columns columns, p::DraftPhysicalPlan &draft);
    p::PhysicalValueRef value_ref(const d::Expression &expression, d::LogicalOperator &child,
                                 p::OutputRef parent, const p::DraftPhysicalPlan &draft);
    p::Columns inherited_columns(d::LogicalOperator &op, const std::vector<p::OutputRef> &parents,
                                 const p::DraftPhysicalPlan &draft);
    p::JoinType physical_join_type(d::JoinType type);
    p::Columns join_columns(d::LogicalOperator &op, const std::vector<p::OutputRef> &parents,
                            const p::DraftPhysicalPlan &draft, d::JoinType type);
    p::HashContract hash(const p::PhysicalColumn &column);
    p::SortKeys remap_order(p::SortKeys keys, p::OutputRef target, const p::Columns &columns);
    p::JoinInputEstimates join_input_estimates(const p::NodeDescription &node, const p::PhysicalPlan &plan) const;
    p::PhysicalNodePtr build_nested_loop_join(p::NodeDescription description, p::JoinType type,
        p::RegionRef predicate, const p::PhysicalPlan &plan);
    p::OutputRef relational(d::LogicalOperator &op, const std::vector<p::OutputRef> &parents,
                            p::DraftPhysicalPlan &draft, const std::vector<uint32_t> &path);
    p::OutputRef local(d::LogicalOperator &op, p::OutputRef parent, p::DraftPhysicalPlan &draft,
                       const std::vector<uint32_t> &path);
    p::OutputRef extended(d::LogicalOperator &op, const std::vector<p::OutputRef> &parents,
                          p::DraftPhysicalPlan &draft, const std::vector<uint32_t> &path);
    static bool same_window_spec(const d::BoundWindowExpression &left, const d::BoundWindowExpression &right);
    static bool dynamic_ntile(const d::BoundWindowExpression &window);
    static unsigned window_execution_family(const d::BoundWindowExpression &w,bool complete);
    static bool same_window_execution_group(const d::BoundWindowExpression &left, const d::BoundWindowExpression &right,bool families,bool complete);
    static bool shared_bounded_window_strategy(d::LogicalOperator &op);
    bool complete_window_output(const d::LogicalOperator &op) const;
    bool needs_window_split(d::LogicalOperator &op);
    d::BindingReplacementGraph split_windows(d::unique_ptr<d::LogicalOperator> &op, d::Binder &binder);
    // Move only terminal identity projections into the bucket-local Sort.
    // RetainOrderFields has already retained every hidden key. This preserves
    // the original result binding domain and avoids an unordered trailing Stage.
    void normalize_terminal_order(d::unique_ptr<d::LogicalOperator> &op);
    // Like TakeOrderedAndProjectExec, keep key computation before selection and
    // evaluate independent payload only on selected rows. Preserve the original
    // projection bindings above TopN; no expression CSE or key duplication.
    void defer_topn_payload(d::unique_ptr<d::LogicalOperator> &op, d::Binder &binder);
    bool proven_integral_join_key(const d::Expression &expression, d::LogicalOperator &input) const;
    bool proven_join_key_cast(const d::Expression &expression, d::LogicalOperator &input) const;

    // Mandatory input construction: each remaining key occurrence becomes an
    // explicit column at its consumer boundary, without expression CSE/pushdown.
    d::BindingReplacementGraph materialize_keys(d::unique_ptr<d::LogicalOperator> &op, d::Binder &binder,bool windows_only=false);
    struct OrderDemand {
        d::BindingReplacementGraph replacements;
        d::vector<d::BoundOrderByNode> order;
    };
    static bool has_order(d::LogicalOperator &op);
    OrderDemand retain_order_fields(d::unique_ptr<d::LogicalOperator> &op, d::Binder &binder);
    void normalize(d::unique_ptr<d::LogicalOperator> &op, bool keys_materialized=false);
    native_physical::SharedRegionBuilder &shared_builder();
    std::optional<p::OutputRef> build_shared(d::LogicalOperator &op, p::DraftPhysicalPlan &draft,
                                           const std::vector<uint32_t> &path);

    native_physical::ClosedRegionBuilder &closed_builder();

    bool owns_subquery_expression(d::LogicalOperator &op);
    bool closed_input(d::LogicalOperator &root, bool full_input, bool private_intermediates = false,
                  bool preserve_scalar_guards = false, bool retain_evaluation = false);
    bool evaluation_closure(d::LogicalOperator &op);
    bool independent_ordered(d::LogicalOperator &root);
    bool private_aggregate_family(d::LogicalOperator &op);
    bool compressed_aggregate_family(d::LogicalOperator &op);
    bool global_aggregate_finalize_family(d::LogicalOperator &op);
    bool grouped_aggregate_finalize_family(d::LogicalOperator &op);
    bool needs_aggregate_demand_closure(d::LogicalOperator &op);
    bool normalize_aggregate_demand_scope(d::unique_ptr<d::LogicalOperator> &root);
    bool aggregate_demand_closure(d::LogicalOperator &op);
    p::OutputRef closed_subquery(d::LogicalOperator &op, p::DraftPhysicalPlan &draft,
                             const std::vector<uint32_t> &path,
                             const NativeQueryBlock *grouping = nullptr,
                             native_physical::ClosedRegionKind kind = native_physical::ClosedRegionKind::Subquery);
    p::OutputRef build_closed_grouping(d::LogicalOperator &op, p::DraftPhysicalPlan &draft,
                                    const std::vector<uint32_t> &path, const NativeQueryBlock &block);
    bool private_grouping_state_family(d::LogicalOperator &root);


    NativeRegionInput register_region_input(uint32_t port, p::OutputRef parent, const p::DraftPhysicalPlan &draft,
            const char *identity_prefix, const char *exhausted_message);

    NativeRegionInput state_input(p::OutputRef parent, const p::DraftPhysicalPlan &draft);

    NativeRegionInput range_input(uint32_t port, p::OutputRef parent, const p::DraftPhysicalPlan &draft);

    p::NodeDescription range_description(const std::vector<p::OutputRef> &parents, p::Columns columns,
            const p::DraftPhysicalPlan &draft, bool computation);
    void remember_range(const p::NodeDescription &description, NativeLogicalPlan body,
            std::vector<NativeRegionInput> inputs, const d::vector<d::ColumnBinding> &logical_bindings);

    d::TableIndex rewrite_table_index(d::LogicalOperator &root);
    // Fixed-input relational rewrites. Source proxies refer to already evaluated
    // producers; constructing a new native plan must never rebuild those producers.
    std::map<uint32_t,NativeRegionInput> rewrite_inputs;
    NativeLogicalPlan bind_rewrite_query(const std::string &sql);
    std::string rewrite_scan(const NativeRegionInput &input,const char *alias);
    std::string rewrite_field(const NativeRegionInput &input,size_t column,const char *alias);
    p::OutputRef build_rewrite(NativeLogicalPlan body,const std::vector<NativeRegionInput> &inputs,
            p::DraftPhysicalPlan &draft,const std::vector<uint32_t> &path);
    p::OutputRef build_rewrite_query(const std::string &sql,const std::vector<NativeRegionInput> &inputs,
            p::DraftPhysicalPlan &draft,const std::vector<uint32_t> &path);
    p::OutputRef rewritten_source(d::LogicalOperator &op,const NativeRegionInput &input,
            p::DraftPhysicalPlan &draft);
    // A native binary sort key is a semantic ordering value, not a transport codec.
    // A unique row identity makes ROWS/navigation ordering consistent across overlaps.
    p::OutputRef rewrite_row_numbers(p::OutputRef data,const p::SortKeys &order,bool owners,
            p::DraftPhysicalPlan &draft,const std::vector<uint32_t> &path);

    p::OutputRef rewrite_peer_numbers(p::OutputRef data,const p::SortKeys &order,
            p::DraftPhysicalPlan &draft,const std::vector<uint32_t> &path);

    p::OutputRef append_rewrite_values(p::OutputRef data,const d::vector<d::ColumnBinding> &original,
            d::vector<d::unique_ptr<d::Expression>> expressions,p::DraftPhysicalPlan &draft,
            const std::vector<uint32_t> &path);

    // Spark 4.0.1 BNLJ defaultJoin's global matched-build ownership, expressed
    // entirely with native relations. Only the numbered build is shared: the
    // marker branch projects identities before transport, without retaining the
    // complete business Join bag. No DuckDB join state is exported or intercepted.
    bool full_join_predicate_can_partition(d::LogicalOperator &op);

    p::OutputRef partitioned_full_join(d::LogicalOperator &op,const std::vector<p::OutputRef> &parents,
            p::DraftPhysicalPlan &draft,const std::vector<uint32_t> &path);
    p::OutputRef build_distributed_offset(d::LogicalOperator &op,p::DraftPhysicalPlan &draft,
            const std::vector<uint32_t> &path);
    // Included inside Impl. Spark v4.0.1 RangeExec partitions element positions;
    // DuckDB v2.0.0 executes each inclusive BIGINT interval. No new runtime state.
    size_t generator_split_budget=0;
    void split_constant_generators(d::unique_ptr<d::LogicalOperator> &op, d::Binder &binder);

    bool building_generator_slices=false;
    struct GeneratorSliceSelection {
        uint32_t parts;
        bool global_ordinal;
    };
    std::optional<GeneratorSliceSelection> select_seeded_generator_slices(d::LogicalOperator &op) const;

    p::OutputRef build_seeded_generator_slices(d::LogicalOperator &op, GeneratorSliceSelection selection,
            p::DraftPhysicalPlan &draft,const std::vector<uint32_t> &path);
    bool proven_window_parameter(const d::Expression &expression) const;
    // Included inside NativePlanningSession::Impl. A whole-partition window over
    // a combinable aggregate is an ordinary distributed aggregate plus a replicated
    // scalar result. No aggregate buffer or Window kernel is implemented here.
    // Coordinates are one-based rows or dense peer groups. Offset arithmetic is
    // widened before clamping; only valid source coordinates become BIGINT keys.
    struct WindowCoordinateOffset {
        bool peers; int64_t delta;
        const d::Expression *expression=nullptr;
        bool preceding=false,range=false;
    };
    static std::optional<WindowCoordinateOffset> window_coordinate_offset(d::WindowBoundary boundary,
            const d::Expression *expression);
    std::string window_shifted_coordinate(const std::string &coordinate, int64_t delta);
    // Keep boundary validation in a native singleton Window. Its count is used by
    // the coordinate expression, so validation is not an unused side computation.
    p::OutputRef append_window_frame_guard(p::OutputRef data,const d::vector<d::ColumnBinding> &original,
            const d::BoundWindowExpression &w,size_t row,p::DraftPhysicalPlan &draft,const std::vector<uint32_t> &path);

    // Return the original columns plus one target row/peer coordinate. RANGE uses
    // an ordered source/request merge: MAX prefix or MIN suffix finds the nearest
    // inclusive coordinate without an all-pairs join or payload-frame replication.
    p::OutputRef window_coordinate_requests(p::OutputRef data,const d::vector<d::ColumnBinding> &original,
            const d::BoundWindowExpression &w,const WindowCoordinateOffset &bound,bool begin,size_t row,size_t coordinate,
            p::DraftPhysicalPlan &draft,const std::vector<uint32_t> &path);

    d::unique_ptr<d::LogicalAggregate> select_global_aggregate_window(const d::LogicalOperator &op);

    p::OutputRef build_global_aggregate_window(d::LogicalOperator &op, d::LogicalAggregate &aggregate,
            p::DraftPhysicalPlan &draft, const std::vector<uint32_t> &path);

    struct GlobalRankSelection {
        const d::BoundWindowExpression *window;
        std::vector<NativeRankFunction> functions;
    };

    std::optional<GlobalRankSelection> select_global_rank_window(const d::LogicalOperator &op) const;

    p::OutputRef build_global_rank_window(d::LogicalOperator &op, const GlobalRankSelection &selection,
            p::DraftPhysicalPlan &draft,const std::vector<uint32_t> &path);

    // Bounded frames use overlapping, complete logical owner partitions.
    struct BoundedWindowSelection {
        const d::BoundWindowExpression *window;
        uint64_t preceding, following;
        bool peer_space, range_space, dynamic;
        std::vector<const d::Expression *> before_offsets, after_offsets;
    };

    std::optional<BoundedWindowSelection> select_global_bounded_window(const d::LogicalOperator &op) const;

    // Evaluate each complete overlapping frame, then filter to the owner rows.
    p::OutputRef build_global_bounded_window(d::LogicalOperator &op, const BoundedWindowSelection &selection,
            p::DraftPhysicalPlan &draft,const std::vector<uint32_t> &path);

    p::OutputRef window_empty_aggregate_values(d::LogicalOperator &op,const d::LogicalAggregate &aggregate,
            p::OutputRef data,p::DraftPhysicalPlan &draft,const std::vector<uint32_t> &path);

    // DuckDB combine(source,target) appends source into target. Keep concatenation
    // explicit so both scan directions preserve the original coordinate order.
    std::string window_state_concat(const std::string &left,const std::string &right);
    p::OutputRef window_state_scan(p::OutputRef leaves,size_t n,bool suffix,bool finalize_values,
            p::DraftPhysicalPlan &draft,const std::vector<uint32_t> &path);

    struct CumulativeWindowSelection {
        const d::BoundWindowExpression *window;
        bool suffix;
        WindowCoordinateOffset endpoint;
        d::unique_ptr<d::LogicalAggregate> aggregate;
    };

    std::optional<CumulativeWindowSelection> select_global_cumulative_window(const d::LogicalOperator &op);

    // Scan per-coordinate states within each owner and scan the owner summaries globally.
    p::OutputRef build_global_cumulative_window(d::LogicalOperator &op, const CumulativeWindowSelection &selection,
            p::DraftPhysicalPlan &draft,const std::vector<uint32_t> &path);

    const d::BoundWindowExpression *select_global_dynamic_ntile(const d::LogicalOperator &op) const;

    p::OutputRef build_global_dynamic_ntile(d::LogicalOperator &op, const d::BoundWindowExpression &selected,
            p::DraftPhysicalPlan &draft,const std::vector<uint32_t> &path);

    p::OutputRef window_frame_rows(d::LogicalOperator &op,p::OutputRef data,const p::SortKeys &order,
            const d::BoundWindowExpression &w,const std::optional<WindowCoordinateOffset> &start,
            const std::optional<WindowCoordinateOffset> &end,bool peers,p::DraftPhysicalPlan &draft,
            const std::vector<uint32_t> &path);

    // EXCLUDE is an ordered concatenation of subframes, never state subtraction.
    struct StateFrameWindowSelection {
        const d::BoundWindowExpression *window;
        std::optional<WindowCoordinateOffset> start, end;
        bool peers, empty_left, empty_right;
        d::unique_ptr<d::LogicalAggregate> aggregate;
    };

    std::optional<StateFrameWindowSelection> select_global_state_frame_window(d::LogicalOperator &op);

    // Unbounded pieces use owner scans; bounded pieces use a native Window over state columns.
    p::OutputRef build_global_state_frame_window(d::LogicalOperator &op, const StateFrameWindowSelection &selection,
            p::DraftPhysicalPlan &draft,const std::vector<uint32_t> &path);

    // Value frames are ordered subintervals. Reuse distributed row/peer coordinates
    // and equality lookups; only O(groups) boundary metadata is grouped, never an
    // unbounded copy of the payload for each owner.
    struct FramedValueWindowSelection {
        const d::BoundWindowExpression *window;
        std::optional<WindowCoordinateOffset> start, end;
        bool peers;
    };

    std::optional<FramedValueWindowSelection> select_global_framed_value_window(const d::LogicalOperator &op) const;

    p::OutputRef build_global_framed_value_window(d::LogicalOperator &op, const FramedValueWindowSelection &selection,
            p::DraftPhysicalPlan &draft,const std::vector<uint32_t> &path);

    const d::BoundWindowExpression *select_global_navigation_window(const d::LogicalOperator &op) const;

    // DuckDB's LeadLagIndex algorithm: number the row, shift its position, then
    // look up the value at that position through a distributed equality join.
    p::OutputRef build_global_navigation_window(d::LogicalOperator &op, const d::BoundWindowExpression &selected,
            p::DraftPhysicalPlan &draft,const std::vector<uint32_t> &path);
    native_physical::RegionBuildServices region_build_services();
    std::optional<p::OutputRef> build_range_sort(d::LogicalOperator &op, p::DraftPhysicalPlan &draft,
                                               const std::vector<uint32_t> &path, std::optional<p::OutputRef> existing_data={});
    void record_group_size(d::LogicalAggregate &aggregate, p::DraftPhysicalPlan &draft, p::OutputRef output);
    native_physical::AggregateBuildContext aggregate_build_context();
    std::optional<p::OutputRef> build_state_aggregate(d::LogicalOperator &op, p::DraftPhysicalPlan &draft,
                                                    const std::vector<uint32_t> &path, std::optional<p::OutputRef> existing_data = {}, bool preserve_state = false);
    p::OutputRef local_set_candidates(d::LogicalOperator &child, p::OutputRef parent,
            p::DraftPhysicalPlan &draft, const std::vector<uint32_t> &path);
    static void validate_slice_bound(uint64_t limit, uint64_t offset);
    p::OutputRef build_distributed_topn(d::LogicalOperator &op, p::DraftPhysicalPlan &draft,
            const std::vector<uint32_t> &path);
    p::OutputRef build_distributed_limit(d::LogicalOperator &op, p::DraftPhysicalPlan &draft,
            const std::vector<uint32_t> &path);
    p::OutputRef build(d::LogicalOperator &op, p::DraftPhysicalPlan &draft, std::vector<uint32_t> path = {});
    p::OutputRef build_node(d::LogicalOperator &op, p::DraftPhysicalPlan &draft, std::vector<uint32_t> path);
    static bool same_columns(const p::Columns &a, const p::Columns &b);
    static bool same_slots(const std::vector<p::SlotBinding> &a, const std::vector<p::SlotBinding> &b);
    void check_shared_request(const p::FragmentRequest &request) const;
    void check_union_request(const p::FragmentRequest &request) const;
    static void check_range_request(const p::FragmentRequest &request);
    p::EncodedPhysicalFragment encode(const p::FragmentRequest &request);
    p::DraftPhysicalPlan finish(const Schema *public_schema = nullptr);
};
namespace native_session_detail {
bool native_scalar_input(const duckdb::LogicalOperator &);
template<class Id> Id allocate_id(uint64_t &next) {
    native_physical::require(next && next < std::numeric_limits<uint64_t>::max(), "physical identity exhausted");
    return Id(next++);
}
} // namespace native_session_detail
} // namespace lemo
