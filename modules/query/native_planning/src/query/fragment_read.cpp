#include "lemo/plan/projection_transfer.hpp"
#include "lemo/common/startup_trace.hpp"
#include "lemo/native_planning/detail/fragment_read.hpp"
#include "lemo/native_planning/distribution.hpp"
#include "lemo/native_planning/runtime.hpp"
#include "lemo/native_planning/metrics.hpp"
#include "lemo/native_planning/task.hpp"
#include "lemo/duckdb/binding_environment.hpp"
#include "lemo/duckdb/projection.hpp"
#include "lemo/plan/source_inputs.hpp"
#include "lemo/plan/capacity.hpp"
#include "../shared/fixed_source.hpp"
#include "query_internal.hpp"
#include "cte_scopes.hpp"
#include "evaluation_demand.hpp"

#include <duckdb/main/client_context.hpp>
#include <duckdb/main/connection.hpp>
#include <duckdb/main/relation.hpp>
#include <duckdb/optimizer/column_binding_replacer.hpp>
#include <duckdb/parser/statement/select_statement.hpp>
#include <duckdb/planner/binder.hpp>
#include <duckdb/planner/operator/logical_empty_result.hpp>
#include <duckdb/planner/planner.hpp>
#include <algorithm>
#include <set>
#include <stdexcept>

namespace lemo {
namespace {
namespace d = duckdb;
namespace p = physical;

void require(bool condition, const char *reason) {
    if (!condition) throw std::invalid_argument(std::string("fragment read: ") + reason);
}

// Materialized CTEs still bind their definition and readers as a unit.
bool shared_filter(const Expression &expression) {
    if (!expression) return false;
    switch (expression->kind) {
    case ExpressionKind::Column:
    case ExpressionKind::Integer:
    case ExpressionKind::Null:
    case ExpressionKind::BooleanLiteral:
    case ExpressionKind::TextLiteral:
    case ExpressionKind::DecimalLiteral:
    case ExpressionKind::DateLiteral:
    case ExpressionKind::DoubleLiteral:
        return expression->children.empty();
    case ExpressionKind::Compare:
    case ExpressionKind::And:
    case ExpressionKind::Or:
    case ExpressionKind::IsNull:
    case ExpressionKind::IsNotNull:
        return std::all_of(expression->children.begin(), expression->children.end(), shared_filter);
    default:
        return false;
    }
}

bool supported_block(const NativeQueryBlock &block, bool owner) {
    return block.kind == NativeQueryKind::Select && block.is_cte_definition() == owner && !block.recursive &&
        !block.project_set && block.windows.empty() && !block.distinct && block.distinct_on.empty() &&
        block.grouping_sets.empty() && block.order.empty() && !block.has_slice && !block.with_ties &&
        block.subqueries.empty();
}

// Join expressions refer to block-local input ordinals. Their scan ports
// come from the corresponding Existing inputs, even after child reordering.
bool direct_column(const NativeQueryBlock &block, const Expression &value) {
    if (!value || value->kind != ExpressionKind::Column || !value->relation_id ||
        value->relation_id > block.inputs.size() || !value->children.empty()) return false;
    const auto &schema = block.inputs[value->relation_id - 1].schema;
    return std::any_of(schema.begin(), schema.end(), [&](const auto &field) {
        return field.id == value->column_id && field.name == value->name &&
            field.type == value->type && field.nullable == value->nullable;
    });
}

bool fixed_group(const NativeQueryBlock &block, bool shared_reader = false) {
    const LogicalType bigint{LogicalTypeId::BigInt};
    const LogicalType total{LogicalTypeId::Decimal, 38, 0};
    // Column references use the block-local input ordinal, not the global source port.
    const auto column = [&](const Expression &value) {
        return direct_column(block, value) && value->type == bigint;
    };
    if (block.filter && (!shared_reader || !shared_filter(block.filter))) return false;
    if (block.groups.size() != 1 || !column(block.groups.front()) ||
        block.aggregates.empty()) return false;
    for (const auto &aggregate : block.aggregates) {
        if (aggregate.distinct || aggregate.filter) return false;
        if (aggregate.function == "count_star" && aggregate.arguments.empty() && aggregate.type == bigint) continue;
        if (aggregate.function != "sum" || aggregate.type != total || aggregate.arguments.size() != 1 ||
            !column(aggregate.arguments.front())) return false;
    }
    const auto &group = block.groups.front();
    for (size_t i = 0; i < block.projections.size(); ++i) {
        const auto &value = block.projections[i].expression;
        const auto &field = block.output_schema.at(i);
        if (!value || field.type != value->type || field.nullable != value->nullable) return false;
        if (column(value) && value->relation_id == group->relation_id && value->column_id == group->column_id) continue;
        if (value->kind != ExpressionKind::Scalar || value->name != "__lemo_native_aggregate" ||
            !value->children.empty() || value->integer <= 0 ||
            static_cast<size_t>(value->integer) > block.aggregates.size()) return false;
        const auto &aggregate = block.aggregates[value->integer - 1];
        if (value->type != aggregate.type || value->nullable != (aggregate.function == "sum")) return false;
    }
    return true;
}

bool fixed_join(const NativeQueryBlock &block, bool shared_reader = false) {
    if (block.inputs.size() != 2 || block.joins.size() != 3 || !block.join_root || block.filter) return false;
    for (const auto &input : block.inputs)
        if (input.kind != NativeQueryInputKind::Existing || input.sample || input.lateral ||
            (!shared_reader && !input.source)) return false;
    if (!shared_reader && block.inputs[0].source == block.inputs[1].source) return false;
    const auto &join = block.joins.at(block.join_root - 1);
    const auto &equal = join.condition;
    if (join.kind != NativeJoinKind::Inner || !join.left || !join.right || !equal ||
        equal->kind != ExpressionKind::Compare || equal->name != "=" || equal->children.size() != 2) return false;
    const auto &a = equal->children[0], &b = equal->children[1];
    if (!direct_column(block, a) || !direct_column(block, b) || a->relation_id == b->relation_id ||
        a->type != LogicalType{LogicalTypeId::BigInt} || a->type != b->type) return false;
    if (shared_reader && (a->column_id != b->column_id || block.aggregation)) return false;
    if (block.aggregation) return fixed_group(block);
    if (!block.groups.empty() || !block.aggregates.empty()) return false;
    for (size_t i = 0; i < block.projections.size(); ++i) {
        const auto &value = block.projections[i].expression;
        const auto &field = block.output_schema.at(i);
        if (!direct_column(block, value) || field.type != value->type || field.nullable != value->nullable) return false;
    }
    return true;
}

// Only explicit references to one materialized definition can share a writer.
// A common table name or two coincidentally equal scan plans are insufficient.
bool fixed_shared_read(const NativeQuery &query) {
    const auto &blocks = query.native_blocks;
    const auto &owner = blocks.front();
    const auto &root = blocks.back();
    if (owner.parent && owner.parent != query.native_root) return false;
    for (size_t i = 0; i < owner.projections.size(); ++i) {
        const auto &value = owner.projections[i].expression;
        if (!direct_column(owner, value) || (value->nullable && !owner.output_schema.at(i).nullable)) return false;
    }
    const auto reference = [&](const NativeQueryInput &input) {
        return input.kind == NativeQueryInputKind::Existing && !input.source && input.query == 1 &&
            !input.sample && !input.lateral && input.schema == owner.output_schema;
    };
    if (blocks.size() == 2)
        return supported_block(root, false) && !root.having && fixed_join(root, true) &&
            std::all_of(root.inputs.begin(), root.inputs.end(), reference);
    if (blocks.size() != 4 || root.kind != NativeQueryKind::UnionAll || root.recursive ||
        root.is_cte_definition() || !root.order.empty() || root.has_slice || root.with_ties ||
        !((root.left == 2 && root.right == 3) || (root.left == 3 && root.right == 2))) return false;
    for (auto id : {root.left, root.right}) {
        const auto &branch = blocks.at(id - 1);
        if (!supported_block(branch, false) || branch.inputs.size() != 1 || !reference(branch.inputs.front()) ||
            branch.joins.size() != 1 || branch.joins.front().condition || !branch.aggregation || branch.having ||
            !fixed_group(branch, true)) return false;
        // UNION ALL aligns by position. Either input can make a slot nullable.
        for (size_t i = 0; i < branch.output_schema.size(); ++i)
            if (branch.output_schema[i].nullable && !root.output_schema.at(i).nullable) return false;
    }
    return blocks[1].groups.front()->column_id == blocks[2].groups.front()->column_id;
}

void check_block(const NativeQueryBlock &block, bool owner = false) {
    require(supported_block(block, owner), "expected projection, filter or ordinary aggregation");
}

void check_shared_read(const NativeQuery &query) {
    const auto &blocks = query.native_blocks;
    const auto &owner = blocks.front();
    const auto &root = blocks.back();
    require(owner.inputs.size() == 1 && !owner.aggregation && (!owner.parent || owner.parent == query.native_root),
        "expected one shared row-local projection");
    const auto check_reference = [](const NativeQueryInput &input) {
        require(input.query == 1 && !input.sample && !input.lateral, "expected two reads of the same CTE");
    };
    if (blocks.size() == 2) {
        check_block(root);
        require(root.inputs.size() == 2 && root.joins.at(root.join_root - 1).kind == NativeJoinKind::Inner,
            "expected a shared inner join");
        for (const auto &input : root.inputs) check_reference(input);
        return;
    }
    require(blocks.size() == 4 && root.kind == NativeQueryKind::UnionAll && !root.recursive &&
        !root.is_cte_definition() && root.order.empty() && !root.has_slice &&
        ((root.left == 2 && root.right == 3) || (root.left == 3 && root.right == 2)),
        "expected two shared UNION ALL branches");
    const bool grouped = blocks.at(root.left - 1).aggregation;
    for (auto id : {root.left, root.right}) {
        const auto &branch = blocks.at(id - 1);
        check_block(branch);
        require(branch.inputs.size() == 1 && branch.aggregation == grouped && (!grouped || !branch.groups.empty()),
            "expected two row-local readers or two grouped readers");
        check_reference(branch.inputs.front());
    }
}

bool check_read(const NativeQuery &query, uint32_t buckets) {
    require(query.relational && !query.native_blocks.empty() &&
        query.native_root == query.native_blocks.size(), "expected an executable read");
    const auto &block = query.native_blocks.front();
    check_block(block, block.materialized);
    require((block.inputs.size() == 1 || block.inputs.size() == 2) &&
        query.relational->relations.size() == block.inputs.size(), "expected fixed inputs");
    if (block.materialized) {
        check_shared_read(query);
    } else if (query.native_blocks.size() != 1) {
        const auto &outer = query.native_blocks.back();
        check_block(outer);
        require(query.native_blocks.size() == 2 && block.inputs.size() == 2 && !block.aggregation &&
            outer.aggregation && !outer.groups.empty() && outer.inputs.size() == 1 &&
            outer.inputs.front().query == 1 && !outer.inputs.front().sample &&
            outer.inputs.front().schema == block.output_schema, "expected grouped read of a join");
    }
    std::set<uint32_t> ports;
    for (const auto &input : block.inputs)
        require(input.source && !input.sample && ports.insert(input.source).second, "expected distinct fixed ports");
    if (ports.size() == 2) {
        const auto &join = block.joins.at(block.join_root - 1);
        require(join.kind == NativeJoinKind::Inner && join.left && join.right, "expected an inner join");
    }
    require(buckets && fits_plan_partition_limit(buckets), "invalid shuffle bucket count");
    return ports.size() == 1 && query.native_blocks.size() == 1 && !block.aggregation && !block.materialized;
}

using native_query_detail::fragment::OptimizedRead;
using native_query_detail::fragment::Distribution;
using native_query_detail::fragment::Sharing;

enum class ProjectionOrigin { BoundPlan, TransferredPlan, TypedRequest };

struct ProjectionRequest {
    const TableDefinition &table;
    const LogicalSchema &output;
    ProjectionOrigin origin = ProjectionOrigin::BoundPlan;
    std::vector<size_t> *references = nullptr;
    const TableDefinition *right = nullptr;
    // Borrowed for the synchronous Binder copy only.
    const DuckDBProjection *before_copy = nullptr;
    bool shared_join_granted = false;
};

std::optional<DuckDBProjection> inspect_projection(d::LogicalOperator &root, const ProjectionRequest &request) {
    const auto width = request.table.schema.size();
    return request.right ? inspect_duckdb_join(root, width, request.right->schema.size())
                         : inspect_duckdb_projection(root, width);
}

// Keep dialect-specific calls out of binding. The ordinary submission
// preserves the cast inserted for e.g. BIGINT_column = 5. Only admit that
// exact literal shape here and recheck the implementation on the bound LP.
bool needs_compatibility_filter(const Expression &value) {
    if (!value) return false;
    if (value->kind == ExpressionKind::Scalar) return true;
    if (value->kind == ExpressionKind::Cast) {
        if (!value->name.empty() || value->type != LogicalType{LogicalTypeId::BigInt} ||
            value->children.size() != 1) return true;
        const auto &child = value->children.front();
        return !child || child->kind != ExpressionKind::Integer || !child->children.empty() ||
            child->type != LogicalType{LogicalTypeId::Integer};
    }
    return std::any_of(value->children.begin(), value->children.end(), needs_compatibility_filter);
}

bool admits_projection(const DuckDBProjection &projection, const ProjectionRequest &request) {
    using Predicate = DuckDBProjection::Predicate;
    const auto &table = request.table;
    const auto &output = request.output;
    // Other literal conversions can be synthesized by the typed request
    // builder. Never extend that exception to a supplied bound plan.
    const bool typed_literal = request.origin == ProjectionOrigin::TypedRequest &&
        projection.scalar_literals && projection.predicate == Predicate::ConstantCast;
    if (!table.snapshot || (!projection.supports_bound_filter() && !typed_literal)) return false;
    const auto *right = request.right;
    const LogicalType bigint{LogicalTypeId::BigInt};
    if (projection.shared_join()) {
        const auto [lhs, rhs] = *projection.join_keys;
        if (right || request.origin == ProjectionOrigin::TypedRequest ||
            (request.origin == ProjectionOrigin::TransferredPlan && !request.shared_join_granted) || projection.grouped() ||
            lhs != rhs || table.schema.at(lhs).type != bigint) return false;
    } else if (bool(projection.join_keys) != bool(right)) return false;
    if (right) {
        const auto [lhs, rhs] = *projection.join_keys;
        if (request.origin != ProjectionOrigin::TransferredPlan || !right->snapshot ||
            table.schema.at(lhs).type != bigint || right->schema.at(rhs).type != bigint) return false;
    }
    require(output.size() == projection.width(), "projection width mismatch");
    if (projection.grouped()) {
        if (request.origin == ProjectionOrigin::TypedRequest) return false;
        // Include hidden keys and arguments on either side of the join.
        for (const auto ordinal : projection.columns) {
            const auto &field = right && ordinal >= table.schema.size() ?
                right->schema.at(ordinal - table.schema.size()) : table.schema.at(ordinal);
            if (field.type != bigint) return false;
        }
    }
    for (size_t i = 0; i < output.size(); ++i) {
        const auto [type, nullable] = projection.output_type(i, table.schema, right ? &right->schema : nullptr);
        require(output[i].type == type, "projection type mismatch");
        if (!output[i].nullable && nullable) return false;
        if ((projection.join_keys || projection.grouped()) && output[i].nullable != nullable) return false;
        if (projection.grouped() && output[i].id != i + 1) return false;
    }
    // DuckDB rewrites table indexes during a deep copy. The underlying
    // scan positions, grouping and public output roles must not change.
    if (const auto *before = request.before_copy) {
        if (before->shared != projection.shared ||
            before->join_keys != projection.join_keys || before->columns != projection.columns ||
            before->group_outputs != projection.group_outputs || before->filters.size() != projection.filters.size() ||
            before->filter_columns != projection.filter_columns) return false;
    }
    // Recompute the proof from the receiver's tree before optimization.
    const bool needs_proof = request.origin == ProjectionOrigin::TransferredPlan || !table.parquet_read_schema.empty();
    return !needs_proof || projection.proves_required_outputs(output);
}

std::optional<OptimizedRead> try_optimize_bound_read(d::Planner &planner,
        std::string environment, std::optional<ProjectionRequest> projection) {
    OptimizedRead read;
    if (projection) {
        auto shape = inspect_projection(*planner.plan, *projection);
        if (!shape || !admits_projection(*shape, *projection)) return std::nullopt;
        if (projection->references) {
            // Match visit_native_block_expressions, even if optimization
            // folds away the predicate or eliminates the scan entirely.
            auto &refs = *projection->references;
            // Join and group statistics need routing columns before filters.
            if (shape->grouped() || shape->join_keys) {
                refs = std::move(shape->columns);
                refs.insert(refs.end(), shape->filter_columns.begin(), shape->filter_columns.end());
            } else {
                refs = std::move(shape->filter_columns);
                refs.insert(refs.end(), shape->columns.begin(), shape->columns.end());
            }
        }
    }
    planner.Optimize();
    planner.plan->ResolveOperatorTypes();
    read.logical.binding_environment = std::move(environment);
    read.logical.root = std::move(planner.plan);
    read.logical.types = std::move(planner.types);
    read.logical.names = std::move(planner.names);
    read.binder = std::move(planner.binder);
    return read;
}

std::optional<OptimizedRead> optimize(d::Connection &connection, d::unique_ptr<d::QueryNode> node,
        std::optional<ProjectionRequest> projection = {}) {
    std::optional<OptimizedRead> read;
    const auto environment = capture_native_binding_environment(connection);
    auto statement = d::make_uniq<d::SelectStatement>();
    statement->node = std::move(node);
    connection.context->RunFunctionInTransaction([&] {
        d::Planner planner(*connection.context);
        planner.CreatePlan(std::move(statement));
        require(planner.properties.bound_all_parameters && planner.plan, "unresolved query parameters");
        read = try_optimize_bound_read(planner, environment, projection);
    });
    validate_native_binding_environment(connection, environment);
    return read;
}

NativeTaskFragment encode_template(d::Connection &connection, NativeLogicalPlan &plan,
        std::vector<NativeTaskSource> sources, StorageSchema output,
        std::optional<NativeBroadcastJoin> broadcast = {}) {
    std::vector<NativeFragmentSource> inputs;
    for (const auto &source : sources) inputs.push_back(native_source_definition(source));
    validate_native_fragment_inputs(connection, plan, inputs);
    auto fragment = broadcast
        ? serialize_native_map_fragment(connection, plan, broadcast->probe_port, {broadcast->build_port})
        : serialize_native_fragment(connection, plan);
    return native_task_fragment(std::move(fragment), std::move(sources), std::move(output));
}

std::vector<PlanTask> source_tasks(const TableDefinition &table, uint32_t port,
        const p::SourceDomainSplitProvider &get_splits) {
    const auto ranges = native_query_detail::fixed_source_ranges(table, table.schema);
    const p::SourcePartitionDomain domain(ranges, table.empty_source);
    const auto splits = get_splits(domain);
    p::validate_source_domain_partitions(domain, splits);
    std::vector<PlanTask> tasks;
    tasks.reserve(splits.size());
    for (const auto &split : splits) {
        PlanTask task;
        task.id = split.id;
        p::append_fixed_source_inputs(task.inputs, task.input_ports, domain, split, table.parquet_read_schema, port);
        task.output_ports.emplace_back();
        tasks.push_back(std::move(task));
    }
    return tasks;
}

PlanStage writer(d::Connection &connection, const NativeTaskSource &source,
        uint32_t stage_id, std::vector<PlanTask> tasks) {
    PlanStage stage;
    stage.id = stage_id;
    auto read = optimize(connection, connection.TableFunction(native_source_function(source.port))->GetQueryNode());
    stage.native_fragment = encode_template(connection, read.value().logical, {source}, source.schema);
    require(stage.native_fragment->partitioning.scope == NativePartitionScope::RowLocal,
        "exchange producer is not row-local");
    stage.tasks = std::move(tasks);
    return stage;
}

std::vector<uint32_t> hash_keys(const NativePartitionContract &contract, uint32_t port) {
    std::vector<uint32_t> keys;
    for (const auto &key : contract.keys)
        if (key.port == port) keys.push_back(key.field);
    require(!keys.empty(), "missing hash key for source");
    return keys;
}

void hash_output(PlanStage &stage, const NativePartitionContract &contract, uint32_t port, uint32_t buckets) {
    const auto keys = hash_keys(contract, port);
    stage.exchanges.emplace_back(stage.id + 1, 0, ExchangeKind::Hash, buckets, 0, keys);
    for (auto &task : stage.tasks) task.output_ports.front() = {0, OutputLayout::Hash, buckets, 0, 0, keys};
}

// The Shuffle domain is sorted by task ID. Keep the split provider's order
// for scheduling and compute the anchor once per full-domain producer.
uint32_t first_map_id(const PlanStage &producer) {
    require(!producer.tasks.empty(), "missing map domain");
    return std::min_element(producer.tasks.begin(), producer.tasks.end(),
        [](const auto &left, const auto &right) { return left.id < right.id; })->id;
}

// One input slot describes a full mapper interval, including empty blocks.
void read_bucket(PlanTask &task, const PlanStage &producer, uint32_t anchor, uint32_t port,
        PartitionReadKind kind, uint32_t bucket) {
    const auto &exchange = producer.exchanges.front();
    const auto slot = static_cast<uint32_t>(task.inputs.size());
    PlanInput input;
    input.producer = ProducerPartition{producer.id, anchor, bucket, exchange.port};
    input.shuffle = SharedShuffleRead{0, static_cast<uint32_t>(producer.tasks.size()), bucket + 1};
    task.inputs.push_back(std::move(input));
    task.input_ports.push_back({port, {slot}, kind, exchange.id});
}

void append_complete(PlanTask &task, PlanTask other) {
    auto &port = other.input_ports.front();
    for (auto &index : port.inputs) index += static_cast<uint32_t>(task.inputs.size());
    for (auto &input : other.inputs) task.inputs.push_back(std::move(input));
    task.input_ports.push_back(std::move(port));
}

// Follow only row-local wrappers. The proof checks the actual join equality
// and group bindings through projections, not the original query block shape.
d::LogicalOperator *group_boundary(d::LogicalOperator &root, bool reuse_join_distribution) {
    using O = d::LogicalOperatorType;
    auto *op = &root;
    while ((op->type == O::LOGICAL_PROJECTION || op->type == O::LOGICAL_FILTER) && op->children.size() == 1)
        op = op->children.front().get();
    if (op->type != O::LOGICAL_AGGREGATE_AND_GROUP_BY || op->children.size() != 1) return nullptr;
    if (reuse_join_distribution && native_partitioned_group_key(*op, 1)) return nullptr;
    const auto demand = native_distribution_requirements(*op, 1).front().children.front();
    require(demand.kind == NativeDistributionKind::Hash && demand.key_field,
        "join aggregate requires a routable grouping key");
    return op;
}

uint32_t free_port(const std::vector<NativeTaskSource> &sources, uint32_t reserved = 0) {
    uint32_t port = 1;
    while (port == reserved || std::any_of(sources.begin(), sources.end(),
            [&](const auto &source) { return source.port == port; })) ++port;
    return port;
}

NativeLogicalPlan producer_plan(d::unique_ptr<d::LogicalOperator> root, const StorageSchema &schema,
        const std::string &environment) {
    NativeLogicalPlan producer;
    producer.binding_environment = environment;
    producer.types = root->types;
    producer.root = std::move(root);
    for (const auto &field : schema) producer.names.emplace_back(field.name);
    return producer;
}

// Bind a fresh proxy in the original table-index namespace. Only references
// to this occurrence change, even if several ports read the same output.
d::unique_ptr<d::LogicalOperator> replace_input(d::Connection &connection, OptimizedRead &read,
        d::unique_ptr<d::LogicalOperator> &child, const NativeTaskSource &source, d::ColumnBindingReplacer &replacer) {
    register_native_fragment_source(connection, native_source_definition(source));
    auto scan = connection.TableFunction(native_source_function(source.port))->GetQueryNode();
    d::unique_ptr<d::LogicalOperator> previous;
    connection.context->RunFunctionInTransaction([&] {
        auto binder = d::Binder::CreateBinder(*connection.context, read.binder.get());
        auto bound = binder->Bind(*scan);
        bound.plan->ResolveOperatorTypes();
        require(bound.plan->types.size() == child->types.size(), "exchange input width changed");
        for (size_t i = 0; i < child->types.size(); ++i)
            require(bound.plan->types[i].EqualsIncludingCollation(child->types[i]), "exchange input type changed");
        replacer.AddReplacements(child->GetColumnBindings(), bound.plan->GetColumnBindings());
        previous = std::move(child);
        child = std::move(bound.plan);
    });
    return previous;
}

NativeLogicalPlan detach_input(d::Connection &connection, OptimizedRead &read,
        d::LogicalOperator &aggregate, const NativeTaskSource &source) {
    d::ColumnBindingReplacer replacer;
    auto previous = replace_input(connection, read, aggregate.children.front(), source, replacer);
    replacer.VisitOperatorBindings(aggregate);
    read.logical.root->ResolveOperatorTypes();
    return producer_plan(std::move(previous), source.schema, read.logical.binding_environment);
}

// The owner, not matching source names or equal expression trees, proves
// that both reads refer to one evaluation. Preserve every read occurrence.
PlanStage detach_shared(d::Connection &connection, OptimizedRead &read, std::vector<NativeTaskSource> &sources,
        std::vector<PlanTask> tasks) {
    namespace scope = native_query_detail::grouping_cte_scope_detail;
    auto &root = read.logical.root;
    require(root->type == d::LogicalOperatorType::LOGICAL_MATERIALIZED_CTE && root->children.size() == 2,
        "missing optimized materialized CTE owner");
    const auto &owner = root->Cast<d::LogicalMaterializedCTE>();
    const auto index = owner.table_index.index;
    require(owner.correlated_columns.empty() && !owner.filter_dependency &&
        scope::business_producer(*root->children[0], {}), "unsupported shared CTE producer");
    const auto demands = native_query_detail::evaluation_demands(*root);
    const auto demand = demands.shared.find(index);
    require(demand != demands.shared.end() && demand->second.kind == native_query_detail::DemandKind::Complete &&
        !demand->second.may_skip && demands.closures.empty(), "shared CTE requires complete consumption");
    std::vector<scope::Path> paths;
    scope::read_paths(*root->children[1], index, {}, paths);
    require(paths.size() == 2, "expected two optimized CTE references");

    auto definition = std::move(root);
    root = std::move(definition->children[1]);
    const auto schema = native_intermediate_schema(definition->children[0]->types);
    auto producer = producer_plan(std::move(definition->children[0]), schema, read.logical.binding_environment);
    PlanStage stage;
    stage.native_fragment = encode_template(connection, producer, sources, schema);
    require(stage.native_fragment->partitioning.scope == NativePartitionScope::RowLocal,
        "shared producer requires independent source partitions");
    stage.tasks = std::move(tasks);

    const auto reserved = sources.front().port;
    sources.clear();
    d::ColumnBindingReplacer replacer;
    for (const auto &path : paths) {
        auto &slot = *scope::at(root, path);
        const auto &ref = slot->Cast<d::LogicalCTERef>();
        require(!ref.is_recurring && !ref.correlated_columns && ref.children.empty(), "unsupported shared CTE read");
        sources.push_back({free_port(sources, reserved), "shared_cte", schema});
        replace_input(connection, read, slot, sources.back(), replacer);
    }
    replacer.VisitOperator(*root);
    root->ResolveOperatorTypes();
    return stage;
}

// Both references consume the same source partition in the same task.
// The existing region codec restores one local CTE owner and two readers.
PlanStage local_union(PlanStage producer, NativeTaskFragment consumer) {
    const auto inputs = producer.native_fragment->sources;
    const auto port = inputs.front().port;
    NativeTaskRegion region;
    region.nodes.push_back({1, std::move(*producer.native_fragment), {{port, 0, port, {}}}, true});
    NativeExecutionRegionNode branches;
    branches.identity = 2;
    for (const auto &reader : consumer.sources) branches.inputs.push_back({reader.port, 1, 0, {}});
    branches.fragment = std::move(consumer);
    region.nodes.push_back(std::move(branches));
    region.outputs = {{0, 2}};
    producer.native_fragment = make_native_region_base(std::move(region), inputs)->fragment();
    return producer;
}

// Multiple grouped consumers may independently read the same full Hash
// domain. A later consumer cannot change a writer's existing routing.
PlanStage grouped_reader(PlanStage &producer, NativeTaskFragment fragment, uint32_t buckets) {
    PlanStage group;
    group.native_fragment = std::move(fragment);
    const auto &contract = group.native_fragment->partitioning;
    require(contract.scope == NativePartitionScope::HashAggregate && group.native_fragment->sources.size() == 1,
        "missing downstream grouping proof");
    const auto port = group.native_fragment->sources.front().port;
    if (producer.exchanges.empty()) {
        hash_output(producer, contract, port, buckets);
    } else {
        const auto &edge = producer.exchanges.front();
        require(producer.exchanges.size() == 1 && edge.kind == ExchangeKind::Hash && edge.buckets == buckets &&
            edge.key_fields == hash_keys(contract, port), "shared grouped readers need compatible hash keys");
    }
    const auto anchor = first_map_id(producer);
    for (uint32_t bucket = 0; bucket < buckets; ++bucket) {
        PlanTask task;
        task.id = bucket;
        task.output_ports.emplace_back();
        read_bucket(task, producer, anchor, port, PartitionReadKind::Shuffle, bucket);
        group.tasks.push_back(std::move(task));
    }
    return group;
}

ExecutionPlan finish_plan(ExecutionPlan plan, PlanStage result) {
    result.id = static_cast<uint32_t>(plan.stages.size());
    plan.stages.push_back(std::move(result));
    plan.result_stage = plan.stages.back().id;
    plan.partition_count = static_cast<uint32_t>(plan.stages.back().tasks.size());
    for (auto &stage : plan.stages)
        stage.shuffle_reads = analyze_physical_shuffle_reads(plan, stage).groups;
    return plan;
}

// Keep the original UNION ALL and both aggregate subtrees. The CTE reads
// were rebound in depth-first order, so each unary branch owns one proxy.
PlanStage grouped_union(d::Connection &connection, OptimizedRead &read, ExecutionPlan &plan,
        PlanStage producer, const std::vector<NativeTaskSource> &sources, StorageSchema output, uint32_t buckets) {
    using K = d::LogicalOperatorType;
    auto *node = read.logical.root.get();
    while (node->type == K::LOGICAL_PROJECTION && node->children.size() == 1) node = node->children.front().get();
    require(node->type == K::LOGICAL_UNION && node->Cast<d::LogicalSetOperation>().setop_all &&
        node->children.size() == 2 && sources.size() == 2, "expected two optimized UNION ALL branches");
    const auto fixed_port = producer.native_fragment->sources.front().port;
    auto used = sources;
    std::vector<NativeTaskSource> inputs;
    plan.stages.push_back(std::move(producer));
    d::ColumnBindingReplacer replacer;
    for (size_t i = 0; i < node->children.size(); ++i) {
        auto &child = node->children[i];
        require(native_query_detail::grouping_cte_scope_detail::business_producer(*child, {}),
            "grouped branch cannot be materialized independently");
        NativeTaskSource source{free_port(used, fixed_port), "group_result", native_intermediate_schema(child->types)};
        used.push_back(source);
        auto branch = producer_plan(replace_input(connection, read, child, source, replacer),
            source.schema, read.logical.binding_environment);
        auto fragment = encode_template(connection, branch, {sources[i]}, source.schema);
        auto group = grouped_reader(plan.stages.front(), std::move(fragment), buckets);
        group.id = static_cast<uint32_t>(plan.stages.size());
        plan.stages.push_back(std::move(group));
        inputs.push_back(std::move(source));
    }
    replacer.VisitOperator(*read.logical.root);
    read.logical.root->ResolveOperatorTypes();
    PlanStage result;
    result.native_fragment = encode_template(connection, read.logical, inputs, std::move(output));
    require(result.native_fragment->partitioning.scope == NativePartitionScope::UnionLocal,
        "missing partition-local UNION ALL proof");
    for (uint32_t bucket = 0; bucket < buckets; ++bucket) {
        PlanTask task;
        task.id = bucket;
        for (uint32_t i = 0; i < inputs.size(); ++i) {
            const auto &parent = plan.stages.at(i + 1);
            task.inputs.push_back({{}, ProducerPartition{parent.id, bucket, 0, 0}});
            task.input_ports.push_back({inputs[i].port, {i}, PartitionReadKind::Narrow, 0});
        }
        task.output_ports.emplace_back();
        result.tasks.push_back(std::move(task));
    }
    return result;
}

// The optimized tree owns computation. Task expansion can only see bound
// ports, fixed storage facts, the result schema and distribution choices.
ExecutionPlan expand_fragment_read(d::Connection &connection, OptimizedRead &read,
        std::vector<NativeTaskSource> sources, const TableCatalog &fixed, StorageSchema output,
        const Distribution &distribution, const p::SourceDomainSplitProvider &get_splits,
        const NativePlanningCancellation &cancellation) {
    const auto &[shuffle_buckets, strategy, broadcast, sharing, reuse_hash_partitioning] = distribution;
    ExecutionPlan plan;
    std::vector<std::vector<PlanTask>> splits;
    std::set<std::string> seen;
    for (const auto &source : sources) {
        const auto &table = fixed.at(source.identity);
        if (table.snapshot && seen.insert(source.identity).second) plan.snapshots.push_back(*table.snapshot);
        splits.push_back(source_tasks(table, source.port, get_splits));
        cancellation.check();
    }
    PlanStage result;

    const bool complete = std::all_of(splits.begin(), splits.end(), [](const auto &tasks) { return tasks.size() == 1; });
    const bool shared = sharing != Sharing::None && (!complete || strategy == JoinStrategy::Shuffle);
    const auto reserved = shared ? sources.front().port : 0;
    std::optional<PlanStage> producer_stage;
    if (shared) producer_stage = detach_shared(connection, read, sources, std::move(splits.front()));
    std::optional<NativeTaskFragment> group;
    const bool distributed_join = sources.size() == 2 && (!shared || sharing == Sharing::Join) &&
        (!complete || strategy != JoinStrategy::Auto);
    // Broadcast probe splits have no inherited Hash guarantee. Match
    // EnsureRequirements for computed Hash properties over multiple buckets.
    const bool reuse_join_distribution = !broadcast && (shuffle_buckets == 1 || reuse_hash_partitioning);
    auto *boundary = distributed_join ? group_boundary(*read.logical.root, reuse_join_distribution) : nullptr;
    if (shared && sharing == Sharing::GroupedUnion) {
        result = grouped_union(connection, read, plan, std::move(*producer_stage), sources, std::move(output),
            shuffle_buckets);
        return finish_plan(std::move(plan), std::move(result));
    }
    if (boundary) {
        const NativeTaskSource source{free_port(sources, reserved), "join_result",
            native_intermediate_schema(boundary->children.front()->types)};
        auto producer = detach_input(connection, read, *boundary, source);
        result.native_fragment = encode_template(connection, producer, sources, source.schema, broadcast);
        group = encode_template(connection, read.logical, {source}, std::move(output));
    } else {
        result.native_fragment = encode_template(connection, read.logical, sources, std::move(output), broadcast);
    }
    const auto &contract = result.native_fragment->partitioning;
    if (shared && sharing == Sharing::Union) {
        require(contract.scope == NativePartitionScope::UnionLocal, "missing partition-local UNION ALL proof");
        result = local_union(std::move(*producer_stage), std::move(*result.native_fragment));
    } else if (broadcast) {
        const size_t build = sources.front().port == broadcast->build_port ? 0 : 1;
        auto stage = writer(connection, sources[build], 0, std::move(splits[build]));
        stage.exchanges.emplace_back(1, 0, ExchangeKind::Broadcast, 1, 0);
        result.tasks = std::move(splits[1 - build]);
        const auto anchor = first_map_id(stage);
        for (auto &task : result.tasks)
            read_bucket(task, stage, anchor, broadcast->build_port, PartitionReadKind::Broadcast, 0);
        plan.stages.push_back(std::move(stage));
    } else if (strategy == JoinStrategy::Auto &&
            (complete || (sources.size() == 1 && contract.scope == NativePartitionScope::RowLocal))) {
        result.tasks = std::move(splits.front());
        if (sources.size() == 2) append_complete(result.tasks.front(), std::move(splits.back().front()));
    } else {
        require(sources.size() == 1 ? contract.scope == NativePartitionScope::HashAggregate :
            contract.scope == NativePartitionScope::HashJoin || contract.scope == NativePartitionScope::HashJoinAggregate,
            "multiple source tasks require a distribution proof");
        if (shared) {
            require(hash_keys(contract, sources[0].port) == hash_keys(contract, sources[1].port),
                "shared CTE join needs compatible hash keys");
            hash_output(*producer_stage, contract, sources.front().port, shuffle_buckets);
            plan.stages.push_back(std::move(*producer_stage));
        } else {
            for (uint32_t i = 0; i < sources.size(); ++i) {
                auto stage = writer(connection, sources[i], i, std::move(splits[i]));
                hash_output(stage, contract, sources[i].port, shuffle_buckets);
                plan.stages.push_back(std::move(stage));
            }
        }
        std::vector<uint32_t> anchors;
        for (const auto &producer : plan.stages) anchors.push_back(first_map_id(producer));
        for (uint32_t bucket = 0; bucket < shuffle_buckets; ++bucket) {
            PlanTask task;
            task.id = bucket;
            task.output_ports.emplace_back();
            for (size_t i = 0; i < sources.size(); ++i) {
                const auto index = shared ? 0 : i;
                read_bucket(task, plan.stages.at(index), anchors.at(index), sources[i].port,
                    PartitionReadKind::Shuffle, bucket);
            }
            result.tasks.push_back(std::move(task));
        }
    }
    if (group) {
        result.id = static_cast<uint32_t>(plan.stages.size());
        plan.stages.push_back(std::move(result));
        result = grouped_reader(plan.stages.back(), std::move(*group), shuffle_buckets);
    }
    return finish_plan(std::move(plan), std::move(result));
}

std::optional<ExecutionPlan> build_fragment_read(FragmentReadProof *job, const native_query_detail::CheckedRead &checked,
        const TableCatalog &fixed, NativePlanningRuntime &runtime, uint32_t shuffle_buckets, JoinStrategy strategy,
        const p::SourceDomainSplitProvider &get_splits, std::optional<TaskMetricsBinding> output_rows,
        const NativePlanningCancellation &cancellation, bool reuse_hash_partitioning, bool row_local) {
    const auto &query = checked.query();
    const auto &block = query.native_blocks.front();
    const auto &root_block = query.native_blocks.back();
    StartupTrace timing("master", "fragment.compile_read");
    d::Connection connection(runtime.database());
    auto subscription = cancellation.subscribe(connection);
    configure_native_query_dialect(connection, query);
    auto sources = native_query_detail::bind_sources(connection, query, fixed);
    auto sharing = Sharing::None;
    if (block.materialized) {
        if (root_block.kind == NativeQueryKind::Select) sharing = Sharing::Join;
        else sharing = query.native_blocks.at(root_block.left - 1).aggregation ? Sharing::GroupedUnion : Sharing::Union;
    }
    require(strategy == JoinStrategy::Auto || (sharing == Sharing::Join && strategy == JoinStrategy::Shuffle) ||
        (sources.size() == 2 && (strategy == JoinStrategy::Shuffle || strategy == JoinStrategy::BroadcastRight)),
        "invalid join strategy");
    std::optional<NativeBroadcastJoin> broadcast;
    if (strategy == JoinStrategy::BroadcastRight) {
        const auto &join = block.joins.at(block.join_root - 1);
        const auto port = [&](uint32_t child) {
            return block.inputs.at(block.joins.at(child - 1).source - 1).source;
        };
        broadcast = NativeBroadcastJoin{port(join.right), port(join.left)};
    }

    // Split callbacks may reuse the original request. Freeze the output now.
    const auto output = root_block.output_schema;
    cancellation.check();
    std::optional<ProjectionRequest> projection;
    if (job && row_local)
        projection.emplace(ProjectionRequest{fixed.at(sources.front().identity), output, ProjectionOrigin::TypedRequest});
    auto read = optimize(connection, native_query_detail::build_query(connection, query), projection);
    cancellation.check();
    if (!read) return std::nullopt;
    return native_query_detail::fragment::try_expand(connection, *read, std::move(sources), fixed, output,
        {shuffle_buckets, strategy, broadcast, sharing, reuse_hash_partitioning}, get_splits, cancellation,
        row_local, job, std::move(output_rows));
}
} // namespace

std::optional<ExecutionPlan> native_query_detail::fragment::try_expand(d::Connection &connection,
        OptimizedRead &read, std::vector<NativeTaskSource> sources, const TableCatalog &fixed,
        const LogicalSchema &output, const Distribution &distribution, const p::SourceDomainSplitProvider &get_splits,
        const NativePlanningCancellation &cancellation, bool row_local, FragmentReadProof *job,
        std::optional<TaskMetricsBinding> output_rows) {
    require(read.logical.root && read.binder && !sources.empty(), "incomplete optimized read");
    require(distribution.buckets && fits_plan_partition_limit(distribution.buckets), "invalid shuffle bucket count");
    // DuckDB can prove a filter unsatisfiable, including from column
    // statistics. A scan Job cannot claim a port that no longer exists.
    using Operator = d::LogicalOperatorType;
    const auto underlying = [](const d::LogicalOperator *op) {
        while ((op->type == Operator::LOGICAL_PROJECTION || op->type == Operator::LOGICAL_FILTER) &&
               op->children.size() == 1)
            op = op->children.front().get();
        return op;
    };
    const auto *root = underlying(read.logical.root.get());
    // DuckDB keeps an aggregate above EMPTY_RESULT since a global aggregate
    // can emit a row. The admitted bound grouping has exactly one nonempty
    // grouping set, even when its key is hidden from the SELECT list.
    if (job && job->group_ordinal && root->type == Operator::LOGICAL_AGGREGATE_AND_GROUP_BY &&
        root->children.size() == 1) {
        const auto *child = underlying(root->children.front().get());
        if (child->type == Operator::LOGICAL_EMPTY_RESULT && child->children.empty()) {
            read.logical.root = d::make_uniq<d::LogicalEmptyResult>(std::move(read.logical.root));
            read.logical.root->ResolveOperatorTypes();
            root = read.logical.root.get();
        }
    }
    if (root->type == Operator::LOGICAL_EMPTY_RESULT && root->children.empty()) {
        if (!job || (!row_local && !job->group_ordinal && !job->join_keys) || output_rows) return std::nullopt;
        require(sources.size() == (job->join_keys ? 2u : 1u) && distribution.sharing == Sharing::None &&
            (job->join_keys || (distribution.strategy == JoinStrategy::Auto && !distribution.broadcast)),
            "invalid empty projection");
        // Eliminating the scans skips splitting, not validation or leases.
        ExecutionPlan plan;
        for (const auto &source : sources) {
            cancellation.check();
            const auto &table = fixed.at(source.identity);
            require(table.snapshot.has_value(), "empty projection requires a fixed snapshot");
            (void)fixed_source_ranges(table, table.schema);
            plan.snapshots.push_back(*table.snapshot);
        }
        cancellation.check();
        PlanStage result;
        result.native_fragment = encode_template(connection, read.logical, {}, scalar_storage_schema(output));
        auto graph = finish_plan(std::move(plan), std::move(result));
        job->eliminated_scans = std::move(sources);
        return graph;
    }

    if (output_rows) {
        require(row_local, "output metric requires a row-local projection");
        read.logical.root = d::make_uniq<LogicalMetricsFilter>(std::move(*output_rows), std::move(read.logical.root));
    }
    return expand_fragment_read(connection, read, std::move(sources), fixed, scalar_storage_schema(output),
        distribution, get_splits, cancellation);
}

std::unique_ptr<BoundProjectionRead> BoundProjectionRead::try_capture(d::LogicalOperator &root,
        const std::string &environment, const DuckDBProjection &projection, const BoundRelation &source,
        const LogicalSchema &output, const TableCatalog &fixed) {
    const auto &table = native_query_detail::require_fixed_native_source(source, fixed);
    if (!admits_projection(projection, {table, output})) return {};
    return std::unique_ptr<BoundProjectionRead>(new BoundProjectionRead(root, source, output, environment));
}

BoundProjectionRead::BoundProjectionRead(const VerifiedProjection &input)
    : source_(input.source()), plan_(input), transferred_(true), shared_join_allowed_(input.shared_join_allowed()) {
    if (input.right()) right_ = *input.right();
}

BoundProjectionRead::BoundProjectionRead(d::LogicalOperator &root, const BoundRelation &source,
        const LogicalSchema &output, const std::string &environment)
    : source_{source.id, source.table, source.alias, TableDefinition({}, source.definition.schema)},
      plan_(root, native_source_definition({source.id, source.table, scalar_storage_schema(source.definition.schema)}),
          output, environment) {
    source_.definition.snapshot = source.definition.snapshot;
}

std::optional<OptimizedRead> native_query_detail::fragment::optimize_restored_projection(d::Connection &connection,
        NativeLogicalPlan &plan, const BoundProjectionRead &input, const DuckDBProjection &before_copy,
        const TableCatalog &fixed, std::vector<size_t> *references) {
    const auto origin = input.transferred() ? ProjectionOrigin::TransferredPlan : ProjectionOrigin::BoundPlan;
    const ProjectionRequest request{fixed.at(input.source().table), input.plan().output(), origin, references,
        input.right() ? &fixed.at(input.right()->table) : nullptr, &before_copy, input.shared_join_allowed()};
    std::optional<OptimizedRead> read;
    connection.context->RunFunctionInTransaction([&] {
        // Allocate every imported table index through the receiver's Binder
        // before it generates new ones. Never reparse or rebind the SELECT.
        d::Planner planner(*connection.context);
        auto local = copy_native_logical_plan(*planner.binder, plan);
        planner.plan = std::move(local.root);
        planner.names = std::move(local.names);
        planner.types = std::move(local.types);
        read = try_optimize_bound_read(planner, std::move(local.binding_environment), request);
    });
    validate_native_binding_environment(connection, plan.binding_environment);
    return read;
}

ExecutionPlan compile_bound_projection(const BoundProjectionRead &input, const ProjectionSources &sources,
        NativePlanningRuntime &runtime, uint32_t partitions, FragmentReadProof &proof,
        const p::SourceDomainSplitProvider &split, const NativePlanningCancellation &cancellation,
        std::vector<size_t> *references, JoinStrategy strategy, bool reuse_hash_partitioning, bool allow_shared_join) {
    proof = {};
    cancellation.check();
    require(partitions && fits_plan_partition_limit(partitions), "invalid projection partition count");
    d::Connection connection(runtime.database());
    auto subscription = cancellation.subscribe(connection);
    const auto &relation = input.source();
    const auto &output = input.plan().output();
    const auto *pin = std::get_if<ProjectionPin>(&sources);
    // Both local capture and authenticated transfer own identity and schema
    // only. Recover the actual grouping key before exposing scan estimates.
    const auto proxy = native_source_definition({relation.id, relation.table,
        scalar_storage_schema(relation.definition.schema)});
    register_native_fragment_source(connection, proxy);
    const auto *right = input.right();
    std::optional<NativeFragmentSource> other;
    if (right) {
        other = native_source_definition({right->id, right->table, scalar_storage_schema(right->definition.schema)});
        register_native_fragment_source(connection, *other);
    }
    auto restored = input.plan().restore(connection, proxy, output, other ? &*other : nullptr);
    cancellation.check();
    const auto origin = input.transferred() ? ProjectionOrigin::TransferredPlan : ProjectionOrigin::BoundPlan;
    const ProjectionRequest request{relation.definition, output, origin, nullptr,
        right ? &right->definition : nullptr, nullptr, input.shared_join_allowed()};
    const auto shape = inspect_projection(*restored.root, request);
    require(shape && admits_projection(*shape, request), "invalid bound projection signature");
    if (shape->shared_join())
        require(allow_shared_join && strategy != JoinStrategy::BroadcastRight, "shared join no longer admissible");
    FragmentReadProof candidate;
    candidate.filtered = !shape->filters.empty();
    candidate.shared = shape->shared;
    candidate.join_keys = shape->join_keys;
    std::optional<size_t> routing_key, right_key, left_group, right_group;
    if (candidate.join_keys) {
        routing_key = candidate.join_keys->first;
        right_key = candidate.join_keys->second;
    }
    if (shape->grouped()) {
        const auto group = shape->columns.front();
        candidate.group_ordinal = static_cast<uint32_t>(group);
        const auto width = relation.definition.schema.size();
        if (!right) routing_key = group;
        else if (group < width) left_group = group;
        else right_group = group - width;
    }
    // No DuckDB transaction or registration lock spans metadata I/O.
    const auto &fixed = pin ? (*pin)(*restored.root, *shape) :
        std::get<std::reference_wrapper<const TableCatalog>>(sources).get();
    cancellation.check();
    // Recheck the entire bound identity and install receiver statistics
    // on the same port before the Binder copies the tree for optimization.
    std::vector<NativeTaskSource> scans;
    scans.push_back(native_query_detail::bind_fixed_source(connection, relation, fixed, false, {}, routing_key, left_group));
    if (right) scans.push_back(native_query_detail::bind_fixed_source(connection, *right, fixed, false, {}, right_key, right_group));
    auto read = native_query_detail::fragment::optimize_restored_projection(
        connection, restored, input, *shape, fixed, references);
    cancellation.check();
    require(read.has_value(), "restored projection no longer meets the accepted contract");
    native_query_detail::fragment::Distribution distribution{partitions};
    if (candidate.shared) {
        distribution.sharing = candidate.join_keys ? Sharing::Join : Sharing::GroupedUnion;
        if (candidate.join_keys) distribution.strategy = strategy;
    }
    if (right) {
        distribution.strategy = strategy;
        distribution.reuse_hash_partitioning = reuse_hash_partitioning;
        if (strategy == JoinStrategy::BroadcastRight)
            distribution.broadcast = NativeBroadcastJoin{right->id, relation.id};
    }
    auto plan = native_query_detail::fragment::try_expand(connection, *read, std::move(scans), fixed, output,
        distribution, split, cancellation, !candidate.join_keys && !candidate.group_ordinal, &candidate);
    cancellation.check();
    require(plan.has_value(), "restored projection lost its fragment");
    PlanValidationReuse reuse;
    validate_plan_reusing(*plan, {}, candidate.validation, reuse);
    proof = std::move(candidate);
    return std::move(*plan);
}

static bool has_fragment_inputs(const NativeQuery &query, const TableCatalog &fixed) {
    if (!query.relational || query.native_blocks.empty() ||
        query.native_root != query.native_blocks.size()) return false;
    const auto &relations = query.relational->relations;
    const auto &block = query.native_blocks.front();
    if (!block.materialized && query.native_blocks.size() != 1) return false;
    if (relations.size() == 2) {
        if (relations[0].table == relations[1].table || !supported_block(block, false) ||
            block.having || !fixed_join(block)) return false;
        const auto &left = native_query_detail::require_fixed_native_source(relations[0], fixed);
        const auto &right = native_query_detail::require_fixed_native_source(relations[1], fixed);
        return left.snapshot && right.snapshot && left.snapshot->table_id != right.snapshot->table_id;
    }
    if (relations.size() != 1) return false;
    const auto &relation = relations.front();
    const auto &table = native_query_detail::require_fixed_native_source(relation, fixed);
    if (!table.snapshot || !supported_block(block, block.materialized) || block.having || block.inputs.size() != 1 ||
        !relation.id || block.inputs.front().kind != NativeQueryInputKind::Existing ||
        block.inputs.front().source != relation.id || block.inputs.front().sample || block.inputs.front().lateral ||
        block.joins.size() != 1 || block.joins.front().condition) return false;
    if (block.aggregation) return !block.materialized && fixed_group(block);
    if (!block.aggregates.empty() || !block.groups.empty()) return false;
    if (block.materialized) return (!block.filter || shared_filter(block.filter)) && fixed_shared_read(query);
    // The wire carries a per-reference nullable flag that DuckDB does not.
    // Preserve this check until the transport no longer has that field.
    for (const auto &projection : block.projections) {
        const auto &value = projection.expression;
        if (value->kind == ExpressionKind::Column && !direct_column(block, value)) return false;
    }
    return true;
}

ExecutionPlan compile_fragment_read(const NativeQuery &query, const TableCatalog &fixed,
        NativePlanningRuntime &runtime, uint32_t shuffle_buckets, JoinStrategy strategy) {
    const native_query_detail::CheckedRead checked(query);
    const bool row_local = check_read(query, shuffle_buckets);
    auto plan = build_fragment_read(nullptr, checked, fixed, runtime, shuffle_buckets, strategy,
        physical::fixed_source_domain_partitions, {}, {}, true, row_local);
    require(plan.has_value(), "optimized empty result has no fragment source");
    validate_plan(*plan);
    return std::move(*plan);
}

std::optional<ExecutionPlan> try_compile_fragment_read(const NativeQuery &query, const TableCatalog &fixed,
        NativePlanningRuntime &runtime, uint32_t shuffle_buckets,
        FragmentReadProof &proof, const physical::SourceDomainSplitProvider &split,
        std::optional<TaskMetricsBinding> output_rows, const NativePlanningCancellation &cancellation,
        JoinStrategy strategy, bool reuse_hash_partitioning) {
    // Reset before validation too, including when the constructor throws.
    proof = {};
    auto read = native_query_detail::fragment::TypedRead::admit(native_query_detail::CheckedRead(query),
        fixed, shuffle_buckets, cancellation);
    if (!read) {
        require(strategy == JoinStrategy::Auto, "invalid join strategy");
        return std::nullopt;
    }
    return read->compile(runtime, proof, split, std::move(output_rows), cancellation, strategy, reuse_hash_partitioning);
}

namespace native_query_detail::fragment {
std::optional<TypedRead> TypedRead::candidate(CheckedRead read, const TableCatalog &fixed, uint32_t buckets,
        const NativePlanningCancellation &cancellation) {
    if (!has_fragment_inputs(read.query(), fixed)) return std::nullopt;
    return admit(read, fixed, buckets, cancellation);
}

std::optional<TypedRead> TypedRead::admit(CheckedRead read, const TableCatalog &fixed, uint32_t buckets,
        const NativePlanningCancellation &cancellation) {
    const auto &query = read.query();
    const bool local = check_read(query, buckets);
    const auto &block = query.native_blocks.front();
    if (local && (needs_compatibility_filter(block.filter) ||
            std::any_of(block.projections.begin(), block.projections.end(), [](const auto &item) {
                return item.expression->kind != ExpressionKind::Column;
            }))) {
        cancellation.check();
        check_fixed_source(query.relational->relations.front(), fixed);
        cancellation.check();
        return std::nullopt;
    }
    return TypedRead(read, fixed, buckets, local);
}

std::optional<ExecutionPlan> TypedRead::compile(NativePlanningRuntime &runtime, FragmentReadProof &proof,
        const physical::SourceDomainSplitProvider &split, std::optional<TaskMetricsBinding> output_rows,
        const NativePlanningCancellation &cancellation, JoinStrategy strategy, bool reuse_hash_partitioning) const {
    FragmentReadProof candidate;
    auto plan = build_fragment_read(&candidate, read_, fixed_, runtime, buckets_, strategy, split,
        std::move(output_rows), cancellation, reuse_hash_partitioning, row_local_);
    cancellation.check();
    if (!plan) return std::nullopt;
    PlanValidationReuse reuse;
    validate_plan_reusing(*plan, {}, candidate.validation, reuse);
    proof = std::move(candidate);
    return plan;
}
} // namespace native_query_detail::fragment
} // namespace lemo
