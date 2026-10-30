#include "cspark/native_planning/physical.hpp"
#include "cspark/native_planning/optimizer.hpp"
#include "cspark/native_planning/task.hpp"
#include "cspark/native_planning/distribution.hpp"
#include "query_internal.hpp"
#include <duckdb/main/client_context.hpp>
#include <duckdb/main/config.hpp>
#include <duckdb/main/relation.hpp>
#include <duckdb/optimizer/column_binding_replacer.hpp>
#include <duckdb/parser/statement/logical_plan_statement.hpp>
#include <duckdb/parser/statement/select_statement.hpp>
#include <duckdb/planner/binder.hpp>
#include <duckdb/planner/planner.hpp>
#include <duckdb/planner/expression/bound_columnref_expression.hpp>
#include <duckdb/planner/operator/logical_get.hpp>
#include <duckdb/planner/operator/logical_projection.hpp>
#include <duckdb/planner/operator/logical_comparison_join.hpp>
#include <duckdb/planner/operator/logical_aggregate.hpp>
#include <duckdb/planner/operator/logical_order.hpp>
#include <duckdb/planner/operator/logical_limit.hpp>
#include <duckdb/planner/operator/logical_top_n.hpp>
#include <duckdb/planner/expression/bound_constant_expression.hpp>
#include <duckdb/planner/expression/bound_aggregate_expression.hpp>
#include <algorithm>
#include <atomic>
#include <limits>
#include <mutex>

namespace cspark {
namespace {
namespace d = duckdb;
namespace p = physical;
void require(bool condition, const std::string &message) {
    if (!condition) throw p::InvalidPhysicalPlan(message);
}
[[noreturn]] void unavailable(const std::string &message) {
    throw p::PhysicalCapabilityUnavailable("native physical session: " + message);
}
uint64_t compilation_identity() {
    static std::atomic<uint64_t> next{1};
    auto value = next.load();
    for (;;) {
        if (value == std::numeric_limits<uint64_t>::max())
            throw std::overflow_error("physical compilation identity exhausted");
        if (next.compare_exchange_weak(value, value + 1)) return value;
    }
}
template <class Id> Id allocate_id(uint64_t &next) {
    require(next && next < std::numeric_limits<uint64_t>::max(), "physical identity exhausted");
    return Id(next++);
}
NativePlanningOptions binding_options(const PhysicalBuildOptions &options) {
    NativePlanningOptions result;
    result.optimizer = options.optimizer;
    result.source_layout = options.source_layout;
    result.join_strategy = JoinStrategy::Shuffle;
    // No source partitioner, Join selector or Stage policy belongs to W02.
    return result;
}
std::vector<DataType> public_types(const d::vector<d::LogicalType> &types) {
    if (types.empty()) return {};
    const auto schema = native_intermediate_schema(types);
    std::vector<DataType> result;
    for (const auto &field : schema) result.push_back(field.type);
    return result;
}
p::ComparisonSemantics comparison(const d::LogicalType &type) {
    p::ComparisonSemantics result;
    result.domain = "duckdb-v2.0.0:" + type.ToString();
    if (type.id() == d::LogicalTypeId::VARCHAR) result.collation = d::StringType::GetCollation(type);
    result.nans_equal = type.id() == d::LogicalTypeId::FLOAT || type.id() == d::LogicalTypeId::DOUBLE;
    return result;
}
const p::PhysicalColumn &bound_column(const d::vector<d::ColumnBinding> &bindings,
        d::ColumnBinding binding, const p::Columns &columns) {
    require(bindings.size() == columns.size(), "native/physical binding width mismatch");
    for (size_t i = 0; i < bindings.size(); ++i) if (bindings[i] == binding) return columns[i];
    throw p::InvalidPhysicalPlan("native column reference is outside its declared input");
}
NativeLogicalPlan native_plan(d::unique_ptr<d::LogicalOperator> root, const p::Columns &columns) {
    require(bool(root), "missing region logical plan");
    // Copy deserializes the operator tree; derived output types must be
    // resolved before checking or saving the region signature.
    root->ResolveOperatorTypes();
    require(root->types.size() == columns.size(), "region output width mismatch");
    NativeLogicalPlan result;
    result.types = root->types;
    for (size_t i = 0; i < columns.size(); ++i)
        result.names.emplace_back(columns[i].name.empty() ? "__physical_" + std::to_string(i) : columns[i].name);
    result.root = std::move(root);
    return result;
}
} // namespace

struct NativePlanningSession::Impl {
    struct Region {
        NativeRegionInfo info;
        NativeLogicalPlan plan;
    };
    p::PlanIdentity identity{p::PlanId(compilation_identity()), 0};
    p::SessionId session{compilation_identity()};
    // Destruction order: regions/logical plan, connection, then database.
    std::unique_ptr<d::DuckDB> database;
    std::unique_ptr<d::Connection> connection;
    NativeLogicalPlan logical;
    std::map<p::RegionId, Region> regions;
    std::map<uint32_t, NativeTaskSource> proxies;
    std::map<uint32_t, TableDefinition> fixed_sources;
    std::vector<NativePhysicalSource> source_bindings;
    uint64_t next_region = 1, next_node = 1, next_dataset = 1, next_value = 1, next_source = 1;
    uint32_t next_proxy = 1;
    mutable std::mutex copy_mutex;
    uint32_t buckets = 2;
    std::map<p::OutputRef, p::SortKeys> semantic_order;

    explicit Impl(const PhysicalBuildOptions &options) : buckets(options.buckets) {
        require(buckets > 0 && buckets <= 4096, "invalid physical build bucket count");
        d::DBConfig config;
        config.SetOptionByName(d::Identifier("enable_external_access"), d::Value::BOOLEAN(false));
        config.SetOptionByName(d::Identifier("autoload_known_extensions"), d::Value::BOOLEAN(false));
        config.SetOptionByName(d::Identifier("autoinstall_known_extensions"), d::Value::BOOLEAN(false));
        apply_native_optimizer_options(config, options.optimizer, false);
        database = std::make_unique<d::DuckDB>(nullptr, &config);
        connection = std::make_unique<d::Connection>(*database);
    }
    void import_source(const NativeTaskSource &source, const TableDefinition &fixed) {
        require(source.port && proxies.emplace(source.port, source).second, "duplicate native source port");
        fixed_sources.emplace(source.port, fixed);
        require(source.port < std::numeric_limits<uint32_t>::max(), "native source port exhausted");
        next_proxy = std::max(next_proxy, source.port + 1);
    }
    p::RegionRef region_id() { return {session, allocate_id<p::RegionId>(next_region)}; }
    p::PhysicalOutput output(p::Columns columns) {
        return {0, allocate_id<p::DatasetId>(next_dataset), std::move(columns)};
    }
    NativeLogicalPlan copy(const NativeLogicalPlan &plan) const {
        require(bool(plan.root), "missing native logical plan");
        NativeLogicalPlan result;
        connection->context->RunFunctionInTransaction([&] {
            result.root = plan.root->Copy(*connection->context);
            result.root->ResolveOperatorTypes();
        });
        result.names = plan.names;
        result.types = plan.types;
        return result;
    }
    const Region &get(p::RegionRef ref) const {
        require(ref.session == session && bool(ref.region), "RegionRef belongs to a different native session");
        const auto found = regions.find(ref.region);
        require(found != regions.end(), "unknown native RegionId");
        return found->second;
    }
    void remember(NativeRegionInfo info, NativeLogicalPlan plan,
                  const d::vector<d::ColumnBinding> &logical_bindings) {
        const auto &columns = info.outputs.front().columns;
        const auto bindings = plan.root->GetColumnBindings();
        require(bindings.size() == columns.size() && logical_bindings.size() == columns.size(),
            "native region output binding dimensions");
        for (size_t i = 0; i < columns.size(); ++i) {
            const p::PhysicalValueRef value{{info.node, info.outputs.front().port},
                static_cast<uint32_t>(i), columns[i].value};
            info.bindings.push_back({info.ref, value, bindings[i], logical_bindings[i],
                NativeBindingDirection::Output, info.outputs.front().port, static_cast<uint32_t>(i)});
        }
        const auto id = info.ref.region;
        require(regions.emplace(id, Region{std::move(info), std::move(plan)}).second, "duplicate native region");
    }
    p::OutputRef source(d::LogicalOperator &op, p::DraftPhysicalPlan &draft,
                        const std::vector<uint32_t> &path) {
        auto &get = op.Cast<d::LogicalGet>();
        if (!get.children.empty() || get.dynamic_filters || get.table_filters.HasFilters())
            unavailable("scan-dependent/dynamic-filter source regions are not connected");
        const auto actual = native_fragment_sources(op);
        require(actual.size() == 1, "Source region must have exactly one registered source proxy");
        const auto port = actual.front().port;
        const auto found = proxies.find(port);
        require(found != proxies.end(), "logical Get references an undeclared source proxy");
        const auto &definition = found->second;
        const auto &fixed = fixed_sources.at(port);
        const auto bindings = op.GetColumnBindings();
        const auto types = public_types(op.types);
        require(types.size() == bindings.size(), "Source native output dimensions");
        p::Columns columns;
        std::vector<uint32_t> positions;
        for (size_t i = 0; i < bindings.size(); ++i) {
            const auto &index = get.GetColumnIndex(bindings[i]);
            if (!index.HasPrimaryIndex() || index.IsVirtualColumn() || index.HasChildren())
                unavailable("virtual/nested source columns are not connected");
            const auto position = index.GetPrimaryIndex();
            require(position < definition.schema.size(), "native source column outside fixed schema");
            const auto &field = definition.schema[position];
            require(types[i] == field.type, "native source output type differs from fixed schema");
            auto value = allocate_id<p::ValueId>(next_value);
            for (size_t previous = 0; previous < i; ++previous)
                if (bindings[previous] == bindings[i]) { value = columns[previous].value; break; }
            columns.push_back({value, field.name, field.type, field.nullable,
                p::ValueRole::Business, comparison(op.types[i])});
            positions.push_back(static_cast<uint32_t>(position));
        }
        const auto id = allocate_id<p::NodeId>(next_node);
        const auto source_id = allocate_id<p::SourceId>(next_source);
        const auto ref = region_id();
        p::NodeDescription description{id, {}, {output(columns)}, {ref}, {{}, "native fixed-source occurrence"}};
        p::FixedSource binding;
        binding.id = source_id;
        binding.identity = definition.identity;
        binding.snapshot = fixed.snapshot;
        binding.columns = columns;
        binding.empty = fixed.empty_source;
        for (const auto &file : fixed.files) binding.ranges.push_back({file.string(), {}});
        for (const auto &uri : fixed.object_uris) binding.ranges.push_back({uri, {}});
        draft.add_source(std::move(binding));
        draft.add_node(std::make_unique<p::SourceNode>(description, p::SourceSpec{source_id}));
        source_bindings.push_back({source_id, definition, std::move(positions)});
        NativeLogicalPlan body;
        connection->context->RunFunctionInTransaction([&] {
            body = native_plan(op.Copy(*connection->context), columns);
        });
        NativeRegionInfo info{ref, id, op.GetName(), path, description.outputs, {}, {}};
        remember(std::move(info), std::move(body), bindings);
        return {id, 0};
    }
    void cut_region(d::LogicalOperator &op, const p::NodeDescription &description,
                    const std::vector<uint32_t> &path) {
        const auto ref = description.regions.front();
        NativeRegionInfo info{ref, description.id, op.GetName(), path, description.outputs, {}, {}};
        for (size_t side = 0; side < description.inputs.size(); ++side) {
            const auto &input = description.inputs[side];
            require(!input.columns.empty(), "zero-width region input is not connected");
            require(next_proxy && next_proxy < std::numeric_limits<uint32_t>::max(), "native region port exhausted");
            NativeFragmentSource proxy; proxy.port = next_proxy++;
            proxy.identity = "physical-region-input-" + std::to_string(session.value) + "-" + std::to_string(proxy.port);
            for (size_t i = 0; i < input.columns.size(); ++i) {
                proxy.names.push_back("__physical_input_" + std::to_string(i));
                proxy.types.push_back(op.children.at(side)->types.at(i));
            }
            register_native_fragment_source(*connection, proxy);
            info.inputs.push_back({input.port, input.producer, std::move(proxy)});
        }
        // Relation construction binds its columns and locks ClientContext.
        // Build parsed proxies before entering the transaction's context lock.
        d::vector<d::unique_ptr<d::QueryNode>> proxy_queries;
        for (const auto &input : info.inputs)
            proxy_queries.push_back(connection->TableFunction(native_source_function(input.proxy.port))->GetQueryNode());
        NativeLogicalPlan body;
        connection->context->RunFunctionInTransaction([&] {
            auto binder = d::Binder::CreateBinder(*connection->context);
            d::LogicalPlanStatement statement(op.Copy(*connection->context));
            auto bound = binder->Bind(static_cast<d::SQLStatement &>(statement));
            auto copied = std::move(bound.plan);
            require(copied && copied->children.size() == description.inputs.size(), "native region input arity");
            for (size_t side = 0; side < description.inputs.size(); ++side) {
                const auto &input = description.inputs[side];
                const auto before = copied->children[side]->GetColumnBindings();
                const auto logical_bindings = op.children[side]->GetColumnBindings();
                auto &query = proxy_queries[side];
                auto child_binder = d::Binder::CreateBinder(*connection->context, binder.get());
                auto child = child_binder->Bind(*query); child.plan->ResolveOperatorTypes();
                const auto bindings = child.plan->GetColumnBindings();
                require(before.size() == bindings.size() && bindings.size() == input.columns.size(),
                    "native region boundary binding dimensions");
                d::BindingReplacementGraph replacements;
                for (size_t i = 0; i < before.size(); ++i) {
                    bool repeated = false;
                    for (size_t j = 0; j < i; ++j) repeated |= before[j] == before[i];
                    if (!repeated) replacements.Add(before[i], bindings[i]);
                    info.bindings.push_back({ref, {input.producer, static_cast<uint32_t>(i), input.columns[i].value},
                        bindings[i], logical_bindings[i], NativeBindingDirection::Input, input.port, static_cast<uint32_t>(i)});
                }
                copied->children[side] = std::move(child.plan);
                d::ColumnBindingRewrite::ApplyToChild(copied, side, before, replacements);
            }
            copied->ResolveOperatorTypes();
            d::Planner::VerifyPlan(*connection->context, copied);
            require(copied->types == op.types, "native region cut changed output types");
            body = native_plan(std::move(copied), description.outputs.front().columns);
        });
        remember(std::move(info), std::move(body), op.GetColumnBindings());
    }
    p::NodeDescription describe(d::LogicalOperator &op, const std::vector<p::OutputRef> &parents,
                                p::Columns columns, p::DraftPhysicalPlan &draft) {
        p::NodeDescription description;
        description.id = allocate_id<p::NodeId>(next_node);
        description.outputs = {output(std::move(columns))}; description.regions = {region_id()};
        description.logical.reason = "native " + op.GetName();
        for (size_t side = 0; side < parents.size(); ++side) {
            p::InputPort input; input.port = static_cast<uint32_t>(side); input.producer = parents[side];
            input.columns = draft.plan().output(parents[side]).columns;
            for (size_t i = 0; i < input.columns.size(); ++i)
                input.bindings.push_back({static_cast<uint32_t>(i), static_cast<uint32_t>(i), input.columns[i].value});
            description.inputs.push_back(std::move(input));
        }
        return description;
    }
    p::PhysicalValueRef value_ref(const d::Expression &expression, d::LogicalOperator &child,
                                 p::OutputRef parent, const p::DraftPhysicalPlan &draft) {
        if (expression.GetExpressionClass() != d::ExpressionClass::BOUND_COLUMN_REF)
            unavailable("physical key requires a materialized direct column");
        const auto &ref = expression.Cast<d::BoundColumnRefExpression>();
        if (ref.Depth()) unavailable("correlated physical key");
        const auto bindings = child.GetColumnBindings();
        const auto &columns = draft.plan().output(parent).columns;
        for (size_t i = 0; i < bindings.size(); ++i) if (bindings[i] == ref.Binding())
            return {parent, static_cast<uint32_t>(i), columns.at(i).value};
        throw p::InvalidPhysicalPlan("key outside native child domain");
    }
    p::Columns inherited_columns(d::LogicalOperator &op, const std::vector<p::OutputRef> &parents,
                                 const p::DraftPhysicalPlan &draft) {
        p::Columns columns;
        for (auto binding : op.GetColumnBindings()) {
            const p::PhysicalColumn *found = nullptr;
            for (size_t side = 0; side < parents.size(); ++side) {
                const auto bindings = op.children[side]->GetColumnBindings();
                const auto &source = draft.plan().output(parents[side]).columns;
                for (size_t i = 0; i < bindings.size(); ++i)
                    if (bindings[i] == binding) { require(!found, "ambiguous native output binding"); found = &source.at(i); break; }
            }
            require(found != nullptr, "native output is not inherited"); columns.push_back(*found);
        }
        return columns;
    }
    p::HashContract hash(const p::PhysicalColumn &column) {
        return {"v2.0.0", "duckdb_hash", "unsigned_hash_modulo", {column.type}, {column.comparison}};
    }
    p::SortKeys remap_order(p::SortKeys keys, p::OutputRef target, const p::Columns &columns) {
        for (auto &key : keys) {
            auto found = std::find_if(columns.begin(), columns.end(), [&](const p::PhysicalColumn &column) {
                return column.value == key.value.value;
            });
            if (found == columns.end()) unavailable("hidden order key must be retained through the physical boundary");
            key.value = {target, static_cast<uint32_t>(found - columns.begin()), key.value.value};
        }
        return keys;
    }
    p::OutputRef relational(d::LogicalOperator &op, const std::vector<p::OutputRef> &parents,
                            p::DraftPhysicalPlan &draft, const std::vector<uint32_t> &path) {
        const auto type = op.type;
        p::Columns columns;
        p::AggregateSpec aggregate_spec;
        if (type == d::LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY) {
            auto &aggregate = op.Cast<d::LogicalAggregate>();
            if (!aggregate.grouping_functions.empty() || aggregate.grouping_sets.size() > 1)
                unavailable("grouping sets are not connected");
            if (!aggregate.grouping_sets.empty()) {
                const auto &set = aggregate.grouping_sets.front();
                if (set.size() != aggregate.groups.size()) unavailable("partial grouping set");
                for (size_t i = 0; i < aggregate.groups.size(); ++i)
                    if (!set.count(d::ProjectionIndex(i))) unavailable("nonordinary grouping set");
            }
            for (auto &group : aggregate.groups) {
                auto key = value_ref(*group, *op.children.front(), parents.front(), draft);
                aggregate_spec.groups.push_back(key);
                columns.push_back(draft.plan().output(key.output).columns[key.ordinal]);
            }
            const auto types = public_types(op.types);
            for (size_t i = 0; i < aggregate.expressions.size(); ++i) {
                auto &expression = *aggregate.expressions[i];
                if (expression.GetExpressionClass() != d::ExpressionClass::BOUND_AGGREGATE)
                    unavailable("aggregate expression class");
                const auto name = expression.Cast<d::BoundAggregateExpression>().Function().GetName().GetIdentifierName();
                const auto ordinal = columns.size();
                columns.push_back({allocate_id<p::ValueId>(next_value), "__aggregate_" + std::to_string(i),
                    types.at(ordinal), name != "count" && name != "count_star", p::ValueRole::Business, comparison(op.types[ordinal])});
            }
            aggregate_spec.buckets = buckets;
            if (!aggregate_spec.groups.empty()) {
                const auto &key = aggregate_spec.groups.front();
                const auto &native_type = op.children.front()->types[key.ordinal];
                if (!native_join_hash_type(native_type, true)) unavailable("group hash type");
                aggregate_spec.hash = hash(draft.plan().output(key.output).columns[key.ordinal]);
            }
        } else columns = inherited_columns(op, parents, draft);
        auto description = describe(op, parents, std::move(columns), draft);
        const auto ref = description.regions.front(); const p::OutputRef result{description.id, 0};
        p::SortKeys order;
        p::PhysicalNodePtr node;
        if (type == d::LogicalOperatorType::LOGICAL_COMPARISON_JOIN) {
            auto &join = op.Cast<d::LogicalComparisonJoin>();
            if (join.join_type != d::JoinType::INNER) unavailable("only Inner Hash Join is connected");
            p::JoinSpec spec; spec.type = p::JoinType::Inner; spec.predicate = ref; spec.buckets = buckets;
            for (auto &condition : join.conditions) {
                if (!condition.IsComparison() || condition.GetComparisonType() != d::ExpressionType::COMPARE_EQUAL) continue;
                const auto &lhs = condition.GetLHS();
                const auto &rhs = condition.GetRHS();
                if (lhs.GetExpressionClass() != d::ExpressionClass::BOUND_COLUMN_REF ||
                    rhs.GetExpressionClass() != d::ExpressionClass::BOUND_COLUMN_REF ||
                    lhs.GetReturnType() != rhs.GetReturnType() ||
                    !native_join_hash_type(lhs.GetReturnType(), true)) continue;
                auto left = value_ref(lhs, *op.children[0], parents[0], draft);
                auto right = value_ref(rhs, *op.children[1], parents[1], draft);
                spec.keys.push_back({left, right, p::EqualityMode::Ordinary});
                spec.hash = hash(draft.plan().output(left.output).columns[left.ordinal]); break;
            }
            if (spec.keys.empty()) unavailable("Inner Join has no eligible direct equality key");
            for (auto &input : description.inputs) input.domain = p::ConsumptionDomain::CoPartitioned;
            node = std::make_unique<p::HashPartitionedJoinNode>(description, std::move(spec));
        } else if (type == d::LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY) {
            aggregate_spec.computation = ref;
            description.inputs.front().domain = aggregate_spec.groups.empty() ?
                p::ConsumptionDomain::Complete : p::ConsumptionDomain::CoPartitioned;
            node = std::make_unique<p::CompleteAggregateNode>(description, std::move(aggregate_spec));
        } else if (type == d::LogicalOperatorType::LOGICAL_ORDER_BY) {
            auto &sort = op.Cast<d::LogicalOrder>();
            for (auto &key : sort.orders) {
                if ((key.type != d::OrderType::ASCENDING && key.type != d::OrderType::DESCENDING) ||
                    (key.null_order != d::OrderByNullType::NULLS_FIRST && key.null_order != d::OrderByNullType::NULLS_LAST))
                    unavailable("unresolved ordering policy");
                auto value = value_ref(*key.expression, *op.children.front(), parents.front(), draft);
                const auto &column = draft.plan().output(value.output).columns[value.ordinal];
                order.push_back({value, key.type == d::OrderType::DESCENDING,
                    key.null_order == d::OrderByNullType::NULLS_FIRST, column.comparison});
            }
            description.inputs.front().domain = p::ConsumptionDomain::Complete;
            node = std::make_unique<p::SortNode>(description, p::OrderSpec{order, p::OrderScope::Global});
        } else if (type == d::LogicalOperatorType::LOGICAL_LIMIT) {
            auto &limit = op.Cast<d::LogicalLimit>();
            if (limit.unpruned_offset.IsValid()) unavailable("scan-pruned offset");
            p::SliceSpec spec;
            auto constant = [&](const d::BoundLimitNode &value) -> std::optional<uint64_t> {
                if (value.Type() == d::LimitNodeType::UNSET) return {};
                if (value.Type() != d::LimitNodeType::CONSTANT_VALUE) unavailable("dynamic/percentage Limit");
                return value.GetConstantValue();
            };
            spec.limit = constant(limit.limit_val); spec.offset = constant(limit.offset_val).value_or(0);
            order = semantic_order[parents.front()]; spec.required_order = order;
            description.inputs.front().domain = p::ConsumptionDomain::Complete;
            node = std::make_unique<p::LimitNode>(description, std::move(spec));
        } else unavailable("unconnected relational constructor");
        semantic_order[result] = remap_order(std::move(order), result, description.outputs.front().columns);
        cut_region(op, description, path); draft.add_node(std::move(node)); return result;
    }
    p::OutputRef local(d::LogicalOperator &op, p::OutputRef parent, p::DraftPhysicalPlan &draft,
                       const std::vector<uint32_t> &path) {
        const auto &parent_output = draft.plan().output(parent);
        const auto child_bindings = op.children.front()->GetColumnBindings();
        const auto original_bindings = op.GetColumnBindings();
        const auto types = public_types(op.types);
        require(types.size() == original_bindings.size(), "local native output dimensions");
        p::Columns columns;
        for (size_t i = 0; i < types.size(); ++i) {
            const p::PhysicalColumn *inherited = nullptr;
            if (op.type == d::LogicalOperatorType::LOGICAL_FILTER) {
                inherited = &bound_column(child_bindings, original_bindings[i], parent_output.columns);
            } else {
                require(i < op.expressions.size(), "projection output has no expression");
                const auto &expression = *op.expressions[i];
                if (expression.GetExpressionClass() == d::ExpressionClass::BOUND_COLUMN_REF) {
                    const auto &column = expression.Cast<d::BoundColumnRefExpression>();
                    if (column.Depth()) unavailable("unclosed correlated projection");
                    inherited = &bound_column(child_bindings, column.Binding(), parent_output.columns);
                }
            }
            if (inherited) {
                require(inherited->type == types[i], "direct native reference changes its type");
                columns.push_back(*inherited);
            } else {
                columns.push_back({allocate_id<p::ValueId>(next_value), "__physical_" + std::to_string(i),
                    types[i], op.expressions[i]->GetExpressionClass() != d::ExpressionClass::BOUND_CONSTANT ||
                        op.expressions[i]->Cast<d::BoundConstantExpression>().GetValue().IsNull(),
                    p::ValueRole::Business, comparison(op.types[i])});
            }
        }
        auto description = describe(op, {parent}, columns, draft);
        const auto ref = description.regions.front();
        const p::OutputRef result{description.id, 0};
        const auto step = op.type == d::LogicalOperatorType::LOGICAL_FILTER ?
            p::LocalStepKind::Filter : p::LocalStepKind::Project;
        auto node = std::make_unique<p::PartitionLocalNode>(description, p::LocalRegionSpec{{{step, ref}}});
        semantic_order[result] = remap_order(semantic_order[parent], result, columns);
        cut_region(op, description, path); draft.add_node(std::move(node));
        return result;
    }
    void normalize(d::unique_ptr<d::LogicalOperator> &op) {
        for (auto &child : op->children) normalize(child);
        if (op->type != d::LogicalOperatorType::LOGICAL_TOP_N) return;
        auto &top = op->Cast<d::LogicalTopN>();
        if (top.unpruned_offset.IsValid() || top.dynamic_filter ||
            top.limit > static_cast<uint64_t>(std::numeric_limits<int64_t>::max()) ||
            top.offset > static_cast<uint64_t>(std::numeric_limits<int64_t>::max()))
            unavailable("TopN scan pruning/dynamic filter or oversized slice");
        auto sort = d::make_uniq<d::LogicalOrder>(std::move(top.orders));
        sort->children = std::move(top.children);
        auto limit = d::make_uniq<d::LogicalLimit>(d::BoundLimitNode::ConstantValue(static_cast<int64_t>(top.limit)),
            d::BoundLimitNode::ConstantValue(static_cast<int64_t>(top.offset)));
        limit->children.push_back(std::move(sort)); op = std::move(limit); op->ResolveOperatorTypes();
    }
    p::OutputRef build(d::LogicalOperator &op, p::DraftPhysicalPlan &draft, std::vector<uint32_t> path = {}) {
        if (path.size() > 256) unavailable("native region depth limit");
        if (op.type == d::LogicalOperatorType::LOGICAL_GET) return source(op, draft, path);
        if (op.type == d::LogicalOperatorType::LOGICAL_DUMMY_SCAN || op.type == d::LogicalOperatorType::LOGICAL_EMPTY_RESULT) {
            require(op.children.empty(), "source-free leaf has children");
            p::Columns columns; const auto types = public_types(op.types);
            for (size_t i = 0; i < types.size(); ++i) columns.push_back({allocate_id<p::ValueId>(next_value),
                "__seed_" + std::to_string(i), types[i], true, p::ValueRole::Business, comparison(op.types[i])});
            auto description = describe(op, {}, std::move(columns), draft);
            const p::OutputRef result{description.id, 0};
            cut_region(op, description, path);
            if (op.type == d::LogicalOperatorType::LOGICAL_EMPTY_RESULT)
                draft.add_node(std::make_unique<p::EmptyNode>(description, p::EmptySpec{}));
            else {
                p::SingleRegionSpec spec; spec.computation = description.regions.front();
                draft.add_node(std::make_unique<p::SingleRegionNode>(description, std::move(spec)));
            }
            return result;
        }
        const bool local_op = op.type == d::LogicalOperatorType::LOGICAL_FILTER ||
            op.type == d::LogicalOperatorType::LOGICAL_PROJECTION;
        const bool unary = op.type == d::LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY ||
            op.type == d::LogicalOperatorType::LOGICAL_ORDER_BY || op.type == d::LogicalOperatorType::LOGICAL_LIMIT;
        const bool join = op.type == d::LogicalOperatorType::LOGICAL_COMPARISON_JOIN;
        if ((!local_op && !unary && !join) || op.children.size() != (join ? 2U : 1U))
            unavailable(op.GetName() + " physical constructor is not connected");
        std::vector<p::OutputRef> parents;
        for (size_t i = 0; i < op.children.size(); ++i) {
            auto child_path = path; child_path.push_back(static_cast<uint32_t>(i));
            parents.push_back(build(*op.children[i], draft, std::move(child_path)));
        }
        if (local_op) return local(op, parents.front(), draft, path);
        return relational(op, parents, draft, path);
    }
    p::EncodedPhysicalFragment encode(const p::FragmentRequest &request) {
        require(request.identity == identity && request.session == session, "fragment request belongs to another plan/session");
        require(request.node.outputs.size() == 1, "fragment request output arity differs");
        validate_schema(request.output_schema);
        const auto expected_schema = p::physical_wire_schema(request.node.outputs.front().columns);
        require(expected_schema.size() == request.output_schema.size(), "fragment output width differs");
        for (size_t i = 0; i < expected_schema.size(); ++i)
            require(expected_schema[i].id == request.output_schema[i].id && expected_schema[i].type == request.output_schema[i].type &&
                expected_schema[i].nullable == request.output_schema[i].nullable, "fragment output slot/type differs");
        p::EncodedPhysicalFragment result;
        NativeLogicalPlan body;
        if (!request.node.regions.empty()) {
            require(request.node.regions.size() == 1, "only one native region per request is connected");
            const auto &region = get(request.node.regions.front());
            require(region.info.node == request.node.id && region.info.outputs.front().dataset == request.node.outputs.front().dataset,
                "fragment request region/output identity differs");
            for (size_t i = 0; i < region.info.outputs.front().columns.size(); ++i)
                require(i < request.node.outputs.front().columns.size() &&
                    region.info.outputs.front().columns[i].value == request.node.outputs.front().columns[i].value,
                    "fragment output ValueId/slot differs from region");
            body = copy(region.plan);
            const auto actual = body.root->type;
            bool supported = false;
            switch (request.kind) {
            case p::PhysicalNodeKind::Source: supported = actual == d::LogicalOperatorType::LOGICAL_GET; break;
            case p::PhysicalNodeKind::Empty: supported = actual == d::LogicalOperatorType::LOGICAL_EMPTY_RESULT; break;
            case p::PhysicalNodeKind::SingleRegion: supported = actual == d::LogicalOperatorType::LOGICAL_DUMMY_SCAN; break;
            case p::PhysicalNodeKind::PartitionLocal: supported = actual == d::LogicalOperatorType::LOGICAL_FILTER ||
                actual == d::LogicalOperatorType::LOGICAL_PROJECTION; break;
            case p::PhysicalNodeKind::HashPartitionedJoin: supported = actual == d::LogicalOperatorType::LOGICAL_COMPARISON_JOIN; break;
            case p::PhysicalNodeKind::CompleteAggregate: supported = actual == d::LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY; break;
            case p::PhysicalNodeKind::Sort: supported = actual == d::LogicalOperatorType::LOGICAL_ORDER_BY; break;
            case p::PhysicalNodeKind::Limit: supported = actual == d::LogicalOperatorType::LOGICAL_LIMIT; break;
            default: break;
            }
            if (!supported) unavailable("selected node/region kind is not connected");
        } else if (request.kind != p::PhysicalNodeKind::Exchange &&
                   !(request.kind == p::PhysicalNodeKind::Sort && request.synthetic_order))
            unavailable("fragment request has no connected computation region");
        if (request.source) {
            require(request.kind == p::PhysicalNodeKind::Source && request.inputs.empty(), "invalid source fragment request");
            const auto found = std::find_if(source_bindings.begin(), source_bindings.end(),
                [&](const NativePhysicalSource &source) { return source.source == *request.source; });
            require(found != source_bindings.end(), "unknown physical SourceId");
            const auto native_sources = native_fragment_sources(*body.root);
            require(native_sources.size() == 1 && native_sources.front().port == found->proxy.port,
                "SourceId references another region proxy");
            result.fragment.sources = {found->proxy}; result.ports = {{0, found->proxy.port}};
        } else {
            require(request.inputs.size() == request.node.inputs.size(), "fragment input dimensions");
            std::vector<NativeTaskSource> inputs;
            for (size_t side = 0; side < request.inputs.size(); ++side) {
                const auto &input = request.inputs[side];
                require(request.node.inputs[side].port == input.port, "fragment input topology/port order differs");
                if (!request.node.regions.empty()) {
                    const auto &info = get(request.node.regions.front()).info;
                    for (size_t i = 0; i < input.columns.size(); ++i) {
                        const auto mapping = std::find_if(info.bindings.begin(), info.bindings.end(),
                            [&](const NativeValueBinding &b) { return b.direction == NativeBindingDirection::Input &&
                                b.port == input.port && b.ordinal == i; });
                        require(mapping != info.bindings.end() && mapping->value.value == input.columns[i].value,
                            "region input ValueId/slot differs from final physical boundary");
                    }
                }
                require(input.schema == p::physical_wire_schema(input.columns), "fragment input schema differs from owned columns");
                const auto declared = std::find_if(request.node.inputs.begin(), request.node.inputs.end(),
                    [&](const p::InputPort &i) { return i.port == input.port; });
                require(declared != request.node.inputs.end() && declared->producer == input.producer &&
                    declared->columns.size() == input.columns.size(), "fragment input lineage differs");
                require(next_proxy && next_proxy < std::numeric_limits<uint32_t>::max(), "fragment proxy port exhausted");
                if (next_proxy > 128) unavailable("stage proxy identity exceeds the current native wire port limit");
                NativeTaskSource source{next_proxy++, "physical-stage-input-" + std::to_string(session.value) + "-" +
                    std::to_string(input.port), input.schema};
                register_native_fragment_source(*connection, native_source_definition(source));
                result.ports.push_back({input.port, source.port}); inputs.push_back(std::move(source));
            }
            d::vector<d::unique_ptr<d::QueryNode>> proxy_queries;
            for (const auto &input : inputs)
                proxy_queries.push_back(connection->TableFunction(native_source_function(input.port))->GetQueryNode());
            connection->context->RunFunctionInTransaction([&] {
                auto binder = d::Binder::CreateBinder(*connection->context);
                if (body.root) {
                    d::LogicalPlanStatement statement(std::move(body.root));
                    auto bound = binder->Bind(static_cast<d::SQLStatement &>(statement)); body.root = std::move(bound.plan);
                    require(body.root->children.size() == inputs.size(), "fragment root child arity differs");
                }
                for (size_t side = 0; side < inputs.size(); ++side) {
                    const auto &input = request.inputs[side];
                    auto &query = proxy_queries[side];
                    auto child_binder = d::Binder::CreateBinder(*connection->context, binder.get());
                    auto bound = child_binder->Bind(*query); bound.plan->ResolveOperatorTypes();
                    const auto bindings = bound.plan->GetColumnBindings();
                    auto make_order = [&](const p::SortKeys &keys) {
                        d::vector<d::BoundOrderByNode> orders;
                        for (const auto &key : keys) {
                            require(key.value.output == input.producer && key.value.ordinal < bindings.size() &&
                                input.columns[key.value.ordinal].value == key.value.value,
                                "Sort key does not reference this input slot");
                            auto expression = d::make_uniq<d::BoundColumnRefExpression>(bound.plan->types[key.value.ordinal],
                                bindings[key.value.ordinal]);
                            orders.emplace_back(key.descending ? d::OrderType::DESCENDING : d::OrderType::ASCENDING,
                                key.nulls_first ? d::OrderByNullType::NULLS_FIRST : d::OrderByNullType::NULLS_LAST,
                                std::move(expression));
                        }
                        auto sort = d::make_uniq<d::LogicalOrder>(std::move(orders));
                        sort->children.push_back(std::move(bound.plan)); sort->ResolveOperatorTypes(); bound.plan = std::move(sort);
                    };
                    // Materialization is not an order proof. Re-establish the
                    // selected input-order contract inside the consuming region.
                    if (!input.ordering.empty()) make_order(input.ordering);
                    if (!body.root) {
                        require(inputs.size() == 1, "synthetic fragment must be unary");
                        if (request.synthetic_order) make_order(request.synthetic_order->keys);
                        body.root = std::move(bound.plan);
                    } else {
                        const auto before = body.root->children[side]->GetColumnBindings();
                        require(before.size() == bindings.size(), "fragment proxy boundary width differs");
                        d::BindingReplacementGraph replacements;
                        for (size_t i = 0; i < before.size(); ++i) {
                            bool duplicate = false;
                            for (size_t j = 0; j < i; ++j) duplicate |= before[j] == before[i];
                            if (!duplicate) replacements.Add(before[i], bindings[i]);
                        }
                        body.root->children[side] = std::move(bound.plan);
                        d::ColumnBindingRewrite::ApplyToChild(body.root, side, before, replacements);
                    }
                }
                require(bool(body.root), "missing fragment computation"); body.root->ResolveOperatorTypes();
                d::Planner::VerifyPlan(*connection->context, body.root);
            });
            result.fragment.sources = std::move(inputs);
        }
        require(bool(body.root) && body.root->types.size() == request.output_schema.size(), "encoded output width differs");
        const auto types = public_types(body.root->types);
        body.names.clear(); body.types = body.root->types;
        for (size_t i = 0; i < request.output_schema.size(); ++i) {
            require(types[i] == request.output_schema[i].type, "encoded output type differs");
            body.names.emplace_back(request.output_schema[i].name);
        }
        if (request.kind == p::PhysicalNodeKind::HashPartitionedJoin) {
            // A materialized Join region exposes its selected output slots,
            // independently of the local Join's child payload layout.
            connection->context->RunFunctionInTransaction([&] {
                const auto bindings = body.root->GetColumnBindings();
                auto &join = body.root->Cast<d::LogicalComparisonJoin>();
                join.left_projection_map.clear();
                join.right_projection_map.clear();
                body.root->ResolveOperatorTypes();
                const auto payload_bindings = body.root->GetColumnBindings();
                for (const auto &binding : bindings)
                    require(std::find(payload_bindings.begin(), payload_bindings.end(), binding) != payload_bindings.end(),
                        "Join output slot is missing from child payload");
                auto binder = d::Binder::CreateBinder(*connection->context);
                d::LogicalPlanStatement statement(std::move(body.root));
                auto bound = binder->Bind(static_cast<d::SQLStatement &>(statement));
                require(bindings.size() == body.types.size(), "Join output binding width differs");
                d::vector<d::unique_ptr<d::Expression>> expressions;
                for (size_t i = 0; i < bindings.size(); ++i)
                    expressions.push_back(d::make_uniq<d::BoundColumnRefExpression>(body.types[i], bindings[i]));
                auto projection = d::make_uniq<d::LogicalProjection>(binder->GenerateTableIndex(), std::move(expressions));
                projection->children.push_back(std::move(bound.plan));
                projection->ResolveOperatorTypes();
                body.root = std::move(projection);
                d::Planner::VerifyPlan(*connection->context, body.root);
            });
        }
        const auto fragment = serialize_native_fragment(*connection, body);
        result.fragment = native_task_fragment(fragment, std::move(result.fragment.sources), request.output_schema);
        return result;
    }
    p::DraftPhysicalPlan finish(const Schema *public_schema = nullptr) {
        require(bool(logical.root), "missing optimized logical tree");
        normalize(logical.root);
        p::DraftPhysicalPlan result(identity, session);
        const auto root = build(*logical.root, result);
        p::ResultContract contract;
        contract.root = root;
        contract.ordering = semantic_order[root];
        contract.columns = result.plan().output(root).columns;
        require(contract.columns.size() == logical.names.size(), "public output name width mismatch");
        if (public_schema) require(public_schema->size() == contract.columns.size(), "public output Schema width mismatch");
        for (size_t i = 0; i < contract.columns.size(); ++i) {
            auto &column = contract.columns[i];
            column.name = logical.names[i].GetIdentifierName();
            if (public_schema) {
                require(column.type == public_schema->at(i).type, "public output type differs from native region");
                if (!public_schema->at(i).nullable && column.nullable)
                    unavailable("public NOT NULL output requires an unconnected expression proof");
                column.name = public_schema->at(i).name;
            }
            contract.bindings.push_back({static_cast<uint32_t>(i), static_cast<uint32_t>(i), column.value});
        }
        result.set_result(std::move(contract));
        result.plan().validate();
        return result;
    }
};

NativePlanningSession::NativePlanningSession(const PhysicalBuildOptions &options)
    : impl_(std::make_unique<Impl>(options)) {}
NativePlanningSession::~NativePlanningSession() = default;
NativePlanningSession::NativePlanningSession(NativePlanningSession &&) noexcept = default;
NativePlanningSession &NativePlanningSession::operator=(NativePlanningSession &&) noexcept = default;
NativePlanningSession::Impl &NativePlanningSession::state() const {
    require(bool(impl_), "native session has been moved from");
    return *impl_;
}
physical::PlanIdentity NativePlanningSession::identity() const { return state().identity; }
physical::SessionId NativePlanningSession::id() const { return state().session; }
const NativeRegionInfo &NativePlanningSession::region(p::RegionRef ref) const { return state().get(ref).info; }
const std::vector<NativePhysicalSource> &NativePlanningSession::source_bindings() const { return state().source_bindings; }
std::vector<NativeValueBinding> NativePlanningSession::bindings_for(p::RegionRef ref, p::ValueId value) const {
    require(bool(value), "zero physical ValueId");
    std::vector<NativeValueBinding> result;
    for (const auto &binding : region(ref).bindings) if (binding.value.value == value) result.push_back(binding);
    return result;
}
std::vector<p::PhysicalValueRef> NativePlanningSession::values_for(
        p::RegionRef ref, d::ColumnBinding native, NativeBindingSpace space) const {
    require(space == NativeBindingSpace::Region || space == NativeBindingSpace::Logical, "unknown native binding space");
    std::vector<p::PhysicalValueRef> result;
    for (const auto &binding : region(ref).bindings) {
        const auto actual = space == NativeBindingSpace::Region ? binding.binding : binding.logical_binding;
        if (actual == native) result.push_back(binding.value);
    }
    return result;
}
NativeLogicalPlan NativePlanningSession::copy_region(p::RegionRef ref) const {
    auto &session = state();
    std::lock_guard<std::mutex> guard(session.copy_mutex);
    return session.copy(session.get(ref).plan);
}
NativeLogicalPlan NativePlanningSession::copy_logical_plan() const {
    auto &session = state();
    std::lock_guard<std::mutex> guard(session.copy_mutex);
    return session.copy(session.logical);
}
NativePhysicalBuild::NativePhysicalBuild(std::unique_ptr<NativePlanningSession> owner, p::DraftPhysicalPlan draft)
    : session(std::move(owner)), plan(std::move(draft)) {
    require(session && session->id() == plan.plan().session() && session->identity() == plan.plan().identity(),
        "native session and owned physical plan identities differ");
}
p::EncodedPhysicalFragment encode_native_region(NativePlanningSession &owner, const p::FragmentRequest &request) {
    auto &state = owner.state();
    std::lock_guard<std::mutex> guard(state.copy_mutex);
    return state.encode(request);
}
const std::map<p::PhysicalNodeKind, p::CapabilityState> &native_physical_capabilities() {
    static const auto capabilities = [] {
        std::map<p::PhysicalNodeKind, p::CapabilityState> result;
        for (const auto &descriptor : p::physical_node_catalog()) {
            auto state = descriptor.capability;
            state.builder_connected = descriptor.kind == p::PhysicalNodeKind::Source ||
                descriptor.kind == p::PhysicalNodeKind::PartitionLocal ||
                descriptor.kind == p::PhysicalNodeKind::Empty || descriptor.kind == p::PhysicalNodeKind::SingleRegion ||
                descriptor.kind == p::PhysicalNodeKind::HashPartitionedJoin ||
                descriptor.kind == p::PhysicalNodeKind::CompleteAggregate ||
                descriptor.kind == p::PhysicalNodeKind::Sort || descriptor.kind == p::PhysicalNodeKind::Limit;
            state.lowering_connected = state.builder_connected || descriptor.kind == p::PhysicalNodeKind::Exchange;
            result.emplace(descriptor.kind, std::move(state));
        }
        return result;
    }();
    return capabilities;
}

NativePhysicalBuild build_native_physical_query(const NativeQuery &query, const TableCatalog &fixed,
                                               const PhysicalBuildOptions &options) {
    validate_native_query(query);
    if (!query.native_query || query.native_analysis_only || query.native_query_version < 9)
        unavailable("owned scoped native Query is required; no historical adapter");
    auto session = std::unique_ptr<NativePlanningSession>(new NativePlanningSession(options));
    auto &state = session->state();
    const auto sources = native_query_detail::bind_sources(*state.connection, query, fixed, binding_options(options));
    for (const auto &source : sources) state.import_source(source, fixed.at(source.identity));
    auto statement = d::make_uniq<d::SelectStatement>();
    statement->node = native_query_detail::build_query(*state.connection, query);
    state.logical = plan_native_query(*state.connection, std::move(statement));
    auto plan = state.finish(&query.relational->output_schema);
    return {std::move(session), std::move(plan)};
}
} // namespace cspark
