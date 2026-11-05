#include "cspark/plan/physical_plan.hpp"
#include <algorithm>
#include <set>
#include <limits>
#include <numeric>
#include <cmath>

namespace cspark::physical {
namespace {
void require(bool condition, const std::string &message) {
    if (!condition) throw InvalidPhysicalPlan(message);
}
bool same_value(const PhysicalColumn &a, const PhysicalColumn &b) {
    return a.value == b.value && a.type.EqualsIncludingCollation(b.type) && a.nullable == b.nullable && a.role == b.role &&
        a.comparison.domain == b.comparison.domain && a.comparison.collation == b.comparison.collation &&
        a.comparison.nulls_equal == b.comparison.nulls_equal && a.comparison.nans_equal == b.comparison.nans_equal && a.comparison.decoded_type == b.comparison.decoded_type;
}
} // namespace

PhysicalPlan::PhysicalPlan(PlanIdentity identity, SessionId session) : identity_(identity), session_(session) {
    require(bool(identity.plan) && bool(session), "plan/session identity must be nonzero");
}
const ResultContract &PhysicalPlan::result() const {
    require(bool(result_), "missing root result contract");
    return *result_;
}
const PhysicalNode &PhysicalPlan::node(NodeId id) const {
    const auto found = nodes_.find(id);
    require(found != nodes_.end() && bool(found->second), "missing physical node");
    return *found->second;
}
const PhysicalOutput &PhysicalPlan::output(OutputRef ref) const {
    for (const auto &port : node(ref.node).outputs()) if (port.port == ref.port) return port;
    throw InvalidPhysicalPlan("missing producer output port");
}
void PhysicalPlan::validate() const {
    const auto &root = result();
    const auto &root_output = output(root.root);
    require(root.bindings.size() == root.columns.size(), "incomplete root output mapping");
    std::set<uint32_t> targets;
    for (const auto &binding : root.bindings) {
        require(binding.source_ordinal < root_output.columns.size() && binding.target_ordinal < root.columns.size() &&
            targets.insert(binding.target_ordinal).second, "invalid root column slot mapping");
        const auto &column = root.columns[binding.target_ordinal];
        const auto &internal = root_output.columns[binding.source_ordinal];
        require(internal.role != ValueRole::RowWitness && internal.role != ValueRole::AggregateState &&
            internal.role != ValueRole::NativeValue, "private native value cannot be a public result value");
        auto public_view = internal;
        public_view.nullable = column.nullable;
        require(binding.value == column.value && (!internal.nullable || column.nullable) && same_value(public_view, column),
            "root output changes value/type/comparison or narrows nullability");
    }
    for (const auto &key : root.ordering) {
        require(key.value.output == root.root && key.value.ordinal < root_output.columns.size() &&
            key.value.value == root_output.columns[key.value.ordinal].value,
            "result ordering refers to another output or value");
    }

    NodeValidationContext context;
    context.session = session_;
    context.resolve_output = [this](OutputRef ref) -> const PhysicalOutput & { return output(ref); };
    std::set<DatasetId> datasets;
    std::map<ValueId, PhysicalColumn> values;
    std::map<SharedId, NodeId> shared_producers;
    std::map<BoundsId, NodeId> bounds_producers;
    std::set<std::pair<SharedId, uint64_t>> shared_occurrences;
    auto register_value = [&](const PhysicalColumn &column) {
        const auto inserted = values.emplace(column.value, column);
        require(inserted.second || same_value(inserted.first->second, column), "ValueId changes its type or role");
    };
    for (const auto &entry : nodes_) {
        require(bool(entry.second) && entry.first == entry.second->id(), "node table identity mismatch");
        const auto &current = *entry.second;
        (void)node_descriptor(current.kind());
        current.validate(context);
        for (const auto &port : current.outputs()) {
            require(datasets.insert(port.dataset).second, "DatasetId has multiple producing outputs");
            for (const auto &column : port.columns) register_value(column);
        }
        for (const auto &input : current.inputs())
            for (const auto &column : input.columns) register_value(column);
        if (current.kind() == PhysicalNodeKind::Source) {
            const auto *source_node = dynamic_cast<const SourceNode *>(&current);
            require(source_node != nullptr, "Source kind is not a SourceNode");
            const auto source_id = source_node->parameters().source;
            const auto source = sources_.find(source_id);
            require(source != sources_.end(), "SourceNode has no fixed source binding");
            const auto &columns = current.outputs().front().columns;
            require(columns.size() == source->second.columns.size(), "source output width mismatch");
            for (size_t i = 0; i < columns.size(); ++i)
                require(same_value(columns[i], source->second.columns[i]), "source output binding mismatch");
        }
        if (current.kind() == PhysicalNodeKind::RangeBounds) {
            const auto *bounds = dynamic_cast<const RangeBoundsNode *>(&current);
            require(bounds != nullptr, "RangeBounds kind is not a RangeBoundsNode");
            require(bounds_producers.emplace(bounds->parameters().bounds, entry.first).second,
                "duplicate range bounds identity");
        }
        if (current.kind() == PhysicalNodeKind::SharedBoundary) {
            const auto *boundary = dynamic_cast<const SharedBoundaryNode *>(&current);
            require(boundary != nullptr, "SharedBoundary kind is not a SharedBoundaryNode");
            auto shared = boundary->parameters().shared;
            require(shared_producers.emplace(shared, entry.first).second, "duplicate shared production identity");
        }
        if (current.kind() == PhysicalNodeKind::SharedRead) {
            const auto *read = dynamic_cast<const SharedReadNode *>(&current);
            require(read != nullptr, "SharedRead kind is not a SharedReadNode");
            const auto &spec = read->parameters();
            require(shared_occurrences.emplace(spec.shared, spec.occurrence).second, "duplicate shared read occurrence");
        }
    }
    for (const auto &entry : nodes_) {
        const auto &current = *entry.second;
        if(current.kind()==PhysicalNodeKind::GlobalRank && dynamic_cast<const GlobalRankNode &>(current).parameters().role==GlobalRankPhase::Apply) {
            const auto &apply=dynamic_cast<const GlobalRankNode &>(current).parameters();
            const auto exchange_parent=[&](OutputRef ref,ExchangeMode mode) {
                const auto *e=dynamic_cast<const ExchangeNode *>(&node(ref.node));
                require(e && e->parameters().mode==mode && e->inputs().size()==1,"GlobalRank metadata exchange provenance");return e->inputs()[0].producer;
            };
            const auto *prefix=dynamic_cast<const GlobalRankNode *>(&node(exchange_parent(current.inputs()[1].producer,ExchangeMode::Broadcast).node));
            require(prefix && prefix->parameters().role==GlobalRankPhase::Prefix && prefix->parameters().data_columns==apply.data_columns && prefix->parameters().functions==apply.functions,"GlobalRank Prefix computation differs");
            const auto *count=dynamic_cast<const GlobalRankNode *>(&node(exchange_parent(prefix->inputs()[0].producer,ExchangeMode::Gather).node));
            require(count && count->parameters().role==GlobalRankPhase::Count && count->parameters().data_columns==apply.data_columns && count->parameters().functions==apply.functions && count->inputs()[0].producer==current.inputs()[0].producer,"GlobalRank Count and Apply must share a Local materialization");
            const auto *local=dynamic_cast<const GlobalRankNode *>(&node(current.inputs()[0].producer.node));
            require(local && local->parameters().role==GlobalRankPhase::Local && local->parameters().data_columns==apply.data_columns && local->parameters().functions==apply.functions,"GlobalRank matching Local phase missing");
        }
        if (current.kind() == PhysicalNodeKind::Offset &&
            dynamic_cast<const OffsetNode &>(current).parameters().role == OffsetPhase::Apply) {
            const auto &apply = dynamic_cast<const OffsetNode &>(current);
            const auto exchange_parent = [&](OutputRef ref, ExchangeMode mode) -> OutputRef {
                const auto *exchange = dynamic_cast<const ExchangeNode *>(&node(ref.node));
                require(exchange && exchange->parameters().mode == mode && exchange->inputs().size() == 1,
                    "Offset metadata exchange provenance differs");
                return exchange->inputs()[0].producer;
            };
            const auto prefix_ref = exchange_parent(current.inputs()[1].producer,ExchangeMode::Broadcast);
            const auto *prefix = dynamic_cast<const OffsetNode *>(&node(prefix_ref.node));
            require(prefix && prefix->parameters().role == OffsetPhase::Prefix &&
                prefix->parameters().offset == apply.parameters().offset, "Offset prefix phase/constant differs");
            const auto count_ref = exchange_parent(prefix->inputs()[0].producer,ExchangeMode::Gather);
            const auto *count = dynamic_cast<const OffsetNode *>(&node(count_ref.node));
            require(count && count->parameters().role == OffsetPhase::Count &&
                count->parameters().offset == apply.parameters().offset &&
                count->inputs()[0].producer == apply.inputs()[0].producer,
                "Offset count and slice must read the same materialized data");
        }
        if (current.kind() == PhysicalNodeKind::Limit &&
            dynamic_cast<const LimitNode &>(current).parameters().role == SliceRole::LocalCandidate) {
            const auto &local = dynamic_cast<const LimitNode &>(current).parameters();
            require(root.root.node != current.id(), "local Limit cannot be the result");
            auto producer = current.id();
            bool gathered = false;
            std::set<NodeId> seen;
            while (true) {
                require(seen.insert(producer).second, "cycle in local Limit consumer path");
                const PhysicalNode *consumer = nullptr;
                for (const auto &candidate : nodes_) for (const auto &input : candidate.second->inputs())
                    if (input.producer.node == producer) {
                        require(!consumer, "local Limit has multiple consumers"); consumer = candidate.second.get();
                    }
                require(consumer, "local Limit has no complete consumer");
                if (consumer->kind() == PhysicalNodeKind::Exchange) {
                    require(dynamic_cast<const ExchangeNode &>(*consumer).parameters().mode == ExchangeMode::Gather,
                        "local Limit consumer must gather candidates");
                    gathered = true;
                } else if (consumer->kind() == PhysicalNodeKind::Sort) {
                    require(gathered, "local Limit candidate reorder must follow its Gather");
                } else {
                    require(consumer->kind() == PhysicalNodeKind::Limit, "local Limit has no final slice");
                    const auto &global = dynamic_cast<const LimitNode &>(*consumer).parameters();
                    require(global.role == SliceRole::GlobalFinal && global.limit &&
                        global.offset <= uint64_t(INT64_MAX) && *global.limit <= uint64_t(INT64_MAX)-global.offset &&
                        *local.limit == *global.limit + global.offset && local.required_order.size() == global.required_order.size(),
                        "local/final Limit bounds differ");
                    for (size_t i=0;i<local.required_order.size();++i) {
                        const auto &a=local.required_order[i], &b=global.required_order[i];
                        require(a.value.value == b.value.value && a.descending == b.descending && a.nulls_first == b.nulls_first &&
                            a.comparison.domain == b.comparison.domain && a.comparison.collation == b.comparison.collation &&
                            a.comparison.nulls_equal == b.comparison.nulls_equal && a.comparison.nans_equal == b.comparison.nans_equal &&
                            a.comparison.decoded_type == b.comparison.decoded_type, "local/final Limit ordering differs");
                    }
                    break;
                }
                producer = consumer->id();
            }
        }
        if (current.kind() == PhysicalNodeKind::RangeRoute) {
            const auto *route = dynamic_cast<const RangeRouteNode *>(&current);
            require(route != nullptr, "RangeRoute kind is not a RangeRouteNode");
            const auto bounds = bounds_producers.find(route->parameters().bounds);
            require(bounds != bounds_producers.end(), "RangeRoute has no bounds producer");
            auto metadata = current.inputs()[1].producer;
            std::set<NodeId> seen;
            while (metadata.node != bounds->second) {
                require(seen.insert(metadata.node).second, "cycle in bounds metadata path");
                const auto *exchange = dynamic_cast<const ExchangeNode *>(&node(metadata.node));
                require(exchange != nullptr && exchange->parameters().mode == ExchangeMode::Broadcast,
                    "RangeRoute metadata does not originate from its bounds producer");
                metadata = exchange->inputs().front().producer;
            }
        }
        if (current.kind() == PhysicalNodeKind::Exchange) {
            const auto *exchange = dynamic_cast<const ExchangeNode *>(&current);
            require(exchange != nullptr, "Exchange kind is not an ExchangeNode");
            if (exchange->parameters().mode == ExchangeMode::Range) {
                const auto *route = dynamic_cast<const RangeRouteNode *>(
                    &node(current.inputs().front().producer.node));
                require(route != nullptr && route->parameters().bounds == *exchange->parameters().bounds,
                    "Range Exchange does not reference its declared routed input");
            }
        }
        if (current.kind() != PhysicalNodeKind::SharedRead) continue;
        const auto *read = dynamic_cast<const SharedReadNode *>(&current);
        require(read != nullptr, "SharedRead kind is not a SharedReadNode");
        const auto shared = read->parameters().shared;
        const auto producer = shared_producers.find(shared);
        require(producer != shared_producers.end() && current.inputs().front().producer.node == producer->second,
            "SharedRead does not reference its declared SharedBoundary");
    }
    // Iterative traversal avoids native stack growth and preserves shared nodes.
    std::map<NodeId, unsigned> state;
    std::vector<std::pair<NodeId, bool>> pending{{root.root.node, false}};
    while (!pending.empty()) {
        const auto item = pending.back(); pending.pop_back();
        if (item.second) { state[item.first] = 2; continue; }
        require(state[item.first] != 1, "cyclic physical graph");
        if (state[item.first] == 2) continue;
        state[item.first] = 1;
        pending.emplace_back(item.first, true);
        const auto &inputs = node(item.first).inputs();
        for (auto input = inputs.rbegin(); input != inputs.rend(); ++input)
            pending.emplace_back(input->producer.node, false);
    }
    require(state.size() == nodes_.size(), "physical graph contains unreachable nodes");
}
DraftPhysicalPlan::DraftPhysicalPlan(PlanIdentity identity, SessionId session) : plan_(identity, session) {}
void DraftPhysicalPlan::add_source(FixedSource source) {
    require(bool(source.id) && !source.identity.empty(), "invalid fixed source identity");
    require(source.empty ? source.ranges.empty() : !source.ranges.empty(), "incomplete fixed source domain");
    size_t row_groups = 0;
    for (const auto &range : source.ranges) {
        require(!range.location.empty(), "empty fixed source location");
        if (range.rows) require(range.rows->begin < range.rows->end, "invalid fixed source row range");
        auto position = range.rows ? range.rows->begin : 0;
        for (const auto &group : range.row_groups) {
            require(++row_groups <= 100000 && group.rows.begin == position &&
                group.rows.end > position && group.rows.end <= uint64_t(INT64_MAX), "invalid fixed row-group coverage/budget");
            position = group.rows.end;
        }
        require(range.row_groups.empty() || !range.rows || position == range.rows->end,
            "fixed row-group tail differs from source domain");
    }
    const auto id = source.id;
    require(plan_.sources_.emplace(id, std::move(source)).second, "duplicate SourceId");
}
void DraftPhysicalPlan::add_node(PhysicalNodePtr node) {
    require(bool(node), "null physical node");
    const auto id = node->id();
    require(plan_.nodes_.emplace(id, std::move(node)).second, "duplicate NodeId");
}
void DraftPhysicalPlan::set_estimate(OutputRef output, PhysicalEstimate estimate) {
    (void)plan_.output(output); // Bind to an existing physical output, never an alias.
    plan_.estimates_[output] = std::move(estimate);
    plan_.broadcast_candidates_.clear(); // A previous choice may depend on this input.
}
void DraftPhysicalPlan::set_broadcast_candidate(NodeId id, BroadcastSelection selection) {
    const auto &node = plan_.node(id);
    require(node.kind() == PhysicalNodeKind::HashPartitionedJoin ||
        node.kind() == PhysicalNodeKind::BroadcastJoin, "broadcast selection requires an equi Join");
    if (selection.build_port)
        require(std::any_of(node.inputs().begin(), node.inputs().end(),
            [&](const InputPort &input) { return input.port == *selection.build_port; }),
            "broadcast selection refers to absent input port");
    plan_.broadcast_candidates_[id] = std::move(selection);
}
void DraftPhysicalPlan::set_result(ResultContract result) { plan_.result_ = std::move(result); }
void DraftPhysicalPlan::set_native_evaluation_dependencies(std::vector<NativeEvaluationDependency> dependencies) {
    for (const auto &dependency : dependencies)
        require(plan_.nodes_.count(dependency.producer) && plan_.nodes_.count(dependency.consumer) &&
            dependency.producer != dependency.consumer, "native evaluation dependency has missing/equal endpoints");
    plan_.native_evaluation_dependencies_ = std::move(dependencies);
}
DraftPhysicalPlan DraftPhysicalPlan::clone() const {
    DraftPhysicalPlan result(plan_.identity_, plan_.session_);
    result.plan_.sources_ = plan_.sources_;
    result.plan_.result_ = plan_.result_;
    result.plan_.estimates_ = plan_.estimates_;
    result.plan_.broadcast_candidates_ = plan_.broadcast_candidates_;
    result.plan_.native_evaluation_dependencies_ = plan_.native_evaluation_dependencies_;
    for (const auto &entry : plan_.nodes_)
        result.add_node(entry.second->with_inputs(entry.second->inputs()));
    return result;
}
void DraftPhysicalPlan::replace_nodes(std::vector<PhysicalNodePtr> replacements) {
    if (replacements.empty()) return;
    auto candidate = clone();
    std::set<NodeId> replaced;
    for (auto &replacement : replacements) {
        require(bool(replacement), "null replacement node");
        const auto id = replacement->id();
        require(candidate.plan_.nodes_.count(id) && replaced.insert(id).second,
            "missing or repeated replacement NodeId");
        candidate.plan_.nodes_.at(id) = std::move(replacement);
    }
    // Replacement can change any downstream estimate. Recompute explicitly.
    candidate.plan_.estimates_.clear();
    candidate.plan_.broadcast_candidates_.clear();
    candidate.plan_.validate();
    plan_ = std::move(candidate.plan_);
}

namespace {
std::optional<uint64_t> model_row_width(const Columns &columns,
    const std::map<ValueId,double> &average_widths) {
    // Spark v4.0.1 DataType.defaultSize / EstimationUtils.getSizePerRow.
    // Variable-size defaults are planning heuristics, not payload measurements.
    auto add = [](uint64_t a, uint64_t b) -> std::optional<uint64_t> {
        if (b > std::numeric_limits<uint64_t>::max() - a) return {};
        return a + b;
    };
    auto type_width = [&](const auto &self, const duckdb::LogicalType &type) -> std::optional<uint64_t> {
        using T = duckdb::LogicalTypeId;
        switch (type.id()) {
        case T::SQLNULL: case T::BOOLEAN: case T::TINYINT: case T::UTINYINT: return 1;
        case T::SMALLINT: case T::USMALLINT: return 2;
        case T::INTEGER: case T::UINTEGER: case T::FLOAT: case T::DATE: return 4;
        case T::BIGINT: case T::UBIGINT: case T::DOUBLE: case T::TIMESTAMP:
        case T::TIMESTAMP_TZ: case T::TIMESTAMP_SEC: case T::TIMESTAMP_MS:
        case T::TIMESTAMP_NS: case T::TIME: case T::TIME_TZ: return 8;
        case T::DECIMAL: return duckdb::DecimalType::GetWidth(type) <= 18 ? 8 : 16;
        case T::UUID: case T::HUGEINT: case T::UHUGEINT: case T::INTERVAL: return 16;
        case T::VARCHAR: return 20;
        case T::BLOB: return 100;
        case T::LIST: return self(self, duckdb::ListType::GetChildType(type));
        case T::ARRAY: {
            const auto child = self(self, duckdb::ArrayType::GetChildType(type));
            const auto count = duckdb::ArrayType::GetSize(type);
            if (!child || (count && *child > std::numeric_limits<uint64_t>::max() / count)) return {};
            return *child * count;
        }
        case T::MAP: {
            const auto key = self(self, duckdb::MapType::KeyType(type));
            const auto value = self(self, duckdb::MapType::ValueType(type));
            return key && value ? add(*key, *value) : std::optional<uint64_t>{};
        }
        case T::STRUCT: {
            uint64_t total = 0;
            for (const auto &field : duckdb::StructType::GetChildTypes(type)) {
                const auto child = self(self, field.second);
                const auto sum = child ? add(total, *child) : std::optional<uint64_t>{};
                if (!sum) return {};
                total = *sum;
            }
            return total;
        }
        default: return {};
        }
    };

    uint64_t total = 8; // Generic row overhead, independent of DuckDB's physical layout.
    for (const auto &column : columns) {
        if (column.role == ValueRole::AggregateState || column.role == ValueRole::NativeValue) return {};
        auto size = type_width(type_width, column.type);
        const auto average = average_widths.find(column.value);
        if (average != average_widths.end() &&
            (column.type.id() == duckdb::LogicalTypeId::VARCHAR || column.type.id() == duckdb::LogicalTypeId::BLOB) &&
            std::isfinite(average->second) && average->second >= 0) {
            if (static_cast<long double>(average->second) >= static_cast<long double>(UINT64_MAX) - 12)
                return {};
            size = static_cast<uint64_t>(std::ceil(average->second));
            if (column.type.id() == duckdb::LogicalTypeId::VARCHAR) size = add(*size, 12);
        }
        const auto sum = size ? add(total, *size) : std::optional<uint64_t>{};
        if (!sum) return {};
        total = *sum;
    }
    return total;

}
} // namespace

PhysicalEstimate with_physical_cardinality(PhysicalEstimate estimate, uint64_t cardinality,
    const Columns &output, std::string origin) {
    std::set<ValueId> retained;
    for (const auto &column : output) retained.insert(column.value);
    for (auto it = estimate.average_widths.begin(); it != estimate.average_widths.end();) {
        if (!retained.count(it->first)) it = estimate.average_widths.erase(it);
        else ++it;
    }
    estimate.estimated_rows = cardinality;
    estimate.cardinality_origin = std::move(origin);
    estimate.bytes.reset();
    estimate.size_basis = PhysicalSizeBasis::EstimatedRows;
    estimate.origin = "native-cardinality/type-model";
    const auto width = model_row_width(output,estimate.average_widths);
    if (!width) { estimate.bytes_unavailable = "unsupported-width"; return estimate; }
    if (cardinality && *width > UINT64_MAX / cardinality) {
        estimate.bytes_unavailable = "overflow"; return estimate;
    }
    estimate.bytes = std::max<uint64_t>(1,cardinality * *width);
    estimate.bytes_unavailable.clear();
    return estimate;
}

PhysicalEstimate project_physical_estimate(const PhysicalEstimate &input, const Columns &before,
                                           const Columns &after, bool filter) {
    auto result = input;
    result.origin = "spark-4.0.1-size-only";
    if (filter) {
        if (result.rows) result.row_upper = result.rows;
        result.rows.reset(); // A filter does not prove its output count.
        result.estimated_rows.reset();
        result.cardinality_origin.clear(); // A fresh filter estimate must come from its native node.
    }
    // Retain lengths only for identities actually carried by this output.
    result.average_widths.clear();
    for (const auto &column : after) {
        const auto average = input.average_widths.find(column.value);
        if (average != input.average_widths.end()) result.average_widths.emplace(*average);
    }
    const auto denominator = model_row_width(before,input.average_widths);
    const auto numerator = model_row_width(after,input.average_widths);
    if (!filter && input.estimated_rows)
        return with_physical_cardinality(std::move(result),*input.estimated_rows,after,input.cardinality_origin);
    result.bytes.reset();
    result.size_basis = PhysicalSizeBasis::Unknown;
    if (!input.bytes) {
        if (!input.rows) { result.bytes_unavailable = "missing-input"; return result; }
        if (!numerator) { result.bytes_unavailable = "unsupported-width"; return result; }
        if (*input.rows && *numerator > UINT64_MAX / *input.rows) {
            result.bytes_unavailable = "overflow"; return result;
        }
        result.bytes = std::max<uint64_t>(1, *input.rows * *numerator);
        result.origin = "spark-4.0.1-row-count/type-model";
        result.size_basis = PhysicalSizeBasis::KnownRows;
        result.bytes_unavailable.clear();
        return result;
    }
    if (!denominator || !numerator) {
        // A pure subset/reorder can retain the base size without inventing a
        // width for an unsupported type. New or duplicated expressions cannot.
        auto remaining = before;
        for (const auto &column : after) {
            const auto found = std::find_if(remaining.begin(), remaining.end(),
                [&](const PhysicalColumn &candidate) { return same_value(candidate, column); });
            if (found == remaining.end()) { result.bytes_unavailable = "unsupported-width"; return result; }
            remaining.erase(found);
        }
        result.bytes = std::max<uint64_t>(1, *input.bytes);
        result.origin = "size-only/unscaled-input";
        result.size_basis = PhysicalSizeBasis::ScaledInput;
        result.bytes_unavailable.clear();
        return result;
    }
    // Reduce before multiplying; never wrap a planning estimate into a small candidate.
    auto a = *input.bytes, b = *numerator, divisor = *denominator;
    auto common = std::gcd(a, divisor); a /= common; divisor /= common;
    common = std::gcd(b, divisor); b /= common; divisor /= common;
    if (b && a > std::numeric_limits<uint64_t>::max() / b) { result.bytes_unavailable = "overflow"; return result; }
    result.bytes = std::max<uint64_t>(1, a * b / divisor);
    result.size_basis = PhysicalSizeBasis::ScaledInput;
    result.bytes_unavailable.clear();
    return result;
}
} // namespace cspark::physical
