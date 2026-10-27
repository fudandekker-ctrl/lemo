#pragma once
#include "cspark/plan/rdd.hpp"
#include <algorithm>
#include <functional>
#include <iomanip>
#include <map>
#include <sstream>
#include <stdexcept>

namespace cspark::planning_detail {
// Compilation-local equality proof for existing Hash/Broadcast/Gather Exchanges.
// Never introduces a materialization, changes a distribution, or owns outputs.
// Output attributes are normalized by ordinal; callers restore each read schema.
class ExchangeEquivalence {
public:
    explicit ExchangeEquivalence(const RDDGraph &graph):options_(graph.optimizations) {
        for (const auto &rdd : graph.rdds) rdds_.emplace(rdd.id, &rdd);
        for (const auto &op : graph.operators) for (const auto &output : op.outputs) producers_.emplace(output.rdd_id, &op);
        for (const auto &exchange : graph.exchanges) exchanges_.emplace(exchange.id, &exchange);
    }
    std::optional<std::string> key(const RDDExchange &exchange, bool compatible_buckets = false) {
        if (exchange.kind != ExchangeKind::Hash && exchange.kind != ExchangeKind::Broadcast &&
            exchange.kind != ExchangeKind::Gather) return {};
        if(exchange.kind==ExchangeKind::Gather && !options_.aggregate_exchange_reuse)return {};
        const auto c = computation(exchange.rdd_id);
        if (!safe_.at(exchange.rdd_id)) return {};
        std::ostringstream out;
        const auto &fields = rdds_.at(exchange.rdd_id)->schema;
        const auto field = std::find_if(fields.begin(), fields.end(), [&](const auto &f) { return f.id == exchange.key_field; });
        const auto key_position = exchange.key_field ? std::distance(fields.begin(), field) + 1 : 0;
        if (options_.source_packing_reuse && source_classes_.count(c)) {
            // A direct source Exchange produces the bag of fixed source ranges,
            // independently of how those ranges were packed into scan tasks.
            // Keep computation() layout-sensitive for every downstream operator:
            // partition-local aggregates are not invariant under scan repacking.
            const auto &source = *rdds_.at(source_classes_.at(c));
            out << "source-bag " << std::quoted(source.source_identity);
            schema(out, source.schema);
            std::vector<std::string> ranges;
            for (const auto &partition : source.source_partitions) for (const auto &input : partition.inputs) {
                std::ostringstream range;
                range << std::quoted(input.file.string()) << ' ' << std::quoted(input.uri) << ' ' << input.empty << ' ' << bool(input.range);
                if (input.range) range << ' ' << input.range->begin << ' ' << input.range->end;
                ranges.push_back(range.str());
            }
            std::sort(ranges.begin(), ranges.end()); // Retain duplicates, not a set.
            for (const auto &range : ranges) out << ' ' << std::quoted(range);
        } else out << "computation " << c;
        out << ':' << unsigned(exchange.kind) << ':' << (compatible_buckets && exchange.kind == ExchangeKind::Hash ? 0u : exchange.buckets) << ':' << key_position;
        if (out.tellp() > 16 * 1024 * 1024) return {};
        return out.str();
    }
private:
    PhysicalOptimizationOptions options_;
    std::map<uint32_t, const RDD *> rdds_;
    std::map<uint32_t, const RDDOperator *> producers_;
    std::map<uint32_t, const RDDExchange *> exchanges_;
    std::map<uint32_t, uint32_t> classes_;
    std::map<uint32_t, bool> safe_;
    std::map<uint32_t, uint32_t> source_classes_;
    std::map<std::string, uint32_t> interned_;
    uint32_t next_class_ = 0;
    size_t bytes_ = 0;
    static void schema(std::ostream &out, const Schema &fields) {
        out << " schema " << fields.size();
        for (const auto &f : fields) out << ' ' << f.id << ' ' << std::quoted(f.name) << ' '
            << unsigned(f.type.kind) << ' ' << f.type.precision << ' ' << f.type.scale << ' ' << f.nullable;
    }
    bool supported(const LocalPlan &plan) const {
        for (const auto &n : plan.nodes) {
            switch (n.kind) {
            case LocalNodeKind::Input: case LocalNodeKind::Filter: case LocalNodeKind::Project:
            case LocalNodeKind::InnerJoin: case LocalNodeKind::NestedLoopJoin:
            case LocalNodeKind::LeftJoin: case LocalNodeKind::RightJoin: case LocalNodeKind::FullJoin:
            case LocalNodeKind::LeftSemiJoin: case LocalNodeKind::LeftAntiJoin: case LocalNodeKind::RightAntiJoin:
            case LocalNodeKind::LeftMarkJoin: case LocalNodeKind::UnionAll:
            case LocalNodeKind::Intersect: case LocalNodeKind::IntersectAll:
            case LocalNodeKind::Except: case LocalNodeKind::ExceptAll: break;
            // Aggregate kind, arguments, DISTINCT, types and the complete input
            // dependency graph are part of the canonical computation. Checked
            // arithmetic is not a reason to reject an otherwise identical
            // producer: its evaluation domain and error boundary stay intact.
            case LocalNodeKind::Aggregate:
                if(!options_.aggregate_exchange_reuse)for(const auto &a:n.aggregates)
                    if(a.kind!=LocalAggregateKind::Count && a.kind!=LocalAggregateKind::CountStar &&
                        a.kind!=LocalAggregateKind::Min && a.kind!=LocalAggregateKind::Max)return false;
                break;
            case LocalNodeKind::ScalarSubquery:case LocalNodeKind::Empty:
                if(!options_.aggregate_exchange_reuse)return false;
                break;
            // Ordering-sensitive operators need their own equivalence proof;
            // keep their consumers conservative rather than discarding order.
            default: return false;
            }
            if(!options_.aggregate_exchange_reuse) {
                if(n.predicate && expression_requires_acceptance(*n.predicate))return false;
                for(const auto &e:n.expressions)if(expression_requires_acceptance(e))return false;
                for(const auto &a:n.aggregates) {
                    if(a.argument && expression_requires_acceptance(*a.argument))return false;
                    for(const auto &e:a.arguments)if(expression_requires_acceptance(e))return false;
                }
            }
        }
        return true;
    }
    static Schema normalized_schema(Schema fields) {
        for (size_t i = 0; i < fields.size(); ++i) { fields[i].id = i + 1; fields[i].name = "f" + std::to_string(i + 1); }
        return fields;
    }
    static LocalPlan normalize(const LocalPlan &plan) {
        auto copy = plan;
        std::map<uint32_t, const LocalPlanNode *> nodes;
        std::map<uint32_t, uint32_t> ids, ports;
        for (const auto &n : plan.nodes) nodes.emplace(n.id, &n);
        const auto order = validate_local_plan(plan);
        for (size_t i = 0; i < order.size(); ++i) ids.emplace(order[i], i);
        for (size_t i = 0; i < plan.inputs.size(); ++i) ports.emplace(plan.inputs[i].id, i);
        size_t budget = 100000;
        for (auto &n : copy.nodes) {
            const auto &original = *nodes.at(n.id);
            std::function<Expression(const Expression &, unsigned)> expression;
            expression = [&](const Expression &e, unsigned depth) -> Expression {
                if (!budget || depth >= 64) throw std::length_error("Exchange normalization budget");
                --budget; auto value = *e;
                if (e->kind == ExpressionKind::Column) {
                    const auto &fields = nodes.at(original.children.at(e->relation_id))->schema;
                    const auto field = std::find_if(fields.begin(), fields.end(), [&](const auto &f) { return f.id == e->column_id; });
                    if (field == fields.end()) throw std::logic_error("Exchange normalization field missing");
                    value.column_id = std::distance(fields.begin(), field) + 1;
                    value.qualifier.clear(); value.name = "f" + std::to_string(value.column_id);
                }
                value.children.clear();
                for (const auto &child : e->children) value.children.push_back(expression(child, depth + 1));
                return std::make_shared<const BoundExpression>(std::move(value));
            };
            if (n.predicate) n.predicate = expression(*n.predicate, 0);
            for (auto &e : n.expressions) e = expression(e, 0);
            for (auto &a : n.aggregates) {
                if (a.argument) a.argument = expression(*a.argument, 0);
                for (auto &e : a.arguments) e = expression(e, 0);
            }
            n.schema = normalized_schema(n.schema);
            n.id = ids.at(n.id);
            for (auto &child : n.children) child = ids.at(child);
            n.input_port = n.kind == LocalNodeKind::Input ? ports.at(n.input_port) : 0;
        }
        std::sort(copy.nodes.begin(), copy.nodes.end(), [](const auto &a, const auto &b) { return a.id < b.id; });
        for (auto &input : copy.inputs) { input.id = ports.at(input.id); input.schema = normalized_schema(input.schema); }
        for (auto &output : copy.outputs) output.node = ids.at(output.node);
        return copy;
    }
    uint32_t computation(uint32_t id) {
        const auto prior = classes_.find(id);
        if (prior != classes_.end()) return prior->second;
        const auto &rdd = *rdds_.at(id);
        bool safe = !rdd.shared_materialization;
        std::ostringstream out;
        schema(out, normalized_schema(rdd.schema));
        out << " partitions"; for (auto p : rdd.partitions) out << ' ' << p;
        const auto producer = producers_.find(id);
        if (producer == producers_.end()) {
            safe &= !rdd.source_identity.empty();
            out << " source " << std::quoted(rdd.source_identity);
            schema(out, rdd.schema); // Stable source identities are not output aliases.
            for (const auto &p : rdd.source_partitions) {
                out << " partition " << p.id << ' ' << p.inputs.size();
                for (const auto &input : p.inputs) {
                    out << ' ' << std::quoted(input.file.string()) << ' ' << std::quoted(input.uri) << ' ' << input.empty << ' ' << bool(input.range);
                    if (input.range) out << ' ' << input.range->begin << ' ' << input.range->end;
                }
            }
        } else {
            const auto &op = *producer->second;
            if (safe && op.inputs.size() == 1 && op.outputs.size() == 1 && op.local_plan.nodes.size() == 2 &&
                op.inputs.front().kind == DependencyKind::Narrow && op.inputs.front().partition_map.empty()) {
                const auto &parent = *rdds_.at(op.inputs.front().rdd_id);
                const auto root = std::find_if(op.local_plan.nodes.begin(), op.local_plan.nodes.end(),
                    [&](const auto &n) { return n.id == op.local_plan.outputs.front().node; });
                bool identity = root->kind == LocalNodeKind::Project && root->schema.size() == parent.schema.size() &&
                    root->expressions.size() == parent.schema.size() && rdd.partitions == parent.partitions;
                for (size_t i = 0; identity && i < parent.schema.size(); ++i) {
                    const auto &e = root->expressions[i];
                    identity = e->kind == ExpressionKind::Column && e->relation_id == 0 && e->column_id == parent.schema[i].id &&
                        e->type == parent.schema[i].type && e->nullable == parent.schema[i].nullable &&
                        root->schema[i].type == parent.schema[i].type && root->schema[i].nullable == parent.schema[i].nullable;
                }
                if (identity) {
                    const auto c = computation(parent.id);
                    if (safe_.at(parent.id)) { safe_.emplace(id, true); classes_.emplace(id, c); return c; }
                }
            }
            safe &= supported(op.local_plan);
            out << " operator";
            // Bind dependencies by the local plan's port order, not query IDs.
            for (const auto &port : op.local_plan.inputs) {
                const auto dependency = std::find_if(op.inputs.begin(), op.inputs.end(), [&](const auto &d) { return d.port == port.id; });
                const auto c = computation(dependency->rdd_id);
                safe &= safe_.at(dependency->rdd_id);
                out << " input " << c << ' ' << unsigned(dependency->kind);
                if (dependency->exchange) {
                    const auto &exchange = *exchanges_.at(dependency->exchange);
                    const auto &fields = rdds_.at(exchange.rdd_id)->schema;
                    const auto key = std::find_if(fields.begin(), fields.end(), [&](const auto &f) { return f.id == exchange.key_field; });
                    out << ' ' << unsigned(exchange.kind) << ' ' << exchange.buckets << ' '
                        << (exchange.key_field ? std::distance(fields.begin(), key) + 1 : 0);
                }
                for (const auto &mapping : dependency->partition_map) {
                    out << " mapping " << mapping.partition << ' ' << mapping.parents.size();
                    for (auto p : mapping.parents) out << ' ' << p;
                }
            }
            const auto output = std::find_if(op.outputs.begin(), op.outputs.end(), [&](const auto &o) { return o.rdd_id == id; });
            out << " output " << output->port;
            if (safe) {
                try { out << ' ' << std::quoted(encode_local_plan(normalize(op.local_plan))); }
                catch (const std::length_error &) { safe = false; }
            }
        }
        auto key = out.str();
        if (key.size() > 16 * 1024 * 1024 - bytes_) safe = false;
        safe_.emplace(id, safe);
        uint32_t result;
        if (!safe) result = ++next_class_;
        else {
            bytes_ += key.size();
            auto [it, inserted] = interned_.emplace(std::move(key), next_class_ + 1);
            if (inserted) ++next_class_;
            result = it->second;
        }
        classes_.emplace(id, result);
        if (producer == producers_.end() && safe) source_classes_.emplace(result, id);
        return result;
    }
};
} // namespace cspark::planning_detail
