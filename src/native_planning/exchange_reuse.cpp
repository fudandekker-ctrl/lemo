#include "cspark/native_planning/physical.hpp"
#include <duckdb/common/serializer/binary_serializer.hpp>
#include <duckdb/common/serializer/memory_stream.hpp>
#include <duckdb/planner/expression/bound_columnref_expression.hpp>
#include <duckdb/planner/expression/bound_constant_expression.hpp>
#include <duckdb/planner/expression/bound_conjunction_expression.hpp>
#include <duckdb/planner/expression/bound_comparison_expression.hpp>
#include <algorithm>
#include <iomanip>
#include <sstream>

namespace cspark {
namespace {
namespace p = physical;
namespace d = duckdb;
struct Unproved {};
void require(bool condition, const char *message) {
    if (!condition) throw p::InvalidPhysicalPlan(message);
}
bool same_comparison(const p::ComparisonSemantics &a, const p::ComparisonSemantics &b) {
    return a.domain == b.domain && a.collation == b.collation && a.nulls_equal == b.nulls_equal && a.nans_equal == b.nans_equal;
}
void comparison(std::ostream &out, const p::ComparisonSemantics &value) {
    out << std::quoted(value.domain) << ' ' << std::quoted(value.collation) << ' '
        << value.nulls_equal << ' ' << value.nans_equal << ' ';
}
template <class T> std::string fixed_value(const T &value) {
    d::MemoryStream stream;
    d::BinarySerializer::Serialize(value, stream);
    return std::string(reinterpret_cast<const char *>(stream.GetData()), stream.GetPosition());
}
void schema(std::ostream &out, const p::Columns &columns) {
    out << columns.size() << ' ';
    for (const auto &column : columns) {
        out << std::quoted(fixed_value(column.type)) << ' ' << column.nullable << ' ' << unsigned(column.role) << ' ';
        comparison(out, column.comparison);
    }
}
struct ProofBuilder {
    const NativePlanningSession &owner;
    const p::PreparedPhysicalPlan &prepared;
    const p::PartitionedPhysicalPlan &partitioned;
    const ExchangeReuseOptions &options;
    size_t bytes = 0, expressions = 0;
    std::map<std::string, size_t> classes;
    std::map<p::OutputRef, std::optional<size_t>> outputs;
    ExchangeReuseAnalysis result;

    ProofBuilder(const NativePlanningSession &session, const p::PreparedPhysicalPlan &plan,
                 const p::PartitionedPhysicalPlan &partitions, const ExchangeReuseOptions &controls)
        : owner(session), prepared(plan), partitioned(partitions), options(controls) {}

    void bounded(std::ostringstream &out) const {
        if (static_cast<size_t>(out.tellp()) > options.maximum_signature_bytes - bytes) throw Unproved{};
    }
    void expression(std::ostringstream &out, const d::Expression &value, const NativeRegionInfo &region, unsigned depth) {
        if (depth >= options.maximum_expression_depth || expressions >= options.maximum_expression_nodes) throw Unproved{};
        ++expressions;
        if (value.IsVolatile() || value.CanThrow()) throw Unproved{};
        out << unsigned(value.GetExpressionClass()) << ' ' << unsigned(value.GetExpressionType()) << ' '
            << std::quoted(fixed_value(value.GetReturnType())) << ' ';
        if (value.GetExpressionClass() == d::ExpressionClass::BOUND_COLUMN_REF) {
            const auto &column = value.Cast<d::BoundColumnRefExpression>();
            if (column.Depth()) throw Unproved{};
            const auto binding = std::find_if(region.bindings.begin(), region.bindings.end(), [&](const auto &b) {
                return b.direction == NativeBindingDirection::Input && b.binding == column.Binding();
            });
            require(binding != region.bindings.end(), "reuse expression has no frozen input binding");
            // A local region has one input. Its physical slot is independent of native table IDs and aliases.
            out << binding->ordinal << ' ';
        } else if (value.GetExpressionClass() == d::ExpressionClass::BOUND_CONSTANT) {
            out << std::quoted(fixed_value(value.Cast<d::BoundConstantExpression>().GetValue())) << ' ';
        } else if (value.GetExpressionClass() == d::ExpressionClass::BOUND_CONJUNCTION) {
            const auto &children = value.Cast<d::BoundConjunctionExpression>().GetChildren();
            out << children.size() << ' ';
            for (const auto &child : children) expression(out, *child, region, depth + 1);
        } else if (value.GetExpressionClass() == d::ExpressionClass::BOUND_FUNCTION && d::BoundComparisonExpression::IsComparison(value)) {
            const auto &call = value.Cast<d::BoundFunctionExpression>();
            const auto &left = d::BoundComparisonExpression::Left(call), &right = d::BoundComparisonExpression::Right(call);
            // Compare against the fixed kernel's comparison factory, not a same-named user function.
            const auto builtin = d::BoundComparisonExpression::Create(value.GetExpressionType(), left.Copy(), right.Copy());
            if (!value.Equals(*builtin)) throw Unproved{};
            expression(out, left, region, depth + 1); expression(out, right, region, depth + 1);
        } else throw Unproved{};
        bounded(out);
    }
    void local(std::ostringstream &out, const p::PartitionLocalNode &node) {
        const auto &spec = node.parameters();
        if (spec.steps.size() != 1 || !spec.input_order.empty()) throw Unproved{};
        const auto ref = spec.steps.front().computation;
        const auto &region = owner.region(ref);
        require(region.node == node.id() && region.inputs.size() == 1, "reuse region/node identity mismatch");
        auto copy = owner.copy_region(ref);
        auto &root = *copy.root;
        if (root.HasSideEffects() || root.HasVolatileExpressions()) throw Unproved{};
        const auto expected = spec.steps.front().kind == p::LocalStepKind::Filter ?
            d::LogicalOperatorType::LOGICAL_FILTER : d::LogicalOperatorType::LOGICAL_PROJECTION;
        require(root.type == expected, "reuse local step differs from frozen native operator");
        out << unsigned(spec.steps.front().kind) << ' ' << root.expressions.size() << ' ';
        for (const auto &value : root.expressions) expression(out, *value, region, 0);
        // Filter projection maps and direct Project outputs are described by the frozen output slots too.
        const auto &columns = node.outputs().front().columns;
        for (size_t i = 0; i < columns.size(); ++i) {
            const auto binding = std::find_if(region.bindings.begin(), region.bindings.end(), [&](const auto &b) {
                return b.direction == NativeBindingDirection::Output && b.ordinal == i;
            });
            require(binding != region.bindings.end() && binding->value.value == columns[i].value,
                "reuse output has no frozen binding");
            if (expected == d::LogicalOperatorType::LOGICAL_FILTER) {
                const auto input = std::find_if(region.bindings.begin(), region.bindings.end(), [&](const auto &b) {
                    return b.direction == NativeBindingDirection::Input && b.binding == binding->binding;
                });
                require(input != region.bindings.end(), "reuse Filter output is not a retained input");
                out << input->ordinal << ' ';
            } else out << i << ' ';
        }
    }
    void source(std::ostringstream &out, const p::SourceNode &node) {
        const auto &fixed = prepared.plan().sources().at(node.parameters().source);
        if (fixed.identity.empty()) throw Unproved{};
        out << std::quoted(fixed.identity) << ' ' << fixed.empty << ' ' << bool(fixed.snapshot) << ' ';
        if (fixed.snapshot) {
            const auto &snapshot = *fixed.snapshot;
            out << std::quoted(snapshot.table_id) << ' ' << snapshot.catalog_revision << ' '
                << std::quoted(snapshot.metadata_uri) << ' ' << snapshot.snapshot_id << ' ';
        }
        const auto native = std::find_if(owner.source_bindings().begin(), owner.source_bindings().end(),
            [&](const auto &binding) { return binding.source == fixed.id; });
        require(native != owner.source_bindings().end(), "reuse fixed source has no native binding");
        out << "file-schema " << native->proxy.schema.size() << ' ';
        for (const auto &field : native->proxy.schema) {
            out << field.id << ' ' << std::quoted(field.name) << ' ' << unsigned(field.type.kind) << ' '
                << field.type.precision << ' ' << field.type.scale << ' ' << field.nullable << ' ';
            bounded(out);
        }
        out << "source-columns " << native->output_to_source_column.size() << ' ';
        for (auto ordinal : native->output_to_source_column) out << ordinal << ' ';
        out << "ranges " << fixed.ranges.size() << ' ';
        for (const auto &range : fixed.ranges) {
            out << std::quoted(range.location) << ' ' << bool(range.rows) << ' ';
            if (range.rows) out << range.rows->begin << ' ' << range.rows->end << ' ';
            bounded(out);
        }
        // Actual scan packing is part of this first proof. Never turn a multiset into a set.
        for (const auto &split : partitioned.output({node.id(),0}).source_partitions) {
            out << "split " << split.id << ' ' << split.slices.size() << ' ';
            for (const auto &slice : split.slices) {
                out << slice.range << ' ' << bool(slice.rows) << ' ';
                if (slice.rows) out << slice.rows->begin << ' ' << slice.rows->end << ' ';
                bounded(out);
            }
        }
    }
    void exchange(std::ostringstream &out, const p::ExchangeNode &node) {
        const auto &spec = node.parameters();
        if (spec.mode != p::ExchangeMode::Hash && spec.mode != p::ExchangeMode::Broadcast) throw Unproved{};
        out << unsigned(spec.mode) << ' ' << spec.buckets << ' ' << spec.keys.size() << ' ';
        for (const auto &key : spec.keys) out << key.ordinal << ' ';
        out << bool(spec.hash) << ' ';
        if (spec.hash) {
            const auto &hash = *spec.hash;
            out << std::quoted(hash.engine_version) << ' ' << std::quoted(hash.algorithm) << ' ' << std::quoted(hash.bucket_mapping) << ' ';
            out << hash.key_types.size() << ' ';
            for (const auto &type : hash.key_types) out << std::quoted(fixed_value(type)) << ' ';
            out << hash.comparisons.size() << ' ';
            for (const auto &value : hash.comparisons) comparison(out, value);
        }
    }
    void derive(const p::PhysicalNode &node) {
        const p::OutputRef ref{node.id(),node.outputs().front().port};
        outputs.emplace(ref, std::nullopt);
        try {
            std::ostringstream out;
            out << "cspark-exchange-proof-1/duckdb-v2.0.0 " << unsigned(node.kind()) << ' ';
            schema(out, node.outputs().front().columns); bounded(out);
            out << node.inputs().size() << ' ';
            for (const auto &input : node.inputs()) {
                const auto parent = outputs.at(input.producer);
                if (!parent) throw Unproved{};
                out << "parent " << *parent << ' ' << unsigned(input.kind) << ' ' << unsigned(input.domain) << ' ';
                schema(out, input.columns); bounded(out);
                out << input.bindings.size() << ' ';
                for (const auto &slot : input.bindings) out << slot.source_ordinal << ' ' << slot.target_ordinal << ' ';
            }
            out << "domain " << partitioned.output(ref).partitions.size() << ' ';
            for (auto partition : partitioned.output(ref).partitions) out << partition << ' ';
            if (node.kind() == p::PhysicalNodeKind::Source) source(out, dynamic_cast<const p::SourceNode &>(node));
            else if (node.kind() == p::PhysicalNodeKind::PartitionLocal) local(out, dynamic_cast<const p::PartitionLocalNode &>(node));
            else if (node.kind() == p::PhysicalNodeKind::Exchange) exchange(out, dynamic_cast<const p::ExchangeNode &>(node));
            else throw Unproved{};
            bounded(out);
            auto key = out.str();
            const auto found = classes.find(key);
            if (found == classes.end()) {
                bytes += key.size();
                outputs.at(ref) = classes.emplace(std::move(key), classes.size()).first->second;
            } else outputs.at(ref) = found->second;
        } catch (const Unproved &) {
            if (node.kind() == p::PhysicalNodeKind::Exchange) result.skipped.emplace(ref, "unproved-computation-layout-or-budget");
        }
    }
};
} // namespace

p::OutputProperties remap_exchange_reuse_properties(const p::OutputProperties &source,
        const p::Columns &representative, const p::Columns &requested, p::OutputRef representative_output, p::OutputRef output) {
    require(bool(representative_output.node) && bool(output.node), "reuse mapping has no output identity");
    require(representative.size() == requested.size(), "reuse output width mismatch");
    for (size_t i = 0; i < representative.size(); ++i) {
        const auto &a = representative[i], &b = requested[i];
        require(a.type.EqualsIncludingCollation(b.type) && a.nullable == b.nullable && a.role == b.role &&
            same_comparison(a.comparison,b.comparison), "reuse output type/nullability/comparison mismatch");
    }
    auto result = source;
    const auto remap = [&](p::PhysicalValueRef &key) {
        require(key.output == representative_output && key.ordinal < representative.size() && representative[key.ordinal].value == key.value,
            "reuse property has no representative output slot");
        key.output = output; key.value = requested[key.ordinal].value;
    };
    for (auto &key : result.partitioning.keys) remap(key);
    for (auto &alternative : result.proven_alternatives) for (auto &key : alternative.keys) remap(key);
    for (auto &key : result.ordering.keys) remap(key.value);
    return result;
}

ExchangeReuseAnalysis analyze_native_exchange_reuse(const NativePlanningSession &owner,
        const p::PreparedPhysicalPlan &prepared, const p::PartitionedPhysicalPlan &partitioned,
        const ExchangeReuseOptions &options) {
    require(owner.id() == prepared.plan().session() && owner.identity() == prepared.plan().identity(),
        "reuse analysis belongs to another native compilation");
    prepared.plan().validate(); p::validate_physical_rdd_graph(prepared,partitioned.graph());
    ExchangeReuseAnalysis disabled; disabled.enabled = options.enabled;
    disabled.identity = prepared.plan().identity(); disabled.session = prepared.plan().session();
    if (!options.enabled) return disabled;
    ProofBuilder builder{owner,prepared,partitioned,options};
    builder.result.identity = disabled.identity; builder.result.session = disabled.session;
    std::set<p::NodeId> done;
    std::vector<std::pair<p::NodeId,bool>> stack{{prepared.plan().result().root.node,false}};
    std::map<size_t,p::OutputRef> representatives;
    while (!stack.empty()) {
        const auto current = stack.back(); stack.pop_back();
        if (done.count(current.first)) continue;
        const auto &node = prepared.plan().node(current.first);
        if (!current.second) {
            stack.push_back({current.first,true});
            for (const auto &input : node.inputs()) if (!done.count(input.producer.node)) stack.push_back({input.producer.node,false});
            continue;
        }
        builder.derive(node); done.insert(current.first);
        if (node.kind() != p::PhysicalNodeKind::Exchange) continue;
        const p::OutputRef requested{node.id(),node.outputs().front().port};
        const auto id = builder.outputs.at(requested);
        if (!id) continue;
        const auto prior = representatives.emplace(*id,requested);
        if (prior.second) continue;
        ExchangeReuseCandidate candidate; candidate.requested = requested; candidate.representative = prior.first->second;
        const auto &a = prepared.plan().output(candidate.representative).columns, &b = node.outputs().front().columns;
        for (size_t i = 0; i < a.size(); ++i) candidate.fields.push_back({
            {candidate.representative,static_cast<uint32_t>(i),a[i].value}, {requested,static_cast<uint32_t>(i),b[i].value}});
        candidate.properties = remap_exchange_reuse_properties(prepared.properties().at(candidate.representative),a,b,candidate.representative,requested);
        builder.result.candidates.push_back(std::move(candidate));
    }
    return std::move(builder.result);
}
bool verify_native_exchange_reuse(const NativePlanningSession &owner,
        const p::PreparedPhysicalPlan &prepared, const p::PartitionedPhysicalPlan &partitioned,
        const ExchangeReuseAnalysis &claimed, const ExchangeReuseOptions &options) {
    if (!(claimed.identity == prepared.plan().identity()) || claimed.session != prepared.plan().session() ||
        claimed.enabled != options.enabled) return false;
    const auto actual = analyze_native_exchange_reuse(owner,prepared,partitioned,options);
    std::map<p::OutputRef,const ExchangeReuseCandidate *> candidates;
    for (const auto &candidate : actual.candidates) candidates.emplace(candidate.requested,&candidate);
    for (const auto &candidate : claimed.candidates) {
        const auto found = candidates.find(candidate.requested);
        if (found == candidates.end() || !(candidate.representative == found->second->representative) ||
            candidate.fields.size() != found->second->fields.size()) return false;
        for (size_t i=0;i<candidate.fields.size();++i) {
            const auto &a=candidate.fields[i], &b=found->second->fields[i];
            if (!(a.requested.output==b.requested.output) || a.requested.ordinal!=b.requested.ordinal || a.requested.value!=b.requested.value ||
                !(a.representative.output==b.representative.output) || a.representative.ordinal!=b.representative.ordinal ||
                a.representative.value!=b.representative.value) return false;
        }
    }
    return true;
}
} // namespace cspark
