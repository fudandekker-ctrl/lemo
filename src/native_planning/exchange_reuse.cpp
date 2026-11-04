#include "cspark/native_planning/physical.hpp"
#include <duckdb/common/serializer/binary_serializer.hpp>
#include <duckdb/common/serializer/memory_stream.hpp>
#include <duckdb/planner/expression/bound_columnref_expression.hpp>
#include <duckdb/planner/expression_iterator.hpp>
#include <duckdb/planner/operator/logical_comparison_join.hpp>
#include <duckdb/planner/expression/bound_constant_expression.hpp>
#include <duckdb/planner/expression/bound_conjunction_expression.hpp>
#include <duckdb/planner/expression/bound_comparison_expression.hpp>
#include <algorithm>
#include <iomanip>
#include <sstream>
#include <unordered_map>

namespace cspark {
namespace {
namespace p = physical;
namespace d = duckdb;
struct Unproved { std::string reason = "unsupported-computation-or-expression"; };
void require(bool condition, const char *message) {
    if (!condition) throw p::InvalidPhysicalPlan(message);
}
bool same_comparison(const p::ComparisonSemantics &a, const p::ComparisonSemantics &b) {
    return a.domain == b.domain && a.collation == b.collation && a.nulls_equal == b.nulls_equal && a.nans_equal == b.nans_equal && a.decoded_type == b.decoded_type;
}
void comparison(std::ostream &out, const p::ComparisonSemantics &value) {
    out << std::quoted(value.domain) << ' ' << std::quoted(value.collation) << ' '
        << value.nulls_equal << ' ' << value.nans_equal << ' ' << bool(value.decoded_type) << ' ';
    if (value.decoded_type) {
        d::MemoryStream stream;
        d::BinarySerializer::Serialize(*value.decoded_type, stream);
        out << std::quoted(std::string(reinterpret_cast<const char *>(stream.GetData()), stream.GetPosition())) << ' ';
    }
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
    NativeComputationAnalysis result;
    std::vector<d::unique_ptr<d::Expression>> canonical_expressions;
    std::unordered_map<d::hash_t,std::vector<size_t>> expression_classes;

    ProofBuilder(const NativePlanningSession &session, const p::PreparedPhysicalPlan &plan,
                 const p::PartitionedPhysicalPlan &partitions, const ExchangeReuseOptions &controls)
        : owner(session), prepared(plan), partitioned(partitions), options(controls) {}

    void bounded(std::ostringstream &out) const {
        if (static_cast<size_t>(out.tellp()) > options.maximum_signature_bytes - bytes) throw Unproved{};
    }
    void normalize(d::Expression &value, const NativeRegionInfo &region, unsigned depth) {
        if (depth >= options.maximum_expression_depth || expressions >= options.maximum_expression_nodes)
            throw Unproved{"expression-proof-budget"};
        ++expressions;
        if (value.IsVolatile() || !value.IsConsistent()) throw Unproved{"non-deterministic-expression"};
        if (value.CanThrow()) throw Unproved{"fallible-evaluation-boundary"};
        if (value.HasSubquery() || value.HasParameter() || value.IsAggregate() || value.IsWindow() ||
            value.GetExpressionClass() == d::ExpressionClass::BOUND_REF) throw Unproved{"non-local-expression-domain"};
        if (value.GetExpressionClass() == d::ExpressionClass::BOUND_COLUMN_REF) {
            auto &column = value.Cast<d::BoundColumnRefExpression>();
            if (column.Depth()) throw Unproved{"correlated-expression-domain"};
            const auto binding = std::find_if(region.bindings.begin(), region.bindings.end(), [&](const auto &b) {
                return b.direction == NativeBindingDirection::Input && b.binding == column.Binding();
            });
            require(binding != region.bindings.end(), "canonical expression has no frozen input binding");
            column.BindingMutable() = d::ColumnBinding(d::TableIndex(binding->port), d::ProjectionIndex(binding->ordinal));
        }
        d::ExpressionIterator::EnumerateChildren(value, [&](d::Expression &child) { normalize(child,region,depth+1); });
    }
    void expression(std::ostringstream &out, const d::Expression &value, const NativeRegionInfo &region, unsigned depth) {
        auto canonical = value.Copy(); normalize(*canonical,region,depth);
        // DuckDB compares complete bound function/bind-data and value semantics;
        // aliases are cosmetic. Hashes never authorize an equivalence class.
        auto &candidates = expression_classes[canonical->Hash()];
        size_t id = canonical_expressions.size();
        for (auto candidate : candidates)
            if (canonical->Equals(*canonical_expressions[candidate])) { id = candidate; break; }
        if (id == canonical_expressions.size()) {
            try { bytes += fixed_value(*canonical).size(); }
            catch (const d::SerializationException &) { throw Unproved{"expression-serialization-unavailable"}; }
            catch (const d::NotImplementedException &) { throw Unproved{"expression-serialization-unavailable"}; }
            if (bytes > options.maximum_signature_bytes) throw Unproved{};
            candidates.push_back(id); canonical_expressions.push_back(std::move(canonical));
        }
        out << "expression " << id << ' '; bounded(out);
    }
    void join(std::ostringstream &out, const p::PhysicalNode &node) {
        const auto &spec = node.kind() == p::PhysicalNodeKind::BroadcastJoin ?
            dynamic_cast<const p::BroadcastJoinNode &>(node).parameters().join :
            dynamic_cast<const p::HashPartitionedJoinNode &>(node).parameters();
        out << "layout " << spec.buckets << ' ';
        const auto &hash = spec.hash;
        out << std::quoted(hash.engine_version) << ' ' << std::quoted(hash.algorithm) << ' ' << std::quoted(hash.bucket_mapping) << ' ';
        for (const auto &type : hash.key_types) out << std::quoted(fixed_value(type)) << ' ';
        for (const auto &value : hash.comparisons) comparison(out,value);
        out << "keys " << spec.keys.size() << ' ';
        for (const auto &key : spec.keys) out << key.left.ordinal << ' ' << key.right.ordinal << ' ' << unsigned(key.equality) << ' ';
        const auto &region = owner.region(spec.predicate);
        require(region.node == node.id() && region.inputs.size() == 2, "canonical Join region mismatch");
        auto copy = owner.copy_region(spec.predicate);
        if (copy.root->type != d::LogicalOperatorType::LOGICAL_COMPARISON_JOIN ||
            copy.root->HasSideEffects() || copy.root->HasVolatileExpressions()) throw Unproved{};
        auto &join = copy.root->Cast<d::LogicalComparisonJoin>();
        if (!join.duplicate_eliminated_columns.empty() || !join.mark_types.empty()) throw Unproved{};
        out << unsigned(spec.type) << ' ' << unsigned(join.join_type) << ' ' << join.conditions.size() << ' ';
        for (const auto &condition : join.conditions) {
            out << condition.IsComparison() << ' ';
            if (condition.IsComparison()) {
                out << unsigned(condition.GetComparisonType()) << ' ';
                expression(out,condition.GetLHS(),region,0); expression(out,condition.GetRHS(),region,0);
            } else expression(out,condition.GetJoinExpression(),region,0);
        }
        out << "outputs ";
        for (size_t i = 0; i < node.outputs().front().columns.size(); ++i) {
            const auto output = std::find_if(region.bindings.begin(),region.bindings.end(),[&](const auto &b) {
                return b.direction == NativeBindingDirection::Output && b.ordinal == i;
            });
            require(output != region.bindings.end(), "canonical Join output binding missing");
            const auto input = std::find_if(region.bindings.begin(),region.bindings.end(),[&](const auto &b) {
                return b.direction == NativeBindingDirection::Input && b.binding == output->binding;
            });
            if (input == region.bindings.end()) throw Unproved{};
            out << input->port << ' ' << input->ordinal << ' ';
        }
        if (node.kind() == p::PhysicalNodeKind::BroadcastJoin) {
            const auto &roles = dynamic_cast<const p::BroadcastJoinNode &>(node).parameters();
            out << "roles " << roles.build_port << ' ' << roles.probe_port << ' ';
        }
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
                << field.type.precision << ' ' << field.type.scale << storage_type_suffix(field.type) << ' ' << field.nullable << ' ';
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
                if (!parent) throw Unproved{"unproved-ancestor/" + result.skipped.at(input.producer)};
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
            else if (node.kind() == p::PhysicalNodeKind::HashPartitionedJoin || node.kind() == p::PhysicalNodeKind::BroadcastJoin) join(out,node);
            else throw Unproved{};
            bounded(out);
            auto key = out.str();
            const auto found = classes.find(key);
            if (found == classes.end()) {
                bytes += key.size();
                outputs.at(ref) = classes.emplace(std::move(key), classes.size()).first->second;
            } else outputs.at(ref) = found->second;
            result.classes.emplace(ref,*outputs.at(ref));
        } catch (const Unproved &unsupported) {
            result.skipped.emplace(ref,unsupported.reason);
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

NativeComputationAnalysis analyze_native_computations(const NativePlanningSession &owner,
        const p::PreparedPhysicalPlan &prepared, const p::PartitionedPhysicalPlan &partitioned,
        const ExchangeReuseOptions &options) {
    require(owner.id() == prepared.plan().session() && owner.identity() == prepared.plan().identity(),
        "reuse analysis belongs to another native compilation");
    prepared.plan().validate(); p::validate_physical_rdd_graph(prepared,partitioned.graph());
    ProofBuilder builder{owner,prepared,partitioned,options};
    std::set<p::NodeId> done;
    std::vector<std::pair<p::NodeId,bool>> stack{{prepared.plan().result().root.node,false}};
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
    }
    return std::move(builder.result);
}
ExchangeReuseAnalysis analyze_native_exchange_reuse(const NativePlanningSession &owner,
        const p::PreparedPhysicalPlan &prepared, const p::PartitionedPhysicalPlan &partitioned,
        const ExchangeReuseOptions &options) {
    ExchangeReuseAnalysis result; result.enabled = options.enabled;
    result.identity = prepared.plan().identity(); result.session = prepared.plan().session();
    if (!options.enabled) return result;
    const auto canonical = analyze_native_computations(owner,prepared,partitioned,options);
    std::map<size_t,p::OutputRef> representatives;
    for (const auto &entry : canonical.skipped)
        if (prepared.plan().node(entry.first.node).kind() == p::PhysicalNodeKind::Exchange)
            result.skipped.emplace(entry);
    for (const auto &entry : canonical.classes) {
        const auto requested = entry.first;
        if (prepared.plan().node(requested.node).kind() != p::PhysicalNodeKind::Exchange) continue;
        const auto prior = representatives.emplace(entry.second,requested);
        if (prior.second) continue;
        ExchangeReuseCandidate candidate; candidate.requested = requested; candidate.representative = prior.first->second;
        const auto &a = prepared.plan().output(candidate.representative).columns, &b = prepared.plan().output(requested).columns;
        for (size_t i = 0; i < a.size(); ++i) candidate.fields.push_back({
            {candidate.representative,static_cast<uint32_t>(i),a[i].value}, {requested,static_cast<uint32_t>(i),b[i].value}});
        candidate.properties = remap_exchange_reuse_properties(prepared.properties().at(candidate.representative),a,b,candidate.representative,requested);
        result.candidates.push_back(std::move(candidate));
    }
    return result;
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
