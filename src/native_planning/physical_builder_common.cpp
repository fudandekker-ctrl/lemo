#include "physical_builder.hpp"
#include "cspark/native_planning/hash_contract.hpp"
#include "cspark/plan/physical_nodes.hpp"
#include <duckdb/main/database.hpp>
#include "cspark/native_planning/fragment.hpp"
#include "cspark/native_planning/state.hpp"
#include <duckdb/catalog/catalog.hpp>
#include <duckdb/catalog/catalog_entry/scalar_function_catalog_entry.hpp>
#include <duckdb/planner/expression/bound_constant_expression.hpp>
#include <duckdb/planner/expression/bound_function_expression.hpp>
#include <duckdb/planner/expression/bound_operator_expression.hpp>
#include <duckdb/planner/expression/bound_comparison_expression.hpp>
#include <duckdb/planner/expression/bound_cast_expression.hpp>
#include <duckdb/function/cast/cast_function_set.hpp>
#include <duckdb/function/window_function.hpp>
#include <duckdb/planner/logical_operator_visitor.hpp>
#include <duckdb/planner/expression/bound_columnref_expression.hpp>
#include <duckdb/function/aggregate/distributive_functions.hpp>
#include <duckdb/function/scalar/system_functions.hpp>
#include <duckdb/function/scalar/generic_common.hpp>
#include <duckdb/function/scalar/compressed_materialization_utils.hpp>
#include <duckdb/planner/expression/bound_aggregate_expression.hpp>
#include <atomic>
#include <limits>

namespace cspark::native_physical {
namespace d = duckdb;
namespace p = physical;
void require(bool condition, const std::string &message) {
    if (!condition) throw p::InvalidPhysicalPlan(message);
}
void bind_region_inputs(NativeRegionInfo &info, const p::NodeDescription &description,
        d::LogicalOperator &root) {
    for (const auto &input : info.inputs) {
        d::LogicalOperator *proxy = nullptr;
        std::function<void(d::LogicalOperator &)> find_proxy = [&](d::LogicalOperator &op) {
            if (op.type == d::LogicalOperatorType::LOGICAL_GET) {
                const auto sources = native_fragment_sources(op);
                if (sources.size() == 1 && sources.front().port == input.proxy.port) {
                    require(!proxy, "Range proxy occurs more than once");
                    proxy = &op;
                }
            }
            for (auto &child : op.children) find_proxy(*child);
        };
        find_proxy(root);
        require(proxy, "Range region has no declared input proxy");

        const auto bindings = proxy->GetColumnBindings();
        const auto &columns = description.inputs.at(input.port).columns;
        require(bindings.size() == columns.size(), "Range input proxy width differs");
        for (size_t i = 0; i < columns.size(); ++i) {
            const auto ordinal = static_cast<uint32_t>(i);
            info.bindings.push_back({info.ref, {input.producer, ordinal, columns[i].value},
                bindings[i], NativeBindingDirection::Input, input.port, ordinal});
        }
    }
}
[[noreturn]] void unavailable(const std::string &message) {
    throw p::PhysicalCapabilityUnavailable("native physical session: " + message);
}
void remap_expression_bindings_once(d::LogicalOperator &op,
        const d::column_binding_map_t<d::ColumnBinding> &bindings) {
    struct Replacer final : d::LogicalOperatorVisitor {
        explicit Replacer(const d::column_binding_map_t<d::ColumnBinding> &bindings) : bindings_(bindings) {}
        void apply(d::LogicalOperator &op) { VisitOperatorExpressions(op); }
    private:
        d::unique_ptr<d::Expression> VisitReplace(d::BoundColumnRefExpression &expression,
                d::unique_ptr<d::Expression> *) override {
            // Old and new IDs are separate namespaces, even when numerically
            // equal. Resolve the original reference once, never transitively.
            const auto found=bindings_.find(expression.Binding());
            if(found!=bindings_.end())expression.BindingMutable()=found->second;
            return nullptr;
        }
        const d::column_binding_map_t<d::ColumnBinding> &bindings_;
    } replace(bindings);
    replace.apply(op);
}
bool intrinsic_nonnull(const d::Expression &expression) {
    if (expression.GetExpressionClass() == d::ExpressionClass::BOUND_CONSTANT)
        return !expression.Cast<d::BoundConstantExpression>().GetValue().IsNull();
    if (expression.GetExpressionClass() == d::ExpressionClass::BOUND_FUNCTION) {
        const auto &function = expression.Cast<d::BoundFunctionExpression>();
        const auto name = function.Function().GetName().GetIdentifierName();
        const auto &children = function.GetChildren();
        if ((name == "greatest" || name == "least") && expression.GetReturnType().IsNumeric()) {
            for (const auto &child : children)
                if (child->GetReturnType() == expression.GetReturnType() && intrinsic_nonnull(*child)) return true;
        }
        if (name == "concat_ws" && expression.GetReturnType() == d::LogicalType::VARCHAR && !children.empty())
            return children.front()->GetReturnType() == d::LogicalType::VARCHAR && intrinsic_nonnull(*children.front());
    }
    if (expression.GetReturnType() != d::LogicalType::BOOLEAN) return false;
    const auto type = expression.GetExpressionType();
    if (d::BoundComparisonExpression::IsComparison(expression))
        return type == d::ExpressionType::COMPARE_DISTINCT_FROM || type == d::ExpressionType::COMPARE_NOT_DISTINCT_FROM;
    if (expression.GetExpressionClass() == d::ExpressionClass::BOUND_OPERATOR && type == d::ExpressionType::OPERATOR_NOT) {
        const auto &children = expression.Cast<d::BoundOperatorExpression>().GetChildren();
        return children.size() == 1 && intrinsic_nonnull(*children.front());
    }
    return false;
}
namespace {
const d::BoundAggregateExpression &builtin_count_export() {
    static const auto expression = d::ExportAggregateFunction::Bind(d::make_uniq<d::BoundAggregateExpression>(
        d::BoundAggregateFunction(d::CountStarFun::GetFunction()), d::vector<d::unique_ptr<d::Expression>>{},
        nullptr, nullptr, d::AggregateType::NON_DISTINCT));
    return *expression;
}
bool count_state_type(const d::LogicalType &type) {
    static const auto identity = native_state_type_identity(builtin_count_export().GetReturnType());
    return type.IsAggregateState() && native_state_type_identity(type) == identity;
}
}
// State metadata alone does not prove validity: only native producers establish
// a non-NULL state. In particular, an outer Join may still null-extend it.
bool aggregate_nonnull(const d::BoundAggregateExpression &call) {
    const auto &function = call.Function();
    const auto name = function.GetName().GetIdentifierName();
    if (call.GetReturnType() == d::LogicalType::BIGINT && (name == "count" || name == "count_star")) return true;
    if (!count_state_type(call.GetReturnType())) return false;
    const auto &count = builtin_count_export().Function();
    if (function.GetStateInitCallback() != count.GetStateInitCallback() ||
        function.GetStateSizeCallback() != count.GetStateSizeCallback()) return false;
    const auto finalize = function.GetStateFinalizeCallback();
    return (call.StateExportMode() == d::AggregateStateExportMode::STATE_EXPORT &&
            finalize == builtin_count_export().Function().GetStateFinalizeCallback()) ||
        (name == "combine_aggr" && finalize == d::CombineAggrFun::GetFunction().GetStateFinalizeCallback());
}
d::shared_ptr<const d::ScalarFunction> count_finalizer_definition(d::ClientContext &context) {
    auto &entry = d::Catalog::GetEntry<d::ScalarFunctionCatalogEntry>(
        context, d::QualifiedName("system", "main", d::Identifier("finalize")));
    return entry.functions.GetFunctionByArguments(context, {builtin_count_export().GetReturnType()});
}
bool builtin_count_state_finalize(const d::Expression &expression,
    const d::shared_ptr<const d::ScalarFunction> &builtin) {
    if (expression.GetExpressionClass() != d::ExpressionClass::BOUND_FUNCTION ||
        expression.GetReturnType() != d::LogicalType::BIGINT) return false;
    const auto &call = expression.Cast<d::BoundFunctionExpression>();
    const auto &function = call.Function();
    if (!builtin || function.GetDefinition() != builtin || call.GetChildren().size() != 1 ||
        !count_state_type(call.GetChildren()[0]->GetReturnType())) return false;
    using Callback = void (*)(d::DataChunk &, d::ExpressionState &, d::Vector &);
    const auto actual = function.GetFunctionCallback();
    const auto expected = builtin->GetFunctionCallback();
    if (actual.target_type() != expected.target_type()) return false;
    const auto a = actual.target<Callback>(), b = expected.target<Callback>();
    // Hidden DuckDB RTTI on Apple Silicon can prevent extracting either function
    // pointer. Both callable types still compare within the DuckDB image, and
    // DuckDB's finalize binder retains the catalog definition's execution callback.
    return a && b ? *a == *b : !a && !b;
}
bool proven_integral_compression_cast(const d::Expression &expression) {
    if (expression.GetExpressionClass() != d::ExpressionClass::BOUND_FUNCTION) return false;
    const auto &call = expression.Cast<d::BoundFunctionExpression>();
    return d::CMUtils::GetExpressionType(call) == d::CMExpressionType::CAST &&
        call.GetChildren().size() == 1 &&
        call.GetChildren()[0]->GetExpressionClass() == d::ExpressionClass::BOUND_COLUMN_REF &&
        d::TypeIsIntegral(call.GetReturnType().InternalType()) &&
        d::TypeIsIntegral(call.GetChildren()[0]->GetReturnType().InternalType());
}
bool builtin_integer_narrowing(const d::Expression &expression) {
    if (!d::BoundCastExpression::IsCast(expression)) return false;
    const auto &cast = expression.Cast<d::BoundFunctionExpression>();
    if (!d::BoundCastExpression::HasValidBindData(cast) || d::BoundCastExpression::IsTryCast(cast) ||
        d::BoundCastExpression::SourceType(cast) != d::LogicalType::BIGINT ||
        cast.GetReturnType() != d::LogicalType::INTEGER) return false;
    static const auto builtin = [] {
        d::CastFunctionSet casts; d::GetCastFunctionInput input;
        return casts.GetCastFunction(d::LogicalType::BIGINT, d::LogicalType::INTEGER, input);
    }();
    const auto &bound = d::BoundCastExpression::GetBoundCast(cast);
    return bound.Equals(builtin) && !bound.GetCastData() && !bound.HasInitLocalState();
}
bool window_nonnull(const d::BoundWindowExpression &window) {
    const auto &type = window.GetReturnType();
    const auto &aggregate = window.AggregateFunction();
    if (aggregate && type == d::LogicalType::BIGINT) {
        const auto name = aggregate->GetName().GetIdentifierName();
        if (name == "count" || name == "count_star") return true;
    }
    const auto &ranking = window.WindowFunction();
    if (!ranking) return false;
    const auto name = ranking->GetName().GetIdentifierName();
    return (ranking->window_enum == d::ExpressionType::WINDOW_ROW_NUMBER && name == "row_number" && type == d::LogicalType::BIGINT) ||
        (type == d::LogicalType::DOUBLE &&
         ((ranking->window_enum == d::ExpressionType::WINDOW_PERCENT_RANK && name == "percent_rank") ||
          (ranking->window_enum == d::ExpressionType::WINDOW_CUME_DIST && name == "cume_dist")));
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
NativePlanningOptions binding_options(const PhysicalBuildOptions &options) {
    NativePlanningOptions result;
    result.optimizer = options.optimizer;
    result.source_layout = options.source_layout;
    result.join_strategy = JoinStrategy::Shuffle;
    // No source partitioner, Join selector or Stage policy belongs to W02.
    return result;
}

// Region closure decisions must know whether an exposed edge can be
// materialized. Keep this capability check separate from in-memory typing.
void check_materialized_types(const d::vector<d::LogicalType> &types) {
    for (const auto &type : types) (void)encode_duckdb_type(type);
}
// Private states retain native identity; Shuffle wires use native columns.
d::vector<d::LogicalType> boundary_types(d::LogicalOperator &op) {
    auto types = op.types;
    for (auto &type : types) type = native_boundary_storage_type(type);
    return types;
}
p::ValueRole boundary_role(const d::LogicalType &type) {
    return type.IsAggregateState() ? p::ValueRole::AggregateState :
        native_value_codec_type(type) ? p::ValueRole::NativeValue : p::ValueRole::Business;
}
p::ComparisonSemantics comparison(const d::LogicalType &type) {
    p::ComparisonSemantics result;
    result.domain = "duckdb-v2.0.0:" + (native_value_codec_type(type) ? native_value_type_identity(type) : type.ToString());
    if (!type.IsAggregateState() && (type.id() == d::LogicalTypeId::HUGEINT || type.id() == d::LogicalTypeId::UHUGEINT)) result.decoded_type = type;
    if (type.id() == d::LogicalTypeId::VARCHAR) result.collation = d::StringType::GetCollation(type);
    result.nans_equal = type.id() == d::LogicalTypeId::FLOAT || type.id() == d::LogicalTypeId::DOUBLE;
    return result;
}
NativeHashContract::NativeHashContract(std::vector<d::LogicalType> key_types)
    : contract_([&] {
        p::HashContract result{d::DuckDB::LibraryVersion(),"duckdb_hash","unsigned_hash_modulo",std::move(key_types),{}};
        for (const auto &type:result.key_types) result.comparisons.push_back(comparison(type));
        return result;
    }()) {}
bool NativeHashContract::equals(const NativeHashContract &other) const {
    return p::same_hash_contract(contract_,other.contract_);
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
}
