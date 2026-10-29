#include "cspark/native_planning/distribution.hpp"
#include <duckdb/planner/expression/bound_columnref_expression.hpp>
#include <duckdb/planner/operator/logical_comparison_join.hpp>
#include <algorithm>
#include <stdexcept>

namespace cspark {
namespace {
bool integral(const duckdb::LogicalType &type) {
    using T = duckdb::LogicalTypeId;
    switch (type.id()) {
    case T::TINYINT: case T::SMALLINT: case T::INTEGER: case T::BIGINT:
    case T::UTINYINT: case T::USMALLINT: case T::UINTEGER: case T::UBIGINT:
        return true;
    default: return false;
    }
}
std::optional<uint32_t> field(duckdb::LogicalOperator &child, const duckdb::Expression &expression) {
    if (expression.GetExpressionClass() != duckdb::ExpressionClass::BOUND_COLUMN_REF) return {};
    const auto &ref = expression.Cast<duckdb::BoundColumnRefExpression>();
    if (ref.Depth()) return {};
    const auto bindings = child.GetColumnBindings();
    const auto found = std::find(bindings.begin(), bindings.end(), ref.Binding());
    if (found == bindings.end()) return {};
    const auto index = static_cast<uint32_t>(found - bindings.begin());
    if (index >= child.types.size() || child.types[index] != ref.GetReturnType()) return {};
    return index;
}
bool ordinary_join(duckdb::JoinType type) {
    using J = duckdb::JoinType;
    return type == J::INNER || type == J::LEFT || type == J::RIGHT || type == J::OUTER ||
        type == J::SEMI || type == J::ANTI || type == J::RIGHT_SEMI || type == J::RIGHT_ANTI;
}
void visit(duckdb::LogicalOperator &op, uint32_t buckets, std::vector<uint32_t> &path,
    std::vector<NativeOperatorRequirements> &result) {
    using O = duckdb::LogicalOperatorType;
    NativeOperatorRequirements requirements;
    requirements.path = path;
    requirements.children.resize(op.children.size(), {NativeDistributionKind::Single, 1, {}});
    // Projection and filter are row-local. No output Hash guarantee is inferred.
    if (op.type == O::LOGICAL_PROJECTION || op.type == O::LOGICAL_FILTER)
        for (auto &child : requirements.children) child = {NativeDistributionKind::Any, 1, {}};
    if (op.type == O::LOGICAL_COMPARISON_JOIN && op.children.size() == 2) {
        auto &join = op.Cast<duckdb::LogicalComparisonJoin>();
        if (ordinary_join(join.join_type)) for (const auto &condition : join.conditions) {
            if (!condition.IsComparison()) continue;
            const auto comparison = condition.GetComparisonType();
            if (comparison != duckdb::ExpressionType::COMPARE_EQUAL &&
                comparison != duckdb::ExpressionType::COMPARE_NOT_DISTINCT_FROM) continue;
            const auto &left = condition.GetLHS();
            const auto &right = condition.GetRHS();
            if (!integral(left.GetReturnType()) || left.GetReturnType() != right.GetReturnType()) continue;
            auto lhs = field(*op.children[0], left), rhs = field(*op.children[1], right);
            if (!lhs || !rhs) continue;
            // One equality key is sufficient for co-location; all predicates remain native.
            requirements.children[0] = {NativeDistributionKind::Hash, buckets, lhs};
            requirements.children[1] = {NativeDistributionKind::Hash, buckets, rhs};
            break;
        }
    }
    result.push_back(std::move(requirements));
    for (uint32_t i = 0; i < op.children.size(); ++i) {
        path.push_back(i);
        visit(*op.children[i], buckets, path, result);
        path.pop_back();
    }
}
} // namespace
std::vector<NativeOperatorRequirements> native_distribution_requirements(
    duckdb::LogicalOperator &root, uint32_t buckets) {
    if (!buckets || buckets > 4096) throw std::invalid_argument("native distribution: invalid bucket count");
    std::vector<NativeOperatorRequirements> result;
    std::vector<uint32_t> path;
    visit(root, buckets, path, result);
    return result;
}
} // namespace cspark
