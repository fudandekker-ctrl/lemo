// C++ adaptation of Spark 4.0.1, commit
// 29434ea766b0fc3c3bf6eaadb43a8f931133649e, NormalizeFloatingNumbers.scala:61-164.
#include "cspark/catalyst/optimizer/normalize_floating_numbers.hpp"
#include "cspark/catalyst/expressions/constraint_expressions.hpp"
#include "cspark/catalyst/expressions/boolean_expressions.hpp"
#include "cspark/catalyst/expressions/named_expression.hpp"
#include "cspark/catalyst/planning/patterns.hpp"
#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"
#include <algorithm>
#include <typeinfo>

namespace cspark::catalyst {
bool NormalizeFloatingNumbers::need_normalize_type(const duckdb::LogicalType &type) {
    using Id = duckdb::LogicalTypeId;
    if (type.id() == Id::FLOAT || type.id() == Id::DOUBLE) return true;
    if (duckdb::StructType::IsStruct(type)) {
        for (duckdb::idx_t i = 0; i < duckdb::StructType::GetChildCount(type); ++i)
            if (need_normalize_type(duckdb::StructType::GetChildType(type, i))) return true;
    }
    if (type.id() == Id::LIST) return need_normalize_type(duckdb::ListType::GetChildType(type));
    if (type.id() == Id::ARRAY) return need_normalize_type(duckdb::ArrayType::GetChildType(type));
    if (type.id() == Id::MAP) return need_normalize_type(duckdb::MapType::ValueType(type));
    return false;
}
bool NormalizeFloatingNumbers::need_normalize(const Expression::Ptr &expression) {
    if (!expression) throw std::invalid_argument("NormalizeFloatingNumbers null expression");
    return !dynamic_cast<const KnownFloatingPointNormalized *>(expression.get()) &&
        need_normalize_type(expression->data_type());
}
Expression::Ptr NormalizeFloatingNumbers::normalize(const Expression::Ptr &expression) const {
    if (!need_normalize(expression)) return expression;
    if (const auto alias = std::dynamic_pointer_cast<const Alias>(expression))
        return alias->with_new_children({normalize(alias->child())});
    const auto &type = expression->data_type();
    if (!type.EqualsIncludingCollation(duckdb::LogicalType::FLOAT) &&
        !type.EqualsIncludingCollation(duckdb::LogicalType::DOUBLE))
        throw UnsupportedNormalizeFloatingNumbersPath("NormalizeFloatingNumbers complex floating key is not qualified: " + type.ToString());
    if (!bindings_.bind_normalize)
        throw UnsupportedNormalizeFloatingNumbersPath("NormalizeFloatingNumbers requires native normalizer binding");
    return CurrentOrigin::with_origin(expression->origin(), [&]() -> Expression::Ptr {
        auto request = std::make_shared<NormalizeNaNAndZero>(expression);
        auto bound = bindings_.bind_normalize(request);
        if (!bound || typeid(*bound) != typeid(NormalizeNaNAndZero) || bound->child() != expression ||
            !bound->data_type().EqualsIncludingCollation(type) || !same_type_annotations(bound->type_annotations(),expression->type_annotations()) ||
            !bound->binding_matches_input() || !bound->resolved())
            throw UnsupportedNormalizeFloatingNumbersPath("NormalizeFloatingNumbers invalid native normalizer result");
        bound->copy_tags_from(*expression);
        auto result = std::make_shared<KnownFloatingPointNormalized>(bound);
        result->copy_tags_from(*expression);
        return result;
    });
}
LogicalPlan::Ptr NormalizeFloatingNumbers::apply(const LogicalPlan::Ptr &plan) const {
    if (!plan) throw std::invalid_argument("NormalizeFloatingNumbers null plan");
    return plan->transform_with_pruning([](const TreePatternBits &bits) {
        return bits.contains_pattern(TreePattern::WINDOW) || bits.contains_pattern(TreePattern::JOIN);
    }, unknown_rule_id, [&](const LogicalPlan::Ptr &node) -> std::optional<LogicalPlan::Ptr> {
        if (const auto window = std::dynamic_pointer_cast<const Window>(node)) {
            if (!std::any_of(window->partition_spec().begin(), window->partition_spec().end(), need_normalize)) return {};
            Expression::Children keys;
            for (const auto &key : window->partition_spec()) keys.push_back(normalize(key));
            auto result = CurrentOrigin::with_origin(window->origin(), [&] {
                return std::make_shared<Window>(window->window_expressions(), std::move(keys), window->order_spec(), window->child(), window->hint());
            });
            result->copy_tags_from(*window);
            return result;
        }
        if (const auto join = std::dynamic_pointer_cast<const Join>(node)) {
            const auto keys = ExtractEquiJoinKeys::unapply(*join, bindings_.default_literal);
            if (!keys || !std::any_of(keys->left_keys.begin(), keys->left_keys.end(), need_normalize)) return {};
            if (!bindings_.bind_comparison)
                throw UnsupportedNormalizeFloatingNumbersPath("NormalizeFloatingNumbers requires native equality binding");
            Expression::Children left, right;
            for (const auto &key : keys->left_keys) left.push_back(normalize(key));
            for (const auto &key : keys->right_keys) right.push_back(normalize(key));
            if (left.size() != right.size() || left.empty()) throw std::logic_error("NormalizeFloatingNumbers extracted key arity");
            return CurrentOrigin::with_origin(join->origin(), [&]() -> LogicalPlan::Ptr {
                Expression::Children conditions;
                for (size_t i = 0; i < left.size(); ++i) {
                    auto request = std::make_shared<EqualTo>(left[i], right[i]);
                    auto bound = bindings_.bind_comparison(request);
                    if (!bound || typeid(*bound) != typeid(EqualTo) || bound->left() != left[i] || bound->right() != right[i] ||
                        !bound->data_type().EqualsIncludingCollation(duckdb::LogicalType::BOOLEAN) ||
                        !bound->binding_matches_input() || !bound->resolved())
                        throw UnsupportedNormalizeFloatingNumbersPath("NormalizeFloatingNumbers invalid native equality result");
                    conditions.push_back(bound);
                }
                if (keys->other_condition) conditions.push_back(*keys->other_condition);
                Expression::Ptr condition = conditions.front();
                for (size_t i = 1; i < conditions.size(); ++i) condition = std::make_shared<And>(condition, conditions[i]);
                auto result = std::make_shared<Join>(join->left(), join->right(), join->join_type(), condition, join->hint());
                result->copy_tags_from(*join);
                return result;
            });
        }
        return {};
    });
}
} // namespace cspark::catalyst
