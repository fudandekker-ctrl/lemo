// C++ adaptation of Spark 4.0.1, commit
// 29434ea766b0fc3c3bf6eaadb43a8f931133649e, NormalizeFloatingNumbers.scala:61-164.
#include "lemo/catalyst/optimizer/normalize_floating_numbers.hpp"
#include "lemo/catalyst/expressions/complex_type_creator.hpp"
#include "lemo/catalyst/expressions/complex_type_extractors.hpp"
#include "lemo/catalyst/expressions/conditional_expressions.hpp"
#include "lemo/catalyst/expressions/coalesce.hpp"
#include "lemo/catalyst/expressions/higher_order_functions.hpp"
#include "lemo/catalyst/expressions/constraint_expressions.hpp"
#include "lemo/catalyst/expressions/boolean_expressions.hpp"
#include "lemo/catalyst/expressions/null_expressions.hpp"
#include "lemo/catalyst/expressions/named_expression.hpp"
#include "lemo/catalyst/planning/patterns.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include <algorithm>
#include <typeinfo>

namespace lemo::catalyst {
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
    return !dynamic_cast<const KnownFloatingPointNormalized *>([&] { const auto planning_checked_borrow = expression; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()) &&
        need_normalize_type(expression->data_type());
}
Expression::Ptr NormalizeFloatingNumbers::normalize(const Expression::Ptr &expression) const {
    if (!need_normalize(expression)) return expression;
    if (const auto alias = CurrentAccess::get().cast<const Alias>(expression))
        return alias->with_new_children({normalize(alias->child())});
    const auto &type = expression->data_type();
    auto preserve = [&](const Expression::Ptr &replacement) -> Expression::Ptr {
        replacement->copy_tags_from(*expression);
        return replacement;
    };
    auto normalize_children = [&] {
        Expression::Children children;
        for (const auto &child : expression->children()) children.push_back(normalize(child));
        return children;
    };
    // Source constructor cases precede the scalar and conditional cases.
    if (const auto structure = CurrentAccess::get().cast<const CreateNamedStruct>(expression)) {
        if (!bindings().bind_named_struct)
            throw UnsupportedNormalizeFloatingNumbersPath("NormalizeFloatingNumbers requires native named struct binding");
        return CurrentOrigin::with_origin(expression->origin(), [&]() -> Expression::Ptr {
            auto children = normalize_children();
            auto request = [&] { auto access = CurrentAccess::get(); return NodeFactory<CreateNamedStruct>::make(access, children); }();
            auto bound = bindings().bind_named_struct(request);
            if (!bound || typeid(*bound) != typeid(CreateNamedStruct) || bound->children().to_vector() != children ||
                !bound->binding_matches_input() || !bound->resolved() ||
                !bound->data_type().EqualsIncludingCollation(type) ||
                !same_type_annotations(bound->type_annotations(), expression->type_annotations()))
                throw UnsupportedNormalizeFloatingNumbersPath("NormalizeFloatingNumbers invalid native named struct result");
            return preserve(bound);
        });
    }
    if (const auto array = CurrentAccess::get().cast<const CreateArray>(expression))
        return CurrentOrigin::with_origin(expression->origin(), [&] {
            return preserve([&] { auto access = CurrentAccess::get(); return NodeFactory<CreateArray>::make(access, normalize_children(), array->use_string_type_when_empty()); }());
        });
    if (const auto map = CurrentAccess::get().cast<const CreateMap>(expression))
        return CurrentOrigin::with_origin(expression->origin(), [&] {
            return preserve([&] { auto access = CurrentAccess::get(); return NodeFactory<CreateMap>::make(access, normalize_children(), map->use_string_type_when_empty()); }());
        });
    if (type.EqualsIncludingCollation(duckdb::LogicalType::FLOAT) ||
        type.EqualsIncludingCollation(duckdb::LogicalType::DOUBLE)) {
        if (!bindings().bind_normalize)
            throw UnsupportedNormalizeFloatingNumbersPath("NormalizeFloatingNumbers requires native normalizer binding");
        return CurrentOrigin::with_origin(expression->origin(), [&]() -> Expression::Ptr {
            auto request = [&] { auto access = CurrentAccess::get(); return NodeFactory<NormalizeNaNAndZero>::make(access, expression); }();
            auto bound = bindings().bind_normalize(request);
            if (!bound || typeid(*bound) != typeid(NormalizeNaNAndZero) || bound->child() != expression ||
                !bound->data_type().EqualsIncludingCollation(type) || !same_type_annotations(bound->type_annotations(),expression->type_annotations()) ||
                !bound->binding_matches_input() || !bound->resolved())
                throw UnsupportedNormalizeFloatingNumbersPath("NormalizeFloatingNumbers invalid native normalizer result");
            bound->copy_tags_from(*expression);
            auto result = [&] { auto access = CurrentAccess::get(); return NodeFactory<KnownFloatingPointNormalized>::make(access, bound); }();
            result->copy_tags_from(*expression);
            return result;
        });
    }
    if (const auto conditional = CurrentAccess::get().cast<const If>(expression))
        return CurrentOrigin::with_origin(expression->origin(), [&] {
            auto true_value = normalize(conditional->true_value());
            auto false_value = normalize(conditional->false_value());
            return preserve([&] { auto access = CurrentAccess::get(); return NodeFactory<If>::make(access, conditional->predicate(), std::move(true_value), std::move(false_value)); }());
        });
    if (const auto cases = CurrentAccess::get().cast<const CaseWhen>(expression))
        return CurrentOrigin::with_origin(expression->origin(), [&] {
            CaseWhen::Branches branches;
            for (const auto &branch : cases->branches()) branches.emplace_back(branch.first, normalize(branch.second));
            auto fallback = cases->else_value() ? normalize(cases->else_value()) : Expression::Ptr{};
            return preserve([&] { auto access = CurrentAccess::get(); return NodeFactory<CaseWhen>::make(access, std::move(branches), std::move(fallback)); }());
        });
    if (CurrentAccess::get().cast<const Coalesce>(expression))
        return CurrentOrigin::with_origin(expression->origin(), [&] {
            return preserve([&] { auto access = CurrentAccess::get(); return NodeFactory<Coalesce>::make(access, normalize_children()); }());
        });
    if (duckdb::StructType::IsStruct(type)) {
        const auto native = bindings();
        if (!native.qualify_struct_decomposition || !native.qualify_struct_decomposition(expression))
            throw UnsupportedNormalizeFloatingNumbersPath("NormalizeFloatingNumbers complex floating key is not qualified: " + type.ToString());
        if (!expression->resolved() || !native.bind_named_struct)
            throw UnsupportedNormalizeFloatingNumbersPath("NormalizeFloatingNumbers generic struct requires resolved input and native named struct binding");
        return CurrentOrigin::with_origin(expression->origin(), [&]() -> Expression::Ptr {
            auto access = CurrentAccess::get();
            const auto facts = expression->type_annotations();
            validate_type_annotations(type, facts);
            Expression::Children fields;
            for (duckdb::idx_t i = 0; i < duckdb::StructType::GetChildCount(type); ++i) {
                if (!facts && type.id() == duckdb::LogicalTypeId::TUPLE)
                    throw UnsupportedNormalizeFloatingNumbersPath("NormalizeFloatingNumbers tuple requires positional field metadata");
                const auto name = facts ? facts->fields().at(i).name :
                    duckdb::StructType::GetChildName(type, i).GetIdentifierName();
                fields.push_back(NodeFactory<Literal>::make(access, duckdb::Value(name)));
                fields.push_back(normalize(NodeFactory<GetStructField>::make(access, expression, static_cast<int32_t>(i))));
            }
            const auto request = NodeFactory<CreateNamedStruct>::make(access, fields);
            const auto structure = native.bind_named_struct(request);
            if (!structure || typeid(*structure) != typeid(CreateNamedStruct) || structure->children().to_vector() != fields ||
                !structure->binding_matches_input() || !structure->resolved() ||
                !structure->data_type().EqualsIncludingCollation(type))
                throw UnsupportedNormalizeFloatingNumbersPath("NormalizeFloatingNumbers invalid native generic struct result");
            Expression::Ptr value = structure;
            // Source uses the rebuilt struct's field NULL facts. Avoid adding
            // an If to a non-NULL parent, including nested struct fields.
            if (expression->nullable())
                value = NodeFactory<If>::make(access, NodeFactory<IsNull>::make(access, expression),
                    NodeFactory<Literal>::make(access, duckdb::Value(structure->data_type()), structure->type_annotations()), structure);
            return preserve(NodeFactory<KnownFloatingPointNormalized>::make(access, std::move(value)));
        });
    }
    if (type.id() == duckdb::LogicalTypeId::LIST || type.id() == duckdb::LogicalTypeId::MAP) {
        if (!expression->resolved())
            throw UnsupportedNormalizeFloatingNumbersPath("NormalizeFloatingNumbers collection input must be resolved");
        return CurrentOrigin::with_origin(expression->origin(), [&]() -> Expression::Ptr {
            auto access = CurrentAccess::get();
            const auto facts = expression->type_annotations();
            validate_type_annotations(type, facts);
            const bool contains_null = !facts || facts->contains_null().value_or(true);
            const auto variable = [&](const duckdb::LogicalType &variable_type,
                                      const TypeAnnotationsPtr &annotations) {
                return NodeFactory<NamedLambdaVariable>::make(access, "arg", variable_type, contains_null,
                    ExprId::new_expr_id(), NodeFactory<LambdaVariableIdentity>::make(access), annotations);
            };
            Expression::Ptr transformed;
            if (type.id() == duckdb::LogicalTypeId::LIST) {
                const auto element_facts = facts ? facts->children().at(0) : TypeAnnotationsPtr{};
                auto element = variable(duckdb::ListType::GetChildType(type), element_facts);
                auto function = NodeFactory<LambdaFunction>::make(access, normalize(element), LambdaFunction::Arguments{element});
                transformed = NodeFactory<ArrayTransform>::make(access, expression, std::move(function));
            } else {
                const auto key_facts = facts ? facts->children().at(0) : TypeAnnotationsPtr{};
                const auto value_facts = facts ? facts->children().at(1) : TypeAnnotationsPtr{};
                // NormalizeFloatingNumbers.scala uses containsNull for both
                // internal variables, unlike TransformValues.bindInternal's
                // unbound-lambda key contract. Preserve that source choice.
                auto key = variable(duckdb::MapType::KeyType(type), key_facts);
                auto value = variable(duckdb::MapType::ValueType(type), value_facts);
                auto function = NodeFactory<LambdaFunction>::make(access, normalize(value), LambdaFunction::Arguments{key, value});
                transformed = NodeFactory<TransformValues>::make(access, expression, std::move(function));
            }
            if (!transformed->resolved() || !transformed->check_input_data_types().is_success() ||
                !transformed->data_type().EqualsIncludingCollation(type) ||
                !same_type_annotations(transformed->type_annotations(), facts) ||
                transformed->nullable() != expression->nullable())
                throw UnsupportedNormalizeFloatingNumbersPath("NormalizeFloatingNumbers collection result does not preserve its resolved type/annotations/NULL contract");
            transformed->copy_tags_from(*expression);
            auto result = NodeFactory<KnownFloatingPointNormalized>::make(access, std::move(transformed));
            result->copy_tags_from(*expression);
            return result;
        });
    }
    // Fixed native ARRAY is not Spark ArrayType: ArrayTransform returns LIST.
    // Keep it explicitly unsupported until an exact return-type adapter exists.
    throw UnsupportedNormalizeFloatingNumbersPath("NormalizeFloatingNumbers complex floating key is not qualified: " + type.ToString());
}

LogicalPlan::Ptr NormalizeFloatingNumbers::apply(const LogicalPlan::Ptr &plan) const {
    if (!plan) throw std::invalid_argument("NormalizeFloatingNumbers null plan");
    return plan->transform_with_pruning([](const TreePatternBits &bits) {
        return bits.contains_pattern(TreePattern::WINDOW) || bits.contains_pattern(TreePattern::JOIN);
    }, unknown_rule_id, [&](const LogicalPlan::Ptr &node) -> std::optional<LogicalPlan::Ptr> {
        if (const auto window = CurrentAccess::get().cast<const Window>(node)) {
            if (![&] { const auto planning_range_0 = window->partition_spec(); return std::any_of(planning_range_0.begin(), planning_range_0.end(), need_normalize); }()) return {};
            Expression::Children keys;
            for (const auto &key : window->partition_spec()) keys.push_back(normalize(key));
            auto result = CurrentOrigin::with_origin(window->origin(), [&] {
                return [&] { auto access = CurrentAccess::get(); return NodeFactory<Window>::make(access, window->window_expressions(), std::move(keys), window->order_spec(), window->child(), window->hint()); }();
            });
            result->copy_tags_from(*window);
            return result;
        }
        if (const auto join = CurrentAccess::get().cast<const Join>(node)) {
            const auto keys = ExtractEquiJoinKeys::unapply(*join, bindings().default_literal);
            if (!keys || !std::any_of(keys->left_keys.begin(), keys->left_keys.end(), need_normalize)) return {};
            if (!bindings().bind_comparison)
                throw UnsupportedNormalizeFloatingNumbersPath("NormalizeFloatingNumbers requires native equality binding");
            Expression::Children left, right;
            for (const auto &key : keys->left_keys) left.push_back(normalize(key));
            for (const auto &key : keys->right_keys) right.push_back(normalize(key));
            if (left.size() != right.size() || left.empty()) throw std::logic_error("NormalizeFloatingNumbers extracted key arity");
            return CurrentOrigin::with_origin(join->origin(), [&]() -> LogicalPlan::Ptr {
                Expression::Children conditions;
                for (size_t i = 0; i < left.size(); ++i) {
                    auto request = [&] { auto access = CurrentAccess::get(); return NodeFactory<EqualTo>::make(access, left[i], right[i]); }();
                    auto bound = bindings().bind_comparison(request);
                    if (!bound || typeid(*bound) != typeid(EqualTo) || bound->left() != left[i] || bound->right() != right[i] ||
                        !bound->data_type().EqualsIncludingCollation(duckdb::LogicalType::BOOLEAN) ||
                        !bound->binding_matches_input() || !bound->resolved())
                        throw UnsupportedNormalizeFloatingNumbersPath("NormalizeFloatingNumbers invalid native equality result");
                    conditions.push_back(bound);
                }
                if (keys->other_condition) conditions.push_back(*keys->other_condition);
                Expression::Ptr condition = conditions.front();
                for (size_t i = 1; i < conditions.size(); ++i) condition = [&] { auto access = CurrentAccess::get(); return NodeFactory<And>::make(access, condition, conditions[i]); }();
                auto result = [&] { auto access = CurrentAccess::get(); return NodeFactory<Join>::make(access, join->left(), join->right(), join->join_type(), condition, join->hint()); }();
                result->copy_tags_from(*join);
                return result;
            });
        }
        return {};
    });
}
} // namespace lemo::catalyst
