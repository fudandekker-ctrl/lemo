#include "lemo/catalyst/expressions/v2_expression_builder.hpp"
#include "lemo/catalyst/connector/expressions/cast.hpp"
#include "lemo/catalyst/expressions/complex_type_extractors.hpp"
#include "lemo/catalyst/expressions/boolean_expressions.hpp"
#include "lemo/catalyst/expressions/binary_comparison.hpp"
#include "lemo/catalyst/expressions/null_expressions.hpp"
#include "lemo/catalyst/expressions/string_expressions.hpp"
#include "lemo/catalyst/expressions/arithmetic.hpp"
#include "lemo/catalyst/expressions/math_expressions.hpp"
#include "lemo/catalyst/expressions/coalesce.hpp"
#include "lemo/catalyst/expressions/collection_operations.hpp"
#include "lemo/catalyst/expressions/least.hpp"
#include "lemo/catalyst/expressions/random_expressions.hpp"
#include "lemo/catalyst/expressions/datetime_expressions.hpp"
#include "lemo/catalyst/expressions/conditional_expressions.hpp"
#include "lemo/catalyst/expressions/cast.hpp"
#include "lemo/catalyst/expressions/in.hpp"
#include "lemo/catalyst/expressions/in_set.hpp"
#include "lemo/sql/internal/sql_conf.hpp"
#include <duckdb/planner/expression/bound_constant_expression.hpp>
#include <typeinfo>

namespace lemo::catalyst {
namespace con = connector;
namespace f = connector::filter;
namespace {
using V = con::Expression::Ptr;
using Args = con::Expression::Children;
template<class T> bool is(Expression::Ptr expression) { return bool(CurrentAccess::get().cast<const T>(expression)); }
f::PredicatePtr predicate(V value) {
    const auto result = CurrentAccess::get().cast<const f::Predicate>(value);
    if (!result) throw std::logic_error("Expected connector Predicate but got " + (value ? value->describe() : "None"));
    return result;
}
std::string flip(const std::string &name) {
    if (name == ">") return "<";
    if (name == "<") return ">";
    if (name == ">=") return "<=";
    if (name == "<=") return ">=";
    return name;
}
const char *unary_math_name(UnaryMathKind kind) {
    switch (kind) {
    case UnaryMathKind::Acos: return "ACOS"; case UnaryMathKind::Asin: return "ASIN";
    case UnaryMathKind::Atan: return "ATAN"; case UnaryMathKind::Cbrt: return "CBRT";
    case UnaryMathKind::Ceil: return "CEIL"; case UnaryMathKind::Cos: return "COS";
    case UnaryMathKind::Cosh: return "COSH"; case UnaryMathKind::Acosh: return "ACOSH";
    case UnaryMathKind::Exp: return "EXP"; case UnaryMathKind::Floor: return "FLOOR";
    case UnaryMathKind::Log: return "LN"; case UnaryMathKind::Log2: return "LOG2";
    case UnaryMathKind::Log10: return "LOG10"; case UnaryMathKind::Signum: return "SIGN";
    case UnaryMathKind::Sin: return "SIN"; case UnaryMathKind::Sinh: return "SINH";
    case UnaryMathKind::Asinh: return "ASINH"; case UnaryMathKind::Sqrt: return "SQRT";
    case UnaryMathKind::Tan: return "TAN"; case UnaryMathKind::Cot: return "COT";
    case UnaryMathKind::Tanh: return "TANH"; case UnaryMathKind::Atanh: return "ATANH";
    case UnaryMathKind::ToDegrees: return "DEGREES"; case UnaryMathKind::ToRadians: return "RADIANS";
    default: return nullptr; // Sec/Csc/Expm1/Log1p/Rint are not source pushable cases.
    }
}
bool descriptor_equals(V left, V right) {
    if (left == right) return true;
    if (!left || !right || typeid(*left) != typeid(*right)) return false;
    auto access = CurrentAccess::get();
    if (const auto reference = access.cast<const con::FieldReference>(left))
        return reference->field_names() == access.cast<const con::FieldReference>(right)->field_names();
    if (const auto literal = access.cast<const con::LiteralValue>(left)) {
        const auto other = access.cast<const con::LiteralValue>(right);
        return literal->data_type() == other->data_type() &&
            duckdb::BoundConstantExpression(literal->value()).Equals(duckdb::BoundConstantExpression(other->value()));
    }
    std::string left_name, right_name;
    if (const auto filter = access.cast<const f::PredicateValue>(left)) {
        left_name = filter->name(); right_name = access.cast<const f::PredicateValue>(right)->name();
    } else if (const auto scalar = access.cast<const con::GeneralScalarExpression>(left)) {
        left_name = scalar->name(); right_name = access.cast<const con::GeneralScalarExpression>(right)->name();
    } else return false; // Cast and unknown provider descriptors retain identity, as in source.
    if (left_name != right_name) return false;
    const auto a = left->children(), b = right->children();
    if (a.size() != b.size()) return false;
    for (size_t i = 0; i < a.size(); ++i) if (!descriptor_equals(a[i], b[i])) return false;
    return true;
}
}
std::optional<std::vector<std::string>> ColumnOrField::unapply(Expression::Ptr expression) {
    auto access = CurrentAccess::get();
    if (const auto attribute = access.cast<const Attribute>(expression)) return std::vector<std::string>{attribute->name()};
    if (const auto field = access.cast<const GetStructField>(expression)) {
        auto parts = unapply(field->child());
        if (!parts) return {};
        const auto schema = field->child_schema();
        const auto ordinal = field->ordinal();
        if (ordinal < 0 || duckdb::idx_t(ordinal) >= duckdb::StructType::GetChildCount(schema))
            throw std::out_of_range("V2 nested field ordinal exceeds child schema");
        const auto annotations = field->child()->type_annotations();
        validate_type_annotations(schema, annotations);
        parts->push_back(annotations ? annotations->fields().at(ordinal).name :
            (duckdb::StructType::IsUnnamed(schema) ? duckdb::TupleType::GetChildName(ordinal) :
                duckdb::StructType::GetChildName(schema, ordinal).GetIdentifierName()));
        return parts;
    }
    return {};
}
V V2ExpressionBuilder::build() const { return generate(expression_, is_predicate_); }
f::PredicatePtr V2ExpressionBuilder::build_predicate() const {
    if (!is_predicate_) return {};
    const auto translated = build();
    const bool skip = dont_assert_ ? *dont_assert_ : sql::internal::SQLConf::get()->data_source_dont_assert_on_predicate();
    if (!translated) return {};
    const auto result = CurrentAccess::get().cast<const f::Predicate>(translated);
    if (!result && !skip) throw std::logic_error("Expected Predicate but got " + translated->describe());
    return result;
}
V V2ExpressionBuilder::named(const std::string &name, const Expression::Children &children,
        const duckdb::LogicalType &type, bool is_predicate) const {
    Args arguments;
    for (const auto &child : children) {
        auto translated = generate(child, is_predicate);
        if (translated) arguments.push_back(translated);
    }
    if (arguments.size() != children.size()) return {};
    auto access = CurrentAccess::get();
    if (is_predicate && type == duckdb::LogicalType::BOOLEAN)
        return NodeFactory<f::PredicateValue>::make(access, name, std::move(arguments));
    return NodeFactory<con::GeneralScalarExpression>::make(access, name, std::move(arguments));
}
V V2ExpressionBuilder::generate(Expression::Ptr expression, bool is_predicate) const {
    auto access = CurrentAccess::get();
    if (const auto literal = access.cast<const Literal>(expression)) {
        if (literal->data_type() == duckdb::LogicalType::BOOLEAN && !literal->value().IsNull())
            return literal->value().GetValue<bool>() ? V(NodeFactory<f::AlwaysTrue>::make(access)) : V(NodeFactory<f::AlwaysFalse>::make(access));
        return NodeFactory<con::LiteralValue>::make(access, literal->value(), AnnotatedType(literal->data_type(), literal->type_annotations()));
    }
    if (auto parts = ColumnOrField::unapply(expression)) {
        const auto reference = NodeFactory<con::FieldReference>::make(access, std::move(*parts));
        if (is_predicate && expression->data_type() == duckdb::LogicalType::BOOLEAN) {
            const auto truth = NodeFactory<con::LiteralValue>::make(access, duckdb::Value::BOOLEAN(true), AnnotatedType(duckdb::LogicalType::BOOLEAN));
            return NodeFactory<f::PredicateValue>::make(access, "=", Args{reference, truth});
        }
        return reference;
    }
    if (const auto set = access.cast<const InSet>(expression)) {
        auto value = generate(set->child()); if (!value) return {};
        Args arguments{value};
        for (const auto &literal : set->hset())
            arguments.push_back(NodeFactory<con::LiteralValue>::make(access, literal, AnnotatedType(set->child()->data_type(), set->child()->type_annotations())));
        return NodeFactory<f::PredicateValue>::make(access, "IN", std::move(arguments));
    }
    if (const auto in = access.cast<const In>(expression)) {
        auto value = generate(in->value());
        Args arguments;
        for (const auto &item : in->list()) { auto translated = generate(item); if (translated) arguments.push_back(translated); }
        if (!value || arguments.size() != in->list().size()) return {};
        arguments.insert(arguments.begin(), value);
        return NodeFactory<f::PredicateValue>::make(access, "IN", std::move(arguments));
    }
    if (is<IsNull>(expression) || is<IsNotNull>(expression)) {
        auto child = generate(expression->children()[0]); if (!child) return {};
        return NodeFactory<f::PredicateValue>::make(access, is<IsNull>(expression) ? "IS_NULL" : "IS_NOT_NULL", Args{child});
    }
    if (const auto string = access.cast<const StringPredicate>(expression)) {
        const auto left = generate(string->left()), right = generate(string->right());
        if (!left || !right) return {};
        const char *name = is<StartsWith>(expression) ? "STARTS_WITH" : is<EndsWith>(expression) ? "ENDS_WITH" :
            is<Contains>(expression) ? "CONTAINS" : nullptr;
        return name ? V(NodeFactory<f::PredicateValue>::make(access, name, Args{left, right})) : V{};
    }
    if (const auto cast = access.cast<const Cast>(expression)) {
        // The current native Cast AST has Native/Try rather than Spark's
        // ANSI/LEGACY/TRY product field. Only identity upcasts are source-proven
        // here; other casts await the full ANSI/canUpCast qualification role.
        if (!cast->child()->data_type().EqualsIncludingCollation(cast->data_type())) return {};
        auto child = generate(cast->child()); if (!child) return {};
        return NodeFactory<con::Cast>::make(access, child,
            AnnotatedType(cast->child()->data_type(), cast->child()->type_annotations()), AnnotatedType(cast->data_type(), cast->type_annotations()));
    }
    if (const auto and_expression = access.cast<const And>(expression)) {
        auto left = generate(and_expression->left(), true), right = generate(and_expression->right(), true);
        return left && right ? V(NodeFactory<f::And>::make(access, predicate(left), predicate(right))) : V{};
    }
    if (const auto or_expression = access.cast<const Or>(expression)) {
        auto left = generate(or_expression->left(), true), right = generate(or_expression->right(), true);
        return left && right ? V(NodeFactory<f::Or>::make(access, predicate(left), predicate(right))) : V{};
    }
    if (const auto binary = access.cast<const BinaryOperator>(expression)) {
        const bool comparison = is<BinaryComparison>(expression);
        const auto arithmetic = access.cast<const BinaryArithmetic>(expression);
        const bool ansi = arithmetic && arithmetic->eval_mode() == EvalMode::Ansi && arithmetic->kind() != BinaryArithmeticKind::IntegralDivide;
        if (comparison || ansi) {
            auto left = generate(binary->left()), right = generate(binary->right()); if (!left || !right) return {};
            auto operation = binary->sql_operator();
            if (comparison) {
                if (access.cast<const con::LiteralValue>(left) && access.cast<const con::FieldReference>(right)) {
                    std::swap(left, right); operation = flip(operation);
                }
                return NodeFactory<f::PredicateValue>::make(access, operation, Args{left, right});
            }
            return NodeFactory<con::GeneralScalarExpression>::make(access, operation, Args{left, right});
        }
    }
    if (const auto not_expression = access.cast<const Not>(expression)) {
        if (const auto equal = access.cast<const EqualTo>(not_expression->child())) {
            auto left = generate(equal->left()), right = generate(equal->right()); if (!left || !right) return {};
            return NodeFactory<f::PredicateValue>::make(access, "<>", Args{left, right});
        }
        auto child = generate(not_expression->child(), true);
        return child ? V(NodeFactory<f::Not>::make(access, predicate(child))) : V{};
    }
    if (const auto cases = access.cast<const CaseWhen>(expression)) {
        Args conditions, values, children;
        const auto branches = cases->branches();
        for (const auto &branch : branches) { auto condition = generate(branch.first, true); if (condition) conditions.push_back(condition); }
        for (const auto &branch : branches) { auto value = generate(branch.second, is_predicate); if (value) values.push_back(value); }
        const auto otherwise = cases->else_value() ? generate(cases->else_value(), is_predicate) : V{};
        if (conditions.size() != branches.size() || values.size() != branches.size() || (cases->else_value() && !otherwise)) return {};
        for (size_t i = 0; i < branches.size(); ++i) { children.push_back(conditions[i]); children.push_back(values[i]); }
        if (otherwise) children.push_back(otherwise);
        if (is_predicate && cases->data_type() == duckdb::LogicalType::BOOLEAN)
            return NodeFactory<f::PredicateValue>::make(access, "CASE_WHEN", std::move(children));
        return NodeFactory<con::GeneralScalarExpression>::make(access, "CASE_WHEN", std::move(children));
    }
    const Expression::Children children(expression->children().begin(), expression->children().end());
    const auto emit = [&](const char *name) { return named(name, children, expression->data_type(), is_predicate); };
    if (const auto unary = access.cast<const UnaryArithmeticExpression>(expression)) {
        if (!unary->fail_on_error()) return {};
        return emit(unary->kind() == UnaryArithmeticKind::Abs ? "ABS" : "-");
    }
    if (const auto math = access.cast<const UnaryMathExpression>(expression)) {
        const auto name = unary_math_name(math->kind()); return name ? emit(name) : V{};
    }
    if (const auto math = access.cast<const BinaryMathExpression>(expression)) {
        switch (math->kind()) {
        case BinaryMathKind::Atan2: return emit("ATAN2");
        case BinaryMathKind::Pow: return emit("POWER");
        case BinaryMathKind::Logarithm: return emit("LOG");
        default: return {};
        }
    }
    if (is<Round>(expression)) return emit("ROUND");
    if (is<Coalesce>(expression)) return emit("COALESCE");
    if (is<Concat>(expression)) return emit("CONCAT");
    if (is<Least>(expression)) return emit("LEAST");
    if (const auto random = access.cast<const Rand>(expression))
        return random->hide_seed() ? named("RAND", {}, expression->data_type(), is_predicate) : emit("RAND");
    if (is<If>(expression)) return emit("CASE_WHEN");
    if (is<Upper>(expression)) return emit("UPPER");
    if (is<Lower>(expression)) return emit("LOWER");
    if (is<Length>(expression) && expression->children()[0]->data_type().id() == duckdb::LogicalTypeId::VARCHAR) return emit("CHAR_LENGTH");
    if (is<BitLength>(expression) && expression->children()[0]->data_type().id() == duckdb::LogicalTypeId::VARCHAR) return emit("BIT_LENGTH");
    if (is<DateAdd>(expression)) return emit("DATE_ADD");
    // No name-based fallback: missing source AST roles (bitwise/remainder,
    // Greatest, substring/overlay/trim/translate, datetime extract/diff/trunc,
    // crypto/padding, concrete source aggregate families and JVM scalar UDF
    // identity) remain unsupported, not fabricated GeneralScalarExpressions.
    return {};
}
f::PredicatePtr PushablePredicate::unapply(Expression::Ptr expression, std::optional<bool> skip) {
    return V2ExpressionBuilder(expression, true, skip).build_predicate();
}
f::PredicatePtr translate_filter_v2(Expression::Ptr expression, std::optional<bool> skip) {
    return translate_filter_v2_with_mapping(expression, nullptr, skip);
}
f::PredicatePtr translate_filter_v2_with_mapping(Expression::Ptr expression, V2FilterMapping *mapping, std::optional<bool> skip) {
    if (!expression) throw std::invalid_argument("null V2 filter input");
    auto access = CurrentAccess::get();
    if (const auto and_expression = access.cast<const And>(expression)) {
        auto left = translate_filter_v2_with_mapping(and_expression->left(), mapping, skip);
        if (!left) return {};
        auto right = translate_filter_v2_with_mapping(and_expression->right(), mapping, skip);
        return left && right ? f::PredicatePtr(NodeFactory<f::And>::make(access, left, right)) : f::PredicatePtr{};
    }
    if (const auto or_expression = access.cast<const Or>(expression)) {
        auto left = translate_filter_v2_with_mapping(or_expression->left(), mapping, skip);
        if (!left) return {};
        auto right = translate_filter_v2_with_mapping(or_expression->right(), mapping, skip);
        return left && right ? f::PredicatePtr(NodeFactory<f::Or>::make(access, left, right)) : f::PredicatePtr{};
    }
    if (const auto not_expression = access.cast<const Not>(expression)) {
        auto child = translate_filter_v2_with_mapping(not_expression->child(), mapping, skip);
        return child ? f::PredicatePtr(NodeFactory<f::Not>::make(access, child)) : f::PredicatePtr{};
    }
    auto result = PushablePredicate::unapply(expression, skip);
    if (result && mapping) {
        const auto found = std::find_if(mapping->begin(), mapping->end(), [&](const auto &entry) { return descriptor_equals(entry.first, result); });
        if (found == mapping->end()) mapping->emplace_back(result, expression);
        else found->second = expression;
    }
    return result;
}
Expression::Ptr rebuild_expression_from_filter(f::PredicatePtr filter, const V2FilterMapping &mapping) {
    if (!filter) throw std::invalid_argument("null V2 filter to rebuild");
    auto access = CurrentAccess::get();
    if (const auto and_filter = access.cast<const f::And>(filter))
        return NodeFactory<And>::make(access, rebuild_expression_from_filter(and_filter->left(), mapping), rebuild_expression_from_filter(and_filter->right(), mapping));
    if (const auto or_filter = access.cast<const f::Or>(filter))
        return NodeFactory<Or>::make(access, rebuild_expression_from_filter(or_filter->left(), mapping), rebuild_expression_from_filter(or_filter->right(), mapping));
    if (const auto not_filter = access.cast<const f::Not>(filter))
        return NodeFactory<Not>::make(access, rebuild_expression_from_filter(not_filter->child(), mapping));
    for (const auto &entry : mapping) if (descriptor_equals(entry.first, filter)) return entry.second;
    throw std::logic_error("Failed to rebuild Expression for filter: " + filter->describe());
}
} // namespace lemo::catalyst
