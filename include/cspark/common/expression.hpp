#pragma once
#include "cspark/common/schema.hpp"
#include <memory>

namespace cspark {
enum class ExpressionKind { Column, Integer, Null, Compare, And, Or, IsNull, IsNotNull, DecimalLiteral, DateLiteral, Cast, Multiply, Add, Subtract, Coalesce, BooleanLiteral, TextLiteral, DoubleLiteral, Divide, Case, Scalar, Last = Scalar };
struct BoundExpression {
    ExpressionKind kind;
    DataType type;
    bool nullable;
    uint32_t relation_id = 0;
    uint32_t column_id = 0;
    std::string qualifier;
    std::string name;
    int64_t integer = 0;
    std::vector<std::shared_ptr<const BoundExpression>> children;
};
using Expression = std::shared_ptr<const BoundExpression>;
Expression bind_column(uint32_t relation, const std::string &qualifier, const Schema &schema, const std::string &name);
Expression integer_expression(int64_t value);
Expression decimal_expression(const std::string &value);
Expression cast_expression(Expression value, DataType target);
// Whitelisted scalar identities, arities and families are engine-free metadata.
enum class ScalarFamily { BooleanNot, Membership, Substring, TextConcat, TextPredicate, TextCase, TextTransform, TextMeasure, TextPosition, TextSlice, Round, Absolute, NumericIntegral, NumericSign, Truncate, Modulo, DateExtract, NullSafeEquality, TextPad, NullIf, Extremum, TextConcatWs, TextRepeat };
struct ScalarContract { const char *name; const char *native_name; size_t min_args, max_args; ScalarFamily family; };
ScalarContract scalar_contract(const std::string &name);
Expression null_expression(DataType type = {});
Expression boolean_expression(ExpressionKind kind, const std::vector<Expression> &children);
} // namespace cspark
