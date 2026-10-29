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
Expression date_expression(const std::string &value);
Expression multiply_expression(Expression left, Expression right);
Expression add_expression(Expression left, Expression right, bool subtract = false);
// New SQL scalar rules; legacy add/multiply helpers retain saved-plan semantics.
DataType common_numeric_type(DataType left, DataType right);
Expression cast_expression(Expression value, DataType target);
Expression arithmetic_expression(ExpressionKind kind, Expression left, Expression right);
Expression case_expression(std::vector<Expression> children); // WHEN,value,...,ELSE
// Whitelisted scalar signatures are shared by inference, wire validation and execution.
enum class ScalarFamily { BooleanNot, Membership, Substring, TextConcat, TextPredicate, TextCase, TextTransform, TextMeasure, TextPosition, TextSlice, Round, Absolute, NumericIntegral, NumericSign, Truncate, Modulo, DateExtract, NullSafeEquality, TextPad, NullIf, Extremum, TextConcatWs, TextRepeat, PartitionHash, RangeBucket, ScalarSubqueryValue, RegressionPair, SliceBounds, DeferredError, BoundSubquery, BoundParameter };
// Error categories are data until the owning consumer demands its candidate.
enum class DeferredErrorCode : int64_t { None = 0, ScalarCardinality = 1, NegativeOffset = 2, NegativeLimit = 3, SeriesZeroStep = 4 };
struct ScalarContract { const char *name; const char *native_name; size_t min_args, max_args; ScalarFamily family; bool requires_acceptance; uint32_t min_version = 1; };
ScalarContract scalar_contract(const std::string &name);
Expression scalar_expression(const std::string &name, std::vector<Expression> arguments);
Expression round_even_expression(Expression argument);
DataType sum_type(const DataType &argument);
Expression null_expression(DataType type = {});
Expression comparison_expression(const std::string &op, Expression left, Expression right);
Expression boolean_expression(ExpressionKind kind, const std::vector<Expression> &children);
Expression null_test_expression(Expression child, bool negated);
std::string expression_sql(const Expression &expression);
bool expression_requires_acceptance(const Expression &expression, unsigned depth = 0);
} // namespace cspark
