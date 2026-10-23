#pragma once
#include "cspark/common/schema.hpp"
#include <memory>

namespace cspark {
enum class ExpressionKind { Column, Integer, Null, Compare, And, Or, IsNull, IsNotNull, DecimalLiteral, DateLiteral, Cast, Multiply, Add, Subtract, Coalesce, BooleanLiteral, TextLiteral };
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
DataType sum_type(const DataType &argument);
Expression null_expression(DataType type = {});
Expression comparison_expression(const std::string &op, Expression left, Expression right);
Expression boolean_expression(ExpressionKind kind, const std::vector<Expression> &children);
Expression null_test_expression(Expression child, bool negated);
std::string expression_sql(const Expression &expression);
bool expression_requires_acceptance(const Expression &expression, unsigned depth = 0);
} // namespace cspark
