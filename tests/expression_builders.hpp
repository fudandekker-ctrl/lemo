#pragma once
#include "cspark/common/expression.hpp"

namespace cspark {
// Fixed test descriptors only. Production typing belongs to the native Binder.
Expression arithmetic_expression(ExpressionKind kind, Expression left, Expression right);
Expression comparison_expression(const std::string &op, Expression left, Expression right);
Expression scalar_expression(const std::string &name, std::vector<Expression> arguments);
Expression boolean_expression(ExpressionKind kind, const std::vector<Expression> &children);
} // namespace cspark
