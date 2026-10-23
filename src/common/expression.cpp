#include "cspark/common/expression.hpp"
#include <stdexcept>
#include <algorithm>
#include <cctype>

namespace cspark {
namespace {
void require(bool valid, const char *message) { if (!valid) throw std::invalid_argument(message); }
}
Expression bind_column(uint32_t relation, const std::string &qualifier, const Schema &schema, const std::string &name) {
    validate_schema(schema);
    require(relation > 0 && !qualifier.empty(), "invalid relation binding");
    const auto &field = find_column(schema, name);
    BoundExpression result{ExpressionKind::Column, field.type, field.nullable, relation, field.id, qualifier, field.name, 0, {}};
    return std::make_shared<const BoundExpression>(std::move(result));
}
Expression integer_expression(int64_t value) {
    return std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::Integer, {}, false, 0, 0, {}, {}, value, {}});
}
Expression null_expression(DataType type) {
    type_sql(type);
    return std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::Null, type, true, 0, 0, {}, {}, 0, {}});
}
namespace {
bool numeric(DataType t) {
    return t.kind == TypeKind::Decimal || t.kind == TypeKind::BigInt || t.kind == TypeKind::Integer;
}
DataType decimal_type(DataType t) {
    require(numeric(t), "numeric operand required");
    return t.kind == TypeKind::Decimal ? t : DataType{TypeKind::Decimal, t.kind == TypeKind::Integer ? 10u : 19u, 0};
}
Expression cast(Expression e, DataType t) {
    if (e->type == t) return e;
    return std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::Cast, t, e->nullable, 0, 0, {}, {}, 0, {e}});
}
}
DataType sum_type(const DataType &argument) {
    require(numeric(argument), "SUM requires integer or DECIMAL");
    return {TypeKind::Decimal, 38, argument.kind == TypeKind::Decimal ? argument.scale : 0};
}
Expression decimal_expression(const std::string &value) {
    const size_t start = !value.empty() && value[0] == '-' ? 1 : 0;
    auto dot = value.find('.');
    require(dot != std::string::npos && dot > start && dot + 1 < value.size(), "decimal requires digits around point");
    for (size_t i = start; i < value.size(); ++i)
        require(i == dot || (value[i] >= '0' && value[i] <= '9'), "unsupported decimal literal");
    const auto width = static_cast<uint32_t>(value.size() - start - 1);
    const auto scale = static_cast<uint32_t>(value.size() - dot - 1);
    DataType type{TypeKind::Decimal, width, scale}; type_sql(type);
    return std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::DecimalLiteral, type, false, 0, 0, {}, value, 0, {}});
}
Expression date_expression(const std::string &value) {
    require(value.size() == 10 && value[4] == '-' && value[7] == '-', "date requires YYYY-MM-DD");
    for (size_t i = 0; i < value.size(); ++i)
        require(i == 4 || i == 7 || (value[i] >= '0' && value[i] <= '9'), "invalid date digits");
    const int year = std::stoi(value.substr(0, 4)), month = std::stoi(value.substr(5, 2)), day = std::stoi(value.substr(8));
    const int days[] = {31,28,31,30,31,30,31,31,30,31,30,31};
    require(year > 0 && month >= 1 && month <= 12, "invalid date year/month");
    const bool leap = year % 4 == 0 && (year % 100 != 0 || year % 400 == 0);
    require(day >= 1 && day <= days[month-1] + (month == 2 && leap ? 1 : 0), "invalid date day");
    return std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::DateLiteral, {TypeKind::Date}, false, 0, 0, {}, value, 0, {}});
}
Expression multiply_expression(Expression left, Expression right) {
    require(left && right && numeric(left->type) && numeric(right->type), "multiplication requires numeric operands");
    const auto a = decimal_type(left->type), b = decimal_type(right->type);
    require(a.scale + b.scale <= 38, "multiplication scale exceeds 38");
    DataType type{TypeKind::Decimal, std::min(38u, a.precision + b.precision), a.scale + b.scale};
    // Force 128-bit arithmetic for wide results: DuckDB may otherwise choose
    // an 18-digit intermediate for two <=18-digit operands.
    const auto calculation_left = type.precision > 18 ? DataType{TypeKind::Decimal,38,a.scale} : a;
    return std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::Multiply, type,
        left->nullable || right->nullable, 0, 0, {}, {}, 0, {cast(left, calculation_left), cast(right, b)}});
}
Expression add_expression(Expression left, Expression right, bool subtract) {
    require(left && right && numeric(left->type) && numeric(right->type), "addition/subtraction requires numeric operands");
    const auto a = decimal_type(left->type), b = decimal_type(right->type);
    const auto scale = std::max(a.scale, b.scale);
    // Never discard fractional digits to fit a wider integer part. The cast
    // or arithmetic operation raises overflow if the actual value cannot fit.
    DataType type{TypeKind::Decimal, std::min(38u, std::max(a.precision-a.scale, b.precision-b.scale) + scale + 1), scale};
    return std::make_shared<const BoundExpression>(BoundExpression{subtract ? ExpressionKind::Subtract : ExpressionKind::Add,
        type, left->nullable || right->nullable, 0, 0, {}, {}, 0, {cast(left, type), cast(right, type)}});
}
Expression comparison_expression(const std::string &op, Expression left, Expression right) {
    require(left && right, "missing comparison operand");
    require(op == "=" || op == "<>" || op == "<" || op == ">" || op == "<=" || op == ">=", "unsupported comparison");
    if (left->type != right->type && numeric(left->type) && numeric(right->type)) {
        const auto a = decimal_type(left->type), b = decimal_type(right->type);
        const auto scale = std::max(a.scale, b.scale);
        DataType common{TypeKind::Decimal, std::max(a.precision-a.scale, b.precision-b.scale) + scale, scale};
        type_sql(common); left = cast(left, common); right = cast(right, common);
    }
    require(left->type == right->type, "comparison type mismatch");
    return std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::Compare, {TypeKind::Boolean},
        left->nullable || right->nullable, 0, 0, {}, op, 0, {left, right}});
}
Expression boolean_expression(ExpressionKind kind, const std::vector<Expression> &children) {
    require((kind == ExpressionKind::And || kind == ExpressionKind::Or) && children.size() >= 2, "invalid boolean expression");
    bool nullable = false;
    for (const auto &child : children) {
        require(child && child->type == DataType{TypeKind::Boolean}, "boolean expression requires BOOLEAN children");
        nullable |= child->nullable;
    }
    return std::make_shared<const BoundExpression>(BoundExpression{kind, {TypeKind::Boolean}, nullable, 0, 0, {}, {}, 0, children});
}
Expression null_test_expression(Expression child, bool negated) {
    require(bool(child), "missing null-test operand");
    return std::make_shared<const BoundExpression>(BoundExpression{negated ? ExpressionKind::IsNotNull : ExpressionKind::IsNull,
        {TypeKind::Boolean}, false, 0, 0, {}, {}, 0, {child}});
}
std::string expression_sql(const Expression &e) {
    require(bool(e), "missing expression");
    switch (e->kind) {
    case ExpressionKind::Column: return sql_identifier(e->qualifier) + "." + sql_identifier(e->name);
    case ExpressionKind::Integer: return std::to_string(e->integer);
    case ExpressionKind::DecimalLiteral: return "CAST(" + e->name + " AS " + type_sql(e->type) + ")";
    case ExpressionKind::BooleanLiteral: return e->integer ? "TRUE" : "FALSE";
    case ExpressionKind::TextLiteral: {
        std::string quoted="'";
        for(char c:e->name){quoted+=c;if(c=='\'')quoted+='\'';}
        return quoted+"'";
    }
    case ExpressionKind::DateLiteral: return "DATE '" + e->name + "'";
    case ExpressionKind::Cast: return "CAST(" + expression_sql(e->children.at(0)) + " AS " + type_sql(e->type) + ")";
    case ExpressionKind::Add: case ExpressionKind::Subtract:
        return "CAST((" + expression_sql(e->children.at(0)) + (e->kind == ExpressionKind::Add ? " + " : " - ") +
            expression_sql(e->children.at(1)) + ") AS " + type_sql(e->type) + ")";
    case ExpressionKind::Multiply: return "CAST((" + expression_sql(e->children.at(0)) + " * " + expression_sql(e->children.at(1)) + ") AS " + type_sql(e->type) + ")";
    case ExpressionKind::Coalesce: {
        std::string result = "COALESCE(";
        for (size_t i = 0; i < e->children.size(); ++i) { if (i) result += ','; result += expression_sql(e->children[i]); }
        return result + ')';
    }
    case ExpressionKind::Null: return "CAST(NULL AS " + type_sql(e->type) + ")";
    case ExpressionKind::Compare: return "(" + expression_sql(e->children.at(0)) + " " + e->name + " " + expression_sql(e->children.at(1)) + ")";
    case ExpressionKind::IsNull: case ExpressionKind::IsNotNull:
        return "(" + expression_sql(e->children.at(0)) + (e->kind == ExpressionKind::IsNull ? " IS NULL)" : " IS NOT NULL)");
    case ExpressionKind::And: case ExpressionKind::Or: {
        std::string result = "(";
        for (size_t i = 0; i < e->children.size(); ++i) {
            if (i) result += e->kind == ExpressionKind::And ? " AND " : " OR ";
            result += expression_sql(e->children[i]);
        }
        return result + ")";
    }
    }
    throw std::invalid_argument("unknown expression kind");
}
} // namespace cspark

namespace cspark {
bool expression_requires_acceptance(const Expression &expression,unsigned depth) {
    if(!expression)return false;
    if(depth>=64)throw std::invalid_argument("expression acceptance depth");
    const auto &e=*expression;
    if(e.kind==ExpressionKind::Add || e.kind==ExpressionKind::Subtract || e.kind==ExpressionKind::Multiply)return true;
    if(e.kind==ExpressionKind::Cast && e.children.size()==1 && e.children[0]) {
        const auto source=e.children[0]->type,target=e.type;
        bool widening=source==target || (source.kind==TypeKind::Integer && target.kind==TypeKind::BigInt);
        if(target.kind==TypeKind::Decimal) {
            const auto integer_digits=target.precision-target.scale;
            widening|=(source.kind==TypeKind::Integer && integer_digits>=10) || (source.kind==TypeKind::BigInt && integer_digits>=19) ||
                (source.kind==TypeKind::Decimal && integer_digits>=source.precision-source.scale && target.scale>=source.scale);
        }
        if(!widening)return true;
    }
    for(const auto &child:e.children)if(expression_requires_acceptance(child,depth+1))return true;
    return false;
}
} // namespace cspark
