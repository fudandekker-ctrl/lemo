#include "cspark/common/expression.hpp"
#include <stdexcept>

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
Expression cast(Expression e, DataType t) {
    if (e->type == t) return e;
    return std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::Cast, t, e->nullable, 0, 0, {}, {}, 0, {e}});
}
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

} // namespace cspark


namespace cspark {

Expression cast_expression(Expression e,DataType t) {require(bool(e),"missing cast argument");type_sql(t);return cast(e,t);}

} // namespace cspark

namespace cspark {
ScalarContract scalar_contract(const std::string &name) {
    static const ScalarContract contracts[]{
        {"__cspark_bound_subquery","",2,34,ScalarFamily::BoundSubquery},
        {"__cspark_bound_exists","",2,34,ScalarFamily::BoundSubquery},
        {"__cspark_bound_mark","",3,35,ScalarFamily::BoundSubquery},
        {"__cspark_bound_mark_true","",3,35,ScalarFamily::BoundSubquery},
        {"__cspark_bound_mark_output","",3,3,ScalarFamily::BoundParameter},
        {"__cspark_bound_series_value","",2,2,ScalarFamily::BoundParameter},
        {"__cspark_bound_parameter","",2,2,ScalarFamily::BoundParameter},
        {"__cspark_regr_pair","",2,2,ScalarFamily::RegressionPair},
        {"__cspark_scalar_value","",2,2,ScalarFamily::ScalarSubqueryValue},
        {"__cspark_slice_bounds","",3,3,ScalarFamily::SliceBounds},
        {"__cspark_deferred_error","",2,2,ScalarFamily::DeferredError},
        {"__cspark_range_bucket","",6,6,ScalarFamily::RangeBucket},
        {"__cspark_partition_hash","hash",1,10000,ScalarFamily::PartitionHash},
        {"repeat","repeat",2,2,ScalarFamily::TextRepeat},
        {"concat_ws","concat_ws",1,10000,ScalarFamily::TextConcatWs},
        {"greatest","greatest",1,10000,ScalarFamily::Extremum}, {"least","least",1,10000,ScalarFamily::Extremum},
        {"null_if","nullif",2,2,ScalarFamily::NullIf},
        {"lpad","lpad",2,3,ScalarFamily::TextPad}, {"rpad","rpad",2,3,ScalarFamily::TextPad},
        {"distinct_from","",2,2,ScalarFamily::NullSafeEquality},
        {"date_extract","date_part",2,2,ScalarFamily::DateExtract},
        {"abs","abs",1,1,ScalarFamily::Absolute}, {"lower","translate",1,1,ScalarFamily::TextCase}, {"round","round",1,2,ScalarFamily::Round},
        {"floor","floor",1,1,ScalarFamily::NumericIntegral}, {"ceil","ceil",1,1,ScalarFamily::NumericIntegral},
        {"ceiling","ceil",1,1,ScalarFamily::NumericIntegral}, {"trunc","trunc",1,2,ScalarFamily::Truncate},
        {"sign","sign",1,1,ScalarFamily::NumericSign}, {"mod","%",2,2,ScalarFamily::Modulo},
        {"upper","translate",1,1,ScalarFamily::TextCase},
        {"length","length",1,1,ScalarFamily::TextMeasure},
        {"char_length","length",1,1,ScalarFamily::TextMeasure},
        {"octet_length","strlen",1,1,ScalarFamily::TextMeasure},
        {"btrim","trim",1,2,ScalarFamily::TextTransform},
        {"ltrim","ltrim",1,2,ScalarFamily::TextTransform},
        {"rtrim","rtrim",1,2,ScalarFamily::TextTransform},
        {"replace","replace",3,3,ScalarFamily::TextTransform},
        {"strpos","strpos",2,2,ScalarFamily::TextPosition},
        {"reverse","reverse",1,1,ScalarFamily::TextTransform},
        {"left","left",2,2,ScalarFamily::TextSlice},
        {"right","right",2,2,ScalarFamily::TextSlice},
        {"not","",1,1,ScalarFamily::BooleanNot}, {"in","",2,10000,ScalarFamily::Membership}, {"not_in","",2,10000,ScalarFamily::Membership},
        {"substring","substring",2,3,ScalarFamily::Substring}, {"concat","concat",1,10000,ScalarFamily::TextConcat},
        {"like","like_escape",2,3,ScalarFamily::TextPredicate}, {"not_like","not_like_escape",2,3,ScalarFamily::TextPredicate}};
    for(const auto &contract:contracts)if(name==contract.name)return contract;
    throw std::invalid_argument("unsupported scalar function: "+name);
}

} // namespace cspark
