#include "lemo/common/expression.hpp"
#include <stdexcept>

namespace lemo {
namespace {
void require(bool valid, const char *message) { if (!valid) throw std::invalid_argument(message); }
}
Expression bind_column(uint32_t relation, const std::string &qualifier, const LogicalSchema &schema, const std::string &name) {
    validate_schema(schema);
    require(relation > 0 && !qualifier.empty(), "invalid relation binding");
    const auto &field = find_column(schema, name);
    BoundExpression result{ExpressionKind::Column, field.type, field.nullable, relation, field.id, qualifier, field.name, 0, {}};
    return std::make_shared<const BoundExpression>(std::move(result));
}
Expression integer_expression(int64_t value) {
    return std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::Integer, {}, false, 0, 0, {}, {}, value, {}});
}
Expression null_expression(LogicalType type) {
    type_sql(type);
    return std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::Null, type, true, 0, 0, {}, {}, 0, {}});
}
namespace {
Expression cast(Expression e, LogicalType t) {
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
    LogicalType type{LogicalTypeId::Decimal, width, scale}; type_sql(type);
    return std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::DecimalLiteral, type, false, 0, 0, {}, value, 0, {}});
}



} // namespace lemo

namespace lemo {

Expression cast_expression(Expression e,LogicalType t) {require(bool(e),"missing cast argument");type_sql(t);return cast(e,t);}

} // namespace lemo

namespace lemo {
ScalarContract scalar_contract(const std::string &name) {
    static const ScalarContract contracts[]{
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
        {"sqrt","sqrt",1,1,ScalarFamily::NumericUnary},
        {"cbrt","cbrt",1,1,ScalarFamily::NumericUnary},
        {"exp","exp",1,1,ScalarFamily::NumericUnary},
        {"ln","ln",1,1,ScalarFamily::NumericUnary},
        {"power","pow",2,2,ScalarFamily::NumericBinary}, {"pow","pow",2,2,ScalarFamily::NumericBinary},
        {"log","log",1,2,ScalarFamily::NumericLogarithm}, {"log10","log10",1,1,ScalarFamily::NumericUnary},
        {"sign","sign",1,1,ScalarFamily::NumericSign}, {"mod","%",2,2,ScalarFamily::Modulo},
        {"upper","translate",1,1,ScalarFamily::TextCase},
        {"length","length",1,1,ScalarFamily::TextMeasure},
        {"char_length","length",1,1,ScalarFamily::TextMeasure},
        {"octet_length","strlen",1,1,ScalarFamily::TextMeasure},
        {"bit_length","bit_length",1,1,ScalarFamily::TextMeasure},
        {"ascii","ascii",1,1,ScalarFamily::TextMeasure},
        {"chr","chr",1,1,ScalarFamily::Character},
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
        {"concat_operator","||",2,2,ScalarFamily::TextConcat},
        {"like","like_escape",2,3,ScalarFamily::TextPredicate}, {"not_like","not_like_escape",2,3,ScalarFamily::TextPredicate}};
    for(const auto &contract:contracts)if(name==contract.name)return contract;
    throw std::invalid_argument("unsupported scalar function: "+name);
}

} // namespace lemo
