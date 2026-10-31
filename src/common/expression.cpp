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
std::string expression_sql(const Expression &e) {
    require(bool(e), "missing expression");
    switch (e->kind) {
    case ExpressionKind::Column: return sql_identifier(e->qualifier) + "." + sql_identifier(e->name);
    case ExpressionKind::Integer: return std::to_string(e->integer);
    case ExpressionKind::DoubleLiteral: return "CAST('" + e->name + "' AS " + type_sql(e->type) + ")";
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
    case ExpressionKind::Divide: return "("+expression_sql(e->children.at(0))+" / "+expression_sql(e->children.at(1))+")";
    case ExpressionKind::Case: {
        std::string s="CASE";for(size_t i=0;i+1<e->children.size();i+=2)s+=" WHEN "+expression_sql(e->children[i])+" THEN "+expression_sql(e->children[i+1]);
        return s+" ELSE "+expression_sql(e->children.back())+" END";
    }
    case ExpressionKind::Scalar: {
        auto semantic=scalar_contract(e->name);
        if(semantic.family==ScalarFamily::BoundSubquery || semantic.family==ScalarFamily::BoundParameter)throw std::invalid_argument("unlowered bound subquery in executable expression");
        if(e->name=="__cspark_partition_hash"){
            std::string args;for(const auto &arg:e->children){if(!args.empty())args+=",";args+=expression_sql(arg);}
            return "CAST(hash("+args+") AS DECIMAL(20,0))";
        }
        if(e->name=="__cspark_regr_pair"){
            return "CASE WHEN list_count(list_value("+expression_sql(e->children[0])+","+expression_sql(e->children[1])+"))=2 THEN CAST(1 AS BIGINT) ELSE CAST(NULL AS BIGINT) END";
        }
        if(e->name=="__cspark_deferred_error"){
            const auto value=expression_sql(e->children[0]),state=expression_sql(e->children[1]),type=type_sql(e->type);
            return "CASE WHEN "+state+"=0 THEN "+value+" WHEN "+state+"=1 THEN CAST(error('scalar subquery returned more than one row') AS "+type+") WHEN "+state+"=2 THEN CAST(error('OFFSET must not be negative') AS "+type+") WHEN "+state+"=3 THEN CAST(error('LIMIT must not be negative') AS "+type+") WHEN "+state+"=4 THEN CAST(error('interval cannot be 0!') AS "+type+") ELSE CAST(error('invalid deferred error state') AS "+type+") END";
        }
        if(e->name=="__cspark_slice_bounds"){
            const auto value=expression_sql(e->children[0]),limit=expression_sql(e->children[1]),offset=expression_sql(e->children[2]),type=type_sql(e->type);
            return "CASE WHEN "+offset+"<0 THEN CAST(error('OFFSET must not be negative') AS "+type+") WHEN "+limit+"<0 THEN CAST(error('LIMIT must not be negative') AS "+type+") ELSE "+value+" END";
        }
        if(e->name=="__cspark_scalar_value"){
            const auto value=expression_sql(e->children[0]),count=expression_sql(e->children[1]),type=type_sql(e->type);
            return "CASE WHEN "+count+"<0 THEN CAST(error('invalid scalar subquery row count') AS "+type+") WHEN "+count+">1 THEN CAST(error('scalar subquery returned more than one row') AS "+type+") WHEN "+count+"=0 THEN CAST(NULL AS "+type+") ELSE "+value+" END";
        }
        if(e->name=="date_extract"){
            const auto field=expression_sql(e->children[0]),date=expression_sql(e->children[1]);
            auto part=e->children[0];while(part->kind==ExpressionKind::Cast)part=part->children[0];
            auto key=part->name;for(auto &c:key)if(c>='A' && c<='Z')c=char(c-'A'+'a');
            auto value="date_part("+field+","+date+")";
            if(key=="year" || key=="isoyear")value="CASE WHEN "+value+"<=0 THEN "+value+"-1 ELSE "+value+" END";
            return "CASE WHEN "+field+" IS NULL OR "+date+" IS NULL THEN CAST(NULL AS INTEGER) WHEN NOT isfinite("+date+") THEN CAST(error('date extraction requires finite DATE') AS INTEGER) ELSE CAST("+value+" AS INTEGER) END";
        }
        if(scalar_contract(e->name).family==ScalarFamily::TextRepeat){
            auto source=expression_sql(e->children[0]),count=expression_sql(e->children[1]);
            return "CASE WHEN "+source+" IS NULL OR "+count+" IS NULL THEN CAST(NULL AS VARCHAR) WHEN CAST(strlen("+source+") AS BIGINT)*CAST("+count+" AS BIGINT)>1073741819 THEN CAST(error('requested repeat result too large') AS VARCHAR) ELSE repeat("+source+","+count+") END";
        }
        if(scalar_contract(e->name).family==ScalarFamily::TextPad){
            auto source=expression_sql(e->children[0]),length=expression_sql(e->children[1]),fill=e->children.size()==3?expression_sql(e->children[2]):"' '";
            return "CASE WHEN "+source+" IS NULL OR "+length+" IS NULL OR "+fill+" IS NULL THEN CAST(NULL AS VARCHAR) WHEN "+fill+"='' THEN left("+source+",greatest("+length+",0)) WHEN "+length+">268435454 THEN CAST(error('requested padding length too large') AS VARCHAR) ELSE "+e->name+"("+source+","+length+","+fill+") END";
        }
        if(e->name=="concat_ws" && e->children.size()==1)return "concat_ws("+expression_sql(e->children[0])+",CAST(NULL AS VARCHAR))";
        if(e->name=="null_if")return "NULLIF("+expression_sql(e->children[0])+","+expression_sql(e->children[1])+")";
        if(e->name=="distinct_from")return "("+expression_sql(e->children[0])+" IS DISTINCT FROM "+expression_sql(e->children[1])+")";
        if(e->name=="not")return "(NOT "+expression_sql(e->children.at(0))+")";
        if(e->name=="in" || e->name=="not_in"){
            std::string result="("+expression_sql(e->children.at(0))+(e->name=="in"?" IN (":" NOT IN (");
            for(size_t i=1;i<e->children.size();++i){if(i>1)result+=",";result+=expression_sql(e->children[i]);}return result+"))";
        }
        if(e->name=="like" || e->name=="not_like")return "("+expression_sql(e->children.at(0))+(e->name=="like"?" LIKE ":" NOT LIKE ")+expression_sql(e->children.at(1))+" ESCAPE "+(e->children.size()==3?expression_sql(e->children[2]):"'\\'")+")";
        if(e->name=="lower")return "translate("+expression_sql(e->children[0])+",'ABCDEFGHIJKLMNOPQRSTUVWXYZ','abcdefghijklmnopqrstuvwxyz')";
        if(e->name=="substring"){
            auto value=expression_sql(e->children[0]),start=expression_sql(e->children[1]);
            auto position="CASE WHEN "+start+">=1 THEN "+start+" ELSE 1 END";
            if(e->children.size()==2)return "CASE WHEN "+start+" IS NULL THEN NULL ELSE substring("+value+","+position+") END";
            auto length=expression_sql(e->children[2]);
            return "CASE WHEN "+value+" IS NULL OR "+start+" IS NULL OR "+length+" IS NULL THEN NULL WHEN "+length+"<0 THEN error('negative substring length not allowed') ELSE substring("+value+","+position+",greatest(CASE WHEN "+start+">=1 THEN "+length+" ELSE "+length+"+"+start+"-1 END,0)) END";
        }
        std::string result=e->name+"(";
        for(size_t i=0;i<e->children.size();++i){if(i)result+=",";result+=expression_sql(e->children[i]);}return e->name=="round" ? "CAST("+result+") AS "+type_sql(e->type)+")" : result+")";
    }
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
// Conservative fallibility classification for relational rewrites and lazy
// window arguments. It is not a request to execute/materialize a subtree:
// DuckDB owns evaluation and reports errors for the work it consumes.
bool expression_requires_acceptance(const Expression &expression,unsigned depth) {
    if(!expression)return false;
    if(depth>=64)throw std::invalid_argument("expression acceptance depth");
    const auto &e=*expression;
    if(e.kind==ExpressionKind::Scalar && scalar_contract(e.name).requires_acceptance)return true;
    if(e.kind==ExpressionKind::Add || e.kind==ExpressionKind::Subtract || e.kind==ExpressionKind::Multiply || e.kind==ExpressionKind::Divide)return true;
    if(e.kind==ExpressionKind::Cast && e.children.size()==1 && e.children[0]) {
        // DuckDB propagates a literal NULL without invoking the value cast.
        // Nullable columns and expressions can still fail and retain acceptance.
        if(e.children[0]->kind==ExpressionKind::Null)return false;
        const auto source=e.children[0]->type,target=e.type;
        bool widening=source==target || (widened_integer_type(source)!=source && target==widened_integer_type(source)) || (source.kind==TypeKind::Float && target.kind==TypeKind::Double) || (source.kind==TypeKind::SmallInt && (target.kind==TypeKind::Integer || target.kind==TypeKind::BigInt)) || (source.kind==TypeKind::Integer && target.kind==TypeKind::BigInt);
        if(target.kind==TypeKind::Decimal) {
            const auto integer_digits=target.precision-target.scale;
            widening|=(source.kind==TypeKind::SmallInt && integer_digits>=5) || (source.kind==TypeKind::Integer && integer_digits>=10) || (source.kind==TypeKind::BigInt && integer_digits>=19) ||
                (source.kind==TypeKind::Decimal && integer_digits>=source.precision-source.scale && target.scale>=source.scale);
        }
        if(!widening)return true;
    }
    for(const auto &child:e.children)if(expression_requires_acceptance(child,depth+1))return true;
    return false;
}
} // namespace cspark

namespace cspark {

Expression cast_expression(Expression e,DataType t) {require(bool(e),"missing cast argument");type_sql(t);return cast(e,t);}

} // namespace cspark

namespace cspark {
ScalarContract scalar_contract(const std::string &name) {
    static const ScalarContract contracts[]{
        {"__cspark_bound_subquery","",2,34,ScalarFamily::BoundSubquery,true},
        {"__cspark_bound_exists","",2,34,ScalarFamily::BoundSubquery,true},
        {"__cspark_bound_mark","",3,35,ScalarFamily::BoundSubquery,true},
        {"__cspark_bound_mark_true","",3,35,ScalarFamily::BoundSubquery,true},
        {"__cspark_bound_mark_output","",3,3,ScalarFamily::BoundParameter,true},
        {"__cspark_bound_series_value","",2,2,ScalarFamily::BoundParameter,true},
        {"__cspark_bound_parameter","",2,2,ScalarFamily::BoundParameter,true},
        {"__cspark_regr_pair","",2,2,ScalarFamily::RegressionPair,false,61},
        {"__cspark_scalar_value","",2,2,ScalarFamily::ScalarSubqueryValue,true,58},
        {"__cspark_slice_bounds","",3,3,ScalarFamily::SliceBounds,true,67},
        {"__cspark_deferred_error","",2,2,ScalarFamily::DeferredError,true,68},
        {"__cspark_range_bucket","",6,6,ScalarFamily::RangeBucket,false,39},
        {"__cspark_partition_hash","hash",1,10000,ScalarFamily::PartitionHash,false,38},
        {"repeat","repeat",2,2,ScalarFamily::TextRepeat,true,36},
        {"concat_ws","concat_ws",1,10000,ScalarFamily::TextConcatWs,true,30},
        {"greatest","greatest",1,10000,ScalarFamily::Extremum,true,29}, {"least","least",1,10000,ScalarFamily::Extremum,true,29},
        {"null_if","nullif",2,2,ScalarFamily::NullIf,true,28},
        {"lpad","lpad",2,3,ScalarFamily::TextPad,true,27}, {"rpad","rpad",2,3,ScalarFamily::TextPad,true,27},
        {"distinct_from","",2,2,ScalarFamily::NullSafeEquality,false,26},
        {"date_extract","date_part",2,2,ScalarFamily::DateExtract,true,25},
        {"abs","abs",1,1,ScalarFamily::Absolute,true,8}, {"lower","translate",1,1,ScalarFamily::TextCase,false}, {"round","round",1,2,ScalarFamily::Round,true},
        {"floor","floor",1,1,ScalarFamily::NumericIntegral,false,20}, {"ceil","ceil",1,1,ScalarFamily::NumericIntegral,false,20},
        {"ceiling","ceil",1,1,ScalarFamily::NumericIntegral,false,20}, {"trunc","trunc",1,2,ScalarFamily::Truncate,true,20},
        {"sign","sign",1,1,ScalarFamily::NumericSign,false,20}, {"mod","%",2,2,ScalarFamily::Modulo,true,20},
        {"upper","translate",1,1,ScalarFamily::TextCase,false,16},
        {"length","length",1,1,ScalarFamily::TextMeasure,true,16},
        {"char_length","length",1,1,ScalarFamily::TextMeasure,true,16},
        {"octet_length","strlen",1,1,ScalarFamily::TextMeasure,true,16},
        {"btrim","trim",1,2,ScalarFamily::TextTransform,false,16},
        {"ltrim","ltrim",1,2,ScalarFamily::TextTransform,false,16},
        {"rtrim","rtrim",1,2,ScalarFamily::TextTransform,false,16},
        {"replace","replace",3,3,ScalarFamily::TextTransform,false,16},
        {"strpos","strpos",2,2,ScalarFamily::TextPosition,true,16},
        {"reverse","reverse",1,1,ScalarFamily::TextTransform,false,16},
        {"left","left",2,2,ScalarFamily::TextSlice,false,16},
        {"right","right",2,2,ScalarFamily::TextSlice,false,16},
        {"not","",1,1,ScalarFamily::BooleanNot,false}, {"in","",2,10000,ScalarFamily::Membership,false}, {"not_in","",2,10000,ScalarFamily::Membership,false},
        {"substring","substring",2,3,ScalarFamily::Substring,true}, {"concat","concat",1,10000,ScalarFamily::TextConcat,false},
        {"like","like_escape",2,3,ScalarFamily::TextPredicate,true}, {"not_like","not_like_escape",2,3,ScalarFamily::TextPredicate,true}};
    for(const auto &contract:contracts)if(name==contract.name)return contract;
    throw std::invalid_argument("unsupported scalar function: "+name);
}

} // namespace cspark
