#include "../shared/native_query_expression.hpp"
#include "../shared/native_sample.hpp"
#include "../shared/numeric_text_validation.hpp"
#include "../shared/mapped_text.hpp"
#include "../shared/mapped_numeric.hpp"
#include "../shared/scalar_calls.hpp"
#include <duckdb/main/connection.hpp>
#include <duckdb/common/types/decimal.hpp>
#include <duckdb/common/types/uuid.hpp>
#include <cmath>
#include <limits>
#include <string_view>
#include "lemo/plan/native_scalar.hpp"
#include "lemo/plan/native_aggregate.hpp"
#include "lemo/plan/native_range.hpp"
#include "lemo/native_planning/task.hpp"
#include "lemo/duckdb/types.hpp"
#include <duckdb/planner/planner.hpp>
#include <duckdb/execution/expression_executor.hpp>
#include <duckdb/main/client_context.hpp>
#include <duckdb/parser/statement/select_statement.hpp>
#include <duckdb/parser/query_node/select_node.hpp>
#include <duckdb/parser/tableref/emptytableref.hpp>
#include <duckdb/parser/literal.hpp>
#include <duckdb/parser/expression/columnref_expression.hpp>
#include <duckdb/parser/expression/star_expression.hpp>
#include <duckdb/parser/expression/constant_expression.hpp>
#include <duckdb/parser/expression/comparison_expression.hpp>
#include <duckdb/parser/expression/conjunction_expression.hpp>
#include <duckdb/parser/expression/operator_expression.hpp>
#include <duckdb/parser/expression/cast_expression.hpp>
#include <duckdb/parser/expression/function_expression.hpp>
#include <duckdb/parser/expression/case_expression.hpp>
#include <duckdb/parser/expression/window_expression.hpp>
#include <duckdb/parser/expression/subquery_expression.hpp>
#include <algorithm>
#include <stdexcept>

namespace lemo::native_query_detail {
d::LogicalType declared_type(const LogicalType &type) {
    if (type == pg_numeric_family) return d::LogicalType::UNKNOWN;
    return decode_duckdb_type(type);
}

std::optional<d::Value> scalar_trailing_argument(const ScalarContract &contract, size_t arity,
        std::optional<TrimPolicy> physical_trim) {
    using binding_detail::TextDefault;
    const std::string_view name(contract.name);
    if (const auto *pattern = numeric_text_validation_pattern(name)) return d::Value(pattern);
    if (const auto *call = binding_detail::find_text_call(name); call && arity == contract.min_args) {
        switch (call->default_argument()) {
        case TextDefault::NullValue: return d::Value(d::LogicalType::VARCHAR);
        case TextDefault::PadSpace: return d::Value(" ");
        case TextDefault::SubstringLength: return d::Value::BIGINT(std::numeric_limits<uint32_t>::max());
        case TextDefault::TrimSet:
            if (physical_trim && binding_detail::implicit_trim_space(*physical_trim))
                return d::Value(binding_detail::trim_space);
            break;
        case TextDefault::None: break;
        }
    }
    return {};
}
namespace {
void require(bool ok,const char *message) {if(!ok)throw std::invalid_argument(message);}
d::unique_ptr<d::ParsedExpression> range_calendar(const CalendarOffset &value,
    const std::function<d::unique_ptr<d::ParsedExpression>(const Expression &)> &factor) {
    require(value.infinity==0,"native RANGE interval infinity is unsupported");
    if(value.operation==0)return d::ConstantExpression::FromValue(d::Value::INTERVAL(value.months,value.days,value.micros));
    if(value.operation==1)return d::ConstantExpression::FromValue(d::Value(d::LogicalType::INTERVAL));
    d::vector<d::unique_ptr<d::ParsedExpression>> arguments;
    for(const auto &child:value.arguments)arguments.push_back(range_calendar(child,factor));
    if(value.factor)arguments.push_back(factor(*value.factor));
    const auto name=value.operation==2?"+":value.operation==3 || value.operation==4?"-":value.operation==5?"*":value.operation==6?"/":nullptr;
    require(name,"native RANGE interval operation");
    return d::make_uniq<d::FunctionExpression>(d::Identifier(name),std::move(arguments),nullptr,nullptr,false,true);
}
// Keep COUNT compatibility inside native aggregate inputs. Filtering the
// relation itself would remove groups whose arguments are all NULL.
void count_compat_arguments(d::vector<d::unique_ptr<d::ParsedExpression>> &arguments,
    d::unique_ptr<d::ParsedExpression> &filter,bool distinct) {
    for(const auto &argument:arguments) {
        d::vector<d::unique_ptr<d::ParsedExpression>> child;child.push_back(argument->Copy());
        auto present=d::make_uniq<d::OperatorExpression>(d::ExpressionType::OPERATOR_IS_NOT_NULL,std::move(child));
        if(filter)filter=d::make_uniq<d::ConjunctionExpression>(d::ExpressionType::CONJUNCTION_AND,std::move(filter),std::move(present));
        else filter=std::move(present);
    }
    if(distinct) {
        // A native comparison key preserves tuple equality (including NaN and
        // signed zero) without introducing a private STRUCT boundary. The
        // existing NULL filter still defines COUNT's all-arguments-present rule.
        d::vector<d::unique_ptr<d::ParsedExpression>> keys;
        for (auto &argument : arguments) {
            keys.push_back(std::move(argument));
            keys.push_back(d::ConstantExpression::FromValue(d::Value("ASC NULLS FIRST")));
        }
        arguments.clear();
        arguments.push_back(d::make_uniq<d::FunctionExpression>(d::Identifier("create_sort_key"), std::move(keys)));
    } else arguments.clear();
}
}
namespace {
// DuckDB infers the type from the spelling, including the leading zero.
// RANGE uses the shortest exact spelling. For ordinary NUMERIC only drop
// that zero when it would force a representable fraction through DOUBLE.
d::Literal numeric_literal(std::string text, bool range = false) {
    if (range) require(canonical_native_range_numeric(text) == text, "noncanonical native RANGE numeric literal");
    else validate_native_analysis_numeric(text);
    if (text.empty()) return d::Literal::Null();
    const size_t begin = text.front() == '-' ? 1 : 0;
    if (text.find('.') == std::string::npos) {
        text += '.'; // A whole NUMERIC still has DECIMAL scale zero.
    } else if (text.compare(begin, 2, "0.") == 0 &&
               (range || text.size() - begin - 2 == d::Decimal::MAX_WIDTH_DECIMAL)) {
        text.erase(begin, 1);
    }
    return d::Literal::Number(std::move(text));
}

const std::string &numeric_text(const BoundExpression &value) {
    require(value.children.size() == 1 && value.children[0] &&
            value.children[0]->kind == ExpressionKind::TextLiteral && value.children[0]->children.empty() &&
            declared_type(value.children[0]->type) == d::LogicalType::VARCHAR, "native numeric literal signature");
    return value.children[0]->name;
}

d::unique_ptr<d::ParsedExpression> cast_call(const std::string &name, const d::LogicalType &target,
        d::vector<d::unique_ptr<d::ParsedExpression>> args) {
    require(args.size() == 1, "native cast arity");
    if (name == "__lemo_bigint_to_text") {
        require(target == d::LogicalType::VARCHAR, "native BIGINT to TEXT result type");
        const d::Identifier function_name(name);
        auto function = d::make_uniq<d::FunctionExpression>(function_name, std::move(args));
        function->SetQualifiedName(d::QualifiedName("system", "main", function_name));
        return function;
    }
    return d::make_uniq<d::CastExpression>(target, std::move(args[0]));
}

// Computations have no target type here. DuckDB selects the overload and
// return type from the operands before any enclosing CAST is applied.
d::unique_ptr<d::ParsedExpression> scalar_call(ExpressionKind kind, const std::string &function_name,
        d::vector<d::unique_ptr<d::ParsedExpression>> args, bool blob_argument = false,
        NativeQueryDialect dialect = NativeQueryDialect::Unspecified) {
    using E = ExpressionKind;
    if (kind == E::Add || kind == E::Subtract || kind == E::Multiply || kind == E::Divide) {
        const char *name = kind == E::Add ? "+" : kind == E::Subtract ? "-" : kind == E::Multiply ? "*" : "/";
        return d::make_uniq<d::FunctionExpression>(d::Identifier(name), std::move(args), nullptr, nullptr, false, true);
    }
    if(kind==E::Coalesce)
        return d::make_uniq<d::OperatorExpression>(d::ExpressionType::OPERATOR_COALESCE,std::move(args));
    if(kind==E::Case) {
        auto result=d::make_uniq<d::CaseExpression>();
        for(size_t i=0;i+1<args.size();i+=2)result->CaseChecksMutable().push_back({std::move(args[i]),std::move(args[i+1])});
        result->ElseMutable()=std::move(args.back());return result;
    }
    if(kind==E::Scalar) {
        if(function_name=="__lemo_native_grouping") {
            auto grouping=d::make_uniq<d::OperatorExpression>(d::ExpressionType::GROUPING_FUNCTION,std::move(args));
            return d::make_uniq<d::CastExpression>(d::LogicalType::INTEGER,std::move(grouping));
        }
        if(function_name=="count_star" || function_name=="count" || function_name=="sum" || function_name=="min" || function_name=="max" || function_name=="avg")
            return d::make_uniq<d::FunctionExpression>(d::Identifier(function_name),std::move(args));
        if (const auto op = binding_detail::numeric_operation(function_name, args.size())) {
            // DuckDB has a unary ROUND overload. Only the tie-to-even
            // adapter needs an explicit scale in the parsed call.
            if (*op == binding_detail::NumericOp::RoundEven)
                args.push_back(d::ConstantExpression::FromValue(d::Value::INTEGER(binding_detail::default_round_scale)));
            return d::make_uniq<d::FunctionExpression>(d::Identifier(binding_detail::numeric_name(*op)), std::move(args));
        }
        const auto &profile = query_dialect_profile(dialect);
        if (const auto *call = binding_detail::adapted_call(function_name, args.size())) {
            if (call->contract.family == ScalarFamily::TextMeasure) {
                const auto measure = binding_detail::text_measure(call->op, blob_argument, profile.text_length);
                auto result = d::make_uniq<d::FunctionExpression>(d::Identifier(measure.native_name), std::move(args));
                if (!measure.cast_to_integer) return result;
                return d::make_uniq<d::CastExpression>(binding_detail::text_result_type(), std::move(result));
            }
            return d::make_uniq<d::FunctionExpression>(d::Identifier(call->contract.native_name), std::move(args));
        }
        const auto contract=native_scalar_contract(function_name,args.size());
        if (auto extra = scalar_trailing_argument(contract, args.size(), profile.trim))
            args.push_back(d::ConstantExpression::FromValue(std::move(*extra)));
        if (numeric_text_validation_pattern(function_name))
            return d::make_uniq<d::FunctionExpression>(d::Identifier("regexp_full_match"), std::move(args));
        if(contract.family==ScalarFamily::BooleanNot)
            return d::make_uniq<d::OperatorExpression>(d::ExpressionType::OPERATOR_NOT,std::move(args));
        if(contract.family==ScalarFamily::Membership)
            return d::make_uniq<d::OperatorExpression>(function_name=="in"?d::ExpressionType::COMPARE_IN:d::ExpressionType::COMPARE_NOT_IN,std::move(args));
        if(contract.family==ScalarFamily::NullSafeEquality)
            return d::make_uniq<d::ComparisonExpression>(d::ExpressionType::COMPARE_DISTINCT_FROM,std::move(args[0]),std::move(args[1]));
        if(contract.family==ScalarFamily::TextPredicate && args.size()==2)
            args.push_back(d::ConstantExpression::FromValue(d::Value("\\")));
        auto result=d::make_uniq<d::FunctionExpression>(d::Identifier(contract.native_name),std::move(args));
        if (contract.family == ScalarFamily::TextPosition)
            return d::make_uniq<d::CastExpression>(binding_detail::text_result_type(), std::move(result));
        return result;
    }
    if(kind==E::And || kind==E::Or)
        return d::make_uniq<d::ConjunctionExpression>(kind==E::And?d::ExpressionType::CONJUNCTION_AND:d::ExpressionType::CONJUNCTION_OR,std::move(args));
    if(kind==E::IsNull || kind==E::IsNotNull) {
        require(args.size()==1,"native null-test arity");
        return d::make_uniq<d::OperatorExpression>(kind==E::IsNull?d::ExpressionType::OPERATOR_IS_NULL:d::ExpressionType::OPERATOR_IS_NOT_NULL,std::move(args));
    }
    if(kind==E::Compare) {
        require(args.size()==2,"native comparison arity");d::ExpressionType type;
        if(function_name=="=")type=d::ExpressionType::COMPARE_EQUAL;
        else if(function_name=="<>" || function_name=="!=")type=d::ExpressionType::COMPARE_NOTEQUAL;
        else if(function_name=="<")type=d::ExpressionType::COMPARE_LESSTHAN;
        else if(function_name==">")type=d::ExpressionType::COMPARE_GREATERTHAN;
        else if(function_name=="<=")type=d::ExpressionType::COMPARE_LESSTHANOREQUALTO;
        else if(function_name==">=")type=d::ExpressionType::COMPARE_GREATERTHANOREQUALTO;
        else throw std::invalid_argument("unsupported native comparison");
        return d::make_uniq<d::ComparisonExpression>(type,std::move(args[0]),std::move(args[1]));
    }
    throw std::invalid_argument("unsupported native Query expression kind="+std::to_string(unsigned(kind))+" name="+function_name);
}
} // namespace

d::unique_ptr<d::ParsedExpression> observe_expression(int64_t id, d::unique_ptr<d::ParsedExpression> child) {
    d::vector<d::unique_ptr<d::ParsedExpression>> children;
    children.push_back(d::ConstantExpression::FromValue(d::Value::BIGINT(id)));
    children.push_back(std::move(child));
    return d::make_uniq<d::FunctionExpression>(d::Identifier("__lemo_observe_type"),std::move(children));
}

d::unique_ptr<d::ParsedExpression> common_operand_call(const BoundExpression &call,
        d::vector<d::unique_ptr<d::ParsedExpression>> arguments) {
    using E = ExpressionKind;
    require(call.children.size() == arguments.size() && arguments.size() >= 2, "invalid common operand arity");
    if (call.kind == E::Scalar) {
        const auto family = native_scalar_contract(call.name, arguments.size()).family;
        // DuckDB's NULLIF macro compares a=b but returns the original a.
        // Bind only the comparison here, without merging the CASE results.
        if (family == ScalarFamily::NullIf)
            return scalar_call(E::Compare, "=", std::move(arguments));
        require(family == ScalarFamily::Extremum || family == ScalarFamily::Membership ||
                family == ScalarFamily::NullSafeEquality, "invalid common operand function");
    } else {
        require(call.kind == E::Compare || call.kind == E::Coalesce ||
                (call.kind == E::Case && arguments.size() % 2 == 1), "invalid common operand call");
    }
    return scalar_call(call.kind, call.name, std::move(arguments));
}

bool is_numeric_marker(const BoundExpression &value) {
    return value.kind == ExpressionKind::Scalar &&
        (value.name == "__lemo_native_analysis_numeric" || value.name == "__lemo_native_range_numeric");
}

d::Value literal_value(const BoundExpression &value) {
    using E = ExpressionKind;
    if (is_numeric_marker(value)) {
        const auto &text = numeric_text(value);
        const bool range = value.name == "__lemo_native_range_numeric";
        if (range && text.empty()) return d::Value(d::LogicalType::DECIMAL(38, 0));
        return numeric_literal(text, range).ToValue();
    }
    require(value.children.empty(), "native literal arity");
    const auto type = decode_duckdb_type(value.type);
    switch (value.kind) {
    case E::Null:
        return d::Value(type);
    case E::Integer:
        require(type.IsIntegral(), "native integer type is not integral");
        return d::Value::BIGINT(value.integer).DefaultCastAs(type);
    case E::BooleanLiteral:
        require(type == d::LogicalType::BOOLEAN && (value.integer == 0 || value.integer == 1),
                "native BOOLEAN literal contract");
        return d::Value::BOOLEAN(value.integer != 0);
    case E::TextLiteral:
        require(type == d::LogicalType::VARCHAR, "native text literal contract");
        return d::Value(value.name);
    case E::DecimalLiteral: case E::DoubleLiteral: case E::DateLiteral:
        require((value.kind == E::DecimalLiteral && type.id() == d::LogicalTypeId::DECIMAL) ||
                (value.kind == E::DoubleLiteral && (type == d::LogicalType::DOUBLE || type == d::LogicalType::FLOAT)) ||
                (value.kind == E::DateLiteral && type == d::LogicalType::DATE), "native typed literal domain");
        return d::Value(value.name).DefaultCastAs(type);
    default:
        throw std::invalid_argument("expected a native literal");
    }
}

d::unique_ptr<d::ParsedExpression> NativeExpressionScope::parse(const Expression &value) const {
    return parse_node(value, block_, false);
}

d::unique_ptr<d::ParsedExpression> NativeExpressionScope::parse_unqualified(const Expression &value) const {
    return parse_node(value, block_, true);
}

d::unique_ptr<d::ParsedExpression> NativeExpressionScope::parse_node(
        const Expression &value, const NativeQueryBlock *owner, bool unqualified) const {
    require(bool(value), "missing native Query expression");
    using E = ExpressionKind;
    if (special && !(unqualified && value->kind == E::Column)) {
        auto resolved = special(value);
        if (resolved) return resolved;
    }
    const auto parse_child = [&](const Expression &child) {
        return parse_node(child, owner, unqualified);
    };
    if (value->kind == E::Scalar && value->name == "__lemo_native_analysis_numeric")
        return d::ConstantExpression::FromLiteral(numeric_literal(numeric_text(*value)));
    if(value->kind==E::Scalar && value->name=="__lemo_native_analysis_expression") {
        require(value->integer>0 && value->children.size()==1,"native analysis observer signature");
        return observe_expression(value->integer, parse_child(value->children[0]));
    }
    if(value->kind==E::Scalar && value->name=="__lemo_native_aggregate") {
        require(owner && value->children.empty() && value->integer > 0 &&
                uint64_t(value->integer) <= owner->aggregates.size(), "native aggregate reference");
        const auto &call = owner->aggregates.at(static_cast<size_t>(value->integer - 1));
        // Aggregate inputs still resolve lexical columns but cannot refer to
        // another aggregate or window in the same block.
        const auto input = [&](const Expression &arg) { return parse_node(arg, nullptr, unqualified); };
        d::vector<d::unique_ptr<d::ParsedExpression>> children;
        for (const auto &arg : call.arguments) children.push_back(input(arg));
        auto filter = call.filter ? input(call.filter) : nullptr;
        const bool compatible=native_count_compat(call.function,call.arguments.size());
        if(compatible)count_compat_arguments(children,filter,call.distinct);
        const auto name=compatible?(call.distinct?"count":"count_star"):call.function;
        return d::make_uniq<d::FunctionExpression>(d::Identifier(name),std::move(children),std::move(filter),nullptr,call.distinct);
    }
    if(value->kind==E::Scalar && value->name=="__lemo_native_window") {
        require(owner && value->integer > 0 && uint64_t(value->integer) <= owner->windows.size(),
                "native window reference");
        const auto &call = owner->windows.at(static_cast<size_t>(value->integer - 1));
        const bool compatible=native_count_compat(call.function,call.arguments.size());
        auto result=d::make_uniq<d::WindowExpression>("","",compatible?"count_star":call.function);
        d::vector<d::unique_ptr<d::ParsedExpression>> arguments;
        for(const auto &arg:call.arguments)arguments.push_back(parse_child(arg));
        auto filter=call.filter?parse_child(call.filter):nullptr;
        if(compatible)count_compat_arguments(arguments,filter,false);
        for(auto &argument:arguments)result->GetArgumentsMutable().emplace_back(std::move(argument));
        result->FilterMutable()=std::move(filter);
        for(const auto &partition:call.partitions)result->PartitionsMutable().push_back(parse_child(partition));
        for(const auto &order:call.order)result->OrderByMutable().emplace_back(
            order.descending?d::OrderType::DESCENDING:d::OrderType::ASCENDING,
            order.nulls_first?d::OrderByNullType::NULLS_FIRST:d::OrderByNullType::NULLS_LAST,parse_child(order.expression));
        const auto boundary=[&](NativeWindowBoundary kind) {
            using U=NativeWindowFrameUnit;
            switch(kind) {
            case NativeWindowBoundary::UnboundedPreceding:return d::WindowBoundary::UNBOUNDED_PRECEDING;
            case NativeWindowBoundary::Preceding:
                if(call.frame_unit==U::Range)return d::WindowBoundary::EXPR_PRECEDING_RANGE;
                return call.frame_unit==U::Groups?d::WindowBoundary::EXPR_PRECEDING_GROUPS:d::WindowBoundary::EXPR_PRECEDING_ROWS;
            case NativeWindowBoundary::CurrentRow:
                if(call.frame_unit==U::Range)return d::WindowBoundary::CURRENT_ROW_RANGE;
                return call.frame_unit==U::Groups?d::WindowBoundary::CURRENT_ROW_GROUPS:d::WindowBoundary::CURRENT_ROW_ROWS;
            case NativeWindowBoundary::Following:
                if(call.frame_unit==U::Range)return d::WindowBoundary::EXPR_FOLLOWING_RANGE;
                return call.frame_unit==U::Groups?d::WindowBoundary::EXPR_FOLLOWING_GROUPS:d::WindowBoundary::EXPR_FOLLOWING_ROWS;
            case NativeWindowBoundary::UnboundedFollowing:return d::WindowBoundary::UNBOUNDED_FOLLOWING;
            }
            throw std::invalid_argument("native window boundary");
        };
        switch(call.exclusion) {
        case NativeWindowExclusion::NoOthers:result->WindowExcludeMutable()=d::WindowExcludeMode::NO_OTHER;break;
        case NativeWindowExclusion::CurrentRow:result->WindowExcludeMutable()=d::WindowExcludeMode::CURRENT_ROW;break;
        case NativeWindowExclusion::Group:result->WindowExcludeMutable()=d::WindowExcludeMode::GROUP;break;
        case NativeWindowExclusion::Ties:result->WindowExcludeMutable()=d::WindowExcludeMode::TIES;break;
        }
        result->WindowStartMutable()=boundary(call.start);result->WindowEndMutable()=boundary(call.end);
        const auto offset=[&](bool start)->d::unique_ptr<d::ParsedExpression> {
            const auto &numeric=start?call.start_expression:call.end_expression;
            const auto &calendar=start?call.start_calendar:call.end_calendar;
            if(calendar)return range_calendar(*calendar, parse_child);
            if(numeric)return parse_child(numeric);
            return d::ConstantExpression::FromValue(d::Value::BIGINT(static_cast<int64_t>(start?call.start_offset:call.end_offset)));
        };
        if(call.start==NativeWindowBoundary::Preceding || call.start==NativeWindowBoundary::Following)result->StartExprMutable()=offset(true);
        if(call.end==NativeWindowBoundary::Preceding || call.end==NativeWindowBoundary::Following)result->EndExprMutable()=offset(false);
        if(call.function=="ntile")return d::make_uniq<d::CastExpression>(d::LogicalType::INTEGER,std::move(result));
        return result;
    }
    if(value->kind==E::Column) {
        if(unqualified)return d::make_uniq<d::ColumnRefExpression>(d::Identifier(value->name));
        return d::make_uniq<d::ColumnRefExpression>(d::vector<d::Identifier>{d::Identifier("s"+std::to_string(value->relation_id)),d::Identifier(value->name)});
    }
    if (value->kind == E::Integer || value->kind == E::DecimalLiteral || value->kind == E::DoubleLiteral ||
        value->kind == E::BooleanLiteral || value->kind == E::TextLiteral || value->kind == E::Null ||
        (value->kind == E::Scalar && value->name == "__lemo_native_range_numeric")) {
        return d::ConstantExpression::FromValue(literal_value(*value));
    }
    d::vector<d::unique_ptr<d::ParsedExpression>> args;
    // Bind the actual overload. A binary zero would widen DECIMAL negation.
    for (const auto &child : value->children)
        args.push_back(parse_child(child));
    if (value->kind == E::Cast) return cast_call(value->name, decode_duckdb_type(value->type), std::move(args));
    const bool blob = value->kind == E::Scalar && value->children.size() == 1 &&
        declared_type(value->children.front()->type) == d::LogicalType::BLOB;
    return scalar_call(value->kind, value->name, std::move(args), blob, dialect_);
}

// Called only after the projection validator has checked the entire batch.
// Only leaves enter the concrete descriptor converter. Computations go
// straight to DuckDB parsed expressions, with no imposed result type.
d::unique_ptr<d::ParsedExpression> NativeExpressionScope::parse_projection(const AnalysisExpression &e) const {
    using E = ExpressionKind;
    if (e.kind == E::Scalar && e.name == "__lemo_native_analysis_numeric")
        return d::ConstantExpression::FromLiteral(numeric_literal(e.children.front().name));
    if (e.kind == E::Scalar && e.name == "__lemo_native_analysis_expression")
        return observe_expression(e.integer, parse_projection(e.children.front()));
    if (e.children.empty()) {
        auto leaf = std::make_shared<const BoundExpression>(BoundExpression{
            e.kind, e.declaration.value(), true, e.relation_id, e.column_id, {}, e.name, e.integer, {}});
        return parse(leaf);
    }
    d::vector<d::unique_ptr<d::ParsedExpression>> args;
    for (const auto &child : e.children) args.push_back(parse_projection(child));
    if (e.kind == E::Cast) {
        require(e.declaration.has_value(), "missing declared type");
        return cast_call(e.name, decode_duckdb_type(*e.declaration), std::move(args));
    }
    return scalar_call(e.kind, e.name, std::move(args), false, dialect_);
}
BoundSampleControls bind_sample_controls(d::Connection &connection,const NativeQuerySample &sample) {
    require(bool(sample.percentage),"native BERNOULLI percentage is missing");
    BoundSampleControls result{};
    connection.context->RunFunctionInTransaction([&] {
        auto node=d::make_uniq<d::SelectNode>();node->from_table=d::make_uniq<d::EmptyTableRef>();
        const NativeExpressionScope controls;
        node->select_list.push_back(controls.parse(sample.percentage));
        if (sample.repeatable) node->select_list.push_back(controls.parse(sample.repeatable));
        auto statement=d::make_uniq<d::SelectStatement>();statement->node=std::move(node);
        d::Planner planner(*connection.context);planner.CreatePlan(std::move(statement));
        require(planner.plan && planner.plan->type==d::LogicalOperatorType::LOGICAL_PROJECTION &&
            planner.plan->expressions.size()==(sample.repeatable?2u:1u),"native sampling control binding");
        for(const auto &bound:planner.plan->expressions)
            require(bound->IsFoldable(),"native sampling controls must be independent constants");
        auto percentage=d::ExpressionExecutor::EvaluateScalar(*connection.context,*planner.plan->expressions[0]);
        require(!percentage.IsNull(),"native sampling percentage cannot be NULL");
        const auto value=percentage.GetValue<double>();
        require(std::isfinite(value) && value>=0 && value<=100,"native sampling percentage must be between 0 and 100");
        result.percentage=value;
        if(sample.repeatable) {
            auto seed=d::ExpressionExecutor::EvaluateScalar(*connection.context,*planner.plan->expressions[1]);
            require(!seed.IsNull(),"native sampling seed cannot be NULL");
            result.seed=seed.GetValue<d::idx_t>();
            require(d::optional_idx(*result.seed).IsValid(),"native sampling seed uses the reserved absent index");
        }
    });
    return result;
}
} // namespace lemo::native_query_detail
