#include "catalyst_query_builder.hpp"
#include "lemo/native_planning/catalyst_value_window.hpp"
#include "lemo/native_planning/catalyst_collation.hpp"
#include "lemo/native_planning/catalyst_bound_value_window.hpp"
#include <duckdb/main/connection.hpp>
#include <duckdb/optimizer/optimizer.hpp>
#include <unordered_set>
#include "lemo/catalyst/plans/logical/data_source_scan_relation.hpp"
#include <algorithm>
#include <iterator>
#include "lemo/catalyst/expressions/grouping.hpp"
#include "lemo/native_planning/catalyst_query.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include "lemo/plan/native_aggregate.hpp"
#include "lemo/plan/native_subquery.hpp"
#include "lemo/catalyst/expressions/scalar_subquery.hpp"
#include "lemo/catalyst/expressions/exists.hpp"
#include "lemo/catalyst/expressions/in_subquery.hpp"
#include "lemo/catalyst/expressions/sub_expr_utils.hpp"
#include "lemo/native_planning/catalyst_arithmetic.hpp"
#include "lemo/native_planning/catalyst_callable.hpp"
#include "lemo/catalyst/expressions/apply_function_expression.hpp"
#include "lemo/catalyst/expressions/datetime_expressions.hpp"
#include <duckdb/planner/expression/bound_comparison_expression.hpp>
#include <duckdb/main/client_context.hpp>
#include "lemo/native_planning/catalyst_aggregate.hpp"
#include "lemo/native_planning/catalyst_inline_table.hpp"
#include "lemo/native_planning/catalyst_local_relation.hpp"
#include "lemo/common/integer_series.hpp"
#include "lemo/catalyst/plans/logical/range.hpp"
#include "lemo/native_planning/catalyst_aggregate_window.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/expressions/boolean_expressions.hpp"
#include "lemo/catalyst/expressions/null_expressions.hpp"
#include "lemo/catalyst/expressions/conditional_expressions.hpp"
#include "lemo/catalyst/expressions/coalesce.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/duckdb/types.hpp"
#include "lemo/duckdb/semantic.hpp"
#include "lemo/catalyst/catalog/catalog_v2_util.hpp"
#include "lemo/catalyst/analysis/resolve_references_in_sort.hpp"
#include <cmath>
#include <duckdb/common/value_operations/value_operations.hpp>
#include <map>
#include <limits>
#include <set>

namespace lemo::catalyst_ingress_detail {

namespace {
// Check the producer even if no consumer reads the slot, or a later CAST
// hides the mismatch. AVG may bind to DOUBLE and integer SUM to HUGEINT.
void check_numeric_slot(const NativeQuery *query, LogicalType type, const d::LogicalType &bound) {
    if (!query || query->dialect != NativeQueryDialect::Postgres174V1 || type.kind != LogicalTypeId::Decimal) return;
    if (type == pg_numeric_family)
        require(bound.IsNumeric(), "Catalyst ingress NUMERIC slot has a nonnumeric bound result");
    else
        require(bound.EqualsIncludingCollation(decode_duckdb_type(type)),
                "Catalyst ingress NUMERIC slot disagrees with its declared precision");
}

c::PlanningBorrow<const c::AggregateExpression> bind_complete_aggregate(d::Connection &connection,
        const std::string &name, c::Expression::Children arguments, bool distinct,
        std::optional<c::Expression::Ptr> filter = {}) {
    if (filter)
        require((*filter)->data_type() == d::LogicalType::BOOLEAN,
            "Catalyst ingress aggregate FILTER must be BOOLEAN");
    auto access = execution::CurrentAccess::get();
    auto function = bind_native_catalyst_aggregate(connection, name, std::move(arguments));
    return c::NodeFactory<c::AggregateExpression>::make(access, function, c::AggregateMode::Complete,
        distinct, std::move(filter));
}

bool is_native_aggregate(const std::string &name) {
    static const std::set<std::string> functions{
        "count", "count_star", "sum", "min", "max", "avg", "stddev_samp", "stddev_samp_nan", "stddev_pop",
        "var_samp", "var_samp_nan", "var_pop", "bool_and", "bool_or", "covar_pop", "covar_samp", "corr",
        "skewness_pop", "skewness_pop_nan", "kurtosis_pop", "kurtosis_pop_nan", "first", "last",
        "regr_count", "regr_slope", "regr_intercept", "regr_r2", "regr_avgx", "regr_avgy",
        "regr_sxx", "regr_syy", "regr_sxy"};
    return functions.count(name)!=0 || native_bitwise_aggregate(name);
}
bool calendar_has_scale(const CalendarOffset &offset) {
    return offset.factor || std::any_of(offset.arguments.begin(),offset.arguments.end(),calendar_has_scale);
}
// Qualification only: prove each fixed interval kernel cannot overflow its
// separate native components. DuckDB still computes and owns every result.
c::PlanningBorrow<const c::Literal> frozen_calendar_offset(d::Connection &connection,
        const CalendarOffset &offset,size_t &entries,unsigned depth=0) {
    require(depth<64 && ++entries<=100000 && !offset.infinity && offset.operation<=4 && !offset.factor,
        "Catalyst ingress calendar RANGE requires a bounded finite additive constant tree");
    const auto arity=offset.operation==2 || offset.operation==3?2u:offset.operation==4?1u:0u;
    require(offset.arguments.size()==arity,"Catalyst ingress calendar RANGE additive arity");
    auto access=execution::CurrentAccess::get();
    if(offset.operation<=1)return c::NodeFactory<c::Literal>::make(access,offset.operation==1?
        d::Value(d::LogicalType::INTERVAL):d::Value::INTERVAL(offset.months,offset.days,offset.micros));
    const auto left=frozen_calendar_offset(connection,offset.arguments[0],entries,depth+1);
    const auto fits=[](int64_t left,int64_t right,int64_t minimum,int64_t maximum,bool subtract) {
        if(subtract)return right>0?left>=minimum+right:right<0?left<=maximum+right:true;
        return right>0?left<=maximum-right:right<0?left>=minimum-right:true;
    };
    c::Expression::Ptr operation;
    if(offset.operation==4) {
        if(!left->value().IsNull()) {
            const auto value=left->value().GetValue<d::interval_t>();
            require(value.months!=INT32_MIN && value.days!=INT32_MIN && value.micros!=INT64_MIN,
                "Catalyst ingress calendar RANGE constant negation may overflow");
        }
        operation=bind_native_unary_arithmetic(connection,c::NodeFactory<c::UnaryMinus>::make(access,left));
    } else {
        const auto right=frozen_calendar_offset(connection,offset.arguments[1],entries,depth+1);
        if(!left->value().IsNull() && !right->value().IsNull()) {
            const auto a=left->value().GetValue<d::interval_t>(),b=right->value().GetValue<d::interval_t>();
            const bool subtract=offset.operation==3;
            require(fits(a.months,b.months,INT32_MIN,INT32_MAX,subtract) &&
                fits(a.days,b.days,INT32_MIN,INT32_MAX,subtract) && fits(a.micros,b.micros,INT64_MIN,INT64_MAX,subtract),
                "Catalyst ingress calendar RANGE constant arithmetic may overflow");
        }
        c::PlanningBorrow<const c::BinaryArithmetic> expression;
        if(offset.operation==2)expression=c::NodeFactory<c::Add>::make(access,left,right);
        else expression=c::NodeFactory<c::Subtract>::make(access,left,right);
        operation=bind_native_binary_arithmetic(connection,expression);
    }
    auto value=CatalystExpressionCompiler(connection,c::AttributeSeq({})).evaluate_constant(operation);
    require(value.type()==d::LogicalType::INTERVAL,"Catalyst ingress calendar RANGE constant changed its native type");
    return c::NodeFactory<c::Literal>::make(access,std::move(value));
}
c::Expression::Ptr row_window_boundary(NativeWindowBoundary boundary, uint64_t offset) {
    auto access = execution::CurrentAccess::get();
    switch (boundary) {
    case NativeWindowBoundary::UnboundedPreceding:
        return c::NodeFactory<c::UnboundedPreceding>::make(access);
    case NativeWindowBoundary::UnboundedFollowing:
        return c::NodeFactory<c::UnboundedFollowing>::make(access);
    case NativeWindowBoundary::CurrentRow:
        return c::NodeFactory<c::CurrentRow>::make(access);
    case NativeWindowBoundary::Preceding:
    case NativeWindowBoundary::Following:
        require(offset <= uint64_t(std::numeric_limits<int64_t>::max()),
            "Catalyst ingress ROWS offset exceeds BIGINT bounds");
        const auto value = static_cast<int64_t>(offset);
        return c::NodeFactory<c::Literal>::make(access, d::Value::BIGINT(
            boundary == NativeWindowBoundary::Preceding ? -value : value));
    }
    throw std::invalid_argument("Catalyst ingress unknown ROWS boundary");
}
} // namespace

c::Expression::Ptr Builder::range_window_boundary(NativeWindowBoundary boundary, const Expression &offset,
        const std::optional<CalendarOffset> &calendar, c::NativeFrameDirection &direction) {
    if (boundary != NativeWindowBoundary::Preceding && boundary != NativeWindowBoundary::Following)
        return row_window_boundary(boundary,0);
    auto access = execution::CurrentAccess::get();
    const auto mark_direction = [&] {
        direction = boundary == NativeWindowBoundary::Preceding ?
            c::NativeFrameDirection::Preceding : c::NativeFrameDirection::Following;
    };
    if(calendar) {
        require(!offset,"Catalyst ingress calendar RANGE has two offset authorities");
        size_t entries=0;
        if (calendar_has_scale(*calendar)) {
            // Preserve the bound arithmetic tree for the native Window. A
            // division or scale can fail, even when its arguments are fixed.
            const auto bind_calendar=[&](auto &&bind,const CalendarOffset &node,unsigned depth) -> c::Expression::Ptr {
                require(depth<64 && ++entries<=100000 && !node.infinity && node.operation<=6,
                    "Catalyst ingress calendar RANGE scale limits");
                const size_t arity=node.operation==2 || node.operation==3?2:node.operation>=4?1:0;
                const bool scale=node.operation==5 || node.operation==6;
                require(node.arguments.size()==arity && bool(node.factor)==scale,"Catalyst ingress calendar RANGE scale arity");
                if (node.operation<=1) return c::NodeFactory<c::Literal>::make(access,node.operation==1?
                    d::Value(d::LogicalType::INTERVAL):d::Value::INTERVAL(node.months,node.days,node.micros));
                c::Expression::Children arguments;
                for (const auto &child:node.arguments) arguments.push_back(bind(bind,child,depth+1));
                if (scale) {
                    const auto factor=scalar(*node.factor,{});
                    require(factor->data_type()==d::LogicalType::DOUBLE && factor->foldable() && factor->deterministic(),
                        "Catalyst ingress calendar RANGE requires a fixed DOUBLE scale");
                    arguments.push_back(factor);
                }
                const char *name=node.operation==2?"+":node.operation<=4?"-":node.operation==5?"*":"/";
                std::vector<c::AnnotatedType> types;
                for (const auto &argument:arguments) types.emplace_back(argument->data_type(),argument->type_annotations());
                const auto function=bind_native_scalar_function(connection_,"main",name,std::move(types));
                auto result=c::NodeFactory<c::ApplyFunctionExpression>::make(access,function,std::move(arguments));
                require(result->resolved() && result->foldable() && result->data_type()==d::LogicalType::INTERVAL,
                    "Catalyst ingress calendar RANGE requires bound constant interval arithmetic");
                return result;
            };
            mark_direction();
            return bind_calendar(bind_calendar,*calendar,0);
        }
        auto literal=frozen_calendar_offset(connection_,*calendar,entries);
        if(literal->value().IsNull())return literal;
        const auto components=literal->value().GetValue<d::interval_t>();
        if (components.months <= 0 && components.days <= 0 && components.micros <= 0 &&
            (components.months < 0 || components.days < 0 || components.micros < 0)) {
            mark_direction();
            return literal;
        }
        require(components.months>=0 && components.days>=0 && components.micros>=0,
            "Catalyst ingress calendar RANGE requires nonnegative components with a fixed direction");
        if(boundary==NativeWindowBoundary::Following)return literal;
        const auto negative=bind_native_unary_arithmetic(connection_,c::NodeFactory<c::UnaryMinus>::make(access,literal));
        // Keep months/days/micros separate. Native negation must not replace
        // calendar arithmetic with a fixed number of days or microseconds.
        return c::NodeFactory<c::Literal>::make(access,
            CatalystExpressionCompiler(connection_,c::AttributeSeq({})).evaluate_constant(negative));
    }
    require(bool(offset),"Catalyst ingress RANGE offset is missing");
    // Preserve the existing literal/range proofs. Other constant trees
    // require native total evidence before freezing, so their errors and
    // side effects cannot move from window initialization into adaptation.
    const auto expected=frozen_integer_value(offset);
    const auto prepared=scalar(offset,{});
    auto literal=access.cast<const c::Literal>(prepared);
    const auto decimal_literal = [&](const c::Expression::Ptr &expression) -> c::PlanningBorrow<const c::Literal> {
        if (expression->data_type().id() != d::LogicalTypeId::DECIMAL) return {};
        if (const auto value = access.cast<const c::Literal>(expression)) return value;
        const auto cast = access.cast<const c::Cast>(expression);
        if (!cast || cast->mode() != c::CastMode::Native || !cast->binding_matches_input()) return {};
        const auto value = access.cast<const c::Literal>(cast->child());
        if (!value || (!value->data_type().IsIntegral() && value->data_type() != d::LogicalType::VARCHAR)) return {};
        const auto converted = value->value().TryCastAs(*connection_.context, cast->data_type());
        return converted ? c::NodeFactory<c::Literal>::make(access, *converted) : c::PlanningBorrow<const c::Literal>{};
    };
    if (!literal) literal = decimal_literal(prepared);
    if (!literal) {
        if (const auto minus = access.cast<const c::UnaryMinus>(prepared)) {
            if (const auto child = decimal_literal(minus->child())) {
                // The signed representation covers both signs for every admitted DECIMAL.
                const auto negation = bind_native_unary_arithmetic(connection_, c::NodeFactory<c::UnaryMinus>::make(access, child));
                literal = c::NodeFactory<c::Literal>::make(access,
                    CatalystExpressionCompiler(connection_, c::AttributeSeq({})).evaluate_constant(negation));
            }
        }
    }
    if(!literal && expected) {
        require(prepared->foldable() && prepared->deterministic(),"Catalyst ingress RANGE integer Cast requires a frozen deterministic input");
        auto value=CatalystExpressionCompiler(connection_,c::AttributeSeq({})).evaluate_constant(prepared);
        require(!value.IsNull() && value.type().IsIntegral() && value.GetValue<int64_t>()==*expected,
            "Catalyst ingress RANGE Cast changed its frozen integer value");
        literal=c::NodeFactory<c::Literal>::make(access,std::move(value));
    }
    if(!literal && frozen_null_count(offset)) {
        require(prepared->foldable() && prepared->deterministic(),"Catalyst ingress RANGE NULL Cast requires a frozen deterministic input");
        auto value=CatalystExpressionCompiler(connection_,c::AttributeSeq({})).evaluate_constant(prepared);
        require(value.IsNull() && value.type().IsNumeric(),"Catalyst ingress RANGE Cast changed its frozen numeric NULL");
        literal=c::NodeFactory<c::Literal>::make(access,std::move(value));
    }
    if(!literal) {
        const char *frozen_required="Catalyst ingress RANGE requires a frozen numeric literal, safe integer/NULL Cast or native total constant";
        const auto &type=prepared->data_type();
        require(prepared->foldable() && prepared->deterministic() && type.IsComplete() && type.IsNumeric() &&
            !type.HasAlias() && !prepared->type_annotations(),frozen_required);
        CatalystExpressionCompiler compiler(connection_,c::AttributeSeq({}));
        const auto native=compiler.compile(prepared);
        const auto facts=native_expression_properties(*native);
        require(facts.foldable && facts.consistent && !facts.volatile_expression && !facts.can_throw,frozen_required);
        auto value=compiler.evaluate_constant(prepared);
        require(value.type().EqualsIncludingCollation(type),"Catalyst ingress RANGE constant changed its native result type");
        literal=c::NodeFactory<c::Literal>::make(access,std::move(value));
    }
    require(literal && literal->data_type().IsNumeric(),
        "Catalyst ingress RANGE requires a frozen numeric literal or safe integer/NULL Cast");
    const auto &value = literal->value();
    // Keep the type: native ORDER/endpoint promotion can change peer groups.
    // WindowSpec still authenticates the original ORDER +/- offset family.
    if(value.IsNull())return literal;
    if (literal->data_type() == d::LogicalType::FLOAT || literal->data_type() == d::LogicalType::DOUBLE)
        require(std::isfinite(value.GetValue<double>()),"Catalyst ingress RANGE requires a finite numeric offset");
    // Preserve the operation chosen by DuckDB, including its overflow diagnostic.
    mark_direction();
    return literal;
}

c::LogicalPlan::Ptr Builder::window(const NativeQueryBlock &block,const c::LogicalPlan::Ptr &child) {
    auto access = execution::CurrentAccess::get();
    const auto input=child->output();
    struct Group {
        c::Expression::Children partitions;
        c::SortOrder::Ordering order;
        c::WindowFunctionType type;
        c::Window::WindowExpressions outputs;
    };
    std::vector<Group> groups;
    c::Project::ProjectList ordinary(input.begin(),input.end());
    std::vector<std::pair<c::Expression::Ptr,c::AttributePtr>> extracted;
    c::Window::WindowExpressions outputs;
    std::map<size_t,execution::PlanningBorrow<const c::Alias>> output_conversions;
    const auto extract_argument=[&](const c::Expression::Ptr &argument)->c::Expression::Ptr {
        if(argument->foldable())return argument;
        if(const auto named=access.cast<const c::NamedExpression>(argument))return named->to_attribute();
        const auto canonical=argument->canonicalized();
        if(argument->deterministic())for(const auto &entry:extracted)if(entry.first->fast_equals(*canonical))return entry.second;
        const auto alias=c::NodeFactory<c::Alias>::make(access,argument,"__native_window_arg_"+std::to_string(extracted.size()+1));
        consume_entries(1);ordinary.push_back(alias);extracted.emplace_back(canonical,alias->to_attribute());
        return alias->to_attribute();
    };
    struct PeerGroup {
        c::Expression::Children partitions;
        c::SortOrder::Ordering order;
        execution::PlanningBorrow<const c::Alias> rank,wide;
    };
    std::vector<PeerGroup> peer_groups;
    const auto frozen_count=[&](NativeWindowBoundary boundary,uint64_t legacy,const Expression &offset,
            bool allow_null,bool allow_negative) -> std::optional<int64_t> {
        if (!offset) {
            require(legacy <= uint64_t(INT64_MAX),"Catalyst ingress window frame offset exceeds BIGINT bounds");
            return int64_t(legacy);
        }
        require(!legacy && (boundary==NativeWindowBoundary::Preceding || boundary==NativeWindowBoundary::Following),
            "Catalyst ingress window frame expression requires a value boundary without a legacy count");
        const bool null_offset=allow_null && frozen_null_count(offset);
        const auto expected=frozen_integer_value(offset);
        const char *frozen_required="Catalyst ingress window frame requires a frozen integral literal, range-safe Cast or native total constant";
        if(expected && !allow_negative)require(*expected>=0,"Catalyst ingress window frame offset must be nonnegative");
        const auto native=scalar(offset,input);
        require(native->foldable() && native->deterministic(),frozen_required);
        CatalystExpressionCompiler compiler(connection_,c::AttributeSeq({}));
        if(!expected && !null_offset) {
            // A pure constant can be frozen without relocating an error or
            // side effect from window initialization, even for an empty input.
            // Keep the existing literal/range proof for narrowing Cast chains;
            // other trees must have actual native no-throw evidence.
            const auto &type=native->data_type();
            require(!type.HasAlias() && !native->type_annotations() &&
                (type==d::LogicalType::SMALLINT || type==d::LogicalType::INTEGER || type==d::LogicalType::BIGINT),frozen_required);
            const auto expression=compiler.compile(native);
            const auto facts=native_expression_properties(*expression);
            require(facts.foldable && facts.consistent && !facts.volatile_expression,frozen_required);
            if (facts.can_throw) {
                // The already-bound terminal LIMIT 0 erases the Window's
                // entire row domain. Keep the checked frame type without
                // evaluating a constant its native kernel cannot consume.
                require(block.has_slice && block.limit==std::optional<uint64_t>(0) && !block.limit_expression,
                    frozen_required);
                return 0;
            }
        }
        // Use the real bound tree, not a host-language conversion. Existing
        // shape/range proofs additionally authenticate their exact value.
        const auto value=compiler.evaluate_constant(native);
        if(null_offset)require(value.IsNull(),"Catalyst ingress window control changed its frozen NULL value");
        if(value.IsNull()) {
            require(allow_null && value.type().IsIntegral(),frozen_required);
            return {};
        }
        require(value.type().IsIntegral() && (!expected || value.GetValue<int64_t>()==*expected),
            "Catalyst ingress window frame Cast changed its frozen integer value");
        const auto count=value.GetValue<int64_t>();
        require(allow_negative || count>=0,"Catalyst ingress window frame offset must be nonnegative");
        return count;
    };
    const auto frame_direction=[](NativeWindowBoundary boundary) {
        if (boundary == NativeWindowBoundary::Preceding) return c::NativeFrameDirection::Preceding;
        if (boundary == NativeWindowBoundary::Following) return c::NativeFrameDirection::Following;
        return c::NativeFrameDirection::Infer;
    };
    const auto raw_count_boundary=[&](NativeWindowBoundary boundary,int64_t count) -> c::Expression::Ptr {
        if (frame_direction(boundary) == c::NativeFrameDirection::Infer) return row_window_boundary(boundary,0);
        return c::NodeFactory<c::Literal>::make(access,d::Value::BIGINT(count));
    };

    for (const auto &call:block.windows) {
        const bool ranking=call.function=="row_number" || call.function=="rank" || call.function=="dense_rank" ||
            call.function=="percent_rank" || call.function=="cume_dist";
        const bool aggregate=is_native_aggregate(call.function);
        const bool navigation=call.function=="lead" || call.function=="lag";
        const bool tile=call.function=="ntile";
        const bool controlled=call.function=="nth_value" || navigation || tile;
        const auto has_narrow_frame_cast=[](auto &&has_cast,const Expression &offset) -> bool {
            if (!offset || offset->kind!=ExpressionKind::Cast || offset->children.size()!=1) return false;
            if (offset->type.kind!=LogicalTypeId::SmallInt && offset->type.kind!=LogicalTypeId::Integer &&
                offset->type.kind!=LogicalTypeId::BigInt) return false;
            const auto &child=offset->children[0];
            return (frozen_integer_value(child) && !frozen_integer_value(offset)) || has_cast(has_cast,child);
        };
        const auto narrow_frame_cast=[&](const Expression &offset) {
            return has_narrow_frame_cast(has_narrow_frame_cast,offset);
        };
        const bool navigation_rows_init=navigation && call.frame_unit==NativeWindowFrameUnit::Rows &&
            (narrow_frame_cast(call.start_expression) || narrow_frame_cast(call.end_expression));
        const bool navigation_frame=navigation_rows_init || (navigation && call.frame_unit==NativeWindowFrameUnit::Range &&
            (call.start_expression || call.end_expression || call.start_calendar || call.end_calendar));
        // RANK does not use ROWS boundaries to calculate its result, but
        // DuckDB's shared Window executor still initializes the expressions.
        const bool rank_rows_init=call.function=="rank" && call.frame_unit==NativeWindowFrameUnit::Rows &&
            call.exclusion==NativeWindowExclusion::NoOthers && (call.start_expression || call.end_expression);
        const bool ignores_frame=(ranking && !rank_rows_init) || (navigation && !navigation_frame) || tile;
        // Navigation ignores the user frame for value selection. A fixed
        // ROWS/GROUPS NULL or negative count has no effect when it is not consumed.
        // Discard only controls proved safe to evaluate.
        // General initialization and RANGE/calendar arithmetic remain explicit
        // refusals; do not add an unused Window or move an observable effect.
        if(navigation && !navigation_frame && (call.start_offset || call.end_offset || call.start_expression || call.end_expression ||
                call.start_calendar || call.end_calendar)) {
            require((call.frame_unit==NativeWindowFrameUnit::Rows || call.frame_unit==NativeWindowFrameUnit::Groups) &&
                !call.start_calendar && !call.end_calendar,
                "Catalyst ingress navigation frame-offset initialization requires frozen ROWS/GROUPS controls");
            require(call.start_offset<=uint64_t(INT64_MAX) && call.end_offset<=uint64_t(INT64_MAX),
                "Catalyst ingress navigation frame offset exceeds BIGINT bounds");
            require(unsigned(call.start)<=3 && unsigned(call.end)>=1 && unsigned(call.start)<=unsigned(call.end),
                "Catalyst ingress invalid navigation frame boundary order");
            require(call.frame_unit!=NativeWindowFrameUnit::Groups || !call.order.empty(),
                "Catalyst ingress navigation GROUPS controls require ORDER BY");
            (void)frozen_count(call.start,call.start_offset,call.start_expression,true,true);
            (void)frozen_count(call.end,call.end_offset,call.end_expression,true,true);
        }
        const bool first_last=call.function=="first_value" || call.function=="last_value";
        require(aggregate || (controlled && !call.filter) || (first_last && call.arguments.size()==1 && !call.filter) ||
            (ranking && call.arguments.empty() && !call.filter),
            "Catalyst ingress Window requires a canonical ranking, first/last value or native aggregate instruction");
        const bool static_rows=call.frame_unit==NativeWindowFrameUnit::Rows &&
            !call.start_calendar && !call.end_calendar;
        const bool static_groups=call.frame_unit==NativeWindowFrameUnit::Groups &&
            !call.start_calendar && !call.end_calendar;
        const bool basic_range=call.frame_unit==NativeWindowFrameUnit::Range &&
            call.start==NativeWindowBoundary::UnboundedPreceding &&
            (call.end==NativeWindowBoundary::CurrentRow || call.end==NativeWindowBoundary::UnboundedFollowing) &&
            !call.start_offset && !call.end_offset &&
            !call.start_expression && !call.end_expression && !call.start_calendar && !call.end_calendar;
        const bool frozen_range=call.frame_unit==NativeWindowFrameUnit::Range;
        require(ignores_frame || static_rows || static_groups || frozen_range,
            "Catalyst ingress Window requires a frozen ROWS/GROUPS or RANGE frame");
        // Resolve against the immediate child after Aggregate/HAVING. A
        // group descriptor or aggregate marker may name its actual output
        // slot; raw source columns and Window results cannot escape scope.
        // Extract computed keys into the child Project before Window.
        // Foldable keys remain ordinary standard literals, as in Spark.
        const auto key_attribute=[&](const Expression &key, ComparisonKeyUse use) {
            require(bool(key),"Catalyst ingress Window key is missing");
            auto value = scalar(key, input);
            // Prepare once before partition distribution, SortOrder and
            // RankLike capture their slots. Payloads still use the source.
            if (native_dialect_transforms_key(*connection_.context, value->data_type(), use))
                value = bind_native_collation_key(connection_, c::NodeFactory<c::CollationKey>::make(access, value));
            return extract_argument(value);
        };
        c::Expression::Children partitions;
        for (const auto &key:call.partitions) partitions.push_back(key_attribute(key, ComparisonKeyUse::Hash));
        c::SortOrder::Ordering orders;
        c::Expression::Children internal_order;
        for (const auto &key:call.order) {
            auto attribute=key_attribute(key.expression, ComparisonKeyUse::Ordering);
            // PG exports typed temporal literals as a cast of their canonical
            // text. Prove a successful conversion before treating the key
            // as a literal. A failed conversion keeps its original expression.
            if (const auto cast = access.cast<const c::Cast>(attribute);
                cast && cast->mode() == c::CastMode::Native && cast->binding_matches_input()) {
                const auto type = cast->data_type();
                const auto literal = access.cast<const c::Literal>(cast->child());
                if (literal && literal->data_type() == d::LogicalType::VARCHAR &&
                    (type == d::LogicalType::DATE || type == d::LogicalType::TIME || type == d::LogicalType::TIMESTAMP)) {
                    if (auto converted = literal->value().TryCastAs(*connection_.context, type))
                        attribute = c::NodeFactory<c::Literal>::make(access, std::move(*converted));
                }
            }
            c::LogicalPlan::Attributes fields;
            for(const auto &named:ordinary)fields.push_back(named->to_attribute());
            orders.push_back(CatalystExpressionCompiler(connection_,c::AttributeSeq(fields)).bind_order(c::NodeFactory<c::SortOrder>::make(access, attribute,
                key.descending?c::SortDirection::descending():c::SortDirection::ascending(),
                key.nulls_first?c::NullOrdering::nulls_first():c::NullOrdering::nulls_last())));
            internal_order.push_back(attribute);
        }
        if((ranking || controlled) && orders.empty()) {
            // PG permits an unspecified row order. A constant makes the
            // standard ranking spec ordered while keeping all rows peers.
            const auto constant=c::NodeFactory<c::Literal>::make(access,d::Value::INTEGER(0));
            c::LogicalPlan::Attributes fields;
            for(const auto &named:ordinary)fields.push_back(named->to_attribute());
            orders.push_back(CatalystExpressionCompiler(connection_,c::AttributeSeq(fields)).bind_order(
                c::NodeFactory<c::SortOrder>::make(access,constant,c::SortDirection::ascending(),c::NullOrdering::nulls_first())));
            internal_order.push_back(constant);
        }
        c::Expression::Ptr function;
        bool cast_ntile=false;
        if(ranking) {
            execution::PlanningBorrow<const c::RankingWindowFunction> raw;
            if(call.function=="row_number")raw=c::NodeFactory<c::RowNumber>::make(access);
            else if(call.function=="rank")raw=c::NodeFactory<c::Rank>::make(access,internal_order);
            else if(call.function=="dense_rank")raw=c::NodeFactory<c::DenseRank>::make(access,internal_order);
            else if(call.function=="percent_rank")raw=c::NodeFactory<c::PercentRank>::make(access,internal_order);
            else raw=c::NodeFactory<c::CumeDist>::make(access);
            function=bind_native_ranking_window(connection_,raw);
            require(function->data_type().EqualsIncludingCollation(decode_duckdb_type(call.type)),
                "Catalyst ingress ranking Window result type disagrees with PG descriptor");
        } else if(controlled) {
            c::Expression::Children arguments;
            for(const auto &argument:call.arguments)arguments.push_back(scalar(argument,input));
            const auto control=tile?arguments[0]:arguments.size()>1?arguments[1]:
                c::Expression::Ptr(c::NodeFactory<c::Literal>::make(access,d::Value::INTEGER(1)));
            const auto count=c::IntegerLiteral::unapply(*control);
            // Do not evaluate or freeze an expression to discover its control
            // during PG adaptation. Invalid/NULL controls remain runtime facts.
            const bool fixed=count && ((tile || call.function=="nth_value")?*count>0:
                (call.function!="lag" || *count!=INT32_MIN));
            const bool fixed_navigation = fixed && navigation && !navigation_frame;
            if (navigation && arguments.size()==3) {
                const auto fallback=access.cast<const c::Literal>(arguments[2]);
                const auto value_type = arguments[0]->data_type();
                const auto default_type = arguments[2]->data_type();
                if (fallback && fallback->value().IsNull()) {
                    arguments[2] = c::NodeFactory<c::Literal>::make(access, d::Value(value_type),
                        arguments[0]->type_annotations());
                } else if (dialect() == NativeQueryDialect::Postgres174V1 &&
                        !value_type.EqualsIncludingCollation(default_type) &&
                        value_type.IsNumeric() && default_type.IsNumeric()) {
                    // PG NUMERIC arguments can acquire different scales or physical
                    // types during binding. Keep the cast in the default branch.
                    require(!value_type.HasAlias() && !value_type.HasExtensionInfo() && !arguments[0]->type_annotations() &&
                            !default_type.HasAlias() && !default_type.HasExtensionInfo() && !arguments[2]->type_annotations(),
                        "Catalyst ingress navigation requires plain numeric arguments");
                    const auto kind = call.function == "lead" ? c::NativeValueWindowKind::Lead : c::NativeValueWindowKind::Lag;
                    const auto target = bind_native_lead_lag_default_type(connection_, kind, value_type, default_type);
                    const auto converted = align_scalar_result(arguments[2], c::AnnotatedType(target),
                        CatalystExpressionCompiler(connection_, c::AttributeSeq(input)));
                    if (!fixed_navigation) {
                        // PhysicalWindow evaluates the default vector before looking up
                        // targets. Only the fixed kernel has a lazy presence CASE.
                        const auto cast = access.cast<const c::Cast>(converted);
                        require(cast && cast->binding_matches_input() && cast->native_binding()->safe_numeric_widening &&
                                cast->deterministic() && !arguments[2]->throwable(),
                            "Catalyst ingress runtime navigation requires a safe default widening");
                    }
                    arguments[2] = converted;
                }
            }
            if(tile) {
                function=bind_native_ranking_window(connection_,c::NodeFactory<c::NTile>::make(access,control),!fixed);
                cast_ntile=true;
            } else if (fixed_navigation) {
                const c::Expression::Ptr value=arguments.size()>2?arguments[2]:c::Expression::Ptr{};
                execution::PlanningBorrow<const c::LeadLag> raw;
                if(call.function=="lead")raw=c::NodeFactory<c::Lead>::make(access,arguments[0],control,value,false);
                else raw=c::NodeFactory<c::Lag>::make(access,arguments[0],control,value,false);
                function=bind_native_lead_lag(connection_,raw);
            } else if(fixed && !navigation) {
                function=bind_native_nth_value(connection_,c::NodeFactory<c::NthValue>::make(access,arguments[0],control,false));
            } else {
                function=c::NodeFactory<c::BoundValueWindow>::make(access,call.function,std::move(arguments));
                require(function->check_input_data_types().is_success(),"Catalyst ingress PG value Window argument types");
            }
        } else if(first_last) {
            // Spark registers first_value/last_value as First/Last aliases.
            // PG always respects NULLs. Keep the value expression inside the
            // call instead of introducing eager child-Project evaluation.
            const auto value=scalar(call.arguments[0],input);
            const auto native=call.function=="first_value"?bind_native_first(connection_,value,false):
                bind_native_last(connection_,value,false);
            function=c::NodeFactory<c::AggregateExpression>::make(access,native,c::AggregateMode::Complete,false,
                std::optional<c::Expression::Ptr>{});
        } else {
            c::Expression::Children arguments;
            for(const auto &argument:call.arguments) {
                const auto expression=scalar(argument,input);
                // FILTER belongs to this call. Pulling its arguments below
                // Window would evaluate them even for rejected input rows.
                arguments.push_back(call.filter?expression:extract_argument(expression));
            }
            std::optional<c::Expression::Ptr> filter;
            if (call.filter) filter = scalar(call.filter, input);
            function = bind_complete_aggregate(connection_, call.function, std::move(arguments), false, std::move(filter));
        }
        // Only ranking has the PG prosupport ROWS/RANGE equivalence. For an
        // aggregate, retain RANGE peers; with no ORDER all rows are peers.
        const bool whole=(aggregate || first_last || controlled) && !ignores_frame && (call.end==NativeWindowBoundary::UnboundedFollowing ||
            (call.order.empty() && call.frame_unit==NativeWindowFrameUnit::Range));
        const auto unit=call.function=="cume_dist"?c::RangeFrame:
            (ignores_frame || whole || call.frame_unit==NativeWindowFrameUnit::Rows?c::RowFrame:c::RangeFrame);
        c::Expression::Ptr end=whole?c::Expression::Ptr(c::NodeFactory<c::UnboundedFollowing>::make(access)):
            c::Expression::Ptr(c::NodeFactory<c::CurrentRow>::make(access));
        auto frame=c::NodeFactory<c::SpecifiedWindowFrame>::make(access,unit,
            c::NodeFactory<c::UnboundedPreceding>::make(access),end);
        if (!ignores_frame && static_rows) {
            // Preserve the complete signed frame in LP. Backend eligibility
            // (including its current int4 offset domain) is checked later.
            const auto row_bound=[&](NativeWindowBoundary boundary,uint64_t legacy,const Expression &offset)
                    -> std::pair<c::Expression::Ptr,c::NativeFrameDirection> {
                if ((navigation_rows_init && narrow_frame_cast(offset)) || (rank_rows_init && offset &&
                        !frozen_integer_value(offset) && !frozen_null_count(offset))) {
                    const auto value=scalar(offset,{});
                    require(value->foldable() && value->deterministic(),
                        "native Window ROWS initialization requires a stable constant");
                    auto widened=CatalystExpressionCompiler(connection_,c::AttributeSeq({})).bind_cast(
                        c::NodeFactory<c::Cast>::make(access,value,d::LogicalType::BIGINT));
                    return {std::move(widened),frame_direction(boundary)};
                }
                const auto count=frozen_count(boundary,legacy,offset,true,true);
                if (!count) return {c::NodeFactory<c::Literal>::make(access,d::Value(d::LogicalType::BIGINT)),frame_direction(boundary)};
                if (*count<0 || *count>INT32_MAX) return {raw_count_boundary(boundary,*count),frame_direction(boundary)};
                return {row_window_boundary(boundary,uint64_t(*count)),c::NativeFrameDirection::Infer};
            };
            const auto [lower,lower_direction]=row_bound(call.start,call.start_offset,call.start_expression);
            const auto [upper,upper_direction]=row_bound(call.end,call.end_offset,call.end_expression);
            frame=c::NodeFactory<c::SpecifiedWindowFrame>::make(access,c::RowFrame,lower,upper);
            frame=frame->with_native_row_semantics(lower_direction,upper_direction);
            frame=CatalystExpressionCompiler(connection_,c::AttributeSeq({})).bind_window_frame(frame);
            require(frame->check_input_data_types().is_success(),
                "Catalyst ingress invalid native ROWS frame boundaries");
        }
        const bool prepare_groups=!ignores_frame && static_groups;
        if(prepare_groups) {
            // Rank and offset each fit BIGINT, but their sum may not. The
            // exact decimal also has direct storage across native Window tasks.
            const auto peer_coordinate_type=d::LogicalType::DECIMAL(38,0);
            require(!call.order.empty(),"Catalyst ingress GROUPS requires ORDER BY");
            require(unsigned(call.start)<=3 && unsigned(call.end)>=1 && unsigned(call.start)<=unsigned(call.end),
                "Catalyst ingress invalid GROUPS boundary order");
            const auto lower=frozen_count(call.start,call.start_offset,call.start_expression,true,true).value_or(0);
            const auto upper=frozen_count(call.end,call.end_offset,call.end_expression,true,true).value_or(0);
            if (lower < 0 || upper < 0) {
                // Keep the original GROUPS operation for native validation.
                // Rewriting these counts as ordinal RANGE would change the
                // error reported by the window evaluator.
                frame=c::NodeFactory<c::SpecifiedWindowFrame>::make(access,c::GroupsFrame,
                    raw_count_boundary(call.start,lower),raw_count_boundary(call.end,upper),
                    std::nullopt,false,false,c::WindowFrameExclusion::NoOthers,
                    frame_direction(call.start),frame_direction(call.end));
            } else {
                auto peer_order=orders;
                const auto same_peer=[&](const PeerGroup &peer) {
                    if(peer.partitions.size()!=partitions.size() || peer.order.size()!=peer_order.size())return false;
                    for(size_t i=0;i<partitions.size();++i)if(!partitions[i]->semantic_equals(*peer.partitions[i]))return false;
                    for(size_t i=0;i<peer_order.size();++i)if(!peer_order[i]->semantic_equals(*peer.order[i]))return false;
                    return true;
                };
                auto peer=std::find_if(peer_groups.begin(),peer_groups.end(),same_peer);
                if(peer==peer_groups.end()) {
                    c::Expression::Children rank_keys;
                    for(const auto &order:peer_order)rank_keys.push_back(order->child());
                    const auto rank_function=bind_native_ranking_window(connection_,c::NodeFactory<c::DenseRank>::make(access,rank_keys));
                    const auto rank_frame=c::NodeFactory<c::SpecifiedWindowFrame>::make(access,c::RowFrame,
                        c::NodeFactory<c::UnboundedPreceding>::make(access),c::NodeFactory<c::CurrentRow>::make(access));
                    const auto rank_spec=c::NodeFactory<c::WindowSpecDefinition>::make(access,partitions,peer_order,rank_frame);
                    const auto rank=c::NodeFactory<c::Alias>::make(access,c::NodeFactory<c::WindowExpression>::make(access,rank_function,rank_spec),
                        "__native_peer_rank_"+std::to_string(peer_groups.size()+1));
                    const auto wide_cast=CatalystExpressionCompiler(connection_,c::AttributeSeq({rank->to_attribute()})).bind_cast(
                        c::NodeFactory<c::Cast>::make(access,rank->to_attribute(),peer_coordinate_type));
                    const auto wide=c::NodeFactory<c::Alias>::make(access,wide_cast,"__native_peer_order_"+std::to_string(peer_groups.size()+1));
                    consume_entries(4);peer_groups.push_back({partitions,peer_order,rank,wide});peer=std::prev(peer_groups.end());
                }
                const auto ordinal=peer->wide->to_attribute();
                orders={CatalystExpressionCompiler(connection_,c::AttributeSeq({ordinal})).bind_order(
                    c::NodeFactory<c::SortOrder>::make(access,ordinal,c::SortDirection::ascending(),c::NullOrdering::nulls_first()))};
                const auto group_boundary=[&](NativeWindowBoundary boundary,uint64_t count) -> c::Expression::Ptr {
                    const auto value=row_window_boundary(boundary,count);
                    if(const auto literal=access.cast<const c::Literal>(value))
                        return c::NodeFactory<c::Literal>::make(access,literal->value().DefaultCastAs(peer_coordinate_type));
                    return value;
                };
                frame=c::NodeFactory<c::SpecifiedWindowFrame>::make(access,c::RangeFrame,
                    group_boundary(call.start,uint64_t(lower)),group_boundary(call.end,uint64_t(upper)));
                frame=frame->with_native_range_semantics();
            }
        }
        const bool prepare_range = !ignores_frame && frozen_range && !basic_range && !orders.empty();
        if (prepare_range) {
            auto lower_direction = c::NativeFrameDirection::Infer;
            auto upper_direction = c::NativeFrameDirection::Infer;
            auto lower = range_window_boundary(call.start, call.start_expression, call.start_calendar, lower_direction);
            auto upper = range_window_boundary(call.end, call.end_expression, call.end_calendar, upper_direction);
            frame=c::NodeFactory<c::SpecifiedWindowFrame>::make(access,c::RangeFrame,std::move(lower),std::move(upper));
            frame=frame->with_native_range_semantics(lower_direction, upper_direction);
        }
        if (!ignores_frame) {
            c::WindowFrameExclusion exclusion;
            switch (call.exclusion) {
            case NativeWindowExclusion::NoOthers: exclusion=c::WindowFrameExclusion::NoOthers; break;
            case NativeWindowExclusion::CurrentRow: exclusion=c::WindowFrameExclusion::CurrentRow; break;
            case NativeWindowExclusion::Group: exclusion=c::WindowFrameExclusion::Group; break;
            case NativeWindowExclusion::Ties: exclusion=c::WindowFrameExclusion::Ties; break;
            default: throw std::invalid_argument("invalid native window exclusion");
            }
            frame=frame->with_exclusion(exclusion);
        }
        c::PlanningBorrow<const c::WindowFrame> actual_frame=frame;
        if(const auto offset=access.cast<const c::LeadLag>(function))actual_frame=offset->frame();
        auto spec=c::NodeFactory<c::WindowSpecDefinition>::make(access,partitions,orders,actual_frame);
        if (prepare_range || prepare_groups) {
            c::LogicalPlan::Attributes fields;
            for (const auto &named : ordinary) fields.push_back(named->to_attribute());
            for (const auto &peer : peer_groups) fields.push_back(peer.wide->to_attribute());
            spec=CatalystExpressionCompiler(connection_,c::AttributeSeq(fields)).bind_window_spec(spec);
            require(spec->resolved(),"Catalyst ingress RANGE requires qualified ORDER and offset arithmetic");
        }
        auto expression=c::NodeFactory<c::WindowExpression>::make(access,function,spec);
        // The LP carries bound functions and standard fields. Compiling a
        // whole task-local window is a later qualification responsibility.
        auto alias=c::NodeFactory<c::Alias>::make(access, expression,"__native_window_"+std::to_string(window_slots_.size()+1));
        auto exposed=alias->to_attribute();
        if(cast_ntile) {
            // Native NTile returns BIGINT; positive int4 buckets bound its
            // result, so the PG output boundary is a standard INTEGER cast.
            auto cast=CatalystExpressionCompiler(connection_,c::AttributeSeq({exposed})).bind_cast(
                c::NodeFactory<c::Cast>::make(access,exposed,d::LogicalType::INTEGER));
            const auto converted=c::NodeFactory<c::Alias>::make(access,cast,"__native_window_result_"+std::to_string(window_slots_.size()+1));
            output_conversions.emplace(outputs.size(),converted);exposed=converted->to_attribute();
        }
        check_numeric_slot(query_, call.type, exposed->data_type());
        window_slots_.push_back(exposed);
        if(aggregate || first_last || (controlled && !tile))aggregate_window_slots_.insert(window_slots_.size());
        outputs.push_back(alias);
        const auto type=c::window_function_type(function);
        const auto same_spec=[&](const Group &group) {
            if(group.type!=type || group.partitions.size()!=partitions.size() || group.order.size()!=orders.size())return false;
            for(size_t i=0;i<partitions.size();++i)if(!group.partitions[i]->semantic_equals(*partitions[i]))return false;
            for(size_t i=0;i<orders.size();++i)if(!group.order[i]->semantic_equals(*orders[i]))return false;
            return true;
        };
        auto group=std::find_if(groups.begin(),groups.end(),same_spec);
        if(group==groups.end())groups.push_back({std::move(partitions),std::move(orders),type,{alias}});
        else group->outputs.push_back(alias);
    }
    c::LogicalPlan::Ptr result=child;
    if(!extracted.empty())result=c::NodeFactory<c::Project>::make(access,std::move(ordinary),result);
    for(const auto &peer:peer_groups) {
        result=c::NodeFactory<c::Window>::make(access,c::Window::WindowExpressions{peer.rank},peer.partitions,peer.order,result);
        const auto output=result->output();c::Project::ProjectList projected(output.begin(),output.end());
        projected.push_back(peer.wide);consume_entries(2+projected.size());
        result=c::NodeFactory<c::Project>::make(access,std::move(projected),result);
    }
    for(auto &group:groups)result=c::NodeFactory<c::Window>::make(access,
        std::move(group.outputs),std::move(group.partitions),std::move(group.order),result);
    if(groups.size()==1 && extracted.empty() && output_conversions.empty() && peer_groups.empty())return result;
    // Physical frame preparation splits heterogeneous frames. Restore the
    // descriptor order here, independent of the stable specification groups.
    c::Project::ProjectList projected(input.begin(),input.end());
    for(size_t i=0;i<outputs.size();++i) {
        const auto converted=output_conversions.find(i);
        if(converted==output_conversions.end())projected.push_back(outputs[i]->to_attribute());
        else projected.push_back(converted->second);
    }
    return c::NodeFactory<c::Project>::make(access,std::move(projected),result);
}

c::LogicalPlan::Ptr Builder::aggregate(const NativeQueryBlock &block,const c::LogicalPlan::Ptr &child) {
    auto access = execution::CurrentAccess::get();
    const auto input=child->output();
    c::LogicalPlan::Expressions groups;
    c::Aggregate::AggregateList outputs;
    for (const auto &group:block.groups) {
        auto expression=scalar(group,input);
        groups.push_back(expression);
        auto named=access.cast<const c::NamedExpression>(expression);
        if (!named) {
            const auto previous=std::find_if(group_outputs_.begin(),group_outputs_.end(),[&](const auto &entry) {
                return same_group_descriptor(group,entry.first);
            });
            if (previous!=group_outputs_.end()) continue;
            named=c::NodeFactory<c::Alias>::make(access,expression,
                "__native_group_"+std::to_string(group_outputs_.size()+1));
            group_outputs_.emplace_back(group,named->to_attribute());
        }
        // Keep the actual grouping expressions for the source rule to pull
        // out below Aggregate. Public consumers reference only its outputs;
        // raw fields inside a compound grouping key remain out of scope.
        if (std::none_of(outputs.begin(),outputs.end(),[&](const auto &output) {
                return output->expr_id()==named->expr_id();
            })) outputs.push_back(named);
    }
    // Bind the entire aggregate list first so grouped AVG can reuse a
    // compatible SUM or COUNT regardless of the output order.
    std::vector<c::PlanningBorrow<const c::AggregateExpression>> calls;
    for (const auto &call : block.aggregates) {
        require(is_native_aggregate(call.function), "Catalyst ingress requires a canonical native aggregate instruction");
        c::Expression::Children arguments;
        for (const auto &argument : call.arguments) arguments.push_back(scalar(argument,input));
        std::optional<c::Expression::Ptr> filter;
        if (call.filter) filter = scalar(call.filter, input);
        calls.push_back(bind_complete_aggregate(connection_, call.function, std::move(arguments),
            call.distinct, std::move(filter)));
        check_numeric_slot(query_, call.type, calls.back()->data_type());
    }
    const bool rewrite_avg = !d::Optimizer::OptimizerDisabled(*connection_.context,
        d::OptimizerType::AGGREGATE_FUNCTION_REWRITER);
    const bool reuse_aggregates = !d::Optimizer::OptimizerDisabled(*connection_.context,
        d::OptimizerType::COMMON_AGGREGATE);
    for (size_t i=0; i<calls.size(); ++i) {
        c::Expression::Ptr expression = calls[i];
        const auto arguments = calls[i]->aggregate_function()->children();
        // DuckDB 2.0.0 AvgRewriteRule binds decimal SUM and COUNT before
        // dividing. Preserve the final projection across Partial/Final.
        if (rewrite_avg && block.aggregates[i].function == "avg" && !calls[i]->is_distinct() && !calls[i]->filter() &&
            arguments.size() == 1 && arguments[0]->deterministic() &&
            arguments[0]->data_type().id() == d::LogicalTypeId::DECIMAL &&
            block.grouping_sets.empty()) {
            const auto sum = bind_complete_aggregate(connection_, "sum", {arguments[0]}, false);
            const auto count = bind_complete_aggregate(connection_, "count", {arguments[0]}, false);
            const bool reuse = reuse_aggregates && std::any_of(calls.begin(),calls.end(),[&](const auto &other) {
                return sum->semantic_equals(*other) || count->semantic_equals(*other);
            });
            if (groups.empty() || reuse) {
                const auto division = bind_native_sql_arithmetic(connection_,
                    c::NodeFactory<c::Divide>::make(access, sum, count, native_division_mode(connection_)));
                if (division->resolved() &&
                        c::AnnotatedType(division->data_type(), division->type_annotations()) ==
                        c::AnnotatedType(calls[i]->data_type(), calls[i]->type_annotations()))
                    expression = division;
            }
        }
        auto alias = c::NodeFactory<c::Alias>::make(access,expression,
            "__native_aggregate_"+std::to_string(aggregate_slots_.size()+1));
        aggregate_slots_.push_back(alias->to_attribute());
        outputs.push_back(std::move(alias));
    }
    // GROUPING may occur inside expressions and in HAVING/ORDER BY. Keep
    // one output identity per bound descriptor, within this Aggregate only.
    std::function<void(const Expression &)> collect_grouping = [&](const Expression &marker) {
        if (!marker) return;
        consume_entries(1);
        if (marker->kind != ExpressionKind::Scalar || marker->name != "__lemo_native_grouping") {
            for (const auto &child : marker->children) collect_grouping(child);
            return;
        }
        require(block.aggregation && !marker->children.empty() && marker->children.size()<=31 && !marker->nullable && !marker->relation_id && !marker->column_id &&
            marker->qualifier.empty() && !marker->integer && marker->type == LogicalType{LogicalTypeId::Integer},
            "Catalyst ingress GROUPING requires a grouping expression and PG INTEGER output");
        for (const auto &entry : grouping_outputs_)
            if (same_group_descriptor(marker,entry.first)) return;
        c::LogicalPlan::Attributes slots;
        for (const auto &child:marker->children) {
            const auto descriptor=std::find_if(block.groups.begin(),block.groups.end(),[&](const auto &group) {
                return same_group_descriptor(child,group);
            });
            auto group=groups.end();
            if (descriptor!=block.groups.end()) {
                // Use the actual bound key for an identical PG descriptor.
                group=groups.begin()+(descriptor-block.groups.begin());
            } else {
                const auto argument=scalar(child,input);
                group=std::find_if(groups.begin(),groups.end(),[&](const auto &key) {
                    return argument->semantic_equals(*key);
                });
            }
            require(group!=groups.end(), "Catalyst ingress GROUPING argument is not its grouping key");
            c::Expression::Ptr bit=block.grouping_sets.empty()?
                c::Expression::Ptr(c::NodeFactory<c::Literal>::make(access,d::Value::BIGINT(0))):
                c::Expression::Ptr(c::NodeFactory<c::Grouping>::make(access,*group));
            const auto flag=c::NodeFactory<c::Alias>::make(access,bit,
                "__native_grouping_flag_"+std::to_string(outputs.size()));
            slots.push_back(flag->to_attribute());outputs.push_back(flag);
        }
        grouping_outputs_.emplace_back(marker,std::move(slots));
    };
    for (const auto &projection : block.projections) collect_grouping(projection.expression);
    collect_grouping(block.having);
    for (const auto &order : block.order) collect_grouping(order.expression);
    for (const auto &key : block.distinct_on) collect_grouping(key);
    if (!block.grouping_sets.empty()) {
        c::BaseGroupingSets::Groups selected;
        for (const auto &indices : block.grouping_sets) {
            c::Expression::Children selected_group;
            for (const auto index : indices) {
                require(index < groups.size(), "Catalyst ingress GROUPING SETS index is outside its grouping scope");
                selected_group.push_back(groups[index]);
            }
            selected.push_back(std::move(selected_group));
        }
        // Keep the declared key order even when the first set omits a key.
        // Duplicate set occurrences remain ordered; source lowering owns gid
        // masks and duplicate-position keys.
        const auto grouping = c::NodeFactory<c::GroupingSets>::make(access,std::move(selected),groups);
        groups = {grouping};
    }
    return c::NodeFactory<c::Aggregate>::make(access, std::move(groups),std::move(outputs),child);
}

bool Builder::same_group_descriptor(const Expression &left,const Expression &right) {
    consume_entries(1);
    if (!left || !right) return left==right;
    if (left->kind!=right->kind || !(left->type==right->type) || left->nullable!=right->nullable ||
            left->relation_id!=right->relation_id || left->column_id!=right->column_id ||
            left->qualifier!=right->qualifier || left->name!=right->name || left->integer!=right->integer ||
            left->children.size()!=right->children.size()) return false;
    for (size_t i=0;i<left->children.size();++i)
        if (!same_group_descriptor(left->children[i],right->children[i])) return false;
    return true;
}

} // namespace lemo::catalyst_ingress_detail
