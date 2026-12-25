#include "lemo/common/compilation_diagnostic.hpp"
#include "catalyst_query_builder.hpp"
#include "catalyst_lateral_read.hpp"
#include "../shared/numeric_text_validation.hpp"
#include "lemo/catalyst/expressions/bitwise_expressions.hpp"
#include "lemo/catalyst/expressions/math_expressions.hpp"
#include "lemo/catalyst/expressions/collection_operations.hpp"
#include <duckdb/main/connection.hpp>
#include <unordered_set>
#include "lemo/catalyst/plans/logical/data_source_scan_relation.hpp"
#include <algorithm>
#include "lemo/catalyst/expressions/grouping.hpp"
#include "lemo/native_planning/catalyst_query.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include "lemo/native_planning/catalyst_type_coercion.hpp"
#include "lemo/native_planning/catalyst_case_conversion.hpp"
#include "lemo/native_planning/catalyst_concat.hpp"
#include "lemo/native_planning/catalyst_least.hpp"
#include "lemo/native_planning/catalyst_like.hpp"
#include "lemo/native_planning/catalyst_callable.hpp"
#include "lemo/catalyst/expressions/apply_function_expression.hpp"
#include "lemo/native_planning/catalyst_string_unary.hpp"
#include "lemo/plan/native_analysis.hpp"
#include "lemo/plan/native_range.hpp"
#include "lemo/plan/native_subquery.hpp"
#include "lemo/catalyst/expressions/scalar_subquery.hpp"
#include "lemo/catalyst/expressions/exists.hpp"
#include "lemo/catalyst/expressions/in_subquery.hpp"
#include "lemo/catalyst/expressions/in.hpp"
#include "lemo/catalyst/expressions/sub_expr_utils.hpp"
#include "lemo/native_planning/catalyst_arithmetic.hpp"
#include "lemo/native_planning/catalyst_math.hpp"
#include "lemo/catalyst/expressions/datetime_expressions.hpp"
#include <duckdb/planner/expression/bound_comparison_expression.hpp>
#include <duckdb/main/client_context.hpp>
#include <duckdb/function/cast/cast_function_set.hpp>
#include <duckdb/main/settings.hpp>
#include "lemo/native_planning/catalyst_aggregate.hpp"
#include "lemo/native_planning/catalyst_inline_table.hpp"
#include "lemo/native_planning/catalyst_local_relation.hpp"
#include "lemo/common/integer_series.hpp"
#include "lemo/catalyst/plans/logical/range.hpp"
#include "lemo/native_planning/catalyst_ranking_window.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/expressions/boolean_expressions.hpp"
#include "lemo/catalyst/expressions/null_expressions.hpp"
#include "lemo/catalyst/expressions/conditional_expressions.hpp"
#include "lemo/catalyst/expressions/string_expressions.hpp"
#include "lemo/catalyst/expressions/coalesce.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/duckdb/types.hpp"
#include "lemo/catalyst/catalog/catalog_v2_util.hpp"
#include "lemo/catalyst/analysis/resolve_references_in_sort.hpp"
#include <map>
#include <limits>
#include <set>

namespace lemo::catalyst_ingress_detail {

c::Expression::Ptr Builder::quantified_extremum(const Expression &test,bool all,c::LogicalPlan::Ptr rhs,
        const c::LogicalPlan::Attributes &visible) {
    auto access=execution::CurrentAccess::get();
    consume_entries(80);
    // DuckDB PlanUncorrelatedSubquery/PlanExtremumRewrite. Do not use this
    // reduction for correlated MARK joins or tuple comparisons.
    auto eligible=visible;
    for(const auto &scope:outer_)eligible.insert(eligible.end(),scope.visible.begin(),scope.visible.end());
    require(native_read_detail::lateral_captures(rhs,eligible,{}).empty(),
        "Catalyst ingress ordered quantified extremum requires an uncorrelated RHS");
    auto left=scalar(test->children[0],visible);
    require(left->deterministic() && !left->exists([&](const c::Expression::Ptr &node) {
        return bool(access.cast<const c::SubqueryExpression<c::LogicalPlan>>(node));
    }),"Catalyst ingress ordered quantified left subqueries or volatility require owner staging");
    const auto right=rhs->output().at(0);
    CatalystExpressionCompiler compiler(connection_,c::AttributeSeq(visible));
    const auto target=compiler.find_subquery_comparison_type(
        c::AnnotatedType(left->data_type(),left->type_annotations()),
        c::AnnotatedType(right->data_type(),right->type_annotations()));
    require(target.has_value(),"Catalyst ingress ordered quantified operands have no native comparison type");
    for(const auto &type:{left->data_type(),right->data_type(),target->native_type}) {
        require(type.IsComplete() && !type.HasAlias() && !type.IsNested(),
            "Catalyst ingress ordered quantified extremum requires plain scalar types");
        if(type.id()==d::LogicalTypeId::VARCHAR) {
            require(d::StringType::GetCollation(type).empty() &&
                d::Settings::Get<d::DefaultCollationSetting>(*connection_.context).empty(),
                "Catalyst ingress ordered quantified collation requires a qualified extremum");
        }
    }
    require(!left->type_annotations() && !right->type_annotations() && !target->annotations,
        "Catalyst ingress ordered quantified extremum does not consume annotated types");
    auto operation=test->name;
    if(all) {
        if(operation=="<")operation=">=";
        else if(operation=="<=")operation=">";
        else if(operation==">")operation="<=";
        else if(operation==">=")operation="<";
    }
    const bool minimum=operation==">" || operation==">=";
    c::Aggregate::AggregateList outputs;
    const auto aggregate=[&](const char *name,c::Expression::Children arguments) {
        auto function=bind_native_catalyst_aggregate(connection_,name,std::move(arguments));
        auto expression=c::NodeFactory<c::AggregateExpression>::make(access,function,c::AggregateMode::Complete,false);
        outputs.push_back(c::NodeFactory<c::Alias>::make(access,expression,name));
    };
    aggregate(minimum?"min":"max",{right});
    aggregate("count_star",{});
    aggregate("count",{right});
    auto summary=c::NodeFactory<c::Aggregate>::make(access,c::Expression::Children{},std::move(outputs),rhs);
    auto definition=c::NodeFactory<c::CTERelationDef>::make(access,summary,c::CTERelationDef::new_id(),
        std::optional<c::CTERelationDef::OriginalPlanWithPredicates>{},false,true);
    // Three scalar readers must not run/duplicate the RHS three times. Reuse
    // the existing mandatory lexical CTE fence, with no runtime implementation
    // or new cross-query cache. Append only after every binding has succeeded.
    const auto slot=[&](size_t position) -> c::Expression::Ptr {
        const auto reference=access.cast<const c::CTERelationRef>(c::NodeFactory<c::CTERelationRef>::make(
            access,definition->id(),true,summary->output(),false)->new_instance());
        const auto project=c::NodeFactory<c::Project>::make(access,c::Project::ProjectList{
            c::NodeFactory<c::Alias>::make(access,reference->output().at(position),"__quantified_summary")},reference);
        return c::NodeFactory<c::ScalarSubquery>::make(access,project,c::Expression::Children{});
    };
    auto extremum=slot(0),count_star=slot(1),count_value=slot(2);
    const auto coerce=[&](c::Expression::Ptr value) -> c::Expression::Ptr {
        if(value->data_type().EqualsIncludingCollation(target->native_type))return value;
        return compiler.bind_cast(c::NodeFactory<c::Cast>::make(access,value,target->native_type));
    };
    const auto lhs=coerce(left),bound_extremum=coerce(extremum);
    execution::PlanningBorrow<const c::BinaryComparison> comparison;
    if(operation=="<")comparison=c::NodeFactory<c::LessThan>::make(access,lhs,bound_extremum);
    else if(operation=="<=")comparison=c::NodeFactory<c::LessThanOrEqual>::make(access,lhs,bound_extremum);
    else if(operation==">")comparison=c::NodeFactory<c::GreaterThan>::make(access,lhs,bound_extremum);
    else if(operation==">=")comparison=c::NodeFactory<c::GreaterThanOrEqual>::make(access,lhs,bound_extremum);
    else throw std::invalid_argument("Catalyst ingress extremum requires an ordered comparison");
    const c::Expression::Ptr yes=c::NodeFactory<c::Literal>::make(access,d::Value::BOOLEAN(true));
    const c::Expression::Ptr no=c::NodeFactory<c::Literal>::make(access,d::Value::BOOLEAN(false));
    const c::Expression::Ptr null=c::NodeFactory<c::Literal>::make(access,d::Value(d::LogicalType::BOOLEAN));
    c::CaseWhen::Branches branches{
        {c::NodeFactory<c::IsNull>::make(access,count_star),no},
        {compiler.bind_comparison(c::NodeFactory<c::EqualTo>::make(access,count_star,
            c::NodeFactory<c::Literal>::make(access,d::Value::BIGINT(0)))),no},
        {c::NodeFactory<c::IsNull>::make(access,lhs),null},
        {compiler.bind_comparison(comparison),yes},
        {compiler.bind_comparison(c::NodeFactory<c::GreaterThan>::make(access,count_star,count_value)),null}};
    c::Expression::Ptr result=c::NodeFactory<c::CaseWhen>::make(access,std::move(branches),no);
    if(all)result=c::NodeFactory<c::Not>::make(access,result);
    quantified_ctes_.push_back(definition);
    return result;
}

void Builder::coerce_comparison_inputs(c::Expression::Ptr &left, c::Expression::Ptr &right,
        d::ExpressionType operation, const c::LogicalPlan::Attributes &visible) {
    // PG has admitted the operator and retained its typed operands. DuckDB
    // owns the comparison domain; materialize its required conversions in
    // the permanent LP before publishing native comparison facts.
    d::LogicalType common;
    connection_.context->RunFunctionInTransaction([&] {
        common = d::BoundComparisonExpression::BindComparison(*connection_.context,
            left->data_type(), right->data_type(), operation);
    });
    auto access = execution::CurrentAccess::get();
    CatalystExpressionCompiler compiler(connection_,c::AttributeSeq(visible));
    const auto convert = [&](c::Expression::Ptr value) -> c::Expression::Ptr {
        if (value->data_type().EqualsIncludingCollation(common)) return value;
        consume_entries(1);
        return compiler.bind_cast(c::NodeFactory<c::Cast>::make(access,value,common));
    };
    left = convert(left);
    right = convert(right);
}

c::Expression::Ptr Builder::scalar(const Expression &value,const c::LogicalPlan::Attributes &visible) {
    for(const auto &key:materialized_terminal_keys_) {
        const auto present=std::find_if(visible.begin(),visible.end(),[&](const auto &attribute){return attribute->expr_id()==key.second->expr_id();});
        if(present!=visible.end() && same_group_descriptor(value,key.first))return *present;
    }
    for (const auto &group:group_outputs_) {
        consume_entries(1);
        const auto present=std::find_if(visible.begin(),visible.end(),[&](const auto &attribute) {
            return attribute->expr_id()==group.second->expr_id();
        });
        if (present!=visible.end() && same_group_descriptor(value,group.first)) return *present;
    }
    auto result=scalar_value(value,visible);
    return lemo::diagnose_compilation("lp.expression.result",__FILE__,__LINE__,[&] {
        return "expected_type="+decode_duckdb_type(value->type).ToString()+" actual_type="+result->data_type().ToString();
    },[&]() -> c::Expression::Ptr {
    // Sources, bound result slots and subquery references retain their actual native output type.
    // Their PG markers carry provisional return types, not instructions
    // to change the DuckDB calculation or narrow the slot for consumers.
    const bool bound_slot=value->kind==ExpressionKind::Column ||
        (value->kind==ExpressionKind::Scalar && (value->name=="__lemo_native_aggregate" ||
            value->name=="__lemo_native_subquery_column" || value->name=="__lemo_native_subquery" ||
            value->name=="__lemo_native_outer_ref" ||
            (value->name=="__lemo_native_window" && aggregate_window_slots_.count(size_t(value->integer)))));
    if (!bound_slot) {
        const auto declared = decode_duckdb_type(value->type);
        // PG describes an integer SUM consumer as NUMERIC. Preserve the
        // native wide integer through arithmetic and conditional results; the public boundary
        // already converts HUGEINT to the declared DECIMAL(38,0).
        const bool wide_integer_result = result->data_type() == d::LogicalType::HUGEINT &&
            declared == d::LogicalType::DECIMAL(38,0) &&
            (value->kind == ExpressionKind::Add || value->kind == ExpressionKind::Subtract ||
             value->kind == ExpressionKind::Multiply || value->kind == ExpressionKind::Case ||
             value->kind == ExpressionKind::Coalesce ||
             (value->kind == ExpressionKind::Scalar && (value->name=="null_if" || value->name=="least" || value->name=="greatest" || value->name=="round" || value->name=="trunc" || value->name=="mod")));
        // The PG CASE declaration can still carry the original BIGINT type of
        // a window SUM. Accept the wider result only for an actual bound slot.
        const bool provisional_window_case = value->kind == ExpressionKind::Case &&
            declared == d::LogicalType::BIGINT && result->data_type() == d::LogicalType::HUGEINT &&
            std::any_of(value->children.begin(), value->children.end(), [&](const auto &branch) {
                if (branch->kind != ExpressionKind::Scalar || branch->name != "__lemo_native_window" ||
                    branch->integer <= 0 || uint64_t(branch->integer) > window_slots_.size()) return false;
                const auto slot = size_t(branch->integer);
                return aggregate_window_slots_.count(slot) &&
                    window_slots_[slot - 1]->data_type() == d::LogicalType::HUGEINT;
            });
        // PG OpExpr and FuncExpr do not carry a NUMERIC result typmod.
        // Keep the native result behind their provisional DECIMAL(38,0)
        // descriptor. Explicit and public casts remain separate nodes.
        const bool decimal_arithmetic = value->kind == ExpressionKind::Add ||
            value->kind == ExpressionKind::Subtract || value->kind == ExpressionKind::Multiply;
        const bool decimal_function = value->kind == ExpressionKind::Scalar &&
            (value->name=="abs" || value->name=="floor" || value->name=="ceil" || value->name=="ceiling" ||
             value->name=="round" || value->name=="trunc" || value->name=="mod");
        const bool provisional_numeric_decimal = (decimal_arithmetic || decimal_function) &&
            declared==d::LogicalType::DECIMAL(38,0) && result->data_type().id()==d::LogicalTypeId::DECIMAL;
        const bool numeric_literal = value->kind == ExpressionKind::Scalar &&
            (value->name == "__lemo_native_analysis_numeric" || value->name == "__lemo_native_range_numeric") &&
            declared == d::LogicalType::DECIMAL(38,0) &&
            (result->data_type().id() == d::LogicalTypeId::DECIMAL || result->data_type() == d::LogicalType::SQLNULL);
        // PG has no TINYINT OID. Native preparation retains a separate
        // explicit SMALLINT Cast around SIGN; never change its inner kernel type.
        const bool provisional_sign_smallint=value->kind==ExpressionKind::Scalar && value->name=="sign" &&
            declared==d::LogicalType::SMALLINT && result->data_type()==d::LogicalType::TINYINT;
        if (!wide_integer_result && !provisional_window_case && !provisional_numeric_decimal && !numeric_literal &&
                !provisional_sign_smallint &&
                !result->data_type().EqualsIncludingCollation(declared)) {
            const auto message = "Catalyst ingress scalar type disagrees with PG descriptor: " +
                result->node_name() + " declares " + declared.ToString() + ", bound " + result->data_type().ToString();
            require(false, message.c_str());
        }
    }
    return result;
    });
}

c::Expression::Children Builder::align_scalar_results(c::Expression::Children children,
    const c::AnnotatedType &target, const c::LogicalPlan::Attributes &visible) {
    auto access = execution::CurrentAccess::get();
    CatalystExpressionCompiler compiler(connection_, c::AttributeSeq(visible));
    for (auto &child : children) {
        if (c::AnnotatedType(child->data_type(), child->type_annotations()) == target) continue;
        consume_entries(1);
        auto cast = c::NodeFactory<c::Cast>::make(access, child, target.native_type)
            ->with_target_annotations(target.annotations);
        child = compiler.bind_cast(cast);
    }
    return children;
}

c::Expression::Ptr Builder::scalar_value(const Expression &value,const c::LogicalPlan::Attributes &visible) {
    return lemo::diagnose_compilation("lp.expression",__FILE__,__LINE__,[&] { return "block_id="+std::to_string(block_id_)+" expression_kind="+(value?std::to_string(int(value->kind)):"null")+" function="+(value && value->kind==ExpressionKind::Scalar?value->name:std::string("none"))+" visible_columns="+std::to_string(visible.size()); },[&]() -> c::Expression::Ptr {
        consume_entries(1);
        require(bool(value), "Catalyst ingress missing expression");
        // Dispatch before entering the frame for extended scalar functions.
        switch (value->kind) {
        case ExpressionKind::Column:
        case ExpressionKind::Cast:
        case ExpressionKind::Integer:
        case ExpressionKind::DecimalLiteral:
        case ExpressionKind::DoubleLiteral:
        case ExpressionKind::DateLiteral:
        case ExpressionKind::Null:
        case ExpressionKind::BooleanLiteral:
        case ExpressionKind::TextLiteral:
        case ExpressionKind::Add:
        case ExpressionKind::Subtract:
        case ExpressionKind::Multiply:
        case ExpressionKind::Divide:
        case ExpressionKind::And:
        case ExpressionKind::Or:
        case ExpressionKind::Case:
        case ExpressionKind::Compare:
        case ExpressionKind::IsNull:
        case ExpressionKind::IsNotNull:
            return bind_common_scalar(value, visible);
        default:
            return bind_extended_scalar(value, visible);
        }
    });
}

c::Expression::Ptr Builder::bind_common_scalar(const Expression &value, const c::LogicalPlan::Attributes &visible) {
    auto access = execution::CurrentAccess::get();
    if (value->kind==ExpressionKind::Column) {
        const auto found=attributes_.find({value->relation_id,value->column_id});require(found!=attributes_.end(),"Catalyst ingress column ID is missing");
        for (const auto &attribute:visible) if (attribute->expr_id()==found->second->expr_id()) {
            return attribute; // The actual bound field owns its type, including derived native results.
        }
        throw std::invalid_argument("Catalyst ingress column escapes its input scope");
    }
    if (value->kind == ExpressionKind::Cast) {
        require(value->children.size() == 1, "Catalyst ingress Cast requires one argument");
        auto child = scalar(value->children[0],visible);
        return CatalystExpressionCompiler(connection_,c::AttributeSeq(visible)).bind_cast(
            c::NodeFactory<c::Cast>::make(access,std::move(child),decode_duckdb_type(value->type)));
    }
    if (value->kind==ExpressionKind::Integer) {
        require(value->children.empty(),"Catalyst ingress integer arity");auto type=decode_duckdb_type(value->type);require(type.IsIntegral(),"Catalyst ingress integer type is not integral");return c::NodeFactory<c::Literal>::make(access, d::Value::BIGINT(value->integer).DefaultCastAs(type));
    }
    if (value->kind==ExpressionKind::DecimalLiteral || value->kind==ExpressionKind::DoubleLiteral ||
            value->kind==ExpressionKind::DateLiteral) {
        require(value->children.empty(),"Catalyst ingress typed literal arity");
        const auto type=decode_duckdb_type(value->type);
        require((value->kind==ExpressionKind::DecimalLiteral && type.id()==d::LogicalTypeId::DECIMAL) ||
            (value->kind==ExpressionKind::DoubleLiteral && (type==d::LogicalType::DOUBLE || type==d::LogicalType::FLOAT)) ||
            (value->kind==ExpressionKind::DateLiteral && type==d::LogicalType::DATE),"Catalyst ingress typed literal domain");
        return c::NodeFactory<c::Literal>::make(access,d::Value(value->name).DefaultCastAs(type));
    }
    if (value->kind==ExpressionKind::Add || value->kind==ExpressionKind::Subtract ||
            value->kind==ExpressionKind::Multiply || value->kind==ExpressionKind::Divide) {
        require(value->children.size()==2,"Catalyst ingress binary arithmetic arity");
        const auto &first=value->children[0];
        if (value->kind==ExpressionKind::Subtract && first->kind==ExpressionKind::Integer &&
                first->integer==0 && first->children.empty() && first->type==value->type) {
            const auto type=decode_duckdb_type(first->type);
            // PG serializes unary minus as subtraction with a synthetic zero.
            // An Integer descriptor with a floating or decimal type identifies
            // that zero and cannot represent a SQL binary-subtraction literal.
            if (type.IsNumeric() && !type.IsIntegral()) {
                const auto operand=scalar(value->children[1],visible);
                return bind_native_unary_arithmetic(connection_,c::NodeFactory<c::UnaryMinus>::make(access,operand));
            }
        }
        if (offset_descriptor(value)) return column_offset(value,visible);
        auto left=scalar(value->children[0],visible),right=scalar(value->children[1],visible);
        if (value->kind==ExpressionKind::Add && right->data_type()==d::LogicalType::DATE &&
                left->data_type().IsIntegral())
            std::swap(left,right);
        CatalystExpressionCompiler compiler(connection_,c::AttributeSeq(visible));
        if (left->data_type()==d::LogicalType::DATE &&
                (value->kind==ExpressionKind::Add || value->kind==ExpressionKind::Subtract)) {
            require(right->data_type()==d::LogicalType::INTEGER || right->data_type()==d::LogicalType::SMALLINT ||
                right->data_type()==d::LogicalType::TINYINT,"Catalyst ingress DATE arithmetic requires a prepared day count");
            if (right->data_type()!=d::LogicalType::INTEGER)
                right=compiler.bind_cast(c::NodeFactory<c::Cast>::make(access,right,d::LogicalType::INTEGER));
            if (value->kind==ExpressionKind::Add) return c::NodeFactory<c::DateAdd>::make(access,left,right);
            return c::NodeFactory<c::DateSub>::make(access,left,right);
        }
        if (value->kind != ExpressionKind::Divide && value->type == LogicalType{LogicalTypeId::Decimal,38,0}) {
            // Freeze exact integral widening before binding. A Cast around
            // the literal would be folded later, invalidating the frozen
            // arithmetic definition's proof of the original operand.
            const auto widen = [&](c::Expression::Ptr &operand, const c::Expression::Ptr &other) {
                const auto literal = access.cast<const c::Literal>(operand);
                if (other->data_type() == d::LogicalType::HUGEINT && literal &&
                        literal->data_type().IsIntegral() && literal->data_type() != d::LogicalType::HUGEINT &&
                        !literal->type_annotations()) {
                    operand = c::NodeFactory<c::Literal>::make(access,
                        literal->value().DefaultCastAs(d::LogicalType::HUGEINT));
                }
            };
            widen(left, right);
            widen(right, left);
        }
        execution::PlanningBorrow<const c::BinaryArithmetic> raw;
        if (value->kind==ExpressionKind::Add) raw=c::NodeFactory<c::Add>::make(access,left,right);
        else if (value->kind==ExpressionKind::Subtract) raw=c::NodeFactory<c::Subtract>::make(access,left,right);
        else if (value->kind==ExpressionKind::Multiply) raw=c::NodeFactory<c::Multiply>::make(access,left,right);
        else {
            const auto result=decode_duckdb_type(value->type);
            const bool integral=result==d::LogicalType::TINYINT || result==d::LogicalType::SMALLINT ||
                result==d::LogicalType::INTEGER || result==d::LogicalType::BIGINT;
            require(integral || result==d::LogicalType::FLOAT || result==d::LogicalType::DOUBLE,
                "Catalyst ingress Divide requires a qualified integral or floating-point result");
            const auto target=integral?d::LogicalType::BIGINT:result;
            for (auto *operand : {&left,&right}) {
                const auto type=(*operand)->data_type();
                require(integral?(type==d::LogicalType::TINYINT || type==d::LogicalType::SMALLINT ||
                    type==d::LogicalType::INTEGER || type==d::LogicalType::BIGINT):type.IsNumeric(),
                    "Catalyst ingress Divide operand domain is not qualified");
                if (!type.EqualsIncludingCollation(target))
                    *operand=compiler.bind_cast(c::NodeFactory<c::Cast>::make(access,*operand,target));
            }
            raw=integral?execution::PlanningBorrow<const c::BinaryArithmetic>(c::NodeFactory<c::IntegralDivide>::make(access,left,right,native_division_mode(connection_))):
                execution::PlanningBorrow<const c::BinaryArithmetic>(c::NodeFactory<c::Divide>::make(access,left,right,native_division_mode(connection_)));
            auto bound=bind_native_binary_arithmetic(connection_,raw);
            if (integral && result!=target)
                return compiler.bind_cast(c::NodeFactory<c::Cast>::make(access,bound,result));
            return bound;
        }
        return bind_native_binary_arithmetic(connection_,raw);
    }
    if (value->kind==ExpressionKind::Null) { require(value->children.empty(),"Catalyst ingress NULL arity");return c::NodeFactory<c::Literal>::make(access, d::Value(decode_duckdb_type(value->type))); }
    if (value->kind==ExpressionKind::BooleanLiteral) { require(value->children.empty() && (value->integer==0 || value->integer==1) && decode_duckdb_type(value->type)==d::LogicalType::BOOLEAN,"Catalyst ingress BOOLEAN literal contract");return c::NodeFactory<c::Literal>::make(access, d::Value::BOOLEAN(value->integer!=0)); }
    if (value->kind==ExpressionKind::TextLiteral) { require(value->children.empty() && decode_duckdb_type(value->type)==d::LogicalType::VARCHAR,"Catalyst ingress text literal contract");return c::NodeFactory<c::Literal>::make(access, d::Value(value->name)); }
    if (value->kind==ExpressionKind::And || value->kind==ExpressionKind::Or) {
        require(value->children.size()>=2,"Catalyst ingress boolean arity");
        // The bound PG representation is n-ary; permanent Spark nodes
        // remain binary. Charge the additional nodes, keep leaf order,
        // and reuse the source helper rather than building a deep spine.
        consume_entries(value->children.size()-2);
        c::Expression::Children operands;
        operands.reserve(value->children.size());
        for (const auto &child:value->children) {
            auto operand=scalar(child,visible);
            require(operand->data_type()==d::LogicalType::BOOLEAN,"Catalyst ingress boolean operands");
            operands.push_back(std::move(operand));
        }
        return build_balanced_predicate(std::move(operands),
            [&](const c::Expression::Ptr &left,const c::Expression::Ptr &right)->c::Expression::Ptr {
                if (value->kind==ExpressionKind::And) return c::NodeFactory<c::And>::make(access,left,right);
                return c::NodeFactory<c::Or>::make(access,left,right);
            });
    }
    if(value->kind==ExpressionKind::Case) {
        require(value->children.size()>=3 && value->children.size()%2==1,"Catalyst ingress CASE branch layout");
        c::CaseWhen::Branches branches;
        for(size_t i=0;i+1<value->children.size();i+=2)
            branches.emplace_back(scalar(value->children[i],visible),scalar(value->children[i+1],visible));
        for(const auto &branch:branches)require(branch.first->data_type()==d::LogicalType::BOOLEAN,
            "Catalyst ingress CASE requires BOOLEAN tests");
        auto fallback=scalar(value->children.back(),visible);
        auto result=c::NodeFactory<c::CaseWhen>::make(access,branches,fallback);
        if(result->check_input_data_types().is_failure()) {
            c::Expression::Children results;
            for(const auto &branch:branches)results.push_back(branch.second);
            results.push_back(fallback);
            const auto target=find_native_conditional_common_type(connection_,results,true);
            require(target.has_value(),"Catalyst ingress CASE branches have no native common result type");
            results=align_scalar_results(std::move(results), *target, visible);
            for(size_t i=0;i<branches.size();++i)branches[i].second=results[i];
            result=c::NodeFactory<c::CaseWhen>::make(access,branches,results.back());
        }
        require(!result->check_input_data_types().is_failure(),"Catalyst ingress CASE result types are not aligned");
        return result;
    }
    if (value->kind==ExpressionKind::IsNull || value->kind==ExpressionKind::IsNotNull) { require(value->children.size()==1,"Catalyst ingress null predicate arity");auto child=scalar(value->children[0],visible);if(value->kind==ExpressionKind::IsNull)return c::NodeFactory<c::IsNull>::make(access, child);return c::NodeFactory<c::IsNotNull>::make(access, child); }
    if (value->kind==ExpressionKind::Compare) {
        require(value->children.size()==2,"Catalyst ingress comparison arity");
        auto left=scalar(value->children[0],visible),right=scalar(value->children[1],visible);
        d::ExpressionType operation;
        if (value->name=="=" || value->name=="<>") operation=d::ExpressionType::COMPARE_EQUAL;
        else if (value->name=="<") operation=d::ExpressionType::COMPARE_LESSTHAN;
        else if (value->name=="<=") operation=d::ExpressionType::COMPARE_LESSTHANOREQUALTO;
        else if (value->name==">") operation=d::ExpressionType::COMPARE_GREATERTHAN;
        else if (value->name==">=") operation=d::ExpressionType::COMPARE_GREATERTHANOREQUALTO;
        else throw std::invalid_argument("Catalyst ingress comparison operator is not yet supported");
        coerce_comparison_inputs(left,right,operation,visible);
        execution::PlanningBorrow<const c::BinaryComparison> result;
        if(value->name=="=" || value->name=="<>") result=c::NodeFactory<c::EqualTo>::make(access, left,right);
        else if(value->name=="<") result=c::NodeFactory<c::LessThan>::make(access, left,right);
        else if(value->name=="<=") result=c::NodeFactory<c::LessThanOrEqual>::make(access, left,right);
        else if(value->name==">") result=c::NodeFactory<c::GreaterThan>::make(access, left,right);
        else if(value->name==">=") result=c::NodeFactory<c::GreaterThanOrEqual>::make(access, left,right);
        else throw std::invalid_argument("Catalyst ingress comparison operator is not yet supported");
        if (value->name=="<>") consume_entries(1);
        auto bound=CatalystExpressionCompiler(connection_,c::AttributeSeq(visible)).bind_comparison(result);
        if (value->name=="<>") return c::NodeFactory<c::Not>::make(access,bound);
        return bound;
    }
    throw std::logic_error("unexpected common scalar expression kind");
}

c::Expression::Ptr Builder::bind_extended_scalar(const Expression &value, const c::LogicalPlan::Attributes &visible) {
    auto access = execution::CurrentAccess::get();
    const bool range_numeric = value->name == "__lemo_native_range_numeric";
    if (value->kind == ExpressionKind::Scalar && (range_numeric || value->name == "__lemo_native_analysis_numeric")) {
        require(value->children.size() == 1 && value->children[0]->kind == ExpressionKind::TextLiteral,
            "Catalyst ingress numeric literal signature");
        const auto &text = value->children[0]->name;
        if (range_numeric)
            require(canonical_native_range_numeric(text) == text, "noncanonical native RANGE numeric literal");
        else
            validate_native_analysis_numeric(text);
        if (text.empty()) {
            auto type = range_numeric ? d::LogicalType::DECIMAL(38,0) : d::LogicalType::SQLNULL;
            return c::NodeFactory<c::Literal>::make(access, d::Value(type));
        }

        const auto begin = text.front() == '-' ? size_t{1} : size_t{0};
        const auto dot = text.find('.');
        const auto scale = dot == std::string::npos ? size_t{0} : text.size() - dot - 1;
        const auto integral = (dot == std::string::npos ? text.size() : dot) - begin;
        // The leading zero of a fractional value does not consume precision.
        const auto precision = std::max(size_t{1}, integral + scale - (text[begin] == '0' ? 1 : 0));
        const auto type = d::LogicalType::DECIMAL(static_cast<uint8_t>(precision), static_cast<uint8_t>(scale));
        return c::NodeFactory<c::Literal>::make(access, d::Value(text).DefaultCastAs(type));
    }
    if(value->kind==ExpressionKind::Scalar && value->name=="__lemo_native_subquery_column") {
        require(value->children.empty() && value->integer>0 && uint64_t(value->integer)<=quantified_output_.size(),
            "Catalyst ingress quantified output slot has no actual RHS scope");
        const auto &attribute=quantified_output_[size_t(value->integer)-1];
        require(std::any_of(visible.begin(),visible.end(),[&](const auto &candidate){return candidate->expr_id()==attribute->expr_id();}),
            "Catalyst ingress quantified output slot escapes its RHS");
        return attribute;
    }
    if (value->kind==ExpressionKind::Scalar && value->name=="__lemo_native_outer_ref") {
        require(query_ && value->children.size()==1 && value->integer>0,
            "Catalyst ingress outer reference has no lexical owner");
        auto ancestor=block_id_;
        for(int64_t depth=0;depth<value->integer;++depth) {
            require(ancestor && ancestor<=query_->native_blocks.size(),"Catalyst ingress outer lexical depth");
            ancestor=query_->native_blocks[ancestor-1].parent;
        }
        const auto found=std::find_if(outer_.rbegin(),outer_.rend(),[&](const auto &scope){return scope.block==ancestor;});
        require(ancestor && found!=outer_.rend(),"Catalyst ingress outer reference has no lexical owner");
        const auto &owner=*found;
        const auto field=owner.builder->attributes_.find({value->children[0]->relation_id,value->children[0]->column_id});
        require(field!=owner.builder->attributes_.end(),"Catalyst ingress outer column ID is missing");
        for(const auto &attribute:owner.visible)if(attribute->expr_id()==field->second->expr_id())
            return c::NodeFactory<c::OuterReference>::make(access,attribute);
        throw std::invalid_argument("Catalyst ingress outer reference escapes its lexical input scope");
    }
    if (value->kind==ExpressionKind::Scalar && value->name=="__lemo_native_subquery") {
        require(query_ && value->integer>0 && uint64_t(value->integer)<=query_->native_blocks[block_id_-1].subqueries.size(),
            "Catalyst ingress subquery slot is outside its owner");
        const auto &descriptor=query_->native_blocks[block_id_-1].subqueries[size_t(value->integer)-1];
        require(descriptor.query && descriptor.query<block_id_ && query_->native_blocks[descriptor.query-1].parent==block_id_,
            "Catalyst ingress expression subquery has a different lexical owner");
        Builder nested(connection_,read_builder_,expanded_entries_,bound_values_,inline_values_);
        nested.outer_=outer_;nested.recursive_scopes_=recursive_scopes_;nested.outer_.push_back({this,block_id_,visible});
        auto plan=nested.build_block(*query_,descriptor.query);
        const auto captures=[&](const c::LogicalPlan &subquery) {
            auto references=c::SubExprUtils::get_outer_references(subquery);
            const auto visible_id=[](const auto &columns,const c::ExprId &id) {
                return std::any_of(columns.begin(),columns.end(),[&](const auto &column) {
                    return column->expr_id()==id;
                });
            };
            for (auto &reference : references) {
                reference=reference->transform_down([&](const c::Expression::Ptr &expression) -> std::optional<c::Expression::Ptr> {
                    const auto attribute=access.cast<const c::AttributeReference>(expression);
                    if (!attribute || visible_id(visible,attribute->expr_id())) return {};
                    // Keep ancestors as captures of this owner. Treating the
                    // attribute as local would add it to the middle query's missing input set.
                    for (auto scope=outer_.rbegin();scope!=outer_.rend();++scope)
                        if (visible_id(scope->visible,attribute->expr_id()))
                            return c::NodeFactory<c::OuterReference>::make(access,attribute);
                    return {};
                });
            }
            return references;
        };
        auto outer=captures(*plan);
        if(descriptor.kind==NativeQuerySubqueryKind::Scalar)
            return c::NodeFactory<c::ScalarSubquery>::make(access,plan,outer);
        if(descriptor.kind==NativeQuerySubqueryKind::Exists)
            return c::NodeFactory<c::Exists>::make(access,plan,outer);
        // IN/NOT IN retain their original operand domains. More general
        // wrapped Boolean tests use the standard projected membership below;
        // no SQL is reparsed and no PP support is inferred.
        c::Expression::Children values;
        c::Project::ProjectList outputs;
        Builder rhs_builder(connection_,read_builder_,expanded_entries_,bound_values_,inline_values_);
        rhs_builder.recursive_scopes_=recursive_scopes_;rhs_builder.quantified_output_=plan->output();
        const bool negate=descriptor.kind==NativeQuerySubqueryKind::All;
        std::vector<Expression> comparisons;
        std::function<void(const Expression &)> collect=[&](const Expression &test) {
            if(test && test->kind==(negate?ExpressionKind::Or:ExpressionKind::And))for(const auto &child:test->children)collect(child);
            else comparisons.push_back(test);
        };
        collect(descriptor.test);
        // Preserve the direct IN/NOT IN path and its native ANY pair-type
        // contract. Other Boolean tests use the same Boolean projection as
        // the existing native analysis bridge, never an equality-only guess.
        bool ordered_equality=comparisons.size()==plan->output().size();
        for(size_t i=0;ordered_equality && i<comparisons.size();++i) {
            const auto &test=comparisons[i];
            ordered_equality=test && test->kind==ExpressionKind::Compare && test->children.size()==2 &&
                test->name==(negate?"<>":"=") && !native_contains_quantified_column(test->children[0]);
            if(!ordered_equality)break;
            auto slot=test->children[1];
            while(slot && slot->kind==ExpressionKind::Cast && slot->children.size()==1)slot=slot->children[0];
            ordered_equality=slot && slot->kind==ExpressionKind::Scalar && slot->name=="__lemo_native_subquery_column" &&
                slot->integer==int64_t(i+1);
        }
        if(!ordered_equality) {
            const auto direct=native_direct_quantified_predicate(descriptor.test,plan->output().size());
            const bool ordered_direct=direct && (direct->name=="<" || direct->name=="<=" || direct->name==">" || direct->name==">=");
            if(ordered_direct) {
                auto eligible=visible;
                for(const auto &scope:outer_)eligible.insert(eligible.end(),scope.visible.begin(),scope.visible.end());
                if(native_read_detail::lateral_captures(plan,eligible,{}).empty())
                    return quantified_extremum(direct,negate,plan,visible);
                // A correlated RHS cannot use this ingress's uncorrelated
                // materialized summary. Keep its row predicate and captures
                // in the standard Boolean ListQuery below, subject to the
                // same native total-LHS proof as direct equality quantifiers.
            }
            // A direct MARK comparison normally evaluates its LHS in the
            // owner. A native-proven total deterministic scalar and total native
            // comparison casts can move into the existing Boolean projection
            // without changing empty/error/volatile behavior. Other computations
            // still need owner staging.
            bool total_direct=false;c::Expression::Ptr direct_left;
            std::optional<c::AnnotatedType> direct_target;
            if(direct && (ordered_direct || direct->name=="=" || direct->name=="<>")) {
                const auto left=scalar(direct->children[0],visible);
                const auto right=plan->output().at(0);
                const auto &type=left->data_type();
                const bool leaf=bool(access.cast<const c::Literal>(left)) ||
                    bool(access.cast<const c::AttributeReference>(left));
                if(type.IsComplete() && !type.HasAlias() && !type.IsNested() &&
                    right->data_type().IsComplete() && !right->data_type().HasAlias() && !right->data_type().IsNested() &&
                    !left->type_annotations() && !right->type_annotations() &&
                    (type.id()!=d::LogicalTypeId::VARCHAR || d::StringType::GetCollation(type).empty()) &&
                    (right->data_type().id()!=d::LogicalTypeId::VARCHAR || d::StringType::GetCollation(right->data_type()).empty()) &&
                    ((type.id()!=d::LogicalTypeId::VARCHAR && right->data_type().id()!=d::LogicalTypeId::VARCHAR) ||
                        d::Settings::Get<d::DefaultCollationSetting>(*connection_.context).empty())) {
                    const auto target=CatalystExpressionCompiler(connection_,c::AttributeSeq(visible)).find_subquery_comparison_type(
                        c::AnnotatedType(type),c::AnnotatedType(right->data_type()));
                    const bool plain_target=target && !target->annotations && target->native_type.IsComplete() &&
                        !target->native_type.HasAlias() && !target->native_type.IsNested();
                    if(plain_target && leaf)total_direct=true;
                    else if(plain_target && left->deterministic() && !left->exists([&](const c::Expression::Ptr &node) {
                        return bool(access.cast<const c::SubqueryExpression<c::LogicalPlan>>(node)) ||
                            bool(access.cast<const c::OuterReference>(node));
                    })) {
                        const auto native=CatalystExpressionCompiler(connection_,c::AttributeSeq(visible)).compile(left);
                        const auto facts=native_expression_properties(*native);
                        total_direct=facts.consistent && !facts.volatile_expression && !facts.can_throw;
                    }
                    if(total_direct){direct_left=left;direct_target.emplace(*target);}
                }
            }
            require(!direct || total_direct,
                "Catalyst ingress direct quantified comparison requires a standard lowering with owner evaluation");
            auto predicate_scope=visible;const auto rhs_output=plan->output();
            predicate_scope.insert(predicate_scope.end(),rhs_output.begin(),rhs_output.end());
            const auto saved=quantified_output_;quantified_output_=rhs_output;
            c::Expression::Ptr predicate;
            try {predicate=scalar(descriptor.test,predicate_scope);}
            catch(...) {quantified_output_=saved;throw;}
            quantified_output_=saved;
            require(predicate->data_type()==d::LogicalType::BOOLEAN,"Catalyst ingress quantified predicate must be BOOLEAN");
            if(total_direct) {
                auto comparison_expression=predicate;
                if(direct->name=="<>") {
                    const auto inverted=access.cast<const c::Not>(comparison_expression);
                    require(bool(inverted),"Catalyst ingress direct quantified inequality lost its negation");
                    comparison_expression=inverted->child();
                }
                const auto comparison=access.cast<const c::BinaryComparison>(comparison_expression);
                // Ordinary comparisons and ANY have different type-binding
                // rules (notably for text). Accept only their exact common
                // domain, with at most the one native conversion around each
                // original operand. Prove each inserted cast before relocating
                // the owner LHS or evaluating an RHS row predicate.
                const auto total_operand=[&](const c::Expression::Ptr &actual,const c::Expression::Ptr &original) {
                    if(!direct_target || !(c::AnnotatedType(actual->data_type(),actual->type_annotations())==*direct_target))return false;
                    if(actual->fast_equals(*original))return true;
                    const auto cast=access.cast<const c::Cast>(actual);
                    if(!cast || !cast->child()->fast_equals(*original))return false;
                    const auto native=CatalystExpressionCompiler(connection_,c::AttributeSeq(predicate_scope)).compile(actual);
                    const auto facts=native_expression_properties(*native);
                    return facts.consistent && !facts.volatile_expression && !facts.can_throw;
                };
                require(comparison && direct_left && total_operand(comparison->left(),direct_left) &&
                    total_operand(comparison->right(),rhs_output.at(0)),
                    "Catalyst ingress direct quantified comparison requires a standard lowering with owner evaluation");
            }
            // Owner fields remain captures of this new Project, not local
            // inputs of the RHS plan. Existing ancestor OuterReferences and
            // nested subquery plans retain their own lexical identities.
            predicate=predicate->transform([&](const c::Expression::Ptr &node)->std::optional<c::Expression::Ptr> {
                const auto attribute=access.cast<const c::AttributeReference>(node);
                if(attribute && std::any_of(visible.begin(),visible.end(),[&](const auto &field){return field->expr_id()==attribute->expr_id();}))
                    return c::NodeFactory<c::OuterReference>::make(access,attribute);
                return {};
            });
            // ALL(p) = NOT ANY(NOT p), including NULL and empty bags. Keep
            // NOT inside the row predicate and outside the final membership.
            if(negate)predicate=c::NodeFactory<c::Not>::make(access,predicate);
            consume_entries(4);
            plan=c::NodeFactory<c::Project>::make(access,c::Project::ProjectList{
                c::NodeFactory<c::Alias>::make(access,predicate,"__quantified_predicate")},plan);
            auto list=c::NodeFactory<c::ListQuery>::make(access,plan,captures(*plan),c::ExprId::new_expr_id(),1);
            auto in=CatalystExpressionCompiler(connection_,c::AttributeSeq(visible)).bind_in_subquery(
                c::NodeFactory<c::InSubquery>::make(access,c::Expression::Children{
                    c::NodeFactory<c::Literal>::make(access,d::Value::BOOLEAN(true))},list));
            return negate?c::Expression::Ptr(c::NodeFactory<c::Not>::make(access,in)):c::Expression::Ptr(in);
        }

        for(size_t i=0;i<comparisons.size();++i) {
            const auto &test=comparisons[i];
            require(test && test->kind==ExpressionKind::Compare && test->children.size()==2 &&
                test->name==(negate?"<>":"="),"Catalyst ingress requires IN/NOT IN quantified equality");
            auto slot=test->children[1];
            while(slot && slot->kind==ExpressionKind::Cast && slot->children.size()==1)slot=slot->children[0];
            require(slot && slot->kind==ExpressionKind::Scalar && slot->name=="__lemo_native_subquery_column" &&
                slot->integer==int64_t(i+1),"Catalyst ingress IN requires ordered quantified output slots");
            auto left=scalar(test->children[0],visible);
            auto right=rhs_builder.scalar(test->children[1],plan->output());
            const auto target=CatalystExpressionCompiler(connection_,c::AttributeSeq({})).find_subquery_comparison_type(
                c::AnnotatedType(left->data_type(),left->type_annotations()),
                c::AnnotatedType(right->data_type(),right->type_annotations()));
            require(target.has_value(),"Catalyst ingress IN operands have no native common comparison type");
            const auto coerce=[&](c::Expression::Ptr expression,const c::LogicalPlan::Attributes &scope) {
                if (c::AnnotatedType(expression->data_type(),expression->type_annotations())==*target) return expression;
                consume_entries(1);
                auto cast=c::NodeFactory<c::Cast>::make(access,expression,target->native_type)->with_target_annotations(target->annotations);
                return c::Expression::Ptr(CatalystExpressionCompiler(connection_,c::AttributeSeq(scope)).bind_cast(cast));
            };
            // Keep casts in their own lexical sides. The native ANY binder,
            // rather than PG's provisional declaration, fixes the IN domain.
            values.push_back(coerce(left,visible));
            outputs.push_back(c::NodeFactory<c::Alias>::make(access,coerce(right,plan->output()),plan->output()[i]->name()));
        }
        plan=c::NodeFactory<c::Project>::make(access,outputs,plan);
        auto list=c::NodeFactory<c::ListQuery>::make(access,plan,outer,c::ExprId::new_expr_id(),int32_t(values.size()));
        auto in=CatalystExpressionCompiler(connection_,c::AttributeSeq(visible)).bind_in_subquery(
            c::NodeFactory<c::InSubquery>::make(access,values,list));
        return negate?c::Expression::Ptr(c::NodeFactory<c::Not>::make(access,in)):c::Expression::Ptr(in);
    }
    if(value->kind==ExpressionKind::Scalar && value->name=="__lemo_native_series_value") {
        require(query_ && block_id_ && query_->native_blocks[block_id_-1].project_set && value->integer>0 && uint64_t(value->integer)<=series_slots_.size() &&
            value->children.empty() && !value->relation_id && !value->column_id &&
            value->type==query_->native_blocks[block_id_-1].series_at(size_t(value->integer-1)).type,
            "Catalyst ingress ProjectSet marker is outside its generation phase");
        for(const auto &attribute:visible)if(attribute->expr_id()==series_slots_.at(size_t(value->integer-1))->expr_id())return attribute;
        throw std::invalid_argument("Catalyst ingress ProjectSet marker escapes its actual input scope");
    }
    if (value->kind==ExpressionKind::Scalar && value->name=="__lemo_native_window") {
        require(value->children.empty() && !value->relation_id && !value->column_id && value->qualifier.empty() &&
            value->integer>0 && uint64_t(value->integer)<=window_slots_.size(),
            "Catalyst ingress window slot is outside its scope or has forged metadata");
        const auto &attribute=window_slots_.at(size_t(value->integer)-1);
        // A native aggregate slot owns its actual bound result type, as for
        // ordinary Aggregate; the PG provisional result is not an output cast.
        require(aggregate_window_slots_.count(size_t(value->integer)) ||
            attribute->data_type().EqualsIncludingCollation(decode_duckdb_type(value->type)),
            "Catalyst ingress window slot type differs from its actual definition");
        for (const auto &candidate:visible) if (candidate->expr_id()==attribute->expr_id()) return candidate;
        throw std::invalid_argument("Catalyst ingress window slot escapes its input scope");
    }
    if (value->kind==ExpressionKind::Scalar && value->name=="__lemo_native_grouping") {
        const auto found = std::find_if(grouping_outputs_.begin(),grouping_outputs_.end(),[&](const auto &entry) {
            return same_group_descriptor(value,entry.first);
        });
        require(found != grouping_outputs_.end(), "Catalyst ingress GROUPING has no bound aggregate slot");
        c::Expression::Ptr result;
        for (const auto &slot:found->second) {
            const auto field=std::find_if(visible.begin(),visible.end(),[&](const auto &candidate) {
                return candidate->expr_id()==slot->expr_id();
            });
            require(field!=visible.end(),"Catalyst ingress GROUPING escapes its aggregate scope");
            if (!result) result=*field;
            else {
                result=c::NodeFactory<c::ShiftLeft>::make(access,result,
                    c::NodeFactory<c::Literal>::make(access,d::Value::INTEGER(1)));
                result=bind_native_binary_arithmetic(connection_,c::NodeFactory<c::BitwiseOr>::make(access,result,*field));
            }
        }
        return CatalystExpressionCompiler(connection_,c::AttributeSeq(visible)).bind_cast(
            c::NodeFactory<c::Cast>::make(access,result,d::LogicalType::INTEGER));
    }
    if (value->kind==ExpressionKind::Scalar && value->name=="__lemo_native_aggregate") {
        require(value->children.empty() && !value->relation_id && !value->column_id && value->integer>0 &&
            uint64_t(value->integer)<=aggregate_slots_.size(),"Catalyst ingress aggregate slot is outside its scope");
        const auto slot=size_t(value->integer);const auto &attribute=aggregate_slots_.at(slot-1);
        for (const auto &candidate:visible) if (candidate->expr_id()==attribute->expr_id()) {
            return candidate;
        }
        throw std::invalid_argument("Catalyst ingress aggregate slot escapes its input scope");
    }
    if(value->kind==ExpressionKind::Scalar && (value->name=="in" || value->name=="not_in")) {
        require(value->children.size()>=2 && value->children.size()<=10000,"Catalyst ingress IN list arity");
        c::Expression::Children children;
        for(const auto &child:value->children)children.push_back(scalar(child,visible));
        const auto target=find_native_in_common_type(connection_,children);
        require(target.has_value(),"Catalyst ingress IN operands have no native common type");
        children=align_scalar_results(std::move(children), *target, visible);
        CatalystExpressionCompiler compiler(connection_,c::AttributeSeq(visible));
        // DuckDB evaluates every list entry. Spark In can skip candidates after
        // a match or NULL value; admit only candidates for which skipped work
        // is unobservable. Check actual compiled facts, as the consumer does.
        for (size_t i = 1; i < children.size(); ++i) {
            auto &entry = children[i];
            const auto candidate = compiler.compile(entry);
            if (candidate->IsConsistent() && !candidate->IsVolatile()) {
                if (!candidate->CanThrow()) continue;
                // Spark can fold these after analysis. Prove the constant
                // value here before admitting it to DuckDB's eager IN.
                if (entry->foldable() && candidate->IsFoldable()) {
                    const auto evaluation = compiler.evaluate_for_folding(entry);
                    if (const auto *value = evaluation.value()) {
                        require(value->type().EqualsIncludingCollation(entry->data_type()),
                            "Catalyst ingress IN constant changed its bound type");
                        auto literal = c::NodeFactory<c::Literal>::make(access, *value, entry->type_annotations());
                        literal->copy_tags_from(*entry);
                        entry = literal;
                        continue;
                    }
                }
            }
            require(false, "Catalyst ingress IN list requires total deterministic candidates");
        }
        c::Expression::Children list(children.begin()+1,children.end());
        auto in=compiler.bind_in(c::NodeFactory<c::In>::make(access,children[0],std::move(list)));
        const auto facts=*in->native_binding();
        require(facts.consistent && !facts.volatile_expression && !facts.can_throw,
            "Catalyst ingress IN comparison requires total deterministic binding");
        consume_entries(value->name=="not_in"?2:1);
        if(value->name=="not_in")return c::NodeFactory<c::Not>::make(access,in);
        return in;
    }
    if(value->kind==ExpressionKind::Scalar && (value->name=="least" || value->name=="greatest")) {
        const bool greatest=value->name=="greatest";
        require(!value->children.empty(),"Catalyst ingress extremum arity");
        c::Expression::Children children;for(const auto &child:value->children)children.push_back(scalar(child,visible));
        // Preserve the function result's computational binding type. A bare
        // Literal would regain STRING/INTEGER_LITERAL privileges in consumers.
        // The bound identity Cast evaluates the actual input once.
        if(children.size()==1)return CatalystExpressionCompiler(connection_,c::AttributeSeq(visible)).bind_cast(
            c::NodeFactory<c::Cast>::make(access,children[0],children[0]->data_type())->with_target_annotations(children[0]->type_annotations()));
        c::Expression::Ptr node=greatest?c::Expression::Ptr(c::NodeFactory<c::Greatest>::make(access,children)):
            c::Expression::Ptr(c::NodeFactory<c::Least>::make(access,children));
        const c::AnnotatedType first(children[0]->data_type(),children[0]->type_annotations());
        const bool aligned=std::all_of(children.begin(),children.end(),[&](const auto &child){return c::AnnotatedType(child->data_type(),child->type_annotations())==first;});
        const auto target=aligned?std::optional<c::AnnotatedType>(first):find_native_function_argument_common_type(connection_,*node,children);
        require(target.has_value(),"Catalyst ingress extremum operands have no native common type");
        CatalystExpressionCompiler compiler(connection_,c::AttributeSeq(visible));
        for(auto &child:children)if(!(c::AnnotatedType(child->data_type(),child->type_annotations())==*target)) {
            consume_entries(1);child=compiler.bind_cast(c::NodeFactory<c::Cast>::make(access,child,target->native_type)->with_target_annotations(target->annotations));
        }
        if(greatest)return bind_native_greatest(connection_,c::NodeFactory<c::Greatest>::make(access,children));
        return bind_native_least(connection_,c::NodeFactory<c::Least>::make(access,children));
    }
    if(value->kind==ExpressionKind::Scalar && value->name=="left") {
        require(value->children.size()==2,"Catalyst ingress LEFT arity");
        auto str=scalar(value->children[0],visible),len=scalar(value->children[1],visible);
        require(str->data_type().EqualsIncludingCollation(d::LogicalType::VARCHAR) && !str->type_annotations(),
            "Catalyst ingress LEFT requires plain VARCHAR input");
        require(can_implicitly_cast_native_operand(connection_,len,d::LogicalType::BIGINT),
            "Catalyst ingress LEFT length has no native implicit BIGINT binding");
        if(!len->data_type().EqualsIncludingCollation(d::LogicalType::BIGINT)) {
            consume_entries(1);len=CatalystExpressionCompiler(connection_,c::AttributeSeq(visible)).bind_cast(
                c::NodeFactory<c::Cast>::make(access,len,d::LogicalType::BIGINT));
        }
        auto definition=bind_native_left_function(connection_,{{str->data_type(),str->type_annotations()},{len->data_type(),len->type_annotations()}});
        consume_entries(1);
        return c::NodeFactory<c::Left>::make(access,str,len,std::move(definition));
    }
    if(value->kind==ExpressionKind::Scalar && value->name=="date_extract") {
        require(value->children.size()==2,"Catalyst ingress DATE EXTRACT arity");
        const auto &descriptor=value->children[0];
        require((descriptor->kind==ExpressionKind::TextLiteral || descriptor->kind==ExpressionKind::Null) &&
            descriptor->type==LogicalType{LogicalTypeId::Varchar},"Catalyst ingress DATE EXTRACT requires fixed VARCHAR field literal");
        auto field=scalar(descriptor,visible),source=scalar(value->children[1],visible);
        require((source->data_type()==d::LogicalType::DATE || source->data_type()==d::LogicalType::TIMESTAMP || source->data_type()==d::LogicalType::TIME) &&
            !source->data_type().HasAlias() && !source->data_type().HasExtensionInfo() && !source->type_annotations(),
            "Catalyst ingress EXTRACT requires plain DATE, TIMESTAMP or TIME source");
        const auto literal=access.cast<const c::Literal>(field);
        auto replacement=bind_native_extract_replacement(connection_,literal->value(),source);consume_entries(2);
        c::Expression::Ptr result=c::NodeFactory<c::Extract>::make(access,field,source,replacement);
        const auto declared=decode_duckdb_type(value->type);
        if(!result->data_type().EqualsIncludingCollation(declared)) {
            require(source->data_type()==d::LogicalType::DATE && declared==d::LogicalType::DECIMAL(38,0),
                "Catalyst ingress temporal EXTRACT requires its native prepared result type");
            consume_entries(1);result=CatalystExpressionCompiler(connection_,c::AttributeSeq(visible)).bind_cast(
                c::NodeFactory<c::Cast>::make(access,result,declared));
        }
        return result;
    }
    if(value->kind==ExpressionKind::Scalar && value->name=="concat_ws") {
        require(!value->children.empty(),"Catalyst ingress CONCAT_WS requires a separator");
        c::Expression::Children children;std::vector<c::AnnotatedType> types;
        for(const auto &input:value->children) {
            auto child=scalar(input,visible);
            const auto type=child->data_type();
            require(!child->type_annotations() && type.IsComplete() && !type.HasAlias() && !type.HasExtensionInfo() && !type.IsNested(),
                "Catalyst ingress CONCAT_WS requires plain scalar inputs; array values require their own adapter");
            if(children.empty() || type.id()==d::LogicalTypeId::VARCHAR) {
                require(type.EqualsIncludingCollation(d::LogicalType::VARCHAR),
                    "Catalyst ingress CONCAT_WS requires plain VARCHAR separator/text inputs");
            } else {
                // DuckDB BindConcatWSFunction explicitly casts non-list values to VARCHAR.
                consume_entries(1);child=CatalystExpressionCompiler(connection_,c::AttributeSeq(visible)).bind_cast(
                    c::NodeFactory<c::Cast>::make(access,child,d::LogicalType::VARCHAR));
            }
            types.emplace_back(child->data_type(),child->type_annotations());children.push_back(child);
        }
        if (children.size()==1) {
            // DuckDB skips a NULL value but still evaluates the separator.
            consume_entries(1);
            children.push_back(c::NodeFactory<c::Literal>::make(access,d::Value(d::LogicalType::VARCHAR)));
            types.emplace_back(d::LogicalType::VARCHAR,nullptr);
        }
        auto definition=bind_native_concat_ws_function(connection_,std::move(types));
        return c::NodeFactory<c::ConcatWs>::make(access,std::move(children),std::move(definition));
    }
    if (value->kind == ExpressionKind::Scalar && value->name == "reverse_codepoints") {
        require(value->children.size() == 1, "Catalyst ingress REVERSE requires one operand");
        auto child = scalar(value->children.front(), visible);
        require(child->data_type().EqualsIncludingCollation(d::LogicalType::VARCHAR) && !child->type_annotations(),
            "Catalyst ingress REVERSE requires plain VARCHAR");
        return c::NodeFactory<c::ApplyFunctionExpression>::make(access, bind_native_codepoint_reverse(connection_),
            c::Expression::Children{child});
    }
    if(value->kind==ExpressionKind::Scalar && value->name=="reverse") {
        require(value->children.size()==1,"Catalyst ingress REVERSE arity");
        auto str=scalar(value->children[0],visible);
        require(str->data_type().EqualsIncludingCollation(d::LogicalType::VARCHAR) && !str->type_annotations(),
            "Catalyst ingress REVERSE requires plain VARCHAR input");
        auto definition=bind_native_reverse_function(connection_,{{str->data_type(),str->type_annotations()}});
        return c::NodeFactory<c::Reverse>::make(access,str,std::move(definition));
    }
    if(value->kind==ExpressionKind::Scalar && value->name=="right") {
        require(value->children.size()==2,"Catalyst ingress RIGHT arity");
        auto str=scalar(value->children[0],visible),len=scalar(value->children[1],visible);
        require(str->data_type().EqualsIncludingCollation(d::LogicalType::VARCHAR) && !str->type_annotations(),
            "Catalyst ingress RIGHT requires plain VARCHAR input");
        require(can_implicitly_cast_native_operand(connection_,len,d::LogicalType::BIGINT),
            "Catalyst ingress RIGHT length has no native implicit BIGINT binding");
        if(!len->data_type().EqualsIncludingCollation(d::LogicalType::BIGINT)) {
            consume_entries(1);len=CatalystExpressionCompiler(connection_,c::AttributeSeq(visible)).bind_cast(
                c::NodeFactory<c::Cast>::make(access,len,d::LogicalType::BIGINT));
        }
        auto definition=bind_native_right_function(connection_,{{str->data_type(),str->type_annotations()},{len->data_type(),len->type_annotations()}});
        consume_entries(1);
        return c::NodeFactory<c::Right>::make(access,str,len,std::move(definition));
    }
    if(value->kind==ExpressionKind::Scalar && value->name=="lpad") {
        require(value->children.size()==2 || value->children.size()==3,"Catalyst ingress LPAD arity");
        c::Expression::Children children;
        for(const auto &descriptor:value->children)children.push_back(scalar(descriptor,visible));
        if(children.size()==2) {consume_entries(1);children.push_back(c::NodeFactory<c::Literal>::make(access,d::Value(" ")));}
        for(size_t i:{size_t{0},size_t{2}})
            require(children[i]->data_type().EqualsIncludingCollation(d::LogicalType::VARCHAR) && !children[i]->type_annotations(),
                "Catalyst ingress LPAD requires plain VARCHAR source and padding");
        require(can_implicitly_cast_native_operand(connection_,children[1],d::LogicalType::INTEGER),
            "Catalyst ingress LPAD length has no native implicit INTEGER binding");
        if(!children[1]->data_type().EqualsIncludingCollation(d::LogicalType::INTEGER)) {
            consume_entries(1);children[1]=CatalystExpressionCompiler(connection_,c::AttributeSeq(visible)).bind_cast(
                c::NodeFactory<c::Cast>::make(access,children[1],d::LogicalType::INTEGER));
        }
        auto definition=bind_native_lpad_function(connection_,{
            {children[0]->data_type(),children[0]->type_annotations()},{children[1]->data_type(),children[1]->type_annotations()},
            {children[2]->data_type(),children[2]->type_annotations()}});
        return c::NodeFactory<c::StringLPad>::make(access,children[0],children[1],children[2],std::move(definition));
    }
    if(value->kind==ExpressionKind::Scalar && value->name=="rpad") {
        require(value->children.size()==2 || value->children.size()==3,"Catalyst ingress RPAD arity");
        c::Expression::Children children;
        for(const auto &descriptor:value->children)children.push_back(scalar(descriptor,visible));
        if(children.size()==2) {consume_entries(1);children.push_back(c::NodeFactory<c::Literal>::make(access,d::Value(" ")));}
        for(size_t i:{size_t{0},size_t{2}})
            require(children[i]->data_type().EqualsIncludingCollation(d::LogicalType::VARCHAR) && !children[i]->type_annotations(),
                "Catalyst ingress RPAD requires plain VARCHAR source and padding");
        require(can_implicitly_cast_native_operand(connection_,children[1],d::LogicalType::INTEGER),
            "Catalyst ingress RPAD length has no native implicit INTEGER binding");
        if(!children[1]->data_type().EqualsIncludingCollation(d::LogicalType::INTEGER)) {
            consume_entries(1);children[1]=CatalystExpressionCompiler(connection_,c::AttributeSeq(visible)).bind_cast(
                c::NodeFactory<c::Cast>::make(access,children[1],d::LogicalType::INTEGER));
        }
        auto definition=bind_native_rpad_function(connection_,{
            {children[0]->data_type(),children[0]->type_annotations()},{children[1]->data_type(),children[1]->type_annotations()},
            {children[2]->data_type(),children[2]->type_annotations()}});
        return c::NodeFactory<c::StringRPad>::make(access,children[0],children[1],children[2],std::move(definition));
    }
    if(value->kind==ExpressionKind::Scalar && value->name=="btrim") {
        require(value->children.size()==1 || value->children.size()==2,"Catalyst ingress BTRIM arity");
        c::Expression::Children children;
        std::vector<c::AnnotatedType> types;
        for(const auto &descriptor:value->children) {
            auto child=scalar(descriptor,visible);
            require(child->data_type().EqualsIncludingCollation(d::LogicalType::VARCHAR) && !child->type_annotations(),
                "Catalyst ingress BTRIM requires plain VARCHAR inputs");
            types.emplace_back(child->data_type(),child->type_annotations());children.push_back(std::move(child));
        }
        auto definition=bind_native_trim_function(connection_,std::move(types));
        return c::NodeFactory<c::StringTrim>::make(access,std::move(children),std::move(definition));
    }
    if(value->kind==ExpressionKind::Scalar && value->name=="ltrim") {
        require(value->children.size()==1 || value->children.size()==2,"Catalyst ingress LTRIM arity");
        c::Expression::Children children;
        std::vector<c::AnnotatedType> types;
        for(const auto &descriptor:value->children) {
            auto child=scalar(descriptor,visible);
            require(child->data_type().EqualsIncludingCollation(d::LogicalType::VARCHAR) && !child->type_annotations(),
                "Catalyst ingress LTRIM requires plain VARCHAR inputs");
            types.emplace_back(child->data_type(),child->type_annotations());children.push_back(std::move(child));
        }
        auto definition=bind_native_ltrim_function(connection_,std::move(types));
        return c::NodeFactory<c::StringTrimLeft>::make(access,std::move(children),std::move(definition));
    }
    if(value->kind==ExpressionKind::Scalar && value->name=="rtrim") {
        require(value->children.size()==1 || value->children.size()==2,"Catalyst ingress RTRIM arity");
        c::Expression::Children children;
        std::vector<c::AnnotatedType> types;
        for(const auto &descriptor:value->children) {
            auto child=scalar(descriptor,visible);
            require(child->data_type().EqualsIncludingCollation(d::LogicalType::VARCHAR) && !child->type_annotations(),
                "Catalyst ingress RTRIM requires plain VARCHAR inputs");
            types.emplace_back(child->data_type(),child->type_annotations());children.push_back(std::move(child));
        }
        auto definition=bind_native_rtrim_function(connection_,std::move(types));
        return c::NodeFactory<c::StringTrimRight>::make(access,std::move(children),std::move(definition));
    }
    if(value->kind==ExpressionKind::Scalar && value->name=="replace") {
        require(value->children.size()==3,"Catalyst ingress REPLACE arity");
        c::Expression::Children children;
        std::vector<c::AnnotatedType> types;
        for(const auto &descriptor:value->children) {
            auto child=scalar(descriptor,visible);
            require(child->data_type().EqualsIncludingCollation(d::LogicalType::VARCHAR) && !child->type_annotations(),
                "Catalyst ingress REPLACE requires plain VARCHAR inputs");
            types.emplace_back(child->data_type(),child->type_annotations());children.push_back(std::move(child));
        }
        auto definition=bind_native_replace_function(connection_,std::move(types));
        return c::NodeFactory<c::StringReplace>::make(access,children[0],children[1],children[2],std::move(definition));
    }
    if(value->kind==ExpressionKind::Scalar && value->name=="strpos") {
        require(value->children.size()==2,"Catalyst ingress STRPOS arity");
        auto str=scalar(value->children[0],visible),substr=scalar(value->children[1],visible);
        for(const auto &child:{str,substr})
            require(child->data_type().EqualsIncludingCollation(d::LogicalType::VARCHAR) && !child->type_annotations(),
                "Catalyst ingress STRPOS requires plain VARCHAR inputs");
        auto definition=bind_native_instr_function(connection_,{
            {str->data_type(),str->type_annotations()},{substr->data_type(),substr->type_annotations()}});
        auto result=c::NodeFactory<c::StringInstr>::make(access,str,substr,std::move(definition));
        // Match the established TextPosition alias in the native analysis Binder.
        consume_entries(1);
        return CatalystExpressionCompiler(connection_,c::AttributeSeq(visible)).bind_cast(
            c::NodeFactory<c::Cast>::make(access,result,d::LogicalType::INTEGER));
    }
    if(value->kind==ExpressionKind::Scalar && value->name=="repeat") {
        require(value->children.size()==2,"Catalyst ingress REPEAT arity");
        auto str=scalar(value->children[0],visible),times=scalar(value->children[1],visible);
        require(str->data_type().EqualsIncludingCollation(d::LogicalType::VARCHAR) && !str->type_annotations(),
            "Catalyst ingress REPEAT requires plain VARCHAR input");
        require(times->data_type().IsIntegral() && !times->type_annotations(),
            "Catalyst ingress REPEAT requires integral count");
        if(!times->data_type().EqualsIncludingCollation(d::LogicalType::BIGINT)) {
            consume_entries(1);
            times=CatalystExpressionCompiler(connection_,c::AttributeSeq(visible)).bind_cast(
                c::NodeFactory<c::Cast>::make(access,times,d::LogicalType::BIGINT));
        }
        auto definition=bind_native_repeat_function(connection_,{
            {str->data_type(),str->type_annotations()},{times->data_type(),times->type_annotations()}});
        return c::NodeFactory<c::StringRepeat>::make(access,str,times,std::move(definition));
    }
    if(value->kind==ExpressionKind::Scalar && value->name=="substring") {
        require(value->children.size()==2 || value->children.size()==3,"Catalyst ingress SUBSTRING arity");
        c::Expression::Children children;for(const auto &child:value->children)children.push_back(scalar(child,visible));
        require(children[0]->data_type().EqualsIncludingCollation(d::LogicalType::VARCHAR) && !children[0]->type_annotations(),
            "Catalyst ingress SUBSTRING requires plain VARCHAR input");
        CatalystExpressionCompiler compiler(connection_,c::AttributeSeq(visible));
        for(size_t i=1;i<children.size();++i) {
            require(children[i]->data_type().IsIntegral() && !children[i]->type_annotations(),
                "Catalyst ingress SUBSTRING requires integral counts");
            if(!children[i]->data_type().EqualsIncludingCollation(d::LogicalType::BIGINT)) {
                consume_entries(1);children[i]=compiler.bind_cast(c::NodeFactory<c::Cast>::make(access,children[i],d::LogicalType::BIGINT));
            }
        }
        if(children.size()==2) {
            // Fixed DuckDB SubstringFunction uses UINT32_MAX for omitted length.
            consume_entries(1);children.push_back(c::NodeFactory<c::Literal>::make(access,d::Value::BIGINT(std::numeric_limits<uint32_t>::max())));
        }
        std::vector<c::AnnotatedType> types;for(const auto &child:children)types.emplace_back(child->data_type(),child->type_annotations());
        return c::NodeFactory<c::Substring>::make(access,children[0],children[1],children[2],bind_native_substring_function(connection_,std::move(types)));
    }
    if(value->kind==ExpressionKind::Coalesce) {
        require(!value->children.empty(),"Catalyst ingress COALESCE requires at least one operand");
        c::Expression::Children children;
        for(const auto &child:value->children)children.push_back(scalar(child,visible));
        auto result=c::NodeFactory<c::Coalesce>::make(access,children);
        if(result->check_input_data_types().is_failure()) {
            const auto target=find_native_function_argument_common_type(connection_,*result,children);
            require(target.has_value(),"Catalyst ingress COALESCE operands have no native common result type");
            result=c::NodeFactory<c::Coalesce>::make(access,align_scalar_results(std::move(children), *target, visible));
        }
        require(!result->check_input_data_types().is_failure(),"Catalyst ingress COALESCE result types are not aligned");
        return result;
    }
    if(value->kind==ExpressionKind::Scalar && (value->name=="like" || value->name=="not_like")) {
        require(value->children.size()==2 || value->children.size()==3,"Catalyst ingress LIKE arity");
        auto left=scalar(value->children[0],visible),pattern=scalar(value->children[1],visible);
        c::Expression::Ptr result;
        std::optional<char16_t> fixed;
        c::Expression::Ptr escape;
        if(value->children.size()==2)fixed=u'\\';
        else {
            escape=scalar(value->children[2],visible);
            if(const auto literal=access.cast<const c::Literal>(escape)) {
                if(literal->data_type()==d::LogicalType::VARCHAR && !literal->value().IsNull()) {
                    const auto text=literal->value().GetValue<std::string>();
                    if(text.size()==1 && static_cast<unsigned char>(text[0])<=0x7f)fixed=static_cast<char16_t>(static_cast<unsigned char>(text[0]));
                }
            }
        }
        if(fixed)result=bind_native_like(connection_,c::NodeFactory<c::Like>::make(access,left,pattern,*fixed));
        else {
            c::Expression::Children children{left,pattern,escape};std::vector<c::AnnotatedType> types;
            for(const auto &child:children)types.emplace_back(child->data_type(),child->type_annotations());
            result=c::NodeFactory<c::ApplyFunctionExpression>::make(access,bind_native_like_function(connection_,std::move(types)),std::move(children));
        }
        if(value->name=="not_like") {consume_entries(1);result=c::NodeFactory<c::Not>::make(access,result);}
        return result;
    }
    if(value->kind==ExpressionKind::Scalar && (value->name=="concat" || value->name=="concat_operator")) {
        const bool operation=value->name=="concat_operator";
        require(operation?value->children.size()==2:!value->children.empty(),"Catalyst ingress concat arity");
        c::Expression::Children children;
        CatalystExpressionCompiler compiler(connection_,c::AttributeSeq(visible));
        for(const auto &descriptor:value->children) {
            auto child=scalar(descriptor,visible);
            const auto type=child->data_type();
            require(!type.IsNested() && !type.HasAlias(),"Catalyst ingress concat requires admitted primitive inputs");
            if(type.id()!=d::LogicalTypeId::VARCHAR && type.id()!=d::LogicalTypeId::BLOB) {
                consume_entries(1);
                child=compiler.bind_cast(c::NodeFactory<c::Cast>::make(access,child,d::LogicalType::VARCHAR));
            }
            children.push_back(std::move(child));
        }
        // The existing provider resolves the native primitive domain: ||
        // keeps all-BLOB inputs binary, while concat always produces VARCHAR.
        return bind_native_concat(connection_,std::move(children),operation?c::NativeConcatKind::Operator:c::NativeConcatKind::Function);
    }
    if(value->kind==ExpressionKind::Scalar && value->name=="chr") {
        require(value->children.size()==1,"Catalyst ingress CHR arity");
        auto child=scalar(value->children[0],visible);
        require(child->data_type().IsIntegral(),"Catalyst ingress CHR requires an integral input");
        if(const auto literal=access.cast<const c::Literal>(child);literal && !literal->value().IsNull() && child->data_type()!=d::LogicalType::INTEGER) {
            bool accepted=false;
            connection_.context->RunFunctionInTransaction([&]{
                accepted=d::CastFunctionSet::ImplicitCastCost(*connection_.context,d::LogicalType::INTEGER_LITERAL(literal->value()),d::LogicalType::INTEGER)>=0;
            });
            require(accepted,"Catalyst ingress CHR integer literal cannot bind INTEGER");
            consume_entries(1);
            child=CatalystExpressionCompiler(connection_,c::AttributeSeq(visible)).bind_cast(c::NodeFactory<c::Cast>::make(access,child,d::LogicalType::INTEGER));
        }
        return bind_native_string_unary(connection_,c::NodeFactory<c::Chr>::make(access,child));
    }
    if(value->kind==ExpressionKind::Scalar && value->name=="ascii") {
        require(value->children.size()==1,"Catalyst ingress ASCII arity");
        const auto child=scalar(value->children[0],visible);
        require(child->data_type().id()==d::LogicalTypeId::VARCHAR,"Catalyst ingress ASCII requires VARCHAR");
        return bind_native_string_unary(connection_,c::NodeFactory<c::Ascii>::make(access,child));
    }
    if (value->kind == ExpressionKind::Scalar && value->name == "make_date") {
        require(value->children.size() == 3, "Catalyst ingress MAKE_DATE requires three operands");
        c::Expression::Children children;
        const c::AnnotatedType integer(d::LogicalType::BIGINT);
        for (const auto &argument : value->children) {
            auto child = scalar(argument, visible);
            require(c::AnnotatedType(child->data_type(), child->type_annotations()) == integer,
                "Catalyst ingress MAKE_DATE requires plain BIGINT operands");
            children.push_back(child);
        }
        auto definition = bind_native_query_builtin(connection_, "MAKE_DATE", {integer, integer, integer});
        require(is_native_make_date_function(*definition), "Catalyst ingress MAKE_DATE requires the native signature");
        return c::NodeFactory<c::ApplyFunctionExpression>::make(access, definition, std::move(children));
    }
    if (value->kind == ExpressionKind::Scalar && value->name == "last_day") {
        require(value->children.size() == 1, "Catalyst ingress LAST_DAY requires one operand");
        auto date = scalar(value->children.front(), visible);
        require(date->data_type() == d::LogicalType::DATE && !date->type_annotations(),
            "Catalyst ingress LAST_DAY requires plain DATE");
        return c::NodeFactory<c::LastDay>::make(access, date);
    }
    if (value->kind == ExpressionKind::Scalar && value->name == "find_in_set") {
        require(value->children.size() == 2, "Catalyst ingress FIND_IN_SET requires two operands");
        auto word = scalar(value->children[0], visible);
        auto set = scalar(value->children[1], visible);
        return c::NodeFactory<c::FindInSet>::make(access, word, set);
    }
    if (value->kind == ExpressionKind::Scalar && (value->name == "base64" || value->name == "base64_chunked")) {
        require(value->children.size() == 1, "Catalyst ingress BASE64 requires one operand");
        auto child = scalar(value->children[0], visible);
        require(child->data_type().EqualsIncludingCollation(d::LogicalType::BLOB) && !child->type_annotations(),
            "Catalyst ingress BASE64 requires plain BLOB");
        return c::NodeFactory<c::Base64>::make(access, child, value->name == "base64_chunked");
    }
    if (value->kind == ExpressionKind::Scalar &&
        (value->name == "encode_utf8" || value->name == "decode_utf8")) {
        const bool encode = value->name == "encode_utf8";
        const auto source = encode ? d::LogicalType::VARCHAR : d::LogicalType::BLOB;
        require(value->children.size() == 1, "Catalyst ingress UTF-8 conversion requires one operand");
        auto child = scalar(value->children.front(), visible);
        require(child->data_type().EqualsIncludingCollation(source) && !child->type_annotations(),
            "Catalyst ingress UTF-8 conversion input type does not match");
        auto definition = bind_native_query_builtin(connection_, encode ? "ENCODE_UTF8" : "DECODE_UTF8",
            {c::AnnotatedType(source)});
        require(encode ? is_native_utf8_encoding_function(*definition) : is_native_utf8_decoding_function(*definition),
            "Catalyst ingress UTF-8 conversion requires its native signature");
        return c::NodeFactory<c::ApplyFunctionExpression>::make(access, definition, c::Expression::Children{child});
    }
    if (value->kind == ExpressionKind::Scalar && value->name == "hex") {
        require(value->children.size() == 1, "Catalyst ingress HEX requires one operand");
        auto child = scalar(value->children[0], visible);
        const auto type = child->data_type();
        require(!child->type_annotations() && (type.EqualsIncludingCollation(d::LogicalType::VARCHAR) ||
            type.EqualsIncludingCollation(d::LogicalType::BLOB) || type.EqualsIncludingCollation(d::LogicalType::BIGINT)),
            "Catalyst ingress HEX requires plain VARCHAR, BLOB or BIGINT");
        auto definition = bind_native_query_builtin(connection_, "HEX", {c::AnnotatedType(type)});
        require(is_native_hex_function(*definition), "Catalyst ingress HEX requires the native HEX signature");
        return c::NodeFactory<c::ApplyFunctionExpression>::make(access, definition, c::Expression::Children{child});
    }
    if (value->kind == ExpressionKind::Scalar && value->name == "bin") {
        require(value->children.size() == 1, "Catalyst ingress BIN requires one operand");
        auto child = scalar(value->children[0], visible);
        require(child->data_type() == d::LogicalType::BIGINT && !child->type_annotations(),
            "Catalyst ingress BIN requires plain BIGINT");
        auto definition = bind_native_query_builtin(connection_, "BIN", {c::AnnotatedType(d::LogicalType::BIGINT)});
        require(is_native_bin_function(*definition), "Catalyst ingress BIN requires the native BIN signature");
        return c::NodeFactory<c::ApplyFunctionExpression>::make(access, definition, c::Expression::Children{child});
    }
    if (value->kind == ExpressionKind::Scalar && value->name == "format_spark_date") {
        require(value->children.size() == 1, "Catalyst ingress date formatting requires one operand");
        auto child = scalar(value->children.front(), visible);
        require(child->data_type() == d::LogicalType::DATE && !child->type_annotations(),
            "Catalyst ingress date formatting requires plain DATE");
        return c::NodeFactory<c::ApplyFunctionExpression>::make(access, bind_native_spark_date_format(connection_),
            c::Expression::Children{child});
    }
    if (value->kind == ExpressionKind::Scalar && value->name == "normalize_date_text") {
        require(value->children.size() == 1, "Catalyst ingress date normalization requires one operand");
        auto child = scalar(value->children.front(), visible);
        require(child->data_type().EqualsIncludingCollation(d::LogicalType::VARCHAR) && !child->type_annotations(),
            "Catalyst ingress date normalization requires plain VARCHAR");
        return c::NodeFactory<c::ApplyFunctionExpression>::make(access, bind_native_date_text_normalization(connection_),
            c::Expression::Children{child});
    }
    const auto *numeric_text_pattern = value->kind == ExpressionKind::Scalar ?
        numeric_text_validation_pattern(value->name) : nullptr;
    if (numeric_text_pattern) {
        require(value->children.size() == 1, "Catalyst ingress numeric text validation requires one operand");
        auto child = scalar(value->children[0], visible);
        require(child->data_type().EqualsIncludingCollation(d::LogicalType::VARCHAR) && !child->type_annotations(),
            "Catalyst ingress numeric text validation requires plain VARCHAR");
        const c::AnnotatedType text(d::LogicalType::VARCHAR);
        auto definition = bind_native_query_builtin(connection_, "REGEXP_FULL_MATCH", {text, text});
        require(is_native_full_match_function(*definition), "Catalyst ingress requires native text validation");
        consume_entries(1);
        auto pattern = c::NodeFactory<c::Literal>::make(access, d::Value(numeric_text_pattern));
        return c::NodeFactory<c::ApplyFunctionExpression>::make(access, definition, c::Expression::Children{child, pattern});
    }
    if (value->kind == ExpressionKind::Scalar && value->name == "unhex") {
        require(value->children.size() == 1, "Catalyst ingress UNHEX requires one operand");
        auto child = scalar(value->children[0], visible);
        require(child->data_type().EqualsIncludingCollation(d::LogicalType::VARCHAR) && !child->type_annotations(),
            "Catalyst ingress UNHEX requires plain VARCHAR");
        const c::AnnotatedType text(d::LogicalType::VARCHAR);
        auto validator = bind_native_query_builtin(connection_, "REGEXP_FULL_MATCH", {text, text});
        auto decoder = bind_native_query_builtin(connection_, "UNHEX", {text});
        require(is_native_full_match_function(*validator) && is_native_unhex_function(*decoder),
            "Catalyst ingress UNHEX requires native validation and decoding signatures");
        // Guard decoding so malformed hex yields NULL without masking input errors.
        consume_entries(4);
        auto pattern = c::NodeFactory<c::Literal>::make(access, d::Value("[0-9A-Fa-f]*"));
        auto valid = c::NodeFactory<c::ApplyFunctionExpression>::make(access, validator,
            c::Expression::Children{child, pattern});
        auto decoded = c::NodeFactory<c::ApplyFunctionExpression>::make(access, decoder,
            c::Expression::Children{child});
        auto null = c::NodeFactory<c::Literal>::make(access, d::Value(d::LogicalType::BLOB));
        return c::NodeFactory<c::If>::make(access, valid, decoded, null);
    }
    if(value->kind==ExpressionKind::Scalar && (value->name=="length" || value->name=="char_length" || value->name=="octet_length" || value->name=="bit_length")) {
        require(value->children.size()==1,"Catalyst ingress text length requires one operand");
        const auto child=scalar(value->children[0],visible);
        require(child->data_type().id()==d::LogicalTypeId::VARCHAR ||
            (value->name!="char_length" && child->data_type().id()==d::LogicalTypeId::BLOB),
            "Catalyst ingress text length requires VARCHAR or an admitted BLOB overload");
        c::Expression::Ptr result;
        if(value->name=="octet_length")result=bind_native_string_unary(connection_,c::NodeFactory<c::OctetLength>::make(access,child));
        else if(value->name=="bit_length")result=bind_native_string_unary(connection_,c::NodeFactory<c::BitLength>::make(access,child));
        else result=bind_native_string_unary(connection_,c::NodeFactory<c::Length>::make(access,child));
        // Keep the native BIGINT node. These PG aliases have an established
        // INTEGER result boundary in the analysis Binder (query.cpp).
        consume_entries(1);
        return CatalystExpressionCompiler(connection_,c::AttributeSeq(visible)).bind_cast(
            c::NodeFactory<c::Cast>::make(access,result,d::LogicalType::INTEGER));
    }
    if(value->kind==ExpressionKind::Scalar && (value->name=="upper" || value->name=="lower")) {
        require(value->children.size()==1,"Catalyst ingress case conversion requires one operand");
        // Keep the standard Spark node; the existing private native provider
        // owns Unicode conversion and authenticates its actual kernel.
        return bind_native_case_conversion(connection_,value->name=="upper"?c::CaseConversionKind::Upper:
            c::CaseConversionKind::Lower,scalar(value->children[0],visible));
    }
    if(value->kind==ExpressionKind::Scalar && (value->name=="ceil" || value->name=="ceiling")) {
        require(value->children.size()==1,"Catalyst ingress CEIL/CEILING arity");
        const auto node=c::NodeFactory<c::Ceil>::make(access,scalar(value->children[0],visible));
        node->set_tag_value(c::UnaryMathExpression::FUNC_ALIAS,value->name);
        return bind_native_unary_math(connection_,node);
    }
    if(value->kind==ExpressionKind::Scalar && value->name=="mod") {
        require(value->children.size()==2,"Catalyst ingress MOD arity");
        auto left=scalar(value->children[0],visible),right=scalar(value->children[1],visible);
        auto node=c::NodeFactory<c::Remainder>::make(access,left,right,native_division_mode(connection_));
        node->set_tag_value(c::Remainder::FUNC_ALIAS,std::string("mod"));
        return bind_native_binary_arithmetic(connection_,node);
    }
    if(value->kind==ExpressionKind::Scalar && value->name=="trunc") {
        require(value->children.size()==1 || value->children.size()==2,"Catalyst ingress TRUNC arity");
        c::Expression::Children children{scalar(value->children[0],visible)};
        c::Expression::Ptr frozen;
        if(value->children.size()==2) {
            auto scale=scalar(value->children[1],visible);
            require(can_implicitly_cast_native_operand(connection_,scale,d::LogicalType::INTEGER),"Catalyst ingress TRUNC precision has no native implicit INTEGER binding");
            if(scale->data_type()!=d::LogicalType::INTEGER) {
                consume_entries(1);scale=CatalystExpressionCompiler(connection_,c::AttributeSeq(visible)).bind_cast(c::NodeFactory<c::Cast>::make(access,scale,d::LogicalType::INTEGER));
            }
            if(children[0]->data_type().id()==d::LogicalTypeId::DECIMAL) {
                require(scale->foldable(),"Catalyst ingress TRUNC DECIMAL requires frozen precision");frozen=scale;
            }
            children.push_back(scale);
        }
        std::vector<c::AnnotatedType> types;for(const auto &child:children)types.emplace_back(child->data_type(),child->type_annotations());
        auto function=bind_native_trunc_function(connection_,std::move(types),frozen);
        return c::NodeFactory<c::ApplyFunctionExpression>::make(access,function,std::move(children));
    }
    if (value->kind == ExpressionKind::Scalar && value->name == "round_even") {
        // The PG adapter uses this unary alias for round(double precision).
        require(value->children.size() == 1, "Catalyst ingress ROUND_EVEN arity");
        auto child = scalar(value->children[0], visible);
        auto scale = c::NodeFactory<c::Literal>::make(access, d::Value::INTEGER(0));
        return bind_native_round(connection_, c::NodeFactory<c::BRound>::make(access, child, scale, true));
    }
    if(value->kind==ExpressionKind::Scalar && value->name=="round") {
        require(value->children.size()==1 || value->children.size()==2,"Catalyst ingress ROUND arity");
        auto child=scalar(value->children[0],visible);
        c::Expression::Ptr scale=c::NodeFactory<c::Literal>::make(access,d::Value::INTEGER(0));
        if(value->children.size()==2) {
            const auto &descriptor=value->children[1];auto literal=descriptor;
            if(literal->kind==ExpressionKind::Cast && literal->type==LogicalType{LogicalTypeId::Integer} && literal->children.size()==1)
                literal=literal->children[0];
            const bool frozen=descriptor->type==LogicalType{LogicalTypeId::Integer} &&
                (literal->kind==ExpressionKind::Integer || literal->kind==ExpressionKind::Null) &&
                decode_duckdb_type(literal->type).IsIntegral() &&
                (literal->kind==ExpressionKind::Null || (literal->integer>=INT32_MIN && literal->integer<=INT32_MAX));
            scale=scalar(descriptor,visible);
            // DECIMAL type resolution itself requires a constant precision.
            // Primitive return types do not: preserve the native binder's
            // NULL pruning and runtime argument order with a qualified call.
            if(!frozen && !(child->data_type().id()==d::LogicalTypeId::DECIMAL && scale->foldable())) {
                auto function=bind_native_round_function(connection_,{
                    c::AnnotatedType(child->data_type(),child->type_annotations()),c::AnnotatedType(scale->data_type(),scale->type_annotations())});
                return c::NodeFactory<c::ApplyFunctionExpression>::make(access,function,c::Expression::Children{child,scale});
            }
        }
        return bind_native_round(connection_,c::NodeFactory<c::Round>::make(access,child,scale,true));
    }
    if(value->kind==ExpressionKind::Scalar && (value->name=="power" || value->name=="pow")) {
        require(value->children.size()==2,"Catalyst ingress POWER/POW arity");
        const auto base=scalar(value->children[0],visible);
        const auto exponent=scalar(value->children[1],visible);
        const auto node=c::NodeFactory<c::Pow>::make(access,base,exponent);
        node->set_tag_value(c::BinaryMathExpression::FUNC_ALIAS,value->name);
        return bind_native_binary_math(connection_,node);
    }
    if(value->kind==ExpressionKind::Scalar && value->name=="log" && value->children.size()==2) {
        const auto base=scalar(value->children[0],visible);
        const auto argument=scalar(value->children[1],visible);
        return bind_native_binary_math(connection_,c::NodeFactory<c::Logarithm>::make(access,base,argument));
    }
    if(value->kind==ExpressionKind::Scalar && (value->name=="log" || value->name=="log10")) {
        require(value->children.size()==1,"Catalyst ingress unary LOG/LOG10 arity");
        const auto node=c::NodeFactory<c::Log10>::make(access,scalar(value->children[0],visible));
        node->set_tag_value(c::UnaryMathExpression::FUNC_ALIAS,value->name);
        return bind_native_unary_math(connection_,node);
    }
    if(value->kind==ExpressionKind::Scalar && value->name=="ln") {
        require(value->children.size()==1,"Catalyst ingress LN arity");
        return bind_native_unary_math(connection_,c::NodeFactory<c::Log>::make(access,scalar(value->children[0],visible)));
    }
    if(value->kind==ExpressionKind::Scalar && value->name=="exp") {
        require(value->children.size()==1,"Catalyst ingress EXP arity");
        return bind_native_unary_math(connection_,c::NodeFactory<c::Exp>::make(access,scalar(value->children[0],visible)));
    }
    if(value->kind==ExpressionKind::Scalar && value->name=="cbrt") {
        require(value->children.size()==1,"Catalyst ingress CBRT arity");
        return bind_native_unary_math(connection_,c::NodeFactory<c::Cbrt>::make(access,scalar(value->children[0],visible)));
    }
    if(value->kind==ExpressionKind::Scalar && value->name=="sqrt") {
        require(value->children.size()==1,"Catalyst ingress SQRT arity");
        return bind_native_unary_math(connection_,c::NodeFactory<c::Sqrt>::make(access,scalar(value->children[0],visible)));
    }
    if(value->kind==ExpressionKind::Scalar && value->name=="sign") {
        require(value->children.size()==1,"Catalyst ingress SIGN arity");
        const auto node=c::NodeFactory<c::Signum>::make(access,scalar(value->children[0],visible));
        node->set_tag_value(c::UnaryMathExpression::FUNC_ALIAS,value->name);
        return bind_native_unary_math(connection_,node);
    }
    if(value->kind==ExpressionKind::Scalar && value->name=="floor") {
        require(value->children.size()==1,"Catalyst ingress FLOOR arity");
        return bind_native_unary_math(connection_,c::NodeFactory<c::Floor>::make(access,scalar(value->children[0],visible)));
    }
    if (value->kind==ExpressionKind::Scalar && value->name=="abs") {
        require(value->children.size()==1,"Catalyst ingress ABS arity");
        return bind_native_unary_arithmetic(connection_,c::NodeFactory<c::Abs>::make(access,scalar(value->children[0],visible)));
    }
    if (value->kind==ExpressionKind::Scalar && value->name=="not") {
        require(value->children.size()==1,"Catalyst ingress NOT arity");
        auto child=scalar(value->children[0],visible);
        require(child->data_type()==d::LogicalType::BOOLEAN,"Catalyst ingress NOT operand");
        return c::NodeFactory<c::Not>::make(access,child);
    }
    if (value->kind==ExpressionKind::Scalar && value->name=="null_if") {
        require(value->children.size()==2,"Catalyst ingress NULLIF arity");
        const auto left=scalar(value->children[0],visible),right=scalar(value->children[1],visible);
        auto comparison_left=left,comparison_right=right;
        coerce_comparison_inputs(comparison_left,comparison_right,d::ExpressionType::COMPARE_EQUAL,visible);
        auto comparison=CatalystExpressionCompiler(connection_,c::AttributeSeq(visible)).bind_comparison(
            c::NodeFactory<c::EqualTo>::make(access,comparison_left,comparison_right));
        // Fixed DuckDB nullif macro: CASE WHEN a=b THEN NULL ELSE a END.
        // The comparison's casts must not change the ELSE/result type.
        consume_entries(3); // EqualTo, typed NULL and If, in addition to wrapper.
        auto null=c::NodeFactory<c::Literal>::make(access,d::Value(left->data_type()));
        require(!left->type_annotations(),"Catalyst ingress NULLIF result annotations require qualified replacement");
        auto replacement=c::NodeFactory<c::If>::make(access,comparison,null,left);
        return c::NodeFactory<c::NullIf>::make(access,left,right,replacement);
    }
    if (value->kind==ExpressionKind::Scalar && value->name=="distinct_from") {
        require(value->children.size()==2,"Catalyst ingress DISTINCT FROM arity");
        consume_entries(1); // One bound description becomes Not(EqualNullSafe).
        auto left=scalar(value->children[0],visible);
        auto right=scalar(value->children[1],visible);
        coerce_comparison_inputs(left,right,d::ExpressionType::COMPARE_NOT_DISTINCT_FROM,visible);
        auto equality=CatalystExpressionCompiler(connection_,c::AttributeSeq(visible)).bind_equality(
            c::NodeFactory<c::EqualNullSafe>::make(access,left,right));
        return c::NodeFactory<c::Not>::make(access,equality);
    }
    throw std::invalid_argument("Catalyst ingress scalar family is not yet supported");
}

bool Builder::offset_descriptor(const Expression &value) const {
    return value && (value->kind==ExpressionKind::Add || value->kind==ExpressionKind::Subtract) &&
        value->type==LogicalType{LogicalTypeId::BigInt} && value->children.size()==2 &&
        value->children[0] && value->children[0]->kind==ExpressionKind::Column && value->children[0]->children.empty() &&
        value->children[0]->type==LogicalType{LogicalTypeId::BigInt} && value->children[1] &&
        value->children[1]->kind==ExpressionKind::Integer && value->children[1]->children.empty() &&
        (value->children[1]->type.kind==LogicalTypeId::Integer || value->children[1]->type.kind==LogicalTypeId::BigInt);
}

c::Expression::Ptr Builder::column_offset(const Expression &descriptor,const c::LogicalPlan::Attributes &input,
        c::AttributePtr replacement) {
    auto access=execution::CurrentAccess::get();
    require(descriptor && (descriptor->kind==ExpressionKind::Add || descriptor->kind==ExpressionKind::Subtract) &&
        descriptor->children.size()==2 && descriptor->children[0] && descriptor->children[1] &&
        descriptor->children[1]->kind==ExpressionKind::Integer && descriptor->children[1]->children.empty() &&
        (descriptor->children[1]->type.kind==LogicalTypeId::Integer || descriptor->children[1]->type.kind==LogicalTypeId::BigInt) &&
        decode_duckdb_type(descriptor->type)==d::LogicalType::BIGINT,
        "Catalyst ingress arithmetic requires BIGINT column +/- integer constant");
    const auto &column=descriptor->children[0];
    require(column->kind==ExpressionKind::Column && column->children.empty(),
        "Catalyst ingress arithmetic requires an actual direct projected attribute");
    const auto source=access.cast<const c::AttributeReference>(scalar(column,input));
    require(source && source->data_type()==d::LogicalType::BIGINT && !source->type_annotations(),
        "Catalyst ingress arithmetic requires BIGINT input");
    // Validate the PG literal in its declared domain before widening int4.
    const auto literal=access.cast<const c::Literal>(scalar(descriptor->children[1],input));
    auto right=c::NodeFactory<c::Literal>::make(access,literal->value().DefaultCastAs(d::LogicalType::BIGINT));
    const auto left=replacement?replacement:source;
    if(descriptor->kind==ExpressionKind::Add)
        return bind_native_binary_arithmetic(connection_,c::NodeFactory<c::Add>::make(access,left,right));
    return bind_native_binary_arithmetic(connection_,c::NodeFactory<c::Subtract>::make(access,left,right));
}

} // namespace lemo::catalyst_ingress_detail
