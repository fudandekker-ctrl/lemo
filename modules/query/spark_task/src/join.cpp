#include "lemo/spark_task/completed_subquery.hpp"
#include "lemo/spark_task/join.hpp"
#include "lemo/execution/joins/sort_merge_join_exec.hpp"
#include "lemo/execution/joins/shuffled_hash_join_exec.hpp"
#include "lemo/execution/exchange/validate_requirements.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include <duckdb/planner/operator/logical_comparison_join.hpp>
#include <duckdb/planner/operator/logical_cross_product.hpp>
#include <duckdb/planner/operator/logical_order.hpp>
#include <duckdb/planner/expression/bound_comparison_expression.hpp>
#include <duckdb/planner/expression/expression_barrier.hpp>
#include <duckdb/planner/expression/bound_columnref_expression.hpp>
#include <duckdb/planner/expression/bound_reference_expression.hpp>
#include <duckdb/planner/expression_iterator.hpp>
#include <unordered_set>
#include <algorithm>
#include <duckdb/planner/operator/logical_projection.hpp>
#include <duckdb/planner/operator/logical_filter.hpp>
#include <duckdb/planner/expression/bound_operator_expression.hpp>
#include <duckdb/planner/expression/bound_constant_expression.hpp>
#include <duckdb/main/settings.hpp>
#include <duckdb/planner/operator/logical_dependent_join.hpp>
#include <duckdb/planner/expression/bound_conjunction_expression.hpp>
namespace lemo {
namespace {
namespace d = duckdb;
namespace c = catalyst;
namespace j = execution::joins;
void require(bool value, const char *message) { if (!value) throw std::invalid_argument(message); }
d::JoinType native_join_type(const c::JoinType::Ptr &type) {
    if (c::CurrentAccess::get().cast<const c::InnerLike>(type)) return d::JoinType::INNER;
    if (c::CurrentAccess::get().cast<const c::LeftOuter>(type)) return d::JoinType::LEFT;
    if (c::CurrentAccess::get().cast<const c::RightOuter>(type)) return d::JoinType::RIGHT;
    if (c::CurrentAccess::get().cast<const c::FullOuter>(type)) return d::JoinType::OUTER;
    if (c::CurrentAccess::get().cast<const c::LeftSemi>(type)) return d::JoinType::SEMI;
    if (c::CurrentAccess::get().cast<const c::LeftAnti>(type)) return d::JoinType::ANTI;
    if (c::CurrentAccess::get().cast<const c::ExistenceJoin>(type) ||
        c::CurrentAccess::get().cast<const c::NullableMarkJoin>(type)) return d::JoinType::MARK;
    if (c::CurrentAccess::get().cast<const c::LeftSingle>(type)) return d::JoinType::SINGLE;
    throw std::invalid_argument("Native shuffled join has no qualified backend for this JoinType");
}
void validate_input(const execution::SparkPlan &plan, d::LogicalOperator &input) {
    input.ResolveOperatorTypes();
    const auto output = plan.output();
    require(output.size() == input.types.size(), "Native join input width differs from its planned child");
    for (size_t i = 0; i < output.size(); ++i)
        require(output[i]->data_type().EqualsIncludingCollation(input.types[i]), "Native join input type differs from its planned child");
}
d::unique_ptr<d::Expression> rebase(d::unique_ptr<d::Expression> expression, const d::vector<d::ColumnBinding> &bindings) {
    d::ExpressionIterator::VisitExpressionMutable<d::BoundReferenceExpression>(expression, [&](auto &reference, auto &node) {
        require(reference.Index() < bindings.size(), "Native join expression slot outside its input layout");
        node = d::make_uniq<d::BoundColumnRefExpression>(reference.GetReturnType(), bindings[reference.Index()]);
    });
    return expression;
}
}
// Adapt the existing native Boolean-ANY mechanism, using bound operators
// rather than a second SQL planner. The complete broadcast RHS is filtered in
// the dependent domain; its single Boolean payload retains UNKNOWN. Native
// FlattenDependentJoins owns domain creation, duplicate handling and SINGLE.
static d::unique_ptr<d::LogicalOperator> native_dependent_join(
        d::JoinType type, d::unique_ptr<d::LogicalOperator> left,
        d::unique_ptr<d::LogicalOperator> right, d::unique_ptr<d::Expression> predicate,
        const std::optional<NativeJoinIndexes> &indexes) {
    require(indexes.has_value(),"native dependent Join requires its complete owning indexes");
    const auto left_bindings=left->GetColumnBindings();
    d::CorrelatedColumns correlations;
    d::ExpressionIterator::VisitExpressionMutable<d::BoundColumnRefExpression>(predicate,
        [&](auto &reference, auto &) {
            if(std::find(left_bindings.begin(),left_bindings.end(),reference.Binding())==left_bindings.end())return;
            require(reference.Depth()==0,"native local subquery received an already correlated input reference");
            reference.DepthMutable()=1;
            if(std::none_of(correlations.begin(),correlations.end(),[&](const auto &column) {
                    return column.binding==reference.Binding(); }))
                correlations.AddColumnToBack(d::CorrelatedColumnInfo(reference));
        });
    d::ColumnBinding payload;
    if(type==d::JoinType::SINGLE) {
        auto filter=d::make_uniq<d::LogicalFilter>(std::move(predicate));
        filter->children.push_back(std::move(right));right=std::move(filter);
    } else {
        require(indexes.has_value(),"native Boolean ANY requires owning payload and mark indexes");
        d::vector<d::unique_ptr<d::Expression>> values;values.push_back(std::move(predicate));
        auto project=d::make_uniq<d::LogicalProjection>(indexes->payload,std::move(values));
        project->children.push_back(std::move(right));right=std::move(project);
        payload=d::ColumnBinding(indexes->payload,d::ProjectionIndex(0));
    }
    if(correlations.empty() && !right->HasVolatileExpressions()) {
        auto join=d::make_uniq<d::LogicalComparisonJoin>(type);
        auto truth=d::make_uniq<d::BoundConstantExpression>(d::Value::BOOLEAN(true));
        if(type==d::JoinType::MARK) {
            join->mark_index=indexes->mark;join->convert_mark_to_semi=false;
            join->conditions.emplace_back(std::move(truth),
                d::make_uniq<d::BoundColumnRefExpression>(d::LogicalType::BOOLEAN,payload),d::ExpressionType::COMPARE_EQUAL);
        } else join->conditions.emplace_back(std::move(truth),
            d::make_uniq<d::BoundConstantExpression>(d::Value::BOOLEAN(true)),d::ExpressionType::COMPARE_EQUAL);
        join->children.push_back(std::move(left));join->children.push_back(std::move(right));
        return std::move(join);
    }
    auto join=d::make_uniq<d::LogicalDependentJoin>(type);
    // Native deterministic ANY uses value-domain deduplication. Volatile
    // bodies use the original no-deduplication mode and its private row key.
    const auto can_deduplicate=[](const auto &self,const d::LogicalType &type)->bool {
        if(type.InternalType()==d::PhysicalType::LIST)return false;
        if(type.InternalType()==d::PhysicalType::STRUCT)
            for(const auto &field:d::StructType::GetChildTypes(type))if(!self(self,field.second))return false;
        return true;
    };
    join->perform_delim=!right->HasVolatileExpressions();
    if(type==d::JoinType::SINGLE)
        for(const auto &column:correlations)join->perform_delim &= can_deduplicate(can_deduplicate,column.type);
    if(!join->perform_delim) {
        correlations.AddColumn(d::CorrelatedColumnInfo(
            d::ColumnBinding(indexes->row_identity,d::ProjectionIndex(0)),d::LogicalType::BIGINT,
            d::Identifier("delim_index"),0));
        correlations.SetDelimIndexToZero();
    }
    join->correlated_columns=std::move(correlations);
    join->any_join=type==d::JoinType::MARK;
    join->children.push_back(std::move(left));join->children.push_back(std::move(right));
    if(type==d::JoinType::MARK) {
        join->mark_index=indexes->mark;
        join->condition=d::BoundComparisonExpression::Create(d::ExpressionType::COMPARE_EQUAL,
            d::make_uniq<d::BoundConstantExpression>(d::Value::BOOLEAN(true)),
            d::make_uniq<d::BoundColumnRefExpression>(d::LogicalType::BOOLEAN,payload));
    }
    return std::move(join);
}
static duckdb::unique_ptr<duckdb::LogicalOperator> compile_native_join_impl(
        d::Connection &connection, const j::BaseJoinExec &join,
        d::unique_ptr<d::LogicalOperator> left, d::unique_ptr<d::LogicalOperator> right,
        std::optional<NativeJoinIndexes> indexes, bool require_equi_keys, bool null_aware_anti = false) {
    const auto type = null_aware_anti ? d::JoinType::MARK : native_join_type(join.join_type());
    if (type == d::JoinType::SINGLE)
        require(d::Settings::Get<d::ScalarSubqueryErrorOnMultipleRowsSetting>(*connection.context),
            "LeftSingle requires native scalar_subquery_error_on_multiple_rows; per-operator override is not available");
    if (type == d::JoinType::MARK)
        require(indexes && indexes->mark != indexes->projection, "Native MARK Join requires distinct owning mark/projection indexes");
    require(bool(left) && bool(right), "Native join requires both planned input subtrees");
    require(execution::exchange::ValidateRequirements::validate_node(join), "Native join has unmet physical distribution or ordering requirements");
    validate_input(*join.left(), *left); validate_input(*join.right(), *right);
    const auto left_keys = join.left_keys();
    const auto right_keys = join.right_keys();
    if (require_equi_keys)
        require(!left_keys.empty() && left_keys.size() == right_keys.size(), "Native shuffled join requires paired nonempty equi keys");
    else require(left_keys.empty() && right_keys.empty(), "Native keyless join must not contain equi-key fields");
    auto attributes = join.left()->output();
    const auto right_attributes = join.right()->output();
    std::unordered_set<c::ExprId, c::ExprIdHash> identities;
    for (const auto &attribute : attributes) identities.insert(attribute->expr_id());
    for (const auto &attribute : right_attributes)
        require(!identities.count(attribute->expr_id()), "Native join inputs have ambiguous shared ExprIds; deduplicate relations first");
    attributes.insert(attributes.end(), right_attributes.begin(), right_attributes.end());
    auto bindings = left->GetColumnBindings();
    const auto right_bindings = right->GetColumnBindings();
    for (const auto &l : bindings) for (const auto &r : right_bindings)
        require(l.table_index != r.table_index, "Native join inputs have colliding table indexes");
    bindings.insert(bindings.end(), right_bindings.begin(), right_bindings.end());
    CatalystExpressionCompiler compiler(connection, c::AttributeSeq(attributes));
    d::vector<d::JoinCondition> conditions;
    // A key must only reference its own input domain. Do not let a misplaced
    // reference silently become an arbitrary cross-input native predicate.
    for (size_t i = 0; i < left_keys.size(); ++i) {
        const auto &l = left_keys[i], &r = right_keys[i];
        require(l->resolved() && r->resolved() && l->data_type().EqualsIncludingCollation(r->data_type()) &&
            c::same_type_annotations(l->type_annotations(), r->type_annotations()), "Native join keys require matching resolved native types; rebind or coerce the logical plan");
        require(l->references().subset_of(join.left()->output_set()) && r->references().subset_of(join.right()->output_set()),
            "Native join key references escape their planned input side");
        auto access = c::CurrentAccess::get();
        auto equal = compiler.bind_equality(c::NodeFactory<c::EqualTo>::make(access, l, r));
        auto predicate = rebase(compiler.compile(equal), bindings);
        require(d::BoundComparisonExpression::IsComparison(*predicate), "Native join equality binding lost its comparison role");
        auto &comparison = predicate->Cast<d::BoundFunctionExpression>();
        conditions.emplace_back(std::move(d::BoundComparisonExpression::LeftMutable(comparison)),
            std::move(d::BoundComparisonExpression::RightMutable(comparison)), d::ExpressionType::COMPARE_EQUAL);
    }
    bool direct_membership_mark = false;
    if (join.condition()) {
        const auto condition = *join.condition();
        require(condition->resolved() && condition->data_type() == d::LogicalType::BOOLEAN, "Native join ON condition must be resolved BOOLEAN");
        // Keep ON in the candidate-pair evaluation domain. The context-taking
        // CreateJoin overload extracts single-side filters without a volatility
        // guard; moving this predicate there changes side effects and errors.
        auto predicate = rebase(compiler.compile(completed_native_subqueries(condition)), bindings);
        // The native optimizer can later extract ON again. Its existing
        // expression barrier preserves observable evaluation domains without
        // disabling Task-local optimization or materializing intermediate data.
        // DuckDB's uncorrelated single-column ANY uses a direct comparison
        // MARK. The bound columns prove which input supplies each operand.
        const auto column_on = [](const d::Expression &expression, const auto &input_bindings) {
            if (expression.GetExpressionClass() != d::ExpressionClass::BOUND_COLUMN_REF) return false;
            const auto &reference = expression.Cast<d::BoundColumnRefExpression>();
            return reference.Depth() == 0 &&
                std::find(input_bindings.begin(), input_bindings.end(), reference.Binding()) != input_bindings.end();
        };
        direct_membership_mark = conditions.empty() &&
            c::CurrentAccess::get().cast<const c::NullableMarkJoin>(join.join_type()) &&
            c::CurrentAccess::get().cast<const c::EqualTo>(condition) &&
            d::BoundComparisonExpression::IsComparison(*predicate) &&
            !d::ExpressionBarrier::Required(*predicate);
        if (direct_membership_mark) {
            auto &comparison = predicate->Cast<d::BoundFunctionExpression>();
            auto &lhs = d::BoundComparisonExpression::LeftMutable(comparison);
            auto &rhs = d::BoundComparisonExpression::RightMutable(comparison);
            const auto left_bindings = left->GetColumnBindings();
            if (column_on(*rhs, left_bindings) && column_on(*lhs, right_bindings))
                std::swap(lhs, rhs);
            direct_membership_mark = column_on(*lhs, left_bindings) && column_on(*rhs, right_bindings);
            if (direct_membership_mark)
                conditions.emplace_back(std::move(lhs), std::move(rhs), d::ExpressionType::COMPARE_EQUAL);
        }
        if (!direct_membership_mark) {
            if (d::ExpressionBarrier::Required(*predicate)) predicate = d::ExpressionBarrier::Wrap(std::move(predicate));
            conditions.emplace_back(std::move(predicate));
        }
    }
    d::unique_ptr<d::LogicalOperator> result;
    const bool ordered_mark = type == d::JoinType::MARK && dynamic_cast<const j::SortMergeJoinExec *>(&join);
    const bool dependent=(type==d::JoinType::MARK && !null_aware_anti && !ordered_mark && !direct_membership_mark) ||
        type==d::JoinType::SINGLE;
    if(dependent) {
        d::unique_ptr<d::Expression> predicate;
        if(conditions.empty())predicate=d::make_uniq<d::BoundConstantExpression>(d::Value::BOOLEAN(true));
        else predicate=d::JoinCondition::CreateExpression(std::move(conditions));
        result=native_dependent_join(type,std::move(left),std::move(right),std::move(predicate),indexes);
    } else if (ordered_mark || direct_membership_mark) {
        auto mark = d::make_uniq<d::LogicalComparisonJoin>(type);
        mark->conditions = std::move(conditions);
        mark->children.push_back(std::move(left));
        mark->children.push_back(std::move(right));
        result = std::move(mark);
    } else if (conditions.empty() && type == d::JoinType::INNER)
        result = d::make_uniq<d::LogicalCrossProduct>(std::move(left), std::move(right));
    else result = d::LogicalComparisonJoin::CreateJoin(type, d::JoinRefType::REGULAR,
        std::move(left), std::move(right), std::move(conditions));
    if (type == d::JoinType::MARK) {
        if(!dependent) {
            auto &native_join = result->Cast<d::LogicalComparisonJoin>();
            native_join.mark_index = indexes->mark;
            native_join.convert_mark_to_semi = false;
        }
        result->ResolveOperatorTypes();
        const auto native_bindings = result->GetColumnBindings();
        const auto left_output = join.left()->output();
        d::vector<d::unique_ptr<d::Expression>> projection;
        for (size_t i = 0; i < left_output.size(); ++i)
            projection.push_back(d::make_uniq<d::BoundColumnRefExpression>(left_output[i]->data_type(), native_bindings[i]));
        // MARK is three-valued; existence is TRUE iff there is a match and is
        // FALSE otherwise, including unknown keys/predicates and an empty RHS.
        auto exists = d::make_uniq<d::BoundOperatorExpression>(d::ExpressionType::OPERATOR_COALESCE, d::LogicalType::BOOLEAN);
        exists->GetChildrenMutable().push_back(d::make_uniq<d::BoundColumnRefExpression>(d::LogicalType::BOOLEAN, native_bindings.at(left_output.size())));
        exists->GetChildrenMutable().push_back(d::make_uniq<d::BoundConstantExpression>(d::Value::BOOLEAN(false)));
        if (null_aware_anti) {
            // NOT UNKNOWN is UNKNOWN and the native Filter discards it. Do not
            // coalesce the MARK here: RHS NULL must eliminate unmatched rows.
            auto not_mark = d::make_uniq<d::BoundOperatorExpression>(d::ExpressionType::OPERATOR_NOT, d::LogicalType::BOOLEAN);
            not_mark->GetChildrenMutable().push_back(d::make_uniq<d::BoundColumnRefExpression>(d::LogicalType::BOOLEAN, native_bindings.at(left_output.size())));
            auto filtered = d::make_uniq<d::LogicalFilter>(std::move(not_mark)); filtered->children.push_back(std::move(result)); result = std::move(filtered);
        } else if (c::CurrentAccess::get().cast<const c::NullableMarkJoin>(join.join_type())) {
            projection.push_back(d::make_uniq<d::BoundColumnRefExpression>(d::LogicalType::BOOLEAN,
                native_bindings.at(left_output.size())));
        } else projection.push_back(std::move(exists));
        auto projected = d::make_uniq<d::LogicalProjection>(indexes->projection, std::move(projection));
        projected->children.push_back(std::move(result)); result = std::move(projected);
    }
    result->ResolveOperatorTypes();
    // Native algorithm choice need not retain the source SMJ/SHJ iterator order.
    // Re-establish every declared output ordering with one native Order node.
    const auto ordering = join.output_ordering();
    if (!ordering.empty()) {
        CatalystExpressionCompiler output_compiler(connection, c::AttributeSeq(join.output()));
        const auto output_bindings = result->GetColumnBindings();
        d::vector<d::BoundOrderByNode> orders;
        for (const auto &key : ordering) {
            const auto qualified = key->native_binding() ? key : output_compiler.bind_order(key);
            auto order = output_compiler.compile_order(*qualified);
            order.expression = rebase(std::move(order.expression), output_bindings); orders.push_back(std::move(order));
        }
        auto sorted = d::make_uniq<d::LogicalOrder>(std::move(orders));
        sorted->children.push_back(std::move(result)); result = std::move(sorted);
    }
    result->ResolveOperatorTypes();
    const auto output = join.output();
    require(result->types.size() == output.size(), "Native join result width differs from its physical output");
    for (size_t i = 0; i < output.size(); ++i)
        require(result->types[i].EqualsIncludingCollation(output[i]->data_type()), "Native join result type differs from its physical output");
    return result;
}
duckdb::unique_ptr<duckdb::LogicalOperator> compile_native_shuffled_join(
        d::Connection &connection, const j::ShuffledJoin &join,
        d::unique_ptr<d::LogicalOperator> left, d::unique_ptr<d::LogicalOperator> right,
        std::optional<NativeJoinIndexes> indexes) {
    require(dynamic_cast<const j::SortMergeJoinExec *>(&join) || dynamic_cast<const j::ShuffledHashJoinExec *>(&join),
        "Native shuffled join requires a supported permanent physical node");
    return compile_native_join_impl(connection, join, std::move(left), std::move(right), indexes, true);
}
duckdb::unique_ptr<duckdb::LogicalOperator> compile_native_cartesian_product(
        d::Connection &connection, const j::CartesianProductExec &join,
        d::unique_ptr<d::LogicalOperator> left, d::unique_ptr<d::LogicalOperator> right) {
    return compile_native_join_impl(connection, join, std::move(left), std::move(right), {}, false);
}
duckdb::unique_ptr<duckdb::LogicalOperator> compile_native_broadcast_nested_loop_join(
        d::Connection &connection, const j::BroadcastNestedLoopJoinExec &join,
        d::unique_ptr<d::LogicalOperator> left, d::unique_ptr<d::LogicalOperator> right,
        std::optional<NativeJoinIndexes> indexes) {
    const auto &type = join.join_type();
    if (c::CurrentAccess::get().cast<const c::LeftSingle>(type) && join.build_side() == c::BuildLeft)
        throw std::invalid_argument("BroadcastNestedLoopJoin cannot build left for LeftSingle");
    const bool independent = c::CurrentAccess::get().cast<const c::InnerLike>(type) ||
        (c::CurrentAccess::get().cast<const c::RightOuter>(type) && join.build_side() == c::BuildLeft) ||
        (join.build_side() == c::BuildRight && (c::CurrentAccess::get().cast<const c::LeftOuter>(type) ||
            c::CurrentAccess::get().cast<const c::LeftSemi>(type) || c::CurrentAccess::get().cast<const c::LeftAnti>(type) ||
            c::CurrentAccess::get().cast<const c::LeftSingle>(type) || c::CurrentAccess::get().cast<const c::ExistenceJoin>(type) ||
            c::CurrentAccess::get().cast<const c::NullableMarkJoin>(type)));
    if (!independent) {
        if (join.build_side() == c::BuildRight && (c::CurrentAccess::get().cast<const c::LeftSingle>(type) || c::CurrentAccess::get().cast<const c::ExistenceJoin>(type)))
            throw std::invalid_argument("Native keyless MARK/SINGLE backend is not qualified");
        throw std::invalid_argument("BroadcastNestedLoopJoin requires global build-match coordination or an unsupported source mode");
    }
    return compile_native_join_impl(connection, join, std::move(left), std::move(right), indexes, false);
}
duckdb::unique_ptr<duckdb::LogicalOperator> compile_native_broadcast_hash_join(
        d::Connection &connection, const j::BroadcastHashJoinExec &join,
        d::unique_ptr<d::LogicalOperator> left, d::unique_ptr<d::LogicalOperator> right,
        std::optional<NativeJoinIndexes> indexes) {
    return compile_native_join_impl(connection, join, std::move(left), std::move(right), indexes, true, join.is_null_aware_anti_join());
}
} // namespace lemo
