#include "cspark/native_planning/filter_proof.hpp"
#include <duckdb/planner/expression_iterator.hpp>
#include <duckdb/planner/operator/logical_comparison_join.hpp>
#include <duckdb/planner/expression/bound_comparison_expression.hpp>

namespace cspark {
namespace d=duckdb;
bool native_scan_filter_path_proven(NativePlanningSession &session,const physical::PhysicalNode &node,physical::ValueId) {
    const auto safe_expression=[&](const auto &self,const d::Expression &expression)->bool {
        const auto kind=expression.GetExpressionClass();
        if(kind==d::ExpressionClass::BOUND_COLUMN_REF || kind==d::ExpressionClass::BOUND_CONSTANT)return true;
        if(!d::BoundComparisonExpression::IsComparison(expression) && kind!=d::ExpressionClass::BOUND_CONJUNCTION)return false;
        const auto &type=expression.GetReturnType();
        if(type!=d::LogicalType::BOOLEAN)return false;
        bool safe=true;d::ExpressionIterator::EnumerateChildren(expression,[&](const auto &child){safe=safe && self(self,child);});
        return safe;
    };
    const auto inspect=[&](const auto &self,d::LogicalOperator &op)->bool {
        switch(op.type) {
        case d::LogicalOperatorType::LOGICAL_GET:return op.children.empty();
        case d::LogicalOperatorType::LOGICAL_PROJECTION:
        case d::LogicalOperatorType::LOGICAL_FILTER:break;
        case d::LogicalOperatorType::LOGICAL_COMPARISON_JOIN: {
            const auto &join=op.Cast<d::LogicalComparisonJoin>();
            if(join.join_type!=d::JoinType::INNER)return false;
            for(const auto &condition:join.conditions)
                if(!condition.IsComparison() || condition.GetComparisonType()!=d::ExpressionType::COMPARE_EQUAL ||
                    !safe_expression(safe_expression,condition.GetLHS()) || !safe_expression(safe_expression,condition.GetRHS()))return false;
            break;
        }
        default:return false;
        }
        for(const auto &expression:op.expressions)if(!safe_expression(safe_expression,*expression))return false;
        for(auto &child:op.children)if(!self(self,*child))return false;
        return true;
    };
    if(node.description().regions.empty())return false;
    for(const auto &ref:node.description().regions) {
        auto plan=session.copy_region(ref);
        if(!plan.root || !inspect(inspect,*plan.root))return false;
    }
    return true;
}
} // namespace cspark
