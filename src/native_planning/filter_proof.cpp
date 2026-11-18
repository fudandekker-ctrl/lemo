#include "cspark/native_planning/filter_proof.hpp"
#include <duckdb/planner/expression_iterator.hpp>
#include <duckdb/planner/operator/logical_comparison_join.hpp>
#include <duckdb/planner/expression/bound_comparison_expression.hpp>
#include <algorithm>
#include "cspark/common/log_record.hpp"

namespace cspark {
namespace d=duckdb;
bool native_scan_filter_has_predicate(NativePlanningSession &session,const physical::PhysicalNode &node,
    const NativeQuery &query) {
    // Optimizer-derived ranges (including Join propagation) are not evidence
    // that a dimension was reduced. Corroborate the source occurrence against
    // the original owned Query; table names/aliases are never policy inputs.
    if(node.kind()!=physical::PhysicalNodeKind::Source)return false;
    const auto source=dynamic_cast<const physical::SourceNode &>(node).parameters().source;
    const auto &bindings=session.source_bindings();
    const auto binding=std::find_if(bindings.begin(),bindings.end(),
        [&](const auto &value){return value.source==source;});
    if(binding==bindings.end())return false;
    size_t occurrences=0;
    bool filtered=false;
    for(const auto &block:query.native_blocks)for(size_t index=0;index<block.inputs.size();++index) {
        const auto &input=block.inputs[index];
        if(input.query || input.source!=binding->proxy.port)continue;
        if(++occurrences>1)return false;
        const auto predicate=[&](const auto &self,const Expression &expr)->bool {
            if(!expr)return false;
            if(expr->kind==ExpressionKind::And || expr->kind==ExpressionKind::Or) {
                bool found=false,all=true;
                for(const auto &child:expr->children) {
                    const bool effective=self(self,child);found|=effective;all&=effective;
                }
                return expr->kind==ExpressionKind::And?found:found && all;
            }
            if(expr->kind!=ExpressionKind::Compare || expr->children.size()!=2)return false;
            const auto reference=[&](const auto &value) {
                return value && value->kind==ExpressionKind::Column && value->relation_id==index+1;
            };
            const auto constant=[](const auto &self,const auto &value)->bool {
                if(!value)return false;
                // PG keeps typed literals as CAST(literal AS type). The cast is
                // still independent of every source column; execution retains
                // responsibility for its value and any conversion error.
                if(value->kind==ExpressionKind::Cast)
                    return value->children.size()==1 && self(self,value->children.front());
                switch(value->kind) {
                case ExpressionKind::Integer: case ExpressionKind::DecimalLiteral:
                case ExpressionKind::DateLiteral: case ExpressionKind::TextLiteral:
                case ExpressionKind::DoubleLiteral: case ExpressionKind::BooleanLiteral:return true;
                default:return false;
                }
            };
            const auto &left=expr->children[0], &right=expr->children[1];
            return (reference(left) && constant(constant,right)) ||
                (constant(constant,left) && reference(right));
        };
        filtered=predicate(predicate,block.filter);
    }
    return filtered;
}
bool native_scan_filter_path_proven(NativePlanningSession &session,const physical::PhysicalNode &node,physical::ValueId) {
    std::string reason;
    const auto safe_expression=[&](const auto &self,const d::Expression &expression)->bool {
        // Use the engine's evaluation contract for residual expressions.
        // Field lineage is independently proved by the owned plan; accepting
        // a pure residual does not turn a computed key into a direct column.
        if(expression.CanThrow() || expression.IsVolatile() || !expression.IsConsistent()) {
            reason="unsafe expression flags: throw="+std::to_string(expression.CanThrow())+
                " volatile="+std::to_string(expression.IsVolatile())+" inconsistent="+std::to_string(!expression.IsConsistent());return false;
        }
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
            if(join.join_type!=d::JoinType::INNER && join.join_type!=d::JoinType::LEFT && join.join_type!=d::JoinType::RIGHT)return false;
            for(const auto &condition:join.conditions)
                if(!condition.IsComparison() ||
                    !safe_expression(safe_expression,condition.GetLHS()) || !safe_expression(safe_expression,condition.GetRHS()))return false;
            break;
        }
        default:reason="evaluation barrier: "+op.GetName();return false;
        }
        for(const auto &expression:op.expressions)if(!safe_expression(safe_expression,*expression))return false;
        for(auto &child:op.children)if(!self(self,*child))return false;
        return true;
    };
    if(node.description().regions.empty())return false;
    for(const auto &ref:node.description().regions) {
        auto plan=session.copy_region(ref);
        if(!plan.root || !inspect(inspect,*plan.root)) {
            capture_log([&] {LogRecord record("master","runtime_filter","DEBUG","runtime_filter_path_rejected");
                record.field("node",node.id().value).field("reason",reason);emit_log(std::clog,std::move(record));});
            return false;
        }
    }
    return true;
}
} // namespace cspark
