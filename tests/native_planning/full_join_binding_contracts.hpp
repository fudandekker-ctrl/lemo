#pragma once
#include "../../src/native_planning/physical_builder.hpp"
#include <duckdb/planner/expression/bound_columnref_expression.hpp>
#include <duckdb/planner/expression/bound_comparison_expression.hpp>
#include <duckdb/planner/expression/bound_conjunction_expression.hpp>
#include <duckdb/planner/expression_iterator.hpp>
#include <duckdb/planner/logical_operator_visitor.hpp>
#include <duckdb/planner/operator/logical_any_join.hpp>
#include <duckdb/planner/operator/logical_comparison_join.hpp>
#include <duckdb/planner/operator/logical_projection.hpp>

namespace cspark::test {
inline void verify_full_join_binding_overlap() {
    namespace d=duckdb;
    const auto check=[](bool value,const char *message) {if(!value)throw std::runtime_error(message);};
    const auto column=[](d::ColumnBinding binding) {
        return d::make_uniq<d::BoundColumnRefExpression>(d::LogicalType::BIGINT,binding);
    };
    // New proxy IDs may equal old source IDs. Exercise both source orders and
    // a chain, a swap cycle, and a non-overlapping translation.
    for(bool reverse:{false,true}) for(unsigned shape=0;shape<3;++shape) for(bool any:{false,true}) {
        const d::ColumnBinding a(d::TableIndex(reverse?2:1),d::ProjectionIndex(0));
        const d::ColumnBinding b(d::TableIndex(reverse?1:2),d::ProjectionIndex(0));
        const d::ColumnBinding c(d::TableIndex(3),d::ProjectionIndex(1));
        const d::ColumnBinding e(d::TableIndex(4),d::ProjectionIndex(0));
        const auto target_a=shape==2?c:b;
        const auto target_b=shape==1?a:(shape==2?e:c);
        const d::column_binding_map_t<d::ColumnBinding> mappings{{a,target_a},{b,target_b}};
        d::unique_ptr<d::LogicalOperator> join;
        if(any) {
            auto node=d::make_uniq<d::LogicalAnyJoin>(d::JoinType::OUTER);
            node->condition=d::make_uniq<d::BoundConjunctionExpression>(d::ExpressionType::CONJUNCTION_OR,
                d::BoundComparisonExpression::Create(d::ExpressionType::COMPARE_LESSTHAN,column(a),column(b)),
                d::BoundComparisonExpression::Create(d::ExpressionType::COMPARE_GREATERTHAN,column(a),column(b)));
            join=std::move(node);
        } else {
            auto node=d::make_uniq<d::LogicalComparisonJoin>(d::JoinType::OUTER);
            node->conditions.emplace_back(column(a),column(b),d::ExpressionType::COMPARE_LESSTHAN);
            join=std::move(node);
        }
        for(const auto binding:{a,b}) {
            d::vector<d::unique_ptr<d::Expression>> fields;fields.push_back(column(binding));
            join->children.push_back(d::make_uniq<d::LogicalProjection>(d::TableIndex(10),std::move(fields)));
        }
        native_physical::remap_expression_bindings_once(*join,mappings);
        std::vector<d::ColumnBinding> actual;
        d::LogicalOperatorVisitor::EnumerateExpressions(*join,[&](const d::unique_ptr<d::Expression> *expression) {
            d::ExpressionIterator::VisitExpressionClass(**expression,d::ExpressionClass::BOUND_COLUMN_REF,
                [&](const d::Expression &value) {
                    check(value.GetReturnType()==d::LogicalType::BIGINT,"Join remapping changed native type");
                    actual.push_back(value.Cast<d::BoundColumnRefExpression>().Binding());
                });
        });
        std::vector<d::ColumnBinding> expected{target_a,target_b};
        if(any){expected.push_back(target_a);expected.push_back(target_b);}
        check(actual==expected,"Full Join binding overlap cascaded into another input namespace");
        for(size_t side=0;side<2;++side) {
            const auto &child=join->children[side]->Cast<d::LogicalProjection>();
            check(child.expressions.front()->Cast<d::BoundColumnRefExpression>().Binding()==(side?b:a),
                "Join remapping rewrote an already-bound child plan");
        }
    }
}
}
