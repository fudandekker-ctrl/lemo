#include "cspark/native_planning/scan_preparation.hpp"
#include "cspark/duckdb/types.hpp"
#include <duckdb/main/relation/table_function_relation.hpp>
#include <duckdb/planner/binder.hpp>
#include <duckdb/planner/operator/logical_comparison_join.hpp>
#include <duckdb/planner/operator/logical_filter.hpp>
#include <duckdb/planner/expression/bound_columnref_expression.hpp>
#include <duckdb/planner/expression/bound_constant_expression.hpp>
#include <duckdb/optimizer/optimizer.hpp>
#include <duckdb/optimizer/join_filter_pushdown_optimizer.hpp>

namespace cspark {
namespace d = duckdb;
void bind_native_scan_keys(d::Connection &connection, d::Binder &binder,
    d::unique_ptr<d::LogicalOperator> &root, const NativeFragmentSource &source,
    const std::vector<NativeFileInput::KeyDomain> &domains) {
    for (const auto &domain : domains) {
        if (domain.target_column >= source.types.size() || domain.key_column >= domain.schema.size())
            throw std::invalid_argument("scan key binding column outside schema");
        const auto type = decode_duckdb_type(domain.schema[domain.key_column].type);
        if (type != source.types[domain.target_column]) throw std::invalid_argument("scan key binding type differs");
        root->ResolveOperatorTypes();
        if (domain.empty) {
            if (!domain.locations.empty()) throw std::invalid_argument("empty scan key domain has files");
            auto filter=d::make_uniq<d::LogicalFilter>();
            filter->expressions.push_back(d::make_uniq<d::BoundConstantExpression>(d::Value::BOOLEAN(false)));
            filter->children.push_back(std::move(root));root=std::move(filter);continue;
        }
        if (domain.locations.empty()) throw std::invalid_argument("scan key domain lacks files");
        d::vector<d::Value> files;
        for (const auto &path : domain.locations) files.emplace_back(path);
        d::TableFunctionRelation relation(connection.context,"read_parquet",
            {d::Value::LIST(d::LogicalType::VARCHAR,std::move(files))},nullptr,false);
        auto query=relation.GetQueryNode();
        auto child=d::Binder::CreateBinder(*connection.context,&binder);
        auto bound=child->Bind(*query);
        if (bound.types.size()!=domain.schema.size()) throw std::invalid_argument("scan key file schema width differs");
        for (size_t i=0;i<domain.schema.size();++i)
            if (bound.names[i]!=d::Identifier(domain.schema[i].name) || bound.types[i]!=decode_duckdb_type(domain.schema[i].type))
                throw std::invalid_argument("scan key file schema differs");
        const auto left=root->GetColumnBindings(),right=bound.plan->GetColumnBindings();
        auto join=d::make_uniq<d::LogicalComparisonJoin>(d::JoinType::SEMI);
        d::JoinCondition condition(d::make_uniq<d::BoundColumnRefExpression>(type,left.at(domain.target_column)),
            d::make_uniq<d::BoundColumnRefExpression>(type,right.at(domain.key_column)),d::ExpressionType::COMPARE_EQUAL);
        join->conditions.push_back(std::move(condition));
        join->children.push_back(std::move(root));join->children.push_back(std::move(bound.plan));root=std::move(join);
    }
    root->ResolveOperatorTypes();
}
void prepare_native_scan_filters(d::Connection &connection, d::LogicalOperator &root) {
    if (d::Optimizer::OptimizerDisabled(*connection.context, d::OptimizerType::JOIN_FILTER_PUSHDOWN)) return;
    connection.context->RunFunctionInTransaction([&] {
        auto binder=d::Binder::CreateBinder(*connection.context);
        d::Optimizer optimizer(*binder,*connection.context);
        d::JoinFilterPushdownOptimizer filters(optimizer);
        filters.VisitOperator(root);
    });
}
} // namespace cspark
