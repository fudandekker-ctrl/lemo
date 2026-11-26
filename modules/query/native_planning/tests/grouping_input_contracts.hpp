#include "../../../../tests/expression_builders.hpp"
#pragma once
#include "../../../../tests/native_query_fixture.hpp"
#include "lemo/cli/query_planning.hpp"
#include <duckdb/planner/operator/logical_comparison_join.hpp>
#include <duckdb/planner/expression/bound_function_expression.hpp>
#include <duckdb/planner/expression_iterator.hpp>
#include <duckdb/planner/logical_operator_visitor.hpp>
#include <duckdb/function/scalar/compressed_materialization_utils.hpp>
#include <algorithm>
#include <functional>
#include <stdexcept>

namespace lemo::test {
inline void verify_grouping_input_contracts(const TableCatalog &tables) {
    namespace p = physical;
    const auto check = [](bool valid, const char *message) {
        if (!valid) throw std::runtime_error(message);
    };
    const auto text = [](const std::string &value) -> Expression {
        BoundExpression expression{ExpressionKind::TextLiteral,{TypeKind::Varchar},false};
        expression.name=value;
        return std::make_shared<const BoundExpression>(std::move(expression));
    };
    const auto exercise = [&](NativeQuery query, bool string_keys) {
        PhysicalBuildOptions conservative;
        conservative.optimizer.rules[NativeOptimizerRule::InClause]=true;
        conservative.optimizer.rules[NativeOptimizerRule::DistributedGroupingSets]=false;
        auto build=build_native_physical_query(query,tables,conservative);
        bool mark=false,chunk=false,compressed=false;
        auto logical=build.session->copy_logical_plan();
        std::function<void(duckdb::LogicalOperator &)> inspect=[&](duckdb::LogicalOperator &node) {
            if (node.type==duckdb::LogicalOperatorType::LOGICAL_COMPARISON_JOIN)
                mark=mark || node.Cast<duckdb::LogicalComparisonJoin>().join_type==duckdb::JoinType::MARK;
            chunk=chunk || node.type==duckdb::LogicalOperatorType::LOGICAL_CHUNK_GET;
            duckdb::LogicalOperatorVisitor::EnumerateExpressions(node,[&](duckdb::unique_ptr<duckdb::Expression> *expression) {
                duckdb::ExpressionIterator::EnumerateExpression(*expression,[&](duckdb::Expression &value) {
                    if (value.GetExpressionClass()==duckdb::ExpressionClass::BOUND_FUNCTION &&
                        value.GetReturnType().id()==duckdb::LogicalTypeId::UHUGEINT)
                        compressed=compressed || duckdb::CMUtils::GetExpressionType(value.Cast<duckdb::BoundFunctionExpression>())==duckdb::CMExpressionType::COMPRESS;
                });
            });
            for (auto &child:node.children) inspect(*child);
        };
        inspect(*logical.root);
        if (!string_keys) check(mark&&chunk,"long IN fixture did not retain native MARK/CHUNK_GET semantics");
        else check(compressed,"channel fixture did not retain native UHUGEINT compression");
        bool grouped=false,closed=false,cascade=false;
        for (const auto &entry:build.plan.plan().nodes()) {
            for(const auto &output:entry.second->outputs())for(const auto &column:output.columns)
                cascade |= column.role==p::ValueRole::AggregateState;
            if (entry.second->kind()==p::PhysicalNodeKind::SingleRegion) {
                const auto &spec=dynamic_cast<const p::SingleRegionNode &>(*entry.second).parameters();
                closed=closed || std::find(spec.semantic_families.begin(),spec.semantic_families.end(),
                    "grouping_sets_input")!=spec.semantic_families.end();
            }
            if (entry.second->kind()!=p::PhysicalNodeKind::GroupingSetsAggregate) continue;
            grouped=true;
            const auto &node=dynamic_cast<const p::GroupingSetsAggregateNode &>(*entry.second);
            check(node.inputs().size()==1,"grouping input did not retain one complete business domain");
            const auto &input=node.inputs()[0];
            for (const auto &key:node.parameters().aggregate.groups)
                check(key.output==input.producer && key.ordinal<input.columns.size() &&
                    input.columns[key.ordinal].value==key.value,"grouping key lost exact business input identity");
            if (string_keys) {
                check(node.parameters().aggregate.groups.size()==2,"ROLLUP lost channel/key groups");
                const auto &key=node.parameters().aggregate.groups[0];
                check(input.columns[key.ordinal].type==duckdb::LogicalType::VARCHAR,
                    "private compressed channel escaped as a grouping input type");
            }
        }
        check((grouped && (string_keys || closed)) || cascade,"grouping has neither an explicit kernel nor a typed state cascade");
        auto prepared=p::prepare_physical_plan(std::move(build.plan));
        auto partitions=p::lower_physical_partitions(prepared);
        bool checked=false;
        p::lower_physical_stages(prepared,partitions,[&](const p::FragmentRequest &request) {
            const auto reject=[&](const p::FragmentRequest &forged) {
                bool rejected=false;
                try { (void)encode_native_region(*build.session,forged); }
                catch (const std::invalid_argument &) { rejected=true; }
                check(rejected,"grouping boundary accepted changed computation or slot identity");
            };
            if(cascade && !request.node.regions.empty() && std::any_of(request.node.outputs.front().columns.begin(),
                    request.node.outputs.front().columns.end(),[](const auto &column){return column.role==p::ValueRole::AggregateState;})) {
                auto forged=request;forged.selected_node.reset();reject(forged);checked=true;
            }
            if (request.kind==p::PhysicalNodeKind::SingleRegion) {
                const auto &node=dynamic_cast<const p::SingleRegionNode &>(*request.selected_node);
                if (std::find(node.parameters().semantic_families.begin(),node.parameters().semantic_families.end(),
                        "grouping_sets_input")!=node.parameters().semantic_families.end()) {
                    auto forged=request; auto spec=node.parameters(); spec.closure_reason+=" forged";
                    forged.selected_node=std::make_shared<p::SingleRegionNode>(node.description(),std::move(spec));
                    reject(forged); checked=true;
                }
            }
            if (request.kind==p::PhysicalNodeKind::GroupingSetsAggregate) {
                auto forged=request; forged.inputs[0].columns[0].value=p::ValueId(999999); reject(forged);
                forged=request; forged.grouping_sets->aggregate.groups[0].ordinal=999999; reject(forged);
                forged=request; forged.grouping_sets->aggregate.groups[0].output.node=p::NodeId(999999); reject(forged);
            }
            return encode_native_region(*build.session,request);
        });
        check(checked || string_keys,"closed grouping snapshot mutation was not exercised");
    };
    {
        auto query=join_query_fixture(tables,"l","r");
        std::vector<Expression> members{query_column(query,1,"k")};
        for (int64_t i=1;i<=10;++i) members.push_back(integer_expression(i*i+1));
        members.push_back(null_expression({TypeKind::BigInt}));
        query.native_blocks[0].filter=scalar_expression("in",std::move(members));
        query_outputs(query,{{"k",query_column(query,1,"k")},{"v",query_column(query,2,"v")}});
        const auto schema=query.native_blocks[0].output_schema;
        NativeQueryBlock outer; outer.inputs={{0,1,"j",schema}};
        outer.joins={{1,0,0,NativeJoinKind::Inner,{}}}; outer.join_root=1;
        const auto key=bind_column(1,"j",schema,"k");
        outer.aggregation=true; outer.groups={key}; outer.grouping_sets={{0},{}};
        outer.aggregates={{"sum",{TypeKind::Double},{cast_expression(bind_column(1,"j",schema,"v"),{TypeKind::Double})}}};
        outer.projections={{"k",key},{"total",aggregate_reference({TypeKind::Double},1)}};
        outer.output_schema={{1,"k",key->type,true},{2,"total",{TypeKind::Double},true}};
        query.native_blocks.push_back(outer); query.native_root=2;
        exercise(std::move(query),false);
    }
    for (unsigned branches:{2u,3u}) {
        auto query=scan_query_fixture("l",tables.at("l"));
        query.native_blocks.clear();
        for (unsigned i=0;i<branches;++i) {
            auto branch=scan_query_fixture("l",tables.at("l"));
            query_outputs(branch,{{"channel",text(i==0?"store_chan01":i==1?"catalog_ch02":"website_ch03")},
                {"k",query_column(branch,1,"k")},{"v",cast_expression(query_column(branch,1,"v"),{TypeKind::Double})}});
            query.native_blocks.push_back(branch.native_blocks[0]);
        }
        const auto schema=query.native_blocks[0].output_schema;
        uint32_t producer=1;
        for (unsigned i=2;i<=branches;++i) {
            NativeQueryBlock operation; operation.kind=NativeQueryKind::UnionAll;
            operation.left=producer; operation.right=i; operation.output_schema=schema;
            query.native_blocks.push_back(operation); producer=query.native_blocks.size();
        }
        NativeQueryBlock outer; outer.inputs={{0,producer,"u",schema}};
        outer.joins={{1,0,0,NativeJoinKind::Inner,{}}}; outer.join_root=1;
        const auto channel=bind_column(1,"u",schema,"channel"),key=bind_column(1,"u",schema,"k");
        outer.aggregation=true; outer.groups={channel,key}; outer.grouping_sets={{0,1},{0},{}};
        outer.aggregates={{"sum",{TypeKind::Double},{bind_column(1,"u",schema,"v")}}};
        outer.projections={{"channel",channel},{"k",key},{"total",aggregate_reference({TypeKind::Double},1)}};
        outer.output_schema={{1,"channel",{TypeKind::Varchar},true},{2,"k",key->type,true},{3,"total",{TypeKind::Double},true}};
        query.native_blocks.push_back(outer); query.native_root=query.native_blocks.size();
        exercise(std::move(query),true);
    }
}
} // namespace lemo::test
