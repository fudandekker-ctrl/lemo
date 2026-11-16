#pragma once
#include "../../src/native_planning/query_internal.hpp"
#include "cspark/native_planning/optimizer.hpp"
#include <duckdb/main/config.hpp>
#include <duckdb/planner/planner.hpp>
#include <duckdb/planner/operator/logical_get.hpp>
#include <duckdb/planner/operator/logical_filter.hpp>
#include <duckdb/planner/operator/logical_comparison_join.hpp>
#include <duckdb/parser/statement/select_statement.hpp>
#include <fstream>
#include <iostream>
#include <iomanip>
#include <functional>
#include <cstdlib>

namespace cspark::test {
inline void audit_native_optimizer_inputs(const std::filesystem::path &manifest) {
    namespace d = duckdb;
    std::ifstream input(manifest);
    std::filesystem::path dataset;
    std::map<std::string,uint64_t> rows;
    std::vector<std::pair<std::string,std::filesystem::path>> queries;
    std::string kind, name, value;
    while (input >> kind) {
        if (kind == "dataset") { input >> std::quoted(value); dataset=value; }
        else if (kind == "source") { uint64_t count; input >> std::quoted(name) >> count; rows.emplace(name,count); }
        else if (kind == "query") { input >> std::quoted(name) >> std::quoted(value); queries.emplace_back(name,value); }
        else throw std::runtime_error("unknown optimizer audit manifest field");
        if (!input) throw std::runtime_error("invalid optimizer audit manifest");
    }
    if (dataset.empty() || queries.empty()) throw std::runtime_error("empty optimizer audit manifest");
    for (const auto &query_input : queries) for (bool known_rows : {false,true}) {
        const auto query=read_native_query(query_input.second);
        if (!query.relational) throw std::runtime_error("optimizer audit requires source descriptors");
        TableCatalog tables;
        for (const auto &relation : query.relational->relations) {
            auto table=relation.definition;
            table.files={dataset/(relation.table+".parquet")};
            table.statistics.reset();
            if(known_rows) {
                table.statistics=TableStatistics{};
                table.statistics->rows=rows.at(relation.table);
                table.statistics->data_bytes_known=false;
            }
            tables.emplace(relation.table,std::move(table));
        }
        d::DBConfig config;
        apply_native_optimizer_options(config,{});
        d::DuckDB db(nullptr,&config); d::Connection connection(db);
        native_query_detail::register_public_sum_result(connection);
        const auto sources=native_query_detail::bind_sources(connection,query,tables);
        std::map<std::string,std::string> identities;
        for (const auto &source:sources) identities.emplace(native_source_function(source.port),source.identity);
        const auto path=manifest.parent_path()/(query_input.first+(known_rows?"-rows.txt":"-unknown.txt"));
        if (std::filesystem::exists(path)) throw std::runtime_error("optimizer audit output already exists");
        std::ofstream out(path);
        auto statement=d::make_uniq<d::SelectStatement>();
        statement->node=native_query_detail::build_query(connection,query);
        connection.context->RunFunctionInTransaction([&] {
            d::Planner planner(*connection.context); planner.CreatePlan(std::move(statement));
            std::function<void(d::LogicalOperator &)> inject=[&](d::LogicalOperator &node) {
                if (node.type==d::LogicalOperatorType::LOGICAL_GET) {
                    auto &get=node.Cast<d::LogicalGet>();
                    const auto id=identities.find(get.function.GetName().GetIdentifierName());
                    if (id!=identities.end()) {
                        out<<"SOURCE "<<id->second<<" source_estimate="<<get.EstimateSourceCardinality(*connection.context)
                           <<" actual_rows="<<rows.at(id->second)<<'\n';
                    }
                }
                for(auto &child:node.children)inject(*child);
            };
            inject(*planner.plan);
            out<<"BEFORE\n"<<planner.plan->ToString()<<"\n";
            planner.Optimize();
            out<<"AFTER\n"<<planner.plan->ToString()<<"\n";
            std::function<void(d::LogicalOperator &,std::string)> typed=[&](d::LogicalOperator &node,std::string path) {
                out<<"NODE "<<path<<" "<<node.GetName()<<" TYPES";
                for(const auto &type:node.types)out<<" ["<<type.ToString()<<"]";
                out<<'\n';
                d::LogicalOperatorVisitor::EnumerateExpressions(node,[&](d::unique_ptr<d::Expression> *expression) {
                    out<<" EXPR "<<(*expression)->ToString()<<" TYPE "<<(*expression)->GetReturnType().ToString()<<'\n';
                });
                for(size_t i=0;i<node.children.size();++i)typed(*node.children[i],path+"/"+std::to_string(i));
            };
            typed(*planner.plan,"root");
            std::function<std::string(d::LogicalOperator &)> inspect=[&](d::LogicalOperator &node) {
                std::vector<std::string> children;
                for(auto &child:node.children)children.push_back(inspect(*child));
                if(node.type==d::LogicalOperatorType::LOGICAL_GET) {
                    const auto &get=node.Cast<d::LogicalGet>();
                    const auto id=identities.find(get.function.GetName().GetIdentifierName());
                    return id==identities.end()?get.function.GetName().GetIdentifierName():id->second;
                }
                if(node.type==d::LogicalOperatorType::LOGICAL_FILTER) {
                    out<<"FILTER ON "<<children.at(0)<<'\n';
                    for(const auto &expression:node.expressions)out<<"  "<<expression->ToString()<<'\n';
                }
                if(node.type==d::LogicalOperatorType::LOGICAL_COMPARISON_JOIN) {
                    auto &join=node.Cast<d::LogicalComparisonJoin>();
                    out<<"JOIN "<<static_cast<int>(join.join_type)<<" LEFT "<<children.at(0)<<" RIGHT "<<children.at(1)<<'\n';
                    for(const auto &condition:join.conditions)
                        if(condition.IsComparison())out<<"  "<<condition.GetLHS().ToString()<<' '<<d::ExpressionTypeToString(condition.GetComparisonType())<<' '<<condition.GetRHS().ToString()<<'\n';
                }
                std::string result;
                for(const auto &child:children){if(!result.empty())result+='+';result+=child;}
                return result;
            };
            inspect(*planner.plan);
        });
        out<<"HANDOFF "<<(known_rows?"TableDefinition.rows_known":"unknown")<<'\n';
        if(!out)throw std::runtime_error("optimizer audit output write failed");
        std::cout<<"PASS optimizer input diagnostic "<<path<<std::endl;
    }
}
} // namespace cspark::test
