#pragma once
#include "../native_query_fixture.hpp"
#include "../../src/native_planning/query_internal.hpp"
#include <duckdb/main/client_context.hpp>
#include <duckdb/planner/planner.hpp>
#include <duckdb/planner/operator/logical_get.hpp>
#include <duckdb/parser/statement/select_statement.hpp>
#include <functional>

namespace cspark::test {
inline std::optional<uint64_t> source_row_estimate(duckdb::Connection &connection, uint32_t port,
        bool copy = false) {
    namespace d=duckdb;
    auto statement=d::make_uniq<d::SelectStatement>();
    statement->node=connection.TableFunction(native_source_function(port))->GetQueryNode();
    std::optional<uint64_t> result;
    bool inspected=false;
    connection.context->RunFunctionInTransaction([&] {
        d::Planner planner(*connection.context);planner.CreatePlan(std::move(statement));
        if(copy)planner.plan=planner.plan->Copy(*connection.context);
        std::function<void(d::LogicalOperator &)> visit=[&](d::LogicalOperator &node) {
            if(node.type==d::LogicalOperatorType::LOGICAL_GET) {
                auto &get=node.Cast<d::LogicalGet>();
                const auto stats=get.function.cardinality(*connection.context,get.bind_data.get());
                if(stats && stats->has_estimated_cardinality)result=stats->estimated_cardinality;
                if(stats && stats->has_max_cardinality)throw std::runtime_error("source estimate became an upper-bound proof");
                inspected=true;
            }
            for(auto &child:node.children)visit(*child);
        };
        visit(*planner.plan);
    });
    if(!inspected)throw std::runtime_error("source statistics fixture lost its scan");
    return result;
}
inline void verify_native_source_statistics(const TableCatalog &tables) {
    namespace d=duckdb;
    const auto check=[](bool condition,const char *message){if(!condition)throw std::runtime_error(message);};
    d::DuckDB database(nullptr);d::Connection first(database),second(database),fresh(database);
    const NativeFragmentSource descriptor{1,"row-estimate-contract",{"k"},{d::LogicalType::BIGINT}};
    register_native_fragment_source(first,descriptor);
    check(!source_row_estimate(first,1),"missing source statistics became zero/one known row");
    register_native_fragment_source(first,descriptor,7);
    register_native_fragment_source(second,descriptor,42);
    check(source_row_estimate(first,1)==7 && source_row_estimate(second,1)==42,
        "source row estimates leaked between connections");
    check(source_row_estimate(first,1,true)==7,"same-context native serialization lost source row estimate");
    register_native_fragment_source(fresh,descriptor);
    check(!source_row_estimate(fresh,1,true),"schema-only fragment registration imported another connection's statistics");
    register_native_fragment_source(first,descriptor);
    check(source_row_estimate(first,1)==7,"schema re-registration discarded a known estimate");
    bool rejected=false;
    try{register_native_fragment_source(first,descriptor,8);}catch(const std::exception &){rejected=true;}
    check(rejected && source_row_estimate(first,1)==7,"conflicting source estimate changed registered planning input");
    register_native_fragment_source(fresh,descriptor,0);
    check(source_row_estimate(fresh,1).has_value() && *source_row_estimate(fresh,1)==0,
        "known zero source estimate was confused with unknown");
    for(int mode=0;mode<3;++mode) {
        d::DuckDB db(nullptr);d::Connection connection(db);
        auto fixed=tables;auto &table=fixed.at("l");
        if(mode) {
            table.statistics=TableStatistics{};
            table.statistics->rows=mode==1?999:7;
            table.statistics->rows_known=mode==2;
            table.statistics->data_bytes_known=false;
        } else table.statistics.reset();
        auto query=scan_query_fixture("l",table);
        const auto sources=native_query_detail::bind_sources(connection,query,fixed);
        const auto estimate=source_row_estimate(connection,sources.front().port);
        check(mode==2?estimate==7:!estimate,"fixed-source rows_known handoff is incorrect");
    }
    {
        d::DuckDB db(nullptr);d::Connection connection(db);
        auto fixed=tables;auto &table=fixed.at("l");
        table.files.clear();table.empty_source=true;table.statistics=TableStatistics{};table.statistics->rows=1;
        const auto query=scan_query_fixture("l",table);
        bool invalid=false;
        try{(void)native_query_detail::bind_sources(connection,query,fixed);}catch(const std::exception &){invalid=true;}
        check(invalid,"empty source accepted contradictory row statistics");
    }
}
} // namespace cspark::test
