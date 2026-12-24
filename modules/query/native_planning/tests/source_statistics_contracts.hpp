#include "duckdb.hpp"
#include "../../../../tests/native_fragment_binding_fixture.hpp"
#pragma once
#include "../../../../tests/native_query_fixture.hpp"
#include "../src/query/query_internal.hpp"
#include <duckdb/main/client_context.hpp>
#include <duckdb/planner/planner.hpp>
#include <duckdb/planner/operator/logical_get.hpp>
#include <duckdb/parser/statement/select_statement.hpp>
#include <functional>
#include <duckdb/parser/parser.hpp>
#include <duckdb/storage/statistics/numeric_stats.hpp>
#include <duckdb/storage/statistics/base_statistics.hpp>

namespace lemo::test {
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
inline std::optional<std::pair<duckdb::Value,duckdb::Value>> source_column_range(
        duckdb::Connection &connection, uint32_t port, uint32_t column = 0, bool copy = false) {
    namespace d = duckdb;
    auto statement = d::make_uniq<d::SelectStatement>();
    statement->node = connection.TableFunction(native_source_function(port))->GetQueryNode();
    std::optional<std::pair<d::Value,d::Value>> result;
    connection.context->RunFunctionInTransaction([&] {
        d::Planner planner(*connection.context); planner.CreatePlan(std::move(statement));
        if (copy) planner.plan = planner.plan->Copy(*connection.context);
        const auto visit = [&](const auto &self, d::LogicalOperator &node) -> void {
            if (node.type == d::LogicalOperatorType::LOGICAL_GET) {
                auto &get = node.Cast<d::LogicalGet>();
                const auto stats = get.function.statistics(*connection.context,get.bind_data.get(),column);
                if (stats && d::NumericStats::HasMinMax(*stats)) {
                    if (!stats->CanHaveNull()) throw std::runtime_error("source range invented NOT NULL evidence");
                    result = std::make_pair(d::NumericStats::Min(*stats),d::NumericStats::Max(*stats));
                }
            }
            for (auto &child : node.children) self(self,*child);
        };
        visit(visit,*planner.plan);
    });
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
    {
        NativeSourceRanges bounds{{0,{d::Value::BIGINT(0),d::Value::BIGINT(22)}}};
        register_native_fragment_source(first,descriptor,{},bounds);
        check(!source_column_range(first,1,1),"unregistered physical column acquired bounds");
        check(source_column_range(first,1,0,true) == bounds.at(0),"same-context copy lost typed source bounds");
        check(!source_column_range(second,1),"column ranges leaked between connections");
        register_native_fragment_source(first,descriptor);
        check(source_column_range(first,1) == bounds.at(0),"schema-only registration discarded compile-time bounds");
        const NativeFragmentSource right{2,"range-pruning-right",{"k"},{d::LogicalType::BIGINT}};
        register_native_fragment_source(first,right,{},bounds);
        d::Parser parser(*first.context);
        parser.ParseQuery("SELECT a.k FROM " + native_source_function(1) + "() a JOIN " +
            native_source_function(2) + "() b ON a.k=b.k+1000 AND "
            "a.k::DECIMAL(38,2)*999999999999999999999999999999999999.99>b.k");
        const auto pruned = lemo::test::bind_fragment(first,std::move(parser.statements[0]));
        check(pruned.root->type == d::LogicalOperatorType::LOGICAL_EMPTY_RESULT,
            "native column bounds did not let DuckDB prune an impossible Join before overflow");
        bounds.at(0).second = d::Value::BIGINT(23);
        bool conflict = false;
        try { register_native_fragment_source(first,descriptor,{},bounds); } catch (const std::exception &) { conflict = true; }
        check(conflict && source_column_range(first,1)->second == d::Value::BIGINT(22),"range conflict changed planning input");
    }
    for (int mode = 0; mode < 12; ++mode) {
        d::DuckDB db(nullptr); d::Connection connection(db);
        auto fixed = tables; auto &table = fixed.at("l");
        table.statistics = TableStatistics{};
        const auto &field = table.schema.front();
        ColumnStatistics column; column.type = field.type; column.minimum = 0; column.maximum = 22;
        column.range_evidence = {StatisticsOrigin::ParquetFooter,StatisticsUnavailable::None};
        if (mode == 1) column.range_evidence.unavailable = StatisticsUnavailable::IncompleteMetadata;
        if (mode == 2) column.range_evidence.origin = StatisticsOrigin::Unknown;
        if (mode == 3) column.range_exact = false;
        if (mode == 4) column.maximum.reset();
        if (mode == 5) column.minimum = 23;
        if (mode == 6) column.type = {LogicalTypeId::Varchar};
        if (mode == 7) column.range_evidence.origin = StatisticsOrigin::Provided;
        if (mode == 9) column.range_evidence.origin = StatisticsOrigin::TypeModel;
        if (mode == 10) column.range_evidence.origin = StatisticsOrigin::Derived;
        if (mode == 11) column.range_evidence.origin = StatisticsOrigin::FullScan;
        table.statistics->columns.emplace(field.id,column);
        auto query = scan_query_fixture("l",table);
        NativePlanningOptions options;
        if (mode == 8) options.source_layout = [](const std::string &,const TableDefinition &definition) {
            NativeSourceLayout layout; layout.physical_schema = scalar_storage_schema(definition.schema);
            std::reverse(layout.physical_schema.begin(),layout.physical_schema.end());
            for (size_t i = 0; i < definition.schema.size(); ++i)
                layout.logical_to_physical.push_back(static_cast<uint32_t>(definition.schema.size()-i-1));
            return std::optional<NativeSourceLayout>{layout};
        };
        const auto sources = native_query_detail::bind_sources(connection,query,fixed,options);
        const auto position = mode == 8 ? table.schema.size()-1 : 0;
        check(source_column_range(connection,sources.front().port,static_cast<uint32_t>(position)).has_value() ==
            (mode == 0 || mode == 8 || mode == 10 || mode == 11),"unreliable or misbound fixed-source range entered native optimizer");
        if (mode == 8 && position) check(!source_column_range(connection,sources.front().port,0),
            "logical field range was attached to wrong physical ordinal");
    }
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
} // namespace lemo::test
