#pragma once
// Scenario construction and its coupled physical proofs share one behavior owner.
std::vector<Scenario> make_pipeline_aggregates_scenarios(const TableCatalog &tables, const fs::path &root, const std::string &left) {
    std::vector<Scenario> scenarios;
    const auto allnull=root/"allnull.parquet", wide_a=root/"wide a.parquet", wide_b=root/"wide b.parquet";
    const auto empty = tables.at("empty");
    scenarios.push_back({"grouped_aggregate", aggregate_query(tables.at("l"),true),
        "SELECT k,sum(CAST(v AS DOUBLE)) AS total FROM " + left + " GROUP BY k"});
    scenarios.push_back({"global_aggregate", aggregate_query(tables.at("l"),false),
        "SELECT sum(CAST(v AS DOUBLE)) AS total FROM " + left});
    auto empty_aggregate = aggregate_query(empty,false);
    empty_aggregate.relational->relations[0].table = "empty";
    scenarios.push_back({"empty_global_aggregate", empty_aggregate,
        "SELECT sum(CAST(v AS DOUBLE)) AS total FROM " + left + " WHERE false"});
    for(const auto &source:{std::string("l"),std::string("allnull"),std::string("empty")}) {
        const auto input=source=="allnull"?"read_parquet("+sql_string(allnull.string())+")":left;
        for(bool grouped:{false,true}) {
            const auto sql=std::string("SELECT ")+(grouped?"k,":"")+
                "avg(v),sum(v)::DECIMAL(38,0),count(v),count(*) FROM "+input+
                (source=="empty"?" WHERE false":"")+(grouped?" GROUP BY k":"");
            scenarios.push_back({"nonnull_count_"+source+(grouped?"_grouped":"_global"),
                nonnull_count_finalize_query(tables,source,grouped),sql});
        }
    }
    auto compressed=compressed_aggregate_query(tables,"l");
    verify_compressed_aggregate(compressed,tables);
    scenarios.push_back({"compressed_aggregate",compressed,"SELECT channel,sum(amount) FROM (SELECT CASE WHEN k>1 THEN 'store_chan01' ELSE NULL END channel,v::DOUBLE amount FROM "+left+
        " UNION ALL SELECT CASE WHEN k>1 THEN 'catalog_ch02' ELSE NULL END,v::DOUBLE FROM "+left+") u GROUP BY channel"});
    scenarios.push_back({"compressed_aggregate_empty",compressed_aggregate_query(tables,"empty"),
        "SELECT NULL::VARCHAR channel,NULL::DOUBLE total WHERE false"});
    return scenarios;
}
