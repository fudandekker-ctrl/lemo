#pragma once
// Scenario construction and its coupled physical proofs share one behavior owner.
std::vector<Scenario> make_pipeline_aggregate_finalize_scenarios(const TableCatalog &tables, const fs::path &root, const std::string &left) {
    std::vector<Scenario> scenarios;
    const auto allnull=root/"allnull.parquet", wide_a=root/"wide a.parquet", wide_b=root/"wide b.parquet";
    auto global=global_finalize_query(tables,"l");
    verify_global_aggregate_finalize(global,tables);
    auto grouped=grouped_finalize_query(tables,"l");
    verify_grouped_aggregate_finalize(grouped,tables);
    scenarios.push_back({"grouped_finalize",grouped,
        "SELECT k,avg(v),count(v),stddev_samp(v::DOUBLE),stddev_samp(v::DOUBLE)/avg(v) FROM "+left+" GROUP BY k"});
    auto composite=grouped_finalize_query(tables,"l",true);
    verify_grouped_aggregate_finalize(composite,tables);
    scenarios.push_back({"grouped_finalize_composite",composite,
        "SELECT k,v+1,avg(v),count(v),stddev_samp(v::DOUBLE),stddev_samp(v::DOUBLE)/avg(v) FROM "+left+" GROUP BY k,v+1"});
    scenarios.push_back({"grouped_finalize_allnull",grouped_finalize_query(tables,"allnull"),
        "SELECT k,avg(v),count(v),stddev_samp(v::DOUBLE),stddev_samp(v::DOUBLE)/avg(v) FROM read_parquet("+
            sql_string(allnull.string())+") GROUP BY k"});
    scenarios.push_back({"grouped_finalize_empty",grouped_finalize_query(tables,"empty"),
        "SELECT k,avg(v),count(v),stddev_samp(v::DOUBLE),stddev_samp(v::DOUBLE)/avg(v) FROM "+left+" WHERE false GROUP BY k"});
    scenarios.push_back({"grouped_finalize_wide",grouped_finalize_query(tables,"wide"),
        "SELECT k,avg(v),count(v),stddev_samp(v::DOUBLE),stddev_samp(v::DOUBLE)/avg(v) FROM read_parquet(["+
            sql_string(wide_a.string())+","+sql_string(wide_b.string())+"]) GROUP BY k"});
    auto grouped_zero=grouped; grouped_zero.native_blocks[0].has_slice=true; grouped_zero.native_blocks[0].limit=0;
    scenarios.push_back({"grouped_finalize_zero",grouped_zero,
        "SELECT k,avg(v),count(v),stddev_samp(v::DOUBLE),stddev_samp(v::DOUBLE)/avg(v) FROM "+left+" GROUP BY k LIMIT 0"});
    scenarios.push_back({"global_finalize",global,
        "SELECT avg(v),sum(v)::DECIMAL(38,0),count(v) FROM "+left});
    scenarios.push_back({"global_finalize_allnull",global_finalize_query(tables,"allnull"),
        "SELECT avg(v),sum(v)::DECIMAL(38,0),count(v) FROM read_parquet("+sql_string(allnull.string())+")"});
    scenarios.push_back({"global_finalize_empty",global_finalize_query(tables,"empty"),
        "SELECT avg(v),sum(v)::DECIMAL(38,0),count(v) FROM "+left+" WHERE false"});
    scenarios.push_back({"global_finalize_wide",global_finalize_query(tables,"wide"),
        "SELECT avg(v),sum(v)::DECIMAL(38,0),count(v) FROM read_parquet(["+
            sql_string(wide_a.string())+","+sql_string(wide_b.string())+"])"});
    verify_global_aggregate_finalize(mixed_global_finalize_query(tables,"l"),tables);
    scenarios.push_back({"mixed_global_finalize",mixed_global_finalize_query(tables,"l"),
        "SELECT avg(v),sum(v)::DECIMAL(38,0),count(DISTINCT v) FROM "+left});
    scenarios.push_back({"mixed_global_finalize_allnull",mixed_global_finalize_query(tables,"allnull"),
        "SELECT avg(v),sum(v)::DECIMAL(38,0),count(DISTINCT v) FROM read_parquet("+sql_string(allnull.string())+")"});
    scenarios.push_back({"mixed_global_finalize_empty",mixed_global_finalize_query(tables,"empty"),
        "SELECT avg(v),sum(v)::DECIMAL(38,0),count(DISTINCT v) FROM "+left+" WHERE false"});
    scenarios.push_back({"mixed_global_finalize_wide",mixed_global_finalize_query(tables,"wide"),
        "SELECT avg(v),sum(v)::DECIMAL(38,0),count(DISTINCT v) FROM read_parquet(["+
            sql_string(wide_a.string())+","+sql_string(wide_b.string())+"])"});
    return scenarios;
}
