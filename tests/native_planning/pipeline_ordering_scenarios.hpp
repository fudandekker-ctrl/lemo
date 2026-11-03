#pragma once
// Scenario construction and its coupled physical proofs share one behavior owner.
std::vector<Scenario> make_pipeline_ordering_scenarios(TableCatalog &tables, const fs::path &root, DuckDBExecutor &db, const std::string &left, const std::string &right) {
    std::vector<Scenario> scenarios;
    auto scan = test::scan_query_fixture("l", tables.at("l"));
    const auto empty = tables.at("empty");
    auto sort = scan;
    sort.native_blocks[0].order = {{test::query_column(sort,1,"v"),true,true},
        {test::query_column(sort,1,"k"),false,false}};
    scenarios.push_back({"sort", sort, "SELECT * FROM " + left + " ORDER BY v DESC NULLS FIRST,k", true});
    NativePlanningOptions ranged; ranged.range_sort = true;
    auto range_query = scan;
    range_query.native_blocks[0].order = {{test::query_column(range_query,1,"v"),false,true}};
    scenarios.push_back({"range_sort", range_query, "SELECT * FROM " + left + " ORDER BY v NULLS FIRST", true, ranged});
    for (const auto &field : {"v"}) {
        auto descending=scan;
        descending.native_blocks[0].order={{test::query_column(descending,1,field),true,false}};
        scenarios.push_back({std::string("range_desc_")+field,descending,
            "SELECT * FROM "+left+" ORDER BY "+field+" DESC NULLS LAST",true,ranged});
    }
    auto range_empty = test::scan_query_fixture("empty", empty);
    range_empty.native_blocks[0].order = {{test::query_column(range_empty,1,"v"),false,true}};
    scenarios.push_back({"range_empty", range_empty, "SELECT * FROM " + left + " WHERE false ORDER BY v NULLS FIRST", true, ranged});
    const std::vector<std::pair<DataType,std::string>> keys{
        {{TypeKind::Varchar},"repeat('shared-prefix-',4)||(i%101)::VARCHAR"},
        {{TypeKind::Uuid},"md5((i%101)::VARCHAR)::UUID"},
        {{TypeKind::Double},"CASE WHEN i%17=0 THEN 'NaN'::DOUBLE WHEN i%19=0 THEN 'infinity'::DOUBLE WHEN i%23=0 THEN '-infinity'::DOUBLE ELSE (i%101-50)/8.0 END"},
        {{TypeKind::Decimal,38,2},"((i%101-50)/8.0)::DECIMAL(38,2)"},
        {{TypeKind::TimestampTz},"to_timestamp((i%101-50)/8.0)"}};
    for(size_t index=0;index<keys.size();++index) {
        const auto name="range_typed_"+std::to_string(index);
        const auto file=root/(name+".parquet");
        db.query("COPY (SELECT CASE WHEN i%11=0 THEN NULL ELSE "+keys[index].second+
            " END k FROM range(6001) t(i)) TO "+sql_string(file.string())+" (FORMAT PARQUET)");
        tables.emplace(name,TableDefinition({file,file},Schema{{1,"k",keys[index].first,true}}));
        for(bool descending:{false,true})for(bool nulls_first:{false,true}) {
            auto typed=test::scan_query_fixture(name,tables.at(name));
            typed.native_blocks[0].order={{test::query_column(typed,1,"k"),descending,nulls_first}};
            scenarios.push_back({name+(descending?"_desc":"_asc")+(nulls_first?"_first":"_last"),typed,
                "SELECT * FROM read_parquet(["+sql_string(file.string())+","+sql_string(file.string())+
                "]) ORDER BY k "+(descending?"DESC":"ASC")+(nulls_first?" NULLS FIRST":" NULLS LAST"),true,ranged});
        }
    }
    auto limit = sort;
    limit.native_blocks[0].has_slice = true;
    limit.native_blocks[0].limit = 3;
    limit.native_blocks[0].offset = 1;
    scenarios.push_back({"ordered_limit", limit, "SELECT * FROM " + left +
        " ORDER BY v DESC NULLS FIRST,k LIMIT 3 OFFSET 1", true});
    auto unordered = scan;
    unordered.native_blocks[0].has_slice = true;
    unordered.native_blocks[0].limit = 2;
    unordered.native_blocks[0].offset = 1;
    scenarios.push_back({"unordered_limit", unordered, "SELECT * FROM " + left});
    auto zero = scan;
    zero.native_blocks[0].has_slice = true;
    zero.native_blocks[0].limit = 0;
    scenarios.push_back({"zero_limit", zero, "SELECT * FROM " + left + " LIMIT 0"});
    for(const auto kind:{NativeJoinKind::Left,NativeJoinKind::Inner}) {
        auto nested=nested_topn_join_query(tables,kind);
        verify_intermediate_topn(nested,tables);
        const std::string join=kind==NativeJoinKind::Left ? "LEFT JOIN" : "JOIN";
        scenarios.push_back({"nested_topn_"+join,nested,
            "SELECT a.k,b.k FROM (SELECT * FROM "+left+" ORDER BY k,v LIMIT 2) a "+join+
            " (SELECT * FROM "+right+" ORDER BY k,v LIMIT 1) b ON a.k=b.k ORDER BY a.k LIMIT 2",true});
    }
    return scenarios;
}
