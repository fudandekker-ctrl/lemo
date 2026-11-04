#pragma once

// The fixture uses Values only to assert answers; production routing must read
// borrowed native buffers, including dictionary and constant representations.
void verify_range_batch_contracts(DuckDBExecutor &executor) {
    namespace d=duckdb;
    uint64_t routing_rows=0,routing_ns=0;
    const std::vector<std::string> expressions{
        "(i%101-50)::TINYINT","(i%101-50)::SMALLINT","(i%101-50)::INTEGER","(i%101-50)::BIGINT",
        "(i%101)::UTINYINT","(i%101)::USMALLINT","(i%101)::UINTEGER",
        "(18446744073709551615::UBIGINT-i%101)::UBIGINT","(i%2=0)",
        "((i%101-50)/8.0)::FLOAT","CASE WHEN i%17=0 THEN 'NaN'::DOUBLE WHEN i%19=0 THEN 'infinity'::DOUBLE WHEN i%23=0 THEN '-infinity'::DOUBLE ELSE (i%101-50)/8.0 END",
        "((i%101-50)/8.0)::DECIMAL(8,2)","((i%101-50)/8.0)::DECIMAL(18,2)",
        "((i%101-50)/8.0)::DECIMAL(38,2)",
        "DATE '2024-02-29'+(i%101)::INTEGER","'12:00:00'::TIME+i%101*INTERVAL '1 microsecond'",
        "TIMESTAMP '2024-02-29'+i%101*INTERVAL '1 microsecond'","to_timestamp((i%101-50)/8.0)",
        "repeat('common-prefix-',5)||(i%101)::VARCHAR","from_hex(lpad(hex(i%251),8,'0'))",
        "md5((i%101)::VARCHAR)::UUID", "'NaN'::DOUBLE", "'infinity'::DOUBLE",
        "'-infinity'::DOUBLE", "42::BIGINT", "NULL::BIGINT"};
    for(const auto &expression:expressions)for(bool descending:{false,true})for(bool nulls_first:{false,true}) {
        int64_t last=-1;d::Value previous;bool have_previous=false;uint64_t rows=0;
        executor.query("SELECT v,min(v) OVER() lo,max(v) OVER() hi FROM (SELECT CASE WHEN i%11=0 THEN NULL ELSE "+
            expression+" END v FROM range(6001) t(i)) ORDER BY v "+(descending?"DESC":"ASC")+
            (nulls_first?" NULLS FIRST":" NULLS LAST"),[&](duckdb_data_chunk handle) {
            auto &chunk=*reinterpret_cast<d::DataChunk *>(handle);
            d::Vector partitions(d::LogicalType::BIGINT,chunk.size());
            const auto started=std::chrono::steady_clock::now();
            route_native_range_batch(chunk,0,1,7,descending,nulls_first,partitions);
            routing_ns+=std::chrono::duration_cast<std::chrono::nanoseconds>(std::chrono::steady_clock::now()-started).count();
            routing_rows+=chunk.size();
            const auto values=d::FlatVector::GetData<int64_t>(partitions);
            for(d::idx_t row=0;row<chunk.size();++row) {
                const auto key=chunk.GetValue(0,row);
                check(values[row]>=last && values[row]<7,"Range batch violated global partition order: "+expression);
                if(key.IsNull())check(values[row]==(nulls_first?0:6),"Range NULL partition differs");
                if(have_previous && !key.IsNull() && !previous.IsNull() && key==previous)
                    check(values[row]==last,"equal Range keys routed differently");
                last=values[row];previous=key;have_previous=true;
            }
            d::SelectionVector selection(chunk.size());
            for(d::idx_t row=0;row<chunk.size();++row)selection.set_index(row,chunk.size()-row-1);
            d::DataChunk dictionary;dictionary.InitializeEmpty(chunk.GetTypes());
            dictionary.Slice(chunk,selection,chunk.size());
            d::Vector reversed(d::LogicalType::BIGINT,chunk.size());
            route_native_range_batch(dictionary,0,1,7,descending,nulls_first,reversed);
            const auto reversed_values=d::FlatVector::GetData<int64_t>(reversed);
            for(d::idx_t row=0;row<chunk.size();++row)
                check(reversed_values[row]==values[chunk.size()-row-1],"Range dictionary selection changed routing");
            d::DataChunk constant;constant.InitializeEmpty(chunk.GetTypes());constant.SetChildCardinality(chunk.size());
            for(d::idx_t column=0;column<chunk.ColumnCount();++column)
                constant.data[column].Reference(d::Vector(chunk.GetValue(column,0),d::count_t(chunk.size())));
            d::Vector repeated(d::LogicalType::BIGINT,chunk.size());
            route_native_range_batch(constant,0,1,7,descending,nulls_first,repeated);
            const auto repeated_values=d::FlatVector::GetData<int64_t>(repeated);
            for(d::idx_t row=0;row<chunk.size();++row)check(repeated_values[row]==values[0],"Range constant changed routing");
            rows+=chunk.size();return true;
        });
        check(rows==6001,"Range batch fixture lost rows");
    }
    std::cout<<"Range batch routing: "<<routing_rows<<" keys, "<<routing_ns<<" ns (routing only, no SQL/IO)"<<std::endl;
    // Equal bounds and the all-NULL domain keep one legal bucket, including
    // a single-bucket layout; empty native batches do not inspect row zero.
    executor.query("SELECT NULL::BIGINT v,NULL::BIGINT lo,NULL::BIGINT hi",[&](duckdb_data_chunk handle) {
        auto &chunk=*reinterpret_cast<d::DataChunk *>(handle);d::Vector out(d::LogicalType::BIGINT);
        route_native_range_batch(chunk,0,1,1,true,false,out);
        check(d::FlatVector::GetData<int64_t>(out)[0]==0,"single Range bucket differs");
        chunk.SetChildCardinality(0);route_native_range_batch(chunk,0,1,7,false,true,out);return true;
    });
}
