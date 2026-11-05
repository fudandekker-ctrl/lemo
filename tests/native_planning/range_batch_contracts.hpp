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

void verify_sampled_range_batch_contracts(DuckDBExecutor &executor) {
    namespace d=duckdb;
    const auto key=[](const std::string &a,const std::string &b) {
        return "create_sort_key("+a+",'ASC NULLS FIRST',"+b+",'DESC NULLS LAST',''::VARCHAR,'ASC NULLS LAST')";
    };
    const auto first=key("9007199254741000::BIGINT","'long-common-prefix-z'"),
        second=key("9007199254745000::BIGINT","'long-common-prefix-m'"),
        third=key("9007199254750000::BIGINT","'long-common-prefix-a'");
    uint64_t count=0,elapsed=0;
    executor.query("SELECT i,CASE WHEN sk<=b.b1 THEN 0 WHEN sk<=b.b2 THEN 1 WHEN sk<=b.b3 THEN 2 ELSE 3 END::BIGINT expected,sk,b FROM "
        "(SELECT i,"+key("CASE WHEN i%17=0 THEN NULL ELSE 9007199254740992::BIGINT+i END",
            "'long-common-prefix-'||(i%31)::VARCHAR")+" sk FROM range(12003) t(i)) d CROSS JOIN "
        "(SELECT struct_pack(b1:="+first+",b2:="+second+",b3:="+third+") b) bounds",[&](duckdb_data_chunk handle) {
        auto &chunk=*reinterpret_cast<d::DataChunk *>(handle);
        d::Vector routed(d::LogicalType::BIGINT,chunk.size());
        const auto started=std::chrono::steady_clock::now();
        route_native_sampled_range_batch(chunk,2,4,routed);
        elapsed+=std::chrono::duration_cast<std::chrono::nanoseconds>(std::chrono::steady_clock::now()-started).count();
        const auto *ids=d::FlatVector::GetData<int64_t>(routed);
        for(d::idx_t row=0;row<chunk.size();++row)
            check(ids[row]==chunk.GetValue(1,row).GetValue<int64_t>(),"sampled Range routing differs from native comparison");
        d::SelectionVector selection(chunk.size());
        for(d::idx_t row=0;row<chunk.size();++row)selection.set_index(row,chunk.size()-row-1);
        d::DataChunk dictionary;dictionary.InitializeEmpty(chunk.GetTypes());dictionary.Slice(chunk,selection,chunk.size());
        d::Vector reversed(d::LogicalType::BIGINT,chunk.size());route_native_sampled_range_batch(dictionary,2,4,reversed);
        for(d::idx_t row=0;row<chunk.size();++row)
            check(d::FlatVector::GetData<int64_t>(reversed)[row]==ids[chunk.size()-row-1],"sampled Range dictionary routing differs");
        count+=chunk.size();return true;
    });
    check(count==12003,"sampled Range batch fixture lost rows");
    for(const auto &bounds:{"struct_pack(b1:='z'::BLOB,b2:='a'::BLOB,b3:=NULL::BLOB)",
            "struct_pack(b1:='a'::BLOB,b2:='a'::BLOB,b3:=NULL::BLOB)",
            "struct_pack(b1:=NULL::BLOB,b2:='a'::BLOB,b3:=NULL::BLOB)"}) {
        bool rejected=false;
        try {executor.query("SELECT 'a'::BLOB sk,"+std::string(bounds)+" b",[&](duckdb_data_chunk handle) {
            auto &chunk=*reinterpret_cast<d::DataChunk *>(handle);d::Vector out(d::LogicalType::BIGINT,chunk.size());
            route_native_sampled_range_batch(chunk,0,4,out);return true;
        });}catch(const std::exception &){rejected=true;}
        check(rejected,"sampled Range accepted malformed boundaries");
    }
    std::cout<<"Sampled Range batch routing: "<<count<<" keys, "<<elapsed<<" ns (routing only)"<<std::endl;
}

void verify_sampled_range_phases() {
    namespace d=duckdb;
    using namespace cspark::test::state_codec_contracts;
    d::DuckDB database(nullptr);d::Connection connection(database);
    NativeFragmentSource data{71,"sampled-range-fixed-input",{"k","payload"},{d::LogicalType::BIGINT,d::LogicalType::BIGINT}};
    register_native_fragment_source(connection,data);
    execute(connection,"CREATE TABLE samples(k BLOB,w DOUBLE)");
    NativeRangeContract partial{NativeRangeRole::PartialBounds,3,71,0,0,{{0,false,false},{1,true,false}},"duckdb-v2.0.0:BIGINT"};
    partial.sampled=true;
    {
        auto wrong=native_sampled_range_plan(connection,partial,{data});bool changed=false;
        const auto mutate=[&](const auto &self,d::LogicalOperator &op)->void {
            for(auto &expression:op.expressions)if(expression->GetExpressionClass()==d::ExpressionClass::BOUND_AGGREGATE) {
                auto &call=expression->Cast<d::BoundAggregateExpression>();
                if(call.Function().GetName().GetIdentifierName()=="arg_min") {
                    call.GetChildrenMutable().at(2)=d::make_uniq<d::BoundConstantExpression>(d::Value::BIGINT(16));changed=true;
                }
            }
            for(auto &child:op.children)self(self,*child);
        };
        mutate(mutate,*wrong.root);require(changed,"sample capacity mutation not exercised");
        bool rejected=false;try{(void)serialize_native_range_fragment(connection,wrong,partial);}catch(const std::exception &){rejected=true;}
        require(rejected,"sampled Range accepted a forged sampling capacity");
    }
    uint64_t sampled=0;
    const auto run=[&](const NativeRangeContract &contract,const std::vector<NativeFragmentSource> &sources,
            const std::vector<std::string> &queries) {
        auto body=native_sampled_range_plan(connection,contract,sources);
        const auto fragment=serialize_native_range_fragment(connection,body,contract);
        std::vector<NativeFragmentInput> inputs;
        for(size_t i=0;i<sources.size();++i)inputs.push_back({sources[i],query(connection,queries[i])});
        auto root=restore_native_fragment(connection,fragment,inputs);
        return connection.Query(d::make_uniq<d::LogicalPlanStatement>(std::move(root)));
    };
    const std::vector<std::string> inputs{
        "SELECT CASE WHEN i=39999 THEN 1000000000000::BIGINT ELSE 1 END k,i::BIGINT payload FROM range(40000) t(i)",
        "SELECT i::BIGINT k,i::BIGINT payload FROM range(20) t(i)",
        "SELECT NULL::BIGINT k,i::BIGINT payload FROM range(3) t(i)"};
    for(size_t part=0;part<inputs.size();++part) {
        auto result=run(partial,{data},{inputs[part]});
        require(!result->HasError(),result->HasError()?result->GetError():"sampling failed");
        uint64_t count=0;double weight=0;
        d::Appender append(connection,d::Identifier("samples"));
        while(auto chunk=result->Fetch()) {
            count+=chunk->size();for(d::idx_t row=0;row<chunk->size();++row)weight+=chunk->GetValue(1,row).GetValue<double>();
            append.AppendDataChunk(*chunk);
        }
        append.Close();
        require(count<=native_range_sample_size,"local sample exceeded bounded capacity");
        const auto expected=part==0?40000:part==1?20:3;
        require(std::abs(weight-expected)<0.001,"sample weights lost input population");sampled+=count;
    }
    NativeFragmentSource samples{72,"sampled-range-summaries",{"k","w"},{d::LogicalType::BLOB,d::LogicalType::DOUBLE}};
    register_native_fragment_source(connection,samples);
    NativeRangeContract final{NativeRangeRole::FinalBounds,3,72,0,0,{{0,false,false}},"duckdb-v2.0.0:BLOB"};final.sampled=true;
    for(uint32_t buckets:{2u,4096u}) {
        auto edge=final;edge.buckets=buckets;
        auto body=native_sampled_range_plan(connection,edge,{samples});
        auto fragment=serialize_native_range_fragment(connection,body,edge);
        std::cout<<"Sampled Range metadata budget: "<<buckets<<" buckets, "<<fragment.payload.size()<<" payload bytes"<<std::endl;
        auto input_schema=native_intermediate_schema(d::vector<d::LogicalType>(samples.types.begin(),samples.types.end()));
        for(size_t i=0;i<input_schema.size();++i)input_schema[i].name=samples.names[i];
        auto output_schema=native_intermediate_schema(body.types);
        for(size_t i=0;i<output_schema.size();++i)output_schema[i].name=fragment.names[i];
        const auto typed=native_task_fragment(fragment,{{samples.port,samples.identity,input_schema}},output_schema);
        require(typed.format_version==52,"sampled Range boundary budget cannot be encoded");
        require(decode_native_task_fragment(encode_native_task_fragment(typed)).payload==typed.payload,
            "sampled Range maximum-bucket text budget");
    }
    auto bounds=run(final,{samples},{"SELECT * FROM samples"});
    require(!bounds->HasError(),bounds->HasError()?bounds->GetError():"bounds failed");
    execute(connection,"CREATE TABLE bounds(b "+native_range_bounds_type(3).ToString()+",n BIGINT)");
    d::Appender append(connection,d::Identifier("bounds"));
    uint64_t rows=0;while(auto chunk=bounds->Fetch()){rows+=chunk->size();append.AppendDataChunk(*chunk);}append.Close();
    require(rows==1,"Range bounds are not a single broadcast row");
    NativeFragmentSource metadata{73,"sampled-range-bounds",{"b","n"},{native_range_bounds_type(3),d::LogicalType::BIGINT}};
    register_native_fragment_source(connection,metadata);
    auto route=partial;route.role=NativeRangeRole::Route;route.bounds_port=73;route.bucket_column=2;
    uint64_t buckets[3]={0,0,0};
    for(const auto &input:inputs) {
        auto result=run(route,{data,metadata},{input,"SELECT * FROM bounds"});
        require(!result->HasError(),result->HasError()?result->GetError():"route failed");
        while(auto chunk=result->Fetch()) {
            d::Vector out(d::LogicalType::BIGINT,chunk->size());route_native_sampled_range_batch(*chunk,2,3,out);
            for(d::idx_t row=0;row<chunk->size();++row)++buckets[d::FlatVector::GetData<int64_t>(out)[row]];
        }
    }
    require(buckets[0]+buckets[1]+buckets[2]==40023,"sampled Range lost rows");
    require(*std::max_element(buckets,buckets+3)<24000 && *std::min_element(buckets,buckets+3)>6000,
        "weighted sampling collapsed skewed numeric input");
    std::cout<<"Sampled Range phases: "<<sampled<<" samples; bucket rows "<<buckets[0]<<","<<buckets[1]<<","<<buckets[2]<<std::endl;
}
