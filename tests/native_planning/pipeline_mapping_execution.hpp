#pragma once
// Included after the native query builders; each group owns a registered two-Worker fixture.
void verify_composite_distinct_execution(const fs::path &root,WorkerServer &first,WorkerServer &second,DuckDBExecutor &db) {
    const auto file=root/"distinct-tuples.parquet";
    db.query("COPY (SELECT 'CN'::VARCHAR country,CASE WHEN i%127=0 THEN NULL ELSE i%64 END::BIGINT user_id FROM range(1024) t(i)) TO "+sql_string(file.string())+" (FORMAT PARQUET)");
    const Schema schema{{1,"country",{TypeKind::Varchar},false},{2,"user_id",{},true}};
    TableCatalog tables{{"distinct_tuple",TableDefinition({file,file},schema)}};
    const auto source="read_parquet(["+sql_string(file.string())+","+sql_string(file.string())+"])";
    for(unsigned shape=0;shape<3;++shape) {
        auto query=test::scan_query_fixture("distinct_tuple",tables.at("distinct_tuple"));
        const auto country=test::query_column(query,1,"country"),user=test::query_column(query,1,"user_id");
        std::vector<BoundProjection> outputs=shape==1?std::vector<BoundProjection>{{"user_id",user},{"country",country}}:
            std::vector<BoundProjection>{{"country",country},{"user_id",user}};
        if(shape==2)outputs.push_back({"country_again",country});
        test::query_outputs(query,outputs);query.native_blocks[0].distinct=true;
        const auto plan=compile_native_query(query,tables,7);
        const auto proof=expand_native_execution_regions_for_validation(plan);
        const auto target=std::find_if(proof.stages.begin(),proof.stages.end(),[](const auto &stage){return stage.native_fragment->format_version==57;});
        check(target!=proof.stages.end() && target->native_fragment->partitioning.keys.size()>1 && target->tasks.size()==7,
            "Distinct tuple retained a single routing key");
        auto forged=proof;auto &bad=*std::find_if(forged.stages.begin(),forged.stages.end(),[&](const auto &stage){return stage.id==target->id;});
        bad.tasks.pop_back();bool rejected=false;try{validate_plan(forged);}catch(const std::exception &){rejected=true;}
        check(rejected,"Distinct tuple accepted incomplete bucket coverage");
        const auto name="distinct-tuple-"+std::to_string(shape);
        const auto persisted=decode_plan(encode_plan(plan,name),name);
        test::RegisteredCoordinator coordinator(root/name,{first.endpoint(),second.endpoint()});
        auto actual=rows(db,"SELECT * FROM read_parquet("+sql_string(coordinator.execute(persisted).string())+")");
        auto expected=rows(db,"SELECT DISTINCT "+std::string(shape==1?"user_id,country":shape==2?"country,user_id,country":"country,user_id")+" FROM "+source);
        std::sort(actual.begin(),actual.end());std::sort(expected.begin(),expected.end());
        check(actual==expected,"Distinct tuple changed duplicate/NULL/output-position semantics");
        if(shape==0) {
            const auto input=target->tasks.front().input_ports.front();const PlanStage *producer=nullptr;const PlanExchange *exchange=nullptr;
            for(const auto &stage:proof.stages)for(const auto &candidate:stage.exchanges)if(candidate.id==input.exchange){producer=&stage;exchange=&candidate;}
            check(producer && exchange && exchange->key_fields.size()==2,"Distinct tuple lacks multi-column Shuffle");
            const auto fields=stage_output_schema(*producer,exchange->port);std::vector<size_t> tuple;
            for(auto id:exchange->key_fields) {
                auto field=std::find_if(fields.begin(),fields.end(),[&](const auto &field){return field.id==id;});
                check(field!=fields.end(),"Distinct exchange key disappeared");tuple.push_back(field-fields.begin());
            }
            size_t nonempty[2]{};
            for(unsigned mode=0;mode<2;++mode) {
                const auto directory=root/("distinct-writer-"+std::to_string(mode));fs::create_directory(directory);
                std::vector<fs::path> files;for(unsigned i=0;i<7;++i)files.push_back(directory/(std::to_string(i)+".parquet"));
                ParquetOutputWriter writer(db,fields,files,{},false,false,PartitionWriteMode::Buffered,mode?tuple:std::vector<size_t>{tuple.front()});
                db.query("SELECT * FROM read_parquet("+sql_string(file.string())+")",[&](duckdb_data_chunk chunk){writer.append(chunk);return true;});
                uint64_t count=0;for(const auto &part:writer.finish()){nonempty[mode]+=part.rows!=0;count+=part.rows;}
                check(count==1024,"Distinct tuple writer lost rows");
            }
            check(nonempty[0]==1 && nonempty[1]==7,"constant first Distinct key collapsed tuple buckets");
            std::cout<<"PASS Distinct routing: first-key nonempty=1, tuple nonempty=7, rows=1024"<<std::endl;
        }
    }
}

void verify_composite_ordered_distinct_execution(const fs::path &root,WorkerServer &first,WorkerServer &second,DuckDBExecutor &db) {
    const auto file=root/"ordered-distinct-tuples.parquet";
    db.query("COPY (SELECT 'CN'::VARCHAR country,CASE WHEN i%127=0 THEN NULL ELSE i%64 END::BIGINT user_id,i::BIGINT seq FROM range(1024) t(i)) TO "+sql_string(file.string())+" (FORMAT PARQUET)");
    const Schema schema{{1,"country",{TypeKind::Varchar},false},{2,"user_id",{},true},{3,"seq",{},false}};
    TableCatalog tables{{"ordered_tuple",TableDefinition({file,file},schema)}};
    const auto source="read_parquet(["+sql_string(file.string())+","+sql_string(file.string())+"])";
    for(unsigned shape=0;shape<3;++shape) {
        auto query=test::scan_query_fixture("ordered_tuple",tables.at("ordered_tuple"));
        const auto country=test::query_column(query,1,"country"),user=test::query_column(query,1,"user_id"),seq=test::query_column(query,1,"seq");
        const auto outputs=shape==0?std::vector<BoundProjection>{{"country",country},{"user_id",user},{"seq",seq}}:
            shape==1?std::vector<BoundProjection>{{"seq",seq},{"user_id",user},{"country",country}}:std::vector<BoundProjection>{{"seq",seq}};
        test::query_outputs(query,outputs);auto &block=query.native_blocks[0];
        block.distinct_on={country,user};block.order={{country,false,false},{user,false,false},{seq,true,false}};
        const auto plan=compile_native_query(query,tables,7);const auto proof=expand_native_execution_regions_for_validation(plan);
        const auto target=std::find_if(proof.stages.begin(),proof.stages.end(),[](const auto &stage){return stage.native_fragment->format_version==58;});
        check(target!=proof.stages.end() && target->native_fragment->partitioning.keys.size()==2 && target->tasks.size()==7,
            "DISTINCT ON tuple retained a single routing key");
        const auto name="ordered-distinct-tuple-"+std::to_string(shape);
        const auto persisted=decode_plan(encode_plan(plan,name),name);
        test::RegisteredCoordinator coordinator(root/name,{first.endpoint(),second.endpoint()});
        auto actual=rows(db,"SELECT * FROM read_parquet("+sql_string(coordinator.execute(persisted).string())+")");
        auto expected=rows(db,"SELECT DISTINCT ON (country,user_id) "+std::string(shape==0?"country,user_id,seq":shape==1?"seq,user_id,country":"seq")+
            " FROM "+source+" ORDER BY country NULLS LAST,user_id NULLS LAST,seq DESC NULLS LAST");
        std::sort(actual.begin(),actual.end());std::sort(expected.begin(),expected.end());
        check(actual==expected,"DISTINCT ON tuple changed selected rows/hidden keys/output order");
    }
}

void verify_composite_set_execution(const fs::path &root,WorkerServer &first,WorkerServer &second,DuckDBExecutor &db) {
    const auto l=root/"set-tuples-left.parquet",r=root/"set-tuples-right.parquet";
    db.query("COPY (SELECT 'CN'::VARCHAR country,CASE WHEN i%127=0 THEN NULL ELSE i%64 END::BIGINT user_id FROM range(1024) t(i)) TO "+sql_string(l.string())+" (FORMAT PARQUET)");
    db.query("COPY (SELECT 'CN'::VARCHAR country,CASE WHEN i%127=0 THEN NULL ELSE i%32 END::BIGINT user_id FROM range(512) t(i)) TO "+sql_string(r.string())+" (FORMAT PARQUET)");
    const Schema schema{{1,"country",{TypeKind::Varchar},true},{2,"user_id",{},true}};
    const auto left_sql="read_parquet(["+sql_string(l.string())+","+sql_string(l.string())+"])";
    for(bool empty:{false,true})for(bool candidates:{false,true})for(const auto kind:{NativeQueryKind::IntersectDistinct,NativeQueryKind::ExceptDistinct,NativeQueryKind::IntersectAll,NativeQueryKind::ExceptAll}) {
        TableCatalog tables{{"tuple_left",TableDefinition({l,l},schema)},{"tuple_right",TableDefinition({r},schema)}};
        if(empty){tables.at("tuple_right").files.clear();tables.at("tuple_right").empty_source=true;}
        auto query=test::scan_query_fixture("tuple_left",tables.at("tuple_left"));
        auto right=test::scan_query_fixture("tuple_right",tables.at("tuple_right"));
        auto relation=right.relational->relations.front();relation.id=2;query.relational->relations.push_back(relation);
        right.native_blocks[0].inputs[0].source=2;
        NativeQueryBlock operation;operation.kind=kind;operation.left=1;operation.right=2;
        operation.output_schema=query.native_blocks[0].output_schema;
        query.native_blocks={query.native_blocks[0],right.native_blocks[0],operation};query.native_root=3;
        NativePlanningOptions options;options.state_aggregates=candidates;
        const auto plan=compile_native_query(query,tables,7,options);const auto proof=expand_native_execution_regions_for_validation(plan);
        if(!empty) {
            const auto target=std::find_if(proof.stages.begin(),proof.stages.end(),[](const auto &stage){return stage.native_fragment->format_version==59;});
            check(target!=proof.stages.end() && target->native_fragment->partitioning.keys.size()==4 && target->tasks.size()==7,
                "Set retained single-column routing");
            auto forged=proof;auto &bad=*std::find_if(forged.stages.begin(),forged.stages.end(),[&](const auto &stage){return stage.id==target->id;});
            bad.tasks.pop_back();bool rejected=false;try{validate_plan(forged);}catch(const std::exception &){rejected=true;}
            check(rejected,"Set tuple accepted incomplete bucket coverage");
        }
        const bool all=kind==NativeQueryKind::IntersectAll || kind==NativeQueryKind::ExceptAll;
        const bool intersect=kind==NativeQueryKind::IntersectAll || kind==NativeQueryKind::IntersectDistinct;
        const auto name="set-tuple-"+std::to_string(empty)+"-"+std::to_string(candidates)+"-"+std::to_string(unsigned(kind));
        const auto persisted=decode_plan(encode_plan(plan,name),name);
        test::RegisteredCoordinator coordinator(root/name,{first.endpoint(),second.endpoint()});
        auto actual=rows(db,"SELECT * FROM read_parquet("+sql_string(coordinator.execute(persisted).string())+")");
        auto expected=rows(db,"SELECT * FROM "+left_sql+(intersect?" INTERSECT":" EXCEPT")+(all?" ALL ":" ")+
            "SELECT * FROM read_parquet("+sql_string(r.string())+")"+(empty?" WHERE false":""));
        std::sort(actual.begin(),actual.end());std::sort(expected.begin(),expected.end());
        check(actual==expected,"Set tuple changed NULL/ALL multiplicities/empty-side results");
    }
}

void verify_set_output_nullability(const fs::path &root,WorkerServer &first,WorkerServer &second,DuckDBExecutor &db) {
    const auto nonnull=root/"set-nonnull.parquet",nullable=root/"set-nullable.parquet";
    db.query("COPY (SELECT 'CN'::VARCHAR country,(i%8)::BIGINT id FROM range(64) t(i)) TO "+sql_string(nonnull.string())+" (FORMAT PARQUET)");
    db.query("COPY (SELECT CASE WHEN i%5=0 THEN NULL ELSE 'CN' END::VARCHAR country,(i%8)::BIGINT id FROM range(64) t(i)) TO "+sql_string(nullable.string())+" (FORMAT PARQUET)");
    for(bool left_nonnull:{false,true})for(bool right_nonnull:{false,true})for(const auto kind:{NativeQueryKind::IntersectDistinct,NativeQueryKind::ExceptDistinct,NativeQueryKind::IntersectAll,NativeQueryKind::ExceptAll}) {
        const Schema left_fields{{1,"country",{TypeKind::Varchar},!left_nonnull},{2,"id",{},true}};
        auto right_fields=left_fields;right_fields[0].nullable=!right_nonnull;
        const auto lf=left_nonnull?nonnull:nullable,rf=right_nonnull?nonnull:nullable;
        TableCatalog tables{{"nonnull_left",TableDefinition({lf,lf},left_fields)},{"nonnull_right",TableDefinition({rf},right_fields)}};
        auto query=test::scan_query_fixture("nonnull_left",tables.at("nonnull_left"));
        auto right=test::scan_query_fixture("nonnull_right",tables.at("nonnull_right"));
        auto relation=right.relational->relations.front();relation.id=2;query.relational->relations.push_back(relation);
        right.native_blocks[0].inputs[0].source=2;
        const bool all=kind==NativeQueryKind::IntersectAll || kind==NativeQueryKind::ExceptAll;
        const bool intersect=kind==NativeQueryKind::IntersectAll || kind==NativeQueryKind::IntersectDistinct;
        const bool output_nullable=intersect?(!left_nonnull && !right_nonnull):!left_nonnull;
        NativeQueryBlock operation;operation.kind=kind;operation.left=1;operation.right=2;operation.output_schema=left_fields;
        operation.output_schema[0].nullable=output_nullable;
        query.native_blocks={query.native_blocks[0],right.native_blocks[0],operation};query.native_root=3;
        const auto plan=compile_native_query(query,tables,3);
        check(stage_output_schema(*std::find_if(plan.stages.begin(),plan.stages.end(),[&](const auto &stage){return stage.id==plan.result_stage;}),plan.result_port)[0].nullable==output_nullable,
            "Set lost its public non-null contract");
        const auto name="set-nonnull-"+std::to_string(left_nonnull)+"-"+std::to_string(right_nonnull)+"-"+std::to_string(unsigned(kind));
        test::RegisteredCoordinator coordinator(root/name,{first.endpoint(),second.endpoint()});
        auto actual=rows(db,"SELECT * FROM read_parquet("+sql_string(coordinator.execute(plan).string())+")");
        auto expected=rows(db,"SELECT * FROM read_parquet(["+sql_string(lf.string())+","+sql_string(lf.string())+"])"+
            (intersect?" INTERSECT":" EXCEPT")+(all?" ALL ":" ")+"SELECT * FROM read_parquet("+sql_string(rf.string())+")");
        std::sort(actual.begin(),actual.end());std::sort(expected.begin(),expected.end());check(actual==expected,"Set non-null proof changed NULL/multiplicity results");
        if(output_nullable) {
            auto forged=query;forged.native_blocks.back().output_schema[0].nullable=false;
            bool rejected=false;try{(void)compile_native_query(forged,tables,3);}catch(const std::exception &error){rejected=std::string(error.what()).find("NOT NULL")!=std::string::npos;}
            check(rejected,"Set trusted an unproved public NOT NULL declaration");
        }
    }
}

void verify_composite_window_execution(const fs::path &root,WorkerServer &first,WorkerServer &second,DuckDBExecutor &db) {
    const auto file=root/"window-tuples.parquet";
    db.query("COPY (SELECT 'CN'::VARCHAR country,CASE WHEN i%127=0 THEN NULL ELSE i%64 END::BIGINT user_id,"
        "i::BIGINT seq,(i%11)::BIGINT amount FROM range(1024) t(i)) TO "+sql_string(file.string())+" (FORMAT PARQUET)");
    const Schema schema{{1,"country",{TypeKind::Varchar},false},{2,"user_id",{},true},{3,"seq",{},false},{4,"amount",{},false}};
    TableCatalog tables{{"window_tuple",TableDefinition({file,file},schema)}};
    const auto source="read_parquet(["+sql_string(file.string())+","+sql_string(file.string())+"])";
    for(unsigned shape=0;shape<3;++shape) {
        auto query=test::scan_query_fixture("window_tuple",tables.at("window_tuple"));
        NativeQueryWindow call;call.function="count_star";call.type={TypeKind::BigInt};
        const auto country=test::query_column(query,1,"country"),user=test::query_column(query,1,"user_id"),seq=test::query_column(query,1,"seq");
        call.partitions=shape==1?std::vector<Expression>{user,country}:std::vector<Expression>{country,user};
        if(shape==2)call.partitions.push_back(country);
        call.order={{seq,shape==1,true}};
        if(shape==1){call.start=NativeWindowBoundary::Preceding;call.start_offset=2;}
        query.native_blocks.front().windows={call};
        BoundExpression reference{ExpressionKind::Scalar,{},true};reference.name="__cspark_native_window";reference.integer=1;
        auto outputs=query.native_blocks.front().projections;outputs.push_back({"n",std::make_shared<const BoundExpression>(reference)});
        test::query_outputs(query,outputs);
        auto plan=compile_native_query(query,tables,7);
        const auto proof=expand_native_execution_regions_for_validation(plan);
        const auto window=std::find_if(proof.stages.begin(),proof.stages.end(),[](const auto &stage){return stage.native_fragment->format_version==55;});
        check(window!=proof.stages.end() && window->native_fragment->partitioning.keys.size()>1,"multi-key Window retained a single routing key");
        check(window->tasks.size()==7 && native_task_protocol(*window->native_fragment)==66,"Window tuple lost bucket/capability contract");
        auto forged=proof;
        auto &target=*std::find_if(forged.stages.begin(),forged.stages.end(),[&](const auto &stage){return stage.id==window->id;});
        target.tasks.pop_back();bool rejected=false;try{validate_plan(forged);}catch(const std::exception &){rejected=true;}
        check(rejected,"Window tuple accepted incomplete bucket coverage");
        test::RegisteredCoordinator coordinator(root/("window-tuple-"+std::to_string(shape)),{first.endpoint(),second.endpoint()});
        const auto result=coordinator.execute(plan);
        auto actual=rows(db,"SELECT * FROM read_parquet("+sql_string(result.string())+")");
        auto expected=rows(db,"SELECT *,count(*) OVER (PARTITION BY "+std::string(shape==1?"user_id,country":shape==2?"country,user_id,country":"country,user_id")+
            " ORDER BY seq "+(shape==1?"DESC":"ASC")+" NULLS FIRST ROWS BETWEEN "+(shape==1?"2 PRECEDING":"UNBOUNDED PRECEDING")+" AND CURRENT ROW) n FROM "+source);
        std::sort(actual.begin(),actual.end());std::sort(expected.begin(),expected.end());check(actual==expected,"Window tuple changed duplicate/NULL/frame results");
        if(shape==0) {
            // Feed exactly the selected Exchange tuple through the production batch writer.
            const auto input=window->tasks.front().input_ports.front();
            const PlanStage *producer=nullptr;const PlanExchange *exchange=nullptr;
            for(const auto &stage:proof.stages)for(const auto &candidate:stage.exchanges)if(candidate.id==input.exchange){producer=&stage;exchange=&candidate;}
            check(producer && exchange && exchange->key_fields.size()==2,"Window tuple has no actual multi-column Shuffle");
            const auto fields=stage_output_schema(*producer,exchange->port);
            check(fields.size()==schema.size(),"Window fixture source projection changed");
            std::vector<size_t> tuple;
            for(auto id:exchange->key_fields) {
                auto field=std::find_if(fields.begin(),fields.end(),[&](const auto &f){return f.id==id;});
                check(field!=fields.end(),"Window Exchange selected missing field");tuple.push_back(field-fields.begin());
            }
            unsigned nonempty[2]={};
            for(unsigned mode=0;mode<2;++mode) {
                const auto directory=root/(mode?"window-tuple-buckets":"window-prefix-buckets");fs::create_directory(directory);
                std::vector<fs::path> files;for(unsigned i=0;i<7;++i)files.push_back(directory/(std::to_string(i)+".parquet"));
                ParquetOutputWriter writer(db,fields,files,{},false,false,PartitionWriteMode::Buffered,mode?tuple:std::vector<size_t>{tuple.front()});
                db.query("SELECT * FROM read_parquet("+sql_string(file.string())+")",[&](duckdb_data_chunk chunk){writer.append(chunk);return true;});
                const auto written=writer.finish();uint64_t count=0;
                for(size_t i=0;i<written.size();++i){nonempty[mode]+=written[i].rows!=0;count+=written[i].rows;}
                check(count==1024,"Window tuple writer lost rows");
            }
            check(nonempty[0]==1 && nonempty[1]==7,"constant first Window key collapsed composite buckets");
            std::cout<<"PASS Window routing: first-key nonempty=1, tuple nonempty=7, rows=1024"<<std::endl;
        }
    }
    {
        // The same public SQL ORDER BY must remain globally ordered above a
        // partitioned Window, even though the Window codec can qualify an
        // internal Order->Window body. Keep the default distributed Range path.
        auto query=test::scan_query_fixture("window_tuple",tables.at("window_tuple"));
        const auto country=test::query_column(query,1,"country"),user=test::query_column(query,1,"user_id"),
            seq=test::query_column(query,1,"seq"),amount=test::query_column(query,1,"amount");
        NativeQueryWindow call;call.function="rank";call.type={TypeKind::BigInt};
        call.partitions={country,user};call.order={{seq,true,true}};
        query.native_blocks.front().windows={call};
        BoundExpression reference{ExpressionKind::Scalar,call.type,true};
        reference.name="__cspark_native_window";reference.integer=1;
        const auto ranking=std::make_shared<const BoundExpression>(reference);
        auto outputs=query.native_blocks.front().projections;outputs.push_back({"n",ranking});
        test::query_outputs(query,outputs);
        query.native_blocks.front().order={{ranking,true,false},{user,false,false},{seq,true,false},{amount,false,false}};
        auto plan=compile_native_query(query,tables,7);
        const auto proof=expand_native_execution_regions_for_validation(plan);
        const auto window=std::find_if(proof.stages.begin(),proof.stages.end(),[](const auto &stage) {
            return stage.native_fragment && stage.native_fragment->format_version==55 &&
                stage.native_fragment->partitioning.scope==NativePartitionScope::HashWindow;
        });
        const auto ordered=std::find_if(proof.stages.begin(),proof.stages.end(),[](const auto &stage) {
            return stage.native_fragment && stage.native_fragment->range &&
                stage.native_fragment->range->role==NativeRangeRole::Sort;
        });
        check(window!=proof.stages.end() && window->tasks.size()==7 && window->native_fragment->partitioning.keys.size()==2,
            "global SQL order replaced the actual complete tuple HashWindow producer");
        check(ordered!=proof.stages.end() && ordered->id!=window->id && ordered->tasks.size()==7 &&
            ordered->native_fragment->partitioning.scope==NativePartitionScope::RangeSort &&
            ordered->native_fragment->range->keys.size()==4 && ordered->native_fragment->range->output_keys.empty(),
            "SQL root ORDER BY lost its separate globally ranged ordering computation");
        bool ranged=false;
        for(const auto &stage:proof.stages)for(const auto &exchange:stage.exchanges)
            ranged=ranged || (exchange.kind==ExchangeKind::Range && exchange.buckets==7);
        check(ranged,"global ordering above HashWindow bypassed its original Range exchange");
        test::RegisteredCoordinator coordinator(root/"window-tuple-global-order",{first.endpoint(),second.endpoint()});
        const auto result=coordinator.execute(plan);
        const auto actual=rows(db,"SELECT * FROM read_parquet("+sql_string(result.string())+")");
        const auto expected=rows(db,"SELECT *,rank() OVER (PARTITION BY country,user_id ORDER BY seq DESC NULLS FIRST "
            "ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) n FROM "+source+
            " ORDER BY n DESC NULLS LAST,user_id ASC NULLS LAST,seq DESC NULLS LAST,amount ASC NULLS LAST");
        // country is the literal 'CN' in the unchanged source fixture. All
        // remaining ties are identical public rows from the two file copies.
        // In particular, do not std::sort either result: Hash-bucket order must fail.
        check(actual==expected,"partitioned ranking Window changed SQL root global row ordering");
    }
}

void verify_small_file_packing_execution(const fs::path &root,WorkerServer &first,WorkerServer &second,DuckDBExecutor &db) {
    std::vector<fs::path> files;
    for(unsigned n=0;n<4;++n) {
        const auto file=root/("small-pack-"+std::to_string(n)+".parquet");files.push_back(file);
        db.query("COPY (SELECT CASE WHEN i%13=0 THEN NULL ELSE i%7 END::BIGINT k,CASE WHEN i%9=0 THEN NULL ELSE i END::BIGINT v,"
            "CAST(i AS DECIMAL(38,0)) w FROM range("+std::to_string(n==3?0:150+n*31)+") t(i)) TO "+sql_string(file.string())+" (FORMAT PARQUET)");
    }
    const auto a=files[0],b=files[1];files.push_back(a);files.push_back(b);
    const auto right=root/"small-pack-right.parquet";
    db.query("COPY (SELECT i::BIGINT k,i::BIGINT v FROM range(3) t(i)) TO "+sql_string(right.string())+" (FORMAT PARQUET)");
    const auto table=discover_parquet_table(files);
    TableCatalog tables{{"packed",table},{"right",discover_parquet_table({right})}};
    std::string input="(";
    for(size_t i=0;i<files.size();++i){if(i)input+=" UNION ALL ";input+="SELECT * FROM read_parquet("+sql_string(files[i].string())+")";}
    input+=")";
    for(unsigned mode=0;mode<4;++mode)for(bool split:{false,true})for(bool pack:{false,true}) {
        auto query=mode==3?test::join_query_fixture(tables,"packed","right"):test::scan_query_fixture("packed",table);
        auto &block=query.native_blocks[0];std::string expected="SELECT * FROM "+input;
        if(mode==1) {
            block.filter=comparison_expression("<",test::query_column(query,1,"k"),integer_expression(3));
            test::query_outputs(query,{{"v",test::query_column(query,1,"v")},{"k",test::query_column(query,1,"k")}});
            expected="SELECT v,k FROM "+input+" WHERE k<3";
        }
        if(mode==2) {
            block.aggregation=true;block.groups={test::query_column(query,1,"k")};block.aggregates={{"count_star",{}, {},false,{}}};
            test::query_outputs(query,{{"k",block.groups[0]},{"n",test::aggregate_reference({},1,false)}});
            expected="SELECT k,count(*) FROM "+input+" GROUP BY k";
        }
        if(mode==3)expected="SELECT a.k,a.v,a.w FROM "+input+" a JOIN read_parquet("+sql_string(right.string())+") b ON a.k=b.k";
        NativePlanningOptions options;options.source_row_group_splitting=split;options.source_small_file_packing=pack;
        options.source_partition_bytes=32768;options.source_file_open_cost_bytes=4096;options.join_strategy=JoinStrategy::Shuffle;
        const auto plan=compile_native_query(query,tables,3,options);
        size_t tasks=0,occurrences=0,max_files=0;
        for(const auto &stage:plan.stages)for(const auto &task:stage.tasks) {
            size_t count=0;
            for(const auto &in:task.inputs)if(!in.producer && std::any_of(files.begin(),files.end(),[&](const auto &f){return in.uri=="file://"+f.string();})) {
                ++count;check(!in.range,"packing small complete files invented row ranges");
            }
            if(!count)continue;++tasks;occurrences+=count;max_files=std::max(max_files,count);
            const auto request=plan_task_spec(plan,stage,task,{"pack-proof",stage.id,task.id,0},root/"pack-task");
            const auto roundtrip=decode_task_spec(encode_task_spec(request));
            const auto retry=plan_task_spec(plan,stage,task,{"pack-proof",stage.id,task.id,1},root/"pack-retry");
            check(roundtrip.inputs.size()==request.inputs.size() && retry.inputs.size()==request.inputs.size(),"packed Task input list changed size");
            for(size_t i=0;i<request.inputs.size();++i)
                check(roundtrip.inputs[i].uri==request.inputs[i].uri && retry.inputs[i].uri==request.inputs[i].uri,
                    "packed occurrence identity/order changed in wire or retry");
        }
        check(occurrences==files.size() && (pack?(tasks<files.size() && max_files>1):tasks==files.size()),
            "small-file packing lost multiplicity or did not change Task grouping");
        const auto name="small-pack-"+std::to_string(mode)+(split?"-split":"-whole")+(pack?"-on":"-off");
        const auto saved=decode_plan(encode_plan(plan,name),name);
        test::RegisteredCoordinator coordinator(root/name,{first.endpoint(),second.endpoint()});
        auto actual=rows(db,"SELECT * FROM read_parquet("+sql_string(coordinator.execute(saved).string())+")");
        auto oracle=rows(db,expected);std::sort(actual.begin(),actual.end());std::sort(oracle.begin(),oracle.end());
        check(actual==oracle,"small-file packing changed full result bag, NULLs, empty-file or duplicate semantics");
        if(mode==0)check(actual.size()==table.statistics->rows,"packed scan changed independently fixed occurrence row count");
    }
    // Missing sizes stay independent; absence of a row count does not forbid known-size whole-file packing.
    auto unknown=table;unknown.file_statistics.erase(files[2].string());
    auto plan=compile_native_query(test::scan_query_fixture("packed",unknown),{{"packed",unknown}},3);
    for(const auto &stage:plan.stages)for(const auto &task:stage.tasks)for(const auto &in:task.inputs)
        if(!in.producer && in.uri=="file://"+files[2].string())check(task.inputs.size()==1,"unknown-size file joined a pack");
    auto no_count=table;for(auto &entry:no_count.file_statistics)entry.second.rows_known=false;
    plan=compile_native_query(test::scan_query_fixture("packed",no_count),{{"packed",no_count}},3);
    size_t packed_tasks=0;for(const auto &stage:plan.stages)for(const auto &task:stage.tasks)if(!task.inputs.empty() && !task.inputs[0].producer)++packed_tasks;
    check(packed_tasks>=2 && packed_tasks<files.size(),"known-size whole files lost packing or the leaf parallelism reference");
    // Packing must not let the native multi-file reader widen a later file's Schema.
    const auto bad=root/"small-pack-schema-mismatch.parquet";
    db.query("COPY (SELECT 1::BIGINT k,'wrong'::VARCHAR v,1::DECIMAL(38,0) w) TO "+sql_string(bad.string())+" (FORMAT PARQUET)");
    auto incompatible=table;const auto bad_facts=discover_parquet_table({bad});
    incompatible.files.push_back(bad);incompatible.file_statistics.emplace(bad.string(),bad_facts.file_statistics.at(bad.string()));
    const auto invalid=compile_native_query(test::scan_query_fixture("packed",incompatible),{{"packed",incompatible}},3);
    test::RegisteredCoordinator coordinator(root/"small-pack-schema-rejection",{first.endpoint(),second.endpoint()});
    bool rejected=false;try{(void)coordinator.execute(invalid);}catch(const std::exception &){rejected=true;}
    check(rejected,"packed later file with mismatched Schema was accepted");
}

void verify_source_split_combination_budgets() {
    // Pure planning fixture: metadata is fixed input, so this never opens the named file.
    // 225 x 225 pairs reference 101250 inputs, above the dependency budget but below the Task limit.
    constexpr uint64_t row_group_count = 225;
    TableDefinition table({"/fixed/source-split-budget.parquet"},{{1,"k",{},true},{2,"v",{},true}});
    // 512 squared exceeds both the execution partition domain (131072)
    // and the prospective source-read dependency budget (100000).
    constexpr uint64_t row_groups=row_group_count;
    TableStatistics stats;stats.rows=row_groups;stats.data_bytes=row_groups;table.statistics=stats;
    table.file_statistics.emplace(table.files[0].string(),stats);
    for(uint64_t i=0;i<row_groups;++i)table.file_row_groups[table.files[0].string()].push_back({i,1,1});
    const TableCatalog tables{{"l",table},{"r",table}};
    for(bool cartesian:{false,true}) {
        auto query=cartesian?test::join_query_fixture(tables,"l","r"):test::scan_query_fixture("l",table);
        auto &block=query.native_blocks[0];
        if(cartesian)block.joins.back().condition=comparison_expression("<",test::query_column(query,1,"k"),test::query_column(query,2,"k"));
        else {
            block.aggregation=true;block.groups={test::query_column(query,1,"k")};
            block.aggregates={{"count_star",{}, {},false,{}}};
            test::query_outputs(query,{{"k",block.groups[0]},{"n",test::aggregate_reference({},1,false)}});
        }
        NativePlanningOptions options;options.source_partition_bytes=1;options.auto_broadcast=false;
        options.join_strategy=JoinStrategy::Shuffle;options.state_aggregates=false;
        const auto plan=compile_native_query(query,tables,cartesian?3:1024,options);
        size_t sources=0;
        for(const auto &stage:plan.stages)for(const auto &task:stage.tasks)for(const auto &input:task.inputs)
            if(!input.producer){++sources;check(!input.range,"over-budget split graph did not fall back to whole files");}
        check(sources>0,"capacity fallback removed the fixed source domain");
        validate_plan(plan);
    }
}

void verify_row_group_source_execution(const fs::path &root,WorkerServer &first,WorkerServer &second,DuckDBExecutor &db) {
    const auto file=root/"scan-row-groups.parquet",right=root/"scan-row-groups-right.parquet";
    db.query("COPY (SELECT (i%16)::BIGINT k,CASE WHEN i%7=0 THEN NULL ELSE i END::BIGINT v,CAST(CASE WHEN i%17=0 THEN NULL ELSE i END AS DECIMAL(38,0)) w FROM range(8192) t(i)) TO "+
        sql_string(file.string())+" (FORMAT PARQUET, ROW_GROUP_SIZE 2048)");
    db.query("COPY (SELECT i::BIGINT k,(i*2)::BIGINT v FROM range(3) t(i)) TO "+sql_string(right.string())+" (FORMAT PARQUET)");
    auto table=discover_parquet_table({file,file});
    const auto groups=table.file_row_groups.at(file.string());check(groups.size()>1,"real footer has no split boundaries");
    TableCatalog tables{{"split",table},{"right",discover_parquet_table({right})}};
    const auto input="read_parquet(["+sql_string(file.string())+","+sql_string(file.string())+"])";
    for(unsigned mode=0;mode<4;++mode)for(bool enabled:{false,true}) {
        auto query=mode==3?test::join_query_fixture(tables,"split","right"):test::scan_query_fixture("split",table);
        auto &block=query.native_blocks[0];std::string expected="SELECT * FROM "+input;
        if(mode==1) {
            block.filter=comparison_expression("<",test::query_column(query,1,"k"),integer_expression(3));
            test::query_outputs(query,{{"renamed",test::query_column(query,1,"v")},{"k",test::query_column(query,1,"k")}});
            expected="SELECT v,k FROM "+input+" WHERE k<3";
        }
        if(mode==2) {
            block.aggregation=true;block.groups={test::query_column(query,1,"k")};
            block.aggregates={{"count_star",{}, {},false,{}}};
            test::query_outputs(query,{{"k",block.groups[0]},{"n",test::aggregate_reference({},1,false)}});
            expected="SELECT k,count(*) FROM "+input+" GROUP BY k";
        }
        if(mode==3)expected="SELECT a.k,a.v,a.w FROM "+input+" a JOIN read_parquet("+sql_string(right.string())+") b ON a.k=b.k";
        NativePlanningOptions options;options.source_row_group_splitting=enabled;options.source_partition_bytes=1;
        options.join_strategy=JoinStrategy::Shuffle;
        const auto plan=compile_native_query(query,tables,3,options);
        size_t parts=0;
        for(const auto &stage:plan.stages)for(const auto &task:stage.tasks)for(const auto &in:task.inputs)
            if(!in.producer && in.uri=="file://"+file.string()) {
                ++parts;check(bool(in.range)==enabled,"source split switch did not control frozen Task range");
                if(enabled) {
                    check(std::any_of(groups.begin(),groups.end(),[&](const auto &g){return in.range->begin==g.row_start && in.range->end==g.row_start+g.rows;}),
                        "Task range cut inside a row group");
                    const auto spec=plan_task_spec(plan,stage,task,{"split-proof",stage.id,task.id,0},root/"split-task");
                    const auto encoded=encode_task_spec(spec);check(encode_task_spec(decode_task_spec(encoded))==encoded,"Task lost source range");
                    auto retried=plan_task_spec(plan,stage,task,{"split-proof",stage.id,task.id,1},root/"split-task-retry");
                    check(retried.inputs.size()==spec.inputs.size() && retried.inputs[0].uri==spec.inputs[0].uri &&
                        retried.inputs[0].range->begin==spec.inputs[0].range->begin && retried.inputs[0].range->end==spec.inputs[0].range->end,
                        "Attempt retry changed fixed source range");
                }
            }
        check(parts==(enabled?groups.size()*2:2),"source split changed duplicate occurrence coverage or Task count");
        const auto name="source-row-groups-"+std::to_string(mode)+(enabled?"-on":"-off");
        const auto saved=decode_plan(encode_plan(plan,name),name);
        test::RegisteredCoordinator coordinator(root/name,{first.endpoint(),second.endpoint()});
        auto actual=rows(db,"SELECT * FROM read_parquet("+sql_string(coordinator.execute(saved).string())+")");
        auto oracle=rows(db,expected);std::sort(actual.begin(),actual.end());std::sort(oracle.begin(),oracle.end());
        check(actual==oracle,"row-group split changed result bag/NULLs/repeated file semantics");
    }
    {
        // Exercise multi-row-group balanced slices through real Worker reads,
        // persisted plans, NULLs/DECIMALs and repeated physical occurrences.
        check(groups.size()==4,"balanced read fixture requires four complete row groups");
        NativePlanningOptions balanced_options;
        balanced_options.source_partition_bytes=0;
        for(size_t i=0;i+1<groups.size();++i)balanced_options.source_partition_bytes+=groups[i].compressed_bytes;
        const auto query=test::scan_query_fixture("split",table);
        const auto plan=compile_native_query(query,tables,3,balanced_options);
        size_t slices=0;
        for(const auto &stage:plan.stages)for(const auto &task:stage.tasks)for(const auto &in:task.inputs)
            if(!in.producer && in.uri=="file://"+file.string()) {
                ++slices;
                check(in.range && (in.range->begin==0 || in.range->begin==groups[2].row_start) &&
                    (in.range->end==groups[2].row_start || in.range->end==8192),
                    "balanced real-file split did not keep the central row-group boundary");
            }
        check(slices==4,"balanced real-file split changed occurrence/Task count");
        const auto saved=decode_plan(encode_plan(plan,"balanced-row-groups"),"balanced-row-groups");
        test::RegisteredCoordinator coordinator(root/"balanced-row-groups",{first.endpoint(),second.endpoint()});
        auto actual=rows(db,"SELECT * FROM read_parquet("+sql_string(coordinator.execute(saved).string())+")");
        auto oracle=rows(db,"SELECT * FROM "+input);std::sort(actual.begin(),actual.end());std::sort(oracle.begin(),oracle.end());
        check(actual==oracle,"balanced multi-group read changed result bag, NULLs or repeated rows");
    }
    // Missing footer hints and an actual file_row_number column preserve whole-file plans.
    NativePlanningOptions options;options.source_partition_bytes=1;
    const auto whole_file = [&](const TableDefinition &value) {
        auto plan=compile_native_query(test::scan_query_fixture("split",value),{{"split",value}},3,options);
        for(const auto &stage:plan.stages)for(const auto &task:stage.tasks)for(const auto &in:task.inputs)
            if(!in.producer)check(!in.range,"ineligible metadata invented source ranges");
        return plan;
    };
    table.file_row_groups.clear();(void)whole_file(table);
    table=discover_parquet_table({file});table.file_statistics.clear();(void)whole_file(table);
    table=discover_parquet_table({file});table.file_statistics.at(file.string()).rows_known=false;(void)whole_file(table);
    const auto empty_file=root/"scan-empty-file.parquet";
    db.query("COPY (SELECT 1::BIGINT k WHERE false) TO "+sql_string(empty_file.string())+" (FORMAT PARQUET)");
    const auto empty=whole_file(discover_parquet_table({empty_file}));
    test::RegisteredCoordinator empty_coordinator(root/"source-row-groups-empty",{first.endpoint(),second.endpoint()});
    check(rows(db,"SELECT * FROM read_parquet("+sql_string(empty_coordinator.execute(empty).string())+")").empty(),
        "zero-row Parquet source invented rows");
    table=discover_parquet_table({file});table.file_row_groups.at(file.string())[1].row_start++;
    bool rejected=false;try{(void)compile_native_query(test::scan_query_fixture("split",table),{{"split",table}},3,options);}
    catch(const std::exception &){rejected=true;}check(rejected,"malformed row-group metadata became fallback");
    const auto conflict=root/"scan-row-number-name.parquet";
    db.query("COPY (SELECT i AS FILE_ROW_NUMBER,i AS v FROM range(8192) t(i)) TO "+sql_string(conflict.string())+" (FORMAT PARQUET, ROW_GROUP_SIZE 2048)");
    table=discover_parquet_table({conflict});(void)whole_file(table);
    table=discover_parquet_table({file});++table.file_statistics.at(file.string()).rows;
    rejected=false;try{(void)compile_native_query(test::scan_query_fixture("split",table),{{"split",table}},3,options);}
    catch(const std::exception &){rejected=true;}check(rejected,"fixed row-count mismatch was ignored");
}

void verify_pipeline_mapping(const TableCatalog &tables, const fs::path &root,
    WorkerServer &first, WorkerServer &second, DuckDBExecutor &db,
    const std::string &left, const std::string &right) {
    verify_small_file_packing_execution(root,first,second,db);
    verify_source_split_combination_budgets();
    verify_row_group_source_execution(root,first,second,db);
    verify_composite_distinct_execution(root,first,second,db);
    verify_composite_ordered_distinct_execution(root,first,second,db);
    verify_composite_set_execution(root,first,second,db);
    verify_set_output_nullability(root,first,second,db);
    auto join = test::join_query_fixture(tables,"l","r");
    test::query_outputs(join, {{"k", test::query_column(join,1,"k")},
        {"lv", test::query_column(join,1,"v")}, {"rv", test::query_column(join,2,"v")}});
    const auto r = root / "right.parquet";
    namespace p = lemo::physical;
    {
        auto query = test::join_query_fixture(tables,"l","r");
        query.native_blocks[0].joins.back().condition = comparison_expression("=",integer_expression(1),integer_expression(1));
        test::query_outputs(query,{{"lk",test::query_column(query,1,"k")},{"lv",test::query_column(query,1,"v")},
            {"rk",test::query_column(query,2,"k")},{"rv",test::query_column(query,2,"v")}});
        auto build = build_native_physical_query(query,tables);
        auto contract = build.plan.plan().result(); const auto producer = contract.root;
        const auto wide = build.plan.plan().output(producer).columns;
        check(wide.size()==4,"heterogeneous Union wide source was pruned");
        p::OutputRef narrow;
        for (const auto &entry : build.plan.plan().nodes()) {
            if (entry.second->kind()!=p::PhysicalNodeKind::Source) continue;
            const auto &source = build.plan.plan().sources().at(dynamic_cast<const p::SourceNode &>(*entry.second).parameters().source);
            if (source.ranges.size()==1 && source.ranges[0].location==r.string()) narrow={entry.first,0};
        }
        check(bool(narrow.node),"heterogeneous Union lost its narrow source");
        const auto small = build.plan.plan().output(narrow).columns;
        check(small.size()==2,"heterogeneous Union narrow source was pruned");
        p::InputPort a; a.port=0; a.producer=producer; a.columns={wide[3],wide[0]};
        a.bindings={{3,0,wide[3].value},{0,1,wide[0].value}};
        p::InputPort b; b.port=1; b.producer=narrow; b.columns={small[1],small[0]};
        b.bindings={{1,0,small[1].value},{0,1,small[0].value}};
        auto c=a; c.port=2; c.columns={wide[0],wide[3]}; c.bindings={{0,0,wide[0].value},{3,1,wide[3].value}};
        auto x=wide[0],y=wide[0]; x.value=p::ValueId(10000); y.value=p::ValueId(10001);
        x.name="first_value"; y.name="second_value";
        p::NodeDescription union_node{p::NodeId(101),{a,b,c},{{0,p::DatasetId(101),{x,y}}},{},{}};
        build.plan.add_node(std::make_unique<p::UnionAllNode>(union_node,p::UnionAllSpec{}));
        contract.root={p::NodeId(101),0}; contract.columns={x,y};
        contract.bindings={{0,0,x.value},{1,1,y.value}}; build.plan.set_result(contract);
        auto prepared = p::prepare_physical_plan(std::move(build.plan));
        auto partitioned = p::lower_physical_partitions(prepared);
        auto lowered = p::lower_physical_stages(prepared,partitioned,[&](const p::FragmentRequest &request) {
            if (request.kind==p::PhysicalNodeKind::UnionAll) {
                auto forged=request; forged.union_phase.reset(); bool rejected=false;
                try { encode_native_region(*build.session,forged); } catch(const p::InvalidPhysicalPlan &) { rejected=true; }
                check(rejected,"Union phase could be omitted from an adapted input");
                forged=request;
                if (*request.union_phase==p::UnionFragmentPhase::Concatenate)
                    std::swap(forged.inputs[0].source_columns[0],forged.inputs[0].source_columns[1]);
                else std::swap(forged.inputs[0].bindings[0].source_ordinal,forged.inputs[0].bindings[1].source_ordinal);
                rejected=false;
                try { encode_native_region(*build.session,forged); } catch(const p::InvalidPhysicalPlan &) { rejected=true; }
                check(rejected,"Union phase accepted a changed slot mapping");
            }
            return encode_native_region(*build.session,request);
        });
        test::RegisteredCoordinator coordinator(root/"heterogeneous-union",{first.endpoint(),second.endpoint()});
        const auto result = coordinator.execute(lowered.execution);
        auto actual = rows(db,"SELECT * FROM read_parquet("+sql_string(result.string())+")");
        const auto reference = "SELECT r.v,l.k FROM "+left+" l CROSS JOIN "+right+" r UNION ALL SELECT v,k FROM "+right+
            " UNION ALL SELECT l.k,r.v FROM "+left+" l CROSS JOIN "+right+" r";
        auto expected=rows(db,reference); std::sort(actual.begin(),actual.end()); std::sort(expected.begin(),expected.end());
        check(actual==expected,"heterogeneous Union physical slot execution differs from oracle");
        std::cout<<"PASS heterogeneous Union input slots"<<std::endl;
    }
    for (int mode=0; mode<5; ++mode) {
        auto query = test::scan_query_fixture("l",tables.at("l"));
        if (mode==2) test::query_outputs(query,{{"value",cast_expression(test::query_column(query,1,"v"),{TypeKind::Double})},
            {"key",test::query_column(query,1,"k")}});
        if (mode==4) {
            query.native_blocks[0].order={{test::query_column(query,1,"v"),true,true},
                {test::query_column(query,1,"k"),false,false}};
            query.native_blocks[0].has_slice=true;query.native_blocks[0].limit=3;
        }
        auto build = build_native_physical_query(query,tables,{});
        auto contract = build.plan.plan().result();
        std::string expected_sql;
        if (mode<2) {
            const auto original = contract.columns;
            check(original.size()==2,"mapping fixture width");
            contract.columns = mode==0 ? p::Columns{original[1],original[0]} : p::Columns{original[1]};
            contract.bindings.clear();
            for (size_t i=0;i<contract.columns.size();++i) {
                contract.columns[i].name="mapped_"+std::to_string(i);
                contract.bindings.push_back({static_cast<uint32_t>(i==0?1:0),static_cast<uint32_t>(i),contract.columns[i].value});
            }
            build.plan.set_result(contract);
            expected_sql=mode==0?"SELECT v,k FROM "+left:"SELECT v FROM "+left;
        } else if (mode==2) {
            const auto &node=dynamic_cast<const p::PartitionLocalNode &>(build.plan.plan().node(contract.root.node));
            auto description=node.description();auto &input=description.inputs.front();
            check(input.columns.size()==2,"permuted projection fixture width");
            auto missing = build.plan.clone();
            auto bad_description = description;
            bad_description.inputs[0].columns={input.columns[1]};
            bad_description.inputs[0].bindings={{1,0,input.columns[1].value}};
            std::vector<p::PhysicalNodePtr> bad_nodes;
            bad_nodes.push_back(std::make_unique<p::PartitionLocalNode>(bad_description,node.parameters()));
            missing.replace_nodes(std::move(bad_nodes));
            auto bad_prepared=p::prepare_physical_plan(std::move(missing));
            auto bad_partitioned=p::lower_physical_partitions(bad_prepared);
            bool rejected=false;
            try {
                p::lower_physical_stages(bad_prepared,bad_partitioned,[&](const p::FragmentRequest &request) {
                    return encode_native_region(*build.session,request);
                });
            } catch (const p::InvalidPhysicalPlan &error) {
                if (std::string(error.what()) != "invalid_physical_plan: fragment input mapping omits a required column") throw;
                rejected=true;
            }
            check(rejected,"mapped input silently omitted a referenced value");
            std::swap(input.columns[0],input.columns[1]);
            input.bindings={{0,1,input.columns[1].value},{1,0,input.columns[0].value}};
            std::vector<p::PhysicalNodePtr> changed;
            changed.push_back(std::make_unique<p::PartitionLocalNode>(description,node.parameters()));
            build.plan.replace_nodes(std::move(changed));
            expected_sql="SELECT CAST(v AS DOUBLE),k FROM "+left;
        } else if (mode==4) {
            // Result projection placement is independent of the TopN input
            // mapping contract. Find the selected global computation itself.
            const auto found=std::find_if(build.plan.plan().nodes().begin(),build.plan.plan().nodes().end(),
                [](const auto &entry) {
                    return entry.second->kind()==p::PhysicalNodeKind::TopN &&
                        dynamic_cast<const p::TopNNode &>(*entry.second).parameters().slice.role==p::SliceRole::GlobalFinal;
                });
            check(found!=build.plan.plan().nodes().end(),"TopN mapping fixture lost global selection");
            const auto &node=dynamic_cast<const p::TopNNode &>(*found->second);
            auto description=node.description();auto &input=description.inputs.front();
            check(input.columns.size()==2,"TopN mapping fixture width");
            std::swap(input.columns[0],input.columns[1]);
            input.bindings={{0,1,input.columns[1].value},{1,0,input.columns[0].value}};
            std::vector<p::PhysicalNodePtr> changed;
            changed.push_back(std::make_unique<p::TopNNode>(description,node.parameters()));
            build.plan.replace_nodes(std::move(changed));
            contract.columns={contract.columns[0]};contract.bindings={{0,0,contract.columns[0].value}};
            build.plan.set_result(contract);
            expected_sql="SELECT k FROM "+left+" ORDER BY v DESC NULLS FIRST,k NULLS LAST LIMIT 3";
        } else {
            const auto producer=contract.root;
            const auto original=build.plan.plan().output(producer).columns;
            check(original.size()==2,"subset exchange fixture width");
            p::InputPort input;input.port=0;input.producer=producer;input.columns={original[1]};
            input.bindings={{1,0,original[1].value}};
            p::NodeDescription exchange{p::NodeId(100),{input},{{0,p::DatasetId(100),{original[1]}}},{},{}};
            p::ExchangeSpec exchange_spec;exchange_spec.mode=p::ExchangeMode::Gather;
            build.plan.add_node(std::make_unique<p::ExchangeNode>(exchange,exchange_spec));
            p::InputPort branch;branch.port=0;branch.producer={p::NodeId(100),0};branch.columns={original[1]};
            branch.bindings={{0,0,original[1].value}};
            auto repeated=branch;repeated.port=1;
            auto output=original[1];output.value=p::ValueId(10000);output.name="mapped_value";
            p::NodeDescription union_node{p::NodeId(101),{branch,repeated},{{0,p::DatasetId(101),{output}}},{},{}};
            build.plan.add_node(std::make_unique<p::UnionAllNode>(union_node,p::UnionAllSpec{}));
            contract.root={p::NodeId(101),0};contract.columns={output};contract.bindings={{0,0,output.value}};
            build.plan.set_result(contract);
            expected_sql="SELECT v FROM "+left+" UNION ALL SELECT v FROM "+left;
        }
        auto prepared=p::prepare_physical_plan(std::move(build.plan));
        auto partitioned=p::lower_physical_partitions(prepared);
        auto lowered=p::lower_physical_stages(prepared,partitioned,[&](const p::FragmentRequest &request) {
            return encode_native_region(*build.session,request);
        });
        test::RegisteredCoordinator coordinator(root/("mapping-"+std::to_string(mode)),{first.endpoint(),second.endpoint()});
        const auto result=coordinator.execute(lowered.execution);
        auto actual=rows(db,"SELECT * FROM read_parquet("+sql_string(result.string())+")");
        auto expected=rows(db,expected_sql);
        if (mode!=4) {std::sort(actual.begin(),actual.end());std::sort(expected.begin(),expected.end());}
        if (actual!=expected) {
            for (const auto &row : actual) {std::cerr<<"actual "<<mode;for(const auto &cell:row)std::cerr<<" "<<(cell?*cell:"NULL");std::cerr<<'\n';}
            for (const auto &row : expected) {std::cerr<<"expected "<<mode;for(const auto &cell:row)std::cerr<<" "<<(cell?*cell:"NULL");std::cerr<<'\n';}
        }
        check(actual==expected,"mapped physical execution differs from oracle");
        std::cout<<"PASS physical mapping "<<mode<<std::endl;
    }
    for (const auto mode : {p::ExchangeMode::Hash,p::ExchangeMode::Gather,p::ExchangeMode::Broadcast}) {
        const auto lowered=broadcast_input_plan(join,tables,mode);
        test::RegisteredCoordinator coordinator(root/("probe-read-"+std::to_string(static_cast<int>(mode))),
            {first.endpoint(),second.endpoint()});
        const auto output=coordinator.execute(lowered.execution);
        auto actual=rows(db,"SELECT * FROM read_parquet("+sql_string(output.string())+")");
        auto expected=rows(db,"SELECT l.k,l.v AS lv,r.v AS rv FROM "+left+" l JOIN "+right+" r ON l.k=r.k");
        std::sort(actual.begin(),actual.end());std::sort(expected.begin(),expected.end());
        check(actual==expected,"exchanged Broadcast probe differs from oracle");
        std::cout<<"PASS Broadcast probe read "<<static_cast<int>(mode)<<std::endl;
    }
}
