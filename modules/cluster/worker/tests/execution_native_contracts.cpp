#include "execution_fixture.hpp"

namespace lemo::test::worker_contracts {
namespace {
void round_robin_retry(const std::filesystem::path &directory) {
    namespace fs = std::filesystem;
    DuckDBExecutor executor((directory / "round-robin-spill").string());
    const LogicalSchema schema{{1,"k",{},true},{2,"v",{LogicalTypeId::Varchar},false}};
    std::vector<ResultManifest> manifests;
    for (uint32_t attempt = 0; attempt < 2; ++attempt) {
        const auto input = directory / ("round-robin-" + std::to_string(attempt) + ".parquet");
        executor.query("COPY (SELECT CASE WHEN i%17=0 THEN NULL ELSE i%31 END::BIGINT k, "
            "(i%37)::VARCHAR v FROM range(6000) t(i) ORDER BY i " +
            std::string(attempt ? "DESC" : "ASC") + ") TO " + sql_string(input.string()) + " (FORMAT PARQUET)");
        const TableDefinition source({input},schema);
        TaskSpec spec;
        spec.identity = {"round-robin", 1, 42, attempt};
        spec.output_directory = directory / ("round-robin-output-" + std::to_string(attempt));
        spec.native_fragment = test::fixed_task_fragment(test::scan_query_fixture("round_robin_input",source),
            {{"round_robin_input",source}});
        spec.inputs = {{input,fs::file_size(input)}};
        spec.input_ports = {{spec.native_fragment->sources.at(0).port,{0}}};
        spec.output_ports = {{0,OutputLayout::RoundRobin,4,0,0}};
        const auto decoded = decode_task_spec(encode_task_spec(spec));
        require(decoded.output_ports.front().layout == OutputLayout::RoundRobin &&
            !task_protocol_compatible(decoded, lemo::current_task_protocol + 1),
            "RoundRobin round-trip lost its layout or accepted an older Worker");
        execute_task(decoded);
        auto manifest = read_result_manifest(spec.output_directory / "manifest.txt");
        validate_result_layout(decoded,manifest);
        require(manifest.outputs.size() == 4,"RoundRobin changed the expected bucket domain");
        for (const auto &output : manifest.outputs) require(output.rows == 1500,"RoundRobin did not distribute rows evenly");
        manifests.push_back(std::move(manifest));
    }
    std::string combined;
    for (const auto &output : manifests[0].outputs) {
        if (!combined.empty()) combined += " UNION ALL ";
        combined += "SELECT * FROM read_parquet(" + sql_string(output.path.string()) + ")";
    }
    const auto original = "SELECT * FROM read_parquet(" + sql_string((directory / "round-robin-0.parquet").string()) + ")";
    require(executor.query("((" + combined + ") EXCEPT ALL (" + original + ")) UNION ALL ((" + original + ") EXCEPT ALL (" + combined + "))").rows == 0,
        "RoundRobin changed the complete input multiset");
    for (size_t bucket = 0; bucket < 4; ++bucket) {
        const auto lhs = "SELECT * FROM read_parquet(" + sql_string(manifests[0].outputs[bucket].path.string()) + ")";
        const auto rhs = "SELECT * FROM read_parquet(" + sql_string(manifests[1].outputs[bucket].path.string()) + ")";
        require(executor.query("(" + lhs + " EXCEPT ALL " + rhs + ") UNION ALL (" + rhs + " EXCEPT ALL " + lhs + ")").rows == 0,
            "RoundRobin retry changed the bucket multiset when input order changed");
    }
}
} // namespace
void native_execution_contract(const std::filesystem::path &directory) {
    using namespace lemo;
    namespace fs = std::filesystem;
    round_robin_retry(directory);
    const auto instance=std::make_shared<DuckDBInstance>((directory / "spill").string(),ExecutorResources{});
    DuckDBExecutor executor(instance);
        {
            // Native source identities are fixed for a connection; isolate this
            // source from the unrelated native fragments exercised below.
            DuckDBExecutor executor(instance);
            const LogicalSchema schema{{1,"d",{LogicalTypeId::Date},true},{2,"ts",{LogicalTypeId::Timestamp},true}};
            const auto source=directory/"temporal-input.parquet",output=directory/"temporal-output.parquet";
            executor.query("COPY (SELECT CASE WHEN i%13=0 THEN NULL ELSE DATE '1969-12-31'+(i%31)::INTEGER END d, CASE WHEN i%17=0 THEN NULL ELSE make_timestamp((i-3000)::BIGINT) END ts FROM range(6000) t(i)) TO "+sql_string(source.string())+" (FORMAT PARQUET)");
            const LogicalSchema output_schema{{3,"midnight",{LogicalTypeId::Timestamp},true},{4,"day",{LogicalTypeId::Date},true}};
            const TableDefinition temporal_source({source},schema);
            auto query=test::scan_query_fixture("temporal_input",temporal_source);
            test::query_outputs(query,{{"midnight",cast_expression(test::query_column(query,1,"d"),{LogicalTypeId::Timestamp})},
                {"day",cast_expression(test::query_column(query,1,"ts"),{LogicalTypeId::Date})}});
            query.native_blocks.front().output_schema=output_schema;
            const auto fragment=test::fixed_task_fragment(query,{{"temporal_input",temporal_source}});
            NativeFileInput input;input.port=fragment.sources.at(0).port;input.locations={source.string()};
            const DuckDBPlan plan{[fragment,input](duckdb::Connection &connection) {
                return restore_native_task(connection,fragment,{input});
            }};
            {ParquetOutputWriter writer(executor,scalar_storage_schema(output_schema),{output});executor.query(plan,[&](duckdb_data_chunk chunk){writer.append(chunk);return true;});writer.finish();}
            const auto actual="SELECT * FROM read_parquet("+sql_string(output.string())+")";
            const auto expected="SELECT d::TIMESTAMP,ts::DATE FROM read_parquet("+sql_string(source.string())+")";
            require(executor.query("("+actual+" EXCEPT ALL ("+expected+")) UNION ALL (("+expected+") EXCEPT ALL "+actual+")").rows==0,"temporal CAST chunk/NULL/negative epoch mismatch");
            executor.query("COPY (SELECT DATE '500000-01-01' d,NULL::TIMESTAMP ts) TO "+sql_string(source.string())+" (FORMAT PARQUET)");
            bool rejected=false;
            try{executor.query(plan);}
            catch(const DuckDBQueryError &error) {
                const std::string message=error.what();
                rejected=error.phase()==DuckDBQueryPhase::Fetch && error.type()==DUCKDB_ERROR_CONVERSION &&
                    message.find("500000-01-01")!=std::string::npos &&
                    (message.find("can't be cast to the destination type TIMESTAMP")!=std::string::npos ||
                     message.find("can't be cast to the destination type INT64")!=std::string::npos);
                if (!rejected) std::cerr << "DATE conversion: phase=" << int(error.phase()) << " type=" << (error.type() ? int(*error.type()) : -1) << " message=" << message << '\n';
            }
            require(rejected,"out-of-range DATE converted to TIMESTAMP");
        }
        {
            DuckDBExecutor values_executor(instance);
            const LogicalSchema fields{{1,"v",{},true}};const auto source=directory/"input-values.parquet",empty=directory/"input-values-empty.parquet",output=directory/"input-values-output.parquet";
            executor.query("COPY (SELECT CASE WHEN i%13=0 THEN NULL ELSE i%17 END::BIGINT v FROM range(6000) t(i)) TO "+sql_string(source.string())+" (FORMAT PARQUET)");
            executor.query("COPY (SELECT NULL::BIGINT v WHERE false) TO "+sql_string(empty.string())+" (FORMAT PARQUET)");
            const LogicalSchema output_schema{{2,"cell",{},true}};
            const TableDefinition values_source({source},fields);
            const auto fragment_for=[&](bool constants) {
                auto query=test::scan_query_fixture("input_values",values_source);
                NativeQueryInput templates;templates.kind=NativeQueryInputKind::Values;templates.alias="template";
                templates.schema={{1,"ordinal",{},false}};templates.rows={{integer_expression(0)},{integer_expression(1)}};
                auto &block=query.native_blocks.front();block.inputs.push_back(std::move(templates));
                block.joins.push_back({2,0,0,NativeJoinKind::Inner,{}});
                block.joins.push_back({0,1,2,NativeJoinKind::Inner,comparison_expression("=",integer_expression(1),integer_expression(1))});block.join_root=3;
                // Keep a real input product even when both templates are constant.
                BoundExpression selected{ExpressionKind::Case,{},true};
                selected.children={comparison_expression("=",test::query_column(query,2,"ordinal"),integer_expression(0)),
                    constants?integer_expression(7):test::query_column(query,1,"v"),integer_expression(constants?8:7)};
                test::query_outputs(query,{{"cell",std::make_shared<const BoundExpression>(std::move(selected))}});
                block.output_schema=output_schema;
                return decode_native_task_fragment(encode_native_task_fragment(test::fixed_task_fragment(query,{{"input_values",values_source}})));
            };
            const auto bind_input=[](NativeTaskFragment fragment,const fs::path &file) {
                require(fragment.sources.size()==1,"input VALUES lost its single scan dependency");
                NativeFileInput input;input.port=fragment.sources.at(0).port;input.locations={file.string()};
                return DuckDBPlan{[fragment=std::move(fragment),input](duckdb::Connection &connection) {
                    return restore_native_task(connection,fragment,{input});
                }};
            };
            const auto plan=fragment_for(false);
            {ParquetOutputWriter writer(values_executor,scalar_storage_schema(output_schema),{output});values_executor.query(bind_input(plan,source),[&](duckdb_data_chunk chunk){writer.append(chunk);return true;});writer.finish();}
            const auto actual="SELECT * FROM read_parquet("+sql_string(output.string())+")";
            const auto scan="read_parquet("+sql_string(source.string())+")";const auto expected="SELECT v FROM "+scan+" UNION ALL SELECT 7::BIGINT FROM "+scan;
            require(executor.query("("+actual+" EXCEPT ALL ("+expected+")) UNION ALL (("+expected+") EXCEPT ALL "+actual+")").rows==0,"input VALUES row expansion/NULL/duplicate/chunk mismatch");
            require(values_executor.query(bind_input(plan,empty)).rows==0,"empty input VALUES emitted literal rows");
            const auto constants=fragment_for(true);
            const auto constant_output=directory/"constant-input-values-output.parquet";
            {ParquetOutputWriter writer(values_executor,scalar_storage_schema(output_schema),{constant_output});values_executor.query(bind_input(constants,source),[&](duckdb_data_chunk chunk){writer.append(chunk);return true;});writer.finish();}
            const auto constant_actual="SELECT * FROM read_parquet("+sql_string(constant_output.string())+")";
            const auto constant_expected="SELECT 7::BIGINT FROM "+scan+" UNION ALL SELECT 8::BIGINT FROM "+scan;
            require(executor.query("("+constant_actual+" EXCEPT ALL ("+constant_expected+")) UNION ALL (("+constant_expected+") EXCEPT ALL "+constant_actual+")").rows==0,"constant VALUES changed values or multiplicities");
            require(executor.query(constant_actual).rows==12000,"constant VALUES ignored input cardinality");
            require(values_executor.query(bind_input(constants,empty)).rows==0,"constant VALUES ignored empty input");
        }
        {
            DuckDBExecutor values_executor(instance);
            const LogicalSchema schema{{1,"k",{},true},{2,"v",{LogicalTypeId::Decimal,38,2},true}};
            NativeQueryInput values;values.kind=NativeQueryInputKind::Values;values.alias="v";values.schema=schema;
            for(int64_t i=0;i<4500;++i){
                values.rows.push_back({i%11==0?null_expression():integer_expression(i%17),
                    i%13==0?null_expression(schema[1].type):cast_expression(decimal_expression("123456789012345678901234567890123456.78"),schema[1].type)});
            }
            NativeQuery query;query.native_root=1;query.relational=LogicalPlan{};
            NativeQueryBlock block;block.inputs={std::move(values)};block.joins={{1,0,0,NativeJoinKind::Inner,{}}};block.join_root=1;
            block.output_schema=schema;
            for(const auto &field:schema)block.projections.push_back({field.name,bind_column(1,"v",schema,field.name)});
            query.native_blocks={std::move(block)};
            const auto fragment=decode_native_task_fragment(encode_native_task_fragment(test::fixed_task_fragment(query,{})));
            require(fragment.sources.empty(),"constant VALUES acquired an external source");
            const DuckDBPlan plan{[fragment](duckdb::Connection &connection) {
                return restore_native_task(connection,fragment,{});
            }};
            const auto output=directory/"values-output.parquet";
            {ParquetOutputWriter writer(values_executor,scalar_storage_schema(schema),{output});values_executor.query(plan,[&](duckdb_data_chunk chunk){writer.append(chunk);return true;});writer.finish();}
            const auto actual="SELECT * FROM read_parquet("+sql_string(output.string())+")";
            const auto expected="SELECT CASE WHEN i%11=0 THEN NULL ELSE i%17 END::BIGINT k,CASE WHEN i%13=0 THEN NULL ELSE 123456789012345678901234567890123456.78 END::DECIMAL(38,2) v FROM range(4500) t(i)";
            require(executor.query("WITH actual AS MATERIALIZED ("+actual+"),expected AS MATERIALIZED ("+expected+") (SELECT * FROM actual EXCEPT ALL SELECT * FROM expected) UNION ALL (SELECT * FROM expected EXCEPT ALL SELECT * FROM actual)").rows==0,"VALUES rows/chunks/NULL/precision/duplicates mismatch");
        }

        {
            const LogicalSchema schema{{1,"v",{},true}};
            const auto source=directory/"mark-input.parquet",empty=directory/"mark-empty.parquet";
            executor.query("COPY (SELECT v::BIGINT v FROM (VALUES (1),(1),(2),(NULL)) t(v)) TO "+sql_string(source.string())+" (FORMAT PARQUET)");
            executor.query("COPY (SELECT NULL::BIGINT v WHERE false) TO "+sql_string(empty.string())+" (FORMAT PARQUET)");
            for(bool no_rows:{false,true})for(unsigned lhs=0;lhs<3;++lhs)for(const auto *op:{"=","<>","<","<=",">",">="}){
                const TableDefinition left_source({source},schema),right_source({no_rows?empty:source},schema);
                auto query=test::scan_query_fixture("mark_left",left_source);query.native_root=2;
                TableDefinition fixed_right({},schema);query.relational->relations.push_back({2,"mark_right","s",fixed_right});
                auto rhs=test::scan_query_fixture("mark_right",right_source).native_blocks.front();rhs.inputs.front().source=2;rhs.parent=2;
                auto owner=query.native_blocks.front();
                BoundExpression rhs_column{ExpressionKind::Scalar,{},true};rhs_column.name="__lemo_native_subquery_column";rhs_column.integer=1;
                owner.subqueries={{NativeQuerySubqueryKind::Any,1,comparison_expression(op,
                    lhs==0?bind_column(1,"s",schema,"v"):lhs==1?integer_expression(1):null_expression({}),
                    std::make_shared<const BoundExpression>(rhs_column))}};
                BoundExpression matched{ExpressionKind::Scalar,{LogicalTypeId::Boolean},true};matched.name="__lemo_native_subquery";matched.integer=1;
                owner.projections.push_back({"matched",std::make_shared<const BoundExpression>(matched)});
                owner.output_schema.push_back({2,"matched",{LogicalTypeId::Boolean},true});
                query.native_blocks={std::move(rhs),std::move(owner)};
                const auto fragment=decode_native_task_fragment(encode_native_task_fragment(
                    test::fixed_task_fragment(query,{{"mark_left",left_source},{"mark_right",right_source}})));
                std::vector<NativeFileInput> inputs;
                for(const auto &input:fragment.sources) {
                    require(input.identity=="mark_left" || input.identity=="mark_right","quantified comparison lost source identity");
                    inputs.push_back({input.port,{(input.identity=="mark_left"?source:no_rows?empty:source).string()}});
                }
                const DuckDBPlan plan{[fragment,inputs](duckdb::Connection &connection) {
                    return restore_native_task(connection,fragment,inputs);
                }};
                DuckDBExecutor mark_executor(instance);
                const auto output=directory/"mark-result.parquet";
                {ParquetOutputWriter writer(mark_executor,fragment.output_schema,{output});mark_executor.query(plan,[&](duckdb_data_chunk chunk){writer.append(chunk);return true;});writer.finish();}
                const auto wanted="SELECT v,"+std::string(lhs==0?"v":lhs==1?"1":"NULL::BIGINT")+op+"ANY(SELECT v FROM read_parquet("+sql_string((no_rows?empty:source).string())+")) AS matched FROM read_parquet("+sql_string(source.string())+")";
                const auto actual="SELECT * FROM read_parquet("+sql_string(output.string())+")";
                require(executor.query("("+actual+" EXCEPT ALL ("+wanted+")) UNION ALL (("+wanted+") EXCEPT ALL "+actual+")").rows==0,"quantified comparison/NULL/empty mismatch");
            }
        }
        {
            const LogicalSchema schema{{1,"id",{},false},{2,"peer",{LogicalTypeId::Integer},true}};
            const auto source=directory/"fraction-input.parquet";
            executor.query("COPY (SELECT i::BIGINT id,CASE WHEN i%17=0 THEN NULL ELSE (i%31)::INTEGER END peer FROM range(6000) t(i)) TO "+sql_string(source.string())+" (FORMAT PARQUET)");
            const TableDefinition fixed({source},schema);auto query=test::scan_query_fixture("fraction_rank",fixed);
            auto &block=query.native_blocks.front();auto output_schema=schema;
            const std::vector<std::string> functions{"count_star","percent_rank","cume_dist"},names{"n","p","c"};
            for(size_t index=0;index<functions.size();++index) {
                NativeQueryWindow window;window.function=functions[index];window.type=index?LogicalType{LogicalTypeId::Double}:LogicalType{};
                window.order={{test::query_column(query,1,"peer"),true,true}};
                block.windows.push_back(window);block.projections.push_back({names[index],native_window_reference(window.type,index+1,false)});
                output_schema.push_back({static_cast<uint32_t>(3+index),names[index],window.type,false});
            }
            const auto output=directory/"fraction-output.parquet";
            write_native_query_fixture(query,"fraction_rank",fixed,source,output_schema,output);
            const auto expected="SELECT *,COUNT(*) OVER(ORDER BY peer DESC NULLS FIRST ROWS UNBOUNDED PRECEDING) n,PERCENT_RANK() OVER(ORDER BY peer DESC NULLS FIRST) p,CUME_DIST() OVER(ORDER BY peer DESC NULLS FIRST) c FROM read_parquet("+sql_string(source.string())+")";
            const auto actual_counts="SELECT peer,n FROM read_parquet("+sql_string(output.string())+")";
            const auto expected_counts="SELECT peer,n FROM ("+expected+")";
            require(executor.query("("+actual_counts+" EXCEPT ALL "+expected_counts+") UNION ALL ("+expected_counts+" EXCEPT ALL "+actual_counts+")").rows==0,"fractional ranking companion COUNT peer multiset mismatch");
            // Count's peer-row order is unspecified; compare the peer-invariant rankings by id.
            const auto actual="SELECT id,peer,p,c FROM read_parquet("+sql_string(output.string())+")";
            const auto wanted="SELECT id,peer,p,c FROM ("+expected+")";
            require(executor.query("("+actual+" EXCEPT ALL ("+wanted+")) UNION ALL (("+wanted+") EXCEPT ALL "+actual+")").rows==0,"fractional peer rankings/chunk mismatch");
        }
        {
            const LogicalSchema schema{{1,"id",{},false},{2,"peer",{LogicalTypeId::Integer},true}};
            const auto source=directory/"groups-input.parquet";
            executor.query("COPY (SELECT i::BIGINT id,CASE WHEN i%17=0 THEN NULL ELSE (i%31)::INTEGER END peer FROM range(6000) t(i)) TO "+sql_string(source.string())+" (FORMAT PARQUET)");
            const std::vector<std::string> exclusions{"NO OTHERS","CURRENT ROW","GROUP","TIES"};
            for(bool groups:{false,true})for(unsigned exclude=0;exclude<4;++exclude){
                const TableDefinition fixed({source},schema);auto query=test::scan_query_fixture("excluded_frame",fixed);
                NativeQueryWindow total;total.function="sum";total.type={LogicalTypeId::Decimal,38,0};
                // Widen the BIGINT argument exactly into the existing public
                // Decimal SUM domain; retain the original input/output columns.
                total.arguments={cast_expression(test::query_column(query,1,"id"),total.type)};
                total.frame_unit=groups?NativeWindowFrameUnit::Groups:NativeWindowFrameUnit::Rows;
                total.order={{test::query_column(query,1,groups?"peer":"id"),false,true}};
                total.start=NativeWindowBoundary::Preceding;total.end=NativeWindowBoundary::Following;
                total.start_offset=1;total.end_offset=1;total.exclusion=static_cast<NativeWindowExclusion>(exclude);
                auto count=total;count.function="count_star";count.type={};count.arguments.clear();
                auto &block=query.native_blocks.front();block.windows={total,count};
                block.projections.push_back({"total",native_window_reference(total.type,1,true)});
                block.projections.push_back({"n",native_window_reference({},2,false)});
                auto output_schema=schema;output_schema.push_back({3,"total",total.type,true});output_schema.push_back({4,"n",{},false});
                const auto output=directory/"groups-output.parquet";
                write_native_query_fixture(query,"excluded_frame",fixed,source,output_schema,output);
                const auto spec=std::string("ORDER BY ")+(groups?"peer":"id")+" NULLS FIRST "+(groups?"GROUPS":"ROWS")+" BETWEEN 1 PRECEDING AND 1 FOLLOWING EXCLUDE "+exclusions[exclude];
                const auto expected="SELECT *,SUM(id) OVER w AS total,COUNT(*) OVER w AS n FROM read_parquet("+sql_string(source.string())+") WINDOW w AS ("+spec+")";
                const auto actual="SELECT * FROM read_parquet("+sql_string(output.string())+")";
                require(executor.query("WITH expected AS MATERIALIZED ("+expected+"),actual AS MATERIALIZED ("+actual+") (SELECT * FROM actual EXCEPT ALL SELECT * FROM expected) UNION ALL (SELECT * FROM expected EXCEPT ALL SELECT * FROM actual)").rows==0,"GROUPS/exclusion/chunk mismatch");
            }
        }

        {
            const LogicalSchema schema{{1,"id",{},false},{2,"v",{LogicalTypeId::Varchar},true},{3,"step",{LogicalTypeId::Integer},true}};
            const auto source=directory/"lag-input.parquet";
            executor.query("COPY (SELECT i::BIGINT id,CASE WHEN i%7=0 THEN NULL ELSE 'text-'||i END v,CASE WHEN i=1 THEN 2 WHEN i%5=0 THEN NULL ELSE (i%5-2)::INTEGER END step FROM range(6000) t(i)) TO "+sql_string(source.string())+" (FORMAT PARQUET)");
            const TableDefinition fixed({source},schema);auto query=test::scan_query_fixture("lag_input",fixed);
            auto &block=query.native_blocks.front();
            const auto value=test::query_column(query,1,"v"),step=test::query_column(query,1,"step");
            const auto fallback=std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::TextLiteral,{LogicalTypeId::Varchar},false,0,0,{},"fallback",0,{}});
            NativeQueryWindow row_number;row_number.function="row_number";row_number.type={};
            row_number.order={{test::query_column(query,1,"id"),false,false}};row_number.end=NativeWindowBoundary::UnboundedFollowing;
            auto lag=row_number;lag.function="lag";lag.type={LogicalTypeId::Varchar};lag.arguments={value,step,fallback};
            auto lead=lag;lead.function="lead";lead.arguments={value,integer_expression(1),null_expression({LogicalTypeId::Varchar})};
            block.windows={row_number,lag,lead};
            block.projections.push_back({"n",native_window_reference({},1,false)});
            block.projections.push_back({"previous",native_window_reference(lag.type,2,true)});
            block.projections.push_back({"next_value",native_window_reference(lead.type,3,true)});
            auto output_schema=schema;output_schema.push_back({4,"n",{},false});output_schema.push_back({5,"previous",lag.type,true});output_schema.push_back({6,"next_value",lead.type,true});
            const auto output=directory/"lag-output.parquet";
            write_native_query_fixture(query,"lag_input",fixed,source,output_schema,output);
            const auto expected="SELECT *,ROW_NUMBER() OVER(ORDER BY id) n,LAG(v,step,'fallback') OVER(ORDER BY id) previous,LEAD(v) OVER(ORDER BY id) AS next_value FROM read_parquet("+sql_string(source.string())+")";
            const auto actual="SELECT * FROM read_parquet("+sql_string(output.string())+")";
            require(executor.query("("+actual+" EXCEPT ALL ("+expected+")) UNION ALL (("+expected+") EXCEPT ALL "+actual+")").rows==0,"LAG/LEAD dynamic offset/NULL/default/shared ranking/chunk mismatch");
            require(executor.query(actual+" WHERE id=0 AND previous IS NULL AND next_value='text-1'").rows==1,"NULL offset incorrectly selected default");
            require(executor.query(actual+" WHERE id=1 AND previous='fallback'").rows==1 && executor.query(actual+" WHERE id=5999 AND next_value IS NULL").rows==1,"partition boundary default mismatch");
        }
        {
            const LogicalSchema schema{{1,"k",{LogicalTypeId::Integer},false},{2,"v",{LogicalTypeId::Decimal,38,2},true},{3,"text",{LogicalTypeId::Varchar},true}};
            const auto file=directory/"empty-native.parquet";
            NativeQuery query;query.native_root=1;query.relational=LogicalPlan{};
            NativeQueryInput seed;seed.kind=NativeQueryInputKind::Values;seed.alias="empty";seed.schema=schema;
            seed.rows={{cast_expression(integer_expression(0),{LogicalTypeId::Integer}),null_expression(schema[1].type),null_expression({LogicalTypeId::Varchar})}};
            NativeQueryBlock block;block.inputs={seed};block.joins={{1,0,0,NativeJoinKind::Inner,{}}};block.join_root=1;
            block.filter=std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::BooleanLiteral,{LogicalTypeId::Boolean},false,0,0,{}, {},0,{}});
            for(const auto &field:schema)block.projections.push_back({field.name,bind_column(1,"empty",schema,field.name)});
            block.output_schema=schema;query.native_blocks={block};
            const auto bind_plan=[&] {
                const auto fragment=decode_native_task_fragment(encode_native_task_fragment(test::fixed_task_fragment(query,{})));
                require(fragment.sources.empty(),"native empty acquired an external input");
                return DuckDBPlan{[fragment](duckdb::Connection &connection) {
                    return restore_native_task(connection,fragment,{});
                }};
            };
            DuckDBExecutor empty_executor(instance);
            {ParquetOutputWriter writer(empty_executor,scalar_storage_schema(schema),{file});empty_executor.query(bind_plan(),[&](duckdb_data_chunk chunk){writer.append(chunk);return true;});writer.finish();}
            require(executor.query("SELECT * FROM read_parquet("+sql_string(file.string())+")").rows==0,"native empty emitted a phantom NULL row");
            auto &aggregate=query.native_blocks.front();aggregate.aggregation=true;
            aggregate.aggregates={{"count_star",{},{}},{"sum",{LogicalTypeId::Decimal,38,2},{bind_column(1,"empty",schema,"v")}}};
            test::query_outputs(query,{{"n",test::aggregate_reference({},1,false)},{"total",test::aggregate_reference({LogicalTypeId::Decimal,38,2},2)}});
            aggregate.output_schema={{10,"n",{},false},{11,"total",{LogicalTypeId::Decimal,38,2},true}};
            const auto output=directory/"empty-native-aggregate.parquet";
            {ParquetOutputWriter writer(empty_executor,scalar_storage_schema(aggregate.output_schema),{output});empty_executor.query(bind_plan(),[&](duckdb_data_chunk chunk){writer.append(chunk);return true;});writer.finish();}
            const auto actual="SELECT * FROM read_parquet("+sql_string(output.string())+")";
            const auto expected="SELECT 0::BIGINT n,NULL::DECIMAL(38,2) total";
            require(executor.query("("+actual+" EXCEPT ALL ("+expected+")) UNION ALL (("+expected+") EXCEPT ALL "+actual+")").rows==0,"empty global aggregate changed its sole initial row");
        }


        {
            const auto source=directory/"null-safe.parquet",output=directory/"null-safe-output.parquet";
            executor.query("COPY (SELECT a.v::INTEGER AS a,b.v::INTEGER AS b FROM (VALUES (NULL),(1),(2),(1)) a(v) CROSS JOIN (VALUES (NULL),(1),(2)) b(v)) TO "+sql_string(source.string())+" (FORMAT PARQUET)");
            const LogicalSchema schema{{1,"a",{LogicalTypeId::Integer},true},{2,"b",{LogicalTypeId::Integer},true}};
            const TableDefinition fixed({source},schema);auto query=test::scan_query_fixture("null_safe",fixed);
            auto distinct=scalar_expression("distinct_from",{test::query_column(query,1,"a"),test::query_column(query,1,"b")});
            test::query_outputs(query,{{"different",distinct},{"same",scalar_expression("not",{distinct})}});
            const LogicalSchema output_schema{{1,"different",{LogicalTypeId::Boolean},false},{2,"same",{LogicalTypeId::Boolean},false}};
            write_native_query_fixture(query,"null_safe",fixed,source,output_schema,output);
            auto actual="SELECT * FROM read_parquet("+sql_string(output.string())+")";
            auto expected="SELECT a IS DISTINCT FROM b,a IS NOT DISTINCT FROM b FROM read_parquet("+sql_string(source.string())+")";
            require(executor.query("("+actual+" EXCEPT ALL ("+expected+")) UNION ALL (("+expected+") EXCEPT ALL "+actual+")").rows==0,"NULL-safe truth table/duplicates mismatch");
        }
        {
            const auto source=directory/"null-if.parquet",output=directory/"null-if-output.parquet";
            executor.query("COPY (SELECT i::INTEGER AS id,CASE WHEN i%7=0 THEN NULL ELSE i%4 END::INTEGER AS a,CASE WHEN i%5=0 THEN NULL ELSE i%3 END::BIGINT AS b FROM range(5000) t(i)) TO "+sql_string(source.string())+" (FORMAT PARQUET)");
            const LogicalSchema schema{{1,"id",{LogicalTypeId::Integer},false},{2,"a",{LogicalTypeId::Integer},true},{3,"b",{LogicalTypeId::BigInt},true}};
            LogicalSchema output_schema;std::vector<Expression> expressions;
            auto a=bind_column(1,"s",schema,schema[1].name),b=bind_column(1,"s",schema,schema[2].name);
            expressions={a,scalar_expression("null_if",{a,b}),a,scalar_expression("null_if",{a,a}),scalar_expression("null_if",{integer_expression(2),b})};
            for(const auto &e:expressions)output_schema.push_back({uint32_t(output_schema.size()+1),"f"+std::to_string(output_schema.size()),e->type,e->nullable});
            const TableDefinition fixed({source},schema);
            auto query=test::scan_query_fixture("null_if_input",fixed);
            std::vector<BoundProjection> projections;
            for(size_t i=0;i<expressions.size();++i)projections.push_back({output_schema[i].name,expressions[i]});
            test::query_outputs(query,projections);query.native_blocks.front().output_schema=output_schema;
            const auto fragment=decode_native_task_fragment(encode_native_task_fragment(
                test::fixed_task_fragment(query,{{"null_if_input",fixed}})));
            require(fragment.sources.size()==1,"NULLIF lost its single scan dependency");
            NativeFileInput input;input.port=fragment.sources.front().port;input.locations={source.string()};
            const DuckDBPlan plan{[fragment,input](duckdb::Connection &connection) {
                return restore_native_task(connection,fragment,{input});
            }};
            DuckDBExecutor null_if_executor(instance);
            {ParquetOutputWriter writer(null_if_executor,scalar_storage_schema(output_schema),{output});null_if_executor.query(plan,[&](duckdb_data_chunk chunk){writer.append(chunk);return true;});writer.finish();}
            const auto actual="SELECT * FROM read_parquet("+sql_string(output.string())+")";
            const auto expected="SELECT a,NULLIF(a,b),a,NULLIF(a,a),NULLIF(2::BIGINT,b) FROM read_parquet("+sql_string(source.string())+")";
            require(executor.query("("+actual+" EXCEPT ALL ("+expected+")) UNION ALL (("+expected+") EXCEPT ALL "+actual+")").rows==0,"NULLIF mixed types/NULL/sibling validity/constant vector mismatch");
        }
        {
            const auto source=directory/"extrema.parquet",output=directory/"extrema-output.parquet";
            executor.query("COPY (SELECT i::INTEGER AS id,CASE WHEN i%7=0 THEN NULL ELSE i%4 END::INTEGER AS a,CASE WHEN i%5=0 THEN NULL ELSE i%3 END::BIGINT AS b FROM range(5000) t(i)) TO "+sql_string(source.string())+" (FORMAT PARQUET)");
            const LogicalSchema schema{{1,"id",{LogicalTypeId::Integer},false},{2,"a",{LogicalTypeId::Integer},true},{3,"b",{LogicalTypeId::BigInt},true}};
            LogicalSchema output_schema;std::vector<Expression> expressions;
            auto a=bind_column(1,"s",schema,schema[1].name),b=bind_column(1,"s",schema,schema[2].name);
            for(const auto &name:{"greatest","least"}){
                expressions.push_back(scalar_expression(name,{a,b}));expressions.push_back(scalar_expression(name,{a,b,integer_expression(2)}));expressions.push_back(scalar_expression(name,{null_expression({}),null_expression({})}));
            }
            for(const auto &e:expressions)output_schema.push_back({uint32_t(output_schema.size()+1),"f"+std::to_string(output_schema.size()),e->type,e->nullable});
            const TableDefinition fixed({source},schema);auto query=test::scan_query_fixture("extrema_input",fixed);
            std::vector<BoundProjection> projections;
            for(size_t i=0;i<expressions.size();++i)projections.push_back({output_schema[i].name,expressions[i]});
            test::query_outputs(query,projections);
            write_native_query_fixture(query,"extrema_input",fixed,source,output_schema,output);
            const auto actual="SELECT * FROM read_parquet("+sql_string(output.string())+")";
            const auto expected="SELECT greatest(a,b),greatest(a,b,2),NULL::BIGINT,least(a,b),least(a,b,2),NULL::BIGINT FROM read_parquet("+sql_string(source.string())+")";
            require(executor.query("("+actual+" EXCEPT ALL ("+expected+")) UNION ALL (("+expected+") EXCEPT ALL "+actual+")").rows==0,"extremum NULL/constant/mixed widths/multiple chunks mismatch");
        }
        {
            const auto source=directory/"multi-count.parquet",output=directory/"multi-count-output.parquet";
            executor.query("COPY (SELECT i%3::BIGINT AS g,CASE WHEN i%7=0 THEN NULL ELSE i%5 END::BIGINT AS a,CASE WHEN i%11=0 THEN NULL ELSE 'v'||CAST(i%4 AS VARCHAR) END AS b FROM range(5000) t(i)) TO "+sql_string(source.string())+" (FORMAT PARQUET)");
            const LogicalSchema schema{{1,"g",{},false},{2,"a",{},true},{3,"b",{LogicalTypeId::Varchar},true}};
            const TableDefinition fixed({source},schema);
            auto query=test::scan_query_fixture("multi_count",fixed);
            const auto g=test::query_column(query,1,"g"),a=test::query_column(query,1,"a"),b=test::query_column(query,1,"b");
            auto &block=query.native_blocks.front();block.aggregation=true;block.groups={g};
            block.aggregates={{"count",{}, {a,b}},{"count",{}, {a,b},true},{"count_star",{},{}},{"count",{}, {a}}};
            std::vector<BoundProjection> projections{{"g",g}};
            const std::vector<std::string> names{"n","ndv","star","single"};
            for(size_t i=0;i<names.size();++i)projections.push_back({names[i],test::aggregate_reference({},i+1,false)});
            test::query_outputs(query,projections);
            block.output_schema={{1,"g",{},false},{2,"n",{},false},{3,"ndv",{},false},{4,"star",{},false},{5,"single",{},false}};
            const auto fragment=decode_native_task_fragment(encode_native_task_fragment(
                test::fixed_task_fragment(query,{{"multi_count",fixed}})));
            require(fragment.sources.size()==1,"multi-count lost its single scan dependency");
            NativeFileInput input;input.port=fragment.sources.front().port;input.locations={source.string()};
            const DuckDBPlan plan{[fragment,input](duckdb::Connection &connection) {
                return restore_native_task(connection,fragment,{input});
            }};
            DuckDBExecutor count_executor(instance);
            {ParquetOutputWriter writer(count_executor,fragment.output_schema,{output});count_executor.query(plan,[&](duckdb_data_chunk chunk){writer.append(chunk);return true;});writer.finish();}
            const auto actual="SELECT * FROM read_parquet("+sql_string(output.string())+")";
            const auto expected="SELECT g,COUNT(*) FILTER(WHERE a IS NOT NULL AND b IS NOT NULL),COUNT(DISTINCT (a,b)) FILTER(WHERE a IS NOT NULL AND b IS NOT NULL),COUNT(*),COUNT(a) FROM read_parquet("+sql_string(source.string())+") GROUP BY g";
            require(executor.query("("+actual+" EXCEPT ALL ("+expected+")) UNION ALL (("+expected+") EXCEPT ALL "+actual+")").rows==0,"multi-count NULL/duplicate/multiple chunks/independent domains mismatch");
        }
        {
            const auto source=directory/"window-multi-count.parquet";
            executor.query("COPY (SELECT i::BIGINT AS id,i%3::BIGINT AS g,CASE WHEN i%7=0 THEN NULL ELSE i%5 END::SMALLINT AS a,CASE WHEN i%11=0 THEN NULL ELSE 'v'||CAST(i%4 AS VARCHAR) END AS b FROM range(5000) t(i)) TO "+sql_string(source.string())+" (FORMAT PARQUET)");
            const LogicalSchema schema{{1,"id",{},false},{2,"g",{},false},{3,"a",{LogicalTypeId::SmallInt},true},{4,"b",{LogicalTypeId::Varchar},true}};
            for(int mode=0;mode<6;++mode){
                const TableDefinition fixed({source},schema);
                auto query=test::scan_query_fixture("window_multi_count",fixed);
                const auto id=test::query_column(query,1,"id"),g=test::query_column(query,1,"g"),a=test::query_column(query,1,"a"),b=test::query_column(query,1,"b");
                auto &block=query.native_blocks.front();
                const std::vector<std::string> names{"n","zero","star","single"};
                const std::vector<std::vector<Expression>> arguments{{a,b},{a,null_expression({LogicalTypeId::Varchar})},{},{a}};
                for(size_t i=0;i<names.size();++i) {
                    NativeQueryWindow window;window.function=i==2?"count_star":"count";window.type={};window.arguments=arguments[i];window.partitions={g};
                    window.end=NativeWindowBoundary::UnboundedFollowing;
                    if(mode==1 || mode==3 || mode==4)window.order={{id,false,false}};
                    if(mode==2){window.order={{a,false,true}};window.frame_unit=NativeWindowFrameUnit::Range;}
                    if(mode==1 || mode==2)window.end=NativeWindowBoundary::CurrentRow;
                    if(mode==3){window.start=NativeWindowBoundary::Preceding;window.end=NativeWindowBoundary::Following;window.start_offset=1;window.end_offset=1;}
                    if(mode==4){window.start=NativeWindowBoundary::Following;window.end=NativeWindowBoundary::Following;window.start_offset=2;window.end_offset=3;}
                    block.windows.push_back(std::move(window));
                    BoundExpression reference{ExpressionKind::Scalar,{},false};reference.name="__lemo_native_window";reference.integer=i+1;
                    block.projections.push_back({names[i],std::make_shared<const BoundExpression>(reference)});
                    block.output_schema.push_back({static_cast<uint32_t>(block.output_schema.size()+1),names[i],{},false});
                }
                const auto fragment=decode_native_task_fragment(encode_native_task_fragment(
                    test::fixed_task_fragment(query,{{"window_multi_count",fixed}})));
                require(fragment.sources.size()==1,"window multi-count lost its single scan dependency");
                NativeFileInput input;input.port=fragment.sources.front().port;input.empty=mode==5;
                if(!input.empty)input.locations={source.string()};
                const DuckDBPlan plan{[fragment,input](duckdb::Connection &connection) {
                    return restore_native_task(connection,fragment,{input});
                }};
                DuckDBExecutor count_executor(instance);
                const auto output=directory/("window-multi-count-"+std::to_string(mode)+".parquet");
                {ParquetOutputWriter writer(count_executor,fragment.output_schema,{output});count_executor.query(plan,[&](duckdb_data_chunk chunk){writer.append(chunk);return true;});writer.finish();}
                std::string spec="PARTITION BY g";
                if(mode==1)spec+=" ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW";
                if(mode==2)spec+=" ORDER BY a NULLS FIRST RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW";
                if(mode==3)spec+=" ORDER BY id ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING";
                if(mode==4)spec+=" ORDER BY id ROWS BETWEEN 2 FOLLOWING AND 3 FOLLOWING";
                const auto actual="SELECT * FROM read_parquet("+sql_string(output.string())+")";
                const auto expected="SELECT *,COUNT(CASE WHEN a IS NOT NULL AND b IS NOT NULL THEN (a,b) END) OVER("+spec+"),0::BIGINT,COUNT(*) OVER("+spec+"),COUNT(a) OVER("+spec+") FROM read_parquet("+sql_string(source.string())+")"+(mode==5?" WHERE FALSE":"");
                require(executor.query("("+actual+" EXCEPT ALL ("+expected+")) UNION ALL (("+expected+") EXCEPT ALL "+actual+")").rows==0,"window multi-count frame/NULL/duplicate/chunk/empty mismatch");
            }
        }
        {
            const auto source=directory/"regression-means.parquet";
            executor.query("COPY (SELECT i::BIGINT id,CASE i%6 WHEN 0 THEN 1 WHEN 1 THEN 2 WHEN 2 THEN 3 WHEN 3 THEN 1 WHEN 4 THEN NULL ELSE 999 END::DOUBLE y,CASE i%6 WHEN 2 THEN 3 WHEN 4 THEN 999 WHEN 5 THEN NULL ELSE 1 END::DOUBLE x FROM range(5000) t(i)) TO "+sql_string(source.string())+" (FORMAT PARQUET)");
            const LogicalSchema schema{{1,"id",{},false},{2,"y",{LogicalTypeId::Double},true},{3,"x",{LogicalTypeId::Double},true}};
            for(int mode=0;mode<6;++mode){
                const auto output=directory/("regression-means-"+std::to_string(mode)+".parquet");
                const TableDefinition fixed({source},schema);
                auto query=test::scan_query_fixture("statistics_input",fixed);
                auto &block=query.native_blocks.front();const bool moving=mode==3 || mode==5;block.aggregation=!moving;
                const auto left=test::query_column(query,1,"y"),right=mode==2?null_expression({LogicalTypeId::Double}):test::query_column(query,1,"x");
                block.aggregates={{"regr_avgx",{LogicalTypeId::Double},{left,right},mode==1},{"regr_avgy",{LogicalTypeId::Double},{left,right},mode==1}};
                std::vector<BoundProjection> projections=moving?block.projections:std::vector<BoundProjection>{};
                if(moving) {
                    for(const auto &aggregate:block.aggregates) {
                        NativeQueryWindow window;window.function=aggregate.function;window.type=aggregate.type;window.arguments=aggregate.arguments;
                        window.order={{test::query_column(query,1,"id"),false,false}};
                        window.start=NativeWindowBoundary::Preceding;window.end=NativeWindowBoundary::Following;
                        window.start_offset=1;window.end_offset=1;block.windows.push_back(std::move(window));
                    }
                    block.aggregates.clear();
                }
                const auto reference=[&](uint32_t slot)->Expression {
                    if(!moving)return test::aggregate_reference({LogicalTypeId::Double},slot);
                    BoundExpression value{ExpressionKind::Scalar,{LogicalTypeId::Double},true};value.name="__lemo_native_window";value.integer=slot;
                    return std::make_shared<const BoundExpression>(value);
                };
                projections.push_back({"mx",reference(1)});projections.push_back({"my",reference(2)});
                test::query_outputs(query,projections);
                const auto fragment=decode_native_task_fragment(encode_native_task_fragment(
                    test::fixed_task_fragment(query,{{"statistics_input",fixed}})));
                require(fragment.sources.size()<=1,"statistics fixture acquired an intermediate source");
                std::vector<NativeFileInput> inputs;
                for(const auto &input:fragment.sources)inputs.push_back({input.port,mode>=4?std::vector<std::string>{}:std::vector<std::string>{source.string()},mode>=4});
                const DuckDBPlan plan{[fragment,inputs](duckdb::Connection &connection) {
                    return restore_native_task(connection,fragment,inputs);
                }};
                DuckDBExecutor statistics_executor(instance);
                ParquetOutputWriter writer(statistics_executor,fragment.output_schema,{output});statistics_executor.query(plan,[&](duckdb_data_chunk chunk){writer.append(chunk);return true;});writer.finish();
                const auto actual="SELECT * FROM read_parquet("+sql_string(output.string())+")";
                std::string expected;
                if(mode==3 || mode==5)expected="SELECT *,AVG(CASE WHEN y IS NOT NULL AND x IS NOT NULL THEN x END) OVER w AS mx,AVG(CASE WHEN y IS NOT NULL AND x IS NOT NULL THEN y END) OVER w AS my FROM read_parquet("+sql_string(source.string())+")"+(mode==5?" WHERE FALSE":"")+" WINDOW w AS (ORDER BY id ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING)";
                else expected="SELECT AVG(x) AS mx,AVG(y) AS my FROM (SELECT "+std::string(mode==1?"DISTINCT ":"")+"x,y FROM read_parquet("+sql_string(source.string())+") WHERE x IS NOT NULL AND y IS NOT NULL"+(mode==2 || mode==4?" AND FALSE":"")+") p";
                if(moving) {
                    const auto actual_input="SELECT id,y,x FROM ("+actual+")";
                    const auto expected_input="SELECT id,y,x FROM ("+expected+")";
                    require(executor.query("("+actual_input+" EXCEPT ALL "+expected_input+") UNION ALL ("+expected_input+" EXCEPT ALL "+actual_input+")").rows==0,"regression moving frame changed input rows or identities");
                }
                const auto predicate="(a.mx IS NULL)<>(e.mx IS NULL) OR (a.my IS NULL)<>(e.my IS NULL) OR ABS(a.mx-e.mx)>1e-12 OR ABS(a.my-e.my)>1e-12";
                require(executor.query("SELECT 1 FROM ("+actual+") a "+std::string(mode==3 || mode==5?"JOIN (":"CROSS JOIN (")+expected+") e"+(mode==3 || mode==5?" USING(id)":"")+" WHERE "+predicate).rows==0,"regression pair mean formula/NULL/distinct/chunk/frame mismatch");
                require(executor.query(actual).rows==(mode==3?5000:mode==5?0:1),"regression means empty domain cardinality");
            }
        }
        {
            const auto source=directory/"covariance.parquet";
            executor.query("COPY (SELECT i::BIGINT AS id,CASE WHEN i%7=0 THEN NULL ELSE i%17 END::DOUBLE AS a,CASE WHEN i%11=0 THEN NULL ELSE 2*(i%17) END::DOUBLE AS b FROM range(5000) t(i)) TO "+sql_string(source.string())+" (FORMAT PARQUET)");
            const LogicalSchema schema{{1,"id",{},false},{2,"a",{LogicalTypeId::Double},true},{3,"b",{LogicalTypeId::Double},true}};
            for(int mode=0;mode<6;++mode){
                const auto output=directory/("covariance-"+std::to_string(mode)+".parquet");
                const TableDefinition fixed({source},schema);
                auto query=test::scan_query_fixture("statistics_input",fixed);
                auto &block=query.native_blocks.front();const bool moving=mode==3 || mode==5;block.aggregation=!moving;
                const auto left=test::query_column(query,1,"a"),right=mode==2?null_expression({LogicalTypeId::Double}):test::query_column(query,1,"b");
                block.aggregates={{"covar_samp",{LogicalTypeId::Double},{left,right},mode==1},{"covar_pop",{LogicalTypeId::Double},{left,right},mode==1},
                    {"corr",{LogicalTypeId::Double},{left,right},mode==1},{"corr",{LogicalTypeId::Double},{left,cast_expression(integer_expression(1),{LogicalTypeId::Double})}}};
                std::vector<BoundProjection> projections=moving?block.projections:std::vector<BoundProjection>{};
                if(moving) {
                    for(const auto &aggregate:block.aggregates) {
                        NativeQueryWindow window;window.function=aggregate.function;window.type=aggregate.type;window.arguments=aggregate.arguments;
                        window.order={{test::query_column(query,1,"id"),false,false}};
                        window.start=NativeWindowBoundary::Preceding;window.end=NativeWindowBoundary::Following;
                        window.start_offset=1;window.end_offset=1;block.windows.push_back(std::move(window));
                    }
                    block.aggregates.clear();
                }
                const auto reference=[&](uint32_t slot)->Expression {
                    if(!moving)return test::aggregate_reference({LogicalTypeId::Double},slot);
                    BoundExpression value{ExpressionKind::Scalar,{LogicalTypeId::Double},true};value.name="__lemo_native_window";value.integer=slot;
                    return std::make_shared<const BoundExpression>(value);
                };
                const auto nan=std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::DoubleLiteral,{LogicalTypeId::Double},false,0,0,{},"NaN",0,{}});
                // The retained contract returns NULL for undefined correlation.
                const auto correlation=[&](uint32_t slot){return scalar_expression("null_if",{reference(slot),nan});};
                projections.push_back({"samp",reference(1)});projections.push_back({"pop",reference(2)});
                projections.push_back({"corr",correlation(3)});projections.push_back({"zero_corr",correlation(4)});
                test::query_outputs(query,projections);
                const auto fragment=decode_native_task_fragment(encode_native_task_fragment(
                    test::fixed_task_fragment(query,{{"statistics_input",fixed}})));
                require(fragment.sources.size()<=1,"statistics fixture acquired an intermediate source");
                std::vector<NativeFileInput> inputs;
                for(const auto &input:fragment.sources)inputs.push_back({input.port,mode>=4?std::vector<std::string>{}:std::vector<std::string>{source.string()},mode>=4});
                const DuckDBPlan plan{[fragment,inputs](duckdb::Connection &connection) {
                    return restore_native_task(connection,fragment,inputs);
                }};
                DuckDBExecutor statistics_executor(instance);
                ParquetOutputWriter writer(statistics_executor,fragment.output_schema,{output});statistics_executor.query(plan,[&](duckdb_data_chunk chunk){writer.append(chunk);return true;});writer.finish();
                const auto actual="SELECT * FROM read_parquet("+sql_string(output.string())+")";
                // y=2*x: independent two-pass formula, never a covariance oracle.
                std::string valid="SELECT "+std::string(mode==1?"DISTINCT ":"")+"a,b FROM read_parquet("+sql_string(source.string())+") WHERE a IS NOT NULL AND b IS NOT NULL";
                if(mode==2 || mode==4)valid+=" AND FALSE";
                const auto formula="WITH v AS ("+valid+"), m AS (SELECT AVG(a) AS mean FROM v) SELECT SUM((a-mean)*(a-mean))*2/NULLIF(COUNT(*)-1,0) AS samp,SUM((a-mean)*(a-mean))*2/NULLIF(COUNT(*),0) AS pop,CASE WHEN COUNT(*)>1 AND SUM((a-mean)*(a-mean))>0 THEN 1::DOUBLE ELSE NULL END AS corr,NULL::DOUBLE AS zero_corr FROM v,m";
                if(mode!=3 && mode!=5){
                    require(executor.query("SELECT 1 FROM ("+actual+") a, ("+formula+") e WHERE (a.samp IS NULL)<>(e.samp IS NULL) OR (a.pop IS NULL)<>(e.pop IS NULL) OR ABS(a.samp-e.samp)>1e-9 OR ABS(a.pop-e.pop)>1e-9 OR (a.corr IS NULL)<>(e.corr IS NULL) OR ABS(a.corr-e.corr)>1e-9 OR a.zero_corr IS NOT NULL").rows==0,"covariance independent formula/NULL/empty/distinct/chunk mismatch");
                    require(executor.query(actual).rows==1,"empty covariance must retain one global row");
                }else{
                    const auto expected="SELECT *,COVAR_SAMP(a,b) OVER w AS samp,COVAR_POP(a,b) OVER w AS pop,NULLIF(CORR(a,b) OVER w,'NaN'::DOUBLE) AS corr,NULL::DOUBLE AS zero_corr FROM read_parquet("+sql_string(source.string())+")"+(mode==5?" WHERE FALSE":"")+" WINDOW w AS (ORDER BY id ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING)";
                    const auto actual_input="SELECT id,a,b FROM ("+actual+")";
                    const auto expected_input="SELECT id,a,b FROM ("+expected+")";
                    require(executor.query("("+actual_input+" EXCEPT ALL "+expected_input+") UNION ALL ("+expected_input+" EXCEPT ALL "+actual_input+")").rows==0,"covariance moving frame changed input rows or identities");
                    require(executor.query("SELECT 1 FROM ("+actual+") a JOIN ("+expected+") e USING(id) WHERE (a.samp IS NULL)<>(e.samp IS NULL) OR (a.pop IS NULL)<>(e.pop IS NULL) OR ABS(a.samp-e.samp)>1e-9 OR ABS(a.pop-e.pop)>1e-9 OR (a.corr IS NULL)<>(e.corr IS NULL) OR ABS(a.corr-e.corr)>1e-9 OR a.zero_corr IS NOT NULL").rows==0 && executor.query(actual).rows==(mode==5?0:5000),"covariance moving frame/chunk/NULL mismatch");
                }
            }
        }
        {
            const auto source=directory/"concat-ws.parquet",output=directory/"concat-ws-output.parquet";
            executor.query("COPY (SELECT CASE WHEN i%5=0 THEN NULL ELSE '💠' END::VARCHAR AS sep,CASE WHEN i%3=0 THEN NULL ELSE '你好' END::VARCHAR AS a,CASE WHEN i%7=0 THEN NULL ELSE '' END::VARCHAR AS b FROM range(5000) t(i)) TO "+sql_string(source.string())+" (FORMAT PARQUET)");
            const LogicalSchema schema{{1,"sep",{LogicalTypeId::Varchar},true},{2,"a",{LogicalTypeId::Varchar},true},{3,"b",{LogicalTypeId::Varchar},true}};
            LogicalSchema output_schema;std::vector<Expression> expressions;
            auto literal=[](std::string s){return std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::TextLiteral,{LogicalTypeId::Varchar},false,0,0,{},std::move(s),0,{}});};
            auto sep=bind_column(1,"s",schema,schema[0].name),a=bind_column(1,"s",schema,schema[1].name),b=bind_column(1,"s",schema,schema[2].name);
            expressions={scalar_expression("concat_ws",{sep,a,b,literal("x")}),scalar_expression("concat_ws",{literal("|"),a,b,literal("")}),scalar_expression("concat_ws",{sep}),scalar_expression("concat_ws",{literal("|"),null_expression({LogicalTypeId::Varchar}),null_expression({LogicalTypeId::Varchar})})};
            for(const auto &e:expressions)output_schema.push_back({uint32_t(output_schema.size()+1),"f"+std::to_string(output_schema.size()),e->type,e->nullable});
            const TableDefinition fixed({source},schema);auto query=test::scan_query_fixture("concat_input",fixed);
            std::vector<BoundProjection> projections;
            for(size_t i=0;i<expressions.size();++i)projections.push_back({output_schema[i].name,expressions[i]});
            test::query_outputs(query,projections);
            write_native_query_fixture(query,"concat_input",fixed,source,output_schema,output);
            const auto actual="SELECT * FROM read_parquet("+sql_string(output.string())+")";
            const auto expected="SELECT concat_ws(sep,a,b,'x'),concat_ws('|',a,b,''),CASE WHEN sep IS NULL THEN NULL ELSE '' END,'' FROM read_parquet("+sql_string(source.string())+")";
            require(executor.query("("+actual+" EXCEPT ALL ("+expected+")) UNION ALL (("+expected+") EXCEPT ALL "+actual+")").rows==0,"CONCAT_WS separator/NULL/empty/UTF8/multiple chunks mismatch");
        }


        {
            const auto build=directory/"anti-build.parquet";
            executor.query("COPY (SELECT k::BIGINT k,v::BIGINT v FROM (VALUES (1,10),(1,10),(2,7),(NULL,8),(3,90)) t(k,v)) TO "+sql_string(build.string())+" (FORMAT PARQUET)");
            for(unsigned copies:{1u,800u}){
            const auto probe=directory/("semi-anti-probe-"+std::to_string(copies)+".parquet");
            executor.query("COPY (SELECT k::BIGINT k,v::BIGINT v FROM (VALUES (1,5),(1,20),(4,6),(NULL,100)) t(k,v),range("+std::to_string(copies)+")) TO "+sql_string(probe.string())+" (FORMAT PARQUET)");
            const LogicalSchema schema{{1,"k",{},true},{2,"v",{},true}};
            for(unsigned mode=0;mode<3;++mode){
                const bool right=mode==1,semi=mode==2;
                const auto left=right?build:probe,r=right?probe:build,output=directory/(std::string(semi?"semi-residual-":right?"anti-right-":"anti-left-")+std::to_string(copies)+".parquet");
                const TableCatalog sources{{"anti_left",TableDefinition({left},schema)},{"anti_right",TableDefinition({r},schema)}};
                auto query=test::scan_query_fixture("anti_left",sources.at("anti_left"));query.native_root=2;
                query.relational->relations.push_back({2,"anti_right","s",TableDefinition({},schema)});
                auto owner=query.native_blocks.front();owner.inputs.front().source=right?2:1;
                auto inner=owner;inner.inputs.front().source=right?1:2;inner.parent=2;
                const auto outer=[&](const std::string &name) {
                    BoundExpression reference{ExpressionKind::Scalar,{},true};reference.name="__lemo_native_outer_ref";reference.integer=1;
                    reference.children={bind_column(1,"s",schema,name)};return std::make_shared<const BoundExpression>(reference);
                };
                inner.filter=boolean_expression(ExpressionKind::And,{
                    comparison_expression("=",outer("k"),bind_column(1,"s",schema,"k")),
                    comparison_expression(">",bind_column(1,"s",schema,"v"),outer("v"))});
                owner.subqueries={{NativeQuerySubqueryKind::Exists,1,{}}};
                BoundExpression exists{ExpressionKind::Scalar,{LogicalTypeId::Boolean},false};exists.name="__lemo_native_subquery";exists.integer=1;
                const auto matched=std::make_shared<const BoundExpression>(exists);
                owner.filter=semi?matched:scalar_expression("not",{matched});
                query.native_blocks={std::move(inner),std::move(owner)};
                const auto fragment=decode_native_task_fragment(encode_native_task_fragment(test::fixed_task_fragment(query,sources)));
                require(fragment.sources.size()==2,"Semi/Anti residual lost a source domain");
                std::vector<NativeFileInput> inputs;
                for(const auto &input:fragment.sources) {
                    require(input.identity=="anti_left" || input.identity=="anti_right","Semi/Anti residual lost source identity");
                    const auto file=input.identity=="anti_left"?left:r;inputs.push_back({input.port,{file.string(),file.string()}});
                }
                const DuckDBPlan plan{[fragment,inputs](duckdb::Connection &connection) {
                    return restore_native_task(connection,fragment,inputs);
                }};
                DuckDBExecutor anti_executor(instance);
                {ParquetOutputWriter writer(anti_executor,scalar_storage_schema(schema),{output});anti_executor.query(plan,[&](duckdb_data_chunk chunk){writer.append(chunk);return true;});writer.finish();}
                const auto actual="SELECT * FROM read_parquet("+sql_string(output.string())+")";
                std::string expected=semi?"SELECT * FROM (VALUES (1::BIGINT,5::BIGINT),(1,5)) t(k,v)":"SELECT * FROM (VALUES (1::BIGINT,20::BIGINT),(1,20),(4,6),(4,6),(NULL,100),(NULL,100)) t(k,v)";
                expected="SELECT bag.* FROM ("+expected+") bag,range("+std::to_string(copies)+")";
                require(executor.query("("+actual+" EXCEPT ALL ("+expected+")) UNION ALL (("+expected+") EXCEPT ALL "+actual+")").rows==0,"Semi/Anti residual changed duplicate row matching");
            }
            }
        }

        const auto left_file = (directory / "left.parquet").string();
        const auto right_file = (directory / "right.parquet").string();
        executor.query("COPY (SELECT k::BIGINT k FROM (VALUES (1),(1),(2),(NULL)) t(k)) TO " + sql_string(left_file) + " (FORMAT PARQUET)");
        executor.query("COPY (SELECT k::BIGINT k FROM (VALUES (1),(1),(3),(NULL)) t(k)) TO " + sql_string(right_file) + " (FORMAT PARQUET)");
        const LogicalSchema schema{{17, "k", {}, true}};
        {
            // Arithmetic, narrowing CAST and the final aggregate projection
            // stay in one native fragment, without intermediate files.
            const TableDefinition source({left_file},schema);
            auto query=test::scan_query_fixture("fused_contract",source);
            auto value=arithmetic_expression(ExpressionKind::Add,test::query_column(query,1,"k"),integer_expression(1));
            value=cast_expression(value,{LogicalTypeId::Decimal,7,2});
            const LogicalSchema result_schema{{19,"s",{LogicalTypeId::Decimal,38,2},true}};
            auto &block=query.native_blocks.front();block.aggregation=true;
            block.aggregates={{"sum",result_schema[0].type,{value}}};
            test::query_outputs(query,{{"s",test::aggregate_reference(result_schema[0].type,1)}});
            block.output_schema=result_schema;
            const auto fragment=decode_native_task_fragment(encode_native_task_fragment(
                test::fixed_task_fragment(query,{{"fused_contract",source}})));
            require(fragment.sources.size()==1,"fused arithmetic acquired an intermediate input");
            NativeFileInput input;input.port=fragment.sources.front().port;input.locations={left_file};
            const DuckDBPlan plan{[fragment,input](duckdb::Connection &connection) {
                return restore_native_task(connection,fragment,{input});
            }};
            DuckDBExecutor fused_executor(instance);
            std::string actual;
            const auto stats=fused_executor.query(plan,[&](duckdb_data_chunk chunk){
                validate_chunk(chunk,result_schema);
                auto &native=*reinterpret_cast<duckdb::DataChunk *>(chunk);
                require(native.size()==1,"fused aggregate emitted multiple rows in a chunk");
                actual=native.GetValue(0,0).ToString();return true;
            });
            require(stats.rows==1 && actual=="7.00","fused arithmetic/CAST/SUM changed result or cardinality");
        }
}

}
