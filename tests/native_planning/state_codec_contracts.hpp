#include <iostream>
#include <duckdb/common/serializer/memory_stream.hpp>
#include <duckdb/common/serializer/binary_serializer.hpp>
#include <duckdb/common/serializer/binary_deserializer.hpp>
#include <duckdb/common/extension_type_info.hpp>
#include <chrono>
#include <iostream>
#pragma once
// Codec contracts retained on the current PP pipeline test entry point.
#include "cspark/native_planning/state.hpp"
#include "cspark/native_planning/distribution.hpp"
#include <duckdb/parser/parser.hpp>
#include <duckdb/parser/query_node/select_node.hpp>
#include <duckdb/parser/tableref/emptytableref.hpp>
#include <duckdb/parser/expression/constant_expression.hpp>
#include <duckdb/parser/expression/function_expression.hpp>
#include <duckdb/parser/statement/select_statement.hpp>
#include <duckdb/parser/statement/logical_plan_statement.hpp>
#include <duckdb/common/types/data_chunk.hpp>
#include <duckdb/common/vector/struct_vector.hpp>
#include <duckdb/common/vector/flat_vector.hpp>
#include <duckdb/common/vector_operations/vector_operations.hpp>
#include <functional>
#include <filesystem>
#include <fstream>
#include <iterator>
#include <algorithm>
#include "cspark/native_planning/task.hpp"
#include "cspark/duckdb/types.hpp"

namespace cspark::test::state_codec_contracts {
namespace d=duckdb;
using Rows=std::vector<std::vector<std::string>>;
inline void require(bool ok, const std::string &message) { if (!ok) throw std::runtime_error(message); }
inline void execute(d::Connection &connection, const std::string &sql) {
    auto result = connection.Query(sql);
    require(!result->HasError(), result->HasError() ? result->GetError() : "query failed");
}
inline d::unique_ptr<d::SQLStatement> parse(d::Connection &connection, const std::string &sql) {
    d::Parser parser(*connection.context); parser.ParseQuery(sql);
    require(parser.statements.size() == 1, "fixture requires one statement");
    return std::move(parser.statements[0]);
}
inline d::unique_ptr<d::QueryNode> query(d::Connection &connection, const std::string &sql) {
    auto statement = parse(connection, sql);
    return std::move(statement->Cast<d::SelectStatement>().node);
}
inline Rows collect(d::QueryResult &result) {
    require(!result.HasError(), result.HasError() ? result.GetError() : "query failed");
    Rows rows;
    while (auto chunk = result.Fetch()) {
        if (!chunk->size()) break;
        for (d::idx_t row = 0; row < chunk->size(); ++row) {
            std::vector<std::string> values;
            for (d::idx_t column = 0; column < chunk->ColumnCount(); ++column) {
                auto value = chunk->GetValue(column, row);
                values.push_back(value.IsNull() ? "<NULL>" : value.ToString());
            }
            rows.push_back(std::move(values));
        }
    }
    require(!result.HasError(), result.HasError() ? result.GetError() : "fetch failed");
    return rows;
}
inline void fails(const std::function<void()> &action, const std::string &message) {
    try { action(); }
    catch (const std::exception &error) {
        require(std::string(error.what()).find(message) != std::string::npos,
            "unexpected error (wanted " + message + "): " + error.what());
        return;
    }
    throw std::runtime_error("expected failure: " + message);
}
inline NativeFragmentSource source_a() {
    return {1, "orders@snapshot-11", {"k", "v", "unused"},
        {d::LogicalType::BIGINT, d::LogicalType::BIGINT, d::LogicalType::VARCHAR}};
}
inline std::vector<NativeFragmentInput> bind_inputs(d::Connection &connection) {
    std::vector<NativeFragmentInput> inputs;
    inputs.push_back({source_a(), query(connection, "SELECT k,v,unused FROM a")});
    return inputs;
}
inline Rows run(d::Connection &connection, const NativeFragment &fragment, const std::vector<NativeFragmentInput> &inputs) {
    auto root=cspark::restore_native_fragment(connection,fragment,inputs);
    auto result=connection.Query(d::make_uniq<d::LogicalPlanStatement>(std::move(root)));
    return collect(*result);
}
inline void setup(d::Connection &connection) {
    execute(connection,"CREATE TABLE a AS SELECT * FROM (VALUES (1::BIGINT,10::BIGINT,'x'),(1,10,'x'),(2,NULL,'y'),(NULL,30,'z'),(3,40,'q')) t(k,v,unused)");
}
struct PackedState {
    d::LogicalType type;
    d::Value scalar;
    std::string metadata;
};
inline PackedState pack_state(d::Connection &connection,const std::string &call,const std::string &filter={}) {
    auto exported=cspark::plan_native_query(connection,parse(connection,
        "SELECT "+call+" EXPORT_STATE FROM cspark_fragment_input_1()"+filter));
    const auto fragment=cspark::serialize_native_fragment(connection,exported);
    require(fragment.state_codec,"native state output did not record I/O capability");
    auto root=cspark::restore_native_fragment(connection,fragment,bind_inputs(connection));
    auto result=connection.Query(d::make_uniq<d::LogicalPlanStatement>(std::move(root)));
    require(!result->HasError(),result->HasError()?result->GetError():"state producer failed");
    auto chunk=result->Fetch();require(chunk && chunk->size()==1,"state producer cardinality");
    auto wire=cspark::encode_native_boundary(*chunk);
    const auto value = wire->GetValue(0,0);
    const auto storage = cspark::native_boundary_storage_type(exported.types[0]);
    require(storage != d::LogicalType::BLOB || exported.types[0].id() == d::LogicalTypeId::BLOB,
        "non-BLOB state used a transport envelope");
    return {exported.types[0], value, cspark::native_boundary_metadata({exported.types[0]})};
}
inline Rows decode_state(d::Connection &connection,const PackedState &state) {
    const auto storage = cspark::native_boundary_storage_type(state.type);
    const auto metadata = state.metadata.empty() ? cspark::native_boundary_metadata({state.type}) : state.metadata;
    cspark::NativeBoundaryDecoder decoder({state.type}, {0}, {metadata});
    d::DataChunk wire;wire.Initialize(d::Allocator::DefaultAllocator(),{storage});
    wire.SetChildCardinality(1);
    wire.SetValue(0,0,state.scalar);
    auto decoded=decoder.decode(wire);
    auto value=decoded->GetValue(0,0);
    if(!state.type.IsAggregateState())return {{value.IsNull()?"<NULL>":value.ToString()}};
    auto node=d::make_uniq<d::SelectNode>();node->from_table=d::make_uniq<d::EmptyTableRef>();
    d::vector<d::unique_ptr<d::ParsedExpression>> args;
    args.push_back(d::ConstantExpression::FromValue(value));
    node->select_list.push_back(d::make_uniq<d::FunctionExpression>(d::Identifier("finalize"),std::move(args)));
    auto statement=d::make_uniq<d::SelectStatement>();statement->node=std::move(node);
    auto result=connection.Query(std::move(statement));return collect(*result);
}
inline void aggregate_state_contracts() {
    std::vector<PackedState> values,invalid;
    std::vector<PackedState> binary_values;
    std::vector<Rows> binary_expected;
    {
        d::DuckDB database(nullptr);d::Connection owner(database);setup(owner);
        cspark::register_native_fragment_source(owner,source_a());
        execute(owner,"PRAGMA disable_optimizer");
        const auto average=pack_state(owner,"avg(v)");
        const auto count=pack_state(owner,"count(v)");
        require(cspark::native_state_type_identity(average.type)!=cspark::native_state_type_identity(count.type),
            "different aggregate states share a PP identity");
        require(cspark::native_state_type_identity(average.type)==cspark::native_state_type_identity(pack_state(owner,"avg(v)").type),
            "same aggregate state changed its PP identity");
        {
            d::MemoryStream bytes;d::BinarySerializer::Serialize(average.type,bytes);
            d::MemoryStream input(bytes.GetData(),bytes.GetPosition());
            d::BinaryDeserializer decoder(input);decoder.Begin();
            const auto restored=d::LogicalType::Deserialize(decoder);decoder.End();
            require(restored.EqualsIncludingCollation(average.type) &&
                cspark::native_state_type_identity(restored)==cspark::native_state_type_identity(average.type),
                "native type roundtrip reordered state identity");
            auto changed=d::make_uniq<d::ExtensionTypeInfo>(*average.type.GetExtensionInfo());
            changed->properties["function_name"]=d::Value("count");
            require(cspark::native_state_type_identity(average.type.WithExtensionInfo(std::move(changed)))!=
                cspark::native_state_type_identity(average.type),"state identity discarded function metadata");
        }
        require(cspark::native_boundary_storage_type(count.type) == d::LogicalType::BIGINT,
            "scalar count state still uses a BLOB envelope");
        require(count.scalar.type() == d::LogicalType::BIGINT,
            "scalar state performed per-value serialization");
        fails([&] { cspark::NativeBoundaryDecoder decoder({count.type}, {0}, {std::string()}); }, "metadata");
        auto missing_file = cspark::NativeBoundaryDecoder({count.type}, {0}, {});
        d::DataChunk raw; raw.Initialize(d::Allocator::DefaultAllocator(), {d::LogicalType::BIGINT});
        raw.SetCardinality(1); raw.SetValue(0, 0, d::Value::BIGINT(4));
        fails([&] { (void)missing_file.decode(raw); }, "no verified file");
        fails([&] { (void)cspark::decode_native_boundary(raw, {count.type}); }, "verified file metadata");
        // Dictionary selection, NULL and constant buffers cross the scalar
        // boundary without converting values to strings or one-row vectors.
        d::DataChunk numbers; numbers.Initialize(d::Allocator::DefaultAllocator(), {d::LogicalType::BIGINT});
        numbers.SetChildCardinality(8);
        for (d::idx_t row = 0; row < 8; ++row)
            numbers.SetValue(0, row, row ? d::Value::BIGINT(int64_t(row)) : d::Value(d::LogicalType::BIGINT));
        d::DataChunk states; states.InitializeEmpty({count.type}); states.SetChildCardinality(8);
        states.data[0].Reinterpret(numbers.data[0]);
        d::SelectionVector selected(3); selected.set_index(0,7); selected.set_index(1,0); selected.set_index(2,4);
        states.Slice(selected,3);
        auto scalar_wire = cspark::encode_native_boundary(states);
        cspark::NativeBoundaryDecoder scalar_decoder({count.type}, {0}, {count.metadata});
        auto scalar_values = scalar_decoder.decode(*scalar_wire);
        require(scalar_values->GetValue(0,0).GetValue<int64_t>() == 7 && scalar_values->GetValue(0,1).IsNull() &&
            scalar_values->GetValue(0,2).GetValue<int64_t>() == 4, "scalar dictionary/NULL state changed");
        d::DataChunk constant; constant.InitializeEmpty({count.type}); constant.SetChildCardinality(16);
        d::Vector constant_numbers(d::Value::BIGINT(9), d::count_t(16));
        constant.data[0].Reinterpret(constant_numbers);
        auto constant_wire = cspark::encode_native_boundary(constant);
        auto constant_values = scalar_decoder.decode(*constant_wire);
        require(constant_values->GetValue(0,15).GetValue<int64_t>() == 9, "scalar constant state changed");
        const auto count_star = pack_state(owner, "count(*)");
        fails([&] { cspark::NativeBoundaryDecoder decoder({count.type}, {0}, {count_star.metadata}); }, "function/type mismatch");
        auto wrong_build = count.metadata;
        const auto build = wrong_build.find(cspark::native_fragment_build_id);
        require(build != std::string::npos, "fixture metadata has no build");
        wrong_build[build] ^= 1;
        fails([&] { cspark::NativeBoundaryDecoder decoder({count.type}, {0}, {wrong_build}); }, "build mismatch");
        fails([&] { cspark::NativeBoundaryDecoder decoder({count.type}, {0}, {count.metadata, count_star.metadata}); }, "function/type mismatch");
        const auto minimum_text=pack_state(owner,"min(repeat(unused,32))");
        require(minimum_text.type.id()==d::LogicalTypeId::VARCHAR &&
            cspark::native_boundary_storage_type(minimum_text.type)==d::LogicalType::VARCHAR,
            "native text state did not retain a VARCHAR column");
        values={average,count,pack_state(owner,"avg(v)"," WHERE false"),pack_state(owner,"count(v)"," WHERE false"),
            minimum_text,pack_state(owner,"max(repeat(unused,32))"),pack_state(owner,"min(repeat(unused,32))"," WHERE false")};
        // Native BLOB values include embedded NUL, non-UTF8 bytes and a
        // non-inlined payload. Keep the oracle in the producer's ordinary
        // aggregate path; decode/finalize happens after its database is gone.
        for (const auto &call : {std::string("min"), std::string("max")}) {
            const auto expression=call+"(CASE WHEN v IS NULL THEN NULL ELSE from_hex('00') || CAST(repeat(unused,32) AS BLOB) || from_hex('FF') END)";
            for (const auto &filter : {std::string(),std::string(" WHERE false"),std::string(" WHERE v IS NULL")}) {
                const auto state=pack_state(owner,expression,filter);
                require(state.type.id()==d::LogicalTypeId::BLOB &&
                    cspark::native_boundary_storage_type(state.type)==d::LogicalType::BLOB,
                    "native binary state did not retain a BLOB column");
                fails([&] { cspark::NativeBoundaryDecoder decoder({minimum_text.type}, {0}, {state.metadata}); },
                    "function/type mismatch");
                binary_values.push_back(state);
                auto oracle=owner.Query("SELECT "+expression+" FROM a"+filter);
                binary_expected.push_back(collect(*oracle));
            }
        }
        auto wrong=average;wrong.type=count.type;invalid.push_back(wrong);
        wrong=average;wrong.metadata[0]^=1;invalid.push_back(wrong);
        wrong=average;wrong.metadata.resize(wrong.metadata.size()/2);invalid.push_back(wrong);
        wrong=average;wrong.metadata+="trailing";invalid.push_back(wrong);
        auto exported=cspark::plan_native_query(owner,parse(owner,"SELECT avg(v) EXPORT_STATE FROM cspark_fragment_input_1()"));
        auto downgraded=cspark::serialize_native_fragment(owner,exported);downgraded.state_codec=false;
        fails([&]{run(owner,downgraded,bind_inputs(owner));},"state format mismatch");
        // The former SQL computation functions must no longer exist.
        require(owner.Query("SELECT cspark_native_state_pack_v1(1)")->HasError(),"legacy scalar codec still registered");
    }
    d::DuckDB database(nullptr);d::Connection receiver(database);
    const std::vector<Rows> expected{{{"22.5"}},{{"4"}},{{"<NULL>"}},{{"0"}},
        {{std::string(32,'q')}},{{std::string(32,'z')}},{{"<NULL>"}}};
    for(size_t i=0;i<values.size();++i)require(decode_state(receiver,values[i])==expected[i],"cross-instance state changed value/empty semantics");
    for(size_t i=0;i<binary_values.size();++i)
        require(decode_state(receiver,binary_values[i])==binary_expected[i],"binary state changed across instances");
    fails([&]{decode_state(receiver,invalid[0]);},"function/type mismatch");
    fails([&]{decode_state(receiver,invalid[1]);},"");
    fails([&]{decode_state(receiver,invalid[2]);},"");
    fails([&]{decode_state(receiver,invalid[3]);},"trailing native boundary metadata");
    require(decode_state(receiver,values[0])==expected[0],"state rejection poisoned receiver");
}
// Keep footer/type metadata valid while making the page payload unreadable.
// This must fail during execution, rather than turn a failed Fetch into EOF.
inline void file_read_error_contracts(const std::filesystem::path &directory) {
    d::DuckDB database(nullptr); d::Connection producer(database);
    setup(producer); cspark::register_native_fragment_source(producer,source_a());
    const auto count=pack_state(producer,"count(v)");
    const auto structure = d::LogicalType::STRUCT({{"k", d::LogicalType::HUGEINT},
        {"u", d::LogicalType::UHUGEINT}, {"nested", d::LogicalType::STRUCT({{"s", d::LogicalType::VARCHAR}})}});
    for(const auto &type:std::vector<d::LogicalType>{count.type,d::LogicalType::HUGEINT,d::LogicalType::UHUGEINT,structure}) {
        const auto stem=type.IsAggregateState()?"scalar-state":type.id()==d::LogicalTypeId::STRUCT?"struct-value":
            type.id()==d::LogicalTypeId::UHUGEINT?"unsigned-wide-value":"wide-value";
        const auto good=directory/(std::string(stem)+"-good.parquet");
        const auto bad=directory/(std::string(stem)+"-bad.parquet");
        std::vector<d::Value> wire_values{count.scalar,d::Value::BIGINT(5)};
        Rows expected = {{"4"},{"5"}};
        if (type.id() == d::LogicalTypeId::STRUCT) {
            auto values = producer.Query("SELECT CASE WHEN i=0 THEN NULL ELSE struct_pack("
                "k := '-170141183460469231731687303715884105728'::HUGEINT, "
                "u := '340282366920938463463374607431768211455'::UHUGEINT, "
                "nested := struct_pack(s := NULL::VARCHAR)) END v FROM range(2) t(i)");
            require(!values->HasError(), "STRUCT Parquet fixture failed");
            auto chunk = values->Fetch();
            expected = {{"<NULL>"}, {chunk->GetValue(0,1).ToString()}};
            auto wire = cspark::encode_native_boundary(*chunk);
            wire_values = {wire->GetValue(0,0), wire->GetValue(0,1)};
        } else if(!type.IsAggregateState()) {
            const auto low=type.id()==d::LogicalTypeId::UHUGEINT?"0":"-170141183460469231731687303715884105728";
            const auto high=type.id()==d::LogicalTypeId::UHUGEINT?"340282366920938463463374607431768211455":
                "170141183460469231731687303715884105727";
            auto values=producer.Query("SELECT CASE WHEN i=0 THEN '"+std::string(low)+"'::"+type.ToString()+
                " ELSE '"+high+"'::"+type.ToString()+" END v FROM range(2) t(i)");
            expected = {{low},{high}};
            auto chunk=values->Fetch(); auto wire=cspark::encode_native_boundary(*chunk);
            wire_values={wire->GetValue(0,0),wire->GetValue(0,1)};
        }
        const auto metadata=d::Value::BLOB_RAW(cspark::native_boundary_metadata({type})).ToSQLString();
        const auto storage=cspark::native_boundary_storage_type(type).ToString();
        execute(producer,"COPY (SELECT CAST("+wire_values[0].ToSQLString()+" AS "+storage+") AS v UNION ALL SELECT CAST("+
            wire_values[1].ToSQLString()+" AS "+storage+")) TO "+d::Value(good.string()).ToSQLString()+
            " (FORMAT PARQUET, KV_METADATA { '"+cspark::native_boundary_metadata_key+"': "+metadata+" })");
        std::ifstream input(good,std::ios::binary);
        std::string bytes((std::istreambuf_iterator<char>(input)),std::istreambuf_iterator<char>());
        require(bytes.size()>12,"invalid Parquet fixture");
        uint32_t footer=0;
        for(size_t i=0;i<4;++i)footer|=uint32_t(static_cast<unsigned char>(bytes[bytes.size()-8+i]))<<(8*i);
        require(footer<bytes.size()-12,"invalid Parquet footer size");
        std::fill(bytes.begin()+4,bytes.end()-8-footer,'\0');
        { std::ofstream output(bad,std::ios::binary); output.write(bytes.data(),bytes.size()); }
        // Footer inspection succeeds even though the data pages cannot be read.
        execute(producer,"SELECT * FROM parquet_kv_metadata("+d::Value(bad.string()).ToSQLString()+")");
        d::Connection receiver(database);
        cspark::NativeFragmentSource source{1,"private-input@fixed",{"v"},{type}};
        cspark::register_native_fragment_source(receiver,source);
        auto body=cspark::plan_native_query(receiver,parse(receiver,"SELECT v FROM cspark_fragment_input_1()"));
        const auto native=cspark::serialize_native_fragment(receiver,body);
        const cspark::Schema schema{{1,"v",cspark::encode_duckdb_storage_type(cspark::native_boundary_storage_type(type)),true}};
        const auto fragment=cspark::native_task_fragment(native,{{1,source.identity,schema}},schema);
        const auto run=[&](const std::filesystem::path &file, bool expect_error) {
            // Each task owns a connection and a fixed input-reader registration.
            d::Connection task(database);
            auto root=cspark::restore_native_task(task,fragment,{{1,{file.string()},false,{}}});
            auto result=task.Query(d::make_uniq<d::LogicalPlanStatement>(std::move(root)));
            if(expect_error) {
                if(!result->HasError())while(auto chunk=result->Fetch()) { if(!chunk->size())break; }
                require(result->HasError(),"corrupt private input was accepted as EOF");
            } else {
                require(collect(*result)==expected,"clean private input changed values after read failure");
            }
        };
        run(good,false);
        run(bad,true);
        run(good,false);
        const auto fixed_files=[&](const NativeTaskFragment &body,const NativeFileInput &files) {
            d::Connection task(database);
            auto root=cspark::restore_native_task(task,body,{files});
            auto result=task.Query(d::make_uniq<d::LogicalPlanStatement>(std::move(root)));
            return collect(*result);
        };
        auto twice=expected;twice.insert(twice.end(),expected.begin(),expected.end());
        auto preparation=std::make_shared<NativeFilePreparation>();
        auto identity=std::make_shared<const char>(0);
        NativeFileInput repeated{1,{good.string(),good.string()},false,{}};
        repeated.preparation=preparation;repeated.physical_files={identity,identity};
        const auto started=std::chrono::steady_clock::now();
        require(fixed_files(fragment,repeated)==twice,"direct native scan changed multi-file bag");
        require(preparation->binds==1 && preparation->schema_reads==1 && preparation->metadata_reads==1,
            "verified aliases repeated binding or metadata preparation");
        std::cout<<"MEASURE native_prepare type="<<type.ToString()<<" logical_files=2 binds="<<preparation->binds
            <<" schema_reads="<<preparation->schema_reads<<" metadata_reads="<<preparation->metadata_reads
            <<" elapsed_us="<<std::chrono::duration_cast<std::chrono::microseconds>(std::chrono::steady_clock::now()-started).count()<<'\n';
        const auto second=std::filesystem::path(good.string()+".second.parquet");
        std::filesystem::copy_file(good,second,std::filesystem::copy_options::overwrite_existing);
        auto batch_preparation=std::make_shared<NativeFilePreparation>();
        NativeFileInput batch{1,{good.string(),second.string()},false,{}};
        batch.preparation=batch_preparation;
        auto three=twice;three.insert(three.end(),expected.begin(),expected.end());
        require(fixed_files(fragment,batch)==twice,"batched metadata changed multi-file values");
        require(batch_preparation->metadata_queries==1 && batch_preparation->metadata_reads==2,
            "metadata files did not share one native query");
        auto aliases=batch;aliases.preparation=std::make_shared<NativeFilePreparation>();
        aliases.physical_files={identity,identity};
        require(fixed_files(fragment,aliases)==twice,"physical aliases changed distinct-path multiplicity");
        require(aliases.preparation->metadata_queries==1 && aliases.preparation->metadata_reads==1 &&
            aliases.preparation->schema_reads==1,"verified distinct-path aliases repeated metadata validation");
        auto duplicates=batch;duplicates.locations.push_back(good.string());
        duplicates.preparation=std::make_shared<NativeFilePreparation>();
        require(fixed_files(fragment,duplicates)==three,"metadata fallback changed duplicate file multiplicity");
        require(duplicates.preparation->metadata_queries==3 && duplicates.preparation->metadata_reads==3,
            "duplicate paths did not retain scalar validation");
        const auto missing=std::filesystem::path(good.string()+".missing-metadata.parquet");
        execute(producer,"COPY (SELECT * FROM read_parquet("+d::Value(good.string()).ToSQLString()+")) TO "+
            d::Value(missing.string()).ToSQLString()+" (FORMAT PARQUET)");
        auto invalid=batch;invalid.locations={good.string(),missing.string()};
        fails([&]{fixed_files(fragment,invalid);},"missing native boundary metadata");
        const auto wrong=std::filesystem::path(good.string()+".wrong-metadata.parquet");
        const auto wrong_metadata=d::Value::BLOB_RAW(cspark::native_boundary_metadata({d::LogicalType::BOOLEAN})).ToSQLString();
        execute(producer,"COPY (SELECT * FROM read_parquet("+d::Value(good.string()).ToSQLString()+")) TO "+
            d::Value(wrong.string()).ToSQLString()+" (FORMAT PARQUET, KV_METADATA { '"+
            cspark::native_boundary_metadata_key+"': "+wrong_metadata+" })");
        invalid.locations={good.string(),wrong.string()};
        fails([&]{fixed_files(fragment,invalid);},"native boundary function/type mismatch");
        auto corrupt=batch;corrupt.locations={good.string(),bad.string()};
        bool corrupt_failed=false;
        try { fixed_files(fragment,corrupt); } catch(const std::exception &) { corrupt_failed=true; }
        require(corrupt_failed,"corrupt batch input was accepted as EOF");
        require(fixed_files(fragment,batch)==twice,"metadata failure poisoned later input binding");
        auto independent=std::make_shared<NativeFilePreparation>();
        repeated.preparation=independent;repeated.physical_files={std::make_shared<const char>(0),std::make_shared<const char>(0)};
        require(fixed_files(fragment,repeated)==twice && independent->schema_reads==2 && independent->metadata_reads==2,
            "independent physical identities incorrectly shared verification");
        require(fixed_files(fragment,{1,{good.string(),good.string()},false,
            {ParquetReadRange{0,1},ParquetReadRange{1,2}}})==expected,
            "direct native scan range filter changed fixed file rows");
        auto count_plan=cspark::plan_native_query(receiver,parse(receiver,
            "SELECT count(*) n FROM cspark_fragment_input_1()"));
        const auto projected=cspark::native_task_fragment(cspark::serialize_native_fragment(receiver,count_plan),
            {{1,source.identity,schema}},{{1,"n",{},false}});
        require(fixed_files(projected,{1,{good.string(),good.string()},false,{}})==Rows{{"4"}},
            "direct native scan failed zero-column projection");
    }
    // A private filter stays above I/O decoding, while an unused ordinary
    // filter column can be pruned. Preserve the selected scan positions/types.
    for (const bool private_first : {false,true}) {
        const auto mixed = directory/(private_first?"private-first-filter-projection.parquet":"mixed-filter-projection.parquet");
        auto values=producer.Query("SELECT i::INTEGER k,(i+1)::HUGEINT v FROM range(3) t(i)");
        auto batch=values->Fetch();auto wire=cspark::encode_native_boundary(*batch);
        std::string rows;
        for(size_t i=0;i<3;++i) {
            if(i) rows+=" UNION ALL ";
            const auto key=std::to_string(i)+"::INTEGER AS k", value=wire->GetValue(1,i).ToSQLString()+"::UUID AS v";
            rows+="SELECT "+(private_first?value+","+key:key+","+value);
        }
        execute(producer,"COPY ("+rows+") TO "+d::Value(mixed.string()).ToSQLString()+
            " (FORMAT PARQUET, KV_METADATA { '"+cspark::native_boundary_metadata_key+"': "+
            d::Value::BLOB_RAW(cspark::native_boundary_metadata(private_first?std::vector<d::LogicalType>{d::LogicalType::HUGEINT,d::LogicalType::INTEGER}:std::vector<d::LogicalType>{d::LogicalType::INTEGER,d::LogicalType::HUGEINT})).ToSQLString()+" })");
        d::Connection receiver(database);
        const cspark::NativeFragmentSource source{1,"mixed-filter-projection",
            private_first?std::vector<std::string>{"v","k"}:std::vector<std::string>{"k","v"},
            private_first?std::vector<d::LogicalType>{d::LogicalType::HUGEINT,d::LogicalType::INTEGER}:std::vector<d::LogicalType>{d::LogicalType::INTEGER,d::LogicalType::HUGEINT}};
        cspark::register_native_fragment_source(receiver,source);
        cspark::Schema schema;
        for(size_t i=0;i<source.types.size();++i) schema.push_back({static_cast<uint32_t>(i+1),source.names[i],
            cspark::encode_duckdb_storage_type(cspark::native_boundary_storage_type(source.types[i])),true});
        const std::vector<std::pair<std::string,Rows>> checks{
            {"SELECT k FROM cspark_fragment_input_1() WHERE v>1::HUGEINT",{{"1"},{"2"}}},
            {"SELECT v,k FROM cspark_fragment_input_1() WHERE k>=1",{{"2","1"},{"3","2"}}}};
        for(const auto &check:checks) {
            auto plan=cspark::plan_native_query(receiver,parse(receiver,check.first));
            auto storage=plan.types;for(auto &type:storage)type=cspark::native_boundary_storage_type(type);
            auto output=cspark::native_intermediate_schema(storage);
            for(size_t i=0;i<output.size();++i)output[i].name=plan.names[i].GetIdentifierName();
            const auto fragment=cspark::native_task_fragment(cspark::serialize_native_fragment(receiver,plan),{{1,source.identity,schema}},output);
            d::Connection task(database);
            auto root=cspark::restore_native_task(task,fragment,{{1,{mixed.string()},false,{}}});
            auto result=task.Query(d::make_uniq<d::LogicalPlanStatement>(std::move(root)));
            require(collect(*result)==check.second,"private file filter projection changed column identity/type");
        }
    }

}
inline void vector_batch_contracts() {
    cspark::NativeBoundaryEncoder encoder;
    std::vector<d::unique_ptr<d::DataChunk>> batches;
    std::vector<Rows> expected;
    std::vector<d::LogicalType> types;
    {
        d::DuckDB database(nullptr);d::Connection owner(database);
        auto result=owner.Query("SELECT CASE WHEN i%7=0 THEN NULL ELSE i::HUGEINT*9007199254740993 END x, "
            "struct_pack(k := i::BIGINT, nested := CASE WHEN i%3=0 THEN NULL ELSE struct_pack(v := i::BIGINT) END) y, "
            "CASE WHEN i%5=0 THEN NULL ELSE i::UHUGEINT*9007199254740993 END u, "
            "340282366920938463463374607431768211455::UHUGEINT c "
            "FROM range(5000) t(i)");
        require(!result->HasError(),"vector batch fixture failed");
        while(auto chunk=result->Fetch()) {
            if(!chunk->size())break;
            d::SelectionVector selected(chunk->size());
            const auto count=(chunk->size()+1)/2;
            for(d::idx_t row=0;row<count;++row)selected.set_index(row,chunk->size()-1-row*2);
            chunk->Slice(selected,count);
            Rows rows;
            for(d::idx_t row=0;row<chunk->size();++row) {
                std::vector<std::string> values;
                for(d::idx_t col=0;col<chunk->ColumnCount();++col) {
                    const auto value=chunk->GetValue(col,row);values.push_back(value.IsNull()?"<NULL>":value.ToString());
                }
                rows.push_back(std::move(values));
            }
            expected.push_back(std::move(rows));
            types.clear();for(const auto &column:chunk->data)types.push_back(column.GetType());
            auto &wrapped=encoder.encode(*chunk);
            auto retained=d::make_uniq<d::DataChunk>();retained->InitializeEmpty(wrapped.GetTypes());retained->Reference(wrapped);
            batches.push_back(std::move(retained));
        }
    }
    require(batches.size()>1,"I/O test did not cross native batches");
    d::DataChunk reused_decoder_output;
    d::unique_ptr<d::DataChunk> retained_decoder_output;
    for(size_t batch=0;batch<batches.size();++batch) {
        std::vector<uint64_t> columns;
        for(size_t column=0;column<types.size();++column)columns.push_back(column);
        cspark::NativeBoundaryDecoder decoder(types,columns,{cspark::native_boundary_metadata(types)});
        decoder.decode_into(*batches[batch],reused_decoder_output);
        auto decoded=d::make_uniq<d::DataChunk>();decoded->InitializeEmpty(reused_decoder_output.GetTypes());decoded->Reference(reused_decoder_output);
        if(!batch){retained_decoder_output=d::make_uniq<d::DataChunk>();retained_decoder_output->InitializeEmpty(decoded->GetTypes());retained_decoder_output->Reference(*decoded);}
        Rows actual;
        for(d::idx_t row=0;row<decoded->size();++row) {
            std::vector<std::string> values;
            for(d::idx_t col=0;col<decoded->ColumnCount();++col) {
                const auto value=decoded->GetValue(col,row);values.push_back(value.IsNull()?"<NULL>":value.ToString());
            }
            actual.push_back(std::move(values));
        }
        require(actual==expected[batch],"dictionary/null/nested Vector changed across Task I/O");
        std::reverse(columns.begin(),columns.end());
        auto projected=decoder.project(columns);
        d::DataChunk reordered;d::vector<d::LogicalType> reordered_types;
        for(auto column:columns)reordered_types.push_back(batches[batch]->data[column].GetType());
        reordered.InitializeEmpty(reordered_types);reordered.SetChildCardinality(batches[batch]->size());
        for(size_t column=0;column<columns.size();++column)reordered.data[column].Reference(batches[batch]->data[columns[column]]);
        auto reverse=projected.decode(reordered);
        for(d::idx_t row=0;row<reverse->size();++row)for(size_t column=0;column<columns.size();++column)
            require(d::Value::NotDistinctFrom(reverse->GetValue(column,row),decoded->GetValue(columns[column],row)),
                "verified Decoder projection changed native values");
        fails([&]{decoder.project({uint64_t(types.size())});},"projected column outside layout");
    }
    require(bool(retained_decoder_output),"decoder did not retain a batch");
    for(size_t column=0;column<types.size();++column) {
        const auto value=retained_decoder_output->GetValue(column,0);
        require((value.IsNull()?"<NULL>":value.ToString())==expected[0][0][column],"reused decoder overwrote a retained batch");
    }

}
inline void borrowed_struct_children_contract() {
    d::child_list_t<d::LogicalType> fields;
    for(size_t column=0;column<32;++column)fields.emplace_back("v"+std::to_string(column),d::LogicalType::BIGINT);
    const auto type=d::LogicalType::STRUCT(fields);
    d::DataChunk input;input.Initialize(d::Allocator::DefaultAllocator(),{type});input.SetChildCardinality(2048);
    auto &children=d::StructVector::GetEntries(input.data[0]);
    for(size_t column=0;column<children.size();++column) {
        auto values=d::FlatVector::GetDataMutable<int64_t>(children[column]);
        for(size_t row=0;row<input.size();++row)values[row]=int64_t(column*2048+row);
    }
    auto wire=cspark::encode_native_boundary(input);
    cspark::NativeBoundaryDecoder decoder({type},{0},{cspark::native_boundary_metadata({type})});
    auto decoded=decoder.decode(*wire);
    for(size_t column=0;column<children.size();++column) {
        const auto original=d::FlatVector::GetData<int64_t>(children[column]);
        const auto encoded=d::FlatVector::GetData<int64_t>(d::StructVector::GetEntries(wire->data[0])[column]);
        const auto restored=d::FlatVector::GetData<int64_t>(d::StructVector::GetEntries(decoded->data[0])[column]);
        require(original==encoded && original==restored,"STRUCT boundary copied an unmasked native leaf");
        require(restored[2047]==int64_t(column*2048+2047),"borrowed STRUCT leaf changed its payload");
    }
}
inline void wide_integer_contracts() {
    borrowed_struct_children_contract();
    vector_batch_contracts();
    fails([&] {
        cspark::NativeBoundaryDecoder decoder({d::LogicalType::HUGEINT},{0},
            {cspark::native_boundary_metadata({d::LogicalType::UUID})});
    },"function/type mismatch");
    d::DataChunk unverified;
    unverified.Initialize(d::Allocator::DefaultAllocator(),{d::LogicalType::UUID});
    unverified.SetChildCardinality(1);
    unverified.SetValue(0,0,d::Value(d::LogicalType::UUID));
    fails([&] { (void)cspark::decode_native_boundary(unverified,{d::LogicalType::HUGEINT}); },
        "verified file metadata");
    fails([&] {
        cspark::NativeBoundaryDecoder decoder({d::LogicalType::UHUGEINT},{0},
            {cspark::native_boundary_metadata({d::LogicalType::HUGEINT})});
    },"function/type mismatch");
    fails([&] { (void)cspark::decode_native_boundary(unverified,{d::LogicalType::UHUGEINT}); },
        "verified file metadata");
    std::vector<PackedState> values;std::vector<std::string> expected;
    {
        d::DuckDB database(nullptr);d::Connection owner(database);
        for(bool unsigned_value:{false,true}) {
            const d::LogicalType type=unsigned_value?d::LogicalType::UHUGEINT:d::LogicalType::HUGEINT;
            const std::vector<std::string> numbers=unsigned_value?
                std::vector<std::string>{"340282366920938463463374607431768211455",
                    "170141183460469231731687303715884105728","9007199254740993","0","NULL"}:
                std::vector<std::string>{"170141183460469231731687303715884105727",
                    "-170141183460469231731687303715884105728","9007199254740993","NULL"};
            for(const auto &number:numbers) {
                const auto literal=number=="NULL"?"NULL":"'"+number+"'";
                auto result=owner.Query("SELECT CAST("+literal+" AS "+type.ToString()+") x, CAST("+literal+" AS "+type.ToString()+") y");
                require(!result->HasError(),"wide integer fixture failed");auto chunk=result->Fetch();
                auto wire=cspark::encode_native_boundary(*chunk);
                const auto left=wire->GetValue(0,0),right=wire->GetValue(1,0);
                require(left.IsNull()==right.IsNull() && (left.IsNull() || left==right),
                    "equal wide values have different wire values/validity");
                const auto value=wire->GetValue(0,0);
                const auto storage=cspark::native_boundary_storage_type(type);
                require(storage==d::LogicalType::UUID,
                    "wide integer selected an unproved storage layout");
                values.push_back({type,value,cspark::native_boundary_metadata({type})});

                expected.push_back(number=="NULL"?"<NULL>":number);
            }
        }
    }
    d::DuckDB database(nullptr);d::Connection receiver(database);
    for(size_t i=0;i<expected.size();++i)require(decode_state(receiver,values[i])==Rows{{expected[i]}},"wide integer lost precision/sign/NULL");
}
inline void struct_hidden_null_contracts() {
    auto type = d::LogicalType::STRUCT({{"k", d::LogicalType::BIGINT}});
    d::DataChunk input; input.Initialize(d::Allocator::DefaultAllocator(), {type});
    input.SetChildCardinality(2);
    auto &child = d::StructVector::GetEntries(input.data[0])[0];
    child.SetValue(0, d::Value::BIGINT(11)); child.SetValue(1, d::Value::BIGINT(99));
    d::FlatVector::ValidityMutable(input.data[0]).SetAllInvalid(2);
    auto wire = cspark::encode_native_boundary(input);
    d::Vector hashes(d::LogicalType::HASH);
    d::VectorOperations::Hash(wire->data[0], hashes, 2); hashes.Flatten();
    const auto data = d::FlatVector::GetData<d::hash_t>(hashes);
    require(data[0] == data[1], "NULL STRUCT hidden children changed routing");
    require(child.GetValue(0) == d::Value::BIGINT(11) && child.GetValue(1) == d::Value::BIGINT(99),
        "STRUCT I/O mutated borrowed children");
    fails([&] { (void)cspark::decode_native_boundary(*wire, {type}); }, "verified file metadata");
    d::DataChunk empty; empty.Initialize(d::Allocator::DefaultAllocator(), {type});
    empty.SetChildCardinality(0);
    auto empty_wire = cspark::encode_native_boundary(empty);
    cspark::NativeBoundaryDecoder decoder({type}, {0}, {cspark::native_boundary_metadata({type})});
    require(decoder.decode(*empty_wire)->size() == 0, "empty STRUCT batch changed cardinality");
    auto decoded = decoder.decode(*wire);
    require(decoded->GetValue(0,0).IsNull() && decoded->GetValue(0,1).IsNull(), "STRUCT parent NULL lost");
}
inline void struct_value_contracts() {
    struct_hidden_null_contracts();
    const auto empty_struct = d::LogicalType::STRUCT({});
    fails([&] { (void)cspark::native_boundary_storage_type(empty_struct); }, "unsupported encoded DuckDB type");
    d::DataChunk unsupported; unsupported.Initialize(d::Allocator::DefaultAllocator(), {empty_struct});
    unsupported.SetChildCardinality(1);
    fails([&] { (void)cspark::encode_native_boundary(unsupported); }, "unsupported encoded DuckDB type");
    fails([&] { (void)cspark::encode_duckdb_storage_type(empty_struct); }, "");
    const auto nested_empty = d::LogicalType::STRUCT({{"empty", empty_struct}});
    fails([&] { (void)cspark::native_boundary_storage_type(nested_empty); }, "unsupported encoded DuckDB type");
    auto deep = d::LogicalType::STRUCT({{"v", d::LogicalType::BIGINT}});
    for (size_t depth = 0; depth < 33; ++depth) deep = d::LogicalType::STRUCT({{"nested", deep}});
    fails([&] { (void)cspark::native_boundary_storage_type(deep); }, "unsupported encoded DuckDB type");
    cspark::NativeBoundaryDecoder unsupported_decoder({empty_struct}, {0},
        {cspark::native_boundary_metadata({empty_struct})});
    fails([&] { (void)unsupported_decoder.decode(unsupported); }, "unsupported encoded DuckDB type");
    std::vector<PackedState> values;std::vector<Rows> expected;
    {
        d::DuckDB database(nullptr);d::Connection owner(database);
        const std::vector<std::string> expressions{
            "struct_pack(k := 9007199254740993::BIGINT, v := NULL::BIGINT)",
            "struct_pack(k := NULL::BIGINT, v := NULL::BIGINT)","NULL::STRUCT(k BIGINT, v BIGINT)",
            "struct_pack(k := struct_pack(s := 'x', n := 12.30::DECIMAL(8,2)), v := true)",
            "struct_pack(k := '170141183460469231731687303715884105727'::HUGEINT, "
                "u := '340282366920938463463374607431768211455'::UHUGEINT)"};
        std::vector<d::Value> stored;
        for(const auto &expression:expressions) {
            auto result=owner.Query("SELECT "+expression+" x,"+expression+" y");auto chunk=result->Fetch();
            auto wire=cspark::encode_native_boundary(*chunk);
            const auto left = wire->GetValue(0,0), right = wire->GetValue(1,0);
            require(left.IsNull() == right.IsNull() && (left.IsNull() || left == right),
                "equal STRUCT values changed across I/O");
            require(wire->data[0].GetType().id() == d::LogicalTypeId::STRUCT,
                "supported STRUCT still uses an envelope");
            expected.push_back({{chunk->GetValue(0,0).IsNull()?"<NULL>":chunk->GetValue(0,0).ToString()}});
            stored.push_back(wire->GetValue(0,0));
            const auto type=chunk->data[0].GetType();
            values.push_back({type,wire->GetValue(0,0),cspark::native_boundary_metadata({type})});
        }
        require(!stored[1].IsNull() && stored[2].IsNull(),"NULL STRUCT collapsed into STRUCT of NULLs");
        for(const auto &expression:{"struct_pack(x := 0.0::DOUBLE)","struct_pack(x := [1,2])"}) {
            auto result=owner.Query(std::string("SELECT ")+expression);auto chunk=result->Fetch();
            require(!cspark::native_value_codec_type(chunk->data[0].GetType()),"unproven STRUCT equality encoding accepted");
        }
    }
    d::DuckDB database(nullptr);d::Connection receiver(database);
    for(size_t i=0;i<values.size();++i)require(decode_state(receiver,values[i])==expected[i],"STRUCT changed across instances");
}
}
