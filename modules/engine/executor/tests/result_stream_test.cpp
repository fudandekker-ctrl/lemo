#include "gtest_runner.hpp"
#include "lemo/executor/result_stream.hpp"
#include "lemo/executor/output_writer.hpp"
#include <filesystem>
#include <functional>
#include <iostream>
#include <unistd.h>
#include <cstdlib>
#include <vector>
using namespace lemo;
namespace fs=std::filesystem;
void check(bool ok) {if(!ok)throw std::runtime_error("result stream assertion");}
void rejects(const std::function<void()> &action) {try{action();}catch(const std::exception &){return;}throw std::runtime_error("invalid result stream accepted");}

ResultCell next_cell(ParquetResultStream &reader) {
    const auto row=reader.next();
    if(!row || row->size()!=1)throw std::runtime_error("expected one result cell");
    return row->front();
}

class ResultStream : public testing::Test {
protected:
    fs::path root;
    std::shared_ptr<DuckDBInstance> instance;
    fs::path file;
    LogicalSchema schema;

    void SetUp() override {
        auto pattern=(fs::temp_directory_path()/"lemo-result-stream-XXXXXX").string();
        std::vector<char> name(pattern.begin(),pattern.end());name.push_back('\0');
        const auto *created=::mkdtemp(name.data());
        ASSERT_NE(created,nullptr) << "cannot create result stream fixture";
        root=created;
        instance=std::make_shared<DuckDBInstance>((root/"spill").string(),ExecutorResources{});
        DuckDBExecutor db(instance);
        file=root/"rows.parquet";
        db.query("COPY (SELECT i::BIGINT AS n,CASE WHEN i%7=0 THEN NULL ELSE '你好' END::VARCHAR AS label,DATE '2026-10-23' AS day, true AS flag,CAST('99999999999999999999999999999999999999' AS DECIMAL(38,0)) AS amount, i::INTEGER AS small FROM range(5000) t(i) ORDER BY i) TO "+sql_string(file.string())+" (FORMAT PARQUET)");
        schema={{1,"n",{},false},{2,"label",{LogicalTypeId::Varchar},true},{3,"day",{LogicalTypeId::Date},false},
            {4,"flag",{LogicalTypeId::Boolean},false},{5,"amount",{LogicalTypeId::Decimal,38,0},false},{6,"small",{LogicalTypeId::Integer},false}};
    }

    void TearDown() override {
        instance.reset();
        if (HasFailure()) {
            std::cerr << "Result stream fixture retained: " << root << '\n';
        } else {
            if(!root.empty()) {
                std::error_code error;fs::remove_all(root,error);
                EXPECT_FALSE(error) << "cannot remove result stream fixture "<<root<<": "<<error.message();
            }
        }
    }
};


TEST_F(ResultStream, ExactRowsAndTypes) {
    ParquetResultStream reader(instance,file.string(),schema);uint64_t count=0;
    while(auto row=reader.next()) {
        check(row->size()==6 && (*row)[0]==std::to_string(count) && bool((*row)[1])==(count%7!=0) && (*row)[2]=="2026-10-23" &&
            (*row)[3]=="true" && (*row)[4]=="99999999999999999999999999999999999999" && (*row)[5]==std::to_string(count));
        if(count%7!=0)check((*row)[1]=="你好");
        ++count;
    }
    check(count==5000 && !reader.next());
}

TEST_F(ResultStream, RejectIncompatibleSchema) {
    auto wrong=schema;wrong[0].type={LogicalTypeId::Integer};rejects([&]{ParquetResultStream invalid(instance,file.string(),wrong);});
}

TEST_F(ResultStream, CancellationIsolation) {
    ParquetResultStream stopped(instance,file.string(),schema);stopped.request_stop();EXPECT_THROW(stopped.next(),Cancelled);
    ParquetResultStream healthy(instance,file.string(),schema);check(bool(healthy.next()));
    ParquetResultStream parallel_reader(instance, file.string(), schema);
    const auto parallel_first = parallel_reader.next();
    check(parallel_first && parallel_first->size()==6 && (*parallel_first)[0] == "0");
    healthy.request_stop();
    bool cancelled_after_read = false;
    try { healthy.next(); } catch (const Cancelled &) { cancelled_after_read = true; }
    check(cancelled_after_read);
    const auto parallel_second = parallel_reader.next();
    check(parallel_second && parallel_second->size()==6 && (*parallel_second)[0] == "1");
}

TEST_F(ResultStream, DeferredReadAndCancellation) {
    auto wrong = schema;
    wrong[0].type = {LogicalTypeId::Integer};
    ParquetResultStream deferred(instance,file.string(),schema,ResultStreamStart::Deferred);
    const auto deferred_row=deferred.next();
    check(deferred_row && deferred_row->size()==6 && (*deferred_row)[0]=="0" && !(*deferred_row)[1] &&
        (*deferred_row)[4]=="99999999999999999999999999999999999999");
    ParquetResultStream deferred_wrong(instance,file.string(),wrong,ResultStreamStart::Deferred);
    rejects([&]{deferred_wrong.next();});
    // Deferred construction must neither open nor bind the missing file.
    ParquetResultStream unopened(instance,(root/"absent.parquet").string(),schema,ResultStreamStart::Deferred);
    unopened.request_stop();bool cancelled_before_open=false;
    try {unopened.next();}catch(const Cancelled &){cancelled_before_open=true;}
    check(cancelled_before_open);
    ParquetResultStream isolated(instance,file.string(),schema,ResultStreamStart::Deferred);
    check(bool(isolated.next()));
}

TEST_F(ResultStream, UuidBoundaries) {
    DuckDBExecutor db(instance);
    const auto uuid_file=root/"uuid.parquet";
    db.query("COPY (SELECT v::UUID AS value FROM (VALUES ('00000000-0000-0000-0000-000000000000'),('ffffffff-ffff-ffff-ffff-ffffffffffff'),(NULL)) t(v)) TO "+sql_string(uuid_file.string())+" (FORMAT PARQUET)");
    ParquetResultStream uuid_reader(instance,uuid_file.string(),{{1,"value",{LogicalTypeId::Uuid},true}});
    check(next_cell(uuid_reader)=="00000000-0000-0000-0000-000000000000");
    check(next_cell(uuid_reader)=="ffffffff-ffff-ffff-ffff-ffffffffffff");
    check(!next_cell(uuid_reader) && !uuid_reader.next());
    rejects([&]{ParquetResultStream wrong_uuid(instance,uuid_file.string(),{{1,"value",{LogicalTypeId::Varchar},true}});});
}

TEST_F(ResultStream, IntegerBounds) {
    DuckDBExecutor db(instance);
    for(const auto &entry:std::vector<std::pair<LogicalTypeId,std::string>>{{LogicalTypeId::TinyInt,"-128"},{LogicalTypeId::UTinyInt,"255"},{LogicalTypeId::USmallInt,"65535"},{LogicalTypeId::UInteger,"4294967295"},{LogicalTypeId::UBigInt,"18446744073709551615"}}){
        const auto file=root/(type_sql({entry.first})+".parquet");
        db.query("COPY (SELECT v::"+type_sql({entry.first})+" AS value FROM (VALUES ('"+entry.second+"'),(NULL)) t(v)) TO "+sql_string(file.string())+" (FORMAT PARQUET)");
        ParquetResultStream reader(instance,file.string(),{{1,"value",{entry.first},true}});
        check(next_cell(reader)==entry.second);check(!next_cell(reader) && !reader.next());
    }
}

TEST_F(ResultStream, TimeBoundaries) {
    DuckDBExecutor db(instance);
    const auto time_file=root/"time.parquet";
    db.query("COPY (SELECT v::TIME AS value FROM (VALUES ('00:00:00'),('00:00:00.000001'),('24:00:00'),(NULL)) t(v)) TO "+sql_string(time_file.string())+" (FORMAT PARQUET)");
    ParquetResultStream time_reader(instance,time_file.string(),{{1,"value",{LogicalTypeId::Time},true}});
    check(next_cell(time_reader)=="00:00:00");check(next_cell(time_reader)=="00:00:00.000001");
    check(next_cell(time_reader)=="24:00:00");check(!next_cell(time_reader) && !time_reader.next());
}

TEST_F(ResultStream, TimestampWithTimezoneBoundaries) {
    DuckDBExecutor db(instance);
    const auto timezone_file=root/"timezone.parquet";
    db.query("COPY (SELECT v::TIMESTAMPTZ AS value FROM (VALUES ('2000-01-01 01:00:00.000001+01'),('0001-01-01 (BC) 00:00:00.000001+00'),('infinity'),('-infinity'),(NULL)) t(v)) TO "+sql_string(timezone_file.string())+" (FORMAT PARQUET)");
    ParquetResultStream timezone_reader(instance,timezone_file.string(),{{1,"value",{LogicalTypeId::TimestampTz},true}});
    check(next_cell(timezone_reader)=="2000-01-01 00:00:00.000001+00");
    check(next_cell(timezone_reader)=="0001-01-01 00:00:00.000001+00 BC");
    check(next_cell(timezone_reader)=="infinity");check(next_cell(timezone_reader)=="-infinity");
    check(!next_cell(timezone_reader) && !timezone_reader.next());
}

TEST_F(ResultStream, TimestampBoundaries) {
    DuckDBExecutor db(instance);
    const auto timestamp_file=root/"timestamp.parquet";
    db.query("COPY (SELECT v::TIMESTAMP AS value FROM (VALUES ('1969-12-31 23:59:59.999999'),('0001-01-01 (BC) 00:00:00.000001'),('infinity'),('-infinity'),(NULL)) t(v)) TO "+sql_string(timestamp_file.string())+" (FORMAT PARQUET)");
    ParquetResultStream timestamp_reader(instance,timestamp_file.string(),{{1,"value",{LogicalTypeId::Timestamp},true}});
    check(next_cell(timestamp_reader)=="1969-12-31 23:59:59.999999");
    check(next_cell(timestamp_reader)=="0001-01-01 00:00:00.000001 BC");
    check(next_cell(timestamp_reader)=="infinity");check(next_cell(timestamp_reader)=="-infinity");
    check(!next_cell(timestamp_reader) && !timestamp_reader.next());
}

TEST_F(ResultStream, BlobEncodingAndBounds) {
    DuckDBExecutor db(instance);
    const auto blob_file=root/"blob.parquet";
    db.query("COPY (SELECT from_hex(v) AS value FROM (VALUES (''),('00015c80ff'),(NULL)) t(v)) TO "+sql_string(blob_file.string())+" (FORMAT PARQUET)");
    ParquetResultStream blob_reader(instance,blob_file.string(),{{1,"value",{LogicalTypeId::Blob},true}});
    check(next_cell(blob_reader)=="\\x");check(next_cell(blob_reader)=="\\x00015c80ff");
    check(!next_cell(blob_reader) && !blob_reader.next());
    const auto large_blob=root/"large-blob.parquet";
    db.query("COPY (SELECT encode(repeat('x',262144)) AS value) TO "+sql_string(large_blob.string())+" (FORMAT PARQUET)");
    ParquetResultStream blob_bound(instance,large_blob.string(),{{1,"value",{LogicalTypeId::Blob},true}});check(next_cell(blob_bound)->size()==524290);
}

TEST_F(ResultStream, OversizedTextCell) {
    DuckDBExecutor db(instance);
    const auto big=root/"big.parquet";db.query("COPY (SELECT repeat('x',600000)::VARCHAR AS label) TO "+sql_string(big.string())+" (FORMAT PARQUET)");
    ParquetResultStream huge(instance,big.string(),{{1,"label",{LogicalTypeId::Varchar},true}});check(next_cell(huge)==std::string(600000, 'x'));
}

TEST_F(ResultStream, MaximumRowTransferSize) {
    DuckDBExecutor db(instance);
    const auto wide = root / "wide.parquet";
    db.query("COPY (SELECT repeat('a', 262144) AS a, repeat('b', 262144 + i::INTEGER) AS b "
        "FROM range(2) t(i) ORDER BY i) TO " + sql_string(wide.string()) + " (FORMAT PARQUET)");
    ParquetResultStream wide_reader(instance, wide.string(), {
        {1, "a", {LogicalTypeId::Varchar}, false}, {2, "b", {LogicalTypeId::Varchar}, false}});
    const auto exact = wide_reader.next();
    check(exact && exact->size() == 2 && (*exact)[0] == std::string(262144, 'a') &&
        (*exact)[1] == std::string(262144, 'b'));
    const auto second=wide_reader.next();
    check(second && (*second)[1] == std::string(262145,'b') && !wide_reader.next());
}

TEST_F(ResultStream, OversizedCombinedRowIsRejectedWithoutSkippingIt) {
    DuckDBExecutor db(instance);
    const auto path=root/"oversized.parquet";
    LogicalSchema fields;
    std::string projection;
    // Each original cell is 1 MiB. The BLOB text expansion plus its prefix
    // makes the combined row just larger than the 64 MiB transfer bound.
    for (uint32_t i=1; i<=32; ++i) {
        const auto name="v"+std::to_string(i);
        fields.push_back({i,name,{LogicalTypeId::Blob},false});
        if (i>1) projection+=",";
        projection+="encode(repeat('a',1048576)) AS "+name;
    }
    db.query("COPY (SELECT "+projection+") TO "+sql_string(path.string())+" (FORMAT PARQUET)");
    ParquetResultStream reader(instance,path.string(),fields);
    for (unsigned i=0; i<2; ++i) {
        try { (void)reader.next(); FAIL()<<"oversized row accepted"; }
        catch (const std::runtime_error &error) { EXPECT_STREQ(error.what(),"result row exceeds transfer limit"); }
    }
}

TEST_F(ResultStream, FinalExportPreservesPublicTypesAndLargeValues) {
    DuckDBExecutor db(instance);
    const auto path = root/"export.parquet";
    LogicalSchema fields{
        {1,"amount",{LogicalTypeId::Decimal,38,8},false}, {2,"raw",{LogicalTypeId::Blob},true},
        {3,"text_value",{LogicalTypeId::Varchar},true}, {4,"instant",{LogicalTypeId::TimestampTz},false},
        {5,"ratio",{LogicalTypeId::Double},false}, {6,"id",{LogicalTypeId::UBigInt},false}};
    ResultRow row{"123456789012345678901234567890.01234567", "\\x00ff5c", std::string(1500000,'x') + std::string("\0y",2),
                  "2024-01-02 03:04:05.123456+00","1.0000000000000002","18446744073709551615"};
    auto other=row;
    other[1]="\\x";other[2]=std::nullopt;other[3]="infinity";other[4]="-inf";
    ParquetOutputWriter writer(db, scalar_storage_schema(fields), {path});
    writer.append_result({0,6,false,{row}});
    writer.append_result({1,6,true,{other,row}});
    writer.finish();
    ParquetResultStream reader(instance,path.string(),fields);
    EXPECT_EQ(reader.next(),row);
    EXPECT_EQ(reader.next(),other);
    EXPECT_EQ(reader.next(),row);
    EXPECT_FALSE(reader.next());
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
