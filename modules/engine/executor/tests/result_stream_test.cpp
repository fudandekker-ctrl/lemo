#include "gtest_runner.hpp"
#include "lemo/executor/result_stream.hpp"
#include <filesystem>
#include <functional>
#include <iostream>
#include <unistd.h>
using namespace lemo;
namespace fs=std::filesystem;
void check(bool ok) {if(!ok)throw std::runtime_error("result stream assertion");}
void rejects(const std::function<void()> &action) {try{action();}catch(const std::exception &){return;}throw std::runtime_error("invalid result stream accepted");}

class ResultStream : public testing::Test {
protected:
    fs::path root;
    std::shared_ptr<DuckDBInstance> instance;
    fs::path file;
    Schema schema;

    void SetUp() override {
        const auto *test = testing::UnitTest::GetInstance()->current_test_info();
        root = fs::temp_directory_path() /
            ("lemo-result-stream-" + std::to_string(getpid()) + "-" + test->name());
        fs::create_directories(root);
        instance=std::make_shared<DuckDBInstance>((root/"spill").string(),ExecutorResources{});
        DuckDBExecutor db(instance);
        file=root/"rows.parquet";
        db.query("COPY (SELECT i::BIGINT AS n,CASE WHEN i%7=0 THEN NULL ELSE '你好' END::VARCHAR AS label,DATE '2026-10-23' AS day, true AS flag,CAST('99999999999999999999999999999999999999' AS DECIMAL(38,0)) AS amount, i::INTEGER AS small FROM range(5000) t(i)) TO "+sql_string(file.string())+" (FORMAT PARQUET)");
        schema={{1,"n",{},false},{2,"label",{TypeKind::Varchar},true},{3,"day",{TypeKind::Date},false},
            {4,"flag",{TypeKind::Boolean},false},{5,"amount",{TypeKind::Decimal,38,0},false},{6,"small",{TypeKind::Integer},false}};
    }

    void TearDown() override {
        instance.reset();
        if (HasFailure()) {
            std::cerr << "Result stream fixture retained: " << root << '\n';
        } else {
            fs::remove_all(root);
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
    auto wrong=schema;wrong[0].type={TypeKind::Integer};rejects([&]{ParquetResultStream invalid(instance,file.string(),wrong);});
}

TEST_F(ResultStream, CancellationIsolation) {
    ParquetResultStream stopped(instance,file.string(),schema);stopped.request_stop();rejects([&]{stopped.next();});
    ParquetResultStream healthy(instance,file.string(),schema);check(bool(healthy.next()));
    ParquetResultStream parallel_reader(instance, file.string(), schema);
    const auto parallel_first = parallel_reader.next();
    check(parallel_first && (*parallel_first)[0] == "0");
    healthy.request_stop();
    bool cancelled_after_read = false;
    try { healthy.next(); } catch (const Cancelled &) { cancelled_after_read = true; }
    check(cancelled_after_read);
    const auto parallel_second = parallel_reader.next();
    check(parallel_second && (*parallel_second)[0] == "1");
}

TEST_F(ResultStream, DeferredReadAndCancellation) {
    auto wrong = schema;
    wrong[0].type = {TypeKind::Integer};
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
    ParquetResultStream uuid_reader(instance,uuid_file.string(),{{1,"value",{TypeKind::Uuid},true}});
    check((*uuid_reader.next())[0]=="00000000-0000-0000-0000-000000000000");
    check((*uuid_reader.next())[0]=="ffffffff-ffff-ffff-ffff-ffffffffffff");
    check(!(*uuid_reader.next())[0] && !uuid_reader.next());
    rejects([&]{ParquetResultStream wrong_uuid(instance,uuid_file.string(),{{1,"value",{TypeKind::Varchar},true}});});
}

TEST_F(ResultStream, IntegerBounds) {
    DuckDBExecutor db(instance);
    for(const auto &entry:std::vector<std::pair<TypeKind,std::string>>{{TypeKind::TinyInt,"-128"},{TypeKind::UTinyInt,"255"},{TypeKind::USmallInt,"65535"},{TypeKind::UInteger,"4294967295"},{TypeKind::UBigInt,"18446744073709551615"}}){
        const auto file=root/(type_sql({entry.first})+".parquet");
        db.query("COPY (SELECT v::"+type_sql({entry.first})+" AS value FROM (VALUES ('"+entry.second+"'),(NULL)) t(v)) TO "+sql_string(file.string())+" (FORMAT PARQUET)");
        ParquetResultStream reader(instance,file.string(),{{1,"value",{entry.first},true}});
        check((*reader.next())[0]==entry.second);check(!(*reader.next())[0] && !reader.next());
    }
}

TEST_F(ResultStream, TimeBoundaries) {
    DuckDBExecutor db(instance);
    const auto time_file=root/"time.parquet";
    db.query("COPY (SELECT v::TIME AS value FROM (VALUES ('00:00:00'),('00:00:00.000001'),('24:00:00'),(NULL)) t(v)) TO "+sql_string(time_file.string())+" (FORMAT PARQUET)");
    ParquetResultStream time_reader(instance,time_file.string(),{{1,"value",{TypeKind::Time},true}});
    check((*time_reader.next())[0]=="00:00:00");check((*time_reader.next())[0]=="00:00:00.000001");
    check((*time_reader.next())[0]=="24:00:00");check(!(*time_reader.next())[0] && !time_reader.next());
}

TEST_F(ResultStream, TimestampWithTimezoneBoundaries) {
    DuckDBExecutor db(instance);
    const auto timezone_file=root/"timezone.parquet";
    db.query("COPY (SELECT v::TIMESTAMPTZ AS value FROM (VALUES ('2000-01-01 01:00:00.000001+01'),('0001-01-01 (BC) 00:00:00.000001+00'),('infinity'),('-infinity'),(NULL)) t(v)) TO "+sql_string(timezone_file.string())+" (FORMAT PARQUET)");
    ParquetResultStream timezone_reader(instance,timezone_file.string(),{{1,"value",{TypeKind::TimestampTz},true}});
    check((*timezone_reader.next())[0]=="2000-01-01 00:00:00.000001+00");
    check((*timezone_reader.next())[0]=="0001-01-01 00:00:00.000001+00 BC");
    check((*timezone_reader.next())[0]=="infinity");check((*timezone_reader.next())[0]=="-infinity");
    check(!(*timezone_reader.next())[0] && !timezone_reader.next());
}

TEST_F(ResultStream, TimestampBoundaries) {
    DuckDBExecutor db(instance);
    const auto timestamp_file=root/"timestamp.parquet";
    db.query("COPY (SELECT v::TIMESTAMP AS value FROM (VALUES ('1969-12-31 23:59:59.999999'),('0001-01-01 (BC) 00:00:00.000001'),('infinity'),('-infinity'),(NULL)) t(v)) TO "+sql_string(timestamp_file.string())+" (FORMAT PARQUET)");
    ParquetResultStream timestamp_reader(instance,timestamp_file.string(),{{1,"value",{TypeKind::Timestamp},true}});
    check((*timestamp_reader.next())[0]=="1969-12-31 23:59:59.999999");
    check((*timestamp_reader.next())[0]=="0001-01-01 00:00:00.000001 BC");
    check((*timestamp_reader.next())[0]=="infinity");check((*timestamp_reader.next())[0]=="-infinity");
    check(!(*timestamp_reader.next())[0] && !timestamp_reader.next());
}

TEST_F(ResultStream, BlobEncodingAndBounds) {
    DuckDBExecutor db(instance);
    const auto blob_file=root/"blob.parquet";
    db.query("COPY (SELECT from_hex(v) AS value FROM (VALUES (''),('00015c80ff'),(NULL)) t(v)) TO "+sql_string(blob_file.string())+" (FORMAT PARQUET)");
    ParquetResultStream blob_reader(instance,blob_file.string(),{{1,"value",{TypeKind::Blob},true}});
    check((*blob_reader.next())[0]=="\\x");check((*blob_reader.next())[0]=="\\x00015c80ff");
    check(!(*blob_reader.next())[0] && !blob_reader.next());
    const auto large_blob=root/"large-blob.parquet";
    db.query("COPY (SELECT encode(repeat('x',262144)) AS value) TO "+sql_string(large_blob.string())+" (FORMAT PARQUET)");
    ParquetResultStream blob_bound(instance,large_blob.string(),{{1,"value",{TypeKind::Blob},true}});rejects([&]{blob_bound.next();});
}

TEST_F(ResultStream, OversizedTextCell) {
    DuckDBExecutor db(instance);
    const auto big=root/"big.parquet";db.query("COPY (SELECT repeat('x',600000)::VARCHAR AS label) TO "+sql_string(big.string())+" (FORMAT PARQUET)");
    ParquetResultStream huge(instance,big.string(),{{1,"label",{TypeKind::Varchar},true}});rejects([&]{huge.next();});
}

TEST_F(ResultStream, MaximumRowTransferSize) {
    DuckDBExecutor db(instance);
    const auto wide = root / "wide.parquet";
    db.query("COPY (SELECT repeat('a', 262144) AS a, repeat('b', 262144 + i::INTEGER) AS b "
        "FROM range(2) t(i) ORDER BY i) TO " + sql_string(wide.string()) + " (FORMAT PARQUET)");
    ParquetResultStream wide_reader(instance, wide.string(), {
        {1, "a", {TypeKind::Varchar}, false}, {2, "b", {TypeKind::Varchar}, false}});
    const auto exact = wide_reader.next();
    check(exact && exact->size() == 2 && (*exact)[0] == std::string(262144, 'a') &&
        (*exact)[1] == std::string(262144, 'b'));
    bool row_limit = false;
    try { wide_reader.next(); } catch (const std::runtime_error &error) {
        row_limit = std::string(error.what()) == "result row exceeds transfer limit";
    }
    check(row_limit);
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
