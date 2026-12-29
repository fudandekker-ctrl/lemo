#include "../../files/tests/storage_fixture.hpp"
#include "lemo/storage/parquet.hpp"
#include "lemo/storage/file_io_engine.hpp"
#include "lemo/executor/executor.hpp"
namespace {
using namespace lemo;
using namespace lemo::storage_test;
class ParquetContract : public Directory {
protected:
    std::unique_ptr<DuckDBExecutor> db_;
    void SetUp() override {Directory::SetUp();db_=std::make_unique<DuckDBExecutor>((root_/"spill").string());}
    void TearDown() override {db_.reset();Directory::TearDown();}
    fs::path parquet(const std::string &sql,const std::string &name="input.parquet") {
        const auto file=root_/name;
        db_->query("COPY ("+sql+") TO "+sql_string(file.string())+" (FORMAT PARQUET,ROW_GROUP_SIZE 2048)");return file;
    }
};
TEST_F(ParquetContract, GroupDistinctCountsStayWithinFooterBudget) {
    const auto file = parquet("SELECT CASE WHEN i < 2048 THEN CASE WHEN i%4<>0 THEN i%4 END "
                              "WHEN i < 4096 THEN 9 END AS k FROM range(6144) t(i)");
    auto source = inspect_parquet_files({file, file});
    const auto &groups = source.file_row_groups.at(file.string());
    ASSERT_EQ(groups.size(), 3u);
    for (const auto &g : groups) {
        ASSERT_EQ(g.distinct.size(), 1u);
        EXPECT_EQ(g.distinct[0].field_id, 1u);
        EXPECT_EQ(g.distinct[0].type.kind, LogicalTypeId::BigInt);
    }
    EXPECT_EQ(groups[0].distinct[0].distinct, 3u);
    EXPECT_EQ(groups[0].distinct[0].nulls, 512u);
    EXPECT_EQ(groups[1].distinct[0].distinct, 1u);
    EXPECT_EQ(groups[2].distinct[0].distinct, 0u);
    EXPECT_EQ(groups[2].distinct[0].nulls, 2048u);
    EXPECT_FALSE(source.statistics->columns.at(1).distinct_count);
    collect_parquet_metadata_statistics(parquet_metadata_view(source), 2);
    for (const auto &g : source.file_row_groups.at(file.string())) EXPECT_TRUE(g.distinct.empty());
}

struct TypeCase {const char *name,*sql;LogicalType expected;const char *low,*high;};
class ParquetType : public ParquetContract,public testing::WithParamInterface<TypeCase> {};
TEST_P(ParquetType, ScalarSchemaMapsExactPublicTypeAndOrdinalIdentity) {
    const auto &value=GetParam();const auto file=parquet(std::string("SELECT CAST(NULL AS ")+value.sql+") AS field");
    auto source=inspect_parquet_files({file});
    ASSERT_EQ(source.schema.size(),1u);
    EXPECT_EQ(source.schema[0].id,1u);
    EXPECT_EQ(source.schema[0].name,"field");
    EXPECT_EQ(source.schema[0].type,value.expected);
    ASSERT_TRUE(source.statistics);
    EXPECT_EQ(source.statistics->rows,1u);
    EXPECT_EQ(source.statistics->columns.at(1).null_count,1u);
}
TEST_P(ParquetType, NonNullBoundaryValuesRoundTripWithTheirDeclaredType) {
    const auto &value = GetParam();
    auto row = [&](int ordinal, const char *literal) {
        return "SELECT " + std::to_string(ordinal) + " AS pos, CAST(" + sql_string(literal) +
            " AS " + value.sql + ") AS field";
    };
    const auto expected = row(1, value.low) + " UNION ALL " + row(2, value.high);
    const auto file = parquet(expected);
    const auto source = inspect_parquet_files({file});
    ASSERT_EQ(source.schema.size(), 2u);
    EXPECT_EQ(source.schema[1].type, value.expected);
    ASSERT_TRUE(source.statistics);
    EXPECT_EQ(source.statistics->rows, 2u);
    EXPECT_EQ(source.statistics->columns.at(2).null_count, 0u);
    // Match positions as well as values. The footer alone cannot detect a
    // lost sign, a rounded decimal or timestamp, or a truncated byte string.
    const auto actual = "read_parquet(" + sql_string(file.string()) + ")";
    EXPECT_EQ(db_->query("SELECT * FROM " + actual).rows, 2u);
    EXPECT_EQ(db_->query("(" + expected + ") EXCEPT ALL SELECT * FROM " + actual).rows, 0u);
}
INSTANTIATE_TEST_SUITE_P(PublicParquetTypes,ParquetType,testing::Values(
    TypeCase{"BigInt","BIGINT",{}, "-9223372036854775808","9223372036854775807"},
    TypeCase{"Integer","INTEGER",{LogicalTypeId::Integer}, "-2147483648","2147483647"},
    TypeCase{"SmallInt","SMALLINT",{LogicalTypeId::SmallInt}, "-32768","32767"},
    TypeCase{"TinyInt","TINYINT",{LogicalTypeId::TinyInt}, "-128","127"},
    TypeCase{"UTinyInt","UTINYINT",{LogicalTypeId::UTinyInt}, "0","255"},
    TypeCase{"USmallInt","USMALLINT",{LogicalTypeId::USmallInt}, "0","65535"},
    TypeCase{"UInteger","UINTEGER",{LogicalTypeId::UInteger}, "0","4294967295"},
    TypeCase{"UBigInt","UBIGINT",{LogicalTypeId::UBigInt}, "0","18446744073709551615"},
    TypeCase{"Boolean","BOOLEAN",{LogicalTypeId::Boolean}, "false","true"},
    TypeCase{"Varchar","VARCHAR",{LogicalTypeId::Varchar}, "","中文🍋"},
    TypeCase{"Blob","BLOB",{LogicalTypeId::Blob}, "",R"(\x00\x80\xFF)"},
    TypeCase{"Uuid","UUID",{LogicalTypeId::Uuid},
             "00000000-0000-0000-0000-000000000000","ffffffff-ffff-ffff-ffff-ffffffffffff"},
    TypeCase{"Date","DATE",{LogicalTypeId::Date}, "0001-01-01","9999-12-31"},
    TypeCase{"Time","TIME",{LogicalTypeId::Time}, "00:00:00","23:59:59.999999"},
    TypeCase{"Timestamp","TIMESTAMP",{LogicalTypeId::Timestamp}, "0001-01-01","9999-12-31 23:59:59.999999"},
    TypeCase{"TimestampTz","TIMESTAMPTZ",{LogicalTypeId::TimestampTz},
             "1969-12-31 23:59:59.999999+00","2000-02-29 23:59:59.000001+08"},
    TypeCase{"Float","FLOAT",{LogicalTypeId::Float}, "-3.4028234663852886e38","3.4028234663852886e38"},
    TypeCase{"Double","DOUBLE",{LogicalTypeId::Double}, "-1.7976931348623157e308","1.7976931348623157e308"},
    TypeCase{"Decimal","DECIMAL(38,9)",{LogicalTypeId::Decimal,38,9},
             "-99999999999999999999999999999.999999999","99999999999999999999999999999.999999999"}),
    [](const testing::TestParamInfo<TypeCase> &value){return value.param.name;});
TEST_F(ParquetContract, FooterFactsUseFixedRowsAndPhysicalFileSize) {
    const auto file=parquet("SELECT i::BIGINT k FROM range(5000) t(i)");
    const auto stats=parquet_statistics(*db_,file.string());
    EXPECT_EQ(stats.rows,5000u);
    EXPECT_EQ(stats.data_bytes,fs::file_size(file));
    const auto groups=parquet_row_groups(*db_,file.string(),5000);
    ASSERT_GT(groups.size(),1u);
    uint64_t start=0;for(const auto &group:groups){EXPECT_EQ(group.row_start,start);
    EXPECT_GT(group.rows,0u);
    EXPECT_GT(group.compressed_bytes,0u);start+=group.rows;}
    EXPECT_EQ(start,5000u);
    EXPECT_TRUE(parquet_row_groups(*db_,file.string(),5000,1).empty());
    EXPECT_THROW(parquet_row_groups(*db_,file.string(),5001,1),std::runtime_error);
    EXPECT_EQ(parquet_row_groups(file,5000).size(),groups.size());
}
TEST_F(ParquetContract, FileColumnsUseIcebergIdsAndPreserveUnknownDistinctCount) {
    const auto file = parquet("SELECT * FROM (VALUES (3::INTEGER), (9001), (NULL)) t(k)");
    auto stats = parquet_statistics(*db_, file.string());
    uint64_t remaining = 1;
    collect_parquet_file_columns(*db_, file.string(), {{37, "k", {LogicalTypeId::Integer}, true}}, stats, remaining);
    ASSERT_EQ(stats.columns.size(), 1u);
    const auto &key = stats.columns.at(37);
    EXPECT_TRUE(statistics_has_exact_range(key, {LogicalTypeId::Integer}));
    EXPECT_EQ(key.minimum, 3);
    EXPECT_EQ(key.maximum, 9001);
    EXPECT_EQ(key.null_count, 1u);
    EXPECT_FALSE(key.distinct_count);
    EXPECT_EQ(remaining, 0u);
}

TEST_F(ParquetContract, FileColumnsShareBudgetAndRejectPartialRowGroupFacts) {
    const auto file = parquet("SELECT i k FROM range(5000) t(i)");
    const LogicalSchema schema{{37, "k", {}, true}};
    auto stats = parquet_statistics(*db_, file.string());
    uint64_t remaining = 1;
    collect_parquet_file_columns(*db_, file.string(), schema, stats, remaining);
    EXPECT_EQ(remaining, 0u);
    EXPECT_EQ(stats.rows, 5000u);
    EXPECT_EQ(stats.column_evidence.unavailable, StatisticsUnavailable::BudgetExceeded);
    EXPECT_FALSE(stats.columns.at(37).minimum);
    EXPECT_FALSE(stats.columns.at(37).null_count);
    TableStatistics next;
    next.rows = 17;
    collect_parquet_file_columns(*db_, "must-not-open.parquet", schema, next, remaining);
    EXPECT_EQ(next.column_evidence.unavailable, StatisticsUnavailable::BudgetExceeded);
    EXPECT_TRUE(next.columns.empty());
    EXPECT_EQ(next.rows, 17u);
}

struct GroupBudget {const char *name;uint64_t budget;bool valid;};
class ParquetBudget : public ParquetContract,public testing::WithParamInterface<GroupBudget> {};
TEST_P(ParquetBudget, BudgetValidationRunsBeforeOpeningFile) {
    if(GetParam().valid) EXPECT_TRUE(parquet_row_groups(*db_,(root_/"absent").string(),0,GetParam().budget).empty());
    else EXPECT_THROW(parquet_row_groups(*db_,(root_/"absent").string(),0,GetParam().budget),std::invalid_argument);
}
INSTANTIATE_TEST_SUITE_P(GroupBudgets,ParquetBudget,testing::Values(GroupBudget{"Disabled",0,true},GroupBudget{"Overflow",10001,false}),
    [](const testing::TestParamInfo<GroupBudget> &value){return value.param.name;});
TEST_F(ParquetContract, RepeatedFileOccurrencesPreserveBagCountsButInspectIdentityOnce) {
    const auto file=parquet("SELECT * FROM (VALUES (1::BIGINT),(1),(NULL)) t(k)");
    auto source=inspect_parquet_files({file,file});
    ASSERT_TRUE(source.statistics);
    EXPECT_EQ(source.files,(std::vector<fs::path>{file,file}));
    EXPECT_EQ(source.file_statistics.size(),1u);
    EXPECT_EQ(source.statistics->rows,6u);
    EXPECT_EQ(source.statistics->data_bytes,2*fs::file_size(file));
    const auto &column=source.statistics->columns.at(1);
    EXPECT_EQ(column.null_count,2u);
    EXPECT_EQ(column.distinct_count,1u);
    EXPECT_EQ(column.minimum,1);
    EXPECT_EQ(column.maximum,1);
}
TEST_F(ParquetContract, SharedLocalFilesChangeIdentityDomainWithoutChangingMultiplicity) {
    const auto file=parquet("SELECT 7::BIGINT k");auto source=inspect_shared_parquet_files({file,file});
    EXPECT_TRUE(source.files.empty());
    EXPECT_EQ(source.object_uris,(std::vector<std::string>{"file://"+file.string(),"file://"+file.string()}));
    EXPECT_EQ(source.file_statistics.size(),1u);
    EXPECT_EQ(source.file_statistics.begin()->first,"file://"+file.string());
    EXPECT_EQ(source.statistics->rows,2u);
}
TEST_F(ParquetContract, DecimalDateAndAllNullRangesHaveExactIndependentExpectations) {
    const auto file=parquet("SELECT * FROM (VALUES (-1.23::DECIMAL(9,2),DATE '1969-12-31',NULL::BIGINT),(2.34,DATE '1970-01-02',NULL),(NULL,NULL,NULL)) t(d,day,empty)");
    auto source=inspect_parquet_files({file});const auto &columns=source.statistics->columns;
    ASSERT_TRUE(columns.at(1).decimal_range);
    EXPECT_EQ(columns.at(1).decimal_range->minimum,-123);
    EXPECT_EQ(columns.at(1).decimal_range->maximum,234);
    EXPECT_EQ(columns.at(1).null_count,1u);
    EXPECT_EQ(columns.at(2).minimum,-1);
    EXPECT_EQ(columns.at(2).maximum,1);
    EXPECT_EQ(columns.at(3).null_count,3u);
    EXPECT_EQ(columns.at(3).distinct_count,0u);
    EXPECT_EQ(columns.at(3).range_evidence.unavailable,StatisticsUnavailable::NoNonNullValues);
}
TEST_F(ParquetContract, MissingBaseStatisticsAreNotInvented) {
    ParquetSourceMetadata source;source.files={root_/"absent"};
    collect_parquet_metadata_statistics(parquet_metadata_view(source));
    EXPECT_FALSE(source.statistics);
    EXPECT_TRUE(source.file_statistics.empty());
}
TEST_F(ParquetContract, ProvidedEvidenceSurvivesFooterCollection) {
    const auto file=parquet("SELECT i::BIGINT k FROM range(3) t(i)");auto source=inspect_parquet_files({file});
    auto &provided=source.statistics->columns.at(1);provided.distinct_count=3;provided.ndv_evidence={StatisticsOrigin::Provided,StatisticsUnavailable::None};
    provided.minimum=-5;provided.maximum=10;provided.range_evidence={StatisticsOrigin::Provided,StatisticsUnavailable::None};
    collect_parquet_metadata_statistics(parquet_metadata_view(source));
    const auto &result=source.statistics->columns.at(1);
    EXPECT_EQ(result.distinct_count,3u);
    EXPECT_EQ(result.minimum,-5);
    EXPECT_EQ(result.maximum,10);
    EXPECT_EQ(result.ndv_evidence.origin,StatisticsOrigin::Provided);
    EXPECT_EQ(result.range_evidence.origin,StatisticsOrigin::Provided);
}
TEST_F(ParquetContract, RowGroupCollectionValidatesAllFixedFilesBeforeReading) {
    ParquetSourceMetadata source;source.files={root_/"first",root_/"second"};source.file_statistics[(root_/"first").string()]={};
    EXPECT_THROW(collect_parquet_row_groups(parquet_metadata_view(source),1),std::invalid_argument);
    EXPECT_TRUE(source.file_row_groups.empty());
}
TEST_F(ParquetContract, StatisticsBudgetFallbackRetainsRowsAndMakesEvidenceExplicit) {
    const auto file=parquet("SELECT i::BIGINT k FROM range(5000) t(i)");auto source=inspect_parquet_files({file});
    source.statistics->columns.clear();collect_parquet_metadata_statistics(parquet_metadata_view(source),1);
    EXPECT_EQ(source.statistics->rows,5000u);
    EXPECT_EQ(source.statistics->column_evidence.unavailable,StatisticsUnavailable::BudgetExceeded);
    EXPECT_FALSE(source.statistics->columns.at(1).minimum);
}
TEST_F(ParquetContract, ChangedFixedFooterCountDoesNotPublishPartialColumnEvidence) {
    const auto file=parquet("SELECT 7::BIGINT k");auto source=inspect_parquet_files({file});source.file_statistics.at(file.string()).rows=2;
    source.statistics->columns.clear();
    EXPECT_THROW(collect_parquet_metadata_statistics(parquet_metadata_view(source)),std::runtime_error);
    EXPECT_TRUE(source.statistics->columns.empty());
}
TEST_F(ParquetContract, InconsistentFilesRejectWithoutPromotingSchema) {
    const auto first=parquet("SELECT 1::BIGINT k","first.parquet"),second=parquet("SELECT 'text'::VARCHAR k","second.parquet");
    EXPECT_THROW(inspect_parquet_files({first,second}),std::invalid_argument);
}
TEST_F(ParquetContract, NestedSchemaIsRejectedInsteadOfInventingPublicType) {
    const auto file=parquet("SELECT [1,2] AS list");
    EXPECT_THROW(inspect_parquet_files({file}),std::invalid_argument);
}
class LocalObjectProvider final : public DuckDBFileIO {
public:
    fs::path file;mutable unsigned configured=0,locations=0,identities=0;
    std::string read_metadata(const std::string &) const override {throw std::runtime_error("not a metadata read");}
    std::string canonical_uri(const std::string &) const override {++identities;return "s3://unit/fixed";}
    std::string scan_location(const std::string &) const override {++locations;return file.string();}
    void configure(DuckDBExecutor &) const override {++configured;}
};
TEST_F(ParquetContract, ObjectIdentityAndPhysicalLocationRemainSeparateAndDeduplicated) {
    LocalObjectProvider io;io.file=parquet("SELECT 1::BIGINT k");auto source=inspect_parquet_objects({"s3://unit/alias","s3://unit/fixed"},io);
    EXPECT_EQ(io.configured,1u);
    EXPECT_EQ(io.identities,2u);
    EXPECT_EQ(io.locations,1u);
    EXPECT_EQ(source.object_uris,(std::vector<std::string>{"s3://unit/fixed","s3://unit/fixed"}));
    EXPECT_EQ(source.statistics->rows,2u);
    EXPECT_EQ(source.file_statistics.size(),1u);
}
TEST_F(ParquetContract, ObjectGroupsUseCanonicalIdentityAndSkipMissingCounts) {
    LocalObjectProvider io;
    io.file = parquet("SELECT i%7 AS k, i*1000003 AS sparse FROM range(4096) t(i)");
    auto source = inspect_parquet_objects({"s3://unit/alias"}, io);
    const auto &groups = source.file_row_groups.at("s3://unit/fixed");
    ASSERT_EQ(groups.size(), 2u);
    for (const auto &group : groups) {
        ASSERT_EQ(group.distinct.size(), 1u);
        EXPECT_EQ(group.distinct.front().field_id, 1u);
        EXPECT_EQ(group.distinct.front().distinct, 7u);
    }
    EXPECT_FALSE(source.file_row_groups.count(io.file.string()));
}
TEST_F(ParquetContract, WholeObjectInputIsValidatedBeforeConfiguringProvider) {
    LocalObjectProvider io;
    EXPECT_THROW(inspect_parquet_objects({"s3://unit/a","s3://unit/*"},io),std::invalid_argument);
    EXPECT_EQ(io.configured,0u);
    EXPECT_EQ(io.locations,0u);
}
TEST_F(ParquetContract, EmptySourceDerivesZeroFactsWithoutAnyFooter) {
    ParquetSourceMetadata source;source.empty_source=true;source.schema={{1,"k",{},true}};source.statistics=TableStatistics{};
    collect_parquet_metadata_statistics(parquet_metadata_view(source));
    EXPECT_EQ(source.statistics->columns.at(1).null_count,0u);
    EXPECT_EQ(source.statistics->columns.at(1).distinct_count,0u);
}
}
int main(int argc,char **argv) {lemo::test::initialize_googletest(argc,argv);return RUN_ALL_TESTS();}
