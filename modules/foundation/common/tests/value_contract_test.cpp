#include "gtest_runner.hpp"
#include "lemo/common/schema.hpp"
#include "lemo/common/statistics.hpp"
#include "lemo/common/wire_text.hpp"
#include "lemo/common/expression.hpp"
#include "lemo/common/integer_series.hpp"
#include "lemo/common/floating_point.hpp"
#include "lemo/common/iceberg_day.hpp"
#include "lemo/common/wire_size.hpp"
#include <sstream>
#include <climits>
namespace {
using namespace lemo;
struct TypeCase { const char *name; LogicalTypeId kind; const char *sql; };
class FoundationType : public testing::TestWithParam<TypeCase> {};
TEST_P(FoundationType, PublicTypeHasFixedSqlAndRejectsPrecision) {
    LogicalType type{GetParam().kind};
    EXPECT_EQ(type_sql(type), GetParam().sql);
    validate_schema({{1, "value", type, true}});
    type.precision = 1;
    EXPECT_THROW(type_sql(type), std::invalid_argument);
}
INSTANTIATE_TEST_SUITE_P(Scalars, FoundationType, testing::Values(
    TypeCase{"BigInt", LogicalTypeId::BigInt, "BIGINT"}, TypeCase{"Integer", LogicalTypeId::Integer, "INTEGER"},
    TypeCase{"SmallInt", LogicalTypeId::SmallInt, "SMALLINT"}, TypeCase{"TinyInt", LogicalTypeId::TinyInt, "TINYINT"},
    TypeCase{"UTinyInt", LogicalTypeId::UTinyInt, "UTINYINT"}, TypeCase{"USmallInt", LogicalTypeId::USmallInt, "USMALLINT"},
    TypeCase{"UInteger", LogicalTypeId::UInteger, "UINTEGER"}, TypeCase{"UBigInt", LogicalTypeId::UBigInt, "UBIGINT"},
    TypeCase{"Double", LogicalTypeId::Double, "DOUBLE"}, TypeCase{"Float", LogicalTypeId::Float, "FLOAT"},
    TypeCase{"Boolean", LogicalTypeId::Boolean, "BOOLEAN"}, TypeCase{"Varchar", LogicalTypeId::Varchar, "VARCHAR"},
    TypeCase{"Date", LogicalTypeId::Date, "DATE"}, TypeCase{"Time", LogicalTypeId::Time, "TIME"},
    TypeCase{"Timestamp", LogicalTypeId::Timestamp, "TIMESTAMP"}, TypeCase{"TimestampTz", LogicalTypeId::TimestampTz, "TIMESTAMP WITH TIME ZONE"},
    TypeCase{"Uuid", LogicalTypeId::Uuid, "UUID"}, TypeCase{"Blob", LogicalTypeId::Blob, "BLOB"}), [](const auto &v) { return v.param.name; });
TEST(FoundationSchema, DecimalIdentifierBindingAndCastKeepExactMetadata) {
    EXPECT_EQ(type_sql({LogicalTypeId::Decimal, 38, 38}), "DECIMAL(38,38)");
    EXPECT_THROW(type_sql({LogicalTypeId::Decimal, 0, 0}), std::invalid_argument);
    EXPECT_THROW(type_sql({LogicalTypeId::Decimal, 39, 0}), std::invalid_argument);
    EXPECT_THROW(type_sql({LogicalTypeId::Decimal, 3, 4}), std::invalid_argument);
    EXPECT_EQ(sql_identifier("a\"b"), "\"a\"\"b\"");
    EXPECT_THROW(sql_identifier(std::string("a\0b", 3)), std::invalid_argument);
    LogicalSchema schema{{7, "x", {LogicalTypeId::Integer}, true}}; auto value = bind_column(3, "table", schema, "x");
    EXPECT_EQ(value->relation_id, 3u);
    EXPECT_EQ(value->column_id, 7u);
    EXPECT_EQ(value->qualifier, "table");
    EXPECT_TRUE(value->nullable);
    EXPECT_THROW(bind_column(0, "table", schema, "x"), std::invalid_argument);
    EXPECT_THROW(bind_column(3, "table", schema, "missing"), std::invalid_argument);
    EXPECT_EQ(cast_expression(value, value->type), value); auto cast = cast_expression(value, {LogicalTypeId::BigInt});
    EXPECT_EQ(cast->kind, ExpressionKind::Cast);
    EXPECT_TRUE(cast->nullable);
    ASSERT_EQ(cast->children.size(), 1u);
    EXPECT_EQ(cast->children[0], value);
    EXPECT_THROW(cast_expression({}, {}), std::invalid_argument);
}
TEST(FoundationSchema, ScalarMappingUsesEachDomainKeyAndRejectsAmbiguity) {
    using L = LogicalTypeId;
    using S = StorageTypeId;
    using namespace table_type_detail;
    // Synthetic keys: the two columns are sparse, reordered and deliberately
    // disagree even where the same number occurs in both domains.
    constexpr ScalarTypeMapping pairs[] = {{L::UBigInt, S::Integer}, {L::Integer, S::Date}};
    static_assert(valid_mappings(pairs));
    const auto *forward = find_mapping(pairs, &ScalarTypeMapping::logical, L::Integer);
    const auto *reverse = find_mapping(pairs, &ScalarTypeMapping::storage, S::Integer);
    ASSERT_NE(forward, nullptr);
    ASSERT_NE(reverse, nullptr);
    EXPECT_EQ(forward->storage, S::Date);
    EXPECT_EQ(reverse->logical, L::UBigInt);
    EXPECT_EQ(find_mapping(pairs, &ScalarTypeMapping::logical, L::Date), nullptr);
    EXPECT_EQ(find_mapping(pairs, &ScalarTypeMapping::storage, S::UBigInt), nullptr);
    constexpr ScalarTypeMapping repeated_logical[] = {{L::Date, S::Date}, {L::Date, S::Integer}};
    constexpr ScalarTypeMapping repeated_storage[] = {{L::Date, S::Date}, {L::Integer, S::Date}};
    static_assert(!valid_mappings(repeated_logical));
    static_assert(!valid_mappings(repeated_storage));
    for (const int id : {-1, 19, 20, 999}) {
        SCOPED_TRACE(id);
        EXPECT_THROW(scalar_storage_type({static_cast<L>(id)}), std::invalid_argument);
        EXPECT_THROW(logical_scalar_type({static_cast<S>(id)}), std::invalid_argument);
    }
}
TEST(FoundationSchema, InternalTreeRoundTripAndPublicRejection) {
    StorageType structure{StorageTypeId::InternalStruct}; structure.child_names = {"A\"B", "items"};
    StorageType list{StorageTypeId::InternalList}; list.children = {{StorageTypeId::BigInt}}; structure.children = {{StorageTypeId::Decimal, 5, 2}, list};
    EXPECT_EQ(type_sql(structure), "STRUCT(\"A\"\"B\" DECIMAL(5,2), \"items\" BIGINT[])");
    StorageType decoded{StorageTypeId::InternalStruct}; std::istringstream in(storage_type_suffix(structure)); read_storage_type_suffix(in, decoded);
    EXPECT_EQ(decoded, structure);
    EXPECT_NO_THROW(validate_storage_schema({{1, "s", structure, false}}));
    EXPECT_THROW(logical_scalar_schema({{1, "s", structure, false}}), std::invalid_argument);
    auto duplicate = structure; duplicate.child_names = {"x", "X"};
    EXPECT_THROW(type_sql(duplicate), std::invalid_argument);
    auto malformed = list; malformed.children.clear();
    EXPECT_THROW(type_sql(malformed), std::invalid_argument);
    StorageType scalar{StorageTypeId::BigInt}; scalar.children = {{StorageTypeId::BigInt}};
    EXPECT_THROW(type_sql(scalar), std::invalid_argument);
}
TEST(FoundationSchema, StorageValidationChecksNestedScalarParametersBeforeDecoding) {
    for (const auto &invalid : std::vector<StorageType>{
            {StorageTypeId::Decimal, 257, 1}, {StorageTypeId::Decimal, 9, 10},
            {StorageTypeId::BigInt, 1, 0}, {static_cast<StorageTypeId>(999)}}) {
        StorageType list{StorageTypeId::InternalList};
        list.children = {invalid};
        EXPECT_THROW(validate_storage_type(list), std::invalid_argument);
        EXPECT_THROW(validate_storage_schema({{1, "xs", list}}), std::invalid_argument);
        EXPECT_THROW(storage_type_suffix(list), std::invalid_argument);
    }
}
TEST(FoundationSchema, DuplicateIdsNamesAndStorageDepthAreRejected) {
    EXPECT_THROW(validate_schema({}), std::invalid_argument);
    EXPECT_THROW(validate_schema({{1, "a", {}, false}, {1, "b", {}, false}}), std::invalid_argument);
    EXPECT_THROW(validate_schema({{1, "a", {}, false}, {2, "a", {}, false}}), std::invalid_argument);
    StorageType deep{StorageTypeId::BigInt}; for (unsigned i = 0; i < 32; ++i) { StorageType next{StorageTypeId::InternalList}; next.children = {deep}; deep = std::move(next); }
    EXPECT_NO_THROW(type_sql(deep)); StorageType excess{StorageTypeId::InternalList}; excess.children = {deep};
    EXPECT_THROW(type_sql(excess), std::invalid_argument);
    EXPECT_EQ(widened_integer_type({LogicalTypeId::UBigInt}), (LogicalType{LogicalTypeId::Decimal, 20, 0}));
}
struct SeriesCase { const char *name; int64_t first, last, step; std::optional<uint64_t> count; };
class FoundationSeries : public testing::TestWithParam<SeriesCase> {};
TEST_P(FoundationSeries, InclusiveCardinalityDoesNotOverflowSignedEndpoints) {
    const auto &v = GetParam();
    EXPECT_EQ(integer_series_cardinality({integer_expression(v.first), integer_expression(v.last), integer_expression(v.step)}), v.count);
}
INSTANTIATE_TEST_SUITE_P(Domains, FoundationSeries, testing::Values(
    SeriesCase{"Ascending", -5, 5, 2, 6}, SeriesCase{"Descending", 5, -5, -3, 4},
    SeriesCase{"EmptyAscending", 2, 1, 1, 0}, SeriesCase{"EmptyDescending", 1, 2, -1, 0},
    SeriesCase{"ZeroStepUnknown", 0, 10, 0, {}}, SeriesCase{"Singleton", INT64_MAX, INT64_MAX, 1, 1},
    SeriesCase{"MinimumStride", 0, INT64_MIN, INT64_MIN, 2}, SeriesCase{"WideDistance", INT64_MIN, INT64_MAX, INT64_MAX, 3}), [](const auto &v) { return v.param.name; });
TEST(FoundationSeries, NullInvalidDimensionsAndUnrepresentableDomain) {
    EXPECT_EQ(integer_series_cardinality({null_expression(), integer_expression(1), integer_expression(0)}), std::optional<uint64_t>{0});
    EXPECT_THROW(integer_series_cardinality({}), std::invalid_argument);
    EXPECT_THROW(integer_series_cardinality({{}, integer_expression(1), integer_expression(1)}), std::invalid_argument);
    EXPECT_THROW(integer_series_cardinality({integer_expression(INT64_MIN), integer_expression(INT64_MAX), integer_expression(1)}), std::invalid_argument);
    auto decimal = decimal_expression("-12.30");
    EXPECT_EQ(decimal->name, "-12.30");
    EXPECT_EQ(decimal->type, (LogicalType{LogicalTypeId::Decimal, 4, 2}));
    EXPECT_THROW(decimal_expression("1."), std::invalid_argument);
    EXPECT_THROW(decimal_expression("+1.0"), std::invalid_argument);
}
TEST(FoundationStatistics, DecimalRangeRequiresExactCompatibleEvidenceAndBounds) {
    ColumnStatistics column; column.type = {LogicalTypeId::Decimal, 3, 1};
    column.decimal_range = DecimalStatisticsRange{-999, 999};
    column.range_evidence = {StatisticsOrigin::FullScan, StatisticsUnavailable::None};
    EXPECT_TRUE(statistics_has_exact_decimal_range(column, column.type));
    column.decimal_range->maximum = 1000;
    EXPECT_FALSE(statistics_has_exact_decimal_range(column, column.type));
    column.decimal_range = DecimalStatisticsRange{1, -1};
    EXPECT_FALSE(statistics_has_exact_decimal_range(column, column.type));
    column.decimal_range = DecimalStatisticsRange{-999, 999};
    column.range_evidence.origin = StatisticsOrigin::Provided;
    EXPECT_FALSE(statistics_has_exact_decimal_range(column, column.type));
    column.range_evidence.origin = StatisticsOrigin::ParquetFooter;
    EXPECT_TRUE(statistics_has_exact_decimal_range(column, column.type));
    EXPECT_FALSE(statistics_has_exact_decimal_range(column, {LogicalTypeId::Decimal, 4, 1}));
}
TEST(FoundationStatistics, DecimalMergeAllNullAndUnknownCountsDoNotInventFacts) {
    TableStatistics first{3, 10}, second{2, 20};
    ColumnStatistics column; column.type = {LogicalTypeId::Decimal, 3, 1};
    column.decimal_range = DecimalStatisticsRange{-20, 50}; column.null_count = 0;
    column.range_evidence = {StatisticsOrigin::FullScan, StatisticsUnavailable::None};
    first.columns[1] = column;
    column.decimal_range = DecimalStatisticsRange{-30, 40}; second.columns[1] = column;
    add_statistics(first, second);
    ASSERT_TRUE(first.columns.at(1).decimal_range);
    EXPECT_EQ(first.columns.at(1).decimal_range->minimum, -30);
    EXPECT_EQ(first.columns.at(1).decimal_range->maximum, 50);
    column.decimal_range.reset(); column.null_count = 2;
    column.range_evidence = {StatisticsOrigin::ParquetFooter, StatisticsUnavailable::NoNonNullValues}; second.columns[1] = column;
    add_statistics(first, second);
    EXPECT_EQ(first.columns.at(1).decimal_range->minimum, -30);
    second.rows_known = false; add_statistics(first, second);
    EXPECT_FALSE(first.rows_known); EXPECT_EQ(first.rows, 0u); EXPECT_TRUE(first.columns.empty());
    EXPECT_EQ(first.column_evidence.unavailable, StatisticsUnavailable::MissingInput);
    TableStatistics full{1, UINT64_MAX}, extra{1, 1};
    EXPECT_THROW(add_statistics(full, extra), std::runtime_error);
    EXPECT_EQ(full.rows, 1u); EXPECT_EQ(full.data_bytes, UINT64_MAX);
}
TEST(FoundationStatistics, PrimitiveAndDateRangeBoundsRejectSentinelsAndWrongDomains) {
    EXPECT_TRUE(statistics_valid_range({LogicalTypeId::TinyInt}, -128, 127));
    EXPECT_FALSE(statistics_valid_range({LogicalTypeId::TinyInt}, -129, 127));
    EXPECT_TRUE(statistics_valid_range({LogicalTypeId::UInteger}, 0, UINT32_MAX));
    EXPECT_FALSE(statistics_valid_range({LogicalTypeId::UInteger}, -1, UINT32_MAX));
    EXPECT_FALSE(statistics_valid_range({LogicalTypeId::Date}, -INT32_MAX, 0));
    EXPECT_FALSE(statistics_valid_range({LogicalTypeId::Date}, 0, INT32_MAX));
    EXPECT_TRUE(statistics_valid_range({LogicalTypeId::Date}, -INT32_MAX + 1, INT32_MAX - 1));
    EXPECT_FALSE(statistics_valid_range({LogicalTypeId::Double}, 0, 1));
    EXPECT_FALSE(statistics_valid_range({LogicalTypeId::BigInt}, 2, 1));
    EXPECT_STREQ(statistics_unavailable_name(StatisticsUnavailable::BudgetExceeded), "budget-exceeded");
    EXPECT_STREQ(statistics_unavailable_name(static_cast<StatisticsUnavailable>(999)), "unknown");
}
TEST(FoundationEncoding, TextReaderRefusesMalformedAndTrailingFieldsWithSuccessControl) {
    EXPECT_TRUE(wire_text::valid_key(std::string(240, 'a')));
    EXPECT_FALSE(wire_text::valid_key(std::string(241, 'a')));
    EXPECT_FALSE(wire_text::valid_key("../a"));
    EXPECT_EQ(wire_text::integer("65535", 65535), 65535u);
    EXPECT_THROW(wire_text::integer("65536", 65535), std::runtime_error);
    EXPECT_THROW(wire_text::integer("+1", 65535), std::runtime_error);
    std::istringstream valid(" \"a\\\"b\"  ");
    EXPECT_EQ(wire_text::quoted(valid), "a\"b"); wire_text::finish(valid);
    std::istringstream unquoted("a");
    EXPECT_THROW(wire_text::quoted(unquoted), std::runtime_error);
    std::istringstream trailing("extra");
    EXPECT_THROW(wire_text::finish(trailing), std::runtime_error);
}
TEST(FoundationExpression, ScalarAliasesPreserveCanonicalMetadata) {
    const auto verify = [](const char *alias, const char *canonical, ScalarFamily family, size_t arity) {
        for (const auto *name : {alias, canonical}) {
            SCOPED_TRACE(name);
            const auto entry = scalar_contract(name);
            EXPECT_STREQ(entry.name, name);
            EXPECT_STREQ(entry.native_name, canonical);
            EXPECT_EQ(entry.family, family);
            EXPECT_EQ(entry.min_args, arity);
            EXPECT_EQ(entry.max_args, arity);
        }
    };
    verify("ceiling", "ceil", ScalarFamily::NumericIntegral, 1);
    verify("power", "pow", ScalarFamily::NumericBinary, 2);
    verify("char_length", "length", ScalarFamily::TextMeasure, 1);
}
TEST(FoundationExpression, ScalarWhitelistPreservesAliasesArityAndFamilies) {
    const auto substring = scalar_contract("substring");
    EXPECT_EQ(substring.family, ScalarFamily::Substring);
    EXPECT_EQ(substring.min_args, 2u); EXPECT_EQ(substring.max_args, 3u);
    const auto in = scalar_contract("not_in");
    EXPECT_EQ(in.family, ScalarFamily::Membership);
    EXPECT_EQ(in.min_args, 2u); EXPECT_EQ(in.max_args, 10000u);
    EXPECT_STREQ(scalar_contract("btrim").native_name, "trim");
    EXPECT_STREQ(scalar_contract("strpos").native_name, "strpos");
    EXPECT_STREQ(scalar_contract("upper").native_name, "upper");
    EXPECT_STREQ(scalar_contract("lower").native_name, "lower");
    EXPECT_STREQ(scalar_contract("date_extract").native_name, "date_part");
    EXPECT_STREQ(scalar_contract("octet_length").native_name, "strlen");
    for (const auto *alias : {"trim", "instr", "substr", "translate", "strlen", "date_part", "extract", "||"})
        EXPECT_THROW(scalar_contract(alias), std::invalid_argument) << alias;
    EXPECT_STREQ(scalar_contract("null_if").native_name, "nullif");
    EXPECT_STREQ(scalar_contract("concat_operator").native_name, "||");
    EXPECT_THROW(scalar_contract("ABS"), std::invalid_argument);
    EXPECT_THROW(scalar_contract("unknown"), std::invalid_argument);
    EXPECT_EQ(scalar_contract("abs").family, ScalarFamily::Absolute);
}
TEST(FoundationEncoding, BinaryFloatIdentityAndNegativeDayFloorHaveFixedValues) {
    EXPECT_EQ(iceberg_float_bits(float_from_bits<double>(0x7ff0000000000001ULL)), 0x7ff8000000000000ULL);
    EXPECT_EQ(iceberg_float_bits(-0.0), 0x8000000000000000ULL);
    EXPECT_EQ(float_equality_key(-0.0), 0u);
    EXPECT_EQ(iceberg_float_bits(float_from_bits<float>(0x7f800001U)), 0x7fc00000U);
    EXPECT_EQ(iceberg_day(-1), -1);
    EXPECT_EQ(iceberg_day(-86400000000LL), -1);
    EXPECT_EQ(iceberg_day(-86400000001LL), -2);
    EXPECT_EQ(iceberg_day(86400000000LL), 1);
}
TEST(FoundationEncoding, WireEscapingCountingAndSignedMinimumAreExact) {
    WireSizeCounter counter; counter << wire_quoted("a\"b\\c"); const auto size = counter.size();
    EXPECT_EQ(size.bytes, 9u);
    EXPECT_EQ(size.quotes, 3u);
    EXPECT_EQ(size.backslashes, 3u);
    std::ostringstream out; out << wire_quoted("a\"b\\c");
    EXPECT_EQ(out.str(), "\"a\\\"b\\\\c\"");
    WireSizeCounter nested; nested << wire_quoted(out.str());
    EXPECT_EQ(nested.size().bytes, 17u);
    WireSizeCounter number; number << INT64_MIN;
    EXPECT_EQ(number.size().bytes, 20u);
    WireSizeCounter hex; hex << wire_quoted_hex(std::string("\0\xff", 2));
    EXPECT_EQ(hex.size().bytes, 6u);
    std::ostringstream encoded;
    encoded << wire_quoted_hex("") << wire_quoted_hex(std::string("\0\x0f\x10\x80\xab\xff", 6));
    EXPECT_EQ(encoded.str(), "\"\"\"000f1080abff\"");
    EXPECT_THROW(counter << std::string_view("x\0y", 3), std::invalid_argument);
}
}
int main(int argc, char **argv) { lemo::test::initialize_googletest(argc, argv); return RUN_ALL_TESTS(); }
