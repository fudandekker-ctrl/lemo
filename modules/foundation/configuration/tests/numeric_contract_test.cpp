#include "gtest_runner.hpp"
#include "lemo/configuration/time_unit.hpp"
#include "lemo/configuration/byte_unit.hpp"
#include "lemo/configuration/java_number_parsing.hpp"
#include <cfenv>
#include <cmath>
#include <climits>
namespace {
using lemo::util::TimeUnit;
using lemo::network::util::ByteUnit;
using lemo::internal::config::JavaNumberParsing;
using lemo::internal::config::NumberFormatError;
TEST(FoundationTimeUnit, ConvertsAndTruncatesTowardZeroWithSaturation) {
    EXPECT_EQ(TimeUnit::NANOSECONDS.convert(1, TimeUnit::DAYS), 86400000000000LL);
    EXPECT_EQ(TimeUnit::SECONDS.convert(-1999, TimeUnit::MILLISECONDS), -1);
    EXPECT_EQ(TimeUnit::MICROSECONDS.convert(1999, TimeUnit::NANOSECONDS), 1);
    EXPECT_EQ(TimeUnit::NANOSECONDS.convert(INT64_MAX, TimeUnit::DAYS), INT64_MAX);
    EXPECT_EQ(TimeUnit::NANOSECONDS.convert(INT64_MIN, TimeUnit::DAYS), INT64_MIN);
    EXPECT_EQ(TimeUnit::NANOSECONDS.convert(INT64_MAX / 1000, TimeUnit::MICROSECONDS), (INT64_MAX / 1000) * 1000);
    EXPECT_EQ(TimeUnit::HOURS.convert(INT64_MIN, TimeUnit::HOURS), INT64_MIN);
    EXPECT_EQ(TimeUnit::MINUTES.convert(2, TimeUnit::HOURS), 120);
}
TEST(FoundationByteUnit, RetainsSparkOverflowAndNegativeConversionContract) {
    EXPECT_EQ(ByteUnit::MiB.to_bytes(3), 3145728);
    EXPECT_EQ(ByteUnit::BYTE.to_kib(-1025), -1);
    EXPECT_EQ(ByteUnit::GiB.to_mib(2), 2048);
    EXPECT_EQ(ByteUnit::PiB.to_tib(1), 1024);
    EXPECT_EQ(ByteUnit::TiB.to_pib(1024), 1);
    EXPECT_EQ(ByteUnit::KiB.convert_from(2048, ByteUnit::BYTE), 2);
    EXPECT_THROW(ByteUnit::KiB.convert_to(INT64_MAX, ByteUnit::BYTE), std::invalid_argument);
    EXPECT_THROW(ByteUnit::KiB.to_bytes(-1), std::invalid_argument);
    // Spark toBytes multiplies Java long directly, unlike convertTo's positive guard.
    EXPECT_EQ(ByteUnit::KiB.to_bytes(INT64_MAX), -1024);
    EXPECT_EQ(ByteUnit::KiB.convert_to(INT64_MIN, ByteUnit::BYTE), 0);
    EXPECT_EQ(ByteUnit::BYTE.to_bytes(0), 0);
}
TEST(FoundationJavaNumber, IntegerBoundsSignsAndUnsupportedUnicode) {
    EXPECT_EQ(JavaNumberParsing::integer<int32_t>("+2147483647"), INT32_MAX);
    EXPECT_EQ(JavaNumberParsing::integer<int64_t>("-9223372036854775808"), INT64_MIN);
    EXPECT_EQ(JavaNumberParsing::integer<int64_t>("-0"), 0);
    for (const auto *value : {"", "+", " 1", "1 ", "1.0", "0x1", "9223372036854775808"}) {
        SCOPED_TRACE(value);
        EXPECT_THROW(JavaNumberParsing::integer<int64_t>(value), NumberFormatError);
    }
    EXPECT_THROW(JavaNumberParsing::integer<int32_t>("2147483648"), NumberFormatError);
    EXPECT_THROW(JavaNumberParsing::integer<int64_t>("\xc2\xb2"), std::logic_error);
}
struct DoubleCase { const char *name; const char *text; double expected; };
class FoundationJavaDouble : public testing::TestWithParam<DoubleCase> {};
TEST_P(FoundationJavaDouble, UsesJavaGrammarAndBinary64ReferenceValues) {
    EXPECT_EQ(JavaNumberParsing::double_value(GetParam().text), GetParam().expected);
}
INSTANTIATE_TEST_SUITE_P(Valid, FoundationJavaDouble, testing::Values(
    DoubleCase{"Hex", "0x1.8p+2", 6.0}, DoubleCase{"Suffix", "  +1.25D\t", 1.25},
    DoubleCase{"Fraction", ".5", 0.5}, DoubleCase{"Exponent", "12e-1f", 1.2},
    DoubleCase{"Subnormal", "0x0.0000000000001p-1022", std::numeric_limits<double>::denorm_min()}),
    [](const auto &value) { return value.param.name; });
TEST(FoundationJavaNumber, RejectsLibcExtensionsAndRetainsSignedUnderflowAndInfinity) {
    for (const auto *text : {"nan", "inf", "NaNf", "0x1", "1_000", "1e", "1,5", "1 2", "--1", "."}) {
        SCOPED_TRACE(text);
        EXPECT_THROW(JavaNumberParsing::double_value(text), NumberFormatError);
    }
    EXPECT_TRUE(std::isnan(JavaNumberParsing::double_value("-NaN")));
    EXPECT_EQ(JavaNumberParsing::double_value("-Infinity"), -std::numeric_limits<double>::infinity());
    EXPECT_TRUE(std::isinf(JavaNumberParsing::double_value("1e9999")));
    EXPECT_TRUE(std::signbit(JavaNumberParsing::double_value("-1e-9999")));
    EXPECT_EQ(JavaNumberParsing::double_value(std::string("\0 2\0", 4)), 2);
    EXPECT_THROW(JavaNumberParsing::double_value(std::string("1\0.5", 5)), NumberFormatError);
}
TEST(FoundationJavaNumber, NonNearestRoundingIsExplicitlyRejectedAndRestored) {
    const int previous = std::fegetround();
    struct Restore { int value; ~Restore() { std::fesetround(value); } } restore{previous};
    ASSERT_EQ(std::fesetround(FE_DOWNWARD), 0);
    EXPECT_THROW(JavaNumberParsing::double_value("1.25"), std::logic_error);
    ASSERT_EQ(std::fesetround(FE_TONEAREST), 0);
    EXPECT_EQ(JavaNumberParsing::double_value("1.25"), 1.25);
}
}
int main(int argc, char **argv) { lemo::test::initialize_googletest(argc, argv); return RUN_ALL_TESTS(); }
