#include "gtest_runner.hpp"
#include "lemo/configuration/config_builder.hpp"
#include "lemo/configuration/spark_conf.hpp"
#include "lemo/configuration/java_utils.hpp"
#include <limits>
#include <cmath>
#include <locale>
namespace {
namespace c = lemo::internal::config;
void check(bool value, const char *text) { if (!value) throw std::runtime_error(text); }
template<class F> void rejects(F action, const std::string &text) {
    try { action(); }
    catch (const std::exception &error) { if (std::string(error.what()).find(text) != std::string::npos) return; throw; }
    throw std::runtime_error("expected builder refusal: " + text);
}
void primitives() {
    lemo::SparkConf conf(false);
    auto integer = c::ConfigBuilder::create("spark.builder.int")->int_conf().create_with_default(1);
    auto large = c::ConfigBuilder::create("spark.builder.long")->long_conf().create_with_default(int64_t(7));
    auto flag = c::ConfigBuilder::create("spark.builder.bool")->boolean_conf().create_with_default(false);
    check(conf.get(*integer) == 1 && conf.get(*large) == 7 && !conf.get(*flag), "builder creates typed defaults consumed by real SparkConf");
    conf.set(integer->key, "  +2147483647 ");conf.set(large->key, "-9223372036854775808");conf.set(flag->key, " TrUe ");
    check(conf.get(*integer) == INT32_MAX && conf.get(*large) == INT64_MIN && conf.get(*flag), "ASCII sign, whitespace, bounds and boolean case match pinned helpers");
    conf.set(integer->key, "-2147483648");check(conf.get(*integer) == INT32_MIN, "negative int boundary");
    for (const auto &value : {"2147483648", "-2147483649", "12junk", "+-1", "+", "", "0x10"}) {
        conf.set(integer->key, value);
        rejects([&] { conf.get(*integer); }, integer->key + " should be int, but was " + value);
    }
    conf.set(integer->key, "  invalid  ");
    rejects([&] { conf.get(*integer); }, "but was   invalid  ");
    conf.set(large->key, "9223372036854775808");rejects([&] { conf.get(*large); }, "should be long");
    conf.set(flag->key, "yes");rejects([&] { conf.get(*flag); }, "should be boolean, but was yes");
    conf.set(integer->key, "１２");rejects([&] { conf.get(*integer); }, "Unicode integer parsing");
    conf.set(flag->key, "falſe");rejects([&] { conf.get(*flag); }, "Unicode boolean case folding");
    check(c::ConfigHelpers::to_int(std::string(1, char(0)) + "42" + std::string(1, char(0x1f)), "trim") == 42,
        "Java trim removes all boundary characters <= U+0020, not locale isspace");

}
void doubles() {
    lemo::SparkConf conf(false);
    const auto exact=std::nextafter(0.7,1.0);
    auto entry=c::ConfigBuilder::create("spark.builder.double")->double_conf().create_with_default(exact);
    check(conf.get(*entry)==exact,"double default does not lose binary64 precision");
    for(const auto &value:{"  +1.25D ","0x1.4p0","1.25f"}) {
        conf.set(entry->key,value);
        check(conf.get(*entry)==1.25,"Java decimal/hex/suffix double syntax");
    }
    for(const auto &value:{"NaN","+NaN","-NaN"}) {
        conf.set(entry->key,value);check(std::isnan(conf.get(*entry)),"Java signed NaN is accepted");
    }
    for(const auto &value:{"Infinity","+Infinity","1e9999"}) {
        conf.set(entry->key,value);check(std::isinf(conf.get(*entry)) && conf.get(*entry)>0,"Java positive infinity/overflow");
    }
    conf.set(entry->key,"  invalid  ");
    rejects([&]{(void)conf.get(*entry);},"but was   invalid  ");
    conf.set(entry->key,"-Infinity");check(conf.get(*entry)<0 && std::isinf(conf.get(*entry)),"negative Infinity");
    conf.set(entry->key,"-1e-9999");check(conf.get(*entry)==0 && std::signbit(conf.get(*entry)),"Java underflow retains signed zero");
    conf.set(entry->key,"0x0.0000000000001p-1022");
    check(conf.get(*entry)==std::numeric_limits<double>::denorm_min(),"Java subnormal conversion");
    for(const auto &value:{"", "1.2tail","1,25","0x1.0","nan","inf","NaNf","1_0","1e+","1 2"}) {
        conf.set(entry->key,value);
        rejects([&]{(void)conf.get(*entry);},entry->key+" should be double, but was "+value);
    }
    struct Comma final : std::numpunct<char> { char do_decimal_point() const override { return ','; } };
    const auto previous=std::locale();
    struct RestoreLocale { std::locale previous; ~RestoreLocale(){std::locale::global(previous);} } restore{previous};
    std::locale::global(std::locale(previous,new Comma));
    for(double value:{exact,-0.0,std::numeric_limits<double>::max(),std::numeric_limits<double>::denorm_min()}) {
        const auto encoded=entry->string_converter(value);
        check(encoded && encoded->find(',')==std::string::npos,"double encoding ignores process C++ locale");
        const auto decoded=entry->value_converter(*encoded);
        check(decoded==value && (value!=0 || std::signbit(decoded)==std::signbit(value)),"double string round trip preserves value/sign");
    }
    check(entry->string_converter(std::numeric_limits<double>::infinity())=="Infinity" &&
        entry->string_converter(std::numeric_limits<double>::quiet_NaN())=="NaN","special double display remains parseable Java syntax");
}
void bytes() {
    using lemo::network::util::ByteUnit;
    using lemo::network::util::JavaUtils;
    check(ByteUnit::PiB.to_gib(1073741824) == int64_t(1) << 50, "convert directly between units without intermediate byte overflow");
    check(ByteUnit::BYTE.to_kib(-1025) == -1, "division truncates toward zero");
    check(ByteUnit::KiB.convert_to(INT64_MIN, ByteUnit::BYTE) == 0, "negative conversion preserves Java wrap without signed UB");
    check(ByteUnit::KiB.to_bytes(INT64_MAX) == -1024, "toBytes preserves unguarded source positive wrap");
    rejects([] { ByteUnit::KiB.to_bytes(-1); }, "Negative size value");
    rejects([] { ByteUnit::PiB.to_tib(INT64_MAX); }, "exceeds Long.MAX_VALUE in PiB");
    for (const auto &suffix : {"b", "k", "kb", "m", "mb", "g", "gb", "t", "tb", "p", "pb"})
        check(JavaUtils::byte_string_as_bytes(std::string("1") + suffix) >= 1, "all source suffixes accepted");
    check(JavaUtils::byte_string_as_mb(" 1G ") == 1024 && JavaUtils::byte_string_as_mb("2048") == 2048, "case trim and target-unit default");
    check(JavaUtils::byte_string_as_kb("1025b") == 1 && JavaUtils::byte_string_as_bytes("9223372036854775807") == INT64_MAX, "truncation and long upper bound");
    rejects([] { JavaUtils::byte_string_as_bytes("1KiB"); }, "Invalid suffix: \"kib\"");
    rejects([] { JavaUtils::byte_string_as_bytes("0.064bad"); }, "Fractional values are not supported. Input was: 0.064");
    rejects([] { JavaUtils::byte_string_as_bytes("9223372036854775808bad"); }, "For input string: \"9223372036854775808\"");
    for (const auto &bad : {"-1g", "+1g", "1 g", "This breaks 600b", "600gb This breaks"})
        rejects([&] { JavaUtils::byte_string_as_bytes(bad); }, "Size must be specified");
    try { JavaUtils::byte_string_as_bytes("9223372036854775807k");throw std::runtime_error("missing overflow"); }
    catch (const c::NumberFormatError &) { throw std::runtime_error("conversion overflow must not acquire NumberFormat wrapper"); }
    catch (const std::invalid_argument &error) { check(std::string(error.what()).find("Conversion of") == 0, "conversion overflow error identity"); }
    rejects([] { JavaUtils::byte_string_as_bytes("1K"); }, "Unicode byte suffix");
    lemo::SparkConf conf(false);
    auto entry = c::ConfigBuilder::create("spark.builder.bytes")->bytes_conf(ByteUnit::KiB).create_with_default_string("1m");
    check(conf.get(*entry) == 1024, "upstream bytes default consumed by SparkConf");
    conf.set(entry->key, "1k");check(conf.get(*entry) == 1, "upstream bytes suffix");
    conf.set(entry->key, "2048");check(conf.get(*entry) == 2048, "upstream suffix-free target unit");
    conf.set(*entry, int64_t(-2));check(conf.get(entry->key) == "-2048b" && conf.get(*entry) == -2, "typed bytes serializer and reader round trip");
    check(c::ConfigHelpers::byte_from_string("- 1g", ByteUnit::MiB) == -1024, "minus peeled before parser trim");
    rejects([] { c::ConfigHelpers::byte_from_string(" -1g", ByteUnit::MiB); }, "Failed to parse");
    rejects([] { c::ConfigBuilder::create("spark.builder.bytes.overflow")->bytes_conf(ByteUnit::PiB).create_with_default(INT64_MAX); }, "Conversion of");
    check(!c::ConfigEntryNode::find_entry("spark.builder.bytes.overflow"), "overflow default never publishes registry entry");
    auto parent = c::ConfigBuilder::create("spark.builder.bytes.prepend");parent->with_prepended("spark.prefix");
    rejects([&] { parent->bytes_conf(ByteUnit::BYTE); }, "spark.builder.bytes.prepend type must be string");
}
void times() {
    using lemo::util::TimeUnit;
    using lemo::network::util::JavaUtils;
    check(JavaUtils::time_string_as_sec("-1") == -1 && JavaUtils::time_string_as_ms("0") == 0, "source signed time and zero");
    for (const auto &value : {"1s", "1000ms", "1000000us"})
        check(JavaUtils::time_string_as_sec(value) == 1, "source suffix conversions");
    check(JavaUtils::time_string_as_sec("1m") == 60 && JavaUtils::time_string_as_sec("1min") == 60 &&
        JavaUtils::time_string_as_sec("1h") == 3600 && JavaUtils::time_string_as_sec("1d") == 86400,
        "all remaining source suffixes");
    check(JavaUtils::time_string_as_ms(" 1S ") == 1000 && JavaUtils::time_string_as_ms("1000us") == 1 &&
        JavaUtils::time_string_as_sec("-1999ms") == -1, "root case, trim and negative truncation");
    check(TimeUnit::NANOSECONDS.convert(INT64_MAX, TimeUnit::DAYS) == INT64_MAX &&
        TimeUnit::NANOSECONDS.convert(INT64_MIN, TimeUnit::DAYS) == INT64_MIN, "TimeUnit conversion saturates both signs");
    check(TimeUnit::DAYS.convert(INT64_MIN, TimeUnit::NANOSECONDS) == INT64_MIN / 86400000000000LL,
        "direct finer-to-coarser conversion without intermediate overflow");
    check(JavaUtils::time_string_as("9223372036854775807d", TimeUnit::NANOSECONDS) == INT64_MAX &&
        JavaUtils::time_string_as("-9223372036854775808d", TimeUnit::NANOSECONDS) == INT64_MIN,
        "valid long time multiplication saturates rather than rejecting or wrapping");
    for (const auto &bad : {"+1s", "1 s", "1.5s", "--1", "", "This breaks 600s", "600s This breaks"})
        rejects([&] { JavaUtils::time_string_as_ms(bad); }, "Time must be specified");
    rejects([] { JavaUtils::time_string_as_ms("1ns"); }, "Invalid suffix: \"ns\"");
    rejects([] { JavaUtils::time_string_as_ms("9223372036854775808bad"); }, "For input string: \"9223372036854775808\"");
    rejects([] { JavaUtils::time_string_as_ms("1K"); }, "Unicode time suffix");
    lemo::SparkConf conf(false);
    auto seconds = c::ConfigBuilder::create("spark.builder.time.seconds")->time_conf(TimeUnit::SECONDS).create_with_default_string("1h");
    check(conf.get(*seconds) == 3600, "upstream ConfigEntrySuite time default");
    conf.set(seconds->key, "1m");check(conf.get(*seconds) == 60, "timeConf consumed by actual SparkConf");
    conf.set(*seconds, int64_t(-2));check(conf.get(seconds->key) == "-2000ms" && conf.get(*seconds) == -2,
        "time serializer always uses milliseconds");
    auto nanos = c::ConfigBuilder::create("spark.builder.time.nanos")->time_conf(TimeUnit::NANOSECONDS).create_with_default(int64_t(1));
    check(conf.get(*nanos) == 0, "source typed default round-trip intentionally truncates through milliseconds");
    auto lazy = c::ConfigBuilder::create("spark.builder.time.lazy")->time_conf(TimeUnit::NANOSECONDS).create_with_default_string("1s");
    check(conf.get(*lazy) == 1000000000, "string time default retains nanosecond conversion");
    auto parent = c::ConfigBuilder::create("spark.builder.time.prepend");parent->with_prepended("spark.prefix");
    rejects([&] { parent->time_conf(TimeUnit::SECONDS); }, "type must be string");
}
void parents_and_transforms() {
    lemo::SparkConf conf(false);
    auto parent = c::ConfigBuilder::create("spark.builder.metadata");
    auto typed = parent->string_conf();
    parent->internal().doc("later doc").version("4.0.1").with_alternative("spark.builder.old");
    bool callback = false;
    parent->on_create([&callback](c::ConfigEntryNode::Ptr entry) { callback = c::ConfigEntryNode::find_entry(entry->key) == entry; });
    auto entry = typed.create_with_default("DEFAULT");
    check(callback && !entry->is_public && entry->doc == "later doc" && entry->version == "4.0.1" &&
        entry->alternatives == std::vector<std::string>{"spark.builder.old"}, "typed builder observes later changes of original parent and onCreate sees registered entry");
    parent->on_create({}); // Do not retain a callback borrowing this test scope.
    conf.set("spark.builder.old", "old-value");check(conf.get(*entry) == "old-value", "late alternative is consumed by Entry");
    auto sequence = std::make_shared<std::vector<std::string>>();
    auto transformed_parent = c::ConfigBuilder::create("spark.builder.transform");
    auto original = transformed_parent->string_conf();
    auto transformed = original.transform([sequence](std::string value) { sequence->push_back("first");return value + "A"; })
        .transform([sequence](std::string value) { sequence->push_back("second");return value + "B"; });
    auto converted = transformed.create_with_default("v");
    check(sequence->empty(), "String default uses lazy WithDefaultString branch");
    check(conf.get(*converted) == "vAB" && *sequence == std::vector<std::string>{"first", "second"}, "transforms compose in source order");
    check(original.converter("v") == "v", "transform does not mutate the prior typed builder");
    auto retained = [&] { auto p = c::ConfigBuilder::create("spark.builder.retained");return p->int_conf(); }();
    check(retained.create_with_default(3)->default_value() == 3, "typed builder owns original parent beyond native local variable");
}
void validations_and_publication() {
    lemo::SparkConf conf(false);
    auto parent = c::ConfigBuilder::create("spark.builder.checked");
    auto calls = std::make_shared<int>(0);
    auto typed = parent->int_conf().transform([calls](int32_t value) { ++*calls;return value; })
        .check_value([](int32_t value) { return value >= 0; }, "must be non-negative");
    bool callback = false;
    parent->on_create([&callback](c::ConfigEntryNode::Ptr) { callback = true; });
    rejects([&] { typed.create_with_default(-1); }, "must be non-negative");
    check(!callback && !c::ConfigEntryNode::find_entry(parent->key) && *calls == 1, "bad nonString default fails conversion before registry and callback");
    auto entry = typed.create_with_default(10);parent->on_create({});
    check(callback && *calls == 2, "good nonString default round-trips before registration");
    conf.set(*entry, -1);check(*calls == 2, "typed set only stringifies and does not validate");
    rejects([&] { conf.get(*entry); }, "'-1' in spark.builder.checked is invalid.");
    rejects([&] { typed.create_with_default(-2); }, "'-2' in");
    check(c::ConfigEntryNode::find_entry(parent->key) == entry, "bad default validation precedes duplicate detection and never replaces original");
    auto values = c::ConfigBuilder::create("spark.builder.enum")->string_conf().check_values({"a", "b", "c"}).create_with_default("a");
    conf.set(*values, "d");rejects([&] { conf.get(*values); }, "should be one of a, b, c, but was d");
    auto function = c::ConfigBuilder::create("spark.builder.function")->int_conf()
        .check_value([](int32_t value) { return value > 0; }, "positive")
        .create_with_default_function([] { return int32_t(-7); });
    check(conf.get(*function) == -7, "source default function is not implicitly passed through checker");
    auto lazy_parent = c::ConfigBuilder::create("spark.builder.lazystring");
    auto created = std::make_shared<bool>(false);
    lazy_parent->on_create([created](c::ConfigEntryNode::Ptr) { *created = true; });
    auto lazy = lazy_parent->int_conf().create_with_default_string("1.0");
    check(*created, "createWithDefaultString does not prematurely convert its default");
    rejects([&] { conf.get(*lazy); }, "should be int");
    auto failed_hook = c::ConfigBuilder::create("spark.builder.failedhook");
    failed_hook->on_create([](c::ConfigEntryNode::Ptr entry) { check(c::ConfigEntryNode::find_entry(entry->key) == entry, "published before failing hook");throw std::runtime_error("onCreate failed"); });
    rejects([&] { failed_hook->int_conf().create_with_default(4); }, "onCreate failed");
    check(bool(c::ConfigEntryNode::find_entry(failed_hook->key)), "onCreate failure does not roll back global registry");
    auto structured = c::ConfigBuilder::create("spark.builder.structured");
    rejects([&] { structured->int_conf().check_value([](int32_t) { return false; }, "ERROR", [](int32_t) { return std::map<std::string, std::string>{}; }); }, "INVALID_CONF_VALUE");
    check(!c::ConfigEntryNode::find_entry(structured->key), "unsupported structured error does not publish a fake checked entry");
}
void sequences_prepend_and_fallback() {
    lemo::SparkConf conf(false);
    auto seq = c::ConfigBuilder::create("spark.builder.seq")->int_conf().to_sequence().create_with_default(std::vector<int32_t>{});
    conf.set(seq->key, "1,,2, 3 , , 4,2");check(conf.get(*seq) == std::vector<int32_t>{1,2,3,4,2}, "sequence trims/drops empties but preserves order and repeats");
    conf.set(*seq, std::vector<int32_t>{5,6});check(conf.get_option(seq->key) == "5,6" && conf.get(*seq) == std::vector<int32_t>{5,6}, "sequence uses original element string converter");
    auto normalized = c::ConfigBuilder::create("spark.builder.seqdefault")->string_conf().to_sequence()
        .create_with_default(std::vector<std::string>{" x ", "", " y"});
    check(conf.get(*normalized) == std::vector<std::string>{"x", "y"}, "nonString sequence default runs stringify/converter round-trip");
    auto prepend = c::ConfigBuilder::create("spark.builder.prepend");
    prepend->with_prepended("spark.builder.prefix", "+");
    rejects([&] { prepend->int_conf(); }, prepend->key + " type must be string if prepend used");
    rejects([&] { prepend->double_conf(); }, "type must be string");
    auto derived = prepend->string_conf().create_optional();
    auto fallback = c::ConfigBuilder::create("spark.builder.fallback")->fallback_conf(derived);
    conf.set("spark.builder.prefix", "P").set(*derived, "V");
    check(conf.get(*derived) == "P+V" && conf.get(*fallback) == "P+V", "optional prepend and typed fallback assemble through original entries");
    auto timing = c::ConfigBuilder::create("spark.builder.prependtiming");
    auto selected = timing->int_conf();timing->with_prepended("spark.builder.prefix");
    auto numeric = selected.create_with_default(1);
    rejects([&] { conf.get(*numeric); }, "should be int");
}
void reentrant_on_create() {
    auto parent = c::ConfigBuilder::create("spark.builder.reentrant");
    auto token = std::make_shared<int>(9);std::weak_ptr<int> weak = token;
    auto count = std::make_shared<int>(0);std::weak_ptr<c::ConfigBuilder> weak_parent = parent;
    parent->on_create([token, weak, weak_parent, count](c::ConfigEntryNode::Ptr) {
        weak_parent.lock()->on_create({});
        check(!weak.expired() && *token == 9, "callback replacement cannot destroy current native callback state");
        ++*count;
    });
    token.reset();
    auto entry = parent->string_conf().create_with_default("value");
    check(*count == 1 && weak.expired() && c::ConfigEntryNode::find_entry(entry->key) == entry, "onCreate snapshot releases replaced callback after it returns");
}
}

TEST(ConfigBuilder, Primitives) {
    primitives();
}

TEST(ConfigBuilder, Doubles) {
    doubles();
}

TEST(ConfigBuilder, Bytes) {
    bytes();
}

TEST(ConfigBuilder, Times) {
    times();
}

TEST(ConfigBuilder, ParentsAndTransforms) {
    parents_and_transforms();
}

TEST(ConfigBuilder, ValidationsAndPublication) {
    validations_and_publication();
}

TEST(ConfigBuilder, SequencesPrependAndFallback) {
    sequences_prepend_and_fallback();
}

TEST(ConfigBuilder, ReentrantOnCreate) {
    reentrant_on_create();
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
