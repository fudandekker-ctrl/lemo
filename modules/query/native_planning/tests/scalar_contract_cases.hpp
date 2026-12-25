#pragma once

#include "gtest_runner.hpp"
#include "lemo/plan/native_scalar.hpp"
#include "lemo/duckdb/types.hpp"
#include "lemo/native_planning/scalar_selection.hpp"
#include "lemo/catalyst/expressions/apply_function_expression.hpp"
#include "lemo/catalyst/expressions/arithmetic.hpp"
#include "lemo/catalyst/expressions/binary_comparison.hpp"
#include "lemo/catalyst/expressions/boolean_expressions.hpp"
#include "lemo/catalyst/expressions/cast.hpp"
#include "lemo/catalyst/expressions/collection_operations.hpp"
#include "lemo/catalyst/expressions/conditional_expressions.hpp"
#include "lemo/catalyst/expressions/datetime_expressions.hpp"
#include "lemo/catalyst/expressions/in.hpp"
#include "lemo/catalyst/expressions/least.hpp"
#include "lemo/catalyst/expressions/math_expressions.hpp"
#include "lemo/catalyst/expressions/null_expressions.hpp"
#include "lemo/catalyst/expressions/regexp_expressions.hpp"
#include "lemo/catalyst/expressions/string_expressions.hpp"
#include <functional>
#include <map>
#include <optional>

namespace lemo::test::scalar_cases {
namespace c = catalyst;
namespace d = duckdb;
using Inspect = std::function<void(const c::Expression &)>;
enum class Scope { Common, NativeOnly };
struct Sample {
    const char *name;
    Scope scope;
    std::vector<Expression> arguments;
    d::Value expected;
    Inspect inspect;
};

// Use the actual Catalyst node and its frozen definition. Looking up the
// expected name in a second registry would miss a misrouted ingress call.
template<class Node>
Inspect bound(const char *logical, const char *native, std::optional<NativeScalarKernel> kernel = std::nullopt) {
    return [=](const c::Expression &value) {
        const auto *node = dynamic_cast<const Node *>(&value);
        ASSERT_NE(node, nullptr) << value.node_name();
        const auto function = node->function();
        ASSERT_TRUE(function);
        const auto selected = native_scalar_selection(*function);
        ASSERT_TRUE(selected) << function->debug_name();
        EXPECT_EQ(selected->logical_name, logical);
        EXPECT_EQ(selected->native_name, native);
        if (kernel) EXPECT_EQ(selected->kernel, *kernel);
    };
}
template<class Node>
void shape(const c::Expression &value) {
    EXPECT_NE(dynamic_cast<const Node *>(&value), nullptr) << value.node_name();
}
template<class Node>
Inspect wrapped(Inspect inspect, size_t index = 0) {
    return [=](const c::Expression &value) {
        ASSERT_NE(dynamic_cast<const Node *>(&value), nullptr) << value.node_name();
        const auto children = value.children();
        ASSERT_LT(index, children.size());
        inspect(*children[index]);
    };
}
inline Expression call(const char *name, std::vector<Expression> arguments, LogicalType result) {
    BoundExpression value{ExpressionKind::Scalar, result, true};
    value.name = name;
    value.children = std::move(arguments);
    return std::make_shared<const BoundExpression>(std::move(value));
}

inline Expression text(const char *s) {
    BoundExpression value{ExpressionKind::TextLiteral, {LogicalTypeId::Varchar}, false};
    value.name = s;
    return std::make_shared<const BoundExpression>(std::move(value));
}
inline Expression real(const char *s) {
    return cast_expression(text(s), {LogicalTypeId::Double});
}

// Independent examples for every public spelling, including aliases. The
// declared result type is taken from the fixture, never from the binder.
inline std::vector<Sample> samples() {
    using V = d::Value;
    using Apply = c::ApplyFunctionExpression;
    const auto integer = [](int n) {
        return cast_expression(integer_expression(n), {LogicalTypeId::Integer});
    };
    BoundExpression truth{ExpressionKind::BooleanLiteral, {LogicalTypeId::Boolean}, false};
    truth.integer = 1;
    const auto one = integer_expression(1), two = integer_expression(2), three = integer_expression(3);
    const auto date = cast_expression(text("2024-02-03"), {LogicalTypeId::Date});
    const auto blob = call("encode_utf8", {text("A")}, {LogicalTypeId::Blob});
    const auto bytes = V::BLOB_RAW(std::string_view("A"));
    const auto base64 = [](bool chunked) -> Inspect {
        return [chunked](const c::Expression &value) {
            const auto *node = dynamic_cast<const c::Base64 *>(&value);
            ASSERT_NE(node, nullptr);
            EXPECT_EQ(node->chunk_base64(), chunked);
        };
    };
    const auto length = wrapped<c::Cast>(bound<c::Length>("LENGTH", "main.length"));
    const auto ceil = bound<c::Ceil>("CEIL", "main.ceil");
    const auto power = bound<c::Pow>("POW", "main.pow");
    const auto log10 = bound<c::Log10>("LOG10", "main.log10");
    const auto validate = bound<Apply>("REGEXP_FULL_MATCH", "main.regexp_full_match");
    return {
        {"abs", Scope::Common, {integer_expression(-3)}, V::BIGINT(3), bound<c::Abs>("ABS", "main.abs")},
        {"ascii", Scope::Common, {text("A")}, V::INTEGER(65), bound<c::Ascii>("ASCII", "main.ascii")},
        {"base64", Scope::NativeOnly, {blob}, V("QQ=="), base64(false)},
        {"base64_chunked", Scope::NativeOnly, {blob}, V("QQ=="), base64(true)},
        {"bin", Scope::NativeOnly, {three}, V("11"), bound<Apply>("BIN", "main.bin")},
        {"bit_length", Scope::Common, {text("ab")}, V::INTEGER(16), wrapped<c::Cast>(bound<c::BitLength>("BIT_LENGTH", "main.bit_length"))},
        {"btrim", Scope::Common, {text(" a ")}, V("a"), bound<c::StringTrim>("TRIM", "main.trim")},
        {"cbrt", Scope::Common, {real("8")}, V::DOUBLE(2), bound<c::Cbrt>("CBRT", "main.cbrt")},
        {"ceil", Scope::Common, {real("1.2")}, V::DOUBLE(2), ceil},
        {"ceiling", Scope::Common, {real("1.2")}, V::DOUBLE(2), ceil},
        {"char_length", Scope::Common, {text("花")}, V::INTEGER(1), length},
        {"chr", Scope::Common, {integer(65)}, V("A"), bound<c::Chr>("CHR", "main.chr")},
        {"concat", Scope::Common, {text("a"), text("b")}, V("ab"), bound<c::Concat>("CONCAT", "main.concat")},
        {"concat_operator", Scope::Common, {text("a"), text("b")}, V("ab"), bound<c::Concat>("||", "main.||")},
        {"concat_ws", Scope::Common, {text("/"), text("a"), text("b")}, V("a/b"), bound<c::ConcatWs>("CONCAT_WS", "main.concat_ws")},
        {"date_extract", Scope::Common, {text("year"), date}, V::BIGINT(2024), wrapped<c::Extract>(bound<Apply>("DATE_EXTRACT", "main.date_part"))},
        {"decode_utf8", Scope::NativeOnly, {blob}, V("A"), bound<Apply>("DECODE_UTF8", "main.decode")},
        {"distinct_from", Scope::Common, {one, two}, V::BOOLEAN(true), wrapped<c::Not>(shape<c::EqualNullSafe>)},
        {"encode_utf8", Scope::NativeOnly, {text("A")}, bytes, bound<Apply>("ENCODE_UTF8", "main.encode")},
        {"exp", Scope::Common, {real("0")}, V::DOUBLE(1), bound<c::Exp>("EXP", "main.exp")},
        {"find_in_set", Scope::NativeOnly, {text("b"), text("a,b")}, V::INTEGER(2), shape<c::FindInSet>},
        {"floor", Scope::Common, {real("1.8")}, V::DOUBLE(1), bound<c::Floor>("FLOOR", "main.floor")},
        {"format_spark_date", Scope::NativeOnly, {date}, V("2024-02-03"), bound<Apply>("FORMAT_SPARK_DATE", "format_spark_date")},
        {"greatest", Scope::Common, {one, two}, V::BIGINT(2), shape<c::Greatest>},
        {"hex", Scope::NativeOnly, {text("A")}, V("41"), bound<Apply>("HEX", "main.hex")},
        {"in", Scope::Common, {one, two, one}, V::BOOLEAN(true), shape<c::In>},
        {"is_fixed_point_text", Scope::NativeOnly, {text(".5")}, V::BOOLEAN(true), validate},
        {"is_floating_point_text", Scope::NativeOnly, {text("2e3")}, V::BOOLEAN(true), validate},
        {"is_integer_text", Scope::NativeOnly, {text(".5")}, V::BOOLEAN(false), validate},
        {"last_day", Scope::NativeOnly, {date}, V::DATE(2024, 2, 29), shape<c::LastDay>},
        {"least", Scope::Common, {one, two}, V::BIGINT(1), shape<c::Least>},
        {"left", Scope::Common, {text("ab"), one}, V("a"), bound<c::Left>("LEFT", "main.left")},
        {"length", Scope::Common, {text("花")}, V::INTEGER(1), length},
        {"like", Scope::Common, {text("abc"), text("a%")}, V::BOOLEAN(true), shape<c::Like>},
        {"ln", Scope::Common, {real("1")}, V::DOUBLE(0), bound<c::Log>("LN", "main.ln")},
        {"log", Scope::Common, {real("100")}, V::DOUBLE(2), log10},
        {"log10", Scope::Common, {real("100")}, V::DOUBLE(2), log10},
        {"lower", Scope::Common, {text("AB")}, V("ab"), bound<c::Lower>("LOWER", "main.lower")},
        {"lpad", Scope::Common, {text("a"), integer(2), text("x")}, V("xa"), bound<c::StringLPad>("LPAD", "main.lpad")},
        {"ltrim", Scope::Common, {text(" a ")}, V("a "), bound<c::StringTrimLeft>("LTRIM", "main.ltrim")},
        {"make_date", Scope::NativeOnly, {integer_expression(2024), two, three}, V::DATE(2024, 2, 3), bound<Apply>("MAKE_DATE", "main.make_date")},
        {"mod", Scope::Common, {three, two}, V::BIGINT(1), bound<c::Remainder>("REMAINDER", "main.%")},
        {"normalize_date_text", Scope::NativeOnly, {text("2024")}, V("2024-01-01"), bound<Apply>("NORMALIZE_DATE_TEXT", "normalize_date_text")},
        {"not", Scope::Common, {std::make_shared<const BoundExpression>(truth)}, V::BOOLEAN(false), shape<c::Not>},
        {"not_in", Scope::Common, {one, two, three}, V::BOOLEAN(true), wrapped<c::Not>(shape<c::In>)},
        {"not_like", Scope::Common, {text("abc"), text("a%")}, V::BOOLEAN(false), wrapped<c::Not>(shape<c::Like>)},
        {"null_if", Scope::Common, {one, one}, V(d::LogicalType::BIGINT), shape<c::NullIf>},
        {"octet_length", Scope::Common, {text("花")}, V::INTEGER(3), wrapped<c::Cast>(bound<c::OctetLength>("OCTET_LENGTH", "main.strlen"))},
        {"pow", Scope::Common, {real("2"), real("3")}, V::DOUBLE(8), power},
        {"power", Scope::Common, {real("2"), real("3")}, V::DOUBLE(8), power},
        {"repeat", Scope::Common, {text("a"), two}, V("aa"), bound<c::StringRepeat>("REPEAT", "main.repeat")},
        {"replace", Scope::Common, {text("aba"), text("a"), text("x")}, V("xbx"), bound<c::StringReplace>("REPLACE", "main.replace")},
        {"reverse", Scope::Common, {text("ab")}, V("ba"), bound<c::Reverse>("REVERSE", "main.reverse")},
        {"reverse_codepoints", Scope::NativeOnly, {text("a花")}, V("花a"), bound<Apply>("REVERSE_CODEPOINTS", "reverse_codepoints")},
        {"right", Scope::Common, {text("ab"), one}, V("b"), bound<c::Right>("RIGHT", "main.right")},
        {"round", Scope::Common, {real("2.5")}, V::DOUBLE(3), bound<c::Round>("ROUND", "main.round")},
        {"round_even", Scope::NativeOnly, {real("2.5")}, V::DOUBLE(2), bound<c::BRound>("BROUND", "main.round_even")},
        {"rpad", Scope::Common, {text("a"), integer(2), text("x")}, V("ax"), bound<c::StringRPad>("RPAD", "main.rpad")},
        {"rtrim", Scope::Common, {text(" a ")}, V(" a"), bound<c::StringTrimRight>("RTRIM", "main.rtrim")},
        {"sign", Scope::Common, {integer_expression(-8)}, V::TINYINT(-1), bound<c::Signum>("SIGNUM", "main.sign")},
        {"sqrt", Scope::Common, {real("4")}, V::DOUBLE(2), bound<c::Sqrt>("SQRT", "main.sqrt")},
        {"strpos", Scope::Common, {text("abc"), text("b")}, V::INTEGER(2), wrapped<c::Cast>(bound<c::StringInstr>("INSTR", "main.strpos"))},
        {"substring", Scope::Common, {text("abc"), two, one}, V("b"), bound<c::Substring>("Substring", "main.substring")},
        {"trunc", Scope::Common, {real("1.8")}, V::DOUBLE(1), bound<Apply>("TRUNC", "main.trunc")},
        {"unhex", Scope::NativeOnly, {text("41")}, bytes, wrapped<c::If>(bound<Apply>("UNHEX", "main.unhex"), 1)},
        {"upper", Scope::Common, {text("ab")}, V("AB"), bound<c::Upper>("UPPER", "main.upper")},
    };
}

// Cover both directions: a new contract needs an independent executable
// sample, and a stale spelling must not keep passing via another entry.
inline void check_coverage() {
    std::map<std::string, Scope> pending;
    for (const auto &sample : samples()) {
        EXPECT_TRUE(pending.emplace(sample.name, sample.scope).second) << "duplicate scalar fixture: " << sample.name;
    }
    const auto verify = [&](const ScalarContract &entry, Scope owner) {
        SCOPED_TRACE(entry.name);
        const auto sample = pending.find(entry.name);
        ASSERT_NE(sample, pending.end()) << "missing scalar fixture";
        EXPECT_EQ(sample->second, owner) << "scalar visibility changed";
        if (sample->second == Scope::Common) {
            EXPECT_STREQ(scalar_contract(entry.name).name, entry.name);
        } else {
            EXPECT_THROW(scalar_contract(entry.name), std::invalid_argument);
        }
        pending.erase(sample);
        for (const auto n : {entry.min_args, entry.max_args}) {
            const auto found = native_scalar_contract(entry.name, n);
            EXPECT_STREQ(found.name, entry.name);
            EXPECT_EQ(found.family, entry.family);
        }
        if (entry.min_args) EXPECT_THROW(native_scalar_contract(entry.name, entry.min_args - 1), std::invalid_argument);
        if (entry.max_args < SIZE_MAX) EXPECT_THROW(native_scalar_contract(entry.name, entry.max_args + 1), std::invalid_argument);
    };
    for (const auto &entry : scalar_detail::common_contracts) verify(entry, Scope::Common);
    for (const auto &entry : scalar_detail::native_only_contracts) verify(entry, Scope::NativeOnly);
    EXPECT_TRUE(pending.empty()) << "unregistered scalar fixtures: " << testing::PrintToString(pending);
    EXPECT_THROW(native_scalar_contract("__lemo_native_aggregate", 1), std::invalid_argument);
    EXPECT_THROW(native_scalar_contract("unregistered_scalar", 1), std::invalid_argument);
}
} // namespace lemo::test::scalar_cases
