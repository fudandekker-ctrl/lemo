// SELECT syntax subset follows Spark 4.0.1 (29434ea766b0fc3c3bf6eaadb43a8f931133649e)
// SqlBaseParser.g4. The adapter emits Lemo's owned query values.
#include "adapter.hpp"
#include "lemo/plan/native_range.hpp"

#include <codecvt>
#include <locale>
#include <algorithm>
#include <charconv>
#include <cctype>
#include <chrono>
#include <cmath>
#include <ctime>
#include <functional>
#include <iterator>
#include <limits>
#include <map>
#include <numeric>
#include <set>
#include <sstream>
#include <stdexcept>

namespace lemo::spark_sql {
std::string spark_type_name(const DataType &type) {
    switch (type.kind) {
        case TypeKind::Varchar: return "string";
        case TypeKind::Integer: return "int";
        case TypeKind::Blob: return "binary";
        case TypeKind::Timestamp: return "timestamp_ntz";
        case TypeKind::TimestampTz: return "timestamp";
        case TypeKind::BigInt:
        case TypeKind::SmallInt:
        case TypeKind::TinyInt:
        case TypeKind::Float:
        case TypeKind::Double:
        case TypeKind::Decimal:
        case TypeKind::Boolean:
        case TypeKind::Date: {
            auto name = type_sql(type);
            for (auto &character : name) {
                if (character >= 'A' && character <= 'Z') character += 'a' - 'A';
            }
            return name;
        }
        default: throw std::invalid_argument("source column has no supported Spark SQL type name");
    }
}

namespace {


bool letter(char c) {
    return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || c == '_';
}

bool digit(char c) {
    return c >= '0' && c <= '9';
}

template <typename Integer>
Integer parse_integer_literal(std::string_view text, const char *message) {
    while (!text.empty() && static_cast<unsigned char>(text.front()) <= ' ') text.remove_prefix(1);
    while (!text.empty() && static_cast<unsigned char>(text.back()) <= ' ') text.remove_suffix(1);
    if (!text.empty() && text.front() == '+') {
        text.remove_prefix(1);
        if (text.empty() || !digit(text.front())) throw std::invalid_argument(message);
    }
    if (text.empty()) throw std::invalid_argument(message);
    Integer count = 0;
    const auto parsed = std::from_chars(text.data(), text.data() + text.size(), count);
    if (parsed.ec != std::errc{} || parsed.ptr != text.data() + text.size()) throw std::invalid_argument(message);
    return count;
}

int32_t parse_int_literal(std::string_view text, const char *message) {
    return parse_integer_literal<int32_t>(text, message);
}

std::string normalize_temporal_text(std::string_view input, bool timestamp) {
    const auto *invalid = timestamp ? "invalid TIMESTAMP_NTZ literal" : "invalid DATE literal";
    while (!input.empty() && static_cast<unsigned char>(input.front()) <= ' ') input.remove_prefix(1);
    while (!input.empty() && static_cast<unsigned char>(input.back()) <= ' ') input.remove_suffix(1);
    const bool negative = !input.empty() && input.front() == '-';
    if (!input.empty() && (negative || input.front() == '+')) input.remove_prefix(1);
    auto segment = [&](size_t minimum, size_t maximum) {
        size_t digits = 0;
        int value = 0;
        while (digits < input.size() && digit(input[digits]) && digits < maximum) {
            value = value * 10 + input[digits++] - '0';
        }
        if (digits < minimum || (digits < input.size() && digit(input[digits]))) throw std::invalid_argument(invalid);
        input.remove_prefix(digits);
        return value;
    };
    auto separator = [&](char expected) {
        if (input.empty() || input.front() != expected) return false;
        input.remove_prefix(1);
        return true;
    };
    const int year = segment(4, timestamp ? 6 : 7);
    const bool has_month = separator('-');
    const int month = has_month ? segment(1, 2) : 1;
    const bool has_day = has_month && separator('-');
    const int day = has_day ? segment(1, 2) : 1;
    const bool has_suffix = !input.empty();
    if (has_suffix && !(has_day && (separator(' ') || separator('T')))) throw std::invalid_argument(invalid);
    constexpr int days_per_month[] = {31, 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31};
    const bool leap = year % 4 == 0 && (year % 100 != 0 || year % 400 == 0);
    if (month < 1 || month > 12 || day < 1 || day > days_per_month[month - 1] + (month == 2 && leap)) {
        throw std::invalid_argument(invalid);
    }
    const auto two_digits = [](int value) { return std::to_string(100 + value).substr(1); };
    const auto year_digits = std::to_string(year);
    auto normal = (negative ? std::string("-") : std::string{}) +
        std::string(year_digits.size() < 4 ? 4 - year_digits.size() : 0, '0') +
        year_digits + "-" + two_digits(month) + "-" + two_digits(day);
    if (timestamp) {
        const int hour = has_suffix ? segment(1, 2) : 0;
        const bool has_minute = has_suffix && separator(':');
        const int minute = has_minute ? segment(1, 2) : 0;
        const bool has_second = has_minute && separator(':');
        const int second = has_second ? segment(1, 2) : 0;
        normal += " " + two_digits(hour) + ":" + two_digits(minute) + ":" + two_digits(second);
        if (has_second && separator('.')) {
            size_t digits = 0;
            while (digits < input.size() && digit(input[digits])) ++digits;
            if (digits) normal += "." + std::string(input.substr(0, std::min<size_t>(digits, 6)));
            input.remove_prefix(digits);
        }
        if (!input.empty() || hour > 23 || minute > 59 || second > 59) throw std::invalid_argument(invalid);
    }
    return normal;
}

std::string normalize_timestamp_offset(std::string_view offset) {
    const auto sign = offset.front();
    offset.remove_prefix(1);
    const auto colon = offset.find(':');
    const bool compact = colon == std::string_view::npos && (offset.size() == 4 || offset.size() == 6);
    const auto hours_text = offset.substr(0, compact ? 2 : colon);
    auto minutes_text = std::string_view{"0"};
    auto seconds_text = std::string_view{"00"};
    constexpr auto invalid = "invalid timestamp offset";
    if (colon != std::string_view::npos) {
        const auto second_colon = offset.find(':', colon + 1);
        minutes_text = offset.substr(colon + 1, second_colon == std::string_view::npos ?
            second_colon : second_colon - colon - 1);
        if (second_colon != std::string_view::npos) {
            if (minutes_text.size() != 2) throw std::invalid_argument(invalid);
            seconds_text = offset.substr(second_colon + 1);
        }
    } else if (compact) {
        minutes_text = offset.substr(2, 2);
        if (offset.size() == 6) seconds_text = offset.substr(4);
    }
    if (hours_text.empty() || hours_text.size() > 2 || minutes_text.empty() || minutes_text.size() > 2 ||
        !std::all_of(hours_text.begin(), hours_text.end(), digit) ||
        !std::all_of(minutes_text.begin(), minutes_text.end(), digit) ||
        seconds_text.size() != 2 ||
        !std::all_of(seconds_text.begin(), seconds_text.end(), digit)) throw std::invalid_argument(invalid);
    const auto hours = parse_int_literal(hours_text, invalid);
    const auto minutes = parse_int_literal(minutes_text, invalid);
    const auto seconds = parse_int_literal(seconds_text, invalid);
    if (hours > 18 || minutes > 59 || seconds > 59 || (hours == 18 && (minutes != 0 || seconds != 0))) {
        throw std::invalid_argument(invalid);
    }
    auto normalized = sign + std::to_string(100 + hours).substr(1) + ":" + std::to_string(100 + minutes).substr(1);
    if (seconds != 0) normalized += ":" + std::to_string(100 + seconds).substr(1);
    return normalized;
}

std::string normalize_timestamp_with_offset(std::string_view input, bool keep_offset) {
    auto date_time = input;
    std::string offset = "+00:00";
    while (!date_time.empty() && static_cast<unsigned char>(date_time.back()) <= ' ') date_time.remove_suffix(1);
    if (!date_time.empty() && date_time.back() == 'Z') {
        date_time.remove_suffix(1);
    } else {
        const auto time = date_time.find_first_of(" T", date_time.find_first_not_of(" \t\r\n"));
        if (time != std::string_view::npos) {
            const auto zone_start = date_time.find_first_of("+-UG", time + 1);
            if (zone_start != std::string_view::npos) {
                auto zone = date_time.substr(zone_start);
                for (const auto prefix : {std::string_view{"UTC"}, std::string_view{"GMT"}, std::string_view{"UT"}}) {
                    if (zone.substr(0, prefix.size()) == prefix) {
                        const auto clock = date_time.substr(time + 1, zone_start - time - 1);
                        if (std::count(clock.begin(), clock.end(), ':') != 2) {
                            throw std::invalid_argument("fixed timestamp zone requires seconds");
                        }
                        zone.remove_prefix(prefix.size());
                        break;
                    }
                }
                if (!zone.empty()) {
                    if (zone.front() != '+' && zone.front() != '-') {
                        throw std::invalid_argument("invalid fixed timestamp zone");
                    }
                    offset = normalize_timestamp_offset(zone);
                }
                date_time = date_time.substr(0, zone_start);
            }
        }
    }
    auto normalized = normalize_temporal_text(date_time, true);
    if (keep_offset) normalized += offset;
    return normalized;
}

std::string ascii_lower(std::string name) {
    for (auto &character : name) {
        if (character >= 'A' && character <= 'Z') character += 'a' - 'A';
    }
    return name;
}

std::string_view temporal_field(std::string_view name) {
    if (name == "YEAR") return "year";
    if (name == "QUARTER") return "quarter";
    if (name == "MONTH" || name == "MONTHNAME") return "month";
    if (name == "DAY" || name == "DAYOFMONTH") return "day";
    if (name == "DAYOFYEAR") return "doy";
    if (name == "DAYOFWEEK" || name == "DAYNAME") return "dow";
    if (name == "WEEKDAY" || name == "DAYOFWEEK_ISO") return "isodow";
    if (name == "WEEKOFYEAR") return "week";
    if (name == "YEAROFWEEK") return "isoyear";
    if (name == "HOUR") return "hour";
    if (name == "MINUTE") return "minute";
    if (name == "SECOND") return "second";
    if (name == "SECOND_WITH_FRACTION") return "microseconds";
    return {};
}

std::string_view extract_function(std::string field) {
    static constexpr std::pair<std::string_view, std::string_view> aliases[] = {
        {"year", "YEAR"}, {"y", "YEAR"}, {"years", "YEAR"}, {"yr", "YEAR"}, {"yrs", "YEAR"},
        {"yearofweek", "YEAROFWEEK"},
        {"quarter", "QUARTER"}, {"qtr", "QUARTER"},
        {"month", "MONTH"}, {"mon", "MONTH"}, {"mons", "MONTH"}, {"months", "MONTH"},
        {"week", "WEEKOFYEAR"}, {"w", "WEEKOFYEAR"}, {"weeks", "WEEKOFYEAR"},
        {"day", "DAY"}, {"d", "DAY"}, {"days", "DAY"},
        {"dayofweek", "DAYOFWEEK"}, {"dow", "DAYOFWEEK"},
        {"dayofweek_iso", "DAYOFWEEK_ISO"}, {"dow_iso", "DAYOFWEEK_ISO"},
        {"doy", "DAYOFYEAR"},
        {"hour", "HOUR"}, {"h", "HOUR"}, {"hours", "HOUR"}, {"hr", "HOUR"}, {"hrs", "HOUR"},
        {"minute", "MINUTE"}, {"m", "MINUTE"}, {"min", "MINUTE"}, {"mins", "MINUTE"}, {"minutes", "MINUTE"},
        {"second", "SECOND_WITH_FRACTION"}, {"s", "SECOND_WITH_FRACTION"}, {"sec", "SECOND_WITH_FRACTION"},
        {"seconds", "SECOND_WITH_FRACTION"}, {"secs", "SECOND_WITH_FRACTION"},
    };
    field = ascii_lower(std::move(field));
    for (const auto &[alias, function] : aliases) {
        if (field == alias) return function;
    }
    throw std::invalid_argument("unsupported EXTRACT field: " + field);
}

bool date_shift_function(std::string_view name) {
    return name == "DATE_ADD" || name == "DATEADD" || name == "DATE_SUB";
}

bool date_diff_function(std::string_view name) {
    return name == "DATEDIFF" || name == "DATE_DIFF";
}

bool string_match_function(std::string_view name) {
    return name == "STARTSWITH" || name == "ENDSWITH" || name == "CONTAINS";
}

struct AggregateName {
    std::string_view keyword;
    const char *native_name;
    Aggregate kind;
};

constexpr AggregateName named_aggregates[] = {
    {"SUM", "sum", Aggregate::Sum}, {"TRY_SUM", "sum", Aggregate::TrySum},
    {"AVG", "avg", Aggregate::Avg}, {"TRY_AVG", "avg", Aggregate::TryAvg},
    {"MIN", "min", Aggregate::Min}, {"MAX", "max", Aggregate::Max},
    {"BOOL_AND", "min", Aggregate::BoolAnd}, {"EVERY", "min", Aggregate::BoolAnd},
    {"BOOL_OR", "max", Aggregate::BoolOr}, {"ANY", "max", Aggregate::BoolOr},
    {"SOME", "max", Aggregate::BoolOr},
    {"BIT_AND", "bit_and", Aggregate::BitAnd},
    {"BIT_OR", "bit_or", Aggregate::BitOr},
    {"BIT_XOR", "bit_xor", Aggregate::BitXor},
    {"FIRST", "first", Aggregate::First},
    {"FIRST_VALUE", "first", Aggregate::First},
    {"ANY_VALUE", "first", Aggregate::First},
    {"LAST", "last", Aggregate::Last},
    {"LAST_VALUE", "last", Aggregate::Last},
    {"STDDEV_SAMP", "stddev_samp", Aggregate::StddevSample},
    {"STDDEV", "stddev_samp", Aggregate::StddevSample},
    {"STD", "stddev_samp", Aggregate::StddevSample},
    {"STDDEV_POP", "stddev_pop", Aggregate::StddevPopulation},
    {"VAR_SAMP", "var_samp", Aggregate::VarianceSample},
    {"VARIANCE", "var_samp", Aggregate::VarianceSample},
    {"VAR_POP", "var_pop", Aggregate::VariancePopulation},
    {"CORR", "corr", Aggregate::Correlation},
    {"COVAR_SAMP", "covar_samp", Aggregate::CovarianceSample},
    {"COVAR_POP", "covar_pop", Aggregate::CovariancePopulation},
    {"SKEWNESS", "skewness_pop", Aggregate::Skewness},
    {"KURTOSIS", "kurtosis_pop", Aggregate::Kurtosis},
    {"REGR_COUNT", "regr_count", Aggregate::RegrCount},
    {"REGR_AVGX", "regr_avgx", Aggregate::RegrAvgX},
    {"REGR_AVGY", "regr_avgy", Aggregate::RegrAvgY},
    {"REGR_SLOPE", "regr_slope", Aggregate::RegrSlope},
    {"REGR_INTERCEPT", "regr_intercept", Aggregate::RegrIntercept},
    {"REGR_R2", "regr_r2", Aggregate::RegrR2},
    {"REGR_SXX", "regr_sxx", Aggregate::RegrSxx},
    {"REGR_SYY", "regr_syy", Aggregate::RegrSyy},
    {"REGR_SXY", "regr_sxy", Aggregate::RegrSxy},
};

bool paired_statistic(Aggregate kind) {
    return kind == Aggregate::Correlation || kind == Aggregate::CovarianceSample ||
        kind == Aggregate::CovariancePopulation || kind == Aggregate::RegrCount ||
        kind == Aggregate::RegrAvgX || kind == Aggregate::RegrAvgY || kind == Aggregate::RegrSlope ||
        kind == Aggregate::RegrIntercept || kind == Aggregate::RegrR2 || kind == Aggregate::RegrSxx ||
        kind == Aggregate::RegrSyy || kind == Aggregate::RegrSxy;
}

bool statistical_aggregate(Aggregate kind) {
    return kind == Aggregate::StddevSample || kind == Aggregate::StddevPopulation ||
        kind == Aggregate::VarianceSample || kind == Aggregate::VariancePopulation ||
        kind == Aggregate::Skewness || kind == Aggregate::Kurtosis || paired_statistic(kind);
}

Expression integer_literal(int64_t value, char suffix);
bool signed_integer(TypeKind kind);
Expression spark_cast(Expression value, DataType type);
Expression spark_try_cast(Expression value, DataType type);
Expression binary_expression(std::string_view hex);
Expression compose_arithmetic(Arithmetic operation, Expression left, Expression right,
                              bool require_exact_decimal = false);
DataType spark_common_type(DataType left, DataType right);
DataType spark_value_common_type(DataType left, DataType right);
int64_t fold_slice_integer(const Expression &value, const char *message);
bool contains_aggregate(const Projection &projection);

struct SessionSetting {
    std::string_view name;
    std::optional<bool> SessionOptions::*value;
    bool default_value;
};

constexpr SessionSetting session_settings[] = {
    {"spark.sql.variable.substitute", &SessionOptions::variable_substitute, true},
    {"spark.sql.ansi.doubleQuotedIdentifiers", &SessionOptions::double_quoted_identifiers, false},
    {"spark.sql.groupByAliases", &SessionOptions::group_by_aliases, true},
    {"spark.sql.groupByOrdinal", &SessionOptions::group_by_ordinal, true},
    {"spark.sql.legacy.groupingIdWithAppendedUserGroupBy",
     &SessionOptions::append_user_group_by_for_grouping_id, false},
    {"spark.sql.legacy.integerGroupingId", &SessionOptions::integer_grouping_id, false},
    {"spark.sql.legacy.statisticalAggregate", &SessionOptions::legacy_statistical_aggregate, false},
    {"spark.sql.legacy.allowParameterlessCount", &SessionOptions::allow_parameterless_count, false},
    {"spark.sql.legacy.allowStarWithSingleTableIdentifierInCount", &SessionOptions::allow_qualified_count_star, false},
    {"spark.sql.legacy.setopsPrecedence.enabled", &SessionOptions::legacy_set_precedence, false},
    {"spark.sql.orderByOrdinal", &SessionOptions::order_by_ordinal, true},
    {"spark.sql.chunkBase64String.enabled", &SessionOptions::chunk_base64_string, true},
    {"spark.sql.legacy.lpadRpadAlwaysReturnString", &SessionOptions::legacy_pad_binary_as_string, false},
    {"spark.sql.function.concatBinaryAsString", &SessionOptions::concat_binary_as_string, false},
    {"spark.sql.defaultColumn.useNullsForMissingDefaultValues",
     &SessionOptions::use_nulls_for_missing_insert_columns, true},
};
constexpr std::string_view binary_style_setting = "spark.sql.binaryOutputStyle";
constexpr std::string_view timestamp_type_setting = "spark.sql.timestampType";
constexpr std::string_view time_zone_setting = "spark.sql.session.timeZone";
constexpr std::string_view store_assignment_setting = "spark.sql.storeAssignmentPolicy";
constexpr std::string_view cte_precedence_setting = "spark.sql.legacy.ctePrecedencePolicy";

const char *cte_precedence_name(const SessionOptions &options) {
    return options.cte_precedence_exception.value_or(false) ? "EXCEPTION" : "CORRECTED";
}

const char *timestamp_type_name(const SessionOptions &options) {
    return options.timestamp_ntz.value_or(false) ? "TIMESTAMP_NTZ" : "TIMESTAMP_LTZ";
}

bool custom_setting_key(std::string_view key) {
    if (key.empty() || key.find(':') != std::string_view::npos) return false;
    constexpr std::string_view reserved[] = {"spark.", "hive.", "hadoop.", "mapred.", "mapreduce.", "fs.", "yarn."};
    return std::none_of(std::begin(reserved), std::end(reserved), [key](std::string_view prefix) {
        return key.substr(0, prefix.size()) == prefix;
    });
}

std::string displayed_setting_value(std::string_view key, std::string_view value) {
    const auto sensitive = [](const std::string &text) {
        for (const auto fragment : {"secret", "password", "token", "access.key", "accesskey", "url"}) {
            if (text.find(fragment) != std::string::npos) return true;
        }
        return false;
    };
    if (sensitive(ascii_lower(std::string(key))) || sensitive(ascii_lower(std::string(value)))) {
        return "*********(redacted)";
    }
    return std::string(value);
}

bool plain_group_column(const Projection &key) {
    return !key.literal && !key.untyped_null && !key.conditional && !key.predicate &&
        !key.subquery && !key.window && !key.grouping && !key.aggregate &&
        key.arguments.empty() && key.scalar_function.empty();
}

std::string cast_display_type(const DataType &type) {
    switch (type.kind) {
    case TypeKind::Integer: return "INT";
    case TypeKind::Varchar: return "STRING";
    case TypeKind::Blob: return "BINARY";
    case TypeKind::Timestamp: return "TIMESTAMP_NTZ";
    default: return type_sql(type);
    }
}

bool integer_group_key(const Projection &key) {
    return key.literal && key.literal->kind == ExpressionKind::Integer &&
        key.literal->type.kind == TypeKind::Integer;
}

class Parser {
public:
    Parser(std::string_view sql, SessionOptions &options, const SessionViews *views = nullptr)
        : sql_(sql), options_(options), views_(views) {}

    size_t statement_prefix() {
        const auto size = sql_.size();
        while (take(';')) {}
        while (!sql_.empty()) {
            space();
            if (sql_.empty() || sql_.front() == ';') break;
            if (string_ahead()) {
                (void)string_token();
            } else if (sql_.front() == '`' ||
                       (options_.double_quoted_identifiers.value_or(false) && sql_.front() == '"')) {
                (void)identifier();
            } else {
                sql_.remove_prefix(1);
            }
        }
        return size - sql_.size();
    }

    std::optional<Statement> next(std::string_view &remaining) {
        while (take(';')) {}
        if (sql_.empty()) {
            remaining = {};
            return {};
        }
        for (const auto command : {"START", "COMMIT", "ROLLBACK"}) {
            const auto start = sql_;
            if (keyword(command)) {
                const bool starts_transaction = std::string_view(command) == "START";
                if (!starts_transaction || keyword("TRANSACTION")) {
                    const std::string operation = starts_transaction ? "START TRANSACTION" : command;
                    invalid_statement(operation);
                }
            }
            sql_ = start;
        }
        Statement statement;
        if (keyword("SET")) {
            if (keyword("ROLE")) invalid_statement("SET ROLE");
            statement = set_statement();
        } else if (keyword("RESET")) {
            reset();
            statement = SettingRows{};
        } else if (keyword("USE")) {
            const bool namespace_only = keyword("NAMESPACE") || keyword("DATABASE") || keyword("SCHEMA");
            auto name = source_name();
            if (!namespace_only && name == session_catalog) name = options_.current_namespace;
            statement = UseNamespace{namespace_name(std::move(name))};
        } else if (keyword("DESCRIBE") || keyword("DESC")) {
            space();
            if (keyword("QUERY") || ahead("SELECT") || ahead("WITH") || ahead("VALUES") || ahead("FROM") ||
                (!sql_.empty() && sql_.front() == '(')) {
                query(0);
                statement = DescribeQuery{std::move(terms_)};
            } else {
                keyword("TABLE");
                const bool extended = keyword("EXTENDED") || keyword("FORMATTED");
                auto source = source_name();
                std::optional<std::string> column;
                if (!end_of_statement()) column = identifier();
                if (extended && !column) fail("extended DESCRIBE requires a column");
                statement = DescribeSource{std::move(source), false, {}, std::move(column)};
            }
        } else if (keyword("SHOW")) {
            if (keyword("VIEWS")) {
                auto schema = keyword("IN") || keyword("FROM") ? namespace_name(source_name()) : options_.current_namespace;
                if (ascii_lower(schema) == "global_temp") schema = "global_temp";
                statement = ShowViews{std::move(schema), show_pattern("SHOW VIEWS LIKE requires a string literal")};
            } else if (keyword("CATALOGS")) {
                statement = ShowCatalogs{show_pattern("SHOW CATALOGS LIKE requires a string literal")};
            } else if (keyword("NAMESPACES") || keyword("DATABASES") || keyword("SCHEMAS")) {
                std::optional<std::string> parent;
                if (keyword("IN") || keyword("FROM")) {
                    auto name = source_name();
                    if (name != session_catalog) parent = namespace_name(std::move(name));
                }
                statement = ShowNamespaces{std::move(parent), show_pattern("SHOW NAMESPACES LIKE requires a string literal")};
            } else if (keyword("CURRENT")) {
                if (!keyword("NAMESPACE") && !keyword("DATABASE") && !keyword("SCHEMA")) {
                    fail("expected NAMESPACE, DATABASE or SCHEMA after SHOW CURRENT");
                }
                statement = ShowCurrentNamespace{};
            } else if (keyword("TABLES")) {
                auto schema = keyword("IN") || keyword("FROM") ? namespace_name(source_name()) : options_.current_namespace;
                if (ascii_lower(schema) == "global_temp") schema = "global_temp";
                statement = ShowTables{std::move(schema), show_pattern("SHOW TABLES LIKE requires a string literal")};
            } else {
                if (!keyword("COLUMNS")) fail("unsupported SHOW statement");
                if (!keyword("IN") && !keyword("FROM")) fail("expected IN or FROM after SHOW COLUMNS");
                auto source = source_name();
                std::optional<std::string> expected_namespace;
                if (keyword("IN") || keyword("FROM")) {
                    auto name = namespace_name(source_name());
                    if (source.find('.') == std::string::npos) source = name + "." + source;
                    else expected_namespace = std::move(name);
                }
                statement = DescribeSource{std::move(source), true, std::move(expected_namespace), {}};
            }
        } else if (keyword("EXPLAIN")) {
            if (keyword("LOGICAL")) invalid_statement("EXPLAIN LOGICAL");
            if (ahead("EXTENDED") || ahead("CODEGEN") || ahead("COST") || ahead("FORMATTED")) {
                fail("unsupported EXPLAIN mode");
            }
            query(0);
            statement = ExplainQuery{std::move(terms_)};
        } else if (keyword("CREATE")) {
            const bool replace = keyword("OR");
            if (replace && !keyword("REPLACE")) fail("expected REPLACE after OR");
            if ((!keyword("TEMPORARY") && !keyword("TEMP")) || !keyword("VIEW")) {
                fail("expected CREATE TEMPORARY VIEW");
            }
            const auto before_name = sql_;
            if (keyword("IF") && keyword("NOT") && keyword("EXISTS")) {
                if (replace) fail("[_LEGACY_ERROR_TEMP_0052] CREATE VIEW with both IF NOT EXISTS and REPLACE is not allowed.");
                fail("[_LEGACY_ERROR_TEMP_0053] It is not allowed to define a TEMPORARY view with IF NOT EXISTS.");
            }
            sql_ = before_name;
            auto name = temp_view_name(false);
            std::vector<std::optional<std::string>> comments;
            auto columns = column_aliases(&comments);
            if (!keyword("AS")) fail("expected AS before temporary view query");
            statement = temp_view_definition(std::move(name), replace, std::move(columns), std::move(comments));
        } else if (keyword("ALTER")) {
            const bool view = keyword("VIEW");
            if (!view && !keyword("TABLE")) fail("expected VIEW or TABLE after ALTER");
            auto name = temp_view_name();
            if (!views_->count(name)) fail("temporary view does not exist");
            if (keyword("RENAME")) {
                if (!keyword("TO")) fail("expected TO after RENAME");
                auto target = temp_view_name();
                if (views_->count(target)) fail("temporary view rename target already exists");
                statement = RenameTempView{std::move(name), std::move(target)};
            } else {
                if (!view) fail("ALTER TABLE only supports renaming a temporary view");
                keyword("AS");
                statement = temp_view_definition(std::move(name), true, {});
            }
        } else if (keyword("DROP")) {
            if (!keyword("VIEW")) fail("expected DROP VIEW");
            const bool if_exists = keyword("IF");
            if (if_exists && !keyword("EXISTS")) fail("expected EXISTS after IF");
            statement = DropTempView{temp_view_name(), if_exists};
        } else {
            parse_ctes(0, true, 0);
            std::optional<Select> from;
            if (keyword("FROM")) {
                from.emplace();
                from_clause(*from, 0);
            }
            if (keyword("INSERT")) {
                statement = insert_statement(std::move(from));
            } else {
                const auto root = query_body(0, true, from ? from_first(std::move(*from)) : 0);
                finish_ctes(0, root);
                statement = std::move(terms_);
            }
        }
        space();
        if (!sql_.empty() && !take(';')) fail("unsupported syntax after statement");
        if (const auto *describe = std::get_if<DescribeSource>(&statement);
            describe && !describe->expected_namespace && views_ && views_->count(ascii_lower(describe->source))) {
            Select select;
            select.from = named_relation(describe->source);
            select.projections.emplace_back().star_qualifier = "";
            append({NativeQueryKind::Select, 0, 0, std::move(select)});
            statement = DescribeQuery{std::move(terms_), describe->names_only, describe->column,
                                      views_->at(ascii_lower(describe->source)).column_comments};
        }
        if (auto *describe = std::get_if<DescribeSource>(&statement)) {
            describe->source = qualify_source(std::move(describe->source));
        }
        remaining = sql_;
        return statement;
    }

private:
    std::string temp_view_name(bool normalize = true) {
        auto name = source_name();
        if (name.find('.') != std::string::npos) fail("temporary view requires a single-part name");
        return normalize ? ascii_lower(std::move(name)) : name;
    }

    CreateTempView temp_view_definition(std::string display_name, bool replace, std::vector<std::string> columns,
                                       std::vector<std::optional<std::string>> comments = {}) {
        const auto start = sql_;
        auto name = ascii_lower(display_name);
        if (replace) active_views_.push_back(name);
        const auto root = query(0);
        TempView view{std::string(start.substr(0, start.size() - sql_.size())), options_,
                      std::move(columns), std::move(referenced_views_), std::move(comments)};
        alias_columns(root, view.columns);
        return {std::move(name), std::move(display_name), replace, std::move(view), std::move(terms_)};
    }

    bool end_of_statement() {
        space();
        return sql_.empty() || sql_.front() == ';';
    }

    bool prepare_like_escape(Projection &pattern, const Projection &argument) {
        if (!argument.literal || argument.literal->kind != ExpressionKind::TextLiteral) {
            fail("LIKE ESCAPE requires a string literal");
        }
        const auto &escape = argument.literal->name;
        if (escape.size() == 1 && escape[0] != '\0' && static_cast<unsigned char>(escape[0]) <= 127) return true;
        std::wstring_convert<std::codecvt_utf8_utf16<char16_t>, char16_t> unicode;
        if (escape.empty() || escape[0] == '\0' || unicode.from_bytes(escape).size() != 1 ||
            unicode.converted() != escape.size()) {
            fail("LIKE ESCAPE requires one character in the Basic Multilingual Plane");
        }
        if (pattern.untyped_null || (pattern.literal && pattern.literal->kind == ExpressionKind::Null)) return false;
        if (!pattern.literal || pattern.literal->kind != ExpressionKind::TextLiteral) {
            fail("non-ASCII LIKE ESCAPE requires a literal pattern");
        }
        auto literal = *pattern.literal;
        std::string_view input(literal.name);
        std::string normalized;
        // Translate the literal to the native matcher's default escape
        // convention without changing wildcard or literal character meaning.
        while (!input.empty()) {
            if (input.substr(0, escape.size()) == escape) {
                input.remove_prefix(escape.size());
                if (input.substr(0, escape.size()) == escape) {
                    normalized += escape;
                    input.remove_prefix(escape.size());
                } else {
                    if (input.empty() || (input.front() != '%' && input.front() != '_')) {
                        fail("invalid LIKE pattern escape");
                    }
                    normalized += '\\';
                    normalized += input.front();
                    input.remove_prefix(1);
                }
            } else {
                if (input.front() == '\\') normalized += '\\';
                normalized += input.front();
                input.remove_prefix(1);
            }
        }
        literal.name = std::move(normalized);
        pattern.literal = std::make_shared<const BoundExpression>(std::move(literal));
        return false;
    }

    std::string setting_key() {
        space();
        if (!sql_.empty() && sql_.front() == '`') return identifier();
        size_t length = 0;
        while (length < sql_.size() && (letter(sql_[length]) || digit(sql_[length]) ||
               sql_[length] == '.' || sql_[length] == ':')) ++length;
        const auto key = sql_.substr(0, length);
        sql_.remove_prefix(length);
        return std::string(key);
    }

    const SessionSetting *boolean_setting(std::string_view key) {
        for (const auto &entry : session_settings) {
            if (entry.name == key) return &entry;
        }
        return nullptr;
    }

    Statement set_statement() {
        const auto start = sql_;
        if (keyword("TIME") && keyword("ZONE")) {
            space();
            if (!string_ahead()) fail("SET TIME ZONE requires a quoted UTC time zone");
            return set_time_zone(string_token());
        }
        sql_ = start;
        if (keyword("CATALOG")) {
            space();
            if (string_ahead() || identifier_ahead()) {
                auto name = string_ahead() ? string_token() : function_ahead("IDENTIFIER") ?
                    identifier_clause() : identifier();
                if (!end_of_statement()) fail("unexpected syntax after SET CATALOG");
                if (ascii_lower(name) != session_catalog) {
                    throw std::invalid_argument("42P08: [CATALOG_NOT_FOUND] The catalog " + name + " not found.");
                }
                if (name != session_catalog) return UseNamespace{std::string(default_namespace)};
                return SettingRows{};
            }
        }
        sql_ = start;
        return set();
    }

    SettingRows set_time_zone(std::string zone) {
        if (zone != "UTC" && zone != "Etc/UTC" && zone != "GMT" && zone != "UT" && zone != "Z" &&
            zone != "+00:00" && zone != "-00:00") {
            fail("Spark SQL CLI currently supports only UTC session time zones");
        }
        if (!end_of_statement()) fail("unexpected syntax after session time zone");
        options_.time_zone = std::move(zone);
        return {{std::string(time_zone_setting), *options_.time_zone}};
    }

    SettingRows set() {
        if (end_of_statement()) {
            SettingRows rows;
            for (const auto &[key, value] : options_.custom_settings) {
                rows.emplace_back(key, displayed_setting_value(key, value));
            }
            if (options_.binary_output_style) rows.emplace_back(binary_style_setting, *options_.binary_output_style);
            if (options_.timestamp_ntz) rows.emplace_back(timestamp_type_setting, timestamp_type_name(options_));
            if (options_.time_zone) rows.emplace_back(time_zone_setting, *options_.time_zone);
            if (options_.store_assignment_policy) {
                rows.emplace_back(store_assignment_setting, *options_.store_assignment_policy);
            }
            if (options_.cte_precedence_exception) rows.emplace_back(cte_precedence_setting, cte_precedence_name(options_));
            for (const auto &entry : session_settings) {
                if (const auto value = options_.*entry.value) rows.emplace_back(entry.name, *value ? "true" : "false");
            }
            std::sort(rows.begin(), rows.end());
            return rows;
        }
        const auto requested_key = setting_key();
        const bool hive_variable = requested_key.compare(0, 8, "hivevar:") == 0;
        const std::string key = hive_variable ? requested_key.substr(8) : requested_key;
        if (hive_variable && end_of_statement()) {
            return {{requested_key, "<undefined>"}};
        }
        if (key == cte_precedence_setting) {
            if (!take('=')) return {{key, cte_precedence_name(options_)}};
            const auto value = ascii_lower(identifier());
            if (value != "exception" && value != "corrected") {
                fail("Spark SQL CTE precedence currently supports CORRECTED and EXCEPTION");
            }
            if (!end_of_statement()) fail("unexpected syntax after spark.sql.legacy.ctePrecedencePolicy");
            options_.cte_precedence_exception = value == "exception";
            return {{requested_key, cte_precedence_name(options_)}};
        }
        if (key == timestamp_type_setting) {
            if (!take('=')) return {{key, timestamp_type_name(options_)}};
            auto value = identifier();
            const auto type = ascii_lower(value);
            if (type != "timestamp_ntz" && type != "timestamp_ltz") {
                fail("spark.sql.timestampType requires TIMESTAMP_NTZ or TIMESTAMP_LTZ");
            }
            if (!end_of_statement()) fail("unexpected syntax after spark.sql.timestampType");
            options_.timestamp_ntz = type == "timestamp_ntz";
            return {{requested_key, std::move(value)}};
        }
        if (key == time_zone_setting) {
            if (!take('=')) return {{key, options_.time_zone.value_or("UTC")}};
            space();
            if (string_ahead()) return set_time_zone(string_token());
            if (!sql_.empty() && sql_.front() == '`') return set_time_zone(identifier());
            const auto length = sql_.find_first_not_of("ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789_/:+-");
            const auto size = length == std::string_view::npos ? sql_.size() : length;
            std::string zone(sql_.substr(0, size));
            sql_.remove_prefix(size);
            return set_time_zone(std::move(zone));
        }
        if (key == store_assignment_setting) {
            if (take('=')) {
                auto value = identifier();
                const auto policy = ascii_lower(value);
                if (policy != "ansi" && policy != "strict" && policy != "legacy") {
                    fail("spark.sql.storeAssignmentPolicy requires ANSI, STRICT or LEGACY");
                }
                if (!end_of_statement()) fail("unexpected syntax after spark.sql.storeAssignmentPolicy");
                options_.store_assignment_policy = std::move(value);
            }
            return {{key, options_.store_assignment_policy.value_or("ANSI")}};
        }
        if (key == binary_style_setting) {
            if (take('=')) {
                space();
                std::string value;
                if (!sql_.empty() && sql_.front() == '`') {
                    value = identifier();
                } else {
                    size_t length = 0;
                    while (length < sql_.size() && (letter(sql_[length]) || digit(sql_[length]) || sql_[length] == '-')) {
                        ++length;
                    }
                    value = sql_.substr(0, length);
                    sql_.remove_prefix(length);
                }
                value = ascii_lower(std::move(value));
                constexpr std::string_view styles[] = {"UTF-8", "BASIC", "BASE64", "HEX", "HEX_DISCRETE"};
                const auto selected = std::find_if(std::begin(styles), std::end(styles), [&](std::string_view style) {
                    return ascii_lower(std::string(style)) == value;
                });
                if (selected == std::end(styles)) fail("invalid Spark SQL binary output style");
                options_.binary_output_style = *selected;
            }
            return {{std::string(binary_style_setting), std::string(options_.binary_output_style.value_or("<undefined>"))}};
        }
        const auto *entry = boolean_setting(key);
        const bool assignment = take('=');
        if (!entry) {
            if (!custom_setting_key(key)) fail("unsupported Spark SQL session setting");
            if (!assignment) {
                const auto found = options_.custom_settings.find(key);
                const std::string_view value = found == options_.custom_settings.end() ?
                    std::string_view{"<undefined>"} : std::string_view{found->second};
                return {{key, displayed_setting_value(key, value)}};
            }
            space();
            std::string value;
            if (!sql_.empty() && sql_.front() == '`') {
                value = identifier();
                if (!end_of_statement()) fail("unexpected syntax after quoted session setting value");
            } else {
                auto raw = sql_.substr(0, sql_.find(';'));
                sql_.remove_prefix(raw.size());
                while (!raw.empty() && std::isspace(static_cast<unsigned char>(raw.back()))) raw.remove_suffix(1);
                value = raw;
            }
            options_.custom_settings.insert_or_assign(key, value);
                return {{requested_key, std::move(value)}};
        }
        auto &value = options_.*entry->value;
        if (assignment) {
            space();
            if (!sql_.empty() && sql_.front() == '`') {
                const auto quoted = ascii_lower(identifier());
                if (quoted != "true" && quoted != "false") fail("Spark SQL session setting requires true or false");
                value = quoted == "true";
            } else if (keyword("TRUE")) value = true;
            else if (keyword("FALSE")) value = false;
            else fail("Spark SQL session setting requires true or false");
        }
        return {{std::string(entry->name), value.value_or(entry->default_value) ? "true" : "false"}};
    }

    void reset() {
        if (end_of_statement()) {
            auto current_namespace = std::move(options_.current_namespace);
            options_ = {};
            options_.current_namespace = std::move(current_namespace);
            return;
        }
        const auto key = setting_key();
        if (key == binary_style_setting) options_.binary_output_style.reset();
        else if (key == timestamp_type_setting) options_.timestamp_ntz.reset();
        else if (key == time_zone_setting) options_.time_zone.reset();
        else if (key == store_assignment_setting) options_.store_assignment_policy.reset();
        else if (key == cte_precedence_setting) options_.cte_precedence_exception.reset();
        else if (const auto *entry = boolean_setting(key)) (options_.*entry->value).reset();
        else if (!custom_setting_key(key)) fail("unsupported Spark SQL session setting");
        else options_.custom_settings.erase(key);
    }

    uint32_t append(QueryTerm term) {
        if (terms_.size() >= 128) fail("query block limit exceeded");
        terms_.push_back(std::move(term));
        return static_cast<uint32_t>(terms_.size());
    }

    uint32_t values() {
        QueryTerm term{};
        auto cell = [&](bool parenthesized) {
            const auto term_count = terms_.size();
            auto value = projection();
            if (parenthesized && keyword("AS")) identifier();
            if (terms_.size() != term_count) fail("subqueries in VALUES are not supported");
            if (contains_aggregate(value)) {
                throw std::invalid_argument("42000: [INVALID_INLINE_TABLE.CANNOT_EVALUATE_EXPRESSION_IN_INLINE_TABLE] "
                    "VALUES cannot evaluate the aggregate expression " + value.name);
            }
            return value;
        };
        size_t cells = 0;
        do {
            auto &row = term.rows.emplace_back();
            if (take('(')) {
                do {
                    row.push_back(cell(true));
                    if (++cells > 10000) fail("VALUES cell limit exceeded");
                } while (take(','));
                if (!take(')')) fail("expected closing VALUES row parenthesis");
            } else {
                row.push_back(cell(false));
                if (++cells > 10000) fail("VALUES cell limit exceeded");
            }
            if (row.size() != term.rows.front().size()) {
                fail("42000: [INVALID_INLINE_TABLE.NUM_COLUMNS_MISMATCH] VALUES rows must have the same width");
            }
        } while (take(','));
        return append(std::move(term));
    }

    uint32_t primary(unsigned depth, bool start_of_query) {
        if (keyword("FROM")) {
            Select from;
            from_clause(from, depth);
            return from_first(std::move(from));
        }
        if (keyword("VALUES")) {
            const auto input = values();
            if (!keyword("AS") && !relation_alias_ahead()) return input;
            identifier(); // The table alias itself is not visible outside this query block.
            return alias_columns(input, column_aliases());
        }
        if (keyword("TABLE")) {
            Select statement;
            statement.from = named_relation();
            statement.projections.emplace_back().star_qualifier = "";
            return append({NativeQueryKind::Select, 0, 0, std::move(statement)});
        }
        if (take('(')) {
            const auto root = query(depth + 1, start_of_query);
            if (!take(')')) fail("expected closing query parenthesis");
            return root;
        }
        return append({NativeQueryKind::Select, 0, 0, select(depth)});
    }

    NativeQueryKind set_quantifier(NativeQueryKind all, NativeQueryKind distinct) {
        if (keyword("ALL")) return all;
        keyword("DISTINCT");
        return distinct;
    }

    uint32_t intersect(unsigned depth, bool start_of_query, uint32_t first = 0) {
        auto left = first ? first : primary(depth, start_of_query);
        while (keyword("INTERSECT")) {
            const auto kind = set_quantifier(NativeQueryKind::IntersectAll, NativeQueryKind::IntersectDistinct);
            left = append({kind, left, primary(depth, false), {}});
        }
        return left;
    }

    std::vector<std::string> column_aliases(std::vector<std::optional<std::string>> *comments = nullptr) {
        std::vector<std::string> aliases;
        if (take('(')) {
            do {
                aliases.push_back(identifier());
                if (comments) {
                    if (keyword("COMMENT")) {
                        space();
                        if (!string_ahead()) {
                            fail("42601: [PARSE_SYNTAX_ERROR] view column COMMENT requires a string literal");
                        }
                        comments->emplace_back(string_token());
                    } else {
                        comments->emplace_back(std::nullopt);
                    }
                }
            } while (take(','));
            if (!take(')')) fail("expected closing column alias parenthesis");
        }
        return aliases;
    }

    uint32_t alias_columns(uint32_t input, std::vector<std::string> aliases) {
        if (aliases.empty()) return input;
        const auto &source = terms_.at(input - 1);
        if (!source.rows.empty() && source.rows.front().size() != aliases.size()) {
            fail("42000: [INVALID_INLINE_TABLE.NUM_COLUMNS_MISMATCH] column alias count must match query output");
        }
        QueryTerm term{};
        term.left = input;
        term.column_aliases = std::move(aliases);
        return append(std::move(term));
    }

    InsertQuery insert_statement(std::optional<Select> from) {
        if (!keyword("INTO")) fail("expected INTO after INSERT");
        keyword("TABLE");
        auto target = qualify_source(source_name());
        const bool by_name = keyword("BY");
        std::vector<std::string> columns;
        if (by_name) {
            if (!keyword("NAME")) fail("expected NAME after INSERT BY");
        } else {
            const auto start = sql_;
            const bool opening = take('(');
            space();
            const bool has_columns = opening && !sql_.empty() && sql_.front() != '(' && !query_start_ahead();
            sql_ = start;
            if (has_columns) columns = column_aliases();
        }
        const auto root = from ? from_select_body(std::move(*from)) : query(0);
        if (from && insert_clause_ahead()) fail("multiple INSERT clauses sharing a FROM source are not supported");
        finish_ctes(0, root);
        auto policy = ascii_lower(options_.store_assignment_policy.value_or("ANSI"));
        return InsertQuery{std::move(target), std::move(terms_), std::move(columns), by_name,
                                options_.use_nulls_for_missing_insert_columns.value_or(true),
                                policy == "legacy" ? StoreAssignmentPolicy::Legacy :
                                    policy == "strict" ? StoreAssignmentPolicy::Strict : StoreAssignmentPolicy::Ansi};
    }

    void parse_ctes(unsigned depth, bool start_of_query, size_t outer_count) {
        if (keyword("WITH")) {
            if (keyword("RECURSIVE")) fail("recursive CTE is not supported");
            do {
                auto name = ascii_lower(identifier());
                const auto local = ctes_.begin() + outer_count;
                if (std::any_of(local, ctes_.end(), [&](const auto &entry) { return entry.first == name; })) {
                    fail("duplicate CTE name");
                }
                if (start_of_query && options_.cte_precedence_exception.value_or(false) &&
                    std::any_of(ctes_.begin(), local, [&](const auto &entry) { return entry.first == name; })) {
                    throw std::invalid_argument("42KD0: [AMBIGUOUS_ALIAS_IN_NESTED_CTE] ambiguous nested CTE alias: " + name);
                }
                const auto after_name = sql_;
                const bool opening = take('(');
                space();
                const bool has_aliases = opening && !sql_.empty() && sql_.front() != '(' &&
                    !query_start_ahead();
                sql_ = after_name;
                auto aliases = has_aliases ? column_aliases() : std::vector<std::string>{};
                keyword("AS");
                if (!take('(')) fail("expected opening CTE parenthesis");
                const auto definition = query(depth + 1);
                if (!take(')')) fail("expected closing CTE parenthesis");
                ctes_.emplace_back(std::move(name), alias_columns(definition, std::move(aliases)));
            } while (take(','));
        }
    }

    void finish_ctes(size_t outer_count, uint32_t root) {
        for (size_t i = outer_count; i < ctes_.size(); ++i) terms_.at(ctes_[i].second - 1).cte_owner = root;
        ctes_.resize(outer_count);
    }

    uint32_t query(unsigned depth, bool start_of_query = true) {
        if (depth >= 24) fail("query nesting limit exceeded");
        const auto outer_depth = query_depth_;
        query_depth_ = depth;
        const auto outer_count = ctes_.size();
        parse_ctes(depth, start_of_query, outer_count);
        const auto root = query_body(depth, start_of_query);
        finish_ctes(outer_count, root);
        query_depth_ = outer_depth;
        return root;
    }

    uint32_t query_body(unsigned depth, bool start_of_query, uint32_t first = 0) {
        const bool legacy = options_.legacy_set_precedence.value_or(false);
        const auto factor = [&](bool starts_query) {
            return legacy ? primary(depth, starts_query) : intersect(depth, starts_query);
        };
        auto left = first ? (legacy ? first : intersect(depth, start_of_query, first)) : factor(start_of_query);
        for (;;) {
            NativeQueryKind kind;
            if (keyword("UNION")) {
                kind = set_quantifier(NativeQueryKind::UnionAll, NativeQueryKind::UnionDistinct);
            } else if (keyword("EXCEPT") || keyword("MINUS")) {
                kind = set_quantifier(NativeQueryKind::ExceptAll, NativeQueryKind::ExceptDistinct);
            } else if (legacy && keyword("INTERSECT")) {
                kind = set_quantifier(NativeQueryKind::IntersectAll, NativeQueryKind::IntersectDistinct);
            } else {
                break;
            }
            left = append({kind, left, factor(false), {}});
        }
        Select terminal;
        parse_terminal(terminal);
        auto &previous = terms_.at(left - 1).statement;
        if (!terminal.windows.empty()) {
            if (!previous.windows.empty() || terms_.at(left - 1).kind != NativeQueryKind::Select) {
                fail("WINDOW definitions must belong to one SELECT block");
            }
            previous.windows = std::move(terminal.windows);
        }
        if (terminal.order.empty() && !terminal.limit && !terminal.offset) return left;
        const bool already_sliced = !previous.order.empty() || previous.limit || previous.offset;
        const auto &term = terms_.at(left - 1);
        const bool needs_expression_scope = (already_sliced || term.left || !term.rows.empty()) &&
            std::any_of(terminal.order.begin(), terminal.order.end(),
                [](const auto &order) { return std::holds_alternative<Projection>(order.output); });
        if (needs_expression_scope) {
            terminal.from = Relation{{}, "__spark_order_input", left};
            terminal.projections.emplace_back().star_qualifier = "";
            return append({NativeQueryKind::Select, 0, 0, std::move(terminal)});
        }
        if (already_sliced) {
            return append({NativeQueryKind::Select, left, 0, std::move(terminal)});
        }
        previous.order = std::move(terminal.order);
        previous.limit = terminal.limit;
        previous.offset = terminal.offset;
        return left;
    }

    Projection grouping_expression() {
        const auto start = sql_;
        auto parsed = disjunction(0);
        if (auto *value = std::get_if<Projection>(&parsed.value)) return std::move(*value);
        Projection key;
        key.name = std::string(start.substr(0, start.size() - sql_.size()));
        key.predicate = std::make_shared<const Predicate>(std::move(parsed));
        return key;
    }

    std::vector<Projection> grouping_element() {
        if (!take('(')) return {grouping_expression()};
        std::vector<Projection> columns;
        if (take(')')) return columns;
        do {
            columns.push_back(grouping_expression());
        } while (take(','));
        if (!take(')')) fail("expected closing grouping element");
        return columns;
    }

    std::vector<std::vector<Projection>> grouping_factor(unsigned depth = 0) {
        if (depth >= 24) fail("grouping set nesting limit exceeded");
        const auto start = sql_;
        const bool explicit_sets = keyword("GROUPING") && keyword("SETS");
        if (!explicit_sets) sql_ = start;
        const bool rollup = !explicit_sets && keyword("ROLLUP") && take('(');
        if (!explicit_sets && !rollup) sql_ = start;
        const bool cube = !explicit_sets && !rollup && keyword("CUBE") && take('(');
        if (!explicit_sets && !rollup && !cube) {
            sql_ = start;
            return {};
        }
        if (explicit_sets && !take('(')) fail("expected opening GROUPING SETS parenthesis");
        std::vector<std::vector<Projection>> elements;
        do {
            auto nested = explicit_sets ? grouping_factor(depth + 1) : std::vector<std::vector<Projection>>{};
            if (nested.empty()) {
                auto element = grouping_element();
                if (element.empty() && !explicit_sets) fail("CUBE and ROLLUP require nonempty grouping elements");
                elements.push_back(std::move(element));
            } else {
                if (nested.size() > 4096 - elements.size()) fail("grouping set limit exceeded");
                for (auto &set : nested) elements.push_back(std::move(set));
            }
            const auto limit = cube ? 12u : rollup ? 4095u : 4096u;
            if (elements.size() > limit) fail("grouping set limit exceeded");
        } while (take(','));
        if (!take(')')) fail("expected closing grouping sets parenthesis");
        if (explicit_sets) return elements;
        return expand_grouping(elements, rollup);
    }

    std::vector<std::vector<Projection>> expand_grouping(const std::vector<std::vector<Projection>> &elements,
                                                        bool rollup) {
        if (elements.size() > (rollup ? 4095u : 12u)) fail("grouping set limit exceeded");
        std::vector<std::vector<Projection>> sets;
        if (rollup) {
            std::vector<Projection> prefix;
            sets.push_back(prefix);
            for (const auto &element : elements) {
                prefix.insert(prefix.end(), element.begin(), element.end());
                sets.push_back(prefix);
            }
        } else {
            sets.emplace_back();
            for (const auto &element : elements) {
                const auto size = sets.size();
                for (size_t i = 0; i < size; ++i) {
                    auto subset = sets[i];
                    subset.insert(subset.end(), element.begin(), element.end());
                    sets.push_back(std::move(subset));
                }
            }
        }
        return sets;
    }

    void group_by(Select &statement) {
        const auto start = sql_;
        if (keyword("WITH") && (ahead("ROLLUP") || ahead("CUBE"))) {
            fail("42601: [PARSE_SYNTAX_ERROR] GROUP BY requires grouping expressions before WITH");
        }
        sql_ = start;
        std::vector<std::vector<std::vector<Projection>>> factors;
        std::vector<Projection> appended_keys;
        bool analytical = false;
        statement.group_by_ordinal = options_.group_by_ordinal.value_or(true);
        statement.group_by_aliases = options_.group_by_aliases.value_or(true);
        statement.integer_grouping_id = options_.integer_grouping_id.value_or(false);
        do {
            auto alternatives = grouping_factor();
            if (!alternatives.empty()) {
                analytical = true;
                factors.push_back(std::move(alternatives));
            } else {
                auto key = grouping_expression();
                factors.push_back({{key}});
                if (statement.group_by_ordinal && integer_group_key(key)) {
                    if (key.literal->integer <= 0) fail("invalid GROUP BY ordinal");
                    statement.groups.emplace_back(static_cast<uint32_t>(key.literal->integer));
                } else {
                    if (plain_group_column(key)) statement.groups.emplace_back(Column{std::move(key.name), std::move(key.qualifier)});
                    else statement.groups.emplace_back(std::move(key));
                }
            }
        } while (take(','));
        if (keyword("WITH")) {
            if (analytical) fail("WITH CUBE or ROLLUP requires an ordinary grouping list");
            const bool rollup = keyword("ROLLUP");
            if (!rollup && !keyword("CUBE")) fail("expected CUBE or ROLLUP after GROUP BY WITH");
            std::vector<std::vector<Projection>> elements;
            for (auto &factor : factors) elements.push_back(std::move(factor.front()));
            factors = {expand_grouping(elements, rollup)};
            analytical = true;
        }
        if (!analytical && ahead("GROUPING")) {
            auto sets = grouping_factor();
            if (!sets.empty()) {
                auto &user_keys = options_.append_user_group_by_for_grouping_id.value_or(false)
                    ? appended_keys : statement.grouping_keys;
                for (auto &factor : factors) {
                    user_keys.push_back(std::move(factor.front().front()));
                }
                factors = {std::move(sets)};
                analytical = true;
            }
        }
        if (!analytical) return;
        statement.groups.clear();
        statement.grouping_sets.emplace_back();
        for (const auto &factor : factors) {
            if (factor.size() > 4096 / statement.grouping_sets.size()) fail("grouping set limit exceeded");
            for (const auto &alternative : factor) {
                statement.grouping_keys.insert(statement.grouping_keys.end(), alternative.begin(), alternative.end());
            }
            std::vector<std::vector<Projection>> product;
            product.reserve(statement.grouping_sets.size() * factor.size());
            for (const auto &prefix : statement.grouping_sets) {
                for (const auto &alternative : factor) {
                    auto combined = prefix;
                    combined.insert(combined.end(), alternative.begin(), alternative.end());
                    product.push_back(std::move(combined));
                }
            }
            statement.grouping_sets = std::move(product);
        }
        statement.grouping_keys.insert(statement.grouping_keys.end(), appended_keys.begin(), appended_keys.end());
    }

    void select_list(Select &statement) {
        if (!keyword("SELECT")) fail("expected SELECT");
        statement.legacy_statistical_aggregate = options_.legacy_statistical_aggregate.value_or(false);
        statement.allow_qualified_count_star = options_.allow_qualified_count_star.value_or(false);
        statement.distinct = keyword("DISTINCT");
        if (!statement.distinct) {
            const auto start = sql_;
            if (keyword("ALL")) {
                space();
                if (end_of_statement() || ahead("FROM") || ahead("AS") ||
                        (!sql_.empty() && (sql_.front() == ',' || sql_.front() == ')'))) {
                    sql_ = start;
                }
            }
        }
        do {
            statement.projections.push_back(select_projection());
        } while (take(','));
    }

    void from_clause(Select &statement, unsigned depth, bool allow_comma = true) {
        statement.from = relation(depth);
        for (;;) {
            // Spark's default relation precedence attaches later JOIN clauses
            // to the accumulated left side, including comma-separated inputs.
            if (allow_comma && take(',')) {
                statement.joins.push_back({NativeJoinKind::Inner, relation(depth), JoinCriteria::Unconditional});
                continue;
            }
            const bool natural = keyword("NATURAL");
            const bool cross = keyword("CROSS");
            if (cross && !ahead("JOIN")) fail("expected CROSS JOIN");
            const auto kind = join_kind();
            if (!kind) {
                if (natural || cross) fail("expected JOIN");
                break;
            }
            auto right = relation(depth);
            if (natural) {
                statement.joins.push_back({*kind, std::move(right), JoinCriteria::Natural});
            } else if (keyword("ON")) {
                statement.joins.push_back({*kind, std::move(right), disjunction(0)});
            } else if (keyword("USING")) {
                auto keys = column_aliases();
                if (keys.empty()) fail("JOIN USING requires a parenthesized column list");
                statement.joins.push_back({*kind, std::move(right), std::move(keys)});
            } else {
                statement.joins.push_back({*kind, std::move(right), JoinCriteria::Unconditional});
            }
        }
    }

    void select_filters(Select &statement) {
        if (keyword("WHERE")) {
            statement.filter = disjunction(0);
        }
        if (keyword("GROUP")) {
            if (!keyword("BY")) fail("expected BY after GROUP");
            group_by(statement);
        }
        if (keyword("HAVING")) statement.having = disjunction(0);
        if (keyword("WINDOW")) window_clause(statement);
    }

    Select select(unsigned depth) {
        Select statement;
        select_list(statement);
        if (keyword("FROM")) from_clause(statement, depth);
        select_filters(statement);
        return statement;
    }

    uint32_t from_select_body(Select statement) {
        select_list(statement);
        select_filters(statement);
        parse_terminal(statement);
        return append({NativeQueryKind::Select, 0, 0, std::move(statement)});
    }

    uint32_t from_first(Select from) {
        if (!ahead("SELECT")) {
            from.projections.emplace_back().star_qualifier = "";
            return append({NativeQueryKind::Select, 0, 0, std::move(from)});
        }
        uint32_t root = 0;
        do {
            const auto id = from_select_body(from);
            root = root ? append({NativeQueryKind::UnionAll, root, id, {}}) : id;
        } while (ahead("SELECT"));
        return root;
    }

    void parse_terminal(Select &statement) {
        if (keyword("ORDER")) {
            if (!keyword("BY")) fail("expected BY after ORDER");
            do {
                statement.order.push_back(order());
            } while (take(','));
        }
        if (keyword("WINDOW")) window_clause(statement);
        if (keyword("LIMIT") && !keyword("ALL")) statement.limit = slice_expression("LIMIT");
        if (keyword("OFFSET")) statement.offset = slice_expression("OFFSET");
    }

    std::optional<std::string> show_pattern(const char *message) {
        const bool like = keyword("LIKE");
        space();
        if (string_ahead()) return string_token();
        if (like) fail(message);
        return std::nullopt;
    }

    [[noreturn]] void fail(const char *message) const {
        throw std::invalid_argument(message);
    }

    [[noreturn]] void invalid_statement(const std::string &operation) const {
        throw std::invalid_argument("42601: [INVALID_STATEMENT_OR_CLAUSE] The statement or clause: " +
                                    operation + " is not valid.");
    }

    void space() {
        for (;;) {
            while (!sql_.empty() && std::isspace(static_cast<unsigned char>(sql_.front()))) sql_.remove_prefix(1);
            if (sql_.substr(0, 2) == "--") {
                sql_.remove_prefix(2);
                while (!sql_.empty() && sql_.front() != '\r' && sql_.front() != '\n') {
                    if (sql_.substr(0, 2) == "\\\n") sql_.remove_prefix(2);
                    else sql_.remove_prefix(1);
                }
            } else if (sql_.substr(0, 2) == "/*" && sql_.substr(0, 3) != "/*+") {
                block_comment();
            } else {
                return;
            }
        }
    }

    void block_comment() {
        sql_.remove_prefix(2);
        size_t depth = 1;
        while (depth) {
            if (sql_.empty()) fail("unclosed block comment");
            if (sql_.substr(0, 2) == "*/") {
                sql_.remove_prefix(2);
                --depth;
            } else if (sql_.substr(0, 2) == "/*" && sql_.substr(0, 3) != "/*+") {
                sql_.remove_prefix(2);
                ++depth;
            } else {
                sql_.remove_prefix(1);
            }
        }
    }

    bool take(char c) {
        space();
        if (sql_.empty() || sql_.front() != c) return false;
        sql_.remove_prefix(1);
        return true;
    }

    bool keyword(std::string_view word) {
        space();
        if (sql_.size() < word.size()) return false;
        for (size_t i = 0; i < word.size(); ++i) {
            if (std::toupper(static_cast<unsigned char>(sql_[i])) != word[i]) return false;
        }
        if (sql_.size() > word.size() && (letter(sql_[word.size()]) || digit(sql_[word.size()]))) return false;
        sql_.remove_prefix(word.size());
        return true;
    }

    bool identifier_ahead() const {
        return !sql_.empty() && (letter(sql_.front()) || sql_.front() == '`' ||
            (options_.double_quoted_identifiers.value_or(false) && sql_.front() == '"'));
    }

    std::string identifier() {
        if (take('`')) {
            std::string name;
            while (!sql_.empty()) {
                const auto c = sql_.front();
                sql_.remove_prefix(1);
                if (c == '`') {
                    if (sql_.empty() || sql_.front() != '`') {
                        if (name.empty()) fail("empty identifier");
                        return name;
                    }
                    sql_.remove_prefix(1);
                }
                name += c;
            }
            fail("unterminated quoted identifier");
        }
        if (options_.double_quoted_identifiers.value_or(false) && take('"')) {
            for (size_t i = 0; i < sql_.size(); ++i) {
                if (sql_[i] == '"') {
                    if (i == 0) fail("empty identifier");
                    std::string name(sql_.substr(0, i));
                    sql_.remove_prefix(i + 1);
                    return name;
                }
                if (sql_[i] == '\\') ++i;
            }
            fail("unterminated quoted identifier");
        }
        if (sql_.empty() || !letter(sql_.front())) fail("expected identifier");
        size_t length = 1;
        while (length < sql_.size() && (letter(sql_[length]) || digit(sql_[length]))) ++length;
        std::string name(sql_.substr(0, length));
        sql_.remove_prefix(length);
        return name;
    }

    static bool quote(char value) {
        return value == '\'' || value == '"';
    }

    bool raw_string_ahead() const {
        return sql_.size() >= 2 && (sql_[0] == 'r' || sql_[0] == 'R') && quote(sql_[1]);
    }

    bool string_ahead() const {
        return raw_string_ahead() || (!sql_.empty() && quote(sql_.front()) &&
            (sql_.front() != '"' || !options_.double_quoted_identifiers.value_or(false)));
    }

    std::string unescape_string(std::string_view token) {
        if (token.find('\\') == std::string_view::npos) return std::string(token);
        std::wstring_convert<std::codecvt_utf8_utf16<char16_t>, char16_t> utf;
        const auto input = utf.from_bytes(token.data(), token.data() + token.size());
        std::u16string output;
        for (size_t i = 0; i < input.size(); ++i) {
            if (input[i] != u'\\') {
                output.push_back(input[i]);
                continue;
            }
            const auto escaped = input[++i];
            const size_t width = escaped == u'u' ? 4 : escaped == u'U' ? 8 : 0;
            if (width && input.size() - i > width) {
                uint32_t code = 0;
                size_t digits = 0;
                for (; digits < width; ++digits) {
                    const auto digit = input[i + digits + 1];
                    if (digit >= u'0' && digit <= u'9') code = 16 * code + (digit - u'0');
                    else if (digit >= u'a' && digit <= u'f') code = 16 * code + (digit - u'a' + 10);
                    else if (digit >= u'A' && digit <= u'F') code = 16 * code + (digit - u'A' + 10);
                    else break;
                }
                if (digits == width) {
                    if (code > 0x10ffff) fail("Unicode escape out of range");
                    if (code < 0x10000) output.push_back(static_cast<char16_t>(code));
                    else {
                        code -= 0x10000;
                        output.push_back(static_cast<char16_t>(0xd800 + (code >> 10)));
                        output.push_back(static_cast<char16_t>(0xdc00 + (code & 0x3ff)));
                    }
                    i += width;
                    continue;
                }
            }
            if ((escaped == u'0' || escaped == u'1') && input.size() - i > 2 &&
                input[i+1] >= u'0' && input[i+1] <= u'7' && input[i+2] >= u'0' && input[i+2] <= u'7') {
                output.push_back(static_cast<char16_t>(64*(escaped-u'0') + 8*(input[i+1]-u'0') + input[i+2]-u'0'));
                i += 2;
                continue;
            }
            switch (escaped) {
                case u'0': output.push_back(u'\0'); break;
                case u'b': output.push_back(u'\b'); break;
                case u'n': output.push_back(u'\n'); break;
                case u'r': output.push_back(u'\r'); break;
                case u't': output.push_back(u'\t'); break;
                case u'Z': output.push_back(u'\x1a'); break;
                case u'%': case u'_': output.push_back(u'\\'); output.push_back(escaped); break;
                default: output.push_back(escaped); break;
            }
        }
        return utf.to_bytes(output);
    }

    std::string string_token() {
        const bool raw = raw_string_ahead();
        if (raw) sql_.remove_prefix(1);
        const auto delimiter = sql_.front();
        sql_.remove_prefix(1);
        for (size_t i = 0; i < sql_.size(); ++i) {
            if (sql_[i] == delimiter) {
                const auto body = sql_.substr(0, i);
                sql_.remove_prefix(i + 1);
                return raw ? std::string(body) : unescape_string(body);
            }
            if (!raw && sql_[i] == '\\') ++i;
        }
        fail("unterminated string literal");
    }

    Subquery expression_subquery(NativeQuerySubqueryKind kind) {
        if (!take('(')) fail("expected opening subquery parenthesis");
        const auto id = query(query_depth_ + 1);
        if (!take(')')) fail("expected closing subquery parenthesis");
        return {kind, id};
    }

    bool exists_ahead() {
        const auto start = sql_;
        const bool found = keyword("EXISTS") && take('(');
        sql_ = start;
        return found;
    }

    bool scalar_subquery_ahead(bool nested = false) {
        const auto start = sql_;
        const bool opening = take('(');
        while (opening && nested && take('(')) {}
        const bool found = opening && query_start_ahead();
        sql_ = start;
        return found;
    }

    bool query_start_ahead() {
        if (ahead("SELECT") || ahead("WITH") || ahead("VALUES") || ahead("FROM")) return true;
        const auto start = sql_;
        bool table_query = false;
        if (keyword("TABLE")) {
            space();
            table_query = identifier_ahead() &&
                !ahead("AND") && !ahead("OR") && !ahead("NOT") && !ahead("IN") &&
                !ahead("IS") && !ahead("BETWEEN") && !ahead("LIKE") && !ahead("ILIKE");
        }
        sql_ = start;
        return table_query;
    }

    DataType cast_type() {
        if (keyword("TINYINT") || keyword("BYTE")) return {TypeKind::TinyInt};
        if (keyword("SMALLINT") || keyword("SHORT")) return {TypeKind::SmallInt};
        if (keyword("INT") || keyword("INTEGER")) return {TypeKind::Integer};
        if (keyword("BIGINT") || keyword("LONG")) return {TypeKind::BigInt};
        if (keyword("BOOLEAN")) return {TypeKind::Boolean};
        if (keyword("STRING")) return {TypeKind::Varchar};
        if (keyword("BINARY")) return {TypeKind::Blob};
        if (keyword("FLOAT") || keyword("REAL")) return {TypeKind::Float};
        if (keyword("DOUBLE")) return {TypeKind::Double};
        if (keyword("DATE")) return {TypeKind::Date};
        if (keyword("TIMESTAMP_NTZ")) return {TypeKind::Timestamp};
        if (keyword("TIMESTAMP_LTZ")) return {TypeKind::TimestampTz};
        if (keyword("TIMESTAMP")) {
            return {options_.timestamp_ntz.value_or(false) ? TypeKind::Timestamp : TypeKind::TimestampTz};
        }
        if (keyword("DECIMAL") || keyword("DEC") || keyword("NUMERIC")) {
            int64_t precision = 10;
            int64_t scale = 0;
            if (take('(')) {
                precision = integer();
                if (take(',')) scale = integer();
                if (!take(')')) fail("expected closing DECIMAL type parenthesis");
            }
            if (precision < 1 || precision > 38 || scale < 0 || scale > precision) {
                fail("invalid DECIMAL precision or scale");
            }
            return {TypeKind::Decimal, static_cast<uint32_t>(precision), static_cast<uint32_t>(scale)};
        }
        fail("unsupported CAST target");
    }

    bool function_ahead(std::string_view name) {
        const auto start = sql_;
        const bool found = keyword(name) && take('(');
        sql_ = start;
        return found;
    }

    bool typed_literal_ahead(std::string_view type) {
        const auto start = sql_;
        const bool matched = keyword(type);
        space();
        const bool found = matched && string_ahead();
        sql_ = start;
        return found;
    }

    Projection temporal_literal(std::string_view type) {
        keyword(type);
        const bool timestamp = type != "DATE";
        const bool zoned = type == "TIMESTAMP_LTZ" ||
            (type == "TIMESTAMP" && !options_.timestamp_ntz.value_or(false));
        space();
        const auto input = string_token();
        const auto normal = zoned ? normalize_timestamp_with_offset(input, true) :
            normalize_temporal_text(input, timestamp);
        Projection result;
        result.name = std::string(type) + " '" + normal + "'";
        auto value = std::make_shared<const BoundExpression>(BoundExpression{
            ExpressionKind::TextLiteral, {TypeKind::Varchar}, false, 0, 0, {}, normal, 0, {}});
        result.literal = cast_expression(std::move(value),
            {zoned ? TypeKind::TimestampTz : timestamp ? TypeKind::Timestamp : TypeKind::Date});
        return result;
    }

    Projection binary_literal() {
        keyword("X");
        space();
        auto hex = string_token();
        for (auto &character : hex) {
            if (character >= 'a' && character <= 'f') character += 'A' - 'a';
            if (!digit(character) && !(character >= 'A' && character <= 'F')) fail("invalid binary hex literal");
        }
        Projection result;
        if (hex.size() % 2) hex.insert(hex.begin(), '0');
        result.name = "X'" + hex + "'";
        result.literal = binary_expression(hex);
        return result;
    }

    Projection trim_projection(std::string_view function, bool allow_aggregate, unsigned depth) {
        keyword(function);
        take('(');
        Projection result;
        result.scalar_function = function == "LTRIM" ? "ltrim" : function == "RTRIM" ? "rtrim" : "btrim";
        result.name = ascii_lower(std::string(function)) + '(';
        std::string_view direction;
        if (function == "TRIM") {
            const auto start = sql_;
            if (keyword("LEADING")) direction = "leading";
            else if (keyword("TRAILING")) direction = "trailing";
            else if (keyword("BOTH")) direction = "both";
            space();
            if (!direction.empty() && (sql_.empty() || sql_.front() == ')' || sql_.front() == ',')) {
                sql_ = start;
                direction = {};
            }
            if (direction == "leading") result.scalar_function = "ltrim";
            if (direction == "trailing") result.scalar_function = "rtrim";
        }
        bool from = function == "TRIM" && keyword("FROM");
        std::optional<Projection> first;
        if (!from) {
            first = projection(allow_aggregate, depth + 1);
            from = function == "TRIM" && keyword("FROM");
        }
        if (from) {
            if (!direction.empty()) result.name += std::string(direction) + " ";
            if (first) result.name += first->name + " ";
            auto input = projection(allow_aggregate, depth + 1);
            result.name += "FROM " + input.name;
            result.arguments.push_back(std::move(input));
            if (first) result.arguments.push_back(std::move(*first));
        } else {
            if (!direction.empty()) fail("expected FROM after TRIM direction");
            result.name += first->name;
            result.arguments.push_back(std::move(*first));
            if (take(',')) {
                auto second = projection(allow_aggregate, depth + 1);
                result.name += ", " + second.name;
                result.arguments.push_back(std::move(second));
                if (function != "BTRIM") std::swap(result.arguments[0], result.arguments[1]);
            }
        }
        if (!take(')')) fail("expected closing trim parenthesis");
        result.name += ')';
        return result;
    }

    Projection slice_string(std::string_view function, bool allow_aggregate, unsigned depth) {
        keyword(function);
        take('(');
        const bool substring = function == "SUBSTR" || function == "SUBSTRING";
        Projection result;
        result.scalar_function = substring ? "substring" : function == "LEFT" ? "left" : "right";
        result.arguments.push_back(projection(allow_aggregate, depth + 1));
        const bool from = substring && keyword("FROM");
        if (!from && !take(',')) fail("string slicing requires a position or length");
        result.arguments.push_back(projection(allow_aggregate, depth + 1));
        if (substring && (from ? keyword("FOR") : take(','))) {
            result.arguments.push_back(projection(allow_aggregate, depth + 1));
        }
        if (!take(')')) fail("expected closing string slicing parenthesis");
        result.name = ascii_lower(std::string(function)) + '(';
        for (size_t i = 0; i < result.arguments.size(); ++i) {
            if (i) result.name += ", ";
            result.name += result.arguments[i].name;
        }
        result.name += ')';
        return result;
    }

    Projection locate_projection(std::string_view function, bool allow_aggregate, unsigned depth) {
        keyword(function);
        take('(');
        auto needle = projection(allow_aggregate, depth + 1);
        const bool infix = function == "POSITION" && keyword("IN");
        if (!infix && !take(',')) fail("expected IN or a comma before the search string");
        auto source = projection(allow_aggregate, depth + 1);
        Projection result;
        result.name = (infix ? "locate" : ascii_lower(std::string(function))) +
            "(" + needle.name + ", " + source.name;
        result.arguments = {std::move(source), std::move(needle)};
        result.scalar_function = "strpos";
        if (!infix && take(',')) {
            auto start = projection(allow_aggregate, depth + 1);
            result.name += ", " + start.name;
            result.arguments.push_back(std::move(start));
            result.scalar_function = "locate";
        } else {
            result.name += ", 1";
        }
        if (!take(')')) fail("expected closing string search parenthesis");
        result.name += ')';
        return result;
    }

    bool numeric_ahead() const {
        if (sql_.empty()) return false;
        const auto sign = sql_.front() == '-' ? 1u : 0u;
        return sql_.size() > sign && (digit(sql_[sign]) ||
            (sql_[sign] == '.' && sql_.size() > sign + 1 && digit(sql_[sign + 1])));
    }

    Expression decimal_literal(std::string_view token, size_t scale) {
        size_t precision = 0;
        for (const auto character : token) {
            if (digit(character) && (precision || character != '0')) ++precision;
        }
        const auto width = std::max({size_t{1}, precision, scale});
        if (width > 38) fail("DECIMAL literal precision exceeds 38");
        return std::make_shared<const BoundExpression>(BoundExpression{
            ExpressionKind::DecimalLiteral, {TypeKind::Decimal, static_cast<uint32_t>(width),
            static_cast<uint32_t>(scale)}, false, 0, 0, {}, std::string(token), 0, {}});
    }

    Expression scientific_decimal(std::string_view token, size_t mantissa_end, size_t scale,
                                  std::string &name) {
        auto exponent = token.substr(mantissa_end + 1);
        if (exponent.front() == '+') exponent.remove_prefix(1);
        int32_t power = 0;
        const auto parsed = std::from_chars(exponent.data(), exponent.data() + exponent.size(), power);
        if (parsed.ec != std::errc{}) fail("DECIMAL exponent out of range");
        const int64_t shifted_scale = static_cast<int64_t>(scale) - power;
        constexpr auto width_error = "DECIMAL literal precision exceeds 38";
        if (shifted_scale > 38 || shifted_scale < -37) fail(width_error);
        std::string digits;
        for (const auto character : token.substr(0, mantissa_end)) {
            if (!digit(character) || (digits.empty() && character == '0')) continue;
            digits += character;
            if (digits.size() > 38) fail(width_error);
        }
        const bool zero = digits.empty();
        if (zero) digits = "0";
        const auto result_scale = std::max<int64_t>(0, shifted_scale);
        const auto precision = std::max(result_scale,
            static_cast<int64_t>(digits.size()) - std::min<int64_t>(0, shifted_scale));
        if (precision > 38) fail(width_error);
        if (shifted_scale < 0 && !zero) digits.append(static_cast<size_t>(-shifted_scale), '0');
        if (result_scale > 0) {
            const auto fraction = static_cast<size_t>(result_scale);
            if (digits.size() <= fraction) digits.insert(0, fraction + 1 - digits.size(), '0');
            digits.insert(digits.size() - fraction, 1, '.');
        }
        if (!zero && token.front() == '-') digits.insert(0, 1, '-');
        name = std::move(digits);
        return std::make_shared<const BoundExpression>(BoundExpression{
            ExpressionKind::DecimalLiteral,
            {TypeKind::Decimal, static_cast<uint32_t>(precision), static_cast<uint32_t>(result_scale)},
            false, 0, 0, {}, name, 0, {}});
    }

    Expression numeric_literal(std::string &name) {
        const auto start = sql_;
        size_t length = start.front() == '-' ? 1 : 0;
        while (length < start.size() && digit(start[length])) ++length;
        const bool point = length < start.size() && start[length] == '.';
        size_t scale = 0;
        if (point) {
            const auto fractional = ++length;
            while (length < start.size() && digit(start[length])) ++length;
            scale = length - fractional;
        }
        const auto mantissa_end = length;
        const bool exponent = length < start.size() && (start[length] == 'e' || start[length] == 'E');
        if (exponent) {
            ++length;
            if (length < start.size() && (start[length] == '+' || start[length] == '-')) ++length;
            const auto digits_start = length;
            while (length < start.size() && digit(start[length])) ++length;
            if (length == digits_start) fail("expected digits in numeric exponent");
        }
        const auto token = start.substr(0, length);
        sql_.remove_prefix(length);
        const char suffix = sql_.empty() ? '\0' : static_cast<char>(
            std::toupper(static_cast<unsigned char>(sql_.front())));
        const bool bd = sql_.size() >= 2 && (sql_[0] == 'B' || sql_[0] == 'b') &&
            (sql_[1] == 'D' || sql_[1] == 'd');
        if (exponent && bd) {
            sql_.remove_prefix(2);
            return scientific_decimal(token, mantissa_end, scale, name);
        }
        if (exponent || suffix == 'F' || suffix == 'D') {
            const bool single = suffix == 'F';
            if (single || suffix == 'D') sql_.remove_prefix(1);
            std::istringstream input{std::string(token)};
            input.imbue(std::locale::classic());
            if (single) {
                float value;
                if (!(input >> value) || !std::isfinite(value)) fail("FLOAT literal out of range");
            } else {
                double value;
                if (!(input >> value) || !std::isfinite(value)) fail("DOUBLE literal out of range");
            }
            name = std::string(token);
            return std::make_shared<const BoundExpression>(BoundExpression{
                ExpressionKind::DoubleLiteral, {single ? TypeKind::Float : TypeKind::Double},
                false, 0, 0, {}, name, 0, {}});
        }
        if (bd) sql_.remove_prefix(2);
        if (point || bd) {
            name = std::string(token);
            return decimal_literal(token, scale);
        }
        const bool typed = suffix == 'Y' || suffix == 'S' || suffix == 'L';
        if (typed) sql_.remove_prefix(1);
        int64_t value = 0;
        const auto parsed = std::from_chars(token.data(), token.data() + token.size(), value);
        if (parsed.ec == std::errc::result_out_of_range && !typed) {
            name = std::string(token);
            return decimal_literal(token, 0);
        }
        if (parsed.ec != std::errc{}) fail("expected signed 64-bit integer literal");
        name = std::to_string(value);
        return integer_literal(value, typed ? suffix : '\0');
    }

    static constexpr int64_t micros_per_day = 86400000000LL;

    int64_t interval_fraction(std::string_view &input, bool has_whole) {
        input.remove_prefix(1);
        size_t digits = 0;
        int64_t fraction = 0, place = 100000;
        while (!input.empty() && digit(input.front())) {
            if (++digits > 9) fail("interval seconds allow at most nine fractional digits");
            fraction += (input.front() - '0') * place;
            place /= 10;
            input.remove_prefix(1);
        }
        if (!digits && !has_whole) fail("expected interval seconds fraction");
        return fraction;
    }

    int day_time_unit() {
        if (keyword("DAY")) return 0;
        if (keyword("HOUR")) return 1;
        if (keyword("MINUTE")) return 2;
        if (keyword("SECOND")) return 3;
        fail("expected DAY, HOUR, MINUTE or SECOND in interval qualifier");
    }

    int64_t quoted_day_time_interval(std::string_view fields) {
        const int start = day_time_unit();
        if (!keyword("TO")) fail("expected TO in quoted day-time interval");
        const int end = day_time_unit();
        if (start >= end) fail("invalid day-time interval qualifier");
        const bool negative = !fields.empty() && fields.front() == '-';
        if (!fields.empty() && (negative || fields.front() == '+')) fields.remove_prefix(1);
        constexpr int64_t units[] = {micros_per_day, 3600000000LL, 60000000LL, 1000000LL};
        constexpr int64_t limits[] = {INT64_MAX, 23, 59, 59};
        int64_t total = 0;
        for (int unit = start; unit <= end; ++unit) {
            int64_t value = 0;
            if (fields.empty() || !digit(fields.front())) fail("invalid quoted day-time interval field");
            const auto parsed = std::from_chars(fields.data(), fields.data() + fields.size(), value);
            if (parsed.ec != std::errc{} || (unit != start && value > limits[unit])) {
                fail("quoted day-time interval field out of range");
            }
            fields.remove_prefix(static_cast<size_t>(parsed.ptr - fields.data()));
            int64_t part;
            if (__builtin_mul_overflow(value, units[unit], &part) || __builtin_add_overflow(total, part, &total)) {
                fail("day-time interval exceeds Spark range");
            }
            if (unit != end) {
                const char separator = unit == 0 ? ' ' : ':';
                if (fields.empty() || fields.front() != separator) fail("invalid quoted day-time interval separator");
                fields.remove_prefix(1);
            }
        }
        if (end == 3 && !fields.empty() && fields.front() == '.') {
            const auto fraction = interval_fraction(fields, false);
            if (__builtin_add_overflow(total, fraction, &total)) fail("day-time interval exceeds Spark range");
        }
        if (!fields.empty()) fail("unexpected text in quoted day-time interval");
        return negative ? -total : total;
    }

    int64_t window_interval(WindowCalendarOffset::Unit &kind) {
        using Unit = WindowCalendarOffset::Unit;
        space();
        if (string_ahead()) {
            const auto fields = string_token();
            if (!keyword("YEAR")) {
                kind = Unit::DayTime;
                return quoted_day_time_interval(fields);
            }
            if (!keyword("TO") || !keyword("MONTH")) {
                fail("quoted RANGE interval requires YEAR TO MONTH");
            }
            const char *begin = fields.data();
            const char *end = begin + fields.size();
            const bool negative = begin != end && *begin == '-';
            if (begin != end && (*begin == '-' || *begin == '+')) ++begin;
            int64_t years = 0, months = 0;
            const auto year = std::from_chars(begin, end, years);
            if (year.ec != std::errc{} || year.ptr == end || *year.ptr != '-' || years < 0) {
                fail("invalid YEAR TO MONTH interval");
            }
            const auto month = std::from_chars(year.ptr + 1, end, months);
            if (month.ec != std::errc{} || month.ptr != end || months < 0 || months > 11 ||
                years > (INT32_MAX - months) / 12) fail("invalid YEAR TO MONTH interval");
            kind = Unit::YearMonth;
            const auto total = years * 12 + months;
            return negative ? -total : total;
        }
        int64_t total = 0;
        std::optional<bool> year_month;
        do {
            const bool negative = take('-');
            if (!negative) take('+');
            space();
            const bool has_whole = !sql_.empty() && digit(sql_.front());
            const auto whole = has_whole ? integer() : 0;
            const bool fractional = !sql_.empty() && sql_.front() == '.';
            if (!has_whole && !fractional) fail("expected interval number");
            const auto fraction = fractional ? interval_fraction(sql_, has_whole) : 0;
            int64_t unit;
            if (keyword("YEAR") || keyword("YEARS")) unit = 12;
            else if (keyword("MONTH") || keyword("MONTHS")) unit = 1;
            else if (keyword("DAY") || keyword("DAYS")) unit = micros_per_day;
            else {
                if (keyword("HOUR") || keyword("HOURS")) unit = 3600000000LL;
                else if (keyword("MINUTE") || keyword("MINUTES")) unit = 60000000LL;
                else if (keyword("SECOND") || keyword("SECONDS")) unit = 1000000LL;
                else fail("RANGE interval requires YEAR, MONTH, DAY, HOUR, MINUTE or SECOND");
                kind = Unit::DayTime;
            }
            const bool calendar_months = unit <= 12;
            if (fractional && unit != 1000000LL) fail("only interval SECOND can have a fractional part");
            if (year_month && *year_month != calendar_months) fail("RANGE interval cannot mix year-month and day-time units");
            year_month = calendar_months;
            int64_t part;
            if (__builtin_mul_overflow(negative ? -whole : whole, unit, &part) ||
                __builtin_add_overflow(part, negative ? -fraction : fraction, &part) ||
                __builtin_add_overflow(total, part, &total)) {
                fail(calendar_months ? "year-month interval exceeds Spark range" : "day-time interval exceeds Spark range");
            }
            space();
        } while (number_ahead() || (!sql_.empty() && (sql_.front() == '+' || sql_.front() == '.')));
        if (*year_month) {
            kind = Unit::YearMonth;
            if (total < -int64_t{INT32_MAX} || total > INT32_MAX) fail("year-month interval exceeds Spark range");
        }
        if (total == INT64_MIN) fail("day-time interval exceeds the representable RANGE offset");
        return total;
    }

    WindowReference window_reference() {
        if (!take('(')) return identifier();
        if (take(')')) return WindowSpecification{};
        if (!ahead("PARTITION") && !ahead("DISTRIBUTE") && !ahead("CLUSTER") &&
            !ahead("ORDER") && !ahead("SORT") && !ahead("ROWS") && !ahead("RANGE")) {
            auto name = identifier();
            if (!take(')')) fail("expected closing window reference parenthesis");
            return name;
        }
        WindowSpecification result;
        const bool cluster = keyword("CLUSTER");
        if (cluster || keyword("PARTITION") || keyword("DISTRIBUTE")) {
            if (!keyword("BY")) fail("expected BY before window partition expressions");
            do {
                result.partitions.push_back(std::make_shared<const Projection>(grouping_expression()));
            } while (take(','));
        }
        if (!cluster && (keyword("ORDER") || keyword("SORT"))) {
            if (!keyword("BY")) fail("expected BY before window sort expressions");
            do {
                auto expression = std::make_shared<const Projection>(grouping_expression());
                const auto [descending, nulls_first] = sort_direction();
                result.order.push_back({std::move(expression), descending, nulls_first});
            } while (take(','));
            result.unit = NativeWindowFrameUnit::Range;
            result.end = NativeWindowBoundary::CurrentRow;
        }
        const bool rows = keyword("ROWS");
        if (rows || keyword("RANGE")) {
            result.explicit_frame = true;
            result.unit = rows ? NativeWindowFrameUnit::Rows : NativeWindowFrameUnit::Range;
            auto boundary = [&](uint64_t &offset, Expression &range, std::optional<WindowCalendarOffset> &calendar) {
                const bool unbounded = keyword("UNBOUNDED");
                if (!unbounded && keyword("CURRENT")) {
                    if (!keyword("ROW")) fail("expected ROW after CURRENT");
                    return NativeWindowBoundary::CurrentRow;
                }
                int64_t signed_offset = 0;
                DataType offset_type{TypeKind::Integer};
                const bool interval = !rows && !unbounded && keyword("INTERVAL");
                if (interval) {
                    signed_offset = window_interval(calendar.emplace().unit);
                } else if (!unbounded) {
                    const auto error = rows ? "ROWS frame offset requires a constant INT" :
                        "RANGE requires a representable constant integer offset or decimal literal";
                    const auto value = projection(false).literal;
                    if (!rows && value && value->kind == ExpressionKind::DecimalLiteral) {
                        auto text = value->name;
                        const auto first_digit = text.front() == '-' ? 1u : 0u;
                        if (text[first_digit] == '.') text.insert(first_digit, "0");
                        if (text.back() == '.') text.pop_back();
                        text = canonical_native_range_numeric(std::move(text));
                        const bool negative = text.front() == '-';
                        if (negative) text.erase(0, 1);
                        const auto point = text.find('.');
                        const auto scale = point == std::string::npos ? 0 : text.size() - point - 1;
                        const bool preceding = keyword("PRECEDING");
                        if (!preceding && !keyword("FOLLOWING")) fail("expected PRECEDING or FOLLOWING in window frame");
                        range = decimal_literal(text, scale);
                        if (text == "0") return NativeWindowBoundary::CurrentRow;
                        return preceding != negative ? NativeWindowBoundary::Preceding : NativeWindowBoundary::Following;
                    }
                    if (!value || !signed_integer(value->type.kind) ||
                        (rows && value->type.kind != TypeKind::Integer)) fail(error);
                    signed_offset = fold_slice_integer(value, error);
                    if (signed_offset == std::numeric_limits<int64_t>::min()) fail(error);
                    offset_type = value->type;
                }
                const bool preceding = keyword("PRECEDING");
                if (!preceding && !keyword("FOLLOWING")) fail("expected PRECEDING or FOLLOWING in window frame");
                if (unbounded) return preceding ? NativeWindowBoundary::UnboundedPreceding :
                    NativeWindowBoundary::UnboundedFollowing;
                const auto magnitude = signed_offset < 0 ? -signed_offset : signed_offset;
                if (rows) {
                    if (preceding && signed_offset == INT32_MIN) fail("ROWS PRECEDING offset overflows INT");
                    offset = magnitude;
                } else if (interval) {
                    if (calendar->unit == WindowCalendarOffset::Unit::YearMonth) {
                        calendar->value.months = static_cast<int32_t>(magnitude);
                    } else {
                        calendar->value.days = static_cast<int32_t>(magnitude / micros_per_day);
                        calendar->value.micros = magnitude % micros_per_day;
                    }
                } else {
                    range = std::make_shared<const BoundExpression>(BoundExpression{
                        ExpressionKind::Integer, offset_type, false, 0, 0, {}, {}, magnitude, {}});
                }
                if (!magnitude) return NativeWindowBoundary::CurrentRow;
                return preceding != (signed_offset < 0) ?
                    NativeWindowBoundary::Preceding : NativeWindowBoundary::Following;
            };
            const bool between = keyword("BETWEEN");
            result.start = boundary(result.start_offset, result.start_range, result.start_calendar);
            result.end = NativeWindowBoundary::CurrentRow;
            if (between) {
                if (!keyword("AND")) fail("expected AND in window frame");
                result.end = boundary(result.end_offset, result.end_range, result.end_calendar);
            }
            if ((result.start_range || result.end_range || result.start_calendar || result.end_calendar) &&
                result.order.size() != 1) {
                fail("RANGE offsets require exactly one ORDER BY column");
            }
            if ((result.start_calendar && result.end_range) || (result.start_range && result.end_calendar)) {
                fail("RANGE bounds must both use numeric or both use interval offsets");
            }
            if (result.start_calendar && result.end_calendar &&
                ((result.start_calendar->unit == WindowCalendarOffset::Unit::YearMonth) !=
                 (result.end_calendar->unit == WindowCalendarOffset::Unit::YearMonth))) {
                fail("RANGE bounds cannot mix year-month and day-time offsets");
            }
            const auto magnitude = [](const Expression &range, uint64_t offset) {
                if (range && range->kind == ExpressionKind::DecimalLiteral) return range->name;
                return std::to_string(range ? static_cast<uint64_t>(range->integer) : offset);
            };
            const auto interval_magnitude = [](const WindowCalendarOffset &offset) {
                return std::to_string(offset.unit == WindowCalendarOffset::Unit::YearMonth ? offset.value.months :
                    offset.value.days * micros_per_day + offset.value.micros);
            };
            const auto lower = result.start_calendar ? interval_magnitude(*result.start_calendar) :
                magnitude(result.start_range, result.start_offset);
            const auto upper = result.end_calendar ? interval_magnitude(*result.end_calendar) :
                magnitude(result.end_range, result.end_offset);
            const auto integer_digits = [](const std::string &value) {
                return std::min(value.find('.'), value.size());
            };
            const auto lower_digits = integer_digits(lower);
            const auto upper_digits = integer_digits(upper);
            const auto bounds = lower_digits == upper_digits ? lower.compare(upper) :
                lower_digits < upper_digits ? -1 : 1;
            if (result.start == NativeWindowBoundary::UnboundedFollowing ||
                result.end == NativeWindowBoundary::UnboundedPreceding || result.start > result.end ||
                (result.start == result.end &&
                    ((result.start == NativeWindowBoundary::Preceding && bounds < 0) ||
                     (result.start == NativeWindowBoundary::Following && bounds > 0)))) {
                fail("invalid window frame boundary order");
            }
        }
        if (!take(')')) fail("expected closing window parenthesis");
        return result;
    }

    void window_clause(Select &statement) {
        if (!statement.windows.empty()) fail("duplicate WINDOW clause");
        std::map<std::string, WindowReference> definitions;
        do {
            auto name = identifier();
            if (!keyword("AS")) fail("expected AS in WINDOW definition");
            if (!definitions.emplace(std::move(name), window_reference()).second) {
                fail("duplicate WINDOW definition");
            }
        } while (take(','));
        for (const auto &[name, reference] : definitions) {
            const auto *specification = std::get_if<WindowSpecification>(&reference);
            if (!specification) {
                const auto target = definitions.find(std::get<std::string>(reference));
                if (target == definitions.end()) fail("unknown WINDOW definition");
                specification = std::get_if<WindowSpecification>(&target->second);
                if (!specification) fail("WINDOW definition must reference an inline specification");
            }
            statement.windows.emplace(name, *specification);
        }
    }

    std::optional<RankingWindow> ranking_window() {
        const auto start = sql_;
        for (const auto &[token, name] : {std::pair{"ROW_NUMBER", "row_number"},
                 std::pair{"RANK", "rank"}, std::pair{"DENSE_RANK", "dense_rank"},
                 std::pair{"PERCENT_RANK", "percent_rank"}, std::pair{"CUME_DIST", "cume_dist"},
                 std::pair{"NTILE", "ntile"}}) {
            sql_ = start;
            if (!keyword(token) || !take('(')) continue;
            Expression buckets;
            if (std::string_view(name) == "ntile") {
                constexpr auto error = "NTILE requires a positive constant INT bucket count";
                int64_t count = 1;
                if (!take(')')) {
                    const auto argument = projection(false).literal;
                    if (!argument || argument->type.kind != TypeKind::Integer) fail(error);
                    count = fold_slice_integer(argument, error);
                    if (count <= 0 || !take(')')) fail(error);
                }
                buckets = integer_literal(count, '\0');
            } else if (!take(')')) {
                fail("expected empty ranking arguments");
            }
            if (!keyword("OVER")) fail("expected OVER after ranking function");
            return RankingWindow{name, window_reference(), std::move(buckets)};
        }
        sql_ = start;
        return {};
    }

    std::optional<GroupingIndicator> grouping_indicator() {
        const auto start = sql_;
        const bool all_keys = keyword("GROUPING_ID");
        if (!(all_keys || keyword("GROUPING")) || !take('(')) {
            sql_ = start;
            return {};
        }
        if (++grouping_indicator_depth_ > 24) fail("grouping function nesting limit exceeded");
        GroupingIndicator result{all_keys, {}};
        if (!all_keys || !take(')')) {
            result.keys.push_back(grouping_expression());
            while (all_keys && take(',')) result.keys.push_back(grouping_expression());
            if (!take(')')) fail("expected closing grouping function parenthesis");
        }
        --grouping_indicator_depth_;
        return result;
    }

    std::shared_ptr<const CaseExpression> case_expression() {
        if (++case_depth_ > 24) fail("CASE nesting limit exceeded");
        auto result = std::make_shared<CaseExpression>();
        if (!ahead("WHEN")) result->operand = projection();
        auto branch_value = [&]() -> std::optional<Projection> {
            auto value = projection();
            if (value.untyped_null) return {};
            return value;
        };
        if (!ahead("WHEN")) fail("expected WHEN in CASE");
        while (keyword("WHEN")) {
            CaseExpression::Branch branch;
            if (result->operand) branch.test = projection();
            else branch.test = disjunction(0);
            if (!keyword("THEN")) fail("expected THEN in CASE");
            branch.result = branch_value();
            result->branches.push_back(std::move(branch));
        }
        if (keyword("ELSE")) result->fallback = branch_value();
        if (!keyword("END")) fail("expected END in CASE");
        --case_depth_;
        return result;
    }

    Projection conditional_function(bool allow_aggregate, unsigned depth) {
        if (++case_depth_ > 24) fail("conditional expression nesting limit exceeded");
        const bool is_if = keyword("IF");
        if (!is_if) keyword("NVL2");
        take('(');
        space();
        std::string condition_name;
        Predicate condition;
        if (is_if) {
            const auto start = sql_;
            condition = disjunction(0);
            auto text = start.substr(0, start.size() - sql_.size());
            while (!text.empty() && std::isspace(static_cast<unsigned char>(text.back()))) text.remove_suffix(1);
            condition_name.assign(text);
        } else {
            auto input = projection(allow_aggregate, depth + 1);
            condition_name = input.name;
            condition = Predicate{IsTest{IsTest::Kind::Null, true}, {{std::move(input), {}}}};
        }
        if (!take(',')) fail("conditional function requires exactly three arguments");
        auto when_true = projection(allow_aggregate, depth + 1);
        if (!take(',')) fail("conditional function requires exactly three arguments");
        auto when_false = projection(allow_aggregate, depth + 1);
        if (!take(')')) fail("conditional function requires exactly three arguments");
        Projection result;
        result.name = std::string(is_if ? "if(" : "nvl2(") + condition_name + ", " +
            when_true.name + ", " + when_false.name + ")";
        auto conditional = std::make_shared<CaseExpression>();
        conditional->branches.push_back({std::move(condition), std::move(when_true)});
        conditional->fallback = std::move(when_false);
        result.conditional = std::move(conditional);
        --case_depth_;
        return result;
    }

    Projection star_projection(std::string qualifier) {
        Projection star;
        star.star_qualifier = std::move(qualifier);
        if (keyword("EXCEPT")) {
            if (!take('(')) fail("expected opening star EXCEPT parenthesis");
            do {
                star.star_exclusions.push_back(column_ref());
            } while (take(','));
            if (!take(')')) fail("expected closing star EXCEPT parenthesis");
        }
        return star;
    }

    std::optional<Projection> star_projection_ahead() {
        space();
        const auto start = sql_;
        if (take('*')) return star_projection("");
        if (identifier_ahead()) {
            auto qualifier = identifier();
            if (take('.') && take('*')) {
                return star_projection(std::move(qualifier));
            }
            sql_ = start;
        }
        return {};
    }

    Projection select_projection() {
        space();
        const auto start = sql_;
        if (auto star = star_projection_ahead()) return std::move(*star);
        auto expression = disjunction(0);
        Projection result;
        if (auto *value = std::get_if<Projection>(&expression.value)) {
            result = std::move(*value);
        } else {
            auto text = start.substr(0, start.size() - sql_.size());
            while (!text.empty() && std::isspace(static_cast<unsigned char>(text.back()))) text.remove_suffix(1);
            result.name = std::string(text);
            result.predicate = std::make_shared<const Predicate>(std::move(expression));
        }
        if (keyword("AS") || projection_alias_ahead()) result.alias = identifier();
        return result;
    }

    Projection projection(bool allow_aggregate = true, unsigned depth = 0, int minimum_precedence = 1) {
        if (depth >= 24) fail("expression nesting limit exceeded");
        return arithmetic_tail(projection_atom(allow_aggregate, depth), allow_aggregate, depth, minimum_precedence);
    }

    Projection arithmetic_projection(Arithmetic operation, Projection left, Projection right, std::string name) {
        Projection result;
        result.name = std::move(name);
        if ((left.literal || left.untyped_null) && (right.literal || right.untyped_null)) {
            result.literal = compose_arithmetic(operation, std::move(left.literal), std::move(right.literal));
        } else {
            result.arithmetic = operation;
            result.arguments = {std::move(left), std::move(right)};
        }
        return result;
    }

    Projection arithmetic_tail(Projection left, bool allow_aggregate, unsigned depth, int minimum_precedence = 1) {
        for (unsigned cast_depth = depth;; ++cast_depth) {
            space();
            if (sql_.substr(0, 2) != "::") break;
            if (cast_depth >= 24) fail("expression nesting limit exceeded");
            sql_.remove_prefix(2);
            left = cast_projection(std::move(left), cast_type());
        }
        for (unsigned count = 0;; ++count) {
            space();
            if (sql_.empty()) return left;
            const char token = sql_.front();
            const bool integral_divide = minimum_precedence <= 2 && ahead("DIV");
            const bool concatenate = sql_.substr(0, 2) == "||";
            const int precedence = token == '*' || token == '/' || token == '%' || integral_divide ? 2 :
                token == '+' || token == '-' || concatenate ? 1 : 0;
            if (precedence < minimum_precedence) return left;
            if (count >= 24) fail("arithmetic chain limit exceeded");
            if (integral_divide) keyword("DIV");
            else sql_.remove_prefix(concatenate ? 2 : 1);
            auto right = projection(allow_aggregate, depth + 1, precedence + 1);
            if (concatenate) {
                Projection result;
                result.name = "concat(" + left.name + ", " + right.name + ")";
                result.scalar_function = "CONCAT";
                result.binary_as_string = options_.concat_binary_as_string.value_or(false);
                result.arguments = {std::move(left), std::move(right)};
                left = std::move(result);
                continue;
            }
            const auto operation = integral_divide ? Arithmetic::IntegralDivide :
                token == '+' ? Arithmetic::Add :
                token == '-' ? Arithmetic::Subtract :
                token == '%' ? Arithmetic::Remainder :
                token == '/' ? Arithmetic::Divide : Arithmetic::Multiply;
            auto name = "(" + left.name + " " + (integral_divide ? "div" : std::string(1, token)) +
                " " + right.name + ")";
            left = arithmetic_projection(operation, std::move(left), std::move(right), std::move(name));
        }
    }

    Projection cast_projection(Projection input, DataType target, bool try_cast = false) {
        Projection result;
        result.name = plain_group_column(input) && !try_cast ? input.name :
            std::string(try_cast ? "TRY_CAST(" : "CAST(") + input.name + " AS " + cast_display_type(target) + ')';
        if (input.untyped_null) {
            result.literal = null_expression(target);
        } else if (input.literal) {
            result.literal = try_cast ? spark_try_cast(std::move(input.literal), target) :
                spark_cast(std::move(input.literal), target);
        } else {
            result.cast_target = target;
            result.try_cast = try_cast;
            result.arguments.push_back(std::move(input));
        }
        return result;
    }

    Projection projection_atom(bool allow_aggregate, unsigned depth) {
        space();
        Projection result;
        if (!sql_.empty() && (sql_.front() == '+' || sql_.front() == '-') && !numeric_ahead()) {
            const char sign = sql_.front();
            sql_.remove_prefix(1);
            // A postfix cast belongs to the operand. All binary arithmetic
            // remains outside this prefix expression.
            auto operand = projection(allow_aggregate, depth + 1, 3);
            result.name = "(" + std::string(1, sign) + " " + operand.name + ")";
            result.scalar_function = sign == '+' ? "positive" : "negative";
            result.arguments.push_back(std::move(operand));
            return result;
        }
        if (function_ahead("IDENTIFIER")) {
            const auto text = identifier_clause();
            Parser name(text, options_);
            space();
            if (sql_.empty() || sql_.front() != '(') {
                auto column = name.static_column_ref();
                name.space();
                if (!name.sql_.empty()) fail("invalid column name in IDENTIFIER");
                result.name = std::move(column.name);
                result.qualifier = std::move(column.qualifier);
                return result;
            }
            const auto arguments = sql_;
            const auto function = name.identifier();
            name.space();
            if (!name.sql_.empty() || function.empty() || !letter(function.front()) ||
                !std::all_of(function.begin(), function.end(), [](char c) { return letter(c) || digit(c); })) {
                fail("IDENTIFIER requires an unqualified function name");
            }
            if (ascii_lower(function) == "identifier") fail("unknown function in IDENTIFIER");
            if (depth + 1 >= 24) fail("expression nesting limit exceeded");
            auto call = function;
            call.append(arguments);
            sql_ = call;
            result = projection_atom(allow_aggregate, depth + 1);
            const auto consumed = call.size() - sql_.size();
            if (consumed <= function.size()) fail("unknown function in IDENTIFIER");
            sql_ = arguments.substr(consumed - function.size());
            return result;
        }
        if (allow_aggregate) {
            result.window = ranking_window();
            if (!result.window) result.grouping = grouping_indicator();
        }
        if (result.window) {
            result.name = result.window->function + "(" +
                (result.window->buckets ? std::to_string(result.window->buckets->integer) : "") + ")";
        } else if (result.grouping) {
            result.name = result.grouping->all_keys ? "grouping_id" : "grouping";
        } else if (allow_aggregate && (function_ahead("LEAD") || function_ahead("LAG") ||
                   function_ahead("NTH_VALUE"))) {
            const auto start = sql_;
            result.window_value_function = keyword("LEAD") ? "lead" :
                keyword("LAG") ? "lag" : "nth_value";
            const bool nth = result.window_value_function == "nth_value";
            if (nth) keyword("NTH_VALUE");
            const bool navigation = result.window_value_function == "lead" || result.window_value_function == "lag";
            take('(');
            result.arguments.push_back(projection(false, depth + 1));
            const bool has_argument = take(',');
            if (nth && !has_argument) fail("NTH_VALUE requires a positive constant INT position");
            if ((navigation || nth) && has_argument) {
                const auto error = nth ? "NTH_VALUE requires a positive constant INT position" :
                    "LEAD and LAG require a constant INT offset";
                auto offset = projection(false, depth + 1);
                if (!offset.literal || !signed_integer(offset.literal->type.kind)) fail(error);
                const auto count = fold_slice_integer(offset.literal, error);
                if (count < INT32_MIN || count > INT32_MAX || (nth && count <= 0)) fail(error);
                offset.literal = integer_literal(count, '\0');
                result.arguments.push_back(std::move(offset));
                if (navigation && take(',')) result.arguments.push_back(projection(false, depth + 1));
            }
            if (nth && take(',')) {
                const auto policy = projection(false, depth + 1).literal;
                if (!policy || policy->kind != ExpressionKind::BooleanLiteral) {
                    fail("window null policy must be a BOOLEAN literal");
                }
                if (policy->integer) fail("IGNORE NULLS is not supported for value windows");
            }
            if (!take(')')) fail("expected closing value window parenthesis");
            if (keyword("IGNORE")) fail("IGNORE NULLS is not supported for value windows");
            if (keyword("RESPECT") && !keyword("NULLS")) fail("expected NULLS after RESPECT");
            if (!keyword("OVER")) fail("expected OVER after value window function");
            result.aggregate_window = window_reference();
            result.name = std::string(start.substr(0, start.size() - sql_.size()));
        } else if (keyword("CASE")) {
            result.conditional = case_expression();
            result.name = "CASE";
        } else if (function_ahead("IF") || function_ahead("NVL2")) {
            result = conditional_function(allow_aggregate, depth);
        } else if (function_ahead("CURRENT_DATABASE") || function_ahead("CURRENT_SCHEMA") ||
                   function_ahead("CURRENT_CATALOG")) {
            const bool catalog = keyword("CURRENT_CATALOG");
            if (!catalog && !keyword("CURRENT_DATABASE")) keyword("CURRENT_SCHEMA");
            take('(');
            result.name = catalog ? "current_catalog()" : "current_schema()";
            if (!take(')')) fail("current database, schema and catalog functions take no arguments");
            result.literal = std::make_shared<const BoundExpression>(BoundExpression{
                ExpressionKind::TextLiteral, {TypeKind::Varchar}, false, 0, 0, {},
                catalog ? std::string(session_catalog) : options_.current_namespace, 0, {}});
        } else if (function_ahead("CURRENT_TIMEZONE")) {
            keyword("CURRENT_TIMEZONE");
            take('(');
            if (!take(')')) {
                throw std::invalid_argument("42605: [WRONG_NUM_ARGS.WITHOUT_SUGGESTION] current_timezone takes no arguments");
            }
            result.name = "current_timezone()";
            result.literal = std::make_shared<const BoundExpression>(BoundExpression{
                ExpressionKind::TextLiteral, {TypeKind::Varchar}, false, 0, 0, {},
                options_.time_zone.value_or("UTC"), 0, {}});
        } else if (function_ahead("PI") || function_ahead("E")) {
            const bool pi = keyword("PI");
            if (!pi) keyword("E");
            take('(');
            if (!take(')')) fail("PI and E take no arguments");
            result.name = pi ? "pi()" : "e()";
            result.literal = std::make_shared<const BoundExpression>(BoundExpression{
                ExpressionKind::DoubleLiteral, {TypeKind::Double}, false, 0, 0, {},
                pi ? "3.141592653589793" : "2.718281828459045", 0, {}});
        } else if (function_ahead("ISNULL") || function_ahead("ISNOTNULL")) {
            const bool negated = keyword("ISNOTNULL");
            if (!negated) keyword("ISNULL");
            take('(');
            if (take(')')) fail("NULL predicate function requires exactly one argument");
            if (++case_depth_ > 24) fail("predicate function nesting limit exceeded");
            auto input = grouping_expression();
            --case_depth_;
            if (!take(')')) fail("NULL predicate function requires exactly one argument");
            result.name = std::string(negated ? "isnotnull(" : "isnull(") + input.name + ")";
            result.predicate = std::make_shared<const Predicate>(Predicate{
                IsTest{IsTest::Kind::Null, negated}, {{std::move(input), {}}}});
        } else if (function_ahead("EQUAL_NULL")) {
            keyword("EQUAL_NULL");
            take('(');
            auto left = projection(allow_aggregate, depth + 1);
            if (!take(',')) fail("EQUAL_NULL requires exactly two arguments");
            auto right = projection(allow_aggregate, depth + 1);
            if (!take(')')) fail("EQUAL_NULL requires exactly two arguments");
            result.name = "equal_null(" + left.name + ", " + right.name + ")";
            result.predicate = std::make_shared<const Predicate>(
                Predicate{Comparison{std::move(left), "<=>", std::move(right)}, {}});
        } else if (const auto function = arithmetic_function_ahead(); !function.first.empty()) {
            keyword(function.first);
            const auto arity_error = std::string(function.first) + " requires exactly two arguments";
            take('(');
            auto left = projection(allow_aggregate, depth + 1);
            if (!take(',')) throw std::invalid_argument(arity_error);
            auto right = projection(allow_aggregate, depth + 1);
            if (!take(')')) throw std::invalid_argument(arity_error);
            auto name = ascii_lower(std::string(function.first)) + "(" + left.name + ", " + right.name + ")";
            result = arithmetic_projection(function.second,
                                           std::move(left), std::move(right), std::move(name));
        } else if (function_ahead("COALESCE") || function_ahead("NVL") ||
                   function_ahead("IFNULL") || function_ahead("NULLIF")) {
            const char *name = keyword("COALESCE") ? "coalesce" :
                keyword("NVL") ? "nvl" : keyword("IFNULL") ? "ifnull" : "nullif";
            if (std::string_view(name) == "nullif") keyword("NULLIF");
            take('(');
            result.null_function = std::string_view(name) == "nullif" ? NullFunction::NullIf : NullFunction::Coalesce;
            result.name = std::string(name) + '(';
            do {
                if (!result.arguments.empty()) result.name += ", ";
                auto argument = projection(allow_aggregate, depth + 1);
                result.name += argument.name;
                result.arguments.push_back(std::move(argument));
            } while (take(','));
            if (!take(')')) fail("expected closing NULL function parenthesis");
            if (std::string_view(name) != "coalesce" && result.arguments.size() != 2) {
                fail("NVL, IFNULL and NULLIF require exactly two arguments");
            }
            result.name += ')';
        } else if (function_ahead("OVERLAY")) {
            keyword("OVERLAY");
            take('(');
            auto input = projection(allow_aggregate, depth + 1);
            const bool keyword_form = keyword("PLACING");
            if (!keyword_form && !take(',')) fail("expected PLACING or comma in OVERLAY");
            auto replacement = projection(allow_aggregate, depth + 1);
            if (keyword_form ? !keyword("FROM") : !take(',')) fail("expected OVERLAY position");
            auto position = projection(allow_aggregate, depth + 1);
            result.name = "overlay(" + input.name + ", " + replacement.name + ", " + position.name;
            result.arguments = {std::move(input), std::move(replacement), std::move(position)};
            if (keyword_form ? keyword("FOR") : take(',')) {
                auto length = projection(allow_aggregate, depth + 1);
                result.name += ", " + length.name;
                result.arguments.push_back(std::move(length));
            }
            if (!take(')')) fail("expected closing OVERLAY parenthesis");
            result.name += ')';
            result.scalar_function = "overlay";
        } else if (function_ahead("POSITION")) {
            result = locate_projection("POSITION", allow_aggregate, depth);
        } else if (function_ahead("LOCATE")) {
            result = locate_projection("LOCATE", allow_aggregate, depth);
        } else if (function_ahead("SUBSTRING")) {
            result = slice_string("SUBSTRING", allow_aggregate, depth);
        } else if (function_ahead("SUBSTR")) {
            result = slice_string("SUBSTR", allow_aggregate, depth);
        } else if (function_ahead("LEFT")) {
            result = slice_string("LEFT", allow_aggregate, depth);
        } else if (function_ahead("RIGHT")) {
            result = slice_string("RIGHT", allow_aggregate, depth);
        } else if (function_ahead("TRIM")) {
            result = trim_projection("TRIM", allow_aggregate, depth);
        } else if (function_ahead("BTRIM")) {
            result = trim_projection("BTRIM", allow_aggregate, depth);
        } else if (function_ahead("LTRIM")) {
            result = trim_projection("LTRIM", allow_aggregate, depth);
        } else if (function_ahead("RTRIM")) {
            result = trim_projection("RTRIM", allow_aggregate, depth);
        } else if (function_ahead("CONCAT") || function_ahead("CONCAT_WS")) {
            const bool separated = keyword("CONCAT_WS");
            if (!separated) keyword("CONCAT");
            take('(');
            result.name = separated ? "concat_ws(" : "concat(";
            result.scalar_function = separated ? "CONCAT_WS" : "CONCAT";
            result.binary_as_string = options_.concat_binary_as_string.value_or(false);
            if (!take(')')) {
                do {
                    if (result.arguments.size() == 128) fail("concatenation argument limit exceeded");
                    if (!result.arguments.empty()) result.name += ", ";
                    auto argument = projection(allow_aggregate, depth + 1);
                    result.name += argument.name;
                    result.arguments.push_back(std::move(argument));
                } while (take(','));
                if (!take(')')) fail("expected closing concatenation parenthesis");
            }
            if (separated && result.arguments.empty()) fail("CONCAT_WS requires a separator");
            result.name += ')';
        } else if (function_ahead("EXTRACT") || function_ahead("DATE_PART")) {
            const bool extract = keyword("EXTRACT");
            if (!extract) keyword("DATE_PART");
            take('(');
            std::string field;
            if (extract) {
                field = identifier();
                if (!keyword("FROM")) fail("expected FROM in EXTRACT");
            } else {
                auto argument = projection(false, depth + 1);
                if (argument.untyped_null || (argument.literal && argument.literal->kind == ExpressionKind::Null &&
                                             argument.literal->type.kind == TypeKind::Varchar)) {
                    result.scalar_function = "NULL_DATE_PART";
                } else {
                    if (!argument.literal || argument.literal->kind != ExpressionKind::TextLiteral) {
                        fail("DATE_PART field requires a string literal or NULL");
                    }
                    field = argument.literal->name;
                }
                if (!take(',')) fail("expected comma in DATE_PART");
            }
            if (result.scalar_function.empty()) result.scalar_function = extract_function(field);
            auto source = projection(allow_aggregate, depth + 1);
            if (!take(')')) fail("expected closing EXTRACT or DATE_PART parenthesis");
            result.name = extract ? "extract(" + field + " FROM " + source.name + ")" :
                "date_part(" + (result.scalar_function == "NULL_DATE_PART" ? "NULL" : field) + ", " + source.name + ")";
            result.arguments.push_back(std::move(source));
        } else if (function_ahead("TRY_TO_TIMESTAMP")) {
            keyword("TRY_TO_TIMESTAMP");
            take('(');
            auto input = projection(allow_aggregate, depth + 1);
            std::optional<Projection> format;
            if (take(',')) format = projection(allow_aggregate, depth + 1);
            if (!take(')')) fail("expected closing timestamp function parenthesis");
            result.name = "try_to_timestamp(" + input.name + (format ? ", " + format->name : "") + ')';
            const DataType type{options_.timestamp_ntz.value_or(false) ? TypeKind::Timestamp : TypeKind::TimestampTz};
            const bool null_format = format && (format->untyped_null ||
                (format->literal && format->literal->kind == ExpressionKind::Null));
            const auto pattern = format && format->literal && format->literal->kind == ExpressionKind::TextLiteral
                ? std::string_view(format->literal->name) : std::string_view{};
            if (format && !null_format && pattern != "yyyy-MM-dd" && pattern != "MM-dd") {
                fail("TRY_TO_TIMESTAMP currently supports only yyyy-MM-dd and MM-dd format literals");
            }
            if (input.untyped_null || (input.literal && (null_format || input.literal->kind == ExpressionKind::Null))) {
                result.literal = null_expression(type);
            } else if (input.literal && input.literal->kind == ExpressionKind::TextLiteral) {
                auto text = *input.literal;
                try {
                    if (pattern == "MM-dd") {
                        // Spark's date formatter defaults an omitted year to 1970.
                        text.name.insert(0, "1970-");
                    }
                    if (format) {
                        const std::string_view date = text.name;
                        const bool signed_year = !date.empty() && (date.front() == '-' || date.front() == '+');
                        const auto year_start = signed_year ? 1u : 0u;
                        const auto year_end = date.find('-', year_start);
                        if (year_end == std::string_view::npos || date.size() != year_end + 6 ||
                            date[year_end + 3] != '-' || year_end < year_start + 4 ||
                            (!signed_year && year_end != 4) ||
                            (date.front() == '+' && year_end == 5) ||
                            !std::all_of(date.begin() + year_start, date.begin() + year_end, digit) ||
                            (date.front() == '-' && std::all_of(date.begin() + 1, date.begin() + year_end,
                                [](char c) { return c == '0'; })) ||
                            !digit(date[year_end + 1]) || !digit(date[year_end + 2]) ||
                            !digit(date[year_end + 4]) || !digit(date[year_end + 5])) {
                            throw std::invalid_argument("invalid yyyy-MM-dd timestamp");
                        }
                    }
                    text.name = normalize_timestamp_with_offset(text.name, type.kind == TypeKind::TimestampTz);
                    result.literal = cast_expression(std::make_shared<const BoundExpression>(std::move(text)), type);
                } catch (const std::invalid_argument &) {
                    result.literal = null_expression(type);
                }
            } else if (!format && type.kind == TypeKind::TimestampTz && input.literal &&
                       input.literal->kind == ExpressionKind::Integer && signed_integer(input.literal->type.kind)) {
                constexpr int64_t micros_per_second = 1000000;
                const auto seconds = input.literal->integer;
                if (seconds < INT64_MIN / micros_per_second || seconds > INT64_MAX / micros_per_second) {
                    fail("TRY_TO_TIMESTAMP saturated integer seconds are not supported");
                }
                const auto epoch = static_cast<std::time_t>(seconds);
                std::tm utc{};
                if (!gmtime_r(&epoch, &utc)) fail("TRY_TO_TIMESTAMP integer seconds are out of range");
                const auto two_digits = [](int value) { return std::to_string(100 + value).substr(1); };
                const auto year = utc.tm_year + 1900;
                auto digits = std::to_string(std::abs(year));
                if (digits.size() < 4) digits.insert(0, 4 - digits.size(), '0');
                auto text = (year < 0 ? "-" : "") + digits + "-" +
                    two_digits(utc.tm_mon + 1) + "-" + two_digits(utc.tm_mday) + " " +
                    two_digits(utc.tm_hour) + ":" + two_digits(utc.tm_min) + ":" + two_digits(utc.tm_sec) + "+00:00";
                result.literal = cast_expression(std::make_shared<const BoundExpression>(BoundExpression{
                    ExpressionKind::TextLiteral, {TypeKind::Varchar}, false, 0, 0, {}, std::move(text), 0, {}}), type);
            } else {
                fail("TRY_TO_TIMESTAMP currently requires a STRING literal or integer seconds for LTZ");
            }
        } else if (function_ahead("TO_TIMESTAMP") || function_ahead("TO_TIMESTAMP_NTZ") ||
                   function_ahead("TO_TIMESTAMP_LTZ")) {
            const bool ntz = keyword("TO_TIMESTAMP_NTZ");
            const bool ltz = !ntz && keyword("TO_TIMESTAMP_LTZ");
            if (!ntz && !ltz) keyword("TO_TIMESTAMP");
            take('(');
            auto input = projection(allow_aggregate, depth + 1);
            if (take(',')) fail("timestamp format argument is not supported");
            if (!take(')')) fail("expected closing timestamp function parenthesis");
            const auto name = ntz ? "to_timestamp_ntz" : ltz ? "to_timestamp_ltz" : "to_timestamp";
            auto label = name + std::string("(") + input.name + ')';
            const bool local = ntz || (!ltz && options_.timestamp_ntz.value_or(false));
            result = cast_projection(std::move(input), {local ? TypeKind::Timestamp : TypeKind::TimestampTz});
            result.name = std::move(label);
        } else if (const auto name = scalar_function_ahead(); !name.empty()) {
            keyword(name);
            take('(');
            result.name = ascii_lower(std::string(name)) + '(';
            const bool date_shift = date_shift_function(name);
            const bool date_diff = date_diff_function(name);
            const bool binary_conversion = name == "TO_BINARY" || name == "TRY_TO_BINARY";
            const bool logarithm = name == "LOG";
            const bool power = name == "POW" || name == "POWER";
            const bool directed_round = name == "FLOOR" || name == "CEIL" || name == "CEILING";
            const bool pad = name == "LPAD" || name == "RPAD";
            const bool string_match = string_match_function(name);
            const bool like = name == "LIKE" || name == "ILIKE";
            result.case_insensitive_like = name == "ILIKE";
            const size_t maximum = name == "DECODE" ? 129 :
                name == "REPLACE" || like || name == "MAKE_DATE" || pad ? 3 :
                (name == "INSTR" || name == "REPEAT" || name == "FIND_IN_SET" || name == "ENCODE" || name == "NANVL" ||
                 name == "TRUNC" || name == "ADD_MONTHS" || date_shift || date_diff ||
                 string_match || logarithm || power || directed_round || binary_conversion) ? 2 : 1;
            const auto wrong_binary_arity = [&] {
                return std::invalid_argument("42605: [WRONG_NUM_ARGS.WITHOUT_SUGGESTION] " +
                    ascii_lower(std::string(name)) + " requires one or two arguments");
            };
            if (binary_conversion && take(')')) throw wrong_binary_arity();
            do {
                if (result.arguments.size() == maximum) {
                    if (binary_conversion) throw wrong_binary_arity();
                    if (directed_round) {
                        throw std::invalid_argument("42605: [WRONG_NUM_ARGS.WITHOUT_SUGGESTION] " +
                            ascii_lower(std::string(name)) + " accepts at most two arguments");
                    }
                    fail("too many arguments to scalar function");
                }
                if (!result.arguments.empty()) result.name += ", ";
                auto argument = projection(allow_aggregate, depth + 1);
                result.name += argument.name;
                result.arguments.push_back(std::move(argument));
            } while (take(','));
            if (!take(')')) fail("expected closing scalar function parenthesis");
            if (maximum > 1 && !logarithm && !directed_round && !binary_conversion && result.arguments.size() < 2) {
                fail("scalar function requires at least two arguments");
            }
            if (like && result.arguments.size() == 3 &&
                !prepare_like_escape(result.arguments[1], result.arguments[2])) {
                result.arguments.pop_back();
            }
            result.name += ')';
            const auto field = temporal_field(name);
            result.scalar_function = date_shift || date_diff || string_match || !field.empty() ? name : name == "OCTET_LENGTH" ? "octet_length" :
                name == "BIT_LENGTH" ? "bit_length" : name == "INSTR" ? "strpos" :
                name == "REPLACE" ? "replace" : like ? "like" : "length";
            if (pad) {
                result.scalar_function = name == "LPAD" ? "lpad" : "rpad";
                result.binary_as_string = options_.legacy_pad_binary_as_string.value_or(false);
            }
            if (name == "REPEAT") result.scalar_function = "repeat";
            if (name == "SPACE") result.scalar_function = "space";
            if (name == "ASCII") result.scalar_function = "ascii";
            if (name == "TYPEOF") result.scalar_function = "typeof";
            if (name == "NULLIFZERO") result.scalar_function = "nullifzero";
            if (name == "ISNAN") result.scalar_function = "isnan";
            if (name == "NANVL") result.scalar_function = "nanvl";
            if (name == "ZEROIFNULL") result.scalar_function = "zeroifnull";
            if (name == "ABS") result.scalar_function = "abs";
            if (name == "POSITIVE") result.scalar_function = "positive";
            if (name == "NEGATIVE") result.scalar_function = "negative";
            if (name == "FLOOR") result.scalar_function = "floor";
            if (name == "CEIL" || name == "CEILING") result.scalar_function = "ceil";
            if (name == "SIGN" || name == "SIGNUM") result.scalar_function = "sign";
            if (name == "SQRT") result.scalar_function = "sqrt";
            if (name == "CBRT") result.scalar_function = "cbrt";
            if (name == "DEGREES" || name == "RADIANS") result.scalar_function = name;
            if (name == "RINT") result.scalar_function = "RINT";
            if (name == "FACTORIAL") result.scalar_function = "FACTORIAL";
            if (name == "EXP") result.scalar_function = "exp";
            if (name == "LN" || (logarithm && result.arguments.size() == 1)) result.scalar_function = "ln";
            if (logarithm && result.arguments.size() == 2) result.scalar_function = "log_with_base";
            if (name == "LOG10") result.scalar_function = "log10";
            if (name == "LOG2") {
                Projection base;
                base.literal = integer_literal(2, 0);
                result.arguments.insert(result.arguments.begin(), std::move(base));
                result.scalar_function = "log_with_base";
            }
            if (power) result.scalar_function = "pow";
            if (name == "CHR" || name == "CHAR") result.scalar_function = "chr";
            if (name == "HEX") result.scalar_function = "hex";
            if (name == "ENCODE") result.scalar_function = "encode";
            if (binary_conversion) result.scalar_function = name == "TO_BINARY" ? "to_binary" : "try_to_binary";
            if (name == "DECODE") result.scalar_function = "decode";
            if (name == "DECODE" && result.arguments.size() > 2) {
                auto conditional = std::make_shared<CaseExpression>();
                conditional->null_safe_match = true;
                auto &args = result.arguments;
                conditional->operand = std::move(args.front());
                size_t index = 1;
                for (; index + 1 < args.size(); index += 2) {
                    conditional->branches.push_back({std::move(args[index]), std::move(args[index + 1])});
                }
                if (index < args.size()) conditional->fallback = std::move(args[index]);
                result.arguments.clear();
                result.scalar_function = {};
                result.conditional = std::move(conditional);
            }
            if (name == "LOWER" || name == "LCASE") result.scalar_function = "LOWER";
            if (name == "UPPER" || name == "UCASE") result.scalar_function = "UPPER";
            if (name == "REVERSE") result.scalar_function = "reverse_codepoints";
            if (name == "LAST_DAY") result.scalar_function = "last_day";
            if (name == "UNIX_DATE") result.scalar_function = "UNIX_DATE";
            if (name == "DATE_FROM_UNIX_DATE") result.scalar_function = "DATE_FROM_UNIX_DATE";
            if (name == "TO_DATE") result.scalar_function = "to_date";
            if (name == "TRUNC") {
                if (result.arguments.size() != 2) fail("TRUNC requires two arguments");
                result.scalar_function = "TRUNC_DATE";
            }
            if (name == "ADD_MONTHS") {
                if (result.arguments.size() != 2) fail("ADD_MONTHS requires two arguments");
                result.scalar_function = "ADD_MONTHS";
            }
            if (name == "MAKE_DATE") {
                if (result.arguments.size() != 3) fail("MAKE_DATE requires three arguments");
                result.scalar_function = "make_date";
            }
            if (name == "BIN") result.scalar_function = "bin";
            if (name == "UNHEX") result.scalar_function = "unhex";
            if (name == "FIND_IN_SET") result.scalar_function = "find_in_set";
            if (name == "BASE64") {
                result.scalar_function = options_.chunk_base64_string.value_or(true)
                    ? "base64_chunked" : "base64";
            }
        } else if (const auto alias = cast_alias_ahead(); alias) {
            keyword(alias->first);
            take('(');
            const auto wrong_arity = [&] {
                return std::invalid_argument("42605: [WRONG_NUM_ARGS.WITHOUT_SUGGESTION] " +
                    ascii_lower(std::string(alias->first)) + " requires one argument");
            };
            if (take(')')) throw wrong_arity();
            auto input = projection(allow_aggregate, depth + 1);
            if (take(',')) throw wrong_arity();
            if (!take(')')) fail("expected closing type function parenthesis");
            result = cast_projection(std::move(input), alias->second);
        } else if (function_ahead("CAST") || function_ahead("TRY_CAST")) {
            const bool try_cast = keyword("TRY_CAST");
            if (!try_cast) keyword("CAST");
            take('(');
            auto input = projection(allow_aggregate, depth + 1);
            if (!keyword("AS")) fail("expected AS in CAST");
            const auto target = cast_type();
            if (!take(')')) fail("expected closing CAST parenthesis");
            result = cast_projection(std::move(input), target, try_cast);
        } else if (allow_aggregate && exists_ahead()) {
            keyword("EXISTS");
            result.subquery = expression_subquery(NativeQuerySubqueryKind::Exists);
            result.name = "exists";
        } else if (allow_aggregate && scalar_subquery_ahead()) {
            result.subquery = expression_subquery(NativeQuerySubqueryKind::Scalar);
            result.name = "scalarsubquery()";
        } else if (function_ahead("CURRENT_TIMESTAMP") || function_ahead("NOW") ||
                   function_ahead("CURRENT_DATE") || function_ahead("CURDATE") || function_ahead("LOCALTIMESTAMP")) {
            const bool curdate = keyword("CURDATE");
            const bool date = curdate || keyword("CURRENT_DATE");
            const bool local = !date && keyword("LOCALTIMESTAMP");
            const bool now = !date && !local && keyword("NOW");
            if (!date && !local && !now) keyword("CURRENT_TIMESTAMP");
            take('(');
            if (!take(')')) fail("current time functions take no arguments");
            result.scalar_function = date ? "current_date" : local ? "localtimestamp" : "current_timestamp";
            result.name = std::string(now ? "now" : curdate ? "curdate" : result.scalar_function) + "()";
        } else if (function_ahead("STRUCT")) {
            keyword("STRUCT");
            take('(');
            result.name = "struct(";
            result.scalar_function = "row_constructor";
            if (!take(')')) {
                do {
                    auto star = star_projection_ahead();
                    auto field = star ? std::move(*star) : projection(allow_aggregate, depth + 1);
                    if (keyword("AS")) field.alias = identifier();
                    if (!result.arguments.empty()) result.name += ", ";
                    result.name += field.star_qualifier ?
                        (field.star_qualifier->empty() ? "*" : *field.star_qualifier + ".*") : field.name;
                    result.arguments.push_back(std::move(field));
                } while (take(','));
                if (!take(')')) fail("expected closing STRUCT parenthesis");
            }
            result.name += ')';
        } else if (take('(')) {
            result = projection(allow_aggregate, depth + 1);
            if (take(',')) {
                Projection row;
                row.name = "(" + result.name;
                row.scalar_function = "row_constructor";
                row.arguments.push_back(std::move(result));
                do {
                    auto field = projection(allow_aggregate, depth + 1);
                    row.name += ", " + field.name;
                    row.arguments.push_back(std::move(field));
                } while (take(','));
                row.name += ')';
                result = std::move(row);
            }
            if (!take(')')) fail("expected closing expression parenthesis");
        } else if (keyword("NULL")) {
            result.name = "NULL";
            result.untyped_null = true;
        } else if (typed_literal_ahead("X")) {
            result = binary_literal();
        } else if (typed_literal_ahead("DATE")) {
            result = temporal_literal("DATE");
        } else if (typed_literal_ahead("TIMESTAMP_NTZ")) {
            result = temporal_literal("TIMESTAMP_NTZ");
        } else if (typed_literal_ahead("TIMESTAMP_LTZ")) {
            result = temporal_literal("TIMESTAMP_LTZ");
        } else if (typed_literal_ahead("TIMESTAMP")) {
            result = temporal_literal("TIMESTAMP");
        } else if (numeric_ahead()) {
            result.literal = numeric_literal(result.name);
        } else if (string_ahead()) {
            std::string value;
            do {
                value += string_token();
                space();
            } while (string_ahead());
            if (value.find('\0') != std::string::npos) fail("NUL in string literal is not supported");
            result.name = value.empty() ? "''" : value;
            result.literal = std::make_shared<const BoundExpression>(BoundExpression{
                ExpressionKind::TextLiteral, {TypeKind::Varchar}, false, 0, 0, {}, std::move(value), 0, {}});
        } else if (ahead("TRUE") || ahead("FALSE")) {
            const bool value = keyword("TRUE");
            if (!value) keyword("FALSE");
            result.name = value ? "true" : "false";
            result.literal = std::make_shared<const BoundExpression>(BoundExpression{
                ExpressionKind::BooleanLiteral, {TypeKind::Boolean}, false, 0, 0, {}, {}, value, {}});
        } else {
            const auto start = sql_;
            if (allow_aggregate && function_ahead("COUNT_IF")) {
                keyword("COUNT_IF");
                take('(');
                result.distinct = keyword("DISTINCT");
                result.arguments.push_back(grouping_expression());
                if (!take(')')) fail("COUNT_IF requires exactly one argument");
                result.aggregate = Aggregate::CountIf;
            } else if (allow_aggregate && keyword("COUNT") && take('(')) {
                if (take(')')) {
                    if (!options_.allow_parameterless_count.value_or(false)) {
                        fail("42605: [WRONG_NUM_ARGS.WITH_SUGGESTION] COUNT requires at least one argument. "
                            "To allow COUNT(), set spark.sql.legacy.allowParameterlessCount=true.");
                    }
                    // Spark's default NullPropagation rewrites an empty COUNT
                    // argument list to zero. COUNT(NULL) retains the group and
                    // also produces zero for an empty input or window frame.
                    result.name = "count()";
                    result.aggregate = Aggregate::Count;
                    auto &argument = result.arguments.emplace_back();
                    argument.name = "NULL";
                    argument.untyped_null = true;
                } else {
                    result.distinct = keyword("DISTINCT");
                    do {
                        auto star = star_projection_ahead();
                        result.arguments.push_back(star ? std::move(*star) : projection(false));
                    } while (take(','));
                    const auto &first = result.arguments.front();
                    if (!result.distinct && result.arguments.size() == 1 && first.star_qualifier &&
                            first.star_qualifier->empty() && first.star_exclusions.empty()) {
                        result.name = "count(*)";
                        result.aggregate = Aggregate::CountStar;
                        result.arguments.clear();
                    } else {
                        result.aggregate = Aggregate::Count;
                    }
                    if (!take(')')) fail("expected closing COUNT parenthesis");
                }
            } else {
                sql_ = start;
                for (const auto &aggregate : named_aggregates) {
                    sql_ = start;
                    if (!allow_aggregate || !keyword(aggregate.keyword) || !take('(')) continue;
                    result.distinct = keyword("DISTINCT");
                    const bool first_last = aggregate.kind == Aggregate::First || aggregate.kind == Aggregate::Last;
                    if (aggregate.kind == Aggregate::BoolAnd || aggregate.kind == Aggregate::BoolOr ||
                        statistical_aggregate(aggregate.kind) || first_last) {
                        result.name = ascii_lower(std::string(aggregate.keyword));
                        result.arguments.push_back(grouping_expression());
                        if (paired_statistic(aggregate.kind)) {
                            if (!take(',')) fail("expected second statistical aggregate argument");
                            result.arguments.push_back(grouping_expression());
                        }
                    } else {
                        result.arguments.push_back(projection(false));
                    }
                    const auto set_null_policy = [&](bool ignore) {
                        if (!keyword("NULLS")) fail("expected NULLS after null policy");
                        Projection policy;
                        policy.name = ignore ? "true" : "false";
                        policy.literal = std::make_shared<const BoundExpression>(BoundExpression{
                            ExpressionKind::BooleanLiteral, {TypeKind::Boolean}, false, 0, 0, {}, {}, ignore, {}});
                        if (result.arguments.size() == 2) result.arguments.back() = std::move(policy);
                        else result.arguments.push_back(std::move(policy));
                    };
                    if (first_last && take(',')) {
                        auto policy = projection(false);
                        if (!policy.literal || policy.literal->kind != ExpressionKind::BooleanLiteral) {
                            fail("first/last null policy must be a BOOLEAN literal");
                        }
                        result.arguments.push_back(std::move(policy));
                    } else if ((aggregate.keyword == "FIRST" || aggregate.keyword == "LAST" ||
                                aggregate.keyword == "ANY_VALUE") && keyword("IGNORE")) {
                        set_null_policy(true);
                    }
                    if (!take(')')) fail("expected closing aggregate parenthesis");
                    if (first_last) {
                        const bool ignore = keyword("IGNORE");
                        if (ignore || keyword("RESPECT")) set_null_policy(ignore);
                    }
                    result.aggregate = aggregate.kind;
                    break;
                }
                if (!result.aggregate) {
                    sql_ = start;
                    auto column = column_ref();
                    result.name = std::move(column.name);
                    result.qualifier = std::move(column.qualifier);
                }
            }
            if (result.aggregate && keyword("FILTER")) {
                if (++aggregate_filter_depth_ > 24) fail("aggregate FILTER nesting limit exceeded");
                if (!take('(') || !keyword("WHERE")) fail("expected FILTER (WHERE predicate)");
                result.aggregate_filter = std::make_shared<const Predicate>(disjunction(0));
                if (!take(')')) fail("expected closing aggregate FILTER parenthesis");
                --aggregate_filter_depth_;
                result.name = std::string(start.substr(0, start.size() - sql_.size()));
            }
            if (result.aggregate && keyword("OVER")) {
                if (result.aggregate_filter) fail("aggregate window functions do not support FILTER");
                if (result.distinct) fail("aggregate window functions do not support DISTINCT");
                result.aggregate_window = window_reference();
                result.name = std::string(start.substr(0, start.size() - sql_.size()));
            }
        }
        return result;
    }

    std::optional<std::pair<std::string_view, DataType>> cast_alias_ahead() {
        static const std::pair<std::string_view, DataType> aliases[] = {
            {"BOOLEAN", {TypeKind::Boolean}}, {"TINYINT", {TypeKind::TinyInt}},
            {"SMALLINT", {TypeKind::SmallInt}}, {"INT", {TypeKind::Integer}},
            {"BIGINT", {TypeKind::BigInt}}, {"FLOAT", {TypeKind::Float}},
            {"DOUBLE", {TypeKind::Double}}, {"DECIMAL", {TypeKind::Decimal, 10, 0}},
            {"DATE", {TypeKind::Date}}, {"TIMESTAMP", {TypeKind::TimestampTz}},
            {"BINARY", {TypeKind::Blob}},
            {"STRING", {TypeKind::Varchar}},
        };
        for (const auto &alias : aliases) {
            if (function_ahead(alias.first)) return alias;
        }
        return {};
    }

    std::string_view scalar_function_ahead() {
        for (const auto name : {"LENGTH", "LEN", "CHAR_LENGTH", "CHARACTER_LENGTH", "OCTET_LENGTH", "BIT_LENGTH",
                                "INSTR", "REPLACE", "YEAR", "QUARTER", "MONTH", "DAY", "DAYOFMONTH", "DAYOFYEAR",
                                "DAYOFWEEK", "WEEKDAY", "WEEKOFYEAR", "MONTHNAME", "DAYNAME", "HOUR", "MINUTE", "SECOND",
                                "DATE_ADD", "DATEADD", "DATE_SUB", "ADD_MONTHS", "DATEDIFF", "DATE_DIFF", "UNIX_DATE",
                                "DATE_FROM_UNIX_DATE", "LIKE", "ILIKE",
                                "LPAD", "RPAD", "REPEAT", "SPACE", "ASCII", "ABS", "SIGN", "SIGNUM", "SQRT", "CBRT",
                                "DEGREES", "RADIANS", "RINT", "FACTORIAL", "POSITIVE", "NEGATIVE",
                                "EXP", "LN", "LOG", "LOG2", "LOG10", "POW", "POWER", "FLOOR", "CEIL", "CEILING",
                                "CHR", "CHAR", "HEX", "BIN", "UNHEX", "BASE64", "TO_BINARY", "TRY_TO_BINARY", "TYPEOF", "ENCODE", "DECODE", "NULLIFZERO", "ZEROIFNULL", "ISNAN", "NANVL",
                                "STARTSWITH", "ENDSWITH", "CONTAINS", "FIND_IN_SET",
                                "LOWER", "LCASE", "UPPER", "UCASE", "REVERSE", "LAST_DAY", "TO_DATE", "MAKE_DATE", "TRUNC"}) {
            if (function_ahead(name)) return name;
        }
        return {};
    }

    std::pair<std::string_view, Arithmetic> arithmetic_function_ahead() {
        constexpr std::pair<std::string_view, Arithmetic> functions[] = {
            {"MOD", Arithmetic::Remainder}, {"PMOD", Arithmetic::PositiveModulo}, {"TRY_ADD", Arithmetic::TryAdd},
            {"TRY_SUBTRACT", Arithmetic::TrySubtract}, {"TRY_MULTIPLY", Arithmetic::TryMultiply},
            {"TRY_DIVIDE", Arithmetic::TryDivide}, {"TRY_MOD", Arithmetic::TryRemainder},
        };
        for (const auto &function : functions) {
            if (function_ahead(function.first)) return function;
        }
        return {};
    }

    Order order() {
        std::variant<Column, int32_t, Projection, std::monostate> output = std::monostate{};
        auto key = grouping_expression();
        if (key.literal && key.literal->kind == ExpressionKind::Integer && key.literal->type.kind == TypeKind::Integer) {
            if (options_.order_by_ordinal.value_or(true)) {
                output = static_cast<int32_t>(key.literal->integer);
            }
        } else if (plain_group_column(key)) {
            output = Column{std::move(key.name), std::move(key.qualifier)};
        } else {
            output = std::move(key);
        }
        const auto [descending, nulls_first] = sort_direction();
        return {std::move(output), descending, nulls_first};
    }

    std::pair<bool, bool> sort_direction() {
        const bool descending = keyword("DESC");
        if (!descending) keyword("ASC");
        bool nulls_first = !descending;
        if (keyword("NULLS")) {
            nulls_first = keyword("FIRST");
            if (!nulls_first && !keyword("LAST")) fail("expected FIRST or LAST after NULLS");
        }
        return {descending, nulls_first};
    }

    std::optional<NativeJoinKind> join_kind() {
        if (keyword("JOIN")) return NativeJoinKind::Inner;
        NativeJoinKind kind;
        if (keyword("INNER")) kind = NativeJoinKind::Inner;
        else if (keyword("LEFT")) kind = NativeJoinKind::Left;
        else if (keyword("RIGHT")) kind = NativeJoinKind::Right;
        else if (keyword("FULL")) kind = NativeJoinKind::Full;
        else return {};
        if (kind != NativeJoinKind::Inner) keyword("OUTER");
        if (!keyword("JOIN")) fail("expected JOIN");
        return kind;
    }

    bool ahead(std::string_view word) {
        const auto start = sql_;
        const bool found = keyword(word);
        sql_ = start;
        return found;
    }

    Column column_ref() {
        if (function_ahead("IDENTIFIER")) {
            const auto text = identifier_clause();
            Parser name(text, options_);
            auto column = name.static_column_ref();
            name.space();
            if (!name.sql_.empty()) fail("invalid column name in IDENTIFIER");
            return column;
        }
        return static_column_ref();
    }

    Column static_column_ref() {
        auto first = identifier();
        if (!take('.')) return {std::move(first), {}};
        return {identifier(), std::move(first)};
    }

    Relation named_relation(std::string source = {}) {
        Relation result;
        result.source = source.empty() ? source_name() : std::move(source);
        const auto last_dot = result.source.rfind('.');
        result.alias = last_dot == std::string::npos ? result.source : result.source.substr(last_dot + 1);
        if (last_dot == std::string::npos) {
            const auto key = ascii_lower(result.source);
            const auto found = std::find_if(ctes_.rbegin(), ctes_.rend(), [&](const auto &entry) {
                return entry.first == key;
            });
            if (found != ctes_.rend()) {
                result.query = found->second;
            } else if (visible_views_ && visible_views_->count(key) && !views_->count(key)) {
                fail("referenced temporary view no longer exists");
            } else if (views_ && (!visible_views_ || visible_views_->count(key))) {
                const auto view = views_->find(key);
                if (view != views_->end()) {
                    if (std::find(active_views_.begin(), active_views_.end(), key) != active_views_.end()) {
                        fail("cyclic temporary view reference");
                    }
                    auto view_options = view->second.options;
                    Parser nested(view->second.sql, view_options, views_);
                    nested.active_views_ = active_views_;
                    nested.active_views_.push_back(key);
                    nested.visible_views_ = &view->second.dependencies;
                    nested.terms_ = std::move(terms_);
                    result.query = nested.query(query_depth_ + 1);
                    nested.space();
                    if (!nested.sql_.empty()) fail("invalid temporary view query");
                    terms_ = std::move(nested.terms_);
                    result.query = alias_columns(result.query, view->second.columns);
                    referenced_views_.insert(key);
                }
            }
            if (result.query) result.source.clear();
        }
        if (!result.query) result.source = qualify_source(std::move(result.source));
        return result;
    }

    bool insert_clause_ahead() {
        const auto start = sql_;
        const bool found = keyword("INSERT") && (ahead("INTO") || ahead("OVERWRITE"));
        sql_ = start;
        return found;
    }

    bool relation_alias_ahead() {
        space();
        const bool start = identifier_ahead();
        return start && !ahead("SELECT") && !ahead("JOIN") && !ahead("INNER") && !ahead("ON") && !ahead("USING") &&
            !ahead("WHERE") && !ahead("HAVING") && !ahead("GROUP") && !ahead("ORDER") && !ahead("WINDOW") &&
            !ahead("LIMIT") && !ahead("OFFSET") && !ahead("LEFT") && !ahead("RIGHT") &&
            !ahead("FULL") && !ahead("CROSS") && !ahead("NATURAL") && !ahead("UNION") &&
            !ahead("INTERSECT") && !ahead("EXCEPT") && !ahead("MINUS") && !insert_clause_ahead();
    }

    bool projection_alias_ahead() {
        return relation_alias_ahead() && !ahead("FROM") && !ahead("WITH") &&
            !ahead("QUALIFY") && !ahead("SORT") &&
            !ahead("DISTRIBUTE") && !ahead("CLUSTER");
    }

    uint32_t range() {
        take('(');
        std::vector<int64_t> arguments;
        do {
            if (arguments.size() == 4) fail("RANGE accepts at most four arguments");
            const auto value = projection(false).literal;
            if (!value || !signed_integer(value->type.kind)) fail("RANGE requires constant integer arguments");
            if (arguments.size() == 3 && value->type.kind != TypeKind::Integer) {
                fail("RANGE partition count must be INT");
            }
            arguments.push_back(fold_slice_integer(value, "invalid RANGE argument"));
        } while (take(','));
        if (!take(')')) fail("expected closing RANGE parenthesis");
        const auto start = arguments.size() == 1 ? 0 : arguments[0];
        const auto end = arguments.size() == 1 ? arguments[0] : arguments[1];
        const auto step = arguments.size() >= 3 ? arguments[2] : 1;
        if (!step) fail("RANGE step cannot be zero");
        if (arguments.size() == 4 && arguments[3] <= 0) fail("RANGE partition count must be positive");
        const bool empty = step > 0 ? start >= end : start <= end;
        // The native series uses an inclusive bound. Excluding the terminal
        // value is safe after the empty-domain check, even at BIGINT extrema.
        QueryTerm term;
        term.generator = NativeQueryGenerator{{TypeKind::BigInt}, integer_literal(empty ? 1 : start, 'L'),
            integer_literal(empty ? 0 : step > 0 ? end - 1 : end + 1, 'L'),
            integer_literal(empty ? 1 : step, 'L')};
        return append(std::move(term));
    }

    Relation relation(unsigned depth) {
        Relation result;
        bool joined_relation = false;
        if (take('(')) {
            space();
            if (query_start_ahead() || (!sql_.empty() && sql_.front() == '(')) {
                result.query = query(depth + 1, false);
                result.alias = "__auto_generated_subquery_name_" + std::to_string(result.query);
            } else {
                if (depth + 1 >= 24) fail("relation nesting limit exceeded");
                Select grouped;
                from_clause(grouped, depth + 1, false);
                if (grouped.joins.empty()) {
                    result = std::move(*grouped.from);
                } else {
                    joined_relation = true;
                    grouped.projections.emplace_back().star_qualifier = "";
                    result.query = append({NativeQueryKind::Select, 0, 0, std::move(grouped)});
                    result.alias = "__auto_generated_subquery_name_" + std::to_string(result.query);
                }
            }
            if (!take(')')) fail("expected closing relation parenthesis");
        } else if (keyword("VALUES")) {
            result.query = values();
            result.alias = "__auto_generated_subquery_name_" + std::to_string(result.query);
        } else if (function_ahead("RANGE")) {
            keyword("RANGE");
            result.query = range();
            result.alias = "range";
        } else {
            result = named_relation();
        }
        if (function_ahead("TABLESAMPLE")) {
            keyword("TABLESAMPLE");
            take('(');
            const auto rows = disjunction(0);
            if (!keyword("ROWS") || !take(')')) fail("TABLESAMPLE requires a row count followed by ROWS");
            const auto count = evaluate_slice_expression(rows, "LIMIT");
            if (keyword("REPEATABLE")) {
                if (!take('(')) fail("expected opening REPEATABLE parenthesis");
                space();
                if (sql_.empty() || !digit(sql_.front())) fail("REPEATABLE requires a nonnegative integer seed");
                (void)integer();
                if (!take(')')) fail("expected closing REPEATABLE parenthesis");
            }
            auto alias = result.alias;
            Select sample;
            sample.from = std::move(result);
            sample.projections.emplace_back().star_qualifier = "";
            sample.limit = count;
            result = Relation{{}, std::move(alias), append({NativeQueryKind::Select, 0, 0, std::move(sample)})};
        }
        if (keyword("AS") || relation_alias_ahead()) {
            result.alias = identifier();
            auto columns = column_aliases();
            if (!columns.empty() && !result.query) {
                Select select_source;
                select_source.from = result;
                select_source.projections.emplace_back().star_qualifier = "";
                result.query = append({NativeQueryKind::Select, 0, 0, std::move(select_source)});
                result.source.clear();
            }
            result.query = alias_columns(result.query, std::move(columns));
        } else if (joined_relation) {
            fail("parenthesized JOIN requires a relation alias");
        }
        return result;
    }

    static std::string namespace_name(std::string name) {
        const auto prefix = std::string(session_catalog) + ".";
        if (name.compare(0, prefix.size(), prefix) == 0) name.erase(0, prefix.size());
        return name;
    }

    std::string qualify_source(std::string name) const {
        const auto separator = name.find('.');
        if (separator != std::string::npos && name.find('.', separator + 1) != std::string::npos) {
            return namespace_name(std::move(name));
        }
        if (options_.current_namespace != default_namespace && name.find('.') == std::string::npos) {
            return options_.current_namespace + "." + name;
        }
        return name;
    }

    std::string source_name() {
        if (function_ahead("IDENTIFIER")) {
            const auto text = identifier_clause();
            Parser name(text, options_);
            auto source = name.static_source_name();
            name.space();
            if (!name.sql_.empty()) fail("invalid source name in IDENTIFIER");
            return source;
        }
        return static_source_name();
    }

    std::string static_source_name() {
        auto name = source_part();
        while (take('.')) name += "." + source_part();
        return name;
    }

    std::string identifier_clause() {
        keyword("IDENTIFIER");
        take('(');
        if (++identifier_clause_depth_ >= 24) fail("IDENTIFIER nesting limit exceeded");
        auto expression = projection(false);
        --identifier_clause_depth_;
        if (!take(')')) fail("expected closing IDENTIFIER parenthesis");
        std::string result;
        const auto collect = [&](auto &&self, const Projection &part) -> void {
            if (part.literal && part.literal->kind == ExpressionKind::TextLiteral) {
                result += part.literal->name;
            } else if (part.scalar_function == "CONCAT") {
                for (const auto &argument : part.arguments) self(self, argument);
            } else {
                fail("IDENTIFIER requires a constant STRING");
            }
        };
        collect(collect, expression);
        return result;
    }

    std::string source_part() {
        auto part = identifier();
        if (part.find('.') != std::string::npos) fail("dots inside source name components are unsupported");
        return part;
    }

    int64_t integer() {
        space();
        if (sql_.empty()) fail("expected integer literal");
        int64_t value = 0;
        auto parsed = std::from_chars(sql_.data(), sql_.data() + sql_.size(), value);
        if (parsed.ec != std::errc{}) fail("expected signed 64-bit integer literal");
        sql_.remove_prefix(static_cast<size_t>(parsed.ptr - sql_.data()));
        return value;
    }

    bool number_ahead() {
        space();
        return !sql_.empty() && (digit(sql_.front()) || sql_.front() == '-');
    }

    uint32_t ordinal(const char *message) {
        const auto index = slice_count(message);
        if (!index) fail(message);
        return static_cast<uint32_t>(index);
    }

    uint64_t slice_count(const char *message) {
        const auto value = integer();
        if (value < 0 || value > std::numeric_limits<int32_t>::max()) fail(message);
        return static_cast<uint64_t>(value);
    }

    uint64_t slice_expression(const char *clause) {
        return evaluate_slice_expression(disjunction(0), clause);
    }

    uint64_t evaluate_slice_expression(const Predicate &expression, const char *clause) {
        const std::string message = std::string("invalid ") + clause;
        const auto invalid = [&](const char *reason) {
            throw std::invalid_argument(std::string("42K0E: [INVALID_LIMIT_LIKE_EXPRESSION.") + reason + "] " + message);
        };
        const auto *operand = std::get_if<Projection>(&expression.value);
        if (!operand) {
            if (const auto *comparison = std::get_if<Comparison>(&expression.value)) {
                const auto constant = [](const Projection &value) { return value.literal || value.untyped_null; };
                if (constant(comparison->left) && constant(comparison->right)) invalid("DATA_TYPE");
                if (plain_group_column(comparison->left) || plain_group_column(comparison->right)) {
                    invalid("IS_UNFOLDABLE");
                }
            }
            fail(message.c_str());
        }
        if (operand->untyped_null) invalid("DATA_TYPE");
        const auto &value = operand->literal;
        if (!value) {
            if (plain_group_column(*operand)) invalid("IS_UNFOLDABLE");
            fail(message.c_str());
        }
        if (value->type.kind != TypeKind::Integer) invalid("DATA_TYPE");
        if (value->kind == ExpressionKind::Null) invalid("IS_NULL");
        const auto count = fold_slice_integer(value, message.c_str());
        if (count < 0) invalid("IS_NEGATIVE");
        return static_cast<uint64_t>(count);
    }

    std::string comparison() {
        space();
        constexpr std::pair<std::string_view, std::string_view> operators[] = {
            {"<=>", "<=>"},
            {"<=", "<="}, {">=", ">="}, {"<>", "<>"}, {"!=", "<>"},
            {"==", "="}, {"!>", "<="}, {"!<", ">="},
            {"=", "="}, {"<", "<"}, {">", ">"},
        };
        for (const auto &[token, canonical] : operators) {
            if (sql_.substr(0, token.size()) == token) {
                sql_.remove_prefix(token.size());
                return std::string(canonical);
            }
        }
        return {};
    }

    Predicate disjunction(unsigned depth) {
        auto first = conjunction(depth);
        if (!keyword("OR")) return first;
        Predicate result{BooleanOperator::Or, {}};
        result.children.push_back(std::move(first));
        do {
            result.children.push_back(conjunction(depth));
        } while (keyword("OR"));
        return result;
    }

    Predicate conjunction(unsigned depth) {
        auto first = predicate(depth);
        if (!keyword("AND")) return first;
        Predicate result{BooleanOperator::And, {}};
        result.children.push_back(std::move(first));
        do {
            result.children.push_back(predicate(depth));
        } while (keyword("AND"));
        return result;
    }

    Predicate is_test(Predicate input) {
        if (!keyword("IS")) return input;
        const bool negated = keyword("NOT");
        if (keyword("DISTINCT")) {
            if (!keyword("FROM")) fail("expected FROM after IS DISTINCT");
            Projection left;
            if (auto *value = std::get_if<Projection>(&input.value)) {
                left = std::move(*value);
            } else {
                left.predicate = std::make_shared<const Predicate>(std::move(input));
            }
            return {Comparison{std::move(left), negated ? "<=>" : "distinct_from", projection()}, {}};
        }
        IsTest::Kind kind;
        if (keyword("NULL")) kind = IsTest::Kind::Null;
        else if (keyword("TRUE")) kind = IsTest::Kind::True;
        else if (keyword("FALSE")) kind = IsTest::Kind::False;
        else if (keyword("UNKNOWN")) kind = IsTest::Kind::Unknown;
        else fail("expected NULL, TRUE, FALSE, UNKNOWN or DISTINCT FROM after IS");
        return {IsTest{kind, negated}, {std::move(input)}};
    }

    Predicate predicate(unsigned depth) {
        if (depth >= 24) fail("predicate nesting limit exceeded");
        if (keyword("NOT")) {
            Predicate result{BooleanOperator::Not, {}};
            result.children.push_back(predicate(depth + 1));
            return result;
        }
        Projection left;
        if (!scalar_subquery_ahead() && take('(')) {
            auto result = disjunction(depth + 1);
            if (!take(')')) fail("expected closing predicate parenthesis");
            auto *operand = std::get_if<Projection>(&result.value);
            if (!operand) return is_test(std::move(result));
            left = arithmetic_tail(std::move(*operand), true, depth);
        } else {
            left = projection();
        }
        const auto after_operand = sql_;
        const bool negated = keyword("NOT");
        if (keyword("IN")) {
            if (scalar_subquery_ahead(true)) {
                return {Membership{std::move(left), expression_subquery(NativeQuerySubqueryKind::Any), negated}, {}};
            }
            if (!take('(')) fail("expected opening IN parenthesis");
            std::vector<Projection> values;
            do {
                values.push_back(projection());
            } while (take(','));
            if (!take(')')) fail("expected closing IN parenthesis");
            return {Membership{std::move(left), std::move(values), negated}, {}};
        }
        if (keyword("BETWEEN")) {
            auto lower = projection();
            if (!keyword("AND")) fail("expected AND in BETWEEN");
            return {Between{std::move(left), std::move(lower), projection(), negated}, {}};
        }
        const bool ilike = keyword("ILIKE");
        if (ilike || keyword("LIKE")) {
            Projection result;
            result.case_insensitive_like = ilike;
            const std::string operation = (negated ? " NOT " : " ") +
                std::string(ilike ? "ILIKE " : "LIKE ");
            if (function_ahead("ANY") || function_ahead("SOME") || function_ahead("ALL")) {
                const bool all = keyword("ALL");
                if (!all && !keyword("ANY")) keyword("SOME");
                take('(');
                result.name = left.name + operation + (all ? "ALL (" : "ANY (");
                result.scalar_function = all ? (negated ? "not_like_all" : "like_all") :
                    (negated ? "not_like_any" : "like_any");
                result.arguments.push_back(std::move(left));
                if (take(')')) fail("[_LEGACY_ERROR_TEMP_0064] Expected something between '(' and ')'.");
                do {
                    if (result.arguments.size() == 129) fail("quantified LIKE pattern limit exceeded");
                    if (result.arguments.size() > 1) result.name += ", ";
                    auto pattern = projection();
                    result.name += pattern.name;
                    result.arguments.push_back(std::move(pattern));
                } while (take(','));
                if (!take(')')) fail("expected closing quantified LIKE parenthesis");
                result.name += ')';
                return is_test({std::move(result), {}});
            }
            auto pattern = projection();
            result.scalar_function = negated ? "not_like" : "like";
            result.name = left.name + operation + pattern.name;
            result.arguments = {std::move(left), std::move(pattern)};
            if (keyword("ESCAPE")) {
                space();
                if (!string_ahead()) fail("LIKE ESCAPE requires a string literal");
                auto escape = string_token();
                Projection argument;
                argument.literal = std::make_shared<const BoundExpression>(BoundExpression{
                    ExpressionKind::TextLiteral, {TypeKind::Varchar}, false, 0, 0, {}, std::move(escape), 0, {}});
                if (prepare_like_escape(result.arguments[1], argument)) {
                    result.arguments.push_back(std::move(argument));
                }
            }
            return is_test({std::move(result), {}});
        }
        sql_ = after_operand;
        auto operation = comparison();
        if (operation.empty()) return is_test({std::move(left), {}});
        return {Comparison{std::move(left), std::move(operation), projection()}, {}};
    }

    std::string_view sql_;
    SessionOptions &options_;
    const SessionViews *views_;
    const std::set<std::string> *visible_views_ = nullptr;
    std::set<std::string> referenced_views_;
    std::vector<std::string> active_views_;
    Query terms_;
    unsigned query_depth_ = 0;
    unsigned case_depth_ = 0;
    unsigned grouping_indicator_depth_ = 0;
    unsigned aggregate_filter_depth_ = 0;
    unsigned identifier_clause_depth_ = 0;
    std::vector<std::pair<std::string, uint32_t>> ctes_;
};

bool signed_integer(TypeKind kind) {
    return kind == TypeKind::TinyInt || kind == TypeKind::SmallInt ||
           kind == TypeKind::Integer || kind == TypeKind::BigInt;
}

bool date_timestamp_pair(TypeKind left, TypeKind right) {
    return (left == TypeKind::Date && right == TypeKind::Timestamp) ||
        (left == TypeKind::Timestamp && right == TypeKind::Date);
}

bool widens_to_timestamp_ltz(TypeKind source, TypeKind target) {
    return target == TypeKind::TimestampTz &&
           (source == TypeKind::Date || source == TypeKind::Timestamp);
}

DataType spark_sum_type(DataType input) {
    if (input.kind == TypeKind::Decimal) return {TypeKind::Decimal, std::min(input.precision + 10, 38u), input.scale};
    if (signed_integer(input.kind)) return {TypeKind::BigInt};
    return {TypeKind::Double};
}

bool floating_point(TypeKind kind) {
    return kind == TypeKind::Float || kind == TypeKind::Double;
}

DataType decimal_integer_type(DataType type) {
    switch (type.kind) {
        case TypeKind::TinyInt: return {TypeKind::Decimal, 3, 0};
        case TypeKind::SmallInt: return {TypeKind::Decimal, 5, 0};
        case TypeKind::Integer: return {TypeKind::Decimal, 10, 0};
        case TypeKind::BigInt: return {TypeKind::Decimal, 20, 0};
        default: return type;
    }
}

Expression binary_expression(std::string_view hex) {
    std::string escaped;
    for (size_t i = 0; i < hex.size(); i += 2) {
        escaped += "\\x";
        escaped.append(hex, i, 2);
    }
    auto input = std::make_shared<const BoundExpression>(BoundExpression{
        ExpressionKind::TextLiteral, {TypeKind::Varchar}, false, 0, 0, {}, std::move(escaped), 0, {}});
    return cast_expression(std::move(input), {TypeKind::Blob});
}

int64_t fold_slice_integer(const Expression &value, const char *message) {
    if (!signed_integer(value->type.kind)) throw std::invalid_argument(message);
    int64_t result = 0;
    if (value->kind == ExpressionKind::Integer) {
        result = value->integer;
    } else if (value->kind == ExpressionKind::Cast) {
        result = fold_slice_integer(value->children.at(0), message);
    } else if (value->children.size() == 2) {
        const auto left = fold_slice_integer(value->children[0], message);
        const auto right = fold_slice_integer(value->children[1], message);
        bool overflow = false;
        switch (value->kind) {
            case ExpressionKind::Add: overflow = __builtin_add_overflow(left, right, &result); break;
            case ExpressionKind::Subtract: overflow = __builtin_sub_overflow(left, right, &result); break;
            case ExpressionKind::Multiply: overflow = __builtin_mul_overflow(left, right, &result); break;
            case ExpressionKind::Divide:
                if (!right || (left == std::numeric_limits<int64_t>::min() && right == -1)) {
                    throw std::invalid_argument(message);
                }
                result = left / right;
                break;
            case ExpressionKind::Scalar:
                if (value->name != "mod" || !right) throw std::invalid_argument(message);
                result = right == -1 ? 0 : left % right;
                break;
            default: throw std::invalid_argument(message);
        }
        if (overflow) throw std::invalid_argument(message);
    } else {
        throw std::invalid_argument(message);
    }
    const auto bits = value->type.kind == TypeKind::TinyInt ? 8 :
        value->type.kind == TypeKind::SmallInt ? 16 : value->type.kind == TypeKind::Integer ? 32 : 64;
    if (bits < 64) {
        const auto upper = int64_t{1} << (bits - 1);
        if (result < -upper || result >= upper) throw std::invalid_argument(message);
    }
    return result;
}

Expression date_shift_expression(Expression source, Expression days, bool subtract) {
    if (!days) days = null_expression({TypeKind::Integer});
    if (days->type.kind != TypeKind::Integer && days->type.kind != TypeKind::SmallInt &&
        days->type.kind != TypeKind::TinyInt) {
        throw std::invalid_argument("date shift day count requires INT, SMALLINT or TINYINT");
    }
    return std::make_shared<const BoundExpression>(BoundExpression{
        subtract ? ExpressionKind::Subtract : ExpressionKind::Add, {TypeKind::Date}, true,
        0, 0, {}, {}, 0, {std::move(source), std::move(days)}});
}

Expression guard_floating_zero_divisor(Expression left, Expression right, Expression result) {
    const auto type = result->type;
    const DataType boolean{TypeKind::Boolean};
    const DataType integer{TypeKind::Integer};
    auto zero = std::make_shared<const BoundExpression>(BoundExpression{
        ExpressionKind::DoubleLiteral, type, false, 0, 0, {}, "0", 0, {}});
    auto divisor_is_zero = std::make_shared<const BoundExpression>(BoundExpression{
        ExpressionKind::Compare, boolean, right->nullable, 0, 0, {}, "=", 0, {right, std::move(zero)}});
    auto dividend_is_null = std::make_shared<const BoundExpression>(BoundExpression{
        ExpressionKind::IsNull, boolean, false, 0, 0, {}, {}, 0, {std::move(left)}});
    auto checked_dividend = std::make_shared<const BoundExpression>(BoundExpression{
        ExpressionKind::Case, integer, true, 0, 0, {}, {}, 0,
        {std::move(dividend_is_null), null_expression(integer), integer_literal(1, '\0')}});
    // The native integer remainder reports zero division while retaining
    // strict NULL propagation. Floating arithmetic uses IEEE zero behavior instead.
    auto zero_branch = std::make_shared<const BoundExpression>(BoundExpression{
        ExpressionKind::Scalar, integer, true, 0, 0, {}, "mod", 0,
        {std::move(checked_dividend), integer_literal(0, '\0')}});
    auto divisor_is_null = std::make_shared<const BoundExpression>(BoundExpression{
        ExpressionKind::IsNull, boolean, false, 0, 0, {}, {}, 0, {std::move(right)}});
    return std::make_shared<const BoundExpression>(BoundExpression{
        ExpressionKind::Case, type, true, 0, 0, {}, {}, 0,
        {std::move(divisor_is_null), null_expression(type),
         std::move(divisor_is_zero), cast_expression(std::move(zero_branch), type), std::move(result)}});
}

Expression null_on_zero_divisor(const Expression &right, Expression result) {
    const auto type = result->type;
    auto zero = cast_expression(integer_literal(0, '\0'), right->type);
    auto condition = std::make_shared<const BoundExpression>(BoundExpression{
        ExpressionKind::Compare, {TypeKind::Boolean}, right->nullable, 0, 0, {}, "=", 0,
        {right, std::move(zero)}});
    return std::make_shared<const BoundExpression>(BoundExpression{
        ExpressionKind::Case, type, true, 0, 0, {}, {}, 0,
        {std::move(condition), null_expression(type), std::move(result)}});
}

Expression positive_modulo(Expression remainder, Expression divisor) {
    const auto type = remainder->type;
    const DataType boolean{TypeKind::Boolean};
    const auto compare = [&](const char *op, Expression left, Expression right) {
        return std::make_shared<const BoundExpression>(BoundExpression{
            ExpressionKind::Compare, boolean, true, 0, 0, {}, op, 0, {std::move(left), std::move(right)}});
    };
    const auto choose = [](Expression condition, Expression yes, Expression no) {
        const auto result_type = yes->type;
        return std::make_shared<const BoundExpression>(BoundExpression{
            ExpressionKind::Case, result_type, true, 0, 0, {}, {}, 0,
            {std::move(condition), std::move(yes), std::move(no)}});
    };
    const auto zero = cast_expression(integer_literal(0, '\0'), type);
    Expression adjusted;
    if (type.kind == TypeKind::SmallInt || type.kind == TypeKind::TinyInt) {
        const DataType integer{TypeKind::Integer};
        auto wide_divisor = cast_expression(divisor, integer);
        auto sum = compose_arithmetic(Arithmetic::Add, cast_expression(remainder, integer), wide_divisor);
        adjusted = cast_expression(compose_arithmetic(Arithmetic::Remainder, std::move(sum), wide_divisor), type);
    } else {
        auto sum = compose_arithmetic(Arithmetic::Add, remainder, divisor);
        if (signed_integer(type.kind)) {
            // Spark uses JVM signed addition for this intermediate. Only a
            // negative divisor can wrap when the remainder is already negative.
            auto minimum = cast_expression(integer_literal(type.kind == TypeKind::BigInt ? INT64_MIN : INT32_MIN, 'L'), type);
            auto limit = compose_arithmetic(Arithmetic::Subtract, minimum, divisor);
            auto remainder_offset = compose_arithmetic(Arithmetic::Subtract, remainder, minimum);
            auto divisor_offset = compose_arithmetic(Arithmetic::Subtract, divisor, minimum);
            auto wrapped = compose_arithmetic(Arithmetic::Add, std::move(remainder_offset), std::move(divisor_offset));
            auto negative_sum = choose(compare("<", remainder, std::move(limit)), std::move(wrapped), sum);
            sum = choose(compare("<", divisor, zero), std::move(negative_sum), sum);
        }
        adjusted = compose_arithmetic(Arithmetic::Remainder, std::move(sum), divisor);
    }
    auto negative = compare("<", remainder, zero);
    return choose(std::move(negative), std::move(adjusted), std::move(remainder));
}

Expression compose_arithmetic(Arithmetic operation, Expression left, Expression right, bool require_exact_decimal) {
    if (operation == Arithmetic::TryAdd || operation == Arithmetic::TrySubtract) {
        const bool left_date = left && left->type.kind == TypeKind::Date;
        const bool right_date = right && right->type.kind == TypeKind::Date;
        if ((operation == Arithmetic::TryAdd && left_date != right_date) ||
            (operation == Arithmetic::TrySubtract && left_date && !right_date)) {
            if (!left_date) std::swap(left, right);
            return date_shift_expression(std::move(left), std::move(right), operation == Arithmetic::TrySubtract);
        }
    }
    if (operation == Arithmetic::TryAdd || operation == Arithmetic::TrySubtract ||
        operation == Arithmetic::TryMultiply) {
        if (!left && !right) return null_expression({TypeKind::Integer});
        const auto promote_string = [](Expression &text, const Expression &numeric) {
            if (!text || !numeric || text->type.kind != TypeKind::Varchar) return;
            if (signed_integer(numeric->type.kind)) {
                text = spark_cast(std::move(text), {TypeKind::BigInt});
            } else if (floating_point(numeric->type.kind) || numeric->type.kind == TypeKind::Decimal) {
                text = spark_cast(std::move(text), {TypeKind::Double});
            }
        };
        promote_string(left, right);
        promote_string(right, left);
        const auto left_type = left ? left->type : right->type;
        const auto right_type = right ? right->type : left_type;
        const auto base_operation = operation == Arithmetic::TryAdd ? Arithmetic::Add :
            operation == Arithmetic::TrySubtract ? Arithmetic::Subtract : Arithmetic::Multiply;
        const auto numeric = [](TypeKind kind) {
            return signed_integer(kind) || floating_point(kind) || kind == TypeKind::Decimal;
        };
        if ((floating_point(left_type.kind) || floating_point(right_type.kind)) &&
            numeric(left_type.kind) && numeric(right_type.kind)) {
            if (!left || !right) return null_expression(spark_common_type(left_type, right_type));
            return compose_arithmetic(base_operation, std::move(left), std::move(right));
        }
        if ((left_type.kind == TypeKind::Decimal || right_type.kind == TypeKind::Decimal) &&
            numeric(left_type.kind) && numeric(right_type.kind)) {
            return compose_arithmetic(base_operation, std::move(left), std::move(right), true);
        }
        if (!signed_integer(left_type.kind) || !signed_integer(right_type.kind)) {
            throw std::invalid_argument("TRY_ADD, TRY_SUBTRACT and TRY_MULTIPLY require numeric operands");
        }
        const auto result_type = spark_common_type(left_type, right_type);
        if (!left || !right) return null_expression(result_type);
        const DataType wide{TypeKind::Decimal, 19, 0};
        auto result = compose_arithmetic(base_operation, spark_cast(std::move(left), wide),
                                         spark_cast(std::move(right), wide));
        const auto bounds = [](TypeKind kind) -> std::pair<int64_t, int64_t> {
            switch (kind) {
            case TypeKind::TinyInt: return {INT8_MIN, INT8_MAX};
            case TypeKind::SmallInt: return {INT16_MIN, INT16_MAX};
            case TypeKind::Integer: return {INT32_MIN, INT32_MAX};
            default: return {INT64_MIN, INT64_MAX};
            }
        }(result_type.kind);
        const DataType boolean{TypeKind::Boolean};
        const auto overflow = [&](const char *comparison, int64_t limit) {
            auto bound = spark_cast(integer_literal(limit, 'L'), result->type);
            return std::make_shared<const BoundExpression>(BoundExpression{
                ExpressionKind::Compare, boolean, result->nullable, 0, 0, {}, comparison, 0,
                {result, std::move(bound)}});
        };
        auto outside = std::make_shared<const BoundExpression>(BoundExpression{
            ExpressionKind::Or, boolean, result->nullable, 0, 0, {}, {}, 0,
            {overflow("<", bounds.first), overflow(">", bounds.second)}});
        return std::make_shared<const BoundExpression>(BoundExpression{
            ExpressionKind::Case, result_type, true, 0, 0, {}, {}, 0,
            {std::move(outside), null_expression(result_type), spark_cast(result, result_type)}});
    }
    if (operation == Arithmetic::Divide || operation == Arithmetic::TryDivide) {
        const DataType real{TypeKind::Double};
        const auto left_kind = left ? left->type.kind : TypeKind::Double;
        const auto right_kind = right ? right->type.kind : TypeKind::Double;
        const auto division_input = [](TypeKind kind) {
            return signed_integer(kind) || floating_point(kind) || kind == TypeKind::Decimal ||
                kind == TypeKind::Varchar;
        };
        if (!division_input(left_kind) || !division_input(right_kind)) {
            throw std::invalid_argument("division requires numeric or STRING operands");
        }
        const auto promotes_to_double = [](const Expression &value) {
            return value && (floating_point(value->type.kind) || value->type.kind == TypeKind::Varchar);
        };
        if ((left_kind == TypeKind::Decimal || right_kind == TypeKind::Decimal) &&
            !promotes_to_double(left) && !promotes_to_double(right)) {
            throw std::invalid_argument("exact DECIMAL division is not supported");
        }
        // A nonzero integer literal remains nonzero after conversion to DOUBLE.
        const bool nonzero_literal = right && right->kind == ExpressionKind::Integer && right->integer != 0;
        // Spark ANSI string promotion precedes division's numeric conversion.
        if (left_kind == TypeKind::Varchar && signed_integer(right_kind)) {
            left = spark_cast(std::move(left), {TypeKind::BigInt});
        }
        if (right_kind == TypeKind::Varchar && signed_integer(left_kind)) {
            right = spark_cast(std::move(right), {TypeKind::BigInt});
        }
        left = left ? spark_cast(std::move(left), real) : null_expression(real);
        right = right ? spark_cast(std::move(right), real) : null_expression(real);
        if (right->kind == ExpressionKind::Null) return null_expression(real);
        auto quotient = std::make_shared<const BoundExpression>(BoundExpression{
            ExpressionKind::Divide, real, true, 0, 0, {}, {}, 0, {left, right}});
        if (nonzero_literal) return quotient;
        if (operation == Arithmetic::TryDivide) return null_on_zero_divisor(right, std::move(quotient));
        return guard_floating_zero_divisor(std::move(left), std::move(right), std::move(quotient));
    }
    const bool left_date = left && left->type.kind == TypeKind::Date;
    const bool right_date = right && right->type.kind == TypeKind::Date;
    if (operation == Arithmetic::Add && (left_date || right_date)) {
        if (!left_date) std::swap(left, right);
        return date_shift_expression(std::move(left), std::move(right), false);
    }
    if (operation == Arithmetic::Subtract && left_date && !right_date) {
        return date_shift_expression(std::move(left), std::move(right), true);
    }
    if (!left && !right && operation != Arithmetic::IntegralDivide) {
        throw std::invalid_argument("arithmetic with two NULL operands requires an explicit type");
    }
    if (!left) left = null_expression(right ? right->type : DataType{TypeKind::BigInt});
    if (!right) right = null_expression(left->type);
    const auto decimal_input = [](TypeKind kind) { return kind == TypeKind::Decimal || signed_integer(kind); };
    const bool decimal_operands = (left->type.kind == TypeKind::Decimal || right->type.kind == TypeKind::Decimal) &&
        decimal_input(left->type.kind) && decimal_input(right->type.kind);
    if (decimal_operands && (operation == Arithmetic::Remainder || operation == Arithmetic::TryRemainder ||
                             operation == Arithmetic::PositiveModulo)) {
        const auto left_type = decimal_integer_type(left->type);
        const auto right_type = decimal_integer_type(right->type);
        const auto scale = std::max(left_type.scale, right_type.scale);
        const auto left_integral = left_type.precision - left_type.scale;
        const auto right_integral = right_type.precision - right_type.scale;
        const auto width = std::max(left_integral, right_integral) + scale;
        if (width > 38 || (width == 38 && operation == Arithmetic::PositiveModulo)) {
            throw std::invalid_argument("exact DECIMAL remainder intermediate exceeds supported precision");
        }
        const DataType aligned{TypeKind::Decimal, width, scale};
        const DataType target{TypeKind::Decimal, std::min(left_integral, right_integral) + scale, scale};
        left = spark_cast(std::move(left), aligned);
        right = spark_cast(std::move(right), aligned);
        Expression remainder = std::make_shared<const BoundExpression>(BoundExpression{
            ExpressionKind::Scalar, aligned, true, 0, 0, {}, "mod", 0, {left, right}});
        if (operation == Arithmetic::TryRemainder) {
            remainder = null_on_zero_divisor(right, std::move(remainder));
        } else if (operation == Arithmetic::PositiveModulo) {
            remainder = positive_modulo(std::move(remainder), right);
        }
        return spark_cast(std::move(remainder), target);
    }
    if (decimal_operands &&
        (operation == Arithmetic::Add || operation == Arithmetic::Subtract || operation == Arithmetic::Multiply)) {
        const auto promote_integer = [](Expression value) {
            if (!signed_integer(value->type.kind)) return value;
            auto type = decimal_integer_type(value->type);
            if (value->kind == ExpressionKind::Integer) {
                const auto digits = std::to_string(value->integer);
                type.precision = static_cast<uint32_t>(digits.size() - (digits.front() == '-'));
            }
            return spark_cast(std::move(value), type);
        };
        left = promote_integer(std::move(left));
        right = promote_integer(std::move(right));
        const bool multiply = operation == Arithmetic::Multiply;
        const auto scale = multiply ? left->type.scale + right->type.scale :
            std::max(left->type.scale, right->type.scale);
        const auto precision = multiply ? left->type.precision + right->type.precision + 1 :
            std::max(left->type.precision - left->type.scale, right->type.precision - right->type.scale) + scale + 1;
        if (require_exact_decimal && precision > 38) {
            throw std::invalid_argument("TRY DECIMAL arithmetic requiring precision reduction is not supported");
        }
        auto result_scale = scale;
        if (precision > 38 && scale > 6) {
            // Spark reserves one more digit for multiplication than the exact
            // product needs. Keep that product in native DECIMAL(38, s) and
            // round only the final result. Wider products need a wider kernel.
            if (!multiply || precision != 39) {
                throw std::invalid_argument("DECIMAL arithmetic requiring scale reduction is not supported");
            }
            result_scale = std::max(scale - (precision - 38), 6u);
        }
        const DataType type{TypeKind::Decimal, std::min(precision, 38u), result_scale};
        const auto kind = multiply ? ExpressionKind::Multiply :
            operation == Arithmetic::Add ? ExpressionKind::Add : ExpressionKind::Subtract;
        // The native binder owns the intermediate type. Expose the Spark
        // precision through a separate cast, including when it is DECIMAL(38,0).
        auto result = std::make_shared<const BoundExpression>(BoundExpression{
            kind, {TypeKind::Decimal, 38, 0}, left->nullable || right->nullable,
            0, 0, {}, {}, 0, {std::move(left), std::move(right)}});
        return std::make_shared<const BoundExpression>(BoundExpression{
            ExpressionKind::Cast, type, true, 0, 0, {}, {}, 0, {std::move(result)}});
    }
    const auto numeric = [](TypeKind kind) {
        return signed_integer(kind) || floating_point(kind) || kind == TypeKind::Decimal;
    };
    const bool approximate = operation != Arithmetic::IntegralDivide &&
        (floating_point(left->type.kind) || floating_point(right->type.kind)) &&
        numeric(left->type.kind) && numeric(right->type.kind);
    if (!approximate && (!signed_integer(left->type.kind) || !signed_integer(right->type.kind))) {
        throw std::invalid_argument("arithmetic currently requires signed integer operands");
    }
    if (operation == Arithmetic::IntegralDivide) {
        return std::make_shared<const BoundExpression>(BoundExpression{
            ExpressionKind::Divide, {TypeKind::BigInt}, true, 0, 0, {}, {}, 0, {std::move(left), std::move(right)}});
    }
    const auto kind = operation == Arithmetic::Add ? ExpressionKind::Add :
        operation == Arithmetic::Subtract ? ExpressionKind::Subtract : ExpressionKind::Multiply;
    const auto type = spark_common_type(left->type, right->type);
    left = spark_cast(std::move(left), type);
    right = spark_cast(std::move(right), type);
    if (operation == Arithmetic::Remainder || operation == Arithmetic::TryRemainder ||
        operation == Arithmetic::PositiveModulo) {
        auto result = std::make_shared<const BoundExpression>(BoundExpression{
            ExpressionKind::Scalar, type, true, 0, 0, {}, "mod", 0, {left, right}});
        if (operation == Arithmetic::TryRemainder) return null_on_zero_divisor(right, std::move(result));
        Expression remainder = approximate ? guard_floating_zero_divisor(std::move(left), right, std::move(result)) :
            std::move(result);
        if (operation == Arithmetic::PositiveModulo) return positive_modulo(std::move(remainder), std::move(right));
        return remainder;
    }
    return std::make_shared<const BoundExpression>(BoundExpression{
        kind, type, left->nullable || right->nullable, 0, 0, {}, {}, 0,
        {std::move(left), std::move(right)}});
}

Expression trim_cast_text(const Expression &value, bool trim_delete = true) {
    const DataType string{TypeKind::Varchar};
    // The composition wire disallows NUL. Trim the remaining ASCII controls.
    std::string trim_characters;
    for (char byte = 1; byte <= ' '; ++byte) trim_characters.push_back(byte);
    if (trim_delete) trim_characters.push_back('\x7f');
    auto characters = std::make_shared<const BoundExpression>(BoundExpression{
        ExpressionKind::TextLiteral, string, false, 0, 0, {}, std::move(trim_characters), 0, {}});
    return std::make_shared<const BoundExpression>(BoundExpression{
        ExpressionKind::Scalar, string, value->nullable, 0, 0, {}, "btrim", 0,
        {value, std::move(characters)}});
}

Expression spark_checked_text_cast(Expression value, DataType type, bool null_on_invalid = false) {
    const DataType string{TypeKind::Varchar};
    const DataType boolean{TypeKind::Boolean};
    const bool integer = signed_integer(type.kind);
    auto trimmed = trim_cast_text(value, integer);
    const char *validator = integer ? "is_integer_text" :
        type.kind == TypeKind::Decimal ? "is_fixed_point_text" :
        "is_floating_point_text";
    auto matches = std::make_shared<const BoundExpression>(BoundExpression{
        ExpressionKind::Scalar, boolean, value->nullable, 0, 0, {}, validator, 0, {trimmed}});
    auto is_null = std::make_shared<const BoundExpression>(BoundExpression{
        ExpressionKind::IsNull, boolean, false, 0, 0, {}, {}, 0, {std::move(value)}});
    auto invalid = null_on_invalid ? null_expression(string) :
        std::make_shared<const BoundExpression>(BoundExpression{
            ExpressionKind::TextLiteral, string, false, 0, 0, {}, {}, 0, {}});
    // The native CAST checks the target's range. Only validated strings
    // are passed through so DuckDB's more permissive syntax cannot be accepted.
    auto checked = std::make_shared<const BoundExpression>(BoundExpression{
        ExpressionKind::Case, string, true, 0, 0, {}, {}, 0,
        {std::move(is_null), null_expression(string), std::move(matches), std::move(trimmed), std::move(invalid)}});
    return cast_expression(std::move(checked), type);
}

Expression spark_boolean_cast(Expression value, bool null_on_invalid = false) {
    const DataType string{TypeKind::Varchar};
    const DataType boolean{TypeKind::Boolean};
    const auto text = [&](std::string contents) {
        return std::make_shared<const BoundExpression>(BoundExpression{
            ExpressionKind::TextLiteral, string, false, 0, 0, {}, std::move(contents), 0, {}});
    };
    auto normalized = std::make_shared<const BoundExpression>(BoundExpression{
        ExpressionKind::Scalar, string, value->nullable, 0, 0, {}, "lower", 0, {trim_cast_text(value)}});

    std::vector<Expression> branches;
    const auto add_spellings = [&](std::initializer_list<const char *> spellings, const char *canonical) {
        std::vector<Expression> arguments{normalized};
        for (const auto *spelling : spellings) {
            arguments.push_back(text(spelling));
        }
        branches.push_back(std::make_shared<const BoundExpression>(BoundExpression{
            ExpressionKind::Scalar, boolean, value->nullable, 0, 0, {}, "in", 0, std::move(arguments)}));
        branches.push_back(text(canonical));
    };
    add_spellings({"t", "true", "y", "yes", "1"}, "true");
    add_spellings({"f", "false", "n", "no", "0"}, "false");
    auto is_null = std::make_shared<const BoundExpression>(BoundExpression{
        ExpressionKind::IsNull, boolean, false, 0, 0, {}, {}, 0, {std::move(value)}});
    branches.insert(branches.end(), {std::move(is_null), null_expression(string),
                                    null_on_invalid ? null_expression(string) : text("")});
    // An unrecognized spelling reaches the checked native Cast only when evaluated.
    auto canonical = std::make_shared<const BoundExpression>(BoundExpression{
        ExpressionKind::Case, string, true, 0, 0, {}, {}, 0, std::move(branches)});
    return cast_expression(std::move(canonical), boolean);
}

Expression spark_double_to_float(const Expression &value) {
    const DataType real{TypeKind::Float};
    const DataType boolean{TypeKind::Boolean};
    const auto literal = [](DataType type, const char *text) {
        return std::make_shared<const BoundExpression>(BoundExpression{
            ExpressionKind::DoubleLiteral, type, false, 0, 0, {}, text, 0, {}});
    };
    const auto compare = [&](const char *operation, const char *limit) {
        return std::make_shared<const BoundExpression>(BoundExpression{
            ExpressionKind::Compare, boolean, value->nullable, 0, 0, {}, operation, 0,
            {value, literal({TypeKind::Double}, limit)}});
    };
    // 0x1.ffffffp127 is halfway between the largest finite FLOAT and 2^128.
    // At the midpoint round-to-nearest-even produces Infinity.
    auto positive_overflow = std::make_shared<const BoundExpression>(BoundExpression{
        ExpressionKind::And, boolean, value->nullable, 0, 0, {}, {}, 0,
        {compare(">=", "3.4028235677973366e38"), compare("<=", "Infinity")}});
    auto negative_overflow = compare("<=", "-3.4028235677973366e38");
    return std::make_shared<const BoundExpression>(BoundExpression{
        ExpressionKind::Case, real, true, 0, 0, {}, {}, 0,
        {std::move(positive_overflow), literal(real, "Infinity"),
         std::move(negative_overflow), literal(real, "-Infinity"), cast_expression(value, real)}});
}

Expression spark_floating_integer_cast(Expression value, DataType type) {
    auto truncated = std::make_shared<const BoundExpression>(BoundExpression{
        ExpressionKind::Scalar, value->type, value->nullable, 0, 0, {}, "trunc", 0, {value}});
    auto checked = std::make_shared<const BoundExpression>(BoundExpression{
        ExpressionKind::Cast, type, true, 0, 0, {}, {}, 0, {std::move(truncated)}});
    if (type.kind != TypeKind::BigInt) return checked;

    // Spark compares against Long.MAX_VALUE rounded to double, then applies
    // Java's saturating cast at that single representable boundary.
    auto upper_bound = std::make_shared<const BoundExpression>(BoundExpression{
        ExpressionKind::DoubleLiteral, value->type, false, 0, 0, {}, "9223372036854775808", 0, {}});
    auto at_upper_bound = std::make_shared<const BoundExpression>(BoundExpression{
        ExpressionKind::Compare, {TypeKind::Boolean}, value->nullable, 0, 0, {}, "=", 0,
        {std::move(value), std::move(upper_bound)}});
    return std::make_shared<const BoundExpression>(BoundExpression{
        ExpressionKind::Case, type, true, 0, 0, {}, {}, 0,
        {std::move(at_upper_bound), integer_expression(INT64_MAX), std::move(checked)}});
}

Expression decode_utf8(Expression input) {
    return std::make_shared<const BoundExpression>(BoundExpression{
        ExpressionKind::Scalar, {TypeKind::Varchar}, input->nullable, 0, 0, {}, "decode_utf8", 0,
        {std::move(input)}});
}

Expression spark_cast(Expression value, DataType type) {
    if (value->type == type) return value;
    if (value->kind == ExpressionKind::Null) return null_expression(type);
    if (value->type.kind == TypeKind::Blob && type.kind == TypeKind::Varchar) {
        return decode_utf8(std::move(value));
    }
    if (widens_to_timestamp_ltz(value->type.kind, type.kind)) {
        // Interpret local fields in the Spark SQL CLI's UTC session.
        const DataType text{TypeKind::Varchar};
        const auto offset = std::make_shared<const BoundExpression>(BoundExpression{
            ExpressionKind::TextLiteral, text, false, 0, 0, {}, "+00", 0, {}});
        if (value->type.kind == TypeKind::Date) {
            value = spark_cast(std::move(value), {TypeKind::Timestamp});
        }
        auto local = spark_cast(std::move(value), text);
        auto zoned = std::make_shared<const BoundExpression>(BoundExpression{
            ExpressionKind::Scalar, text, local->nullable, 0, 0, {}, "concat_operator", 0,
            {std::move(local), offset}});
        return cast_expression(std::move(zoned), type);
    }
    if (value->type.kind == TypeKind::Date && type.kind == TypeKind::Varchar) {
        return std::make_shared<const BoundExpression>(BoundExpression{
            ExpressionKind::Scalar, type, value->nullable, 0, 0, {}, "format_spark_date", 0, {value}});
    }
    if (value->type.kind == TypeKind::Double && type.kind == TypeKind::Float) {
        return spark_double_to_float(value);
    }
    if (value->type.kind == TypeKind::Decimal && type.kind == TypeKind::Float) {
        // Preserve the exact decimal through conversion so the native FLOAT
        // parser rounds once, as Spark's BigDecimal.floatValue does.
        auto text = cast_expression(std::move(value), {TypeKind::Varchar});
        return cast_expression(std::move(text), type);
    }
    if (floating_point(value->type.kind) && signed_integer(type.kind)) {
        return spark_floating_integer_cast(std::move(value), type);
    }
    if (value->type.kind == TypeKind::Varchar && type.kind == TypeKind::Boolean) {
        return spark_boolean_cast(std::move(value));
    }
    if (value->type.kind == TypeKind::Varchar &&
        (signed_integer(type.kind) || type.kind == TypeKind::Decimal || floating_point(type.kind))) {
        return spark_checked_text_cast(std::move(value), type);
    }
    if (value->type.kind == TypeKind::Varchar && type.kind == TypeKind::Blob) {
        return std::make_shared<const BoundExpression>(BoundExpression{
            ExpressionKind::Scalar, type, value->nullable, 0, 0, {}, "encode_utf8", 0, {value}});
    }
    if (value->type.kind == TypeKind::Decimal && signed_integer(type.kind)) {
        if (type.kind != TypeKind::BigInt && value->type.scale != 0 && value->type.precision > 15) {
            // Spark's expanded Decimal can round through Double for narrow integer casts.
            throw std::invalid_argument("CAST from fractional DECIMAL with precision greater than 15 "
                                        "to TINYINT, SMALLINT or INT is not supported");
        }
        if (value->type.scale != 0) {
            const DataType integral_decimal{TypeKind::Decimal, value->type.precision, 0};
            value = std::make_shared<const BoundExpression>(BoundExpression{
                ExpressionKind::Scalar, integral_decimal, value->nullable, 0, 0, {},
                "trunc", 0, {value}});
        }
        return std::make_shared<const BoundExpression>(BoundExpression{
            ExpressionKind::Cast, type, true, 0, 0, {}, {}, 0, {std::move(value)}});
    }
    if (value->kind == ExpressionKind::TextLiteral &&
        (type.kind == TypeKind::Date || type.kind == TypeKind::Timestamp || type.kind == TypeKind::TimestampTz)) {
        auto text = *value;
        try {
            text.name = type.kind == TypeKind::Date ? normalize_temporal_text(text.name, false) :
                normalize_timestamp_with_offset(text.name, type.kind == TypeKind::TimestampTz);
        } catch (const std::invalid_argument &) {
            // Keep failure in the runtime Cast so an unused CASE branch can short-circuit.
            text.name = "invalid Spark temporal input: " + text.name;
        }
        return cast_expression(std::make_shared<const BoundExpression>(std::move(text)), type);
    }
    if (value->type.kind == TypeKind::Varchar && type.kind == TypeKind::Date) {
        auto normalized = std::make_shared<const BoundExpression>(BoundExpression{
            ExpressionKind::Scalar, {TypeKind::Varchar}, value->nullable, 0, 0, {},
            "normalize_date_text", 0, {trim_cast_text(value, true)}});
        return std::make_shared<const BoundExpression>(BoundExpression{
            ExpressionKind::Cast, type, true, 0, 0, {}, {}, 0, {std::move(normalized)}});
    }
    const bool integer_input = signed_integer(value->type.kind);
    const bool boolean_input = value->type.kind == TypeKind::Boolean;
    if (boolean_input && type.kind == TypeKind::Decimal) {
        // Convert the Boolean value to 0 or 1 before applying decimal scale.
        return spark_cast(spark_cast(std::move(value), {TypeKind::Integer}), type);
    }
    const bool numeric_input = integer_input || value->type.kind == TypeKind::Decimal ||
        floating_point(value->type.kind);
    const bool boolean_numeric_cast = (type.kind == TypeKind::Boolean && numeric_input) ||
        (boolean_input && (signed_integer(type.kind) || floating_point(type.kind)));
    const bool approximate_numeric_target = (type.kind == TypeKind::Double && numeric_input) ||
        (type.kind == TypeKind::Float && integer_input);
    const bool decimal_target = type.kind == TypeKind::Decimal &&
        (integer_input || value->type.kind == TypeKind::Decimal);
    const bool local_datetime = value->type.kind == TypeKind::Date || value->type.kind == TypeKind::Timestamp;
    const bool exact_text_target = type.kind == TypeKind::Varchar &&
        (integer_input || value->type.kind == TypeKind::Boolean || value->type.kind == TypeKind::Decimal ||
         local_datetime);
    const bool local_datetime_target = local_datetime &&
        (type.kind == TypeKind::Date || type.kind == TypeKind::Timestamp);
    if (!(integer_input && signed_integer(type.kind)) && !approximate_numeric_target &&
        !decimal_target && !exact_text_target && !boolean_numeric_cast &&
        !local_datetime_target) {
        throw std::invalid_argument("CAST conversion is not supported for these types");
    }
    const bool decimal_text = exact_text_target && value->type.kind == TypeKind::Decimal;
    // Catalyst's bound Cast advertises nullable output on the shared plan.
    auto result = std::make_shared<const BoundExpression>(BoundExpression{
        ExpressionKind::Cast, type, true, 0, 0, {}, {}, 0, {std::move(value)}});
    if (!decimal_text) return result;

    // The native formatter can omit the zero before the point. Spark's ANSI
    // decimal cast always emits plain decimal text with that zero.
    const auto text = [&](std::string contents) {
        return std::make_shared<const BoundExpression>(BoundExpression{
            ExpressionKind::TextLiteral, type, false, 0, 0, {}, std::move(contents), 0, {}});
    };
    const DataType integer{TypeKind::Integer};
    const auto point = std::make_shared<const BoundExpression>(BoundExpression{
        ExpressionKind::Scalar, integer, true, 0, 0, {}, "strpos", 0, {result, text(".")}});
    const auto one = std::make_shared<const BoundExpression>(BoundExpression{
        ExpressionKind::Integer, integer, false, 0, 0, {}, {}, 1, {}});
    const auto starts_with_point = std::make_shared<const BoundExpression>(BoundExpression{
        ExpressionKind::Compare, {TypeKind::Boolean}, true, 0, 0, {}, "=", 0, {point, one}});
    const auto positive = std::make_shared<const BoundExpression>(BoundExpression{
        ExpressionKind::Scalar, type, true, 0, 0, {}, "concat_operator", 0, {text("0"), result}});
    const auto other = std::make_shared<const BoundExpression>(BoundExpression{
        ExpressionKind::Scalar, type, true, 0, 0, {}, "replace", 0, {result, text("-."), text("-0.")}});
    return std::make_shared<const BoundExpression>(BoundExpression{
        ExpressionKind::Case, type, true, 0, 0, {}, {}, 0, {starts_with_point, positive, other}});
}

Expression spark_try_cast(Expression value, DataType type) {
    if (value->type == type) return value;
    if (value->kind == ExpressionKind::Null) return null_expression(type);
    if (value->type.kind == TypeKind::Varchar && type.kind == TypeKind::Boolean) {
        return spark_boolean_cast(std::move(value), true);
    }
    if (value->type.kind == TypeKind::Varchar && floating_point(type.kind)) {
        return spark_checked_text_cast(std::move(value), type, true);
    }
    if ((value->type.kind == TypeKind::Boolean && signed_integer(type.kind)) ||
        (value->type.kind == TypeKind::Varchar && type.kind == TypeKind::Blob) ||
        ((signed_integer(value->type.kind) || floating_point(value->type.kind)) && floating_point(type.kind))) {
        return spark_cast(std::move(value), type);
    }
    if (floating_point(value->type.kind) && signed_integer(type.kind)) {
        const auto input_type = value->type;
        const DataType boolean{TypeKind::Boolean};
        const auto bound = [&](const char *op, const char *limit) {
            auto literal = std::make_shared<const BoundExpression>(BoundExpression{
                ExpressionKind::DoubleLiteral, input_type, false, 0, 0, {}, limit, 0, {}});
            return std::make_shared<const BoundExpression>(BoundExpression{
                ExpressionKind::Compare, boolean, value->nullable, 0, 0, {}, op, 0, {value, std::move(literal)}});
        };
        const auto limits = [](TypeKind kind) -> std::pair<const char *, const char *> {
            switch (kind) {
            case TypeKind::TinyInt: return {"-129", "128"};
            case TypeKind::SmallInt: return {"-32769", "32768"};
            case TypeKind::Integer: return {"-2147483649", "2147483648"};
            default: return {"-9223372036854775808", "9223372036854775808"};
            }
        }(type.kind);
        // Use DOUBLE for the guard so the exclusive INT lower limit remains
        // distinguishable from INT_MIN even when the input is FLOAT.
        if (input_type.kind == TypeKind::Float) {
            return spark_try_cast(cast_expression(std::move(value), {TypeKind::Double}), type);
        }
        const bool bigint = type.kind == TypeKind::BigInt;
        auto within_range = std::make_shared<const BoundExpression>(BoundExpression{
            ExpressionKind::And, boolean, value->nullable, 0, 0, {}, {}, 0,
            {bound(bigint ? ">=" : ">", limits.first), bound(bigint ? "<=" : "<", limits.second)}});
        return std::make_shared<const BoundExpression>(BoundExpression{
            ExpressionKind::Case, type, true, 0, 0, {}, {}, 0,
            {std::move(within_range), spark_floating_integer_cast(std::move(value), type), null_expression(type)}});
    }
    const bool decimal = value->type.kind == TypeKind::Decimal;
    if (!signed_integer(type.kind) ||
        (!signed_integer(value->type.kind) && value->type.kind != TypeKind::Varchar && !decimal)) {
        throw std::invalid_argument("TRY_CAST conversion is not supported for these types");
    }
    if (decimal && type.kind != TypeKind::BigInt && value->type.scale != 0 && value->type.precision > 15) {
        throw std::invalid_argument("TRY_CAST of expanded fractional DECIMAL to a narrow integer is not supported");
    }
    const DataType boolean{TypeKind::Boolean};
    const DataType string{TypeKind::Varchar};
    const DataType wide{TypeKind::Decimal, decimal ? std::max(19u, value->type.precision) : 19u, 0};
    const auto text = [&](const char *contents) {
        return std::make_shared<const BoundExpression>(BoundExpression{
            ExpressionKind::TextLiteral, string, false, 0, 0, {}, contents, 0, {}});
    };
    const auto scalar = [](const char *name, DataType result, std::vector<Expression> arguments) {
        return std::make_shared<const BoundExpression>(BoundExpression{
            ExpressionKind::Scalar, result, true, 0, 0, {}, name, 0, std::move(arguments)});
    };
    const auto compare = [&](const char *op, Expression left, Expression right) {
        return std::make_shared<const BoundExpression>(BoundExpression{
            ExpressionKind::Compare, boolean, true, 0, 0, {}, op, 0, {std::move(left), std::move(right)}});
    };
    const auto choose = [](Expression test, Expression then, Expression otherwise) {
        return std::make_shared<const BoundExpression>(BoundExpression{
            ExpressionKind::Case, then->type, true, 0, 0, {}, {}, 0,
            {std::move(test), std::move(then), std::move(otherwise)}});
    };
    if (value->type.kind == TypeKind::Varchar) {
        auto trimmed = trim_cast_text(value);
        auto digits = scalar("ltrim", string, {trimmed, text("+-0")});
        auto negative = compare("=", scalar("left", string, {trimmed, integer_literal(1, '\0')}), text("-"));
        auto magnitude = choose(compare("=", digits, text("")), text("0"), digits);
        auto normalized = choose(std::move(negative), scalar("concat_operator", string, {text("-"), magnitude}), magnitude);
        auto valid = std::make_shared<const BoundExpression>(BoundExpression{
            ExpressionKind::And, boolean, true, 0, 0, {}, {}, 0,
            {scalar("is_integer_text", boolean, {trimmed}),
             compare("<=", scalar("length", {TypeKind::Integer}, {digits}), integer_literal(19, '\0'))}});
        value = cast_expression(choose(std::move(valid), std::move(normalized), null_expression(string)), wide);
    } else if (decimal && value->type.scale != 0) {
        const DataType integral{TypeKind::Decimal, value->type.precision, 0};
        value = cast_expression(scalar("trunc", integral, {value}), wide);
    } else {
        value = cast_expression(std::move(value), wide);
    }
    const auto bounds = [](TypeKind kind) -> std::pair<int64_t, int64_t> {
        switch (kind) {
        case TypeKind::TinyInt: return {INT8_MIN, INT8_MAX};
        case TypeKind::SmallInt: return {INT16_MIN, INT16_MAX};
        case TypeKind::Integer: return {INT32_MIN, INT32_MAX};
        default: return {INT64_MIN, INT64_MAX};
        }
    }(type.kind);
    auto outside = std::make_shared<const BoundExpression>(BoundExpression{
        ExpressionKind::Or, boolean, true, 0, 0, {}, {}, 0,
        {compare("<", value, cast_expression(integer_literal(bounds.first, 'L'), wide)),
         compare(">", value, cast_expression(integer_literal(bounds.second, 'L'), wide))}});
    return choose(std::move(outside), null_expression(type), cast_expression(value, type));
}

Expression integer_literal(int64_t value, char suffix) {
    auto expression = std::make_shared<BoundExpression>(*integer_expression(value));
    if (suffix == 'Y') {
        if (value < std::numeric_limits<int8_t>::min() || value > std::numeric_limits<int8_t>::max()) {
            throw std::invalid_argument("TINYINT literal out of range");
        }
        expression->type = {TypeKind::TinyInt};
    } else if (suffix == 'S') {
        if (value < std::numeric_limits<int16_t>::min() || value > std::numeric_limits<int16_t>::max()) {
            throw std::invalid_argument("SMALLINT literal out of range");
        }
        expression->type = {TypeKind::SmallInt};
    } else if (!suffix && value >= std::numeric_limits<int32_t>::min() &&
               value <= std::numeric_limits<int32_t>::max()) {
        expression->type = {TypeKind::Integer};
    }
    return expression;
}

} // namespace

std::optional<Statement> parse_next(std::string_view &sql, SessionOptions &options, const SessionViews &views) {
    if (!options.variable_substitute.value_or(true) || sql.find("${") == std::string_view::npos) {
        return Parser(sql, options, &views).next(sql);
    }
    const auto length = Parser(sql, options).statement_prefix();
    const auto original = sql.substr(0, length);
    if (original.find("${") == std::string_view::npos) return Parser(sql, options, &views).next(sql);
    std::vector<std::string_view> references;
    std::string expanded;
    const auto append = [&](std::string_view text) {
        constexpr size_t max_expanded_bytes = 1 << 20;
        if (text.size() > max_expanded_bytes - expanded.size()) {
            throw std::invalid_argument("Spark SQL variable expansion exceeds statement size limit");
        }
        expanded.append(text);
    };
    const auto substitute = [&](auto &&self, std::string_view text) -> void {
        for (;;) {
            const auto start = text.find("${");
            if (start == std::string_view::npos) {
                append(text);
                return;
            }
            const auto end = text.find_first_of("} \t\r\n\f\v", start + 2);
            if (end == std::string_view::npos || text[end] != '}' || end == start + 2) {
                append(text.substr(0, start + 2));
                text.remove_prefix(start + 2);
                continue;
            }
            append(text.substr(0, start));
            auto key = text.substr(start + 2, end - start - 2);
            const auto separator = key.find(':');
            if (separator != std::string_view::npos) {
                const auto prefix = key.substr(0, separator);
                if (prefix != "spark" && prefix != "sparkconf" && prefix != "hivevar" && prefix != "hiveconf") {
                    append(text.substr(start, end - start + 1));
                    text.remove_prefix(end + 1);
                    continue;
                }
                key.remove_prefix(separator + 1);
            }
            const auto custom = options.custom_settings.find(std::string(key));
            if (custom != options.custom_settings.end()) {
                if (references.size() >= 24 || std::find(references.begin(), references.end(), key) != references.end()) {
                    throw std::invalid_argument("cyclic or excessively nested Spark SQL variable substitution");
                }
                references.push_back(key);
                self(self, displayed_setting_value(key, custom->second));
                references.pop_back();
            } else if (key == binary_style_setting && options.binary_output_style) {
                append(*options.binary_output_style);
            } else if (key == timestamp_type_setting) {
                append(timestamp_type_name(options));
            } else {
                const auto setting = std::find_if(std::begin(session_settings), std::end(session_settings),
                    [key](const auto &entry) { return entry.name == key; });
                if (setting != std::end(session_settings)) {
                    append((options.*setting->value).value_or(setting->default_value) ? "true" : "false");
                } else {
                    append(displayed_setting_value(key, {}));
                }
            }
            text.remove_prefix(end + 1);
        }
    };
    substitute(substitute, original);
    std::string_view remaining = expanded;
    SessionOptions updated = options;
    auto statement = Parser(remaining, updated, &views).next(remaining);
    if (!remaining.empty()) {
        throw std::invalid_argument("Spark SQL variable substitution produced trailing SQL");
    }
    sql.remove_prefix(length);
    options = std::move(updated);
    return statement;
}

void skip_failed_statement(std::string_view &sql, const SessionOptions &options) {
    auto parsing_options = options;
    sql.remove_prefix(Parser(sql, parsing_options).statement_prefix());
    if (!sql.empty()) sql.remove_prefix(1); // statement_prefix stops at the unquoted separator.
}

namespace {

bool contains_aggregate(const Predicate &predicate) {
    const auto &value = predicate.value;
    if (const auto *projection = std::get_if<Projection>(&value)) return contains_aggregate(*projection);
    if (const auto *comparison = std::get_if<Comparison>(&value)) {
        return contains_aggregate(comparison->left) || contains_aggregate(comparison->right);
    }
    if (const auto *range = std::get_if<Between>(&value)) {
        return contains_aggregate(range->operand) || contains_aggregate(range->lower) ||
            contains_aggregate(range->upper);
    }
    if (const auto *membership = std::get_if<Membership>(&value)) {
        if (contains_aggregate(membership->operand)) return true;
        const auto *values = std::get_if<std::vector<Projection>>(&membership->candidates);
        return values && std::any_of(values->begin(), values->end(),
            [](const auto &item) { return contains_aggregate(item); });
    }
    return std::any_of(predicate.children.begin(), predicate.children.end(),
        [](const auto &item) { return contains_aggregate(item); });
}

bool contains_aggregate(const Projection &projection) {
    if (projection.aggregate_window) return false;
    if (projection.aggregate) return true;
    if (projection.predicate) return contains_aggregate(*projection.predicate);
    if (projection.cast_target || projection.arithmetic || projection.null_function || !projection.scalar_function.empty()) {
        return std::any_of(projection.arguments.begin(), projection.arguments.end(),
            [](const auto &argument) { return contains_aggregate(argument); });
    }
    if (!projection.conditional) return false;
    const auto &expression = *projection.conditional;
    if ((expression.operand && contains_aggregate(*expression.operand)) ||
        (expression.fallback && contains_aggregate(*expression.fallback))) return true;
    return std::any_of(expression.branches.begin(), expression.branches.end(), [](const auto &branch) {
        return (branch.result && contains_aggregate(*branch.result)) ||
            std::visit([](const auto &test) { return contains_aggregate(test); }, branch.test);
    });
}

bool same_expression(const Expression &left, const Expression &right) {
    return left == right || (left->kind == right->kind && left->type == right->type &&
        left->nullable == right->nullable && left->relation_id == right->relation_id &&
        left->column_id == right->column_id && left->qualifier == right->qualifier &&
        left->integer == right->integer && left->name == right->name &&
        left->children.size() == right->children.size() &&
        std::equal(left->children.begin(), left->children.end(), right->children.begin(), same_expression));
}

struct BlockOutput {
    std::vector<std::string> labels;
    std::vector<bool> void_columns;
};

// The CLI currently uses UTC. Freeze one instant for every query block,
// including VALUES cells and temporary views expanded into this statement.
Expression query_clock_literal(std::string_view function, std::optional<std::string> &timestamp) {
    if (!timestamp) {
        using namespace std::chrono;
        const auto instant = floor<microseconds>(system_clock::now());
        const auto seconds_part = floor<seconds>(instant);
        const auto utc_seconds = system_clock::to_time_t(seconds_part);
        std::tm utc{};
        char formatted[32];
        if (!gmtime_r(&utc_seconds, &utc) || !std::strftime(formatted, sizeof(formatted), "%Y-%m-%d %H:%M:%S", &utc)) {
            throw std::runtime_error("cannot format current Spark SQL query timestamp");
        }
        const auto fraction = duration_cast<microseconds>(instant - seconds_part).count();
        timestamp = std::string(formatted) + "." + std::to_string(1000000 + fraction).substr(1);
    }
    const auto kind = function == "current_date" ? TypeKind::Date :
        function == "localtimestamp" ? TypeKind::Timestamp : TypeKind::TimestampTz;
    auto text = kind == TypeKind::Date ? timestamp->substr(0, 10) :
        kind == TypeKind::TimestampTz ? *timestamp + "+00" : *timestamp;
    auto literal = std::make_shared<const BoundExpression>(BoundExpression{
        ExpressionKind::TextLiteral, {TypeKind::Varchar}, false, 0, 0, {}, std::move(text), 0, {}});
    return cast_expression(std::move(literal), {kind});
}

void bind_terminal(NativeQueryBlock &block, const Select &statement, const std::vector<BoundProjection> &outputs,
                   const std::function<Expression(const Column &, bool)> &resolve_input = {},
                   const std::function<Expression(const Projection &)> &resolve_expression = {});

void bind_select(NativeQuery &query, const Select &statement, const std::vector<SourceBinding> &bindings,
                 const std::vector<uint32_t> &block_ids,
                 const std::vector<BlockOutput> &outputs, std::vector<bool> &void_output_columns,
                 std::optional<std::string> &query_timestamp) {
    auto &block = query.native_blocks.emplace_back();
    block.distinct = statement.distinct;
    std::vector<const BlockOutput *> input_outputs_metadata;
    auto add_relation = [&](const Relation &relation) {
        if (std::any_of(block.inputs.begin(), block.inputs.end(),
                [&](const auto &input) { return input.alias == relation.alias; })) {
            throw std::invalid_argument("duplicate relation alias: " + relation.alias);
        }
        auto &input = block.inputs.emplace_back();
        input.alias = relation.alias;
        if (relation.query) {
            input.query = block_ids.at(relation.query);
            input.schema = query.native_blocks.at(input.query - 1).output_schema;
            input_outputs_metadata.push_back(&outputs.at(relation.query));
        } else {
            const auto binding = std::find_if(bindings.begin(), bindings.end(),
                [&](const auto &value) { return value.source_name == relation.source; });
            if (binding == bindings.end()) throw std::invalid_argument("missing source binding: " + relation.source);
            validate_source_binding(*binding);
            TableDefinition fixed({}, binding->source_schema);
            fixed.snapshot = binding->snapshot;
            const auto id = static_cast<uint32_t>(query.relational->relations.size() + 1);
            query.relational->relations.push_back({id, relation.source, relation.alias, std::move(fixed)});
            input.source = id;
            input.schema = binding->source_schema;
            input_outputs_metadata.push_back(nullptr);
        }
        block.joins.push_back({static_cast<uint32_t>(block.inputs.size()), 0, 0, NativeJoinKind::Inner, {}});
    };
    // The owned query contract uses conservative nullability across the whole
    // block, including ON references. Keep fixed source schemas untouched.
    std::vector<bool> null_extended(statement.joins.size() + 1);
    for (size_t i = 0; i < statement.joins.size(); ++i) {
        const auto kind = statement.joins[i].kind;
        if (kind == NativeJoinKind::Right || kind == NativeJoinKind::Full) {
            std::fill_n(null_extended.begin(), i + 1, true);
        }
        if (kind == NativeJoinKind::Left || kind == NativeJoinKind::Full) null_extended[i + 1] = true;
    }
    auto input_column = [&](size_t index, const std::string &name) -> Expression {
        const auto &input = block.inputs[index];
        auto value = bind_column(static_cast<uint32_t>(index + 1), input.alias, input.schema, name);
        if (!null_extended[index] || value->nullable) return value;
        auto extended = std::make_shared<BoundExpression>(*value);
        extended->nullable = true;
        return extended;
    };
    std::vector<BoundProjection> visible;
    auto input_label = [&](size_t index, size_t field) -> const std::string & {
        const auto *metadata = input_outputs_metadata.at(index);
        return metadata && !metadata->labels.empty() ? metadata->labels.at(field) : block.inputs[index].schema[field].name;
    };
    auto input_outputs = [&](size_t index) {
        std::vector<BoundProjection> outputs;
        const auto &schema = block.inputs[index].schema;
        for (size_t i = 0; i < schema.size(); ++i) {
            outputs.push_back({input_label(index, i), input_column(index, schema[i].name)});
        }
        return outputs;
    };
    auto find_visible = [](const std::vector<BoundProjection> &outputs, const std::string &name,
                           bool ignore_case = false) {
        std::optional<size_t> found;
        const auto lookup = ignore_case ? ascii_lower(name) : name;
        for (size_t i = 0; i < outputs.size(); ++i) {
            const auto &candidate = outputs[i].name;
            if ((ignore_case ? ascii_lower(candidate) : candidate) != lookup) continue;
            if (found) throw std::invalid_argument("ambiguous column: " + name);
            found = i;
        }
        return found;
    };
    auto find_column_ref = [&](const Column &ref, bool ignore_case = false) -> Expression {
        if (ref.qualifier.empty()) {
            const auto found = find_visible(visible, ref.name, ignore_case);
            return found ? visible[*found].expression : Expression{};
        }
        Expression found;
        const auto matches_name = [&](std::string_view left, std::string_view right) {
            return ignore_case ? ascii_lower(std::string(left)) == ascii_lower(std::string(right)) : left == right;
        };
        for (size_t i = 0; i < block.inputs.size(); ++i) {
            const auto &input = block.inputs[i];
            if (!matches_name(ref.qualifier, input.alias)) continue;
            for (size_t j = 0; j < input.schema.size(); ++j) {
                if (!matches_name(input_label(i, j), ref.name)) continue;
                if (found) throw std::invalid_argument("ambiguous column: " + ref.name);
                found = input_column(i, input.schema[j].name);
            }
        }
        return found;
    };
    auto visible_column_names = [&](bool qualified, size_t limit) {
        const auto quote = [](std::string_view name) {
            std::string result = "`";
            for (const char character : name) {
                if (character == '`') result += '`';
                result += character;
            }
            return result + '`';
        };
        std::string names;
        for (size_t i = 0; i < std::min(visible.size(), limit); ++i) {
            if (!names.empty()) names += ", ";
            const auto &output = visible[i];
            if (qualified && !output.expression->qualifier.empty()) {
                names += quote(output.expression->qualifier) + ".";
            }
            names += quote(output.name);
        }
        return names;
    };
    const auto resolve_bare_clock = [&](const Column &ref) -> Expression {
        if (!ref.qualifier.empty()) return {};
        const auto lower = ascii_lower(ref.name);
        if (lower != "current_timestamp" && lower != "current_date") return {};
        if (auto input = find_column_ref(ref, true)) return input;
        return query_clock_literal(lower, query_timestamp);
    };
    auto column = [&](const Column &ref) {
        auto found = find_column_ref(ref);
        if (!found) {
            if (auto clock = resolve_bare_clock(ref)) return clock;
            const auto message = "unknown column: " + ref.name +
                (ref.qualifier.empty() ? std::string{} : " (qualified by " + ref.qualifier + ")");
            const auto candidates = visible_column_names(!ref.qualifier.empty() || block.inputs.size() > 1, 5);
            if (candidates.empty()) {
                throw std::invalid_argument("42703: [UNRESOLVED_COLUMN.WITHOUT_SUGGESTION] " + message);
            }
            throw std::invalid_argument("42703: [UNRESOLVED_COLUMN.WITH_SUGGESTION] " + message +
                ". Visible columns: " + candidates);
        }
        return found;
    };
    std::set<Expression> void_results;
    auto is_void = [&](const Expression &value) -> bool {
        if (!value) return true;
        if (value->kind == ExpressionKind::Case || value->kind == ExpressionKind::Coalesce ||
            (value->kind == ExpressionKind::Scalar && value->name == "null_if")) {
            return void_results.count(value) != 0;
        }
        if (value->kind == ExpressionKind::Column && value->relation_id) {
            const auto index = value->relation_id - 1;
            const auto *metadata = input_outputs_metadata.at(index);
            if (!metadata) return false;
            const auto &schema = block.inputs.at(index).schema;
            const auto field = std::find_if(schema.begin(), schema.end(),
                [&](const auto &candidate) { return candidate.id == value->column_id; });
            return field != schema.end() && metadata->void_columns.at(field - schema.begin());
        }
        if (value->kind == ExpressionKind::Scalar && value->name == "__lemo_native_subquery") {
            const auto &subquery = block.subqueries.at(value->integer - 1);
            if (subquery.kind != NativeQuerySubqueryKind::Scalar) return false;
            const auto id = std::find(block_ids.begin(), block_ids.end(), subquery.query);
            return outputs.at(id - block_ids.begin()).void_columns.at(0);
        }
        return false;
    };
    auto promote_comparison = [&](Expression &left, Expression &right) {
        const auto numeric = [](TypeKind kind) {
            return signed_integer(kind) || floating_point(kind) || kind == TypeKind::Decimal;
        };
        if (is_void(left) || is_void(right)) return;
        const auto left_kind = left->type.kind;
        const auto right_kind = right->type.kind;
        if (widens_to_timestamp_ltz(left_kind, right_kind) ||
            widens_to_timestamp_ltz(right_kind, left_kind)) {
            const DataType common{TypeKind::TimestampTz};
            left = spark_cast(std::move(left), common);
            right = spark_cast(std::move(right), common);
            return;
        }
        if (left_kind == TypeKind::Varchar || right_kind == TypeKind::Varchar) {
            const auto other = left_kind == TypeKind::Varchar ? right_kind : left_kind;
            const auto &text = left_kind == TypeKind::Varchar ? left : right;
            const bool timestamp_literal = (other == TypeKind::Timestamp || other == TypeKind::TimestampTz) &&
                (text->kind == ExpressionKind::TextLiteral || text->kind == ExpressionKind::Null);
            if (numeric(other) || other == TypeKind::Boolean || other == TypeKind::Date ||
                other == TypeKind::Blob || timestamp_literal) {
                const DataType common{signed_integer(other) ? TypeKind::BigInt :
                    numeric(other) ? TypeKind::Double : other};
                left = spark_cast(std::move(left), common);
                right = spark_cast(std::move(right), common);
            }
            return;
        }
        if (!date_timestamp_pair(left_kind, right_kind) &&
            ((!floating_point(left_kind) && !floating_point(right_kind)) ||
             !numeric(left_kind) || !numeric(right_kind))) return;
        const auto common = spark_common_type(left->type, right->type);
        left = spark_cast(std::move(left), common);
        right = spark_cast(std::move(right), common);
    };
    auto bind_subquery = [&](const Subquery &subquery, Expression operand = {}) -> Expression {
        const auto child_id = block_ids.at(subquery.query);
        auto &child = query.native_blocks.at(child_id - 1);
        const bool scalar = subquery.kind == NativeQuerySubqueryKind::Scalar;
        const bool membership = subquery.kind == NativeQuerySubqueryKind::Any;
        if ((scalar || membership) && child.output_schema.size() != 1) {
            throw std::invalid_argument(scalar ? "scalar subquery must return exactly one column" :
                "IN subquery must return exactly one column");
        }
        Expression test;
        if (membership) {
            const auto &field = child.output_schema.front();
            if (!operand) operand = null_expression(field.type);
            Expression rhs = std::make_shared<const BoundExpression>(BoundExpression{
                ExpressionKind::Scalar, field.type, field.nullable, 0, 0, {},
                "__lemo_native_subquery_column", 1, {}});
            promote_comparison(operand, rhs);
            const auto nullable = operand->nullable || rhs->nullable;
            test = std::make_shared<const BoundExpression>(BoundExpression{
                ExpressionKind::Compare, {TypeKind::Boolean}, nullable, 0, 0, {},
                "=", 0,
                {std::move(operand), std::move(rhs)}});
        }
        child.parent = static_cast<uint32_t>(query.native_blocks.size());
        const auto type = scalar ? child.output_schema.front().type : DataType{TypeKind::Boolean};
        const bool nullable = scalar || bool(test);
        block.subqueries.push_back({subquery.kind, child_id, std::move(test)});
        return std::make_shared<const BoundExpression>(BoundExpression{
            ExpressionKind::Scalar, type, nullable, 0, 0, {}, "__lemo_native_subquery",
            static_cast<int64_t>(block.subqueries.size()), {}});
    };
    using ResolveOperand = std::function<Expression(const Projection &)>;
    auto resolve_nullable = [](const Projection &projection, const ResolveOperand &resolve) {
        return projection.untyped_null ? Expression{} : resolve(projection);
    };
    auto coerce_void = [&](Expression value, const DataType &type) {
        if (!value) return null_expression(type);
        return is_void(value) && value->type != type ? cast_expression(std::move(value), type) : value;
    };
    auto bind_arithmetic = [&](const Projection &projection, const ResolveOperand &resolve) {
        auto left = resolve_nullable(projection.arguments.at(0), resolve);
        auto right = resolve_nullable(projection.arguments.at(1), resolve);
        const auto operation = *projection.arithmetic;
        if (operation == Arithmetic::Divide || operation == Arithmetic::TryDivide) {
            if (is_void(left)) left.reset();
            if (is_void(right)) right.reset();
            return compose_arithmetic(operation, std::move(left), std::move(right));
        }
        const bool left_date = !is_void(left) && left->type.kind == TypeKind::Date;
        const bool right_date = !is_void(right) && right->type.kind == TypeKind::Date;
        if (left_date && is_void(right) && (operation == Arithmetic::Add || operation == Arithmetic::Subtract ||
                                            operation == Arithmetic::TryAdd || operation == Arithmetic::TrySubtract)) {
            right = coerce_void(std::move(right), {TypeKind::Integer});
        } else if (right_date && is_void(left) && (operation == Arithmetic::Add || operation == Arithmetic::TryAdd)) {
            left = coerce_void(std::move(left), {TypeKind::Integer});
        } else if (!is_void(left)) right = coerce_void(std::move(right), left->type);
        else if (!is_void(right)) left = coerce_void(std::move(left), right->type);
        else if (*projection.arithmetic == Arithmetic::IntegralDivide) {
            left = coerce_void(std::move(left), {TypeKind::BigInt});
            right = coerce_void(std::move(right), {TypeKind::BigInt});
        }
        return compose_arithmetic(*projection.arithmetic, std::move(left), std::move(right));
    };
    auto bind_coalesce = [&](const Projection &projection, const ResolveOperand &resolve) {
        std::vector<Expression> args;
        std::optional<DataType> type;
        for (const auto &argument : projection.arguments) {
            auto value = resolve_nullable(argument, resolve);
            if (!is_void(value)) type = type ? spark_value_common_type(*type, value->type) : value->type;
            args.push_back(std::move(value));
        }
        const auto result_type = type.value_or(DataType{TypeKind::Boolean});
        bool nullable = true;
        for (auto &value : args) {
            value = is_void(value) ? coerce_void(std::move(value), result_type) :
                spark_cast(std::move(value), result_type);
            nullable &= value->nullable;
        }
        auto result = std::make_shared<const BoundExpression>(BoundExpression{
            ExpressionKind::Coalesce, result_type, nullable, 0, 0, {}, {}, 0, std::move(args)});
        if (!type) void_results.insert(result);
        return result;
    };
    auto bind_null_function = [&](const Projection &projection, const ResolveOperand &resolve) {
        if (projection.null_function == NullFunction::Coalesce) return bind_coalesce(projection, resolve);
        auto left = resolve_nullable(projection.arguments.at(0), resolve);
        auto right = resolve_nullable(projection.arguments.at(1), resolve);
        const bool void_left = is_void(left);
        const auto type = !void_left ? left->type : !is_void(right) ? right->type : DataType{TypeKind::Boolean};
        auto comparison_left = left;
        auto comparison_right = right;
        promote_comparison(comparison_left, comparison_right);
        if (comparison_left != left || comparison_right != right) {
            auto equal = std::make_shared<const BoundExpression>(BoundExpression{
                ExpressionKind::Compare, {TypeKind::Boolean},
                comparison_left->nullable || comparison_right->nullable, 0, 0, {}, "=", 0,
                {std::move(comparison_left), std::move(comparison_right)}});
            return std::make_shared<const BoundExpression>(BoundExpression{
                ExpressionKind::Case, type, true, 0, 0, {}, {}, 0,
                {std::move(equal), null_expression(type), std::move(left)}});
        }
        left = coerce_void(std::move(left), type);
        right = coerce_void(std::move(right), type);
        auto result = std::make_shared<const BoundExpression>(BoundExpression{
            ExpressionKind::Scalar, type, true, 0, 0, {}, "null_if", 0, {std::move(left), std::move(right)}});
        if (void_left) void_results.insert(result);
        return result;
    };
    auto bind_extract = [](std::string_view field, Expression source, DataType result_type) {
        auto selector = std::make_shared<const BoundExpression>(BoundExpression{
            ExpressionKind::TextLiteral, {TypeKind::Varchar}, false, 0, 0, {}, std::string(field), 0, {}});
        return std::make_shared<const BoundExpression>(BoundExpression{
            ExpressionKind::Scalar, result_type, true, 0, 0, {}, "date_extract", 0,
            {std::move(selector), std::move(source)}});
    };
    const auto binary_substring = [&](Expression source, Expression position, Expression length) {
        const DataType blob{TypeKind::Blob}, text{TypeKind::Varchar}, wide{TypeKind::BigInt}, boolean{TypeKind::Boolean};
        const auto twice = [&](const Expression &value) {
            return compose_arithmetic(Arithmetic::Multiply, spark_cast(value, wide), integer_literal(2, 'L'));
        };
        const auto compare_position = [&](const char *operation, int32_t value) {
            return std::make_shared<const BoundExpression>(BoundExpression{
                ExpressionKind::Compare, boolean, position->nullable, 0, 0, {}, operation, 0,
                {position, integer_literal(value, 0)}});
        };
        const bool literal_position = position->kind == ExpressionKind::Integer;
        const bool literal_length = length->kind == ExpressionKind::Integer;
        if (literal_position && literal_length && position->integer == INT32_MIN) return source;
        Expression offset;
        if (literal_position) {
            const auto index = position->integer;
            offset = integer_literal(index == 0 ? 1 : 2 * index - (index > 0), 'L');
        } else {
            const auto one = integer_literal(1, 'L');
            auto doubled_position = twice(position);
            auto positive_offset = compose_arithmetic(Arithmetic::Subtract, doubled_position, one);
            offset = std::make_shared<const BoundExpression>(BoundExpression{
                ExpressionKind::Case, wide, position->nullable, 0, 0, {}, {}, 0,
                {compare_position("=", 0), one,
                 compare_position(">", 0), std::move(positive_offset), std::move(doubled_position)}});
        }
        auto hex = std::make_shared<const BoundExpression>(BoundExpression{
            ExpressionKind::Scalar, text, source->nullable, 0, 0, {}, "hex", 0, {source}});
        auto slice = std::make_shared<const BoundExpression>(BoundExpression{
            ExpressionKind::Scalar, text, true, 0, 0, {}, "substring", 0,
            {std::move(hex), std::move(offset), literal_length ? integer_literal(length->integer * 2, 'L') : twice(length)}});
        auto decoded = std::make_shared<const BoundExpression>(BoundExpression{
            ExpressionKind::Scalar, blob, true, 0, 0, {}, "unhex", 0, {std::move(slice)}});
        if (literal_position && literal_length) return decoded;
        // Spark ByteArray's signed INT remaining-length expression
        // overflows at INT_MIN and selects the entire byte array.
        auto length_is_null = std::make_shared<const BoundExpression>(BoundExpression{
            ExpressionKind::IsNull, boolean, false, 0, 0, {}, {}, 0, {std::move(length)}});
        return std::make_shared<const BoundExpression>(BoundExpression{
            ExpressionKind::Case, blob, true, 0, 0, {}, {}, 0,
            {std::move(length_is_null), null_expression(blob), compare_position("=", INT32_MIN),
             std::move(source), std::move(decoded)}});
    };
    auto bind_scalar_function = [&](const Projection &projection, const ResolveOperand &resolve) {
        if (projection.scalar_function == "current_timestamp" || projection.scalar_function == "current_date" ||
                projection.scalar_function == "localtimestamp") {
            return query_clock_literal(projection.scalar_function, query_timestamp);
        }
        if (projection.scalar_function == "row_constructor") {
            throw std::invalid_argument("row constructor results require a structured SQL type");
        }
        const auto function = projection.scalar_function;
        if (function == "isnan" || function == "nanvl") {
            const bool test_only = function == "isnan";
            const DataType boolean{TypeKind::Boolean};
            auto left = resolve_nullable(projection.arguments[0], resolve);
            auto right = test_only ? Expression{} : resolve_nullable(projection.arguments[1], resolve);
            const auto accepts = [&](const Expression &value) {
                if (is_void(value)) return true;
                const auto kind = value->type.kind;
                return floating_point(kind) || signed_integer(kind) || kind == TypeKind::Decimal ||
                    kind == TypeKind::Varchar;
            };
            if (!accepts(left) || !accepts(right)) throw std::invalid_argument("NaN function requires numeric or STRING operands");
            const bool keep_float = !is_void(left) && left->type.kind == TypeKind::Float &&
                (is_void(right) || right->type.kind == TypeKind::Float);
            const DataType type{keep_float ? TypeKind::Float : TypeKind::Double};
            left = is_void(left) ? coerce_void(std::move(left), type) : spark_cast(std::move(left), type);
            auto nan = std::make_shared<const BoundExpression>(BoundExpression{
                ExpressionKind::DoubleLiteral, type, false, 0, 0, {}, "NaN", 0, {}});
            auto is_nan = std::make_shared<const BoundExpression>(BoundExpression{
                ExpressionKind::Compare, boolean, left->nullable, 0, 0, {}, "=", 0, {left, std::move(nan)}});
            if (test_only) {
                auto otherwise = std::make_shared<const BoundExpression>(BoundExpression{
                    ExpressionKind::BooleanLiteral, boolean, false, 0, 0, {}, {}, false, {}});
                return std::make_shared<const BoundExpression>(BoundExpression{
                    ExpressionKind::Coalesce, boolean, false, 0, 0, {}, {}, 0,
                    {std::move(is_nan), std::move(otherwise)}});
            }
            right = is_void(right) ? coerce_void(std::move(right), type) : spark_cast(std::move(right), type);
            const bool nullable = left->nullable || right->nullable;
            return std::make_shared<const BoundExpression>(BoundExpression{
                ExpressionKind::Case, type, nullable, 0, 0, {}, {}, 0,
                {std::move(is_nan), std::move(right), std::move(left)}});
        }
        if (function == "nullifzero" || function == "zeroifnull") {
            const DataType integer{TypeKind::Integer};
            auto input = resolve_nullable(projection.arguments.front(), resolve);
            auto zero = integer_literal(0, 0);
            const bool untyped = is_void(input);
            auto type = untyped ? integer : input->type;
            if (function == "zeroifnull") {
                type = type.kind == TypeKind::Varchar ? DataType{TypeKind::BigInt} : spark_common_type(type, integer);
                input = untyped ? coerce_void(std::move(input), type) : spark_cast(std::move(input), type);
                return std::make_shared<const BoundExpression>(BoundExpression{
                    ExpressionKind::Coalesce, type, false, 0, 0, {}, {}, 0,
                    {std::move(input), spark_cast(std::move(zero), type)}});
            }
            input = coerce_void(std::move(input), type);
            auto comparable = input;
            promote_comparison(comparable, zero);
            auto is_zero = std::make_shared<const BoundExpression>(BoundExpression{
                ExpressionKind::Compare, {TypeKind::Boolean}, comparable->nullable, 0, 0, {}, "=", 0,
                {std::move(comparable), std::move(zero)}});
            auto result = std::make_shared<const BoundExpression>(BoundExpression{
                ExpressionKind::Case, type, true, 0, 0, {}, {}, 0,
                {std::move(is_zero), null_expression(type), std::move(input)}});
            if (untyped) void_results.insert(result);
            return result;
        }
        if (function == "typeof") {
            const auto value = resolve_nullable(projection.arguments.front(), resolve);
            return std::make_shared<const BoundExpression>(BoundExpression{
                ExpressionKind::TextLiteral, {TypeKind::Varchar}, false, 0, 0, {},
                is_void(value) ? "void" : spark_type_name(value->type), 0, {}});
        }
        const auto math_argument = [&](const Projection &argument) {
            const DataType real{TypeKind::Double};
            auto value = coerce_void(resolve_nullable(argument, resolve), real);
            const auto kind = value->type.kind;
            if (!signed_integer(kind) && !floating_point(kind) && kind != TypeKind::Decimal && kind != TypeKind::Varchar) {
                throw std::invalid_argument(std::string(function) + " requires a numeric operand");
            }
            return spark_cast(std::move(value), real);
        };
        if (function == "floor" || function == "ceil") {
            const DataType wide{TypeKind::BigInt};
            const DataType real{TypeKind::Double};
            const DataType boolean{TypeKind::Boolean};
            auto value = resolve_nullable(projection.arguments.front(), resolve);
            const bool untyped = is_void(value);
            value = coerce_void(std::move(value), real);
            const auto type = value->type;
            if (projection.arguments.size() == 2) {
                const auto &scale_expression = projection.arguments[1].literal;
                constexpr const char *scale_error = "42K08: [NON_FOLDABLE_ARGUMENT] rounding scale requires a constant INT";
                if (!scale_expression || scale_expression->type.kind != TypeKind::Integer) {
                    throw std::invalid_argument(scale_error);
                }
                const auto scale = fold_slice_integer(scale_expression, scale_error);
                auto input_type = decimal_integer_type(type);
                if (untyped || type.kind == TypeKind::Varchar) input_type = {TypeKind::Decimal, 38, 18};
                else if (type.kind == TypeKind::Float) input_type = {TypeKind::Decimal, 14, 7};
                else if (type.kind == TypeKind::Double) input_type = {TypeKind::Decimal, 30, 15};
                if (input_type.kind != TypeKind::Decimal) {
                    throw std::invalid_argument("rounding with scale requires a numeric operand");
                }
                value = floating_point(type.kind) ? cast_expression(std::move(value), input_type) :
                    spark_cast(std::move(value), input_type);
                const auto output_scale = scale < 0 ? 0u : std::min(input_type.scale, static_cast<uint32_t>(scale));
                const auto integral = input_type.precision - input_type.scale + 1;
                const auto precision = scale < 0 ? std::max(integral, static_cast<uint32_t>(1 - scale)) :
                    integral + output_scale;
                const DataType output{TypeKind::Decimal, std::min(precision, 38u), output_scale};
                const bool ceiling = function == "ceil";
                if (scale < -37) {
                    // At this scale any nonzero rounded result is outside DECIMAL(38,0).
                    auto zero = std::make_shared<const BoundExpression>(BoundExpression{
                        ExpressionKind::DecimalLiteral, input_type, false, 0, 0, {}, "0", 0, {}});
                    auto away_from_zero = std::make_shared<const BoundExpression>(BoundExpression{
                        ExpressionKind::Compare, boolean, true, 0, 0, {}, ceiling ? ">" : "<", 0, {value, zero}});
                    auto input_is_null = std::make_shared<const BoundExpression>(BoundExpression{
                        ExpressionKind::IsNull, boolean, false, 0, 0, {}, {}, 0, {std::move(value)}});
                    auto overflowing_text = std::make_shared<const BoundExpression>(BoundExpression{
                        ExpressionKind::TextLiteral, {TypeKind::Varchar}, false, 0, 0, {},
                        "1" + std::string(38, '0'), 0, {}});
                    return std::make_shared<const BoundExpression>(BoundExpression{
                        ExpressionKind::Case, output, true, 0, 0, {}, {}, 0,
                        {std::move(input_is_null), null_expression(output), std::move(away_from_zero),
                         spark_cast(std::move(overflowing_text), output), cast_expression(std::move(zero), output)}});
                }
                if (scale >= input_type.scale) return cast_expression(std::move(value), output);
                auto truncated = std::make_shared<const BoundExpression>(BoundExpression{
                    ExpressionKind::Scalar, {TypeKind::Decimal, 38, 0}, true, 0, 0, {}, "trunc", 0,
                    {value, integer_literal(scale, 0)}});
                auto adjust = std::make_shared<const BoundExpression>(BoundExpression{
                    ExpressionKind::Compare, boolean, true, 0, 0, {}, ceiling ? ">" : "<", 0,
                    {std::move(value), cast_expression(truncated, input_type)}});
                const auto step = scale <= 0 ? "1" + std::string(static_cast<size_t>(-scale), '0') :
                    "0." + std::string(static_cast<size_t>(scale - 1), '0') + "1";
                const DataType step_type{TypeKind::Decimal,
                    static_cast<uint32_t>(scale < 0 ? 1 - scale : 1 + scale), output_scale};
                auto unit = std::make_shared<const BoundExpression>(BoundExpression{
                    ExpressionKind::DecimalLiteral, step_type, false, 0, 0, {}, step, 0, {}});
                auto rounded = std::make_shared<const BoundExpression>(BoundExpression{
                    ceiling ? ExpressionKind::Add : ExpressionKind::Subtract, {TypeKind::Decimal, 38, 0},
                    true, 0, 0, {}, {}, 0, {truncated, std::move(unit)}});
                return std::make_shared<const BoundExpression>(BoundExpression{
                    ExpressionKind::Case, output, true, 0, 0, {}, {}, 0,
                    {std::move(adjust), cast_expression(std::move(rounded), output),
                     cast_expression(std::move(truncated), output)}});
            }
            if (signed_integer(type.kind)) return spark_cast(std::move(value), wide);
            const auto round = [&](Expression operand, DataType result_type) {
                return std::make_shared<const BoundExpression>(BoundExpression{
                    ExpressionKind::Scalar, result_type, true, 0, 0, {}, std::string(function), 0, {std::move(operand)}});
            };
            if (type.kind == TypeKind::Decimal) {
                if (!type.scale) return value;
                return cast_expression(round(std::move(value), {TypeKind::Decimal, 38, 0}),
                                       {TypeKind::Decimal, type.precision - type.scale + 1, 0});
            }
            if (!floating_point(type.kind) && type.kind != TypeKind::Varchar) {
                throw std::invalid_argument(std::string(function) + " requires a numeric operand");
            }
            value = spark_cast(std::move(value), real);
            const auto compare = [&](const char *op, const char *text) {
                auto bound = std::make_shared<const BoundExpression>(BoundExpression{
                    ExpressionKind::DoubleLiteral, real, false, 0, 0, {}, text, 0, {}});
                return std::make_shared<const BoundExpression>(BoundExpression{
                    ExpressionKind::Compare, boolean, true, 0, 0, {}, op, 0, {value, std::move(bound)}});
            };
            return std::make_shared<const BoundExpression>(BoundExpression{
                ExpressionKind::Case, wide, true, 0, 0, {}, {},
                0, {compare("=", "NaN"), integer_expression(0),
                    compare(">=", "9223372036854775808"), integer_expression(INT64_MAX),
                    compare("<=", "-9223372036854775808"), integer_expression(INT64_MIN),
                    cast_expression(round(value, real), wide)}});
        }
        if (function == "log_with_base" || function == "pow") {
            const DataType real{TypeKind::Double};
            const DataType boolean{TypeKind::Boolean};
            const auto base = math_argument(projection.arguments[0]);
            const auto value = math_argument(projection.arguments[1]);
            const auto literal = [&](const char *text) {
                return std::make_shared<const BoundExpression>(BoundExpression{
                    ExpressionKind::DoubleLiteral, real, false, 0, 0, {}, text, 0, {}});
            };
            const auto compare = [&](const Expression &operand, const char *op, const char *text) {
                return std::make_shared<const BoundExpression>(BoundExpression{
                    ExpressionKind::Compare, boolean, true, 0, 0, {}, op, 0, {operand, literal(text)}});
            };
            const auto is_null = [&](const Expression &operand) {
                return std::make_shared<const BoundExpression>(BoundExpression{
                    ExpressionKind::IsNull, boolean, false, 0, 0, {}, {}, 0, {operand}});
            };
            if (function == "pow") {
                const auto absolute = [&](const Expression &operand) {
                    return std::make_shared<const BoundExpression>(BoundExpression{
                        ExpressionKind::Scalar, real, true, 0, 0, {}, "abs", 0, {operand}});
                };
                auto infinite_unit = std::make_shared<const BoundExpression>(BoundExpression{
                    ExpressionKind::And, boolean, true, 0, 0, {}, {}, 0,
                    {compare(absolute(base), "=", "1"), compare(absolute(value), "=", "Infinity")}});
                auto power = std::make_shared<const BoundExpression>(BoundExpression{
                    ExpressionKind::Scalar, real, true, 0, 0, {}, "pow", 0, {base, value}});
                return std::make_shared<const BoundExpression>(BoundExpression{
                    ExpressionKind::Case, real, true, 0, 0, {}, {}, 0,
                    {is_null(base), null_expression(real), compare(value, "=", "NaN"), literal("NaN"),
                     std::move(infinite_unit), literal("NaN"), std::move(power)}});
            }
            const auto log = [&](const Expression &operand) {
                return std::make_shared<const BoundExpression>(BoundExpression{
                    ExpressionKind::Scalar, real, true, 0, 0, {}, "ln", 0, {operand}});
            };
            auto ratio = std::make_shared<const BoundExpression>(BoundExpression{
                ExpressionKind::Divide, real, true, 0, 0, {}, {}, 0, {log(value), log(base)}});
            auto unit_base = std::make_shared<const BoundExpression>(BoundExpression{
                ExpressionKind::Case, real, false, 0, 0, {}, {}, 0,
                {compare(value, "=", "1"), literal("NaN"), compare(value, "=", "NaN"), literal("NaN"),
                 compare(value, "<", "1"), literal("-Infinity"), literal("Infinity")}});
            return std::make_shared<const BoundExpression>(BoundExpression{
                ExpressionKind::Case, real, true, 0, 0, {}, {}, 0,
                {is_null(base), null_expression(real), is_null(value), null_expression(real),
                 compare(base, "<=", "0"), null_expression(real), compare(value, "<=", "0"), null_expression(real),
                 compare(base, "=", "1"), std::move(unit_base), std::move(ratio)}});
        }
        if (function == "abs" || function == "positive" || function == "negative") {
            auto value = coerce_void(resolve_nullable(projection.arguments.front(), resolve), {TypeKind::Double});
            if (value->type.kind == TypeKind::Varchar) value = spark_cast(std::move(value), {TypeKind::Double});
            const auto type = value->type;
            if (!signed_integer(type.kind) && !floating_point(type.kind) && type.kind != TypeKind::Decimal) {
                const auto name = function == "abs" ? "ABS" : function == "positive" ? "POSITIVE" : "NEGATIVE";
                throw std::invalid_argument(std::string(name) + " requires a numeric operand");
            }
            if (function == "positive") return value;
            if (function == "negative") {
                const auto literal_kind = floating_point(type.kind) ? ExpressionKind::DoubleLiteral :
                    type.kind == TypeKind::Decimal ? ExpressionKind::DecimalLiteral : ExpressionKind::Integer;
                const auto factor_type = type.kind == TypeKind::Decimal ? DataType{TypeKind::Decimal, 1, 0} : type;
                const auto factor = std::make_shared<const BoundExpression>(BoundExpression{
                    literal_kind, factor_type, false, 0, 0, {}, literal_kind == ExpressionKind::Integer ? "" : "-1",
                    literal_kind == ExpressionKind::Integer ? -1 : 0, {}});
                const auto product_type = type.kind == TypeKind::Decimal ? DataType{TypeKind::Decimal, 38, 0} : type;
                auto product = std::make_shared<const BoundExpression>(BoundExpression{
                    ExpressionKind::Multiply, product_type, true, 0, 0, {}, {}, 0,
                    {std::move(value), factor}});
                if (type.kind != TypeKind::Decimal) return product;
                return std::make_shared<const BoundExpression>(BoundExpression{
                    ExpressionKind::Cast, type, product->nullable, 0, 0, {}, {}, 0, {std::move(product)}});
            }
            return std::make_shared<const BoundExpression>(BoundExpression{
                ExpressionKind::Scalar, type, true, 0, 0, {}, "abs", 0, {std::move(value)}});
        }
        if (function == "DEGREES" || function == "RADIANS") {
            const DataType real{TypeKind::Double};
            auto value = math_argument(projection.arguments.front());
            const auto multiplier = std::make_shared<const BoundExpression>(BoundExpression{
                ExpressionKind::DoubleLiteral, real, false, 0, 0, {},
                function == "DEGREES" ? "57.29577951308232" : "0.017453292519943295", 0, {}});
            return std::make_shared<const BoundExpression>(BoundExpression{
                ExpressionKind::Multiply, real, value->nullable, 0, 0, {}, {}, 0,
                {std::move(value), multiplier}});
        }
        if (function == "FACTORIAL") {
            const DataType integer{TypeKind::Integer}, wide{TypeKind::BigInt}, boolean{TypeKind::Boolean};
            auto value = coerce_void(resolve_nullable(projection.arguments.front(), resolve), integer);
            if (!signed_integer(value->type.kind) && value->type.kind != TypeKind::Varchar) {
                throw std::invalid_argument("FACTORIAL requires an integral or STRING argument");
            }
            value = spark_cast(std::move(value), integer);
            std::vector<Expression> branches;
            int64_t factorial = 1;
            for (int n = 0; n <= 20; ++n) {
                if (n != 0) factorial *= n;
                branches.push_back(std::make_shared<const BoundExpression>(BoundExpression{
                    ExpressionKind::Compare, boolean, value->nullable, 0, 0, {}, "=",
                    0, {value, integer_literal(n, 0)}}));
                branches.push_back(integer_literal(factorial, 'L'));
            }
            branches.push_back(null_expression(wide));
            return std::make_shared<const BoundExpression>(BoundExpression{
                ExpressionKind::Case, wide, true, 0, 0, {}, {}, 0, std::move(branches)});
        }
        if (function == "RINT") {
            const DataType real{TypeKind::Double}, boolean{TypeKind::Boolean};
            auto value = math_argument(projection.arguments.front());
            const auto literal = [&](const char *number) {
                return std::make_shared<const BoundExpression>(BoundExpression{
                    ExpressionKind::DoubleLiteral, real, false, 0, 0, {}, number, 0, {}});
            };
            const auto compare = [&](Expression left, const char *operation, Expression right) {
                return std::make_shared<const BoundExpression>(BoundExpression{
                    ExpressionKind::Compare, boolean, left->nullable || right->nullable, 0, 0, {}, operation, 0,
                    {std::move(left), std::move(right)}});
            };
            auto magnitude = std::make_shared<const BoundExpression>(BoundExpression{
                ExpressionKind::Scalar, real, true, 0, 0, {}, "abs", 0, {value}});
            const auto threshold = literal("4503599627370496");
            const auto zero = literal("0.0");
            // StrictMath.rint adds 2^52 to make the unit in the last place
            // one, then subtracts it exactly and restores the input sign.
            auto rounded = compose_arithmetic(Arithmetic::Subtract,
                compose_arithmetic(Arithmetic::Add, threshold, magnitude), threshold);
            auto negative = compose_arithmetic(Arithmetic::Multiply, rounded, literal("-1.0"));
            auto signed_result = std::make_shared<const BoundExpression>(BoundExpression{
                ExpressionKind::Case, real, true, 0, 0, {}, {}, 0,
                {compare(value, "<", zero), std::move(negative), std::move(rounded)}});
            return std::make_shared<const BoundExpression>(BoundExpression{
                ExpressionKind::Case, real, true, 0, 0, {}, {}, 0,
                {compare(value, "=", zero), value, compare(magnitude, "<", threshold),
                 std::move(signed_result), std::move(value)}});
        }
        const bool logarithm = function == "ln" || function == "log10";
        if (function == "sign" || function == "sqrt" || function == "cbrt" || function == "exp" || logarithm) {
            const DataType real{TypeKind::Double};
            const DataType boolean{TypeKind::Boolean};
            auto value = math_argument(projection.arguments.front());
            if (function != "sign") {
                auto result = std::make_shared<const BoundExpression>(BoundExpression{
                    ExpressionKind::Scalar, real, true, 0, 0, {}, std::string(function), 0, {value}});
                if (function != "sqrt" && !logarithm) return result;
                auto zero = std::make_shared<const BoundExpression>(BoundExpression{
                    ExpressionKind::DoubleLiteral, real, false, 0, 0, {}, "0", 0, {}});
                auto outside_domain = std::make_shared<const BoundExpression>(BoundExpression{
                    ExpressionKind::Compare, boolean, true, 0, 0, {}, logarithm ? "<=" : "<", 0,
                    {std::move(value), std::move(zero)}});
                Expression fallback = logarithm ? null_expression(real) : std::make_shared<const BoundExpression>(BoundExpression{
                    ExpressionKind::DoubleLiteral, real, false, 0, 0, {}, "NaN", 0, {}});
                return std::make_shared<const BoundExpression>(BoundExpression{
                    ExpressionKind::Case, real, true, 0, 0, {}, {}, 0,
                    {std::move(outside_domain), std::move(fallback), std::move(result)}});
            }
            const auto equal_to = [&](const char *text) {
                auto literal = std::make_shared<const BoundExpression>(BoundExpression{
                    ExpressionKind::DoubleLiteral, real, false, 0, 0, {}, text, 0, {}});
                return std::make_shared<const BoundExpression>(BoundExpression{
                    ExpressionKind::Compare, boolean, true, 0, 0, {}, "=", 0, {value, std::move(literal)}});
            };
            auto sign = std::make_shared<const BoundExpression>(BoundExpression{
                ExpressionKind::Scalar, {TypeKind::TinyInt}, true, 0, 0, {}, "sign", 0, {value}});
            auto special = std::make_shared<const BoundExpression>(BoundExpression{
                ExpressionKind::Or, boolean, true, 0, 0, {}, {}, 0, {equal_to("0"), equal_to("NaN")}});
            return std::make_shared<const BoundExpression>(BoundExpression{
                ExpressionKind::Case, real, true, 0, 0, {}, {}, 0,
                {std::move(special), std::move(value), cast_expression(std::move(sign), real)}});
        }
        if (function == "make_date") {
            const DataType integer{TypeKind::Integer};
            std::vector<Expression> arguments;
            bool nullable = false;
            for (const auto &argument : projection.arguments) {
                auto value = coerce_void(resolve_nullable(argument, resolve), integer);
                if (!signed_integer(value->type.kind) && value->type.kind != TypeKind::Varchar) {
                    throw std::invalid_argument("MAKE_DATE requires integral or STRING operands");
                }
                value = spark_cast(spark_cast(std::move(value), integer), {TypeKind::BigInt});
                nullable = nullable || value->nullable;
                arguments.push_back(std::move(value));
            }
            return std::make_shared<const BoundExpression>(BoundExpression{
                ExpressionKind::Scalar, {TypeKind::Date}, nullable, 0, 0, {}, "make_date", 0, std::move(arguments)});
        }
        if (function == "ADD_MONTHS") {
            const DataType date{TypeKind::Date};
            const DataType integer{TypeKind::Integer};
            const DataType wide{TypeKind::BigInt};
            const DataType real{TypeKind::Double};
            const DataType extracted_type{TypeKind::Decimal, 38, 0};
            auto value = spark_cast(coerce_void(resolve_nullable(projection.arguments[0], resolve), date), date);
            auto months = coerce_void(resolve_nullable(projection.arguments[1], resolve), integer);
            if (!signed_integer(months->type.kind) && months->type.kind != TypeKind::Varchar) {
                throw std::invalid_argument("ADD_MONTHS requires an integral or STRING month count");
            }
            months = spark_cast(spark_cast(std::move(months), integer), wide);
            const auto extract = [&](std::string_view field, const Expression &source) {
                return cast_expression(bind_extract(field, source, extracted_type), wide);
            };
            const auto one = integer_literal(1, 'L');
            const auto twelve = integer_literal(12, 'L');
            auto year_month = compose_arithmetic(Arithmetic::Multiply, extract("year", value), twelve);
            auto month_index = compose_arithmetic(Arithmetic::Subtract, extract("month", value), one);
            auto absolute_month = compose_arithmetic(Arithmetic::Add,
                compose_arithmetic(Arithmetic::Add, std::move(year_month), std::move(month_index)),
                std::move(months));
            // The DATE day count and INT month offset keep the month index
            // within 32-bit magnitude plus about 71 million months. DOUBLE
            // division by 12 cannot round a non-integral quotient to an integer.
            auto year_fraction = std::make_shared<const BoundExpression>(BoundExpression{
                ExpressionKind::Divide, real, true, 0, 0, {}, {}, 0,
                {spark_cast(absolute_month, real), spark_cast(twelve, real)}});
            auto whole_year = std::make_shared<const BoundExpression>(BoundExpression{
                ExpressionKind::Scalar, real, true, 0, 0, {}, "floor", 0, {std::move(year_fraction)}});
            auto year = cast_expression(std::move(whole_year), wide);
            auto year_start = compose_arithmetic(Arithmetic::Multiply, year, twelve);
            auto month = compose_arithmetic(Arithmetic::Add,
                compose_arithmetic(Arithmetic::Subtract, std::move(absolute_month), std::move(year_start)), one);
            const auto make_date = [&](Expression day) {
                return std::make_shared<const BoundExpression>(BoundExpression{
                    ExpressionKind::Scalar, date, true, 0, 0, {}, "make_date", 0, {year, month, std::move(day)}});
            };
            auto last = std::make_shared<const BoundExpression>(BoundExpression{
                ExpressionKind::Scalar, date, true, 0, 0, {}, "last_day", 0, {make_date(one)}});
            auto day = std::make_shared<const BoundExpression>(BoundExpression{
                ExpressionKind::Scalar, wide, true, 0, 0, {}, "least", 0,
                {extract("day", value), extract("day", last)}});
            return make_date(std::move(day));
        }
        if (function == "TRUNC_DATE") {
            const DataType date{TypeKind::Date};
            const DataType text{TypeKind::Varchar};
            const DataType integer{TypeKind::Integer};
            const DataType wide{TypeKind::BigInt};
            const DataType extracted_type{TypeKind::Decimal, 38, 0};
            auto value = spark_cast(coerce_void(resolve_nullable(projection.arguments[0], resolve), date), date);
            auto format = spark_cast(coerce_void(resolve_nullable(projection.arguments[1], resolve), text), text);
            format = std::make_shared<const BoundExpression>(BoundExpression{
                ExpressionKind::Scalar, text, format->nullable, 0, 0, {}, "upper", 0, {format}});
            const auto one = integer_literal(1, 0);
            const auto extract_integer = [&](std::string_view field) {
                return cast_expression(bind_extract(field, value, extracted_type), integer);
            };
            const auto first_day = [&](Expression month) {
                return std::make_shared<const BoundExpression>(BoundExpression{
                    ExpressionKind::Scalar, date, value->nullable, 0, 0, {}, "make_date", 0,
                    {spark_cast(extract_integer("year"), wide), spark_cast(std::move(month), wide),
                     spark_cast(one, wide)}});
            };
            std::vector<Expression> branches;
            const auto append = [&](std::initializer_list<const char *> units, Expression result) {
                std::vector<Expression> arguments{format};
                for (const auto *unit : units) {
                    arguments.push_back(std::make_shared<const BoundExpression>(BoundExpression{
                        ExpressionKind::TextLiteral, text, false, 0, 0, {}, unit, 0, {}}));
                }
                branches.push_back(std::make_shared<const BoundExpression>(BoundExpression{
                    ExpressionKind::Scalar, {TypeKind::Boolean}, format->nullable, 0, 0, {}, "in", 0,
                    std::move(arguments)}));
                branches.push_back(std::move(result));
            };
            append({"YEAR", "YYYY", "YY"}, first_day(one));
            append({"MONTH", "MON", "MM"}, first_day(extract_integer("month")));
            auto quarter_end_month = compose_arithmetic(Arithmetic::Multiply,
                extract_integer("quarter"), integer_literal(3, 0));
            append({"QUARTER"}, first_day(compose_arithmetic(
                Arithmetic::Subtract, std::move(quarter_end_month), integer_literal(2, 0))));
            auto weekday = compose_arithmetic(Arithmetic::Subtract, extract_integer("isodow"), one);
            append({"WEEK"}, date_shift_expression(value, std::move(weekday), true));
            branches.push_back(null_expression(date));
            return std::make_shared<const BoundExpression>(BoundExpression{
                ExpressionKind::Case, date, true, 0, 0, {}, {}, 0, std::move(branches)});
        }
        if (function == "last_day" || function == "to_date") {
            const DataType date{TypeKind::Date};
            auto value = spark_cast(coerce_void(resolve_nullable(projection.arguments.front(), resolve), date), date);
            if (function == "to_date") return value;
            return std::make_shared<const BoundExpression>(BoundExpression{
                ExpressionKind::Scalar, date, value->nullable, 0, 0, {}, "last_day", 0, {value}});
        }
        if (function == "LOWER" || function == "UPPER" || function == "reverse_codepoints") {
            const DataType string{TypeKind::Varchar};
            auto value = spark_cast(coerce_void(resolve_nullable(projection.arguments.front(), resolve), string), string);
            return std::make_shared<const BoundExpression>(BoundExpression{
                ExpressionKind::Scalar, string, value->nullable, 0, 0, {},
                ascii_lower(std::string(function)), 0, {value}});
        }
        if (function == "find_in_set") {
            const DataType string{TypeKind::Varchar};
            const auto text = [&](size_t index) {
                return spark_cast(coerce_void(resolve_nullable(projection.arguments[index], resolve), string), string);
            };
            auto word = text(0);
            auto set = text(1);
            return std::make_shared<const BoundExpression>(BoundExpression{
                ExpressionKind::Scalar, {TypeKind::Integer}, word->nullable || set->nullable,
                0, 0, {}, "find_in_set", 0, {word, set}});
        }
        if (function == "to_binary" || function == "try_to_binary") {
            const DataType text{TypeKind::Varchar}, binary{TypeKind::Blob};
            auto input = spark_cast(coerce_void(resolve_nullable(projection.arguments.front(), resolve), text), text);
            const bool attempt = function == "try_to_binary";
            std::string format = "hex";
            if (projection.arguments.size() == 2) {
                const auto argument = resolve_nullable(projection.arguments[1], resolve);
                if (is_void(argument) || (argument->kind == ExpressionKind::Null && argument->type == text)) {
                    return null_expression(binary);
                }
                if (argument->kind == ExpressionKind::Column) {
                    throw std::invalid_argument("42K09: [DATATYPE_MISMATCH.NON_FOLDABLE_INPUT] "
                        "binary conversion requires a foldable STRING format");
                }
                if (argument->kind == ExpressionKind::Integer && signed_integer(argument->type.kind)) {
                    // The implicit STRING conversion cannot produce a supported format from an integer.
                    format = std::to_string(argument->integer);
                } else if (argument->kind != ExpressionKind::TextLiteral) {
                    if (projection.arguments[1].literal && argument->type.kind != TypeKind::Varchar) {
                        throw std::invalid_argument("42K09: [DATATYPE_MISMATCH.INVALID_ARG_VALUE] "
                            "binary conversion format must be a STRING");
                    }
                    throw std::invalid_argument("binary conversion currently requires a STRING format literal");
                } else {
                    format = ascii_lower(argument->name);
                }
            }
            if (format == "utf-8" || format == "utf8") return spark_cast(std::move(input), binary);
            if (format == "hex" && attempt) {
                return std::make_shared<const BoundExpression>(BoundExpression{
                    ExpressionKind::Scalar, binary, true, 0, 0, {}, "unhex", 0, {std::move(input)}});
            }
            if (format == "hex" || format == "base64") {
                throw std::invalid_argument("binary conversion does not support this decoding mode yet");
            }
            if (attempt) return null_expression(binary);
            throw std::invalid_argument("42K09: [DATATYPE_MISMATCH.INVALID_ARG_VALUE] "
                "TO_BINARY format must be HEX, UTF-8, UTF8 or BASE64");
        }
        if (function == "encode") {
            const DataType text{TypeKind::Varchar}, binary{TypeKind::Blob};
            auto input = spark_cast(coerce_void(resolve_nullable(projection.arguments[0], resolve), text), text);
            const auto charset = resolve_nullable(projection.arguments[1], resolve);
            if (is_void(charset) || charset->kind == ExpressionKind::Null) return null_expression(binary);
            if (charset->kind != ExpressionKind::TextLiteral || ascii_lower(charset->name) != "utf-8") {
                throw std::invalid_argument("ENCODE requires a UTF-8 charset literal");
            }
            return spark_cast(std::move(input), binary);
        }
        if (function == "decode") {
            const DataType text{TypeKind::Varchar}, binary{TypeKind::Blob};
            auto input = spark_cast(coerce_void(resolve_nullable(projection.arguments[0], resolve), binary), binary);
            const auto charset = resolve_nullable(projection.arguments[1], resolve);
            if (is_void(charset) || charset->kind == ExpressionKind::Null) return null_expression(text);
            if (charset->kind != ExpressionKind::TextLiteral || ascii_lower(charset->name) != "utf-8") {
                throw std::invalid_argument("DECODE requires a UTF-8 charset literal");
            }
            return decode_utf8(std::move(input));
        }
        if (function == "base64" || function == "base64_chunked") {
            const DataType binary{TypeKind::Blob};
            auto value = spark_cast(coerce_void(resolve_nullable(projection.arguments.front(), resolve), binary), binary);
            return std::make_shared<const BoundExpression>(BoundExpression{
                ExpressionKind::Scalar, {TypeKind::Varchar}, value->nullable, 0, 0, {},
                std::string(function), 0, {value}});
        }
        if (function == "unhex") {
            const DataType string{TypeKind::Varchar};
            auto value = spark_cast(coerce_void(resolve_nullable(projection.arguments.front(), resolve), string), string);
            return std::make_shared<const BoundExpression>(BoundExpression{
                ExpressionKind::Scalar, {TypeKind::Blob}, true, 0, 0, {}, "unhex", 0, {std::move(value)}});
        }
        if (function == "bin") {
            const DataType integer{TypeKind::BigInt};
            auto value = coerce_void(resolve_nullable(projection.arguments.front(), resolve), integer);
            if (!signed_integer(value->type.kind) && value->type.kind != TypeKind::Varchar) {
                throw std::invalid_argument("BIN requires an integral or STRING operand");
            }
            value = spark_cast(std::move(value), integer);
            return std::make_shared<const BoundExpression>(BoundExpression{
                ExpressionKind::Scalar, {TypeKind::Varchar}, value->nullable, 0, 0, {}, "bin", 0, {value}});
        }
        if (function == "hex") {
            const DataType string{TypeKind::Varchar};
            auto value = coerce_void(resolve_nullable(projection.arguments.front(), resolve), string);
            if (signed_integer(value->type.kind)) {
                value = spark_cast(std::move(value), {TypeKind::BigInt});
            } else if (value->type.kind != TypeKind::Varchar && value->type.kind != TypeKind::Blob) {
                throw std::invalid_argument("HEX requires an integral, STRING or BINARY operand");
            }
            return std::make_shared<const BoundExpression>(BoundExpression{
                ExpressionKind::Scalar, string, value->nullable, 0, 0, {}, "hex", 0, {std::move(value)}});
        }
        if (string_match_function(function)) {
            const DataType string{TypeKind::Varchar}, integer{TypeKind::Integer}, boolean{TypeKind::Boolean};
            auto text = [&](size_t index) {
                return spark_cast(coerce_void(resolve_nullable(projection.arguments[index], resolve), string), string);
            };
            auto source = text(0);
            auto needle = text(1);
            const bool nullable = source->nullable || needle->nullable;
            if (function == "ENDSWITH") {
                auto count = std::make_shared<const BoundExpression>(BoundExpression{
                    ExpressionKind::Scalar, integer, needle->nullable, 0, 0, {}, "length", 0, {needle}});
                auto suffix = std::make_shared<const BoundExpression>(BoundExpression{
                    ExpressionKind::Scalar, string, nullable, 0, 0, {}, "right", 0,
                    {std::move(source), std::move(count)}});
                return std::make_shared<const BoundExpression>(BoundExpression{
                    ExpressionKind::Compare, boolean, nullable, 0, 0, {}, "=", 0,
                    {std::move(suffix), std::move(needle)}});
            }
            auto position = std::make_shared<const BoundExpression>(BoundExpression{
                ExpressionKind::Scalar, integer, nullable, 0, 0, {}, "strpos", 0,
                {std::move(source), std::move(needle)}});
            const bool prefix = function == "STARTSWITH";
            return std::make_shared<const BoundExpression>(BoundExpression{
                ExpressionKind::Compare, boolean, nullable, 0, 0, {}, prefix ? "=" : ">", 0,
                {std::move(position), integer_literal(prefix ? 1 : 0, 0)}});
        }
        if (function == "chr") {
            const DataType string{TypeKind::Varchar}, integer{TypeKind::Integer}, wide{TypeKind::BigInt};
            auto value = coerce_void(resolve_nullable(projection.arguments.front(), resolve), wide);
            if (value->kind == ExpressionKind::TextLiteral) {
                value = integer_literal(parse_integer_literal<int64_t>(value->name, "invalid CHR value"), 'L');
            }
            auto empty = std::make_shared<const BoundExpression>(BoundExpression{
                ExpressionKind::TextLiteral, string, false, 0, 0, {}, {}, 0, {}});
            auto chr = [&](Expression codepoint) {
                const bool nullable = codepoint->nullable;
                return std::make_shared<const BoundExpression>(BoundExpression{
                    ExpressionKind::Scalar, string, nullable, 0, 0, {}, "chr", 0, {std::move(codepoint)}});
            };
            if (value->kind == ExpressionKind::Integer) {
                return value->integer < 0 ? empty : chr(integer_literal(value->integer & 255, 0));
            }
            value = spark_cast(std::move(value), wide);
            const bool nullable = value->nullable;
            auto negative = std::make_shared<const BoundExpression>(BoundExpression{
                ExpressionKind::Compare, {TypeKind::Boolean}, nullable, 0, 0, {}, "<", 0,
                {value, integer_literal(0, 'L')}});
            auto low_byte = compose_arithmetic(Arithmetic::Remainder, value, integer_literal(256, 'L'));
            auto encoded = chr(spark_cast(std::move(low_byte), integer));
            return std::make_shared<const BoundExpression>(BoundExpression{
                ExpressionKind::Case, string, nullable, 0, 0, {}, {}, 0,
                {std::move(negative), std::move(empty), std::move(encoded)}});
        }
        if (function == "lpad" || function == "rpad" || function == "repeat" || function == "space") {
            const DataType string{TypeKind::Varchar}, integer{TypeKind::Integer};
            const bool is_padding = function == "lpad" || function == "rpad";
            auto literal = [&](std::string value) {
                return std::make_shared<const BoundExpression>(BoundExpression{
                    ExpressionKind::TextLiteral, string, false, 0, 0, {}, std::move(value), 0, {}});
            };
            auto source = function == "space" ? literal(" ") : resolve_nullable(projection.arguments[0], resolve);
            auto pad = projection.arguments.size() == 3 ? resolve_nullable(projection.arguments[2], resolve) : Expression{};
            const auto is_binary = [&](const Expression &value) {
                return !is_void(value) && value->type.kind == TypeKind::Blob;
            };
            const bool binary = is_padding && !projection.binary_as_string && is_binary(source) &&
                (projection.arguments.size() == 2 || is_binary(pad));
            const auto as_text = [&](Expression value) {
                if (binary) {
                    return std::make_shared<const BoundExpression>(BoundExpression{
                        ExpressionKind::Scalar, string, value->nullable, 0, 0, {}, "hex", 0,
                        {std::move(value)}});
                }
                return spark_cast(coerce_void(std::move(value), string), string);
            };
            const auto finish = [&](Expression value) {
                if (!binary) return value;
                return std::make_shared<const BoundExpression>(BoundExpression{
                    ExpressionKind::Scalar, {TypeKind::Blob}, value->nullable, 0, 0, {}, "unhex", 0,
                    {std::move(value)}});
            };
            source = as_text(std::move(source));
            auto count = coerce_void(resolve_nullable(projection.arguments[function == "space" ? 0 : 1], resolve), integer);
            if (binary && !signed_integer(count->type.kind) && count->type.kind != TypeKind::Varchar) {
                throw std::invalid_argument("binary padding requires an integral or STRING count");
            }
            count = !binary && count->kind == ExpressionKind::TextLiteral
                ? integer_literal(parse_int_literal(count->name, "invalid string length"), 0)
                : spark_cast(std::move(count), integer);
            const auto zero = integer_literal(0, 0);
            const auto nonnegative = [&](const Expression &value) {
                auto negative = std::make_shared<const BoundExpression>(BoundExpression{
                    ExpressionKind::Compare, {TypeKind::Boolean}, value->nullable, 0, 0, {}, "<", 0, {value, zero}});
                return std::make_shared<const BoundExpression>(BoundExpression{
                    ExpressionKind::Case, integer, value->nullable, 0, 0, {}, {}, 0,
                    {std::move(negative), zero, value}});
            };
            if (binary) {
                const DataType wide{TypeKind::BigInt};
                count = spark_cast(compose_arithmetic(Arithmetic::Multiply,
                    spark_cast(nonnegative(count), wide), integer_literal(2, 'L')), integer);
            }
            const bool nullable = source->nullable || count->nullable;
            if (function == "repeat" || function == "space") {
                return std::make_shared<const BoundExpression>(BoundExpression{
                    ExpressionKind::Scalar, string, nullable, 0, 0, {}, "repeat", 0,
                    {std::move(source), std::move(count)}});
            }
            pad = projection.arguments.size() == 3 ? as_text(std::move(pad)) : literal(binary ? "00" : " ");
            const auto padding = std::make_shared<const BoundExpression>(BoundExpression{
                ExpressionKind::Scalar, string, nullable || pad->nullable, 0, 0, {}, std::string(function), 0,
                {source, count, pad}});
            if (pad->kind == ExpressionKind::Null ||
                (pad->kind == ExpressionKind::TextLiteral && !pad->name.empty())) return finish(padding);
            // Spark truncates the original value even when the pad string
            // is empty, while the native padding kernel rejects extension.
            auto length = binary ? count : nonnegative(count);
            auto truncated = std::make_shared<const BoundExpression>(BoundExpression{
                ExpressionKind::Scalar, string, nullable, 0, 0, {}, "substring", 0,
                {source, integer_literal(1, 0), std::move(length)}});
            if (pad->kind == ExpressionKind::TextLiteral) return finish(truncated);
            auto empty = std::make_shared<const BoundExpression>(BoundExpression{
                ExpressionKind::Compare, {TypeKind::Boolean}, pad->nullable, 0, 0, {}, "=", 0, {pad, literal("")}});
            return finish(std::make_shared<const BoundExpression>(BoundExpression{
                ExpressionKind::Case, string, nullable || pad->nullable, 0, 0, {}, {}, 0,
                {std::move(empty), std::move(truncated), padding}}));
        }
        if (projection.scalar_function == "locate") {
            const DataType string{TypeKind::Varchar}, integer{TypeKind::Integer};
            auto text = [&](size_t index) {
                auto value = coerce_void(resolve_nullable(projection.arguments[index], resolve), string);
                return spark_cast(std::move(value), string);
            };
            auto source = text(0);
            auto needle = text(1);
            auto start = coerce_void(resolve_nullable(projection.arguments[2], resolve), integer);
            const auto zero = integer_literal(0, 0), one = integer_literal(1, 0);
            if (start->kind == ExpressionKind::Null) return zero;
            if (start->kind == ExpressionKind::TextLiteral) {
                start = integer_literal(parse_int_literal(start->name, "invalid LOCATE start position"), 0);
            } else {
                start = spark_cast(std::move(start), integer);
            }
            const bool nullable = source->nullable || needle->nullable;
            if (start->kind == ExpressionKind::Integer && start->integer == 1) {
                return std::make_shared<const BoundExpression>(BoundExpression{
                    ExpressionKind::Scalar, integer, nullable, 0, 0, {}, "strpos", 0,
                    {std::move(source), std::move(needle)}});
            }
            auto comparison = [&](Expression left, std::string operation, Expression right) {
                const bool maybe_null = left->nullable || right->nullable;
                return std::make_shared<const BoundExpression>(BoundExpression{
                    ExpressionKind::Compare, {TypeKind::Boolean}, maybe_null, 0, 0, {}, std::move(operation), 0,
                    {std::move(left), std::move(right)}});
            };
            auto is_null = [](Expression value) {
                return std::make_shared<const BoundExpression>(BoundExpression{
                    ExpressionKind::IsNull, {TypeKind::Boolean}, false, 0, 0, {}, {}, 0, {std::move(value)}});
            };
            auto remainder = std::make_shared<const BoundExpression>(BoundExpression{
                ExpressionKind::Scalar, string, true, 0, 0, {}, "substring", 0, {source, start}});
            auto found = std::make_shared<const BoundExpression>(BoundExpression{
                ExpressionKind::Scalar, integer, true, 0, 0, {}, "strpos", 0, {std::move(remainder), needle}});
            auto offset = compose_arithmetic(Arithmetic::Subtract, start, one);
            auto adjusted = compose_arithmetic(Arithmetic::Add, std::move(offset), found);
            auto empty = std::make_shared<const BoundExpression>(BoundExpression{
                ExpressionKind::TextLiteral, string, false, 0, 0, {}, {}, 0, {}});
            return std::make_shared<const BoundExpression>(BoundExpression{
                ExpressionKind::Case, integer, nullable, 0, 0, {}, {}, 0,
                {is_null(start), zero, is_null(source), null_expression(integer),
                 is_null(needle), null_expression(integer), comparison(start, "<", one), zero,
                 comparison(needle, "=", std::move(empty)), one, comparison(found, "=", zero), zero,
                 std::move(adjusted)}});
        }
        if (function == "overlay") {
            const DataType text{TypeKind::Varchar}, integer{TypeKind::Integer}, wide{TypeKind::BigInt};
            auto input = resolve_nullable(projection.arguments[0], resolve);
            auto replacement = resolve_nullable(projection.arguments[1], resolve);
            const auto is_binary = [&](const Expression &value) {
                return !is_void(value) && value->type.kind == TypeKind::Blob;
            };
            const bool binary = is_binary(input) || is_binary(replacement);
            if (binary && (!is_binary(input) || !is_binary(replacement))) {
                throw std::invalid_argument("OVERLAY requires both values to be BINARY or both to be STRING");
            }
            const DataType result_type{binary ? TypeKind::Blob : TypeKind::Varchar};
            const auto count = [&](size_t index) {
                auto value = coerce_void(resolve_nullable(projection.arguments[index], resolve), integer);
                if (binary && !signed_integer(value->type.kind) && value->type.kind != TypeKind::Varchar) {
                    throw std::invalid_argument("binary OVERLAY requires integral or STRING counts");
                }
                return spark_cast(std::move(value), integer);
            };
            if (!binary) {
                input = spark_cast(coerce_void(std::move(input), text), text);
                replacement = spark_cast(coerce_void(std::move(replacement), text), text);
            }
            auto position = count(2);
            Expression replacement_length = std::make_shared<const BoundExpression>(BoundExpression{
                ExpressionKind::Scalar, integer, replacement->nullable, 0, 0, {},
                binary ? "octet_length" : "length", 0, {replacement}});
            const auto &replacement_arg = projection.arguments[1];
            if (binary && replacement_arg.name.compare(0, 2, "X'") == 0 && replacement_arg.literal == replacement) {
                replacement_length = integer_literal((replacement_arg.name.size() - 3) / 2, 0);
            }
            auto length = replacement_length;
            const auto zero = integer_literal(0, 0);
            if (projection.arguments.size() == 4) {
                auto specified = count(3);
                if (specified->kind == ExpressionKind::Integer) {
                    if (specified->integer >= 0) length = std::move(specified);
                } else if (specified->kind == ExpressionKind::Null) {
                    length = std::move(specified);
                } else {
                    auto use_default = std::make_shared<const BoundExpression>(BoundExpression{
                        ExpressionKind::Compare, {TypeKind::Boolean}, specified->nullable, 0, 0, {}, "<", 0,
                        {specified, zero}});
                    length = std::make_shared<const BoundExpression>(BoundExpression{
                        ExpressionKind::Case, integer, specified->nullable || replacement->nullable, 0, 0, {}, {}, 0,
                        {std::move(use_default), replacement_length, std::move(specified)}});
                }
            }
            const auto wrapped = [&](Arithmetic operation, Expression left, Expression right) {
                if (left->kind == ExpressionKind::Integer && right->kind == ExpressionKind::Integer) {
                    auto value = operation == Arithmetic::Add ? left->integer + right->integer :
                        left->integer - right->integer;
                    constexpr int64_t period = int64_t{1} << 32;
                    if (value > INT32_MAX) value -= period;
                    if (value < INT32_MIN) value += period;
                    return integer_literal(value, 0);
                }
                auto value = compose_arithmetic(operation, spark_cast(std::move(left), wide),
                                               spark_cast(std::move(right), wide));
                constexpr int64_t midpoint = int64_t{1} << 31;
                // Shift the sum or difference of two INTs into a nonnegative range
                // before taking the remainder, then restore its signed INT value.
                auto shifted = compose_arithmetic(Arithmetic::Add, std::move(value), integer_expression(3 * midpoint));
                auto residue = compose_arithmetic(Arithmetic::Remainder, std::move(shifted), integer_expression(2 * midpoint));
                return spark_cast(compose_arithmetic(Arithmetic::Subtract, std::move(residue),
                                                     integer_expression(midpoint)), integer);
            };
            const auto one = integer_literal(1, 0);
            auto prefix_length = wrapped(Arithmetic::Subtract, position, one);
            auto negative_prefix = std::make_shared<const BoundExpression>(BoundExpression{
                ExpressionKind::Compare, {TypeKind::Boolean}, prefix_length->nullable, 0, 0, {}, "<", 0,
                {prefix_length, zero}});
            Expression prefix_count = std::make_shared<const BoundExpression>(BoundExpression{
                ExpressionKind::Case, integer, prefix_length->nullable, 0, 0, {}, {}, 0,
                {std::move(negative_prefix), zero, std::move(prefix_length)}});
            if (position->kind == ExpressionKind::Integer) {
                const auto n = position->integer == INT32_MIN ? INT32_MAX : position->integer - 1;
                prefix_count = integer_literal(std::max<int64_t>(n, 0), 0);
            }
            auto prefix = binary ? binary_substring(input, one, std::move(prefix_count)) :
                std::make_shared<const BoundExpression>(BoundExpression{
                ExpressionKind::Scalar, text, true, 0, 0, {}, "left", 0, {input, std::move(prefix_count)}});
            auto suffix_position = wrapped(Arithmetic::Add, std::move(position), std::move(length));
            auto suffix = binary ? binary_substring(std::move(input), std::move(suffix_position), integer_literal(INT32_MAX, 0)) :
                std::make_shared<const BoundExpression>(BoundExpression{
                ExpressionKind::Scalar, text, true, 0, 0, {}, "substring", 0,
                {std::move(input), std::move(suffix_position), integer_literal(INT32_MAX, 0)}});
            const auto concat = [&](Expression left, Expression right) {
                return std::make_shared<const BoundExpression>(BoundExpression{
                    ExpressionKind::Scalar, result_type, true, 0, 0, {}, "concat_operator", 0,
                    {std::move(left), std::move(right)}});
            };
            return concat(concat(std::move(prefix), std::move(replacement)), std::move(suffix));
        }
        if (projection.scalar_function == "substring" || projection.scalar_function == "left" ||
            projection.scalar_function == "right") {
            const DataType string{TypeKind::Varchar}, integer{TypeKind::Integer};
            auto source = resolve_nullable(projection.arguments[0], resolve);
            const bool binary = projection.scalar_function == "substring" &&
                !is_void(source) && source->type.kind == TypeKind::Blob;
            if (!binary) {
                source = is_void(source) ? coerce_void(std::move(source), string) : spark_cast(std::move(source), string);
            }
            auto count = [&](size_t index) {
                auto value = coerce_void(resolve_nullable(projection.arguments[index], resolve), integer);
                if (binary) {
                    if (!signed_integer(value->type.kind) && value->type.kind != TypeKind::Varchar) {
                        throw std::invalid_argument("binary substring requires integral or STRING counts");
                    }
                    return spark_cast(std::move(value), integer);
                }
                if (value->kind == ExpressionKind::TextLiteral) {
                    return integer_literal(parse_int_literal(value->name, "invalid string slicing count"), 0);
                }
                return spark_cast(std::move(value), integer);
            };
            const auto zero = integer_literal(0, 0), one = integer_literal(1, 0);
            auto adjust = [&](Expression value, bool position) -> Expression {
                auto replacement = position ? one : zero;
                if (value->kind == ExpressionKind::Integer) {
                    return (position ? value->integer == 0 : value->integer < 0) ? replacement : value;
                }
                const bool nullable = value->nullable;
                auto test = std::make_shared<const BoundExpression>(BoundExpression{
                    ExpressionKind::Compare, {TypeKind::Boolean}, nullable, 0, 0, {}, position ? "=" : "<", 0,
                    {value, zero}});
                return std::make_shared<const BoundExpression>(BoundExpression{
                    ExpressionKind::Case, integer, nullable, 0, 0, {}, {}, 0,
                    {std::move(test), std::move(replacement), std::move(value)}});
            };
            if (projection.scalar_function != "substring") {
                auto length = adjust(count(1), false);
                return std::make_shared<const BoundExpression>(BoundExpression{
                    ExpressionKind::Scalar, string, true, 0, 0, {}, std::string(projection.scalar_function), 0,
                    {std::move(source), std::move(length)}});
            }
            auto position = adjust(count(1), true);
            auto length = projection.arguments.size() == 3 ? adjust(count(2), false) : integer_literal(INT32_MAX, 0);
            if (binary) return binary_substring(std::move(source), std::move(position), std::move(length));
            return std::make_shared<const BoundExpression>(BoundExpression{
                ExpressionKind::Scalar, string, true, 0, 0, {}, "substring", 0,
                {std::move(source), std::move(position), std::move(length)}});
        }
        if (projection.scalar_function == "CONCAT" || projection.scalar_function == "CONCAT_WS") {
            const DataType string{TypeKind::Varchar};
            std::vector<Expression> arguments;
            const bool separated = projection.scalar_function == "CONCAT_WS";
            bool binary = !separated && !projection.binary_as_string && !projection.arguments.empty();
            for (const auto &argument : projection.arguments) {
                auto value = resolve_nullable(argument, resolve);
                binary &= !is_void(value) && value->type.kind == TypeKind::Blob;
                arguments.push_back(std::move(value));
            }
            const auto type = binary ? DataType{TypeKind::Blob} : string;
            for (auto &value : arguments) {
                if (is_void(value)) value = coerce_void(std::move(value), type);
                else value = spark_cast(std::move(value), type);
            }
            if (separated) {
                const bool nullable = arguments.front()->nullable;
                // The native entry expects a value after the separator.
                // A typed NULL is skipped and preserves an empty value list.
                if (arguments.size() == 1) arguments.push_back(null_expression(string));
                return std::make_shared<const BoundExpression>(BoundExpression{
                    ExpressionKind::Scalar, type, nullable, 0, 0, {}, "concat_ws", 0, std::move(arguments)});
            }
            if (arguments.empty()) {
                return std::make_shared<const BoundExpression>(BoundExpression{
                    ExpressionKind::TextLiteral, string, false, 0, 0, {}, {}, 0, {}});
            }
            // Pairwise strict concatenation preserves both Spark's NULL
            // propagation and the native binary result type.
            while (arguments.size() > 1) {
                std::vector<Expression> pairs;
                for (size_t i = 0; i + 1 < arguments.size(); i += 2) {
                    const bool nullable = arguments[i]->nullable || arguments[i + 1]->nullable;
                    pairs.push_back(std::make_shared<const BoundExpression>(BoundExpression{
                        ExpressionKind::Scalar, type, nullable, 0, 0, {}, "concat_operator", 0,
                        {std::move(arguments[i]), std::move(arguments[i + 1])}}));
                }
                if (arguments.size() % 2) pairs.push_back(std::move(arguments.back()));
                arguments = std::move(pairs);
            }
            return std::move(arguments.front());
        }
        if (projection.scalar_function == "DATE_FROM_UNIX_DATE") {
            const DataType integer{TypeKind::Integer};
            auto days = coerce_void(resolve_nullable(projection.arguments[0], resolve), integer);
            const auto kind = days->type.kind;
            if (kind != TypeKind::Integer && kind != TypeKind::SmallInt &&
                kind != TypeKind::TinyInt && kind != TypeKind::Varchar) {
                throw std::invalid_argument("DATE_FROM_UNIX_DATE requires INT, SMALLINT, TINYINT or STRING");
            }
            auto epoch = std::make_shared<const BoundExpression>(BoundExpression{
                ExpressionKind::TextLiteral, {TypeKind::Varchar}, false, 0, 0, {}, "1970-01-01", 0, {}});
            return date_shift_expression(spark_cast(std::move(epoch), {TypeKind::Date}),
                                         spark_cast(std::move(days), integer), false);
        }
        if (projection.scalar_function == "UNIX_DATE") {
            const DataType date{TypeKind::Date};
            const DataType real{TypeKind::Double};
            auto value = coerce_void(resolve_nullable(projection.arguments[0], resolve), date);
            if (value->type.kind != TypeKind::Date) {
                throw std::invalid_argument("UNIX_DATE requires DATE");
            }
            auto seconds = bind_extract("epoch", std::move(value), real);
            auto days = std::make_shared<const BoundExpression>(BoundExpression{
                ExpressionKind::Divide, real, true, 0, 0, {}, {}, 0,
                {std::move(seconds), integer_literal(86400, 0)}});
            return cast_expression(std::move(days), {TypeKind::Integer});
        }
        if (date_diff_function(projection.scalar_function)) {
            const DataType date{TypeKind::Date};
            const DataType real{TypeKind::Double};
            const DataType integer{TypeKind::Integer};
            const DataType wide{TypeKind::BigInt};
            auto epoch_seconds = [&](const Projection &operand) {
                auto value = resolve_nullable(operand, resolve);
                value = is_void(value) ? coerce_void(std::move(value), date) : spark_cast(std::move(value), date);
                return bind_extract("epoch", std::move(value), real);
            };
            auto end = epoch_seconds(projection.arguments[0]);
            auto start = epoch_seconds(projection.arguments[1]);
            // An epoch day multiplied by 86400 fits exactly in DOUBLE over
            // the full DATE domain. Subtract before converting to whole days.
            auto seconds = std::make_shared<const BoundExpression>(BoundExpression{
                ExpressionKind::Subtract, real, true, 0, 0, {}, {}, 0, {end, std::move(start)}});
            auto days = std::make_shared<const BoundExpression>(BoundExpression{
                ExpressionKind::Divide, real, true, 0, 0, {}, {}, 0, {std::move(seconds), integer_literal(86400, 0)}});
            auto difference = cast_expression(std::move(days), wide);
            constexpr int64_t period = int64_t{1} << 32;
            const auto compare = [&](const char *op, int64_t boundary) {
                return std::make_shared<const BoundExpression>(BoundExpression{
                    ExpressionKind::Compare, {TypeKind::Boolean}, true, 0, 0, {}, op, 0,
                    {difference, integer_expression(boundary)}});
            };
            const auto shift = [&](ExpressionKind operation) {
                return std::make_shared<const BoundExpression>(BoundExpression{
                    operation, wide, true, 0, 0, {}, {}, 0, {difference, integer_expression(period)}});
            };
            auto end_is_null = std::make_shared<const BoundExpression>(BoundExpression{
                ExpressionKind::IsNull, {TypeKind::Boolean}, false, 0, 0, {}, {}, 0, {std::move(end)}});
            auto wrapped = std::make_shared<const BoundExpression>(BoundExpression{
                ExpressionKind::Case, wide, true, 0, 0, {}, {}, 0,
                {std::move(end_is_null), null_expression(wide),
                 compare(">", INT32_MAX), shift(ExpressionKind::Subtract),
                 compare("<", INT32_MIN), shift(ExpressionKind::Add), std::move(difference)}});
            return cast_expression(std::move(wrapped), integer);
        }
        if (date_shift_function(projection.scalar_function)) {
            const DataType date{TypeKind::Date};
            const DataType integer{TypeKind::Integer};
            auto source = resolve_nullable(projection.arguments[0], resolve);
            source = is_void(source) ? coerce_void(std::move(source), date) : spark_cast(std::move(source), date);
            auto days = resolve_nullable(projection.arguments[1], resolve);
            days = coerce_void(std::move(days), integer);
            if (days->type.kind == TypeKind::Varchar) {
                days = spark_cast(std::move(days), integer);
            }
            auto shifted = date_shift_expression(source, std::move(days), projection.scalar_function == "DATE_SUB");
            if (!source->nullable) return shifted;
            auto source_is_null = std::make_shared<const BoundExpression>(BoundExpression{
                ExpressionKind::IsNull, {TypeKind::Boolean}, false, 0, 0, {}, {}, 0, {std::move(source)}});
            return std::make_shared<const BoundExpression>(BoundExpression{
                ExpressionKind::Case, date, true, 0, 0, {}, {}, 0,
                {std::move(source_is_null), null_expression(date), std::move(shifted)}});
        }
        if (projection.scalar_function == "NULL_DATE_PART") {
            (void)resolve_nullable(projection.arguments.front(), resolve);
            return null_expression({TypeKind::Double});
        }
        if (const auto field = temporal_field(projection.scalar_function); !field.empty()) {
            const bool fractional_seconds = field == "microseconds";
            const bool time_field = field == "hour" || field == "minute" || field == "second" || fractional_seconds;
            const DataType input_type{time_field ? TypeKind::Timestamp : TypeKind::Date};
            const DataType integer{TypeKind::Integer};
            const DataType result_type = fractional_seconds ? DataType{TypeKind::Decimal, 8, 6} : integer;
            auto source = resolve_nullable(projection.arguments.front(), resolve);
            if (time_field && (is_void(source) || source->kind == ExpressionKind::Null)) {
                return null_expression(result_type);
            }
            if (time_field && source->type.kind != TypeKind::Date && source->type.kind != TypeKind::Timestamp) {
                throw std::invalid_argument("time field requires DATE or TIMESTAMP_NTZ");
            }
            source = is_void(source) ? coerce_void(std::move(source), input_type) :
                spark_cast(std::move(source), input_type);
            const auto native_type = time_field ? DataType{TypeKind::BigInt} : DataType{TypeKind::Decimal, 38, 0};
            auto extracted = bind_extract(field, std::move(source), native_type);
            if (fractional_seconds) {
                // The quotient is in [0, 60), where DOUBLE preserves enough
                // precision to round back to the exact microsecond.
                auto seconds = std::make_shared<const BoundExpression>(BoundExpression{
                    ExpressionKind::Divide, {TypeKind::Double}, true, 0, 0, {}, {}, 0,
                    {std::move(extracted), integer_literal(1000000, 0)}});
                return cast_expression(std::move(seconds), result_type);
            }
            auto result = cast_expression(std::move(extracted), integer);
            if (projection.scalar_function == "MONTHNAME" || projection.scalar_function == "DAYNAME") {
                const bool month = projection.scalar_function == "MONTHNAME";
                const DataType text{TypeKind::Varchar};
                // DuckDB numbers months from one and weekdays from Sunday at zero.
                auto names = std::make_shared<const BoundExpression>(BoundExpression{
                    ExpressionKind::TextLiteral, text, false, 0, 0, {},
                    month ? "JanFebMarAprMayJunJulAugSepOctNovDec" : "SunMonTueWedThuFriSat", 0, {}});
                auto offset = compose_arithmetic(Arithmetic::Multiply, std::move(result), integer_literal(3, 0));
                auto start = compose_arithmetic(Arithmetic::Add, std::move(offset), integer_literal(month ? -2 : 1, 0));
                return std::make_shared<const BoundExpression>(BoundExpression{
                    ExpressionKind::Scalar, text, true, 0, 0, {}, "substring", 0,
                    {std::move(names), std::move(start), integer_literal(3, 0)}});
            }
            if (projection.scalar_function == "DAYOFWEEK" || projection.scalar_function == "WEEKDAY") {
                const auto operation = projection.scalar_function == "DAYOFWEEK" ?
                    ExpressionKind::Add : ExpressionKind::Subtract;
                return std::make_shared<const BoundExpression>(BoundExpression{
                    operation, integer, true, 0, 0, {}, {}, 0, {std::move(result), integer_literal(1, 0)}});
            }
            return result;
        }
        const bool replace = projection.scalar_function == "replace";
        const bool like_any = projection.scalar_function == "like_any" || projection.scalar_function == "not_like_any";
        const bool like_all = projection.scalar_function == "like_all" || projection.scalar_function == "not_like_all";
        const bool like = like_any || like_all || projection.scalar_function == "like" || projection.scalar_function == "not_like";
        const bool trim = projection.scalar_function == "btrim" || projection.scalar_function == "ltrim" ||
            projection.scalar_function == "rtrim";
        const bool accepts_binary = !replace && !trim && !like && function != "strpos" && function != "ascii";
        std::vector<Expression> arguments;
        bool nullable = false;
        for (const auto &argument : projection.arguments) {
            auto value = resolve_nullable(argument, resolve);
            value = coerce_void(std::move(value), {TypeKind::Varchar});
            if (!(accepts_binary && value->type.kind == TypeKind::Blob)) {
                value = spark_cast(std::move(value), {TypeKind::Varchar});
            }
            nullable |= value->nullable;
            if (projection.case_insensitive_like && (like_any || like_all || arguments.size() < 2)) {
                value = std::make_shared<const BoundExpression>(BoundExpression{
                    ExpressionKind::Scalar, {TypeKind::Varchar}, value->nullable, 0, 0, {}, "lower", 0,
                    {std::move(value)}});
            }
            arguments.push_back(std::move(value));
        }
        if (replace && arguments.size() == 2) {
            arguments.push_back(std::make_shared<const BoundExpression>(BoundExpression{
                ExpressionKind::TextLiteral, {TypeKind::Varchar}, false, 0, 0, {}, {}, 0, {}}));
        }
        if (trim && arguments.size() == 1) {
            arguments.push_back(std::make_shared<const BoundExpression>(BoundExpression{
                ExpressionKind::TextLiteral, {TypeKind::Varchar}, false, 0, 0, {}, " ", 0, {}}));
        }
        const DataType result_type{replace || trim ? TypeKind::Varchar : like ? TypeKind::Boolean : TypeKind::Integer};
        if (like_any || like_all) {
            const auto function = projection.scalar_function == "not_like_any" || projection.scalar_function == "not_like_all"
                ? "not_like" : "like";
            std::vector<Expression> matches;
            for (size_t i = 1; i < arguments.size(); ++i) {
                const bool match_nullable = arguments.front()->nullable || arguments[i]->nullable;
                matches.push_back(std::make_shared<const BoundExpression>(BoundExpression{
                    ExpressionKind::Scalar, result_type, match_nullable, 0, 0, {}, function, 0,
                    {arguments.front(), std::move(arguments[i])}}));
            }
            if (matches.size() == 1) return matches.front();
            return std::make_shared<const BoundExpression>(BoundExpression{
                like_all ? ExpressionKind::And : ExpressionKind::Or, result_type, nullable,
                0, 0, {}, {}, 0, std::move(matches)});
        }
        return std::make_shared<const BoundExpression>(BoundExpression{
            ExpressionKind::Scalar, result_type, nullable, 0, 0, {},
            std::string(projection.scalar_function), 0, std::move(arguments)});
    };
    std::function<Expression(const CaseExpression &, const ResolveOperand &)> bind_case;
    std::function<Expression(const Predicate &, const ResolveOperand &)> bind_predicate;
    auto bind_row_operand = [&](const Projection &operand, const ResolveOperand &resolve,
                                const auto &resolve_column) -> Expression {
        if (operand.aggregate) throw std::invalid_argument("aggregate requires SELECT or HAVING");
        if (operand.window) throw std::invalid_argument("window function requires a SELECT projection");
        if (operand.grouping) throw std::invalid_argument("grouping function requires SELECT or HAVING");
        if (operand.literal) return operand.literal;
        if (operand.predicate) return bind_predicate(*operand.predicate, resolve);
        if (operand.arithmetic) return bind_arithmetic(operand, resolve);
        if (operand.null_function) return bind_null_function(operand, resolve);
        if (!operand.scalar_function.empty()) return bind_scalar_function(operand, resolve);
        if (operand.untyped_null) throw std::invalid_argument("NULL projection requires an explicit type");
        if (operand.conditional) return bind_case(*operand.conditional, resolve);
        if (operand.cast_target) {
            auto value = resolve_nullable(operand.arguments.front(), resolve);
            if (is_void(value)) return coerce_void(std::move(value), *operand.cast_target);
            return operand.try_cast ? spark_try_cast(std::move(value), *operand.cast_target) :
                spark_cast(std::move(value), *operand.cast_target);
        }
        if (operand.subquery) return bind_subquery(*operand.subquery);
        return resolve_column(Column{operand.name, operand.qualifier});
    };
    const ResolveOperand row_operand = [&](const Projection &operand) {
        return bind_row_operand(operand, row_operand, column);
    };
    const auto numeric_or_void = [&](const Expression &value) {
        return is_void(value) || signed_integer(value->type.kind) || floating_point(value->type.kind) ||
            value->type.kind == TypeKind::Decimal;
    };
    const auto real_value = [&](const Expression &value) {
        return !is_void(value) && floating_point(value->type.kind);
    };
    auto compare = [&](Expression lhs, const std::string &operation, Expression rhs) -> Expression {
        const auto type = !is_void(lhs) ? lhs->type : !is_void(rhs) ? rhs->type : DataType{TypeKind::Boolean};
        promote_comparison(lhs, rhs);
        lhs = coerce_void(std::move(lhs), type);
        rhs = coerce_void(std::move(rhs), type);
        if (operation == "<=>" || operation == "distinct_from") {
            auto distinct = std::make_shared<const BoundExpression>(BoundExpression{
                ExpressionKind::Scalar, {TypeKind::Boolean}, false, 0, 0, {},
                "distinct_from", 0, {std::move(lhs), std::move(rhs)}});
            if (operation == "distinct_from") return distinct;
            return std::make_shared<const BoundExpression>(BoundExpression{
                ExpressionKind::Scalar, {TypeKind::Boolean}, false, 0, 0, {},
                "not", 0, {std::move(distinct)}});
        }
        return std::make_shared<const BoundExpression>(BoundExpression{
            ExpressionKind::Compare, {TypeKind::Boolean}, lhs->nullable || rhs->nullable,
            0, 0, {}, operation, 0, {std::move(lhs), std::move(rhs)}});
    };
    auto negate_predicate = [](Expression value, bool negated) -> Expression {
        if (!negated) return value;
        return std::make_shared<const BoundExpression>(BoundExpression{
            ExpressionKind::Scalar, {TypeKind::Boolean}, value->nullable, 0, 0, {},
            "not", 0, {std::move(value)}});
    };
    bind_predicate =
        [&](const Predicate &node, const ResolveOperand &operand) -> Expression {
        if (const auto *term = std::get_if<Comparison>(&node.value)) {
            return compare(resolve_nullable(term->left, operand), term->operation,
                           resolve_nullable(term->right, operand));
        }
        if (const auto *membership = std::get_if<Membership>(&node.value)) {
            auto value = resolve_nullable(membership->operand, operand);
            if (const auto *subquery = std::get_if<Subquery>(&membership->candidates)) {
                return negate_predicate(bind_subquery(*subquery, std::move(value)), membership->negated);
            }
            std::vector<Expression> args{std::move(value)};
            for (const auto &candidate : std::get<std::vector<Projection>>(membership->candidates)) {
                args.push_back(resolve_nullable(candidate, operand));
            }
            const auto typed = std::find_if(args.begin(), args.end(), [&](const auto &arg) { return !is_void(arg); });
            auto type = typed != args.end() ? (*typed)->type : DataType{TypeKind::Boolean};
            const bool promote_real = std::any_of(args.begin(), args.end(), real_value) &&
                std::all_of(args.begin(), args.end(), numeric_or_void);
            if (promote_real && std::any_of(args.begin(), args.end(), [&](const auto &arg) {
                return !is_void(arg) && arg->type.kind != TypeKind::Float;
            })) {
                type = {TypeKind::Double};
            }
            bool nullable = false;
            for (auto &arg : args) {
                arg = promote_real && !is_void(arg) ? spark_cast(std::move(arg), type) :
                    coerce_void(std::move(arg), type);
                nullable |= arg->nullable;
            }
            return std::make_shared<const BoundExpression>(BoundExpression{
                ExpressionKind::Scalar, {TypeKind::Boolean}, nullable, 0, 0, {},
                membership->negated ? "not_in" : "in", 0, std::move(args)});
        }
        if (const auto *between = std::get_if<Between>(&node.value)) {
            const auto value = resolve_nullable(between->operand, operand);
            auto lower = compare(value, ">=", resolve_nullable(between->lower, operand));
            auto upper = compare(value, "<=", resolve_nullable(between->upper, operand));
            auto range = std::make_shared<const BoundExpression>(BoundExpression{
                ExpressionKind::And, {TypeKind::Boolean}, lower->nullable || upper->nullable, 0, 0, {},
                {}, 0, {std::move(lower), std::move(upper)}});
            return negate_predicate(std::move(range), between->negated);
        }
        if (const auto *test = std::get_if<IsTest>(&node.value)) {
            const auto &input = node.children.front();
            const auto *projection = std::get_if<Projection>(&input.value);
            auto value = projection
                ? (projection->untyped_null ? null_expression({TypeKind::Boolean}) : operand(*projection))
                : bind_predicate(input, operand);
            if (test->kind != IsTest::Kind::Null && value->type.kind != TypeKind::Boolean) {
                throw std::invalid_argument("truth test requires a BOOLEAN operand");
            }
            if (test->kind == IsTest::Kind::True || test->kind == IsTest::Kind::False) {
                auto expected = std::make_shared<const BoundExpression>(BoundExpression{
                    ExpressionKind::BooleanLiteral, {TypeKind::Boolean}, false, 0, 0, {}, {},
                    test->kind == IsTest::Kind::True, {}});
                return negate_predicate(compare(std::move(value), "<=>", std::move(expected)), test->negated);
            }
            return std::make_shared<const BoundExpression>(BoundExpression{
                test->negated ? ExpressionKind::IsNotNull : ExpressionKind::IsNull,
                {TypeKind::Boolean}, false, 0, 0, {}, {}, 0, {std::move(value)}});
        }
        if (const auto *bare = std::get_if<Projection>(&node.value)) {
            auto value = resolve_nullable(*bare, operand);
            if (!value) return null_expression({TypeKind::Boolean});
            if (value->type.kind != TypeKind::Boolean) {
                throw std::invalid_argument("predicate must be BOOLEAN");
            }
            return value;
        }
        const auto op = std::get<BooleanOperator>(node.value);
        std::vector<Expression> children;
        for (const auto &child : node.children) children.push_back(bind_predicate(child, operand));
        const bool nullable = std::any_of(children.begin(), children.end(),
            [](const auto &child) { return child->nullable; });
        auto kind = ExpressionKind::Scalar;
        if (op == BooleanOperator::And) kind = ExpressionKind::And;
        if (op == BooleanOperator::Or) kind = ExpressionKind::Or;
        return std::make_shared<const BoundExpression>(BoundExpression{
            kind, {TypeKind::Boolean}, nullable, 0, 0, {},
            op == BooleanOperator::Not ? "not" : "", 0, std::move(children)});
    };
    bind_case = [&](const CaseExpression &conditional, const ResolveOperand &operand) -> Expression {
        const auto base = conditional.operand ? resolve_nullable(*conditional.operand, operand) : Expression{};
        std::vector<Expression> children;
        std::optional<DataType> type;
        auto append_result = [&](const std::optional<Projection> &branch) {
            auto value = branch ? resolve_nullable(*branch, operand) : Expression{};
            if (!is_void(value)) type = type ? spark_value_common_type(*type, value->type) : value->type;
            children.push_back(std::move(value));
        };
        for (const auto &branch : conditional.branches) {
            children.push_back(conditional.operand
                ? compare(base, conditional.null_safe_match ? "<=>" : "=",
                          resolve_nullable(std::get<Projection>(branch.test), operand)) :
                bind_predicate(std::get<Predicate>(branch.test), operand));
            append_result(branch.result);
        }
        append_result(conditional.fallback);
        const auto result_type = type.value_or(DataType{TypeKind::Boolean});
        bool nullable = false;
        for (size_t i = 1; i < children.size(); i += 2) {
            auto &value = children[i];
            value = is_void(value) ? coerce_void(std::move(value), result_type) :
                spark_cast(std::move(value), result_type);
            nullable |= value->nullable;
        }
        auto &fallback = children.back();
        fallback = is_void(fallback) ? coerce_void(std::move(fallback), result_type) :
            spark_cast(std::move(fallback), result_type);
        auto result = std::make_shared<const BoundExpression>(BoundExpression{
            ExpressionKind::Case, result_type, nullable || fallback->nullable, 0, 0, {}, {}, 0,
            std::move(children)});
        if (!type) void_results.insert(result);
        return result;
    };
    auto bind_using = [&](const std::vector<std::string> &keys, std::vector<BoundProjection> right,
                          NativeJoinKind kind) -> Expression {
        std::vector<bool> used_left(visible.size()), used_right(right.size());
        std::vector<BoundProjection> merged;
        std::vector<Expression> terms;
        bool nullable = false;
        for (const auto &name : keys) {
            const auto left_index = find_visible(visible, name);
            const auto right_index = find_visible(right, name);
            if (!left_index || !right_index) throw std::invalid_argument("JOIN USING column missing on one side: " + name);
            if (used_left[*left_index]) throw std::invalid_argument("duplicate JOIN USING column: " + name);
            used_left[*left_index] = used_right[*right_index] = true;
            const auto &lhs = visible[*left_index].expression;
            const auto &rhs = right[*right_index].expression;
            auto term = compare(lhs, "=", rhs);
            nullable |= term->nullable;
            terms.push_back(std::move(term));
            if (kind == NativeJoinKind::Full) {
                const auto type = spark_common_type(lhs->type, rhs->type);
                merged.push_back({name, std::make_shared<const BoundExpression>(BoundExpression{
                    ExpressionKind::Coalesce, type, true, 0, 0, {}, {}, 0,
                    {cast_expression(lhs, type), cast_expression(rhs, type)}})});
            } else {
                merged.push_back(kind == NativeJoinKind::Right ? right[*right_index] : visible[*left_index]);
            }
        }
        for (size_t i = 0; i < visible.size(); ++i) {
            if (!used_left[i]) merged.push_back(std::move(visible[i]));
        }
        for (size_t i = 0; i < right.size(); ++i) {
            if (!used_right[i]) merged.push_back(std::move(right[i]));
        }
        visible = std::move(merged);
        if (terms.size() == 1) return terms.front();
        return std::make_shared<const BoundExpression>(BoundExpression{
            ExpressionKind::And, {TypeKind::Boolean}, nullable, 0, 0, {}, {}, 0, std::move(terms)});
    };
    if (statement.from) {
        add_relation(*statement.from);
        visible = input_outputs(0);
        block.join_root = 1;
    }
    for (const auto &join : statement.joins) {
        add_relation(join.right);
        const auto right = static_cast<uint32_t>(block.joins.size());
        auto outputs = input_outputs(block.inputs.size() - 1);
        Expression condition;
        if (const auto *keys = std::get_if<std::vector<std::string>>(&join.condition)) {
            condition = bind_using(*keys, std::move(outputs), join.kind);
        } else if (const auto *criteria = std::get_if<JoinCriteria>(&join.condition)) {
            std::vector<std::string> common;
            if (*criteria == JoinCriteria::Natural) {
                for (const auto &left : visible) {
                    if (std::any_of(outputs.begin(), outputs.end(),
                            [&](const auto &right) { return right.name == left.name; }) &&
                        std::find(common.begin(), common.end(), left.name) == common.end()) {
                        common.push_back(left.name);
                    }
                }
            }
            if (common.empty()) {
                visible.insert(visible.end(), outputs.begin(), outputs.end());
                condition = std::make_shared<const BoundExpression>(BoundExpression{
                    ExpressionKind::BooleanLiteral, {TypeKind::Boolean}, false, 0, 0, {}, {}, 1, {}});
            } else {
                condition = bind_using(common, std::move(outputs), join.kind);
            }
        } else {
            visible.insert(visible.end(), outputs.begin(), outputs.end());
            condition = bind_predicate(std::get<Predicate>(join.condition), row_operand);
        }
        block.joins.push_back({0, block.join_root, right, join.kind, std::move(condition)});
        block.join_root = static_cast<uint32_t>(block.joins.size());
    }
    auto project = [&](const std::string &name, Expression value, bool untyped_null = false) {
        void_output_columns.push_back(untyped_null || is_void(value));
        block.output_schema.push_back({static_cast<uint32_t>(block.output_schema.size() + 1),
                                       name, value->type, value->nullable});
        block.projections.push_back({name, std::move(value)});
    };
    const auto expand_star = [&](const Projection &projection) {
        const auto &qualifier = *projection.star_qualifier;
        std::vector<BoundProjection> expanded;
        if (qualifier.empty()) {
            if (visible.empty()) throw std::invalid_argument("SELECT * requires a source");
            expanded = visible;
        } else {
            const auto found = std::find_if(block.inputs.begin(), block.inputs.end(),
                [&](const auto &input) { return input.alias == qualifier; });
            if (found == block.inputs.end()) {
                throw std::invalid_argument("42704: [CANNOT_RESOLVE_STAR_EXPAND] unknown star qualifier: " + qualifier +
                    ". Visible columns: " + visible_column_names(false, 5));
            }
            expanded = input_outputs(found - block.inputs.begin());
        }
        std::vector<bool> excluded(expanded.size());
        for (const auto &exclusion : projection.star_exclusions) {
            std::optional<size_t> match;
            const auto name = exclusion.qualifier.empty() ? exclusion.name : exclusion.qualifier + "." + exclusion.name;
            for (size_t i = 0; i < expanded.size(); ++i) {
                const auto &column = expanded[i];
                if (column.name != exclusion.name ||
                    (!exclusion.qualifier.empty() && column.expression->qualifier != exclusion.qualifier)) continue;
                if (match) throw std::invalid_argument("ambiguous star EXCEPT column: " + name);
                match = i;
            }
            if (!match) throw std::invalid_argument("unknown star EXCEPT column: " + name);
            if (excluded[*match]) throw std::invalid_argument("duplicate star EXCEPT column: " + name);
            excluded[*match] = true;
        }
        std::vector<BoundProjection> result;
        for (size_t i = 0; i < expanded.size(); ++i) {
            if (!excluded[i]) result.push_back(std::move(expanded[i]));
        }
        return result;
    };
    std::vector<std::variant<const Projection *, BoundProjection>> projections;
    for (const auto &projection : statement.projections) {
        if (!projection.star_qualifier) projections.emplace_back(&projection);
        else for (auto &column : expand_star(projection)) projections.emplace_back(std::move(column));
    }
    if (projections.empty()) throw std::invalid_argument("zero-column result is not supported");
    block.aggregation = statement.having.has_value() || !statement.groups.empty() || !statement.grouping_sets.empty() ||
        std::any_of(statement.projections.begin(), statement.projections.end(),
                    [](const auto &projection) { return contains_aggregate(projection); });
    auto group_projection = [&](const Projection &projection, const ResolveOperand &resolve) -> Expression {
        if (contains_aggregate(projection)) {
            throw std::invalid_argument("42903: [GROUP_BY_AGGREGATE] GROUP BY cannot reference an aggregate");
        }
        if (projection.untyped_null) return null_expression({TypeKind::Boolean});
        auto value = resolve(projection);
        if (!projection.literal || value->type.kind != TypeKind::Integer) return value;
        // This is the resolved grouping value, so preserve it across the
        // analyzer's ordinal substitution for bare INTEGER literals.
        return std::make_shared<const BoundExpression>(BoundExpression{
            ExpressionKind::Cast, value->type, false, 0, 0, {}, {}, 0, {std::move(value)}});
    };
    auto resolve_group_column = [&](const Column &reference) -> Expression {
        if (auto input = find_column_ref(reference, true)) return input;
        const Projection *alias = nullptr;
        if (statement.group_by_aliases && reference.qualifier.empty()) {
            const auto target = ascii_lower(reference.name);
            for (const auto &projection : statement.projections) {
                if (projection.star_qualifier || ascii_lower(projection.alias.value_or(projection.name)) != target) continue;
                if (alias) throw std::invalid_argument("ambiguous GROUP BY alias: " + reference.name);
                alias = &projection;
            }
        }
        return alias ? group_projection(*alias, row_operand) : resolve_bare_clock(reference);
    };
    const auto unknown_group_column = [&](const Column &reference) {
        const auto candidates = visible_column_names(!reference.qualifier.empty() || block.inputs.size() > 1, 5);
        const auto message = "unknown GROUP BY column: " + reference.name;
        return std::invalid_argument(candidates.empty() ?
            "42703: [UNRESOLVED_COLUMN.WITHOUT_SUGGESTION] " + message :
            "42703: [UNRESOLVED_COLUMN.WITH_SUGGESTION] " + message + ". Visible columns: " + candidates);
    };
    auto require_group_column = [&](const Column &reference) {
        auto value = resolve_group_column(reference);
        if (!value) throw unknown_group_column(reference);
        return value;
    };
    const ResolveOperand grouping_operand = [&](const Projection &operand) {
        return bind_row_operand(operand, grouping_operand, require_group_column);
    };
    auto resolve_group_ordinal = [&](int64_t index) -> Expression {
        if (index <= 0) throw std::invalid_argument("invalid GROUP BY ordinal");
        if (static_cast<uint64_t>(index) > projections.size()) {
            throw std::invalid_argument("GROUP BY ordinal exceeds SELECT list");
        }
        const auto &item = projections.at(index - 1);
        if (const auto *expanded = std::get_if<BoundProjection>(&item)) return expanded->expression;
        return group_projection(*std::get<const Projection *>(item), row_operand);
    };
    bool inferred_all = false;
    for (const auto &key : statement.groups) {
        if (const auto *expression = std::get_if<Projection>(&key)) {
            block.groups.push_back(group_projection(*expression, grouping_operand));
            continue;
        }
        if (const auto *index = std::get_if<uint32_t>(&key)) {
            block.groups.push_back(resolve_group_ordinal(*index));
            continue;
        }
        const auto &reference = std::get<Column>(key);
        if (auto resolved = resolve_group_column(reference)) {
            block.groups.push_back(std::move(resolved));
            continue;
        }
        const bool all = reference.name.size() == 3 &&
            std::equal(reference.name.begin(), reference.name.end(), "ALL",
                [](unsigned char actual, char expected) { return std::toupper(actual) == expected; });
        if (statement.groups.size() != 1 || !reference.qualifier.empty() || !all) {
            throw unknown_group_column(reference);
        }
        // Spark expands ALL after source and alias resolution. Aggregate-only
        // projections produce an empty group key list (global aggregate).
        inferred_all = true;
        for (const auto &item : projections) {
            if (const auto *expanded = std::get_if<BoundProjection>(&item)) {
                block.groups.push_back(expanded->expression);
            } else {
                const auto &projection = *std::get<const Projection *>(item);
                if (!contains_aggregate(projection)) block.groups.push_back(group_projection(projection, row_operand));
            }
        }
    }

    auto same_group_column = [](const Expression &left, const Expression &right) {
        return left == right || (left->kind == ExpressionKind::Column && right->kind == ExpressionKind::Column &&
            left->relation_id == right->relation_id && left->column_id == right->column_id);
    };
    auto matches_group = [&](const Expression &left, const Expression &right) {
        return same_group_column(left, right) || same_expression(left, right);
    };
    auto grouping_index = [&](const Projection &key) {
        auto value = statement.group_by_ordinal && integer_group_key(key)
            ? resolve_group_ordinal(key.literal->integer)
            : group_projection(key, grouping_operand);
        const auto found = std::find_if(block.groups.begin(), block.groups.end(),
            [&](const auto &existing) { return matches_group(value, existing); });
        const auto index = static_cast<uint32_t>(std::distance(block.groups.begin(), found));
        if (found == block.groups.end()) block.groups.push_back(std::move(value));
        return index;
    };
    for (const auto &key : statement.grouping_keys) (void)grouping_index(key);
    for (const auto &selected : statement.grouping_sets) {
        auto &set = block.grouping_sets.emplace_back();
        for (const auto &reference : selected) {
            const auto index = grouping_index(reference);
            if (std::find(set.begin(), set.end(), index) == set.end()) set.push_back(index);
        }
    }
    const size_t grouping_id_bits = statement.integer_grouping_id ? 32 : 64;
    if (!block.grouping_sets.empty() && block.groups.size() > grouping_id_bits) {
        throw std::invalid_argument("grouping sets support up to " + std::to_string(grouping_id_bits) + " keys");
    }
    auto grouping_output = [&](Expression value) -> Expression {
        if (value->nullable || block.grouping_sets.empty()) return value;
        const auto found = std::find_if(block.groups.begin(), block.groups.end(),
            [&](const auto &group) { return same_group_column(value, group); });
        if (found == block.groups.end()) return value;
        const auto index = static_cast<uint32_t>(std::distance(block.groups.begin(), found));
        const auto omitted = std::any_of(block.grouping_sets.begin(), block.grouping_sets.end(),
            [index](const auto &set) { return std::find(set.begin(), set.end(), index) == set.end(); });
        if (!omitted) return value;
        auto nullable = std::make_shared<BoundExpression>(*value);
        nullable->nullable = true;
        return nullable;
    };
    auto describe_aggregate = [&](const Projection &projection) {
        const auto kind = *projection.aggregate;
        const bool sum = kind == Aggregate::Sum || kind == Aggregate::TrySum;
        const bool average = kind == Aggregate::Avg || kind == Aggregate::TryAvg;
        const bool star = kind == Aggregate::CountStar;
        const bool count_if = kind == Aggregate::CountIf;
        const bool boolean_aggregate = kind == Aggregate::BoolAnd || kind == Aggregate::BoolOr;
        NativeQueryAggregate aggregate{star ? "count_star" : "count",
                                       {TypeKind::BigInt}, {}, projection.distinct, {}};
        if (count_if || boolean_aggregate) {
            const DataType boolean{TypeKind::Boolean};
            auto value = coerce_void(resolve_nullable(projection.arguments.front(), row_operand), boolean);
            if (value->type.kind == TypeKind::Varchar) value = spark_cast(std::move(value), boolean);
            if (value->type != boolean) {
                throw std::invalid_argument(count_if ? "COUNT_IF requires a BOOLEAN operand" :
                    "boolean aggregate requires a BOOLEAN operand");
            }
            if (count_if) {
                auto false_value = std::make_shared<const BoundExpression>(BoundExpression{
                    ExpressionKind::BooleanLiteral, boolean, false, 0, 0, {}, {}, 0, {}});
                value = std::make_shared<const BoundExpression>(BoundExpression{
                    ExpressionKind::Scalar, boolean, true, 0, 0, {}, "null_if", 0,
                    {std::move(value), std::move(false_value)}});
            }
            aggregate.arguments.push_back(std::move(value));
        } else if (kind == Aggregate::BitAnd || kind == Aggregate::BitOr || kind == Aggregate::BitXor) {
            auto value = coerce_void(resolve_nullable(projection.arguments.front(), row_operand), {TypeKind::Integer});
            if (!signed_integer(value->type.kind)) {
                throw std::invalid_argument("bit aggregate requires an integral operand");
            }
            aggregate.arguments.push_back(std::move(value));
        } else if (statistical_aggregate(kind)) {
            const DataType target{TypeKind::Double};
            for (const auto &argument : projection.arguments) {
                auto value = coerce_void(resolve_nullable(argument, row_operand), target);
                const auto input = value->type.kind;
                if (!signed_integer(input) && !floating_point(input) &&
                    input != TypeKind::Decimal && input != TypeKind::Varchar) {
                    throw std::invalid_argument(projection.name + " requires an operand coercible to DOUBLE");
                }
                // Spark's REGR_COUNT accepts NumericType and deduplicates the exact pair.
                aggregate.arguments.push_back(kind == Aggregate::RegrCount && input != TypeKind::Varchar
                    ? std::move(value) : spark_cast(std::move(value), target));
            }
            if (kind == Aggregate::RegrR2) {
                // Spark 4.0.1 tests y's variance first, while DuckDB tests x's first.
                std::swap(aggregate.arguments[0], aggregate.arguments[1]);
            }
            if (kind == Aggregate::Correlation || kind == Aggregate::CovarianceSample) {
                // Carry Spark's policy explicitly through the shared query descriptor;
                // PG's two-argument CORR intentionally retains DuckDB's NaN policy.
                aggregate.arguments.push_back(std::make_shared<const BoundExpression>(BoundExpression{
                    ExpressionKind::BooleanLiteral, {TypeKind::Boolean}, false,
                    0, 0, {}, {}, !statement.legacy_statistical_aggregate, {}}));
            }
        } else {
            for (const auto &argument : projection.arguments) {
                if (kind == Aggregate::Count && argument.scalar_function == "row_constructor") {
                    if (projection.distinct) {
                        throw std::invalid_argument("COUNT(DISTINCT row) requires a structured SQL type");
                    }
                    // A constructed Spark row is never NULL. Resolve every
                    // field before applying Spark's non-null COUNT rewrite.
                    const auto resolve_field = [&](const auto &self, const Projection &field) -> void {
                        if (field.scalar_function == "row_constructor") {
                            for (const auto &child : field.arguments) self(self, child);
                        } else if (field.star_qualifier) {
                            (void)expand_star(field);
                        } else {
                            (void)resolve_nullable(field, row_operand);
                        }
                    };
                    resolve_field(resolve_field, argument);
                    aggregate.arguments.push_back(integer_literal(1, 0));
                    continue;
                }
                if (kind == Aggregate::Count && argument.star_qualifier) {
                    const auto &qualifier = *argument.star_qualifier;
                    if (!statement.allow_qualified_count_star && projection.arguments.size() == 1 &&
                            !qualifier.empty() && argument.star_exclusions.empty() &&
                            std::any_of(block.inputs.begin(), block.inputs.end(),
                                [&](const auto &input) { return input.alias == qualifier; })) {
                        throw std::invalid_argument("[_LEGACY_ERROR_TEMP_1021] COUNT(" + qualifier +
                            ".*) requires spark.sql.legacy.allowStarWithSingleTableIdentifierInCount=true");
                    }
                    for (auto &field : expand_star(argument)) aggregate.arguments.push_back(std::move(field.expression));
                    continue;
                }
                // COUNT needs only NULL membership. Give an untyped NULL a
                // physical type without changing the result or tuple arity.
                auto value = kind == Aggregate::Count
                    ? coerce_void(resolve_nullable(argument, row_operand), {TypeKind::Integer})
                    : (sum || average) ? coerce_void(resolve_nullable(argument, row_operand), {TypeKind::Double})
                    : row_operand(argument);
                aggregate.arguments.push_back(std::move(value));
            }
        }
        if (projection.aggregate_filter) {
            const auto *bare = std::get_if<Projection>(&projection.aggregate_filter->value);
            if (bare && bare->untyped_null) throw std::invalid_argument("aggregate FILTER must be BOOLEAN");
            aggregate.filter = bind_predicate(*projection.aggregate_filter, row_operand);
        }
        if (!star && !count_if && kind != Aggregate::Count) {
            const auto function = std::find_if(std::begin(named_aggregates),
                std::end(named_aggregates),
                [&](const auto &candidate) { return candidate.kind == kind; });
            aggregate.function = function->native_name;
            if (statement.legacy_statistical_aggregate &&
                (kind == Aggregate::StddevSample || kind == Aggregate::VarianceSample ||
                 kind == Aggregate::Skewness || kind == Aggregate::Kurtosis)) {
                aggregate.function += "_nan";
            }
            const auto &input = aggregate.arguments.front();
            aggregate.type = input->type;
            if (sum) {
                const auto input_type = input->type;
                if (kind == Aggregate::TrySum && input_type.kind == TypeKind::Decimal) {
                    throw std::invalid_argument("DECIMAL TRY_SUM requires a safe native accumulator");
                }
                if (floating_point(input_type.kind)) {
                    aggregate.type = {TypeKind::Double};
                    aggregate.arguments.front() = spark_cast(input, aggregate.type);
                } else if (signed_integer(input_type.kind) || input_type.kind == TypeKind::Decimal) {
                    aggregate.type = {TypeKind::Decimal, 38, input_type.scale};
                } else {
                    throw std::invalid_argument("SUM requires numeric input");
                }
            }
            if (average) {
                const auto input_kind = input->type.kind;
                aggregate.type = {TypeKind::Double};
                if (floating_point(input_kind) || input_kind == TypeKind::Varchar) {
                    aggregate.arguments.front() = spark_cast(input, aggregate.type);
                } else if (!signed_integer(input_kind)) {
                    throw std::invalid_argument("AVG requires integral, floating-point or STRING input");
                }
            }
            if (kind == Aggregate::RegrCount) aggregate.type = {TypeKind::BigInt};
        }
        return aggregate;
    };
    const auto guard_regression = [](Expression result, Expression sxx) -> Expression {
        const DataType real{TypeKind::Double};
        auto zero = std::make_shared<const BoundExpression>(BoundExpression{
            ExpressionKind::DoubleLiteral, real, false, 0, 0, {}, "0", 0, {}});
        auto is_constant = std::make_shared<const BoundExpression>(BoundExpression{
            ExpressionKind::Compare, {TypeKind::Boolean}, true, 0, 0, {}, "=", 0,
            {std::move(sxx), std::move(zero)}});
        auto null = std::make_shared<const BoundExpression>(BoundExpression{
            ExpressionKind::Null, real, true, 0, 0, {}, {}, 0, {}});
        return std::make_shared<const BoundExpression>(BoundExpression{
            ExpressionKind::Case, real, true, 0, 0, {}, {}, 0,
            {std::move(is_constant), std::move(null), std::move(result)}});
    };
    const auto register_aggregate = [&](NativeQueryAggregate aggregate, bool nullable) -> Expression {
        const auto type = aggregate.type;
        const auto same_call = [&](const NativeQueryAggregate &existing) {
            return existing.function == aggregate.function && existing.distinct == aggregate.distinct &&
                (existing.filter == aggregate.filter || (existing.filter && aggregate.filter &&
                    same_expression(existing.filter, aggregate.filter))) &&
                existing.arguments.size() == aggregate.arguments.size() &&
                std::equal(existing.arguments.begin(), existing.arguments.end(), aggregate.arguments.begin(),
                    same_expression);
        };
        const auto existing = std::find_if(block.aggregates.begin(), block.aggregates.end(), same_call);
        auto slot = std::distance(block.aggregates.begin(), existing) + 1;
        if (existing == block.aggregates.end()) block.aggregates.push_back(std::move(aggregate));
        return std::make_shared<const BoundExpression>(BoundExpression{
            ExpressionKind::Scalar, type, nullable, 0, 0, {}, "__lemo_native_aggregate",
            static_cast<int64_t>(slot), {}});
    };
    auto bind_aggregate = [&](const Projection &projection, std::string *name) -> Expression {
        if (projection.aggregate_window) throw std::invalid_argument("window function requires a SELECT projection");
        auto aggregate = describe_aggregate(projection);
        const auto kind = *projection.aggregate;
        const bool star = kind == Aggregate::CountStar;
        const bool count_if = kind == Aggregate::CountIf;
        const bool boolean_aggregate = kind == Aggregate::BoolAnd || kind == Aggregate::BoolOr;
        const bool nullable = !star && !count_if && kind != Aggregate::Count && kind != Aggregate::RegrCount;
        const bool sum = kind == Aggregate::Sum || kind == Aggregate::TrySum;
        const auto public_type = sum ? spark_sum_type(aggregate.arguments.front()->type) :
            aggregate.type;
        if (name && !star && !projection.alias && !projection.aggregate_filter) {
            const auto function_name = boolean_aggregate || statistical_aggregate(kind) ||
                kind == Aggregate::First || kind == Aggregate::Last ? projection.name :
                count_if ? std::string("count_if") :
                kind == Aggregate::TrySum ? std::string("try_sum") :
                kind == Aggregate::TryAvg ? std::string("try_avg") : aggregate.function;
            *name = function_name + "(" +
                (projection.distinct ? "DISTINCT " : "");
            for (size_t i = 0; i < projection.arguments.size(); ++i) {
                if (i) *name += ", ";
                const auto &argument = projection.arguments[i];
                if (!argument.qualifier.empty()) *name += argument.qualifier + ".";
                *name += argument.name;
            }
            *name += ")";
        }
        Expression sxx;
        if (kind == Aggregate::RegrSlope || kind == Aggregate::RegrIntercept) {
            auto variance = aggregate;
            variance.function = "regr_sxx";
            sxx = register_aggregate(std::move(variance), true);
        }
        auto value = register_aggregate(std::move(aggregate), nullable);
        if (sxx) return guard_regression(std::move(value), std::move(sxx));
        if (kind == Aggregate::TrySum && value->type != public_type) {
            value = spark_try_cast(std::move(value), public_type);
        } else if (sum && value->type != public_type) {
            // Keep the native accumulator type and expose Spark's integral result.
            value = cast_expression(std::move(value), public_type);
        }
        return value;
    };
    auto grouped = [&](const Expression &value) {
        return std::any_of(block.groups.begin(), block.groups.end(), [&](const auto &group) {
            return matches_group(group, value);
        });
    };
    std::function<bool(const Expression &)> grouping_set_can_omit = [&](const Expression &value) {
        if (block.grouping_sets.empty()) return false;
        const auto key = std::find_if(block.groups.begin(), block.groups.end(),
            [&](const auto &candidate) { return matches_group(value, candidate); });
        if (key != block.groups.end()) {
            const auto index = static_cast<uint32_t>(std::distance(block.groups.begin(), key));
            return std::any_of(block.grouping_sets.begin(), block.grouping_sets.end(), [index](const auto &set) {
                return std::find(set.begin(), set.end(), index) == set.end();
            });
        }
        if (value->kind == ExpressionKind::IsNull || value->kind == ExpressionKind::IsNotNull ||
            (value->kind == ExpressionKind::Scalar && value->name == "__lemo_native_grouping")) return false;
        return std::any_of(value->children.begin(), value->children.end(), grouping_set_can_omit);
    };
    auto bind_grouping_indicator = [&](const GroupingIndicator &indicator) -> Expression {
        if (block.grouping_sets.empty()) {
            throw std::invalid_argument("GROUPING and GROUPING_ID require grouping sets");
        }
        const DataType id_type{statement.integer_grouping_id ? TypeKind::Integer : TypeKind::BigInt};
        std::vector<Expression> keys;
        for (const auto &reference : indicator.keys) {
            auto key = group_projection(reference, row_operand);
            if (!grouped(key)) throw std::invalid_argument("GROUPING argument must be a grouping key");
            keys.push_back(std::move(key));
        }
        if (indicator.all_keys) {
            if (keys.empty()) keys = block.groups;
            if (keys.size() != block.groups.size() ||
                !std::equal(keys.begin(), keys.end(), block.groups.begin(), matches_group)) {
                throw std::invalid_argument("GROUPING_ID arguments must match all grouping keys in order");
            }
            if (keys.empty()) return spark_cast(integer_expression(0), id_type);
        }
        if (keys.size() > 31) throw std::invalid_argument("GROUPING_ID supports up to 31 keys");
        auto marker = std::make_shared<const BoundExpression>(BoundExpression{
            ExpressionKind::Scalar, {TypeKind::Integer}, false, 0, 0, {},
            "__lemo_native_grouping", 0, std::move(keys)});
        return spark_cast(std::move(marker), indicator.all_keys ? id_type : DataType{TypeKind::TinyInt});
    };
    const auto grouping_id_column = [&](const Column &reference) -> Expression {
        if (!block.grouping_sets.empty() && reference.qualifier.empty() &&
                ascii_lower(reference.name) == "grouping__id" && !find_column_ref(reference, true)) {
            GroupingIndicator indicator;
            indicator.all_keys = true;
            return bind_grouping_indicator(indicator);
        }
        return {};
    };
    auto resolve_window = [&](const WindowReference &reference) -> const WindowSpecification & {
        if (const auto *specification = std::get_if<WindowSpecification>(&reference)) return *specification;
        const auto &name = std::get<std::string>(reference);
        const auto found = statement.windows.find(name);
        if (found == statement.windows.end()) throw std::invalid_argument("unknown WINDOW reference: " + name);
        return found->second;
    };
    const std::function<bool(const Expression &)> valid_grouped_window_input = [&](const Expression &value) {
        if (grouped(value)) return true;
        return value->kind != ExpressionKind::Column &&
            std::all_of(value->children.begin(), value->children.end(), valid_grouped_window_input);
    };
    auto bind_window_keys = [&](NativeQueryWindow &call, const WindowSpecification &window) {
        auto key = [&](const Projection &projection) {
            auto value = projection.untyped_null ? null_expression({TypeKind::Boolean}) : row_operand(projection);
            if (block.aggregation && !valid_grouped_window_input(value)) {
                throw std::invalid_argument("window key must appear in GROUP BY");
            }
            return value;
        };
        for (const auto &partition : window.partitions) call.partitions.push_back(key(*partition));
        for (const auto &order : window.order) {
            call.order.push_back({key(*order.expression), order.descending, order.nulls_first});
        }
    };
    auto bind_ranking = [&](const RankingWindow &ranking) -> Expression {
        const auto &window = resolve_window(ranking.specification);
        NativeQueryWindow call;
        call.function = ranking.function;
        const bool cume_dist = ranking.function == "cume_dist";
        const bool fractional = cume_dist || ranking.function == "percent_rank";
        const bool tile = bool(ranking.buckets);
        call.type = {tile ? TypeKind::Integer : fractional ? TypeKind::Double : TypeKind::BigInt};
        if (tile) call.arguments.push_back(ranking.buckets);
        call.frame_unit = cume_dist ? NativeWindowFrameUnit::Range : NativeWindowFrameUnit::Rows;
        if (window.order.empty()) throw std::invalid_argument("ranking window requires ORDER BY");
        if (window.explicit_frame && (window.unit != call.frame_unit ||
            window.start != NativeWindowBoundary::UnboundedPreceding || window.end != NativeWindowBoundary::CurrentRow)) {
            throw std::invalid_argument("window frame must match the ranking function's required frame");
        }
        bind_window_keys(call, window);
        const auto type = call.type;
        block.windows.push_back(std::move(call));
        auto result = std::make_shared<const BoundExpression>(BoundExpression{
            // The shared NTILE result passes through a narrowing cast whose
            // physical attribute conservatively permits NULL.
            ExpressionKind::Scalar, type, tile, 0, 0, {}, "__lemo_native_window",
            static_cast<int64_t>(block.windows.size()), {}});
        return fractional || tile ? result : spark_cast(std::move(result), {TypeKind::Integer});
    };
    const auto constant_null_count_input = [](const Expression &value) {
        if (value->kind == ExpressionKind::Null) return true;
        if (value->kind != ExpressionKind::Add && value->kind != ExpressionKind::Subtract &&
            value->kind != ExpressionKind::Multiply) return false;
        const auto &left = value->children[0];
        const auto &right = value->children[1];
        const auto null_with_literal = [](const Expression &null_value, const Expression &other) {
            return null_value->kind == ExpressionKind::Null &&
                (other->kind == ExpressionKind::Integer || other->kind == ExpressionKind::Null);
        };
        return null_with_literal(left, right) || null_with_literal(right, left);
    };
    auto bind_aggregate_window = [&](const Projection &projection) -> Expression {
        const auto &window = resolve_window(*projection.aggregate_window);
        NativeQueryWindow call;
        if (projection.aggregate) {
            auto aggregate = describe_aggregate(projection);
            // Spark NullPropagation replaces a window of COUNT over literal
            // NULLs with zero. Only discard a default window with no row keys.
            if (projection.aggregate == Aggregate::Count && window.partitions.empty() &&
                window.order.empty() && !window.explicit_frame &&
                std::all_of(aggregate.arguments.begin(), aggregate.arguments.end(), constant_null_count_input)) {
                return integer_literal(0, 'L');
            }
            call.function = std::move(aggregate.function);
            call.type = aggregate.type;
            call.arguments = std::move(aggregate.arguments);
            if ((call.function == "first" || call.function == "last") &&
                (call.arguments.size() == 1 || !call.arguments.back()->integer)) {
                // Keep respect-NULLs values within the existing Window call.
                call.function = call.function == "first" ? "first_value" : "last_value";
                call.arguments.resize(1);
            }
        } else {
            call.function = projection.window_value_function;
            call.arguments.push_back(row_operand(projection.arguments.front()));
            call.type = call.arguments.front()->type;
            const bool navigation = call.function == "lead" || call.function == "lag";
            if (navigation || call.function == "nth_value") {
                if (window.order.empty()) {
                    throw std::invalid_argument(navigation ? "LEAD and LAG require ORDER BY" :
                        "NTH_VALUE requires ORDER BY");
                }
                if (navigation && window.explicit_frame) {
                    throw std::invalid_argument("LEAD and LAG do not accept a window frame");
                }
                if (projection.arguments.size() > 1) call.arguments.push_back(projection.arguments[1].literal);
                if (projection.arguments.size() > 2) {
                    const auto &fallback = projection.arguments[2];
                    auto value = resolve_nullable(fallback, row_operand);
                    call.arguments.push_back(is_void(value) ? coerce_void(std::move(value), call.type) :
                        spark_cast(std::move(value), call.type));
                }
            }
        }
        call.frame_unit = window.unit;
        call.start = window.start;
        call.end = window.end;
        call.start_offset = window.start_offset;
        call.end_offset = window.end_offset;
        bind_window_keys(call, window);
        if (window.start_calendar || window.end_calendar) {
            const auto type = call.order.front().expression->type.kind;
            if (type != TypeKind::Date && type != TypeKind::Timestamp) {
                throw std::invalid_argument("interval RANGE requires DATE or TIMESTAMP_NTZ ORDER BY");
            }
            const auto bind_interval = [&](const std::optional<WindowCalendarOffset> &offset, NativeWindowBoundary bound)
                    -> std::optional<CalendarOffset> {
                if (!offset) return {};
                if (type == TypeKind::Date && offset->unit == WindowCalendarOffset::Unit::DayTime) {
                    throw std::invalid_argument("DATE RANGE interval must use only DAY");
                }
                return bound == NativeWindowBoundary::CurrentRow ? std::nullopt : std::optional{offset->value};
            };
            call.start_calendar = bind_interval(window.start_calendar, window.start);
            call.end_calendar = bind_interval(window.end_calendar, window.end);
        }
        if (window.start_range || window.end_range) {
            const auto type = call.order.front().expression->type;
            const auto typed_offset = [&](const Expression &value) -> Expression {
                if (!value) return {};
                if (floating_point(type.kind)) {
                    const auto text = value->kind == ExpressionKind::DecimalLiteral ? value->name :
                        std::to_string(value->integer);
                    return std::make_shared<const BoundExpression>(BoundExpression{
                        ExpressionKind::DoubleLiteral, type, false, 0, 0, {}, text, 0, {}});
                }
                if (type.kind == TypeKind::Decimal) {
                    const auto text = value->kind == ExpressionKind::DecimalLiteral ? value->name :
                        std::to_string(value->integer);
                    const auto point = std::min(text.find('.'), text.size());
                    const auto whole = text.front() == '0' ? 0 : point;
                    const auto scale = point == text.size() ? 0 : text.size() - point - 1;
                    if (whole > type.precision - type.scale || scale > type.scale) {
                        throw std::invalid_argument("RANGE offset exceeds the exact DECIMAL sort-key type");
                    }
                    return std::make_shared<const BoundExpression>(BoundExpression{
                        ExpressionKind::DecimalLiteral, type, false, 0, 0, {}, text, 0, {}});
                }
                if (type.kind == TypeKind::Varchar || type.kind == TypeKind::Boolean) {
                    throw std::invalid_argument(
                        "42K09: [DATATYPE_MISMATCH.SPECIFIED_WINDOW_FRAME_UNACCEPTED_TYPE] "
                        "RANGE frame boundary cannot have type " + cast_display_type(type));
                }
                if (type.kind == TypeKind::Blob || type.kind == TypeKind::Timestamp ||
                    type.kind == TypeKind::TimestampTz) {
                    throw std::invalid_argument("42K09: [DATATYPE_MISMATCH.RANGE_FRAME_INVALID_TYPE] "
                        "numeric RANGE frame boundary is incompatible with ORDER BY " + cast_display_type(type));
                }
                if (value->kind == ExpressionKind::DecimalLiteral) {
                    throw std::invalid_argument("decimal RANGE offset requires a DECIMAL or floating-point ORDER BY expression");
                }
                if (type.kind == TypeKind::Date) {
                    if (value->type.kind != TypeKind::Integer) {
                        throw std::invalid_argument("DATE RANGE offset must have type INT");
                    }
                    return value;
                }
                if (!signed_integer(type.kind)) {
                    throw std::invalid_argument("integer RANGE offset requires an integer or DATE ORDER BY column");
                }
                return spark_cast(value, type);
            };
            auto lower = typed_offset(window.start_range);
            auto upper = typed_offset(window.end_range);
            if (window.start != NativeWindowBoundary::CurrentRow) call.start_expression = std::move(lower);
            if (window.end != NativeWindowBoundary::CurrentRow) call.end_expression = std::move(upper);
        }
        if (block.aggregation) {
            for (const auto &argument : call.arguments) {
                if (!valid_grouped_window_input(argument)) {
                    throw std::invalid_argument("window input must appear in GROUP BY");
                }
            }
        }
        const bool nullable = call.function != "count" && call.function != "count_star" && call.function != "regr_count";
        const auto type = call.type;
        const bool try_sum = projection.aggregate == Aggregate::TrySum;
        const auto public_type = (projection.aggregate == Aggregate::Sum || try_sum) ?
            spark_sum_type(call.arguments.front()->type) : type;
        const auto register_window = [&](NativeQueryWindow window_call, bool result_nullable) -> Expression {
            block.windows.push_back(std::move(window_call));
            return std::make_shared<const BoundExpression>(BoundExpression{
                ExpressionKind::Scalar, type, result_nullable, 0, 0, {}, "__lemo_native_window",
                static_cast<int64_t>(block.windows.size()), {}});
        };
        Expression sxx;
        if (projection.aggregate == Aggregate::RegrSlope || projection.aggregate == Aggregate::RegrIntercept) {
            auto variance = call;
            variance.function = "regr_sxx";
            sxx = register_window(std::move(variance), true);
        }
        auto result = register_window(std::move(call), nullable);
        if (sxx) return guard_regression(std::move(result), std::move(sxx));
        if (try_sum && type != public_type) return spark_try_cast(std::move(result), public_type);
        return type != public_type ? cast_expression(std::move(result), public_type) : result;
    };
    const ResolveOperand select_operand = [&](const Projection &operand) -> Expression {
        if (operand.aggregate_window) return bind_aggregate_window(operand);
        if (operand.window) return bind_ranking(*operand.window);
        if (operand.aggregate) return bind_aggregate(operand, nullptr);
        if (operand.grouping) return bind_grouping_indicator(*operand.grouping);
        if (operand.predicate) return bind_predicate(*operand.predicate, select_operand);
        if (operand.arithmetic) return bind_arithmetic(operand, select_operand);
        if (operand.null_function) return bind_null_function(operand, select_operand);
        if (!operand.scalar_function.empty()) return bind_scalar_function(operand, select_operand);
        if (operand.conditional) return bind_case(*operand.conditional, select_operand);
        if (operand.cast_target) {
            auto value = select_operand(operand.arguments.front());
            if (is_void(value)) return coerce_void(std::move(value), *operand.cast_target);
            return operand.try_cast ? spark_try_cast(std::move(value), *operand.cast_target) :
                spark_cast(std::move(value), *operand.cast_target);
        }
        if (operand.literal || operand.subquery) return row_operand(operand);
        if (auto id = grouping_id_column({operand.name, operand.qualifier})) return id;
        // Match computed groups against their input descriptors before
        // applying the nullability of the selected grouping set.
        return row_operand(operand);
    };
    std::function<void(const Expression &, bool)> check_grouped_output =
        [&](const Expression &value, bool unresolved_all) {
            if (grouped(value)) return;
            if (value->kind == ExpressionKind::Column) {
                if (unresolved_all) {
                    throw std::invalid_argument("42803: [UNRESOLVED_ALL_IN_GROUP_BY] Cannot infer grouping "
                                                "columns for GROUP BY ALL based on the select clause. "
                                                "Please explicitly specify the grouping columns.");
                }
                throw std::invalid_argument("42803: [MISSING_AGGREGATION] projected column must appear in GROUP BY: " +
                    value->name);
            }
            for (const auto &child : value->children) check_grouped_output(child, unresolved_all);
        };
    for (const auto &item : projections) {
        if (const auto *expanded = std::get_if<BoundProjection>(&item)) {
            if (block.aggregation && !grouped(expanded->expression)) {
                throw std::invalid_argument("42803: [MISSING_AGGREGATION] projected column must appear in GROUP BY: " +
                    expanded->name);
            }
            project(expanded->name, grouping_output(expanded->expression));
            continue;
        }
        const auto &projection = *std::get<const Projection *>(item);
        auto name = projection.alias.value_or(projection.name);
        if (projection.untyped_null) {
            // A VOID column carries only NULLs through the shared typed schema.
            project(name, null_expression({TypeKind::Boolean}), true);
        } else if (projection.aggregate && !projection.aggregate_window) {
            auto value = bind_aggregate(projection, &name);
            project(name, std::move(value));
        } else {
            auto value = select_operand(projection);
            if (block.aggregation) check_grouped_output(value, inferred_all && block.groups.empty());
            const bool grouping_nullable = grouping_set_can_omit(value);
            project(name, std::move(value));
            // Keep the bound expression intact so the planner can match it
            // against the original grouping key and read its output slot.
            block.output_schema.back().nullable |= grouping_nullable;
        }
    }
    if (statement.having) {
        const ResolveOperand having_operand = [&](const Projection &operand) -> Expression {
            if (operand.aggregate_window || operand.window) {
                throw std::invalid_argument("HAVING does not support window functions");
            }
            if (operand.aggregate) return bind_aggregate(operand, nullptr);
            if (operand.grouping) return bind_grouping_indicator(*operand.grouping);
            if (operand.predicate) return bind_predicate(*operand.predicate, having_operand);
            if (operand.conditional) return bind_case(*operand.conditional, having_operand);
            if (operand.arithmetic) return bind_arithmetic(operand, having_operand);
            if (operand.null_function) return bind_null_function(operand, having_operand);
            if (!operand.scalar_function.empty()) return bind_scalar_function(operand, having_operand);
            if (operand.literal) return operand.literal;
            Expression found;
            for (const auto &group : block.groups) {
                if (group->name != operand.name ||
                    (!operand.qualifier.empty() && group->qualifier != operand.qualifier)) continue;
                if (found && (found->relation_id != group->relation_id ||
                              found->column_id != group->column_id)) {
                    throw std::invalid_argument("ambiguous HAVING column: " + operand.name);
                }
                found = group;
            }
            if (found) return grouping_output(std::move(found));
            if (operand.qualifier.empty()) {
                for (const auto &output : block.projections) {
                    if (output.name != operand.name) continue;
                    if (found) throw std::invalid_argument("ambiguous HAVING alias: " + operand.name);
                    found = output.expression;
                }
            }
            if (found) return found;
            if (auto input = find_column_ref({operand.name, operand.qualifier})) return input;
            if (auto id = grouping_id_column({operand.name, operand.qualifier})) return id;
            if (auto clock = resolve_bare_clock({operand.name, operand.qualifier})) return clock;
            throw std::invalid_argument("HAVING requires a grouped column or output alias: " + operand.name);
        };
        block.having = bind_predicate(*statement.having, having_operand);
        check_grouped_output(block.having, false);
    }
    if (statement.filter) block.filter = bind_predicate(*statement.filter, row_operand);
    const ResolveOperand sort_operand = [&](const Projection &operand) -> Expression {
        if (operand.aggregate && block.aggregation) return bind_aggregate(operand, nullptr);
        if (operand.grouping) return bind_grouping_indicator(*operand.grouping);
        return bind_row_operand(operand, sort_operand, [&](const Column &reference) -> Expression {
            if (reference.qualifier.empty()) {
                if (const auto index = find_visible(block.projections, reference.name)) {
                    return block.projections[*index].expression;
                }
            }
            if (auto id = grouping_id_column(reference)) return id;
            return grouping_output(column(reference));
        });
    };
    bind_terminal(block, statement, block.projections, [&](const Column &reference, bool expand_all) -> Expression {
        if (block.distinct && reference.qualifier.empty()) return {};
        auto input = find_column_ref(reference, expand_all);
        if (!input) {
            if (auto id = grouping_id_column(reference)) return id;
            return resolve_bare_clock(reference);
        }
        if (input && block.distinct && std::none_of(block.projections.begin(), block.projections.end(),
                [&](const auto &projection) { return same_expression(input, projection.expression); })) return {};
        if (!input || !block.aggregation) return input;
        return grouped(input) ? grouping_output(std::move(input)) : Expression{};
    }, [&](const Projection &operand) {
        auto key = operand.untyped_null ? null_expression({TypeKind::Boolean}) : sort_operand(operand);
        if (block.aggregation) check_grouped_output(key, false);
        return key;
    });
}

void bind_terminal(NativeQueryBlock &block, const Select &statement, const std::vector<BoundProjection> &outputs,
                   const std::function<Expression(const Column &, bool)> &resolve_input,
                   const std::function<Expression(const Projection &)> &resolve_expression) {
    for (const auto &order : statement.order) {
        if (std::holds_alternative<std::monostate>(order.output)) continue;
        Expression key;
        if (const auto *ordinal = std::get_if<int32_t>(&order.output)) {
            if (*ordinal <= 0 || static_cast<size_t>(*ordinal) > outputs.size()) {
                throw std::invalid_argument("42805: [ORDER_BY_POS_OUT_OF_RANGE] ORDER BY position " +
                    std::to_string(*ordinal) + " is outside the SELECT list of size " + std::to_string(outputs.size()));
            }
            key = outputs.at(*ordinal - 1).expression;
        } else if (const auto *expression = std::get_if<Projection>(&order.output)) {
            if (!resolve_expression) throw std::invalid_argument("ORDER BY expression requires a SELECT query block");
            key = resolve_expression(*expression);
        } else {
            const auto &reference = std::get<Column>(order.output);
            const auto &name = reference.name;
            const bool expand_all = reference.qualifier.empty() && statement.order.size() == 1 && ascii_lower(name) == "all";
            if (reference.qualifier.empty()) {
                for (const auto &projection : outputs) {
                    if (projection.name != name && !(expand_all && ascii_lower(projection.name) == "all")) continue;
                    if (key) throw std::invalid_argument("ambiguous ORDER BY name: " + name);
                    key = projection.expression;
                }
            }
            if (!key && resolve_input) key = resolve_input(reference, expand_all);
            if (!key && !reference.qualifier.empty()) {
                throw std::invalid_argument("unresolved ORDER BY column: " + reference.qualifier + "." + name);
            }
            if (!key && expand_all) {
                // Spark resolves a real source column before expanding ALL.
                // A source column excluded by the query scope still blocks expansion.
                for (const auto &input : block.inputs) {
                    for (const auto &field : input.schema) {
                        if (ascii_lower(field.name) == "all") {
                            throw std::invalid_argument("ORDER BY ALL source column must be projected");
                        }
                    }
                }
                for (const auto &projection : outputs) {
                    block.order.push_back({projection.expression, order.descending, order.nulls_first});
                }
                continue;
            }
            if (!key) throw std::invalid_argument("ORDER BY requires a projected name: " + name);
        }
        block.order.push_back({std::move(key), order.descending, order.nulls_first});
    }
    block.limit = statement.limit;
    block.offset = statement.offset;
    block.has_slice = block.limit.has_value() || block.offset != 0;
}

DataType set_type(const DataType &left, const DataType &right) {
    if (left == right) return left;
    if (signed_integer(left.kind) && signed_integer(right.kind)) {
        for (auto kind : {TypeKind::BigInt, TypeKind::Integer, TypeKind::SmallInt, TypeKind::TinyInt}) {
            if (left.kind == kind || right.kind == kind) return {kind};
        }
    }
    if (left.kind == TypeKind::Decimal && right.kind == TypeKind::Decimal) {
        const auto scale = std::max(left.scale, right.scale);
        const auto integral = std::max(left.precision - left.scale, right.precision - right.scale);
        if (integral + scale <= 38) return {TypeKind::Decimal, integral + scale, scale};
    }
    throw std::invalid_argument("set operation column types are incompatible");
}

std::vector<BoundProjection> set_columns(const Schema &schema) {
    std::vector<BoundProjection> outputs;
    for (const auto &field : schema) {
        outputs.push_back({field.name, bind_column(1, "set_output", schema, field.name)});
    }
    return outputs;
}

DataType spark_common_type(DataType left, DataType right) {
    if (left == right) return left;
    if (date_timestamp_pair(left.kind, right.kind)) return {TypeKind::Timestamp};
    if (floating_point(left.kind) || floating_point(right.kind)) {
        const auto numeric = [](TypeKind kind) {
            return signed_integer(kind) || kind == TypeKind::Decimal || floating_point(kind);
        };
        if (numeric(left.kind) && numeric(right.kind)) return {TypeKind::Double};
    }
    if (left.kind == TypeKind::Decimal || right.kind == TypeKind::Decimal) {
        return set_type(decimal_integer_type(left), decimal_integer_type(right));
    }
    return set_type(left, right);
}

DataType spark_value_common_type(DataType left, DataType right) {
    if (widens_to_timestamp_ltz(left.kind, right.kind) ||
        widens_to_timestamp_ltz(right.kind, left.kind)) {
        return {TypeKind::TimestampTz};
    }
    return spark_common_type(left, right);
}

DataType spark_set_type(DataType left, DataType right) {
    if (left.kind == TypeKind::Varchar || right.kind == TypeKind::Varchar) {
        const auto other = left.kind == TypeKind::Varchar ? right : left;
        if (signed_integer(other.kind)) return {TypeKind::BigInt};
        if (floating_point(other.kind) || other.kind == TypeKind::Decimal) return {TypeKind::Double};
        if (other.kind == TypeKind::Boolean || other.kind == TypeKind::Date || other.kind == TypeKind::Blob) {
            return other;
        }
    }
    return spark_value_common_type(left, right);
}

void bind_range(NativeQueryBlock &block, const NativeQueryGenerator &generator,
                std::vector<bool> &void_columns) {
    NativeQueryInput input;
    input.kind = NativeQueryInputKind::IntegerSeries;
    input.alias = "set_output";
    input.schema = {{1, "id", {TypeKind::BigInt}, false}};
    input.generator = generator;
    block.output_schema = input.schema;
    block.projections = set_columns(input.schema);
    block.inputs.push_back(std::move(input));
    block.joins = {{1, 0, 0, NativeJoinKind::Inner, {}}};
    block.join_root = 1;
    void_columns.push_back(false);
}

void bind_values(NativeQueryBlock &block, const std::vector<std::vector<Expression>> &rows,
                 std::vector<bool> &void_columns) {
    NativeQueryInput input;
    input.kind = NativeQueryInputKind::Values;
    input.alias = "set_output";
    const auto width = rows.front().size();
    for (size_t i = 0; i < width; ++i) {
        std::optional<DataType> type;
        bool nullable = false;
        for (const auto &row : rows) {
            if (row[i]) {
                type = type ? spark_value_common_type(*type, row[i]->type) : row[i]->type;
                nullable |= row[i]->nullable;
            } else nullable = true;
        }
        void_columns.push_back(!type);
        input.schema.push_back({static_cast<uint32_t>(i + 1), "col" + std::to_string(i + 1),
                                type.value_or(DataType{TypeKind::Boolean}), nullable});
    }
    for (const auto &row : rows) {
        auto &bound = input.rows.emplace_back();
        for (size_t i = 0; i < width; ++i) {
            const auto &type = input.schema[i].type;
            const auto &value = row[i];
            bound.push_back(!value ? null_expression(type) : value->type == type ? value :
                widens_to_timestamp_ltz(value->type.kind, type.kind) ? spark_cast(value, type) :
                cast_expression(value, type));
        }
    }
    block.output_schema = input.schema;
    block.projections = set_columns(input.schema);
    block.inputs.push_back(std::move(input));
    block.joins = {{1, 0, 0, NativeJoinKind::Inner, {}}};
    block.join_root = 1;
}

uint32_t align_set_branch(NativeQuery &query, uint32_t child, const Schema &target,
                          const std::vector<bool> &void_columns) {
    const auto &schema = query.native_blocks.at(child - 1).output_schema;
    const auto needs_projection = [&](size_t index) {
        return schema[index].type != target[index].type &&
            (void_columns[index] || schema[index].type.kind == TypeKind::Varchar ||
             target[index].type.kind == TypeKind::Decimal ||
             floating_point(target[index].type.kind) ||
             widens_to_timestamp_ltz(schema[index].type.kind, target[index].type.kind) ||
             date_timestamp_pair(schema[index].type.kind, target[index].type.kind));
    };
    size_t first = 0;
    while (first < target.size() && !needs_projection(first)) ++first;
    if (first == target.size()) return child;
    auto outputs = set_columns(schema);
    auto aligned_schema = schema;
    for (size_t i = first; i < target.size(); ++i) {
        if (!needs_projection(i)) continue;
        auto &expression = outputs[i].expression;
        expression = void_columns[i] ? cast_expression(expression, target[i].type) : spark_cast(expression, target[i].type);
        aligned_schema[i].type = expression->type;
        aligned_schema[i].nullable = expression->nullable;
    }
    NativeQueryBlock wrapper;
    auto &input = wrapper.inputs.emplace_back();
    input.query = child;
    input.alias = "set_output";
    input.schema = schema;
    wrapper.output_schema = std::move(aligned_schema);
    wrapper.projections = std::move(outputs);
    wrapper.joins = {{1, 0, 0, NativeJoinKind::Inner, {}}};
    wrapper.join_root = 1;
    query.native_blocks.push_back(std::move(wrapper));
    return static_cast<uint32_t>(query.native_blocks.size());
}

std::vector<std::string> normalize_projection_names(NativeQueryBlock &block) {
    std::set<std::string> names;
    const auto needs_internal_names = std::any_of(block.output_schema.begin(), block.output_schema.end(),
        [&](const auto &field) {
            return !names.insert(field.name).second ||
                std::any_of(field.name.begin(), field.name.end(), [](unsigned char character) {
                    return character < 32 || character >= 127;
                });
        });
    if (!needs_internal_names) return {};
    // Keep SQL labels for frontend resolution and public metadata. Internal
    // names must be unique printable ASCII for Catalyst and analysis metadata.
    std::vector<std::string> labels;
    for (size_t i = 0; i < block.output_schema.size(); ++i) {
        auto &field = block.output_schema[i];
        labels.push_back(std::move(field.name));
        field.name = "__spark_output_" + std::to_string(i + 1);
        block.projections.at(i).name = field.name;
    }
    return labels;
}

} // namespace

BoundQuery bind_query(const Query &statement, const std::vector<SourceBinding> &bindings) {
    BoundQuery result;
    auto &query = result.query;
    query.relational.emplace();
    std::optional<std::string> query_timestamp;
    // Binding can insert branch projections before the current query term.
    // Translate parser IDs at each reference and resolve forward CTE owners last.
    std::vector<uint32_t> block_ids{0};
    std::vector<BlockOutput> block_outputs(1);
    std::vector<std::pair<uint32_t, uint32_t>> cte_owners;
    for (const auto &term : statement) {
        BlockOutput output;
        if (!term.left) {
            if (term.generator) {
                auto &block = query.native_blocks.emplace_back();
                bind_range(block, *term.generator, output.void_columns);
                bind_terminal(block, term.statement, block.projections);
            } else if (term.rows.empty()) {
                bind_select(query, term.statement, bindings, block_ids, block_outputs, output.void_columns,
                    query_timestamp);
            } else {
                auto &block = query.native_blocks.emplace_back();
                std::vector<std::vector<Expression>> rows;
                rows.reserve(term.rows.size());
                for (const auto &projections : term.rows) {
                    Select row;
                    row.projections = projections;
                    NativeQuery scalar_query;
                    std::vector<bool> void_cells;
                    bind_select(scalar_query, row, {}, {}, {}, void_cells, query_timestamp);
                    auto &cells = rows.emplace_back();
                    const auto &scalar_block = scalar_query.native_blocks.front();
                    if (!scalar_block.aggregates.empty() || !scalar_block.windows.empty()) {
                        throw std::invalid_argument("VALUES requires scalar expressions");
                    }
                    const auto &bound = scalar_block.projections;
                    for (size_t i = 0; i < bound.size(); ++i) {
                        cells.push_back(void_cells.at(i) ? Expression{} : bound[i].expression);
                    }
                }
                bind_values(block, rows, output.void_columns);
                bind_terminal(block, term.statement, block.projections);
            }
            auto &block = query.native_blocks.back();
            output.labels = normalize_projection_names(block);
            block_outputs.push_back(std::move(output));
            block.ordinary_cte = term.cte_owner != 0;
            const auto id = static_cast<uint32_t>(query.native_blocks.size());
            block_ids.push_back(id);
            if (term.cte_owner) cte_owners.emplace_back(id, term.cte_owner);
            continue;
        }
        auto left_id = block_ids.at(term.left);
        auto right_id = block_ids.at(term.right);
        auto schema = query.native_blocks.at(left_id - 1).output_schema;
        const auto &left_void = block_outputs.at(term.left).void_columns;
        output.void_columns = left_void;
        if (right_id) {
            const auto &right = query.native_blocks.at(right_id - 1).output_schema;
            const auto &right_void = block_outputs.at(term.right).void_columns;
            if (schema.size() != right.size()) {
                throw std::invalid_argument("42826: [NUM_COLUMNS_MISMATCH] the first input has " +
                    std::to_string(schema.size()) + " columns and the second input has " +
                    std::to_string(right.size()) + " columns");
            }
            for (size_t i = 0; i < schema.size(); ++i) {
                if (left_void[i]) schema[i].type = right[i].type;
                else if (!right_void[i]) schema[i].type = spark_set_type(schema[i].type, right[i].type);
                output.void_columns[i] = left_void[i] && right_void[i];
            }
            left_id = align_set_branch(query, left_id, schema, left_void);
            right_id = align_set_branch(query, right_id, schema, right_void);
            const auto &left_schema = query.native_blocks.at(left_id - 1).output_schema;
            const auto &right_schema = query.native_blocks.at(right_id - 1).output_schema;
            const bool is_union = term.kind == NativeQueryKind::UnionAll || term.kind == NativeQueryKind::UnionDistinct;
            const bool intersect = term.kind == NativeQueryKind::IntersectAll || term.kind == NativeQueryKind::IntersectDistinct;
            for (size_t i = 0; i < schema.size(); ++i) {
                const bool left = left_schema[i].nullable;
                const bool right = right_schema[i].nullable;
                schema[i].nullable = is_union ? left || right : intersect ? left && right : left;
            }
        }
        auto &block = query.native_blocks.emplace_back();
        block.kind = term.kind;
        block.ordinary_cte = term.cte_owner != 0;
        block.output_schema = std::move(schema);
        auto outputs = set_columns(block.output_schema);
        auto labels = block_outputs.at(term.left).labels;
        for (size_t i = 0; i < labels.size(); ++i) outputs[i].name = labels[i];
        if (term.right) {
            block.left = left_id;
            block.right = right_id;
        } else {
            auto &input = block.inputs.emplace_back();
            input.query = left_id;
            input.alias = "set_output";
            input.schema = block.output_schema;
            block.joins = {{1, 0, 0, NativeJoinKind::Inner, {}}};
            block.join_root = 1;
            if (!term.column_aliases.empty()) {
                if (term.column_aliases.size() != outputs.size()) {
                    throw std::invalid_argument("42802: [ASSIGNMENT_ARITY_MISMATCH] "
                        "column alias count must match query output (" + std::to_string(term.column_aliases.size()) +
                        " aliases for " + std::to_string(outputs.size()) + " columns)");
                }
                for (size_t i = 0; i < outputs.size(); ++i) {
                    outputs[i].name = term.column_aliases[i];
                }
            }
            for (size_t i = 0; i < outputs.size(); ++i) block.output_schema[i].name = outputs[i].name;
            block.projections = outputs;
        }
        bind_terminal(block, term.statement, outputs);
        output.labels = term.right ? std::move(labels) : normalize_projection_names(block);
        block_outputs.push_back(std::move(output));
        const auto id = static_cast<uint32_t>(query.native_blocks.size());
        block_ids.push_back(id);
        if (term.cte_owner) cte_owners.emplace_back(id, term.cte_owner);
    }
    for (const auto &[id, owner] : cte_owners) {
        query.native_blocks.at(id - 1).parent = block_ids.at(owner);
    }
    query.native_root = static_cast<uint32_t>(query.native_blocks.size());
    result.output_labels = std::move(block_outputs.back().labels);
    result.void_output_columns = std::move(block_outputs.back().void_columns);
    validate_native_query(query);
    return result;
}

static bool strict_insert_assignment(const DataType &source, const DataType &target) {
    constexpr TypeKind precedence[] = {TypeKind::TinyInt, TypeKind::SmallInt, TypeKind::Integer,
                                       TypeKind::BigInt, TypeKind::Float, TypeKind::Double};
    constexpr uint32_t integral_precision[] = {3, 5, 10, 20};
    const auto source_rank = std::find(std::begin(precedence), std::end(precedence), source.kind) -
        std::begin(precedence);
    const auto target_rank = std::find(std::begin(precedence), std::end(precedence), target.kind) -
        std::begin(precedence);
    if (target.kind == TypeKind::Decimal) {
        if (source.kind == TypeKind::Decimal) {
            return source.scale <= target.scale &&
                source.precision - source.scale <= target.precision - target.scale;
        }
        return source_rank < 4 && integral_precision[source_rank] <= target.precision - target.scale;
    }
    if (source.kind == TypeKind::Decimal && target_rank < 4) {
        return source.scale == 0 && source.precision < integral_precision[target_rank];
    }
    return (source_rank < target_rank && target_rank < 6) || target.kind == TypeKind::Varchar ||
        widens_to_timestamp_ltz(source.kind, target.kind) ||
        (source.kind == TypeKind::Date && target.kind == TypeKind::Timestamp);
}

static Expression legacy_insert_cast(Expression value, const DataType &target) {
    const auto source = value->type.kind;
    if (value->type == target || strict_insert_assignment(value->type, target)) {
        return spark_cast(std::move(value), target);
    }
    if (target.kind == TypeKind::Decimal && (signed_integer(source) || source == TypeKind::Decimal)) {
        if (signed_integer(source)) {
            value = cast_expression(std::move(value), {TypeKind::Decimal, 20, 0});
        }
        const auto input = value->type;
        const auto integer_digits = target.precision - target.scale;
        if (input.precision - input.scale < integer_digits) {
            return spark_cast(std::move(value), target);
        }
        // A half-way tie rounds away from zero. Test the first overflowing
        // magnitude before the native cast rounds and narrows the value.
        std::string limit = input.scale > target.scale
            ? (integer_digits ? std::string(integer_digits, '9') : "0") +
                "." + std::string(target.scale, '9') + "5"
            : "1" + std::string(integer_digits, '0');
        const DataType boolean{TypeKind::Boolean};
        const auto compare = [&](const char *operation, std::string threshold) {
            auto literal = std::make_shared<const BoundExpression>(BoundExpression{
                ExpressionKind::DecimalLiteral, input, false, 0, 0, {}, std::move(threshold), 0, {}});
            return std::make_shared<const BoundExpression>(BoundExpression{
                ExpressionKind::Compare, boolean, value->nullable, 0, 0, {}, operation, 0,
                {value, std::move(literal)}});
        };
        auto overflow = std::make_shared<const BoundExpression>(BoundExpression{
            ExpressionKind::Or, boolean, value->nullable, 0, 0, {}, {}, 0,
            {compare(">=", limit), compare("<=", "-" + limit)}});
        return std::make_shared<const BoundExpression>(BoundExpression{
            ExpressionKind::Case, target, true, 0, 0, {}, {}, 0,
            {std::move(overflow), null_expression(target), spark_cast(value, target)}});
    }
    if (source == TypeKind::Decimal && signed_integer(target.kind)) {
        const DataType wide{TypeKind::Decimal, 20, 0};
        const DataType boolean{TypeKind::Boolean};
        const char *period_text;
        const char *half_text;
        switch (target.kind) {
        case TypeKind::TinyInt: period_text = "256"; half_text = "128"; break;
        case TypeKind::SmallInt: period_text = "65536"; half_text = "32768"; break;
        case TypeKind::Integer: period_text = "4294967296"; half_text = "2147483648"; break;
        default: period_text = "18446744073709551616"; half_text = "9223372036854775808"; break;
        }
        const auto decimal = [&](std::string text) {
            return std::make_shared<const BoundExpression>(BoundExpression{
                ExpressionKind::DecimalLiteral, wide, false, 0, 0, {}, std::move(text), 0, {}});
        };
        // Truncate before taking the residue, so an expanded decimal never passes through DOUBLE.
        const DataType integral{TypeKind::Decimal, value->type.precision, 0};
        if (value->type.scale != 0) {
            value = std::make_shared<const BoundExpression>(BoundExpression{
                ExpressionKind::Scalar, integral, value->nullable, 0, 0, {}, "trunc", 0, {value}});
        }
        const auto period = decimal(period_text);
        const auto residue = cast_expression(compose_arithmetic(Arithmetic::Remainder, std::move(value), period), wide);
        const auto compare = [&](const char *op, std::string threshold) {
            return std::make_shared<const BoundExpression>(BoundExpression{
                ExpressionKind::Compare, boolean, residue->nullable, 0, 0, {}, op, 0,
                {residue, decimal(std::move(threshold))}});
        };
        return std::make_shared<const BoundExpression>(BoundExpression{
            ExpressionKind::Case, target, true, 0, 0, {}, {}, 0,
            {compare(">=", half_text), cast_expression(compose_arithmetic(Arithmetic::Subtract, residue, period), target),
             compare("<", "-" + std::string(half_text)),
             cast_expression(compose_arithmetic(Arithmetic::Add, residue, period), target),
             cast_expression(residue, target)}});
    }
    if (source == TypeKind::Double && target.kind == TypeKind::Float) {
        return spark_double_to_float(value);
    }
    if (floating_point(source) && signed_integer(target.kind)) {
        const DataType integer{TypeKind::Integer};
        if (target.kind == TypeKind::TinyInt || target.kind == TypeKind::SmallInt) {
            // Spark narrows these two types after Java's saturating conversion to INT.
            return legacy_insert_cast(legacy_insert_cast(std::move(value), integer), target);
        }
        const DataType real{TypeKind::Double};
        const DataType boolean{TypeKind::Boolean};
        value = spark_cast(std::move(value), real);
        const auto compare = [&](const char *operation, const char *threshold) {
            auto limit = std::make_shared<const BoundExpression>(BoundExpression{
                ExpressionKind::DoubleLiteral, real, false, 0, 0, {}, threshold, 0, {}});
            return std::make_shared<const BoundExpression>(BoundExpression{
                ExpressionKind::Compare, boolean, value->nullable, 0, 0, {}, operation, 0,
                {value, std::move(limit)}});
        };
        const bool bigint = target.kind == TypeKind::BigInt;
        const auto bound = [&](int64_t limit) {
            return cast_expression(integer_literal(limit, 'L'), target);
        };
        return std::make_shared<const BoundExpression>(BoundExpression{
            ExpressionKind::Case, target, true, 0, 0, {}, {}, 0,
            {compare("=", "NaN"), bound(0),
             compare(">=", bigint ? "9223372036854775808" : "2147483648"), bound(bigint ? INT64_MAX : INT32_MAX),
             compare("<=", bigint ? "-9223372036854775808" : "-2147483648"), bound(bigint ? INT64_MIN : INT32_MIN),
             spark_floating_integer_cast(value, target)}});
    }
    if (source == TypeKind::Varchar && (target.kind == TypeKind::Boolean || floating_point(target.kind) ||
                                        target.kind == TypeKind::Blob)) {
        return spark_try_cast(std::move(value), target);
    }
    if (source == TypeKind::Varchar && signed_integer(target.kind)) {
        const DataType text{TypeKind::Varchar};
        const DataType integer{TypeKind::Integer};
        const DataType boolean{TypeKind::Boolean};
        const auto scalar = [](const char *name, DataType result, std::vector<Expression> arguments) {
            return std::make_shared<const BoundExpression>(BoundExpression{
                ExpressionKind::Scalar, result, true, 0, 0, {}, name, 0, std::move(arguments)});
        };
        const auto decimal_point = std::make_shared<const BoundExpression>(BoundExpression{
            ExpressionKind::TextLiteral, text, false, 0, 0, {}, ".", 0, {}});
        auto trimmed = trim_cast_text(value);
        auto point = scalar("strpos", integer, {trimmed, decimal_point});
        auto has_point = std::make_shared<const BoundExpression>(BoundExpression{
            ExpressionKind::Compare, boolean, true, 0, 0, {}, ">", 0, {point, integer_literal(0, 0)}});
        auto prefix_length = compose_arithmetic(Arithmetic::Subtract, point, integer_literal(1, 0));
        auto prefix = scalar("left", text, {trimmed, std::move(prefix_length)});
        auto signed_digits = scalar("is_integer_text", boolean, {prefix});
        auto integer_part = std::make_shared<const BoundExpression>(BoundExpression{
            ExpressionKind::Case, target, true, 0, 0, {}, {}, 0,
            {std::move(signed_digits), spark_try_cast(std::move(prefix), target), cast_expression(integer_literal(0, 0), target)}});
        // Appending a digit also admits the legacy "." and "+." spellings as zero.
        auto zero_digit = std::make_shared<const BoundExpression>(BoundExpression{
            ExpressionKind::TextLiteral, text, false, 0, 0, {}, "0", 0, {}});
        auto fixed_point = scalar("is_fixed_point_text", boolean,
                                  {scalar("concat_operator", text, {trimmed, std::move(zero_digit)})});
        auto decimal_value = std::make_shared<const BoundExpression>(BoundExpression{
            ExpressionKind::Case, target, true, 0, 0, {}, {}, 0,
            {std::move(fixed_point), std::move(integer_part), null_expression(target)}});
        return std::make_shared<const BoundExpression>(BoundExpression{
            ExpressionKind::Case, target, true, 0, 0, {}, {}, 0,
            {std::move(has_point), std::move(decimal_value), spark_try_cast(std::move(trimmed), target)}});
    }
    if (signed_integer(source) && signed_integer(target.kind)) {
        const int bits = target.kind == TypeKind::TinyInt ? 8 : target.kind == TypeKind::SmallInt ? 16 : 32;
        const int64_t period = int64_t{1} << bits;
        auto wide = cast_expression(std::move(value), {TypeKind::BigInt});
        auto residue = compose_arithmetic(Arithmetic::PositiveModulo, std::move(wide), integer_literal(period, 'L'));
        auto wraps_negative = std::make_shared<const BoundExpression>(BoundExpression{
            ExpressionKind::Compare, {TypeKind::Boolean}, true, 0, 0, {}, ">=",
            0, {residue, integer_literal(period / 2, 'L')}});
        auto negative = compose_arithmetic(Arithmetic::Subtract, residue, integer_literal(period, 'L'));
        auto wrapped = std::make_shared<const BoundExpression>(BoundExpression{
            ExpressionKind::Case, {TypeKind::BigInt}, true, 0, 0, {}, {},
            0, {std::move(wraps_negative), std::move(negative), std::move(residue)}});
        return cast_expression(std::move(wrapped), target);
    }
    if (source == TypeKind::Boolean && (signed_integer(target.kind) || floating_point(target.kind) ||
                                       target.kind == TypeKind::Decimal)) {
        return spark_cast(std::move(value), target);
    }
    throw std::invalid_argument("LEGACY INSERT conversion from " + type_sql(value->type) +
                                " to " + type_sql(target) + " is not supported");
}

StatementPlan bind_insert(BoundQuery input, SourceBinding target, const InsertQuery &insert) {
    auto &query = input.query;
    const auto &schema = query.native_blocks.at(query.native_root - 1).output_schema;
    const bool named = insert.by_name || !insert.columns.empty();
    if (!insert.columns.empty()) {
        std::set<std::string> names;
        for (const auto &name : insert.columns) {
            if (!names.insert(ascii_lower(name)).second) {
                throw std::invalid_argument("[COLUMN_ALREADY_EXISTS] Duplicate INSERT target column: " + name);
            }
        }
    }
    const auto expected_width = insert.columns.empty() ? target.source_schema.size() : insert.columns.size();
    if (schema.size() > expected_width || (!insert.by_name && schema.size() < expected_width)) {
        const auto *condition = schema.size() > expected_width
            ? "TOO_MANY_DATA_COLUMNS" : "NOT_ENOUGH_DATA_COLUMNS";
        throw std::invalid_argument("[INSERT_COLUMN_ARITY_MISMATCH." + std::string(condition) +
            "] INSERT into " + target.source_name + " expected " + std::to_string(expected_width) +
            " columns but the query returned " + std::to_string(schema.size()));
    }
    const auto missing = schema.size();
    const auto ambiguous = missing + 1;
    std::vector<size_t> source_order(target.source_schema.size(), missing);
    if (named) {
        std::map<std::string, size_t> destinations;
        std::string extra_columns;
        for (size_t i = 0; i < target.source_schema.size(); ++i) {
            if (!destinations.emplace(ascii_lower(target.source_schema[i].name), i).second) {
                throw std::invalid_argument("ambiguous INSERT target schema");
            }
        }
        for (size_t i = 0; i < schema.size(); ++i) {
            const auto &name = insert.by_name
                ? (input.output_labels.empty() ? schema[i].name : input.output_labels[i])
                : insert.columns[i];
            const auto destination = destinations.find(ascii_lower(name));
            if (destination == destinations.end()) {
                if (insert.by_name) {
                    if (!extra_columns.empty()) extra_columns += ", ";
                    extra_columns += name;
                    continue;
                }
                std::string candidates;
                for (size_t candidate = 0; candidate < std::min<size_t>(5, target.source_schema.size()); ++candidate) {
                    if (!candidates.empty()) candidates += ", ";
                    candidates += target.source_schema[candidate].name;
                }
                throw std::invalid_argument("42703: [UNRESOLVED_COLUMN.WITH_SUGGESTION] Unknown INSERT column " +
                    name + " for " + target.source_name + ". Target columns: " + candidates);
            }
            auto &index = source_order[destination->second];
            index = index == missing ? i : ambiguous;
        }
        for (size_t i = 0; i < source_order.size(); ++i) {
            const auto &field = target.source_schema[i];
            if (source_order[i] == missing && (!insert.use_nulls_for_missing_columns || !field.nullable)) {
                throw std::invalid_argument(
                    "KD000: [INCOMPATIBLE_DATA_FOR_TABLE.CANNOT_FIND_DATA] INSERT into " +
                    target.source_name + " is missing data for target column: " + field.name);
            }
            if (source_order[i] == ambiguous) {
                throw std::invalid_argument("KD000: [INCOMPATIBLE_DATA_FOR_TABLE.AMBIGUOUS_COLUMN_NAME] "
                                            "Ambiguous INSERT output column: " + field.name);
            }
        }
        if (!extra_columns.empty()) {
            throw std::invalid_argument("KD000: [INCOMPATIBLE_DATA_FOR_TABLE.EXTRA_COLUMNS] INSERT into " +
                                        target.source_name + " has extra output columns: " + extra_columns);
        }
    } else {
        std::iota(source_order.begin(), source_order.end(), size_t{0});
    }
    bool project = schema.size() != target.source_schema.size();
    for (size_t i = 0; !project && i < schema.size(); ++i) {
        if (source_order[i] != i || schema[i].type != target.source_schema[i].type) {
            project = true;
            break;
        }
    }
    if (project) {
        NativeQueryBlock block;
        auto &relation = block.inputs.emplace_back();
        relation.query = query.native_root;
        relation.alias = "set_output";
        relation.schema = schema;
        block.joins = {{1, 0, 0, NativeJoinKind::Inner, {}}};
        block.join_root = 1;
        auto columns = set_columns(schema);
        for (size_t i = 0; i < source_order.size(); ++i) {
            const auto source = source_order[i];
            const auto &field = target.source_schema[i];
            if (source == missing) {
                block.output_schema.push_back({static_cast<uint32_t>(i + 1), field.name, field.type, true});
                block.projections.push_back({field.name, null_expression(field.type)});
                continue;
            }
            auto expression = std::move(columns[source].expression);
            const auto &type = field.type;
            const bool untyped_null = input.void_output_columns.at(source);
            const auto numeric = [](TypeKind kind) {
                return signed_integer(kind) || floating_point(kind) || kind == TypeKind::Decimal;
            };
            const auto datetime = [](TypeKind kind) {
                return kind == TypeKind::Date || kind == TypeKind::Timestamp;
            };
            const auto source_kind = expression->type.kind;
            const bool datetime_assignment = (datetime(source_kind) && datetime(type.kind)) ||
                widens_to_timestamp_ltz(source_kind, type.kind);
            const bool legacy = insert.store_assignment_policy == StoreAssignmentPolicy::Legacy;
            const bool assignable = insert.store_assignment_policy == StoreAssignmentPolicy::Strict
                ? strict_insert_assignment(expression->type, type)
                : type.kind == TypeKind::Varchar || (numeric(source_kind) && numeric(type.kind)) ||
                    datetime_assignment;
            if (!untyped_null && expression->type != type && !legacy && !assignable) {
                throw std::invalid_argument(
                    "[INCOMPATIBLE_DATA_FOR_TABLE.CANNOT_SAFELY_CAST] INSERT cannot implicitly assign " +
                    type_sql(expression->type) + " to " + type_sql(type) + " for " + target.source_name +
                    "." + field.name);
            }
            expression = untyped_null ? cast_expression(expression, type) :
                legacy ? legacy_insert_cast(std::move(expression), type) : spark_cast(std::move(expression), type);
            const auto &name = target.source_schema[i].name;
            block.output_schema.push_back({static_cast<uint32_t>(i + 1), name, expression->type, expression->nullable});
            block.projections.push_back({name, std::move(expression)});
        }
        query.native_blocks.push_back(std::move(block));
        query.native_root = static_cast<uint32_t>(query.native_blocks.size());
    }
    StatementPlan statement{std::move(query), std::move(target)};
    validate_statement(statement);
    return statement;
}
} // namespace lemo::spark_sql
