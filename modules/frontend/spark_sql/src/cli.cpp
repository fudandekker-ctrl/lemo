#include "lemo/frontend/spark_sql.hpp"

#include "adapter.hpp"
#include "lemo/client/cluster.hpp"
#include "lemo/common/log_record.hpp"
#include "lemo/plan/native_analysis.hpp"
#include "lemo/plan/native_query.hpp"
#include "lemo/protocol/result_wire.hpp"

#include <algorithm>
#include <cctype>
#include <charconv>
#include <chrono>
#include <csignal>
#include <cstdlib>
#include <fstream>
#include <iostream>
#include <iterator>
#include <random>
#include <regex>
#include <sstream>
#include <thread>
#include <unistd.h>

namespace lemo {
namespace {

volatile std::sig_atomic_t interrupted = 0;

void interrupt(int signal) {
    interrupted = signal;
}

void check_interrupt() {
    if (interrupted) throw std::runtime_error("query interrupted");
}

void install_signal_handler(int signal, void (*handler)(int)) {
    struct sigaction action {};
    action.sa_handler = handler;
    if (sigemptyset(&action.sa_mask) != 0 || sigaction(signal, &action, nullptr) != 0) {
        throw std::runtime_error("could not install Spark SQL signal handler");
    }
}

std::string setting(const char *name) {
    const char *value = std::getenv(name);
    if (!value || !*value) throw std::invalid_argument(std::string("missing deployment setting ") + name);
    return value;
}

bool allowed_source(const std::string &name, const char *variable) {
    std::istringstream sources(setting(variable));
    std::string source;
    while (std::getline(sources, source)) {
        if (source == name) return true;
    }
    return false;
}

void authorize_source(const std::string &name) {
    if (!allowed_source(name, "LEMO_SPARK_SQL_READ_SOURCES")) {
        throw std::invalid_argument("Spark SQL source is not authorized: " + name);
    }
}

bool terminal(const QueryStatus &status) {
    return status.state == "succeeded" || status.state == "failed" || status.state == "cancelled";
}

void wait_for_success(ClusterClient &client, const std::string &id) {
    using Clock = std::chrono::steady_clock;
    auto busy_deadline = Clock::now() + std::chrono::seconds(10);
    for (;;) {
        check_interrupt();
        QueryStatus status;
        try {
            status = client.wait_query(id, 1000);
        } catch (const WorkerBusy &) {
            if (Clock::now() >= busy_deadline) throw;
            std::this_thread::sleep_for(std::chrono::milliseconds(50));
            continue;
        }
        check_interrupt();
        if (status.id != id) throw std::runtime_error("query status identity mismatch");
        if (status.state == "succeeded") return;
        if (terminal(status)) throw std::runtime_error(status.sqlstate + ": " + status.message);
        busy_deadline = Clock::now() + std::chrono::seconds(10);
    }
}

void release_completed_query(ClusterClient &client, const std::string &id) {
    constexpr int max_attempts = 3;
    for (int attempt = 1; attempt <= max_attempts; ++attempt) {
        try {
            client.release_query(id);
            return;
        } catch (const WorkerBusy &) {
            if (attempt == max_attempts) throw;
            // Retry release for the same query without replaying the result.
            std::this_thread::sleep_for(std::chrono::milliseconds(50));
        }
    }
}

void release_after_cancel(ClusterClient &client, const std::string &id) noexcept {
    // Release requires a terminal query and completed execution cleanup.
    // The consumer lease remains the fallback if the master cannot be reached.
    for (int attempt = 0; attempt < 3; ++attempt) {
        try {
            if (!terminal(client.wait_query(id, 1000))) continue;
            client.release_query(id);
            return;
        } catch (...) {
            std::this_thread::sleep_for(std::chrono::milliseconds(50));
        }
    }
}

std::string format_date(std::string_view value) {
    const auto separator = value.find('-');
    if (separator == std::string_view::npos || separator < 4) return std::string(value);
    int year = 0;
    const auto parsed = std::from_chars(value.data(), value.data() + separator, year);
    if (parsed.ec != std::errc{} || parsed.ptr != value.data() + separator) return std::string(value);
    constexpr std::string_view bc = " (BC)";
    if (year > 0 && value.size() > separator + bc.size() &&
        value.substr(value.size() - bc.size()) == bc) {
        // The native display uses 1 BC for astronomical year zero.
        const auto magnitude = std::to_string(year - 1);
        return (year == 1 ? std::string{} : "-") +
            std::string(magnitude.size() < 4 ? 4 - magnitude.size() : 0, '0') + magnitude +
            std::string(value.substr(separator, value.size() - separator - bc.size()));
    }
    return year > 9999 ? "+" + std::string(value) : std::string(value);
}

void print_cell(const ResultCell &cell, LogicalTypeId type) {
    if (!cell) {
        std::cout << "\\N";
        return;
    }
    if (type == LogicalTypeId::Date) {
        std::cout << format_date(*cell);
        return;
    }
    if (type == LogicalTypeId::Timestamp || type == LogicalTypeId::TimestampTz) {
        std::string_view value = *cell;
        const auto separator = value.find(' ');
        if (separator != std::string_view::npos) {
            constexpr std::string_view bc = " BC";
            const bool before_common_era = value.size() >= bc.size() &&
                value.substr(value.size() - bc.size()) == bc;
            auto date = std::string(value.substr(0, separator));
            if (before_common_era) {
                date += " (BC)";
                value.remove_suffix(bc.size());
            }
            constexpr std::string_view utc = "+00";
            if (type == LogicalTypeId::TimestampTz && value.size() >= utc.size() &&
                value.substr(value.size() - utc.size()) == utc) value.remove_suffix(utc.size());
            std::cout << format_date(date) << value.substr(separator);
            return;
        }
    }
    if (type == LogicalTypeId::Float || type == LogicalTypeId::Double) {
        const std::string_view value = *cell;
        if (value == "nan" || value == "-nan" || value == "inf" || value == "-inf") {
            std::cout << (value == "inf" ? "Infinity" : value == "-inf" ? "-Infinity" : "NaN");
            return;
        }
    }
    for (size_t i = 0; i < cell->size(); ++i) {
        const unsigned char c = (*cell)[i];
        if (type == LogicalTypeId::Decimal && c == '.' && (i == 0 || (i == 1 && cell->front() == '-'))) {
            std::cout << '0';
        }
        switch (c) {
            case '\\': std::cout << "\\\\"; break;
            case '\t': std::cout << "\\t"; break;
            case '\n': std::cout << "\\n"; break;
            case '\r': std::cout << "\\r"; break;
            case '\0': std::cout << "\\0"; break;
            default: std::cout << static_cast<char>(c);
        }
    }
}

std::string replace_invalid_utf8(std::string_view bytes) {
    std::string result;
    for (size_t i = 0; i < bytes.size();) {
        const auto first = static_cast<unsigned char>(bytes[i]);
        if (first < 128) {
            result += bytes[i++];
            continue;
        }
        const size_t width = first >= 0xC2 && first <= 0xDF ? 2 :
            first >= 0xE0 && first <= 0xEF ? 3 : first >= 0xF0 && first <= 0xF4 ? 4 : 0;
        size_t length = 1;
        while (length < width && i + length < bytes.size()) {
            const auto next = static_cast<unsigned char>(bytes[i + length]);
            if (next < 0x80 || next > 0xBF ||
                (length == 1 && ((first == 0xE0 && next < 0xA0) ||
                                 (first == 0xF0 && next < 0x90) || (first == 0xF4 && next > 0x8F)))) break;
            ++length;
        }
        const bool surrogate = first == 0xED && length >= 2 && static_cast<unsigned char>(bytes[i + 1]) >= 0xA0;
        if (length == width && !surrogate) result.append(bytes.substr(i, length));
        else result += "\xEF\xBF\xBD";
        i += length;
    }
    return result;
}

std::string format_binary(std::string_view value, std::string_view style) {
    if (value.size() < 2 || value.substr(0, 2) != "\\x" || value.size() % 2) {
        throw std::runtime_error("malformed binary result");
    }
    const auto hex_digit = [](char character) -> unsigned {
        if (character >= '0' && character <= '9') return character - '0';
        if (character >= 'a' && character <= 'f') return character - 'a' + 10;
        throw std::runtime_error("malformed binary result digit");
    };
    std::string bytes;
    value.remove_prefix(2);
    bytes.reserve(value.size() / 2);
    for (size_t i = 0; i < value.size(); i += 2) {
        bytes += static_cast<char>((hex_digit(value[i]) << 4) | hex_digit(value[i + 1]));
    }
    if (style == "UTF-8") return replace_invalid_utf8(bytes);
    std::string output;
    if (style == "BASE64") {
        constexpr std::string_view alphabet = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
        uint32_t bits = 0;
        unsigned available = 0;
        for (unsigned char byte : bytes) {
            bits = (bits << 8) | byte;
            available += 8;
            while (available >= 6) {
                available -= 6;
                output += alphabet[(bits >> available) & 63];
            }
        }
        if (available) output += alphabet[(bits << (6 - available)) & 63];
    } else if (style == "BASIC") {
        output = '[';
        for (unsigned char byte : bytes) {
            if (output.size() > 1) output += ", ";
            output += std::to_string(byte < 128 ? int(byte) : int(byte) - 256);
        }
        output += ']';
    } else {
        const bool discrete = style == "HEX_DISCRETE";
        if (discrete) output = '[';
        constexpr std::string_view hex = "0123456789ABCDEF";
        for (unsigned char byte : bytes) {
            if (discrete && output.size() > 1) output += ' ';
            output += hex[byte >> 4];
            output += hex[byte & 15];
        }
        if (discrete) output += ']';
    }
    return output;
}

void print_batch(const ResultBatch &batch, const LogicalSchema &schema, std::string_view binary_style) {
    for (const auto &row : batch.rows) {
        for (size_t i = 0; i < row.size(); ++i) {
            if (i) std::cout << '\t';
            if (schema[i].type.kind == LogicalTypeId::Blob && row[i]) {
                print_cell(format_binary(*row[i], binary_style), LogicalTypeId::Varchar);
            } else {
                print_cell(row[i], schema[i].type.kind);
            }
        }
        std::cout << '\n';
    }
    std::cout.flush();
    check_interrupt();
    if (!std::cout) throw std::runtime_error("could not write query results");
}

std::vector<std::regex> compile_show_patterns(const std::string &pattern) {
    std::vector<std::regex> patterns;
    const auto first = pattern.find_first_not_of(" \t\r\n");
    const auto last = pattern.find_last_not_of(" \t\r\n");
    const auto trimmed = first == std::string::npos ? std::string{} :
        pattern.substr(first, last - first + 1);
    std::istringstream alternatives(trimmed);
    std::string alternative;
    while (std::getline(alternatives, alternative, '|')) {
        std::string regex;
        for (char character : alternative) {
            if (character == '*') regex += ".*";
            else regex += character;
        }
        try {
            patterns.emplace_back(regex, std::regex::icase);
        } catch (const std::regex_error &) {
            // Spark's SHOW filter treats an invalid alternative as no match.
        }
    }
    return patterns;
}

bool matches_show_pattern(std::string_view name, const std::vector<std::regex> &patterns) {
    return std::any_of(patterns.begin(), patterns.end(), [&](const auto &pattern) {
        return std::regex_match(name.begin(), name.end(), pattern);
    });
}

void show_catalogs(const spark_sql::ShowCatalogs &command) {
    const auto name = spark_sql::session_catalog;
    if (!command.pattern || matches_show_pattern(name, compile_show_patterns(*command.pattern))) {
        print_cell(std::string(name), LogicalTypeId::Varchar);
        std::cout << '\n';
    }
    std::cout.flush();
    if (!std::cout) throw std::runtime_error("could not write catalog metadata");
}

void show_views(const spark_sql::ShowViews &command, const spark_sql::SessionViews &views) {
    const auto patterns = command.pattern ? compile_show_patterns(*command.pattern) : std::vector<std::regex>{};
    for (const auto &entry : views) {
        const auto &name = entry.first;
        if (command.pattern && !matches_show_pattern(name, patterns)) continue;
        std::cout << '\t';
        print_cell(name, LogicalTypeId::Varchar);
        std::cout << "\ttrue\n";
    }
    std::cout.flush();
    if (!std::cout) throw std::runtime_error("could not write view metadata");
}

std::string_view source_namespace(std::string_view source) {
    const auto separator = source.rfind('.');
    return separator == std::string_view::npos ? spark_sql::default_namespace : source.substr(0, separator);
}

std::string quote_namespace(std::string_view name) {
    std::string result{"`"};
    for (const char character : name) {
        if (character == '.') result += "`.`";
        else {
            if (character == '`') result += '`';
            result += character;
        }
    }
    return result + '`';
}

[[noreturn]] void missing_namespace(const std::string &name) {
    throw std::invalid_argument("42704: [SCHEMA_NOT_FOUND] The schema " +
        quote_namespace(std::string(spark_sql::session_catalog) + "." + name) + " cannot be found.");
}

std::map<std::string, std::string> configured_namespaces() {
    std::map<std::string, std::string> namespaces{{std::string(spark_sql::default_namespace), {}}};
    std::istringstream sources(setting("LEMO_SPARK_SQL_READ_SOURCES"));
    std::string source;
    while (std::getline(sources, source)) {
        if (!source.empty()) namespaces.try_emplace(std::string(source_namespace(source)), source);
    }
    return namespaces;
}

void validate_metadata_source(ClusterClient &client, const std::string &principal, const std::string &source) {
    check_interrupt();
    const auto bindings = client.read_context(principal, {source});
    if (bindings.size() != 1 || bindings.front().source_name != source) {
        throw std::runtime_error("source metadata identity mismatch");
    }
}

void validate_namespace(const std::string &name) {
    if (name == spark_sql::default_namespace) return;
    const auto namespaces = configured_namespaces();
    const auto found = namespaces.find(name);
    if (found == namespaces.end()) missing_namespace(name);
    ClusterClient client(Endpoint::parse(setting("LEMO_SPARK_SQL_MASTER")), 3000);
    validate_metadata_source(client, setting("LEMO_SPARK_SQL_ROLE"), found->second);
}

void show_functions(const spark_sql::ShowFunctions &command) {
    validate_namespace(command.schema);
    // This CLI session has no user-defined function registry.
    if (command.scope == spark_sql::ShowFunctions::Scope::User) return;
    const auto patterns = compile_show_patterns(command.pattern.value_or("*"));
    for (const auto &name : spark_sql::system_function_names()) {
        if (!matches_show_pattern(name, patterns)) continue;
        print_cell(name, LogicalTypeId::Varchar);
        std::cout << '\n';
    }
    std::cout.flush();
    if (!std::cout) throw std::runtime_error("could not write function metadata");
}

void show_namespaces(const spark_sql::ShowNamespaces &command) {
    if (command.parent) {
        validate_namespace(*command.parent);
        return;
    }
    const auto patterns = command.pattern ? compile_show_patterns(*command.pattern) : std::vector<std::regex>{};
    std::vector<std::string> names;
    std::unique_ptr<ClusterClient> client;
    std::string principal;
    for (const auto &[name, source] : configured_namespaces()) {
        if (command.pattern && !matches_show_pattern(name, patterns)) continue;
        if (!source.empty()) {
            if (!client) {
                client = std::make_unique<ClusterClient>(Endpoint::parse(setting("LEMO_SPARK_SQL_MASTER")), 3000);
                principal = setting("LEMO_SPARK_SQL_ROLE");
            }
            validate_metadata_source(*client, principal, source);
        }
        names.push_back(name);
    }
    for (const auto &name : names) {
        print_cell(name, LogicalTypeId::Varchar);
        std::cout << '\n';
    }
    std::cout.flush();
    if (!std::cout) throw std::runtime_error("could not write namespace metadata");
}

void show_current_namespace(const spark_sql::SessionOptions &options) {
    print_cell(std::string(spark_sql::session_catalog), LogicalTypeId::Varchar);
    std::cout << '\t';
    print_cell(options.current_namespace, LogicalTypeId::Varchar);
    std::cout << '\n';
    std::cout.flush();
    if (!std::cout) throw std::runtime_error("could not write current namespace");
}

void show_tables(const spark_sql::ShowTables &command, const spark_sql::SessionViews &views) {
    if (command.schema == "global_temp") {
        show_views(spark_sql::ShowViews{command.schema, command.pattern}, views);
        return;
    }
    const auto patterns = command.pattern ? compile_show_patterns(*command.pattern) : std::vector<std::regex>{};
    const auto matches = [&](std::string_view name) {
        return !command.pattern || matches_show_pattern(name, patterns);
    };
    std::istringstream configured_sources(setting("LEMO_SPARK_SQL_READ_SOURCES"));
    std::map<std::string, std::string> candidates;
    bool known_schema = command.schema == spark_sql::default_namespace;
    std::string source;
    while (std::getline(configured_sources, source)) {
        if (source.empty()) continue;
        const auto separator = source.rfind('.');
        const std::string_view qualified(source);
        const auto schema = source_namespace(qualified);
        if (schema != command.schema) continue;
        known_schema = true;
        const auto name = separator == std::string::npos ? qualified : qualified.substr(separator + 1);
        if (matches(name)) candidates.emplace(source, name);
    }
    if (!known_schema) missing_namespace(command.schema);

    // Validate all selected sources before emitting any result rows.
    std::set<std::string> table_names;
    if (!candidates.empty()) {
        ClusterClient client(Endpoint::parse(setting("LEMO_SPARK_SQL_MASTER")), 3000);
        const auto principal = setting("LEMO_SPARK_SQL_ROLE");
        for (const auto &[name, table] : candidates) {
            validate_metadata_source(client, principal, name);
            table_names.insert(table);
        }
    }
    for (const auto &table : table_names) {
        print_cell(command.schema, LogicalTypeId::Varchar);
        std::cout << '\t';
        print_cell(table, LogicalTypeId::Varchar);
        std::cout << "\tfalse\n";
    }
    for (const auto &[name, view] : views) {
        if (!matches(name)) continue;
        std::cout << '\t';
        print_cell(name, LogicalTypeId::Varchar);
        std::cout << "\ttrue\n";
    }
    std::cout.flush();
    if (!std::cout) throw std::runtime_error("could not write table metadata");
}

void print_column_metadata(const std::string &name, const std::string &type,
                           const std::optional<std::string> &comment = std::nullopt) {
    std::cout << "col_name\t";
    print_cell(name, LogicalTypeId::Varchar);
    std::cout << "\ndata_type\t" << type << "\ncomment\t";
    print_cell(comment.value_or("NULL"), LogicalTypeId::Varchar);
    std::cout << '\n';
}

void describe_source(const spark_sql::DescribeSource &command) {
    authorize_source(command.source);
    ClusterClient client(Endpoint::parse(setting("LEMO_SPARK_SQL_MASTER")), 3000);
    const auto bindings = client.read_context(setting("LEMO_SPARK_SQL_ROLE"), {command.source});
    if (bindings.size() != 1 || bindings.front().source_name != command.source) {
        throw std::runtime_error("source metadata identity mismatch");
    }
    if (command.expected_namespace) {
        const auto actual = command.source.substr(0, command.source.rfind('.'));
        const auto &expected = *command.expected_namespace;
        if (!std::equal(actual.begin(), actual.end(), expected.begin(), expected.end(),
                [](unsigned char left, unsigned char right) { return std::tolower(left) == std::tolower(right); })) {
            throw std::invalid_argument("42K05: [SHOW_COLUMNS_WITH_CONFLICT_NAMESPACE] "
                "SHOW COLUMNS with conflicting namespaces: " + quote_namespace(expected) +
                " != " + quote_namespace(actual) + ".");
        }
    }
    const auto &schema = bindings.front().source_schema;
    if (command.column) {
        const auto matches_column = [&](const auto &field) {
            const auto &name = *command.column;
            return std::equal(field.name.begin(), field.name.end(), name.begin(), name.end(),
                [](unsigned char left, unsigned char right) { return std::tolower(left) == std::tolower(right); });
        };
        auto field = std::find_if(schema.begin(), schema.end(), matches_column);
        if (field == schema.end()) throw std::invalid_argument("DESCRIBE column not found: " + *command.column);
        if (std::find_if(std::next(field), schema.end(), matches_column) != schema.end()) {
            throw std::invalid_argument("DESCRIBE column is ambiguous: " + *command.column);
        }
        const auto type = spark_sql::spark_type_name(field->type);
        print_column_metadata(field->name, type);
        std::cout.flush();
        if (!std::cout) throw std::runtime_error("could not write source metadata");
        return;
    }
    std::vector<std::string> types;
    if (!command.names_only) {
        for (const auto &field : schema) types.push_back(spark_sql::spark_type_name(field.type));
    }
    for (size_t i = 0; i < schema.size(); ++i) {
        print_cell(schema[i].name, LogicalTypeId::Varchar);
        if (!command.names_only) std::cout << '\t' << types[i] << "\t\\N";
        std::cout << '\n';
    }
    std::cout.flush();
    if (!std::cout) throw std::runtime_error("could not write source metadata");
}

enum class QueryAction { Execute, Explain, Describe, Validate };

void insert_query(ClusterClient &client, const std::string &principal, spark_sql::BoundQuery query,
                  const spark_sql::InsertQuery &insert) {
    const auto &target = insert.target;
    auto bindings = client.read_context(principal, {target});
    if (bindings.size() != 1 || bindings.front().source_name != target) {
        throw std::runtime_error("INSERT target binding identity mismatch");
    }
    auto statement = spark_sql::bind_insert(std::move(query), std::move(bindings.front()), insert);
    const auto &snapshot = *statement.insert_target->snapshot;
    std::random_device random;
    std::ostringstream token;
    token << "spark-sql-" << getpid() << std::hex;
    for (int i = 0; i < 4; ++i) token << '-' << random();
    const auto operation = token.str();
    std::string id;
    bool committed = false;
    check_interrupt();
    try {
        // A lost response may hide an accepted write. Never issue a new submission here.
        id = client.submit_write(operation, 2, principal, statement);
        wait_for_success(client, id);
        const auto result = client.write_result(id);
        if (result.operation != operation || result.table_id != snapshot.table_id ||
            result.metadata.empty() || result.revision < snapshot.catalog_revision) {
            throw std::runtime_error("INSERT receipt identity mismatch");
        }
        committed = true;
        release_completed_query(client, id);
    } catch (const std::exception &error) {
        if (!id.empty()) {
            if (!committed) {
                try { client.cancel_query(id); } catch (...) {}
            }
            release_after_cancel(client, id);
        }
        const auto status = committed ? "INSERT committed but cleanup failed, operation " : "INSERT operation ";
        throw std::runtime_error(status + operation + ": " + error.what());
    }
}

void describe_query(ClusterClient &client, const std::string &principal, spark_sql::BoundQuery bound,
                    const spark_sql::DescribeQuery *command) {
    bound.query.native_analysis_only = true;
    const NativeAnalysisRequest request{std::move(bound.query)};
    const auto schema = request.query.native_blocks.at(request.query.native_root - 1).output_schema;
    const auto wire = client.describe_native(principal, encode_native_analysis(request));
    check_interrupt();
    const auto result = decode_native_analysis_result(wire);
    if (result.fields.size() != schema.size()) {
        throw std::runtime_error("query metadata width mismatch");
    }
    if (!command) return;
    std::vector<std::string> types;
    for (size_t i = 0; i < schema.size(); ++i) {
        if (result.fields[i].name != schema[i].name) throw std::runtime_error("query metadata identity mismatch");
        // The analysis RPC validates the expression. The Spark adapter owns
        // the public type used by the executable query (e.g. BIGINT for DIV).
        const bool is_void = !bound.void_output_columns.empty() && bound.void_output_columns.at(i);
        types.push_back(is_void ? "void" : spark_sql::spark_type_name(schema[i].type));
    }
    const auto label = [&](size_t i) -> const std::string & {
        return bound.output_labels.empty() ? result.fields[i].name : bound.output_labels[i];
    };
    const auto comment = [&](size_t i) -> std::optional<std::string> {
        return command->column_comments.empty() ? std::nullopt : command->column_comments.at(i);
    };
    if (command->column) {
        std::optional<size_t> match;
        for (size_t i = 0; i < result.fields.size(); ++i) {
            const auto &name = *command->column;
            const auto &actual = label(i);
            if (!std::equal(actual.begin(), actual.end(), name.begin(), name.end(),
                    [](unsigned char left, unsigned char right) { return std::tolower(left) == std::tolower(right); })) continue;
            if (match) throw std::invalid_argument("DESCRIBE column is ambiguous: " + name);
            match = i;
        }
        if (!match) throw std::invalid_argument("DESCRIBE column not found: " + *command->column);
        print_column_metadata(label(*match), types[*match], comment(*match));
    } else {
        for (size_t i = 0; i < result.fields.size(); ++i) {
            print_cell(label(i), LogicalTypeId::Varchar);
            if (!command->names_only) {
                std::cout << '\t' << types[i] << '\t';
                if (const auto value = comment(i)) print_cell(*value, LogicalTypeId::Varchar);
                else std::cout << "\\N";
            }
            std::cout << '\n';
        }
    }
    std::cout.flush();
    if (!std::cout) throw std::runtime_error("could not write query metadata");
}

void execute_query(const spark_sql::Query &statement, QueryAction action, const spark_sql::SessionOptions &options,
                   const spark_sql::InsertQuery *insert = nullptr,
                   const spark_sql::DescribeQuery *metadata = nullptr) {
    if (insert && !allowed_source(insert->target, "LEMO_SPARK_SQL_WRITE_TARGETS")) {
        throw std::invalid_argument("Spark SQL target is not authorized: " + insert->target);
    }
    std::vector<std::string> sources;
    auto authorize = [&](const spark_sql::Relation &relation) {
        if (relation.query) return;
        authorize_source(relation.source);
        if (std::find(sources.begin(), sources.end(), relation.source) == sources.end()) {
            sources.push_back(relation.source);
        }
    };
    for (const auto &term : statement) {
        if (term.statement.from) authorize(*term.statement.from);
        for (const auto &join : term.statement.joins) authorize(join.right);
    }
    const auto principal = setting("LEMO_SPARK_SQL_ROLE");
    ClusterClient client(Endpoint::parse(setting("LEMO_SPARK_SQL_MASTER")), 3000);
    std::vector<SourceBinding> bindings;
    if (!sources.empty()) bindings = client.read_context(principal, sources);
    auto bound = spark_sql::bind_query(statement, bindings, options.ansi_enabled, options.rtrim_enabled.value_or(false));
    check_interrupt();
    if (insert) {
        insert_query(client, principal, std::move(bound), *insert);
        return;
    }
    if (action == QueryAction::Describe || action == QueryAction::Validate) {
        describe_query(client, principal, std::move(bound), metadata);
        return;
    }
    const auto &query = bound.query;
    if (action == QueryAction::Explain) {
        const auto plan = client.explain_plan(principal, 2, encode_native_query(query));
        check_interrupt();
        std::cout << plan;
        if (plan.empty() || plan.back() != '\n') std::cout << '\n';
        std::cout.flush();
        if (!std::cout) throw std::runtime_error("could not write query plan");
        return;
    }
    const auto schema = query.native_blocks.at(query.native_root - 1).output_schema;
    const ResultLimits limits;
    const std::string cursor = "spark-sql-" + std::to_string(getpid());
    check_interrupt();
    // Do not replay an uncertain submission. The master owns the consumer lease.
    const auto id = client.submit_plan(2, principal, query, true);
    bool opening_cursor = false;
    try {
        wait_for_success(client, id);
        check_interrupt();
        opening_cursor = true;
        const auto descriptor = client.open_result(id, cursor, limits);
        if (!result_schema_matches_binding(descriptor.schema, schema) || descriptor.limits.rows != limits.rows ||
            descriptor.limits.bytes != limits.bytes) {
            throw std::runtime_error("result descriptor mismatch");
        }
        for (uint64_t sequence = 0;; ++sequence) {
            check_interrupt();
            const auto response = client.fetch_batch(id, cursor, sequence);
            const auto batch = protobuf::from_wire(response.batch(), limits);
            if (batch.sequence != sequence || batch.columns != schema.size()) {
                throw std::runtime_error("result batch identity or schema mismatch");
            }
            check_interrupt();
            print_batch(batch, descriptor.schema, options.binary_output_style.value_or("UTF-8"));
            if (batch.end) break;
        }
        client.close_result(id, cursor);
        opening_cursor = false;
        release_completed_query(client, id);
    } catch (...) {
        try { client.cancel_query(id); } catch (...) {}
        if (opening_cursor) {
            try { client.close_result(id, cursor); } catch (...) {}
        }
        release_after_cancel(client, id);
        throw;
    }
}

} // namespace

int run_spark_sql(int argc, char **argv) {
    constexpr auto usage = "usage: lemo frontend spark-sql -e SQL | -f FILE "
                           "[--hiveconf hive.cli.errors.ignore=true|false]";
    if (argc == 1 && std::string_view(argv[0]) == "--help") {
        std::cout << usage << '\n';
        return 0;
    }
    bool ignore_errors = false;
    if (argc == 4) {
        const int config_index = std::string_view(argv[0]) == "--hiveconf" ? 0 : 2;
        if (std::string_view(argv[config_index]) != "--hiveconf") throw std::invalid_argument(usage);
        const std::string_view config(argv[config_index + 1]);
        if (config == "hive.cli.errors.ignore=true") ignore_errors = true;
        else if (config != "hive.cli.errors.ignore=false") throw std::invalid_argument(usage);
        if (config_index == 0) argv += 2;
    } else if (argc != 2) {
        throw std::invalid_argument(usage);
    }
    const std::string_view mode(argv[0]);
    if (mode != "-e" && mode != "-f") throw std::invalid_argument(usage);

    install_signal_handler(SIGINT, interrupt);
    install_signal_handler(SIGTERM, interrupt);
    install_signal_handler(SIGPIPE, SIG_IGN);
    std::string_view remaining(argv[1]);
    std::string file_sql;
    if (mode == "-f") {
        std::ifstream input(argv[1], std::ios::binary);
        if (!input) throw std::runtime_error(std::string("could not open Spark SQL file: ") + argv[1]);
        char chunk[8192];
        while (input) {
            check_interrupt();
            input.read(chunk, sizeof(chunk));
            file_sql.append(chunk, static_cast<size_t>(input.gcount()));
        }
        if (input.bad() || !input.eof()) {
            throw std::runtime_error(std::string("could not read Spark SQL file: ") + argv[1]);
        }
        if (file_sql.find('\0') != std::string::npos) {
            throw std::invalid_argument("NUL in Spark SQL file is not supported");
        }
        remaining = file_sql;
    }
    spark_sql::SessionOptions options;
    spark_sql::SessionViews views;
    const auto execute_next = [&](spark_sql::SessionOptions &options) {
        auto statement = spark_sql::parse_next(remaining, options, views);
        if (!statement) return false;
        check_interrupt();
        if (const auto *query = std::get_if<spark_sql::Query>(&*statement)) {
            execute_query(*query, QueryAction::Execute, options);
        } else if (const auto *explain = std::get_if<spark_sql::ExplainQuery>(&*statement)) {
            execute_query(explain->query, QueryAction::Explain, options);
        } else if (const auto *describe = std::get_if<spark_sql::DescribeQuery>(&*statement)) {
            execute_query(describe->query, QueryAction::Describe, options, nullptr, describe);
        } else if (const auto *insert = std::get_if<spark_sql::InsertQuery>(&*statement)) {
            execute_query(insert->query, QueryAction::Execute, options, insert);
        } else if (const auto *describe = std::get_if<spark_sql::DescribeSource>(&*statement)) {
            describe_source(*describe);
        } else if (const auto *show = std::get_if<spark_sql::ShowViews>(&*statement)) {
            if (show->schema != "global_temp") validate_namespace(show->schema);
            show_views(*show, views);
        } else if (const auto *show = std::get_if<spark_sql::ShowCatalogs>(&*statement)) {
            show_catalogs(*show);
        } else if (const auto *show = std::get_if<spark_sql::ShowFunctions>(&*statement)) {
            show_functions(*show);
        } else if (const auto *show = std::get_if<spark_sql::ShowTables>(&*statement)) {
            show_tables(*show, views);
        } else if (const auto *use = std::get_if<spark_sql::UseNamespace>(&*statement)) {
            validate_namespace(use->name);
            options.current_namespace = use->name;
        } else if (const auto *show = std::get_if<spark_sql::ShowNamespaces>(&*statement)) {
            show_namespaces(*show);
        } else if (std::holds_alternative<spark_sql::ShowCurrentNamespace>(*statement)) {
            show_current_namespace(options);
        } else if (auto *create = std::get_if<spark_sql::CreateTempView>(&*statement)) {
            execute_query(create->query, QueryAction::Validate, options);
            if (!create->replace && views.count(create->name)) {
                throw std::invalid_argument("42P07: [TEMP_TABLE_OR_VIEW_ALREADY_EXISTS] Cannot create the temporary view " +
                    quote_namespace(create->display_name) + " because it already exists.");
            }
            views.insert_or_assign(std::move(create->name), std::move(create->view));
        } else if (auto *rename = std::get_if<spark_sql::RenameTempView>(&*statement)) {
            auto entry = views.extract(rename->name);
            entry.key().swap(rename->target);
            views.insert(std::move(entry));
        } else if (const auto *drop = std::get_if<spark_sql::DropTempView>(&*statement)) {
            if (!views.erase(drop->name) && !drop->if_exists) {
                throw std::invalid_argument("Spark SQL temporary view does not exist: " + drop->name);
            }
        } else {
            for (const auto &[key, value] : std::get<spark_sql::SettingRows>(*statement)) {
                std::cout << key << '\t' << value << '\n';
            }
            std::cout.flush();
            if (!std::cout) throw std::runtime_error("could not write session settings");
        }
        return true;
    };
    if (!ignore_errors) {
        while (execute_next(options)) {}
        return 0;
    }

    int last_status = 0;
    size_t statement_index = 0;
    for (;;) {
        ++statement_index;
        const auto before = remaining;
        auto next_options = options;
        try {
            if (!execute_next(next_options)) return last_status;
            options = std::move(next_options);
            last_status = 0;
        } catch (const std::exception &error) {
            check_interrupt();
            log_stderr("cli", "spark-sql", "ERROR", "command_failed", error.what(),
                       {{"statement_index", std::to_string(statement_index)}});
            if (remaining.data() == before.data()) spark_sql::skip_failed_statement(remaining, options);
            last_status = 1;
        }
    }
}
} // namespace lemo
