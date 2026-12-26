#include "lemo/duckdb/binding_environment.hpp"
#include "lemo/common/native_engine_identity.hpp"
#include <duckdb.hpp>
#include <duckdb/main/client_context.hpp>
#include <duckdb/function/cast/cast_function_set.hpp>
#include <duckdb/main/client_context_state.hpp>
#include <duckdb/main/config.hpp>
#include <duckdb/main/settings.hpp>
#include <duckdb/execution/operator/helper/physical_set.hpp>
#include <array>
#include <optional>
#include <stdexcept>
#include <string_view>

namespace lemo {
namespace d = duckdb;
namespace {
constexpr const char *state_key = "lemo_binding_environment_v3";
constexpr std::string_view marked_prefix = "LEMO_BINDING_ENVIRONMENT 3 ";
constexpr const char *environment_prefix = "LEMO_BINDING_ENVIRONMENT 2 ";
constexpr std::array<const char *, 11> setting_names{{
    "dialect_compatibility_mode", "default_collation", "default_order", "default_null_order",
    "integer_division", "ieee_floating_point_ops", "old_implicit_casting",
    "error_on_division_by_zero", "scalar_subquery_error_on_multiple_rows", "TimeZone", "Calendar"}};
bool extension_setting(size_t index) {
    const std::string_view name = setting_names[index];
    return name == "TimeZone" || name == "Calendar";
}
using Settings = std::array<std::optional<std::string>, setting_names.size()>;
void require(bool condition, std::string_view message, std::string_view name = {}) {
    if (!condition) throw std::invalid_argument(std::string("native binding environment: ").append(message).append(name));
}
struct EnvironmentState : d::ClientContextState {
    explicit EnvironmentState(SqlDialect id) : dialect(id) {}
    const SqlDialect dialect;
    // A marked planning connection can still receive session settings until
    // freeze. Once installation starts, a failure permanently fences it.
    std::optional<Settings> frozen;
    bool ready = false;
};
const char *backend_mode(SqlDialect dialect) {
    switch (dialect_profile(dialect).backend) {
    case DialectBackend::Spark: return "SPARK";
    case DialectBackend::None: return "NONE";
    case DialectBackend::Inherit: break;
    }
    throw std::invalid_argument("unsupported marked SQL dialect");
}
void check_mode(SqlDialect dialect, const Settings &settings) {
    if (dialect != SqlDialect::Default)
        require(settings[0] == backend_mode(dialect), "incompatible dialect setting");
}
std::string canonical(size_t index, std::string value) {
    // Native SET normalizes these enums; their initial defaults may use aliases.
    if (index == 0 || index == 2 || index == 3) {
        for (auto &c : value) if (c >= 'a' && c <= 'z') c = char(c - 'a' + 'A');
        if (index == 2 && value == "ASCENDING") value = "ASC";
        if (index == 2 && value == "DESCENDING") value = "DESC";
    }
    return value;
}
std::string setting_text(const d::Value &value) {
    // Value::ToString builds a cast pipeline even for primitive settings.
    // Match DuckDB's canonical text and leave other native types to its cast.
    if (value.type() == d::LogicalType::VARCHAR) return d::StringValue::Get(value);
    if (value.type() == d::LogicalType::BOOLEAN) return d::BooleanValue::Get(value) ? "true" : "false";
    return value.ToString();
}
struct SettingKey {
    d::Identifier name;
    d::optional_ptr<const d::ConfigurationOption> builtin;
    std::optional<d::Value> builtin_default;

    bool read(d::ClientContext &context, const d::DBConfig &config, d::Value &value) const {
        // DuckDB resolves extension names before its static option table.
        // Extension registration and indices belong to the current database.
        if (config.HasExtensionOption(name)) return context.TryGetCurrentSetting(name, value);
        if (!builtin) return false;
        const auto index = builtin->setting_idx;
        if (index.IsValid() && context.TryGetCurrentUserSetting(index.GetIndex(), value)) return true;
        if (builtin_default) {
            value = *builtin_default;
            return true;
        }
        // Legacy callbacks can depend on the live context.
        return context.TryGetCurrentSetting(name, value);
    }
};
const auto &setting_keys() {
    // GetOptionByName searches DuckDB's immutable built-in options and aliases.
    // TryGetDefaultValue converts only the static descriptor, without a
    // database or session. Never cache a value read from a live connection.
    static const auto keys = [] {
        std::array<SettingKey, setting_names.size()> result;
        for (size_t i = 0; i < result.size(); ++i) {
            auto &key = result[i];
            key.name = d::Identifier(setting_names[i]);
            key.builtin = d::DBConfig::GetOptionByName(key.name);
            d::Value fallback;
            if (key.builtin && key.builtin->setting_idx.IsValid() && !key.builtin->get_setting &&
                d::DBConfig::TryGetDefaultValue(key.builtin, fallback))
                key.builtin_default = std::move(fallback);
        }
        return result;
    }();
    return keys;
}
Settings read_settings(d::ClientContext &context) {
    const auto &keys = setting_keys();
    const auto &config = d::DBConfig::GetConfig(context);
    Settings settings;
    for (size_t i = 0; i < setting_names.size(); ++i) {
        d::Value value;
        if (keys[i].read(context, config, value)) {
            require(!value.IsNull(), "NULL setting ", setting_names[i]);
            settings[i] = canonical(i, setting_text(value));
            require(settings[i]->size() <= 4096, "setting size limit");
        } else require(extension_setting(i), "missing core setting ", setting_names[i]);
    }
    return settings;
}
// Match std::quoted's default delimiter and escape byte, including embedded
// NULs. Build the canonical record without a formatting stream per field.
void append_quoted(std::string &out, std::string_view value) {
    out.push_back('"');
    for (char c : value) {
        if (c == '"' || c == '\\') out.push_back('\\');
        out.push_back(c);
    }
    out.push_back('"');
}
std::string encode(SqlDialect dialect, const Settings &settings) {
    std::string out;
    out.reserve(512);
    if (dialect == SqlDialect::Default) {
        out.append(environment_prefix);
    } else {
        out.append(marked_prefix);
        append_quoted(out, dialect_profile(dialect).marker);
        out.push_back(' ');
    }
    append_quoted(out, d::DuckDB::LibraryVersion());
    out.push_back(' ');
    append_quoted(out, native_engine_build_id);
    for (size_t i = 0; i < settings.size(); ++i) {
        out.push_back(' ');
        append_quoted(out, setting_names[i]);
        out.append(settings[i] ? " 1 " : " 0 ");
        append_quoted(out, settings[i] ? std::string_view(*settings[i]) : std::string_view{});
    }
    return out;
}
bool consume(std::string_view &input, std::string_view token) {
    if (input.substr(0, token.size()) != token) return false;
    input.remove_prefix(token.size());
    return true;
}
// Inverse of append_quoted. Only the two escapes emitted by append_quoted are
// canonical. Do not treat whitespace or NUL inside a field as a separator.
std::string read_quoted(std::string_view &input) {
    require(consume(input, "\""), "invalid setting layout");
    std::string value;
    while (!input.empty()) {
        auto c = input.front();
        input.remove_prefix(1);
        if (c == '"') return value;
        if (c == '\\') {
            require(!input.empty() && (input.front() == '\\' || input.front() == '"'),
                "noncanonical or trailing metadata");
            c = input.front();
            input.remove_prefix(1);
        }
        value.push_back(c);
    }
    throw std::invalid_argument("native binding environment: unterminated quoted field");
}
struct Environment {
    SqlDialect dialect;
    Settings settings;
};
Environment decode(const std::string &bytes) {
    require(!bytes.empty() && bytes.size() <= 65536, "size limit");
    std::string_view input(bytes);
    SqlDialect dialect = SqlDialect::Default;
    if (consume(input, marked_prefix)) {
        const auto *profile = marked_dialect_profile(read_quoted(input));
        require(profile && consume(input, " "), "unknown SQL dialect");
        dialect = profile->id;
    } else {
        require(consume(input, environment_prefix), "version mismatch or noncanonical or trailing metadata");
    }
    require(read_quoted(input) == d::DuckDB::LibraryVersion() && consume(input, " ") &&
        read_quoted(input) == native_engine_build_id, "engine/build mismatch");
    Settings settings;
    for (size_t i = 0; i < setting_names.size(); ++i) {
        require(consume(input, " \"") && consume(input, setting_names[i]) && consume(input, "\" "),
            "invalid setting layout");
        const bool present = consume(input, "1 ");
        require(present || consume(input, "0 "), "invalid setting layout");
        auto value = read_quoted(input);
        require(value.size() <= 4096, "invalid setting layout");
        require(present || (extension_setting(i) && value.empty()), "missing core setting");
        if (present) settings[i] = std::move(value);
    }
    require(input.empty(), "noncanonical or trailing metadata");
    check_mode(dialect, settings);
    return {dialect, std::move(settings)};
}
d::Value setting_input(d::ClientContext &context, const SettingKey &key, const std::string &text) {
    // Reverse setting_text for built-in booleans. Preserve DuckDB's original
    // text conversion when an extension or a registered cast can affect it.
    if (key.builtin && std::string_view(key.builtin->parameter_type) == "BOOLEAN" &&
        (text == "true" || text == "false") && !d::DBConfig::GetConfig(context).HasExtensionOption(key.name) &&
        !d::CastFunctionSet::Get(context).CanOverrideDefaultCast(d::LogicalType::VARCHAR, d::LogicalType::BOOLEAN))
        return d::Value::BOOLEAN(text == "true");
    return d::Value(text);
}
SqlDialect check_state(d::ClientContext &context, const Settings &actual) {
    const auto state = context.registered_state->Get<EnvironmentState>(state_key);
    if (!state) return SqlDialect::Default;
    if (state->frozen)
        require(state->ready && *state->frozen == actual, "frozen connection changed or installation failed");
    check_mode(state->dialect, actual);
    return state->dialect;
}
bool matches_installed(const EnvironmentState &state, const std::string &environment) {
    return state.ready && encode(state.dialect, *state.frozen) == environment;
}
} // namespace
void configure_binding_dialect(d::Connection &connection, SqlDialect dialect, DivisionPolicy division) {
    auto &context = *connection.context;
    const auto mode = backend_mode(dialect);
    require(!context.registered_state->Get<EnvironmentState>(state_key), "connection already configured");
    context.RunFunctionInTransaction([&] {
        d::PhysicalSet::SetVariable(context, d::Identifier("dialect_compatibility_mode"),
            d::SetScope::SESSION, d::Value(mode));
        if (division != DivisionPolicy::Native) {
            // IEEE mode also affects POW, LOG, etc. Only the selected division
            // and remainder definitions may adapt their floating zero branch.
            d::PhysicalSet::SetVariable(context, d::Identifier("error_on_division_by_zero"),
                d::SetScope::SESSION, d::Value::BOOLEAN(division == DivisionPolicy::Error));
        }
    });
    context.registered_state->GetOrCreate<EnvironmentState>(state_key, dialect);
}
SqlDialect binding_dialect(d::Connection &connection) {
    return binding_dialect(*connection.context);
}
SqlDialect binding_dialect(d::ClientContext &context) {
    const auto state = context.registered_state->Get<EnvironmentState>(state_key);
    if (!state) return SqlDialect::Default;
    require(!state->frozen || state->ready, "frozen connection changed or installation failed");
    return state->dialect;
}
BoundDialectPolicy binding_policy(d::Connection &connection) {
    return binding_policy(*connection.context);
}
BoundDialectPolicy binding_policy(d::ClientContext &context) {
    const auto state = context.registered_state->Get<EnvironmentState>(state_key);
    // Read the same typed inputs as DuckDB's arithmetic bind callbacks. Do not
    // infer a request override from an effective value (or from backend mode).
    const bool ieee = d::Settings::Get<d::IeeeFloatingPointOpsSetting>(context);
    const bool error = d::Settings::Get<d::ErrorOnDivisionByZeroSetting>(context);
    if (state && state->frozen) {
        static_assert(std::string_view(setting_names[5]) == "ieee_floating_point_ops");
        static_assert(std::string_view(setting_names[7]) == "error_on_division_by_zero");
        require(state->ready && (*state->frozen)[5] == (ieee ? "true" : "false") &&
            (*state->frozen)[7] == (error ? "true" : "false"), "frozen connection changed or installation failed");
    }
    return {dialect_profile(state ? state->dialect : SqlDialect::Default), ieee, error};
}
std::string capture_native_binding_environment(d::Connection &connection) {
    const auto settings = read_settings(*connection.context);
    return encode(check_state(*connection.context, settings), settings);
}
void check_native_binding_environment(d::Connection &connection, DivisionPolicy division) {
    const auto actual = read_settings(*connection.context);
    check_state(*connection.context, actual);
    if (division != DivisionPolicy::Native) {
        static_assert(std::string_view(setting_names[7]) == "error_on_division_by_zero");
        require(actual[7] == (division == DivisionPolicy::Error ? "true" : "false"),
            "incompatible division policy");
    }
}
void freeze_native_binding_environment(d::Connection &connection) {
    auto environment = capture_native_binding_environment(connection);
    adopt_native_binding_environment(connection, environment);
}
void validate_native_binding_environment(d::Connection &connection, const std::string &environment) {
    auto &context = *connection.context;
    const auto state = context.registered_state->Get<EnvironmentState>(state_key);
    if (state && matches_installed(*state, environment)) {
        check_state(context, read_settings(context));
        return;
    }
    // Decode untrusted metadata first, even if the live settings have drifted.
    const auto expected = decode(environment);
    const auto actual = read_settings(context);
    const auto dialect = check_state(context, actual);
    require(dialect == expected.dialect && actual == expected.settings, "connection settings mismatch");
}
void adopt_native_binding_environment(d::Connection &connection, const std::string &environment) {
    adopt_native_binding_environment(*connection.context, environment);
}
void adopt_native_binding_environment(d::ClientContext &context, const std::string &environment) {
    const auto previous = context.registered_state->Get<EnvironmentState>(state_key);
    if (previous && previous->frozen) {
        if (!matches_installed(*previous, environment)) {
            const auto expected = decode(environment);
            require(previous->ready && previous->dialect == expected.dialect &&
                *previous->frozen == expected.settings, "mixed execution environments");
        }
        check_state(context, read_settings(context));
        return;
    }
    auto expected = decode(environment);
    const auto &settings = expected.settings;
    const auto available = read_settings(context);
    if (previous) {
        require(previous->dialect == expected.dialect, "mixed execution environments");
        check_mode(previous->dialect, available);
    }
    for (size_t i = 0; i < settings.size(); ++i)
        require(bool(settings[i]) == bool(available[i]), "setting capability mismatch: ", setting_names[i]);
    auto state = context.registered_state->GetOrCreate<EnvironmentState>(state_key, expected.dialect);
    state->frozen = settings;
    const auto apply = [&] {
        // Pin even equal values locally: otherwise a later global SET would
        // change an apparently frozen connection through inherited defaults.
        const auto &keys = setting_keys();
        for (size_t i = 0; i < settings.size(); ++i) if (settings[i])
            d::PhysicalSet::SetVariable(context, keys[i].name, d::SetScope::SESSION,
                setting_input(context, keys[i], *settings[i]));
        require(read_settings(context) == settings, "installed settings mismatch");
    };
    // Native callbacks may access the catalog (collation/extension settings).
    // Do not recursively lock a context already borrowed by native restore.
    if (context.transaction.HasActiveTransaction()) apply();
    else context.RunFunctionInTransaction(apply);
    state->ready = true;
}
} // namespace lemo
