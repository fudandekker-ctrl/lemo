#include "lemo/duckdb/binding_environment.hpp"
#include "lemo/common/native_engine_identity.hpp"
#include <duckdb.hpp>
#include <duckdb/main/client_context.hpp>
#include <duckdb/main/client_context_state.hpp>
#include <duckdb/main/config.hpp>
#include <duckdb/execution/operator/helper/physical_set.hpp>
#include <array>
#include <iomanip>
#include <optional>
#include <sstream>
#include <stdexcept>
#include <string_view>

namespace lemo {
namespace d = duckdb;
namespace {
constexpr const char *state_key = "lemo_binding_environment_v1";
constexpr std::array<const char *, 9> setting_names{{
    "dialect_compatibility_mode", "default_collation", "default_order", "default_null_order",
    "integer_division", "ieee_floating_point_ops", "old_implicit_casting", "TimeZone", "Calendar"}};
using Settings = std::array<std::optional<std::string>, setting_names.size()>;
void require(bool condition, std::string_view message, std::string_view name = {}) {
    if (!condition) throw std::invalid_argument(std::string("native binding environment: ").append(message).append(name));
}
struct EnvironmentState : d::ClientContextState {
    explicit EnvironmentState(Settings value, bool ready_p) : settings(std::move(value)), ready(ready_p) {}
    const Settings settings;
    bool ready;
};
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
Settings read_settings(d::ClientContext &context) {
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
    const auto &config = d::DBConfig::GetConfig(context);
    Settings settings;
    for (size_t i = 0; i < setting_names.size(); ++i) {
        d::Value value;
        if (keys[i].read(context, config, value)) {
            require(!value.IsNull(), "NULL setting ", setting_names[i]);
            settings[i] = canonical(i, setting_text(value));
            require(settings[i]->size() <= 4096, "setting size limit");
        } else require(i >= 7, "missing core setting ", setting_names[i]);
    }
    return settings;
}
// Match std::quoted's default delimiter and escape byte, including embedded
// NULs. Build the canonical v1 record without a formatting stream per field.
void append_quoted(std::string &out, std::string_view value) {
    out.push_back('"');
    for (char c : value) {
        if (c == '"' || c == '\\') out.push_back('\\');
        out.push_back(c);
    }
    out.push_back('"');
}
std::string encode(const Settings &settings) {
    std::string out;
    out.reserve(512);
    out.append("LEMO_BINDING_ENVIRONMENT 1 ");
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
Settings decode(const std::string &bytes) {
    require(!bytes.empty() && bytes.size() <= 65536, "size limit");
    std::istringstream in(bytes);
    std::string tag, engine, build;
    unsigned version = 0;
    require(bool(in >> tag >> version >> std::quoted(engine) >> std::quoted(build)) &&
        tag == "LEMO_BINDING_ENVIRONMENT" && version == 1, "version mismatch");
    require(engine == d::DuckDB::LibraryVersion() && build == native_engine_build_id, "engine/build mismatch");
    Settings settings;
    for (size_t i = 0; i < setting_names.size(); ++i) {
        std::string name, value;
        int present = -1;
        require(bool(in >> std::quoted(name) >> present >> std::quoted(value)) && name == setting_names[i] &&
            (present == 0 || present == 1) && value.size() <= 4096, "invalid setting layout");
        require(present || (i >= 7 && value.empty()), "missing core setting");
        if (present) settings[i] = std::move(value);
    }
    in >> std::ws;
    require(in.eof() && encode(settings) == bytes, "noncanonical or trailing metadata");
    return settings;
}
void check_state(d::ClientContext &context, const Settings &actual) {
    const auto state = context.registered_state->Get<EnvironmentState>(state_key);
    if (state) require(state->ready && state->settings == actual, "frozen connection changed or installation failed");
}
void check_expected(d::ClientContext &context, const Settings &expected) {
    const auto actual = read_settings(context);
    check_state(context, actual);
    require(actual == expected, "connection settings mismatch");
}
bool matches_installed(const EnvironmentState &state, const std::string &environment) {
    // Installation decoded this exact canonical record. Only reuse the
    // expected settings, never a previous check of the live connection.
    return state.ready && encode(state.settings) == environment;
}
} // namespace
std::string capture_native_binding_environment(d::Connection &connection) {
    const auto settings = read_settings(*connection.context);
    check_state(*connection.context, settings);
    return encode(settings);
}
void check_native_binding_environment(d::Connection &connection) {
    check_state(*connection.context, read_settings(*connection.context));
}
void freeze_native_binding_environment(d::Connection &connection) {
    auto environment = capture_native_binding_environment(connection);
    adopt_native_binding_environment(connection, environment);
}
void validate_native_binding_environment(d::Connection &connection, const std::string &environment) {
    auto &context = *connection.context;
    const auto state = context.registered_state->Get<EnvironmentState>(state_key);
    if (state && matches_installed(*state, environment)) {
        check_expected(context, state->settings);
        return;
    }
    check_expected(context, decode(environment));
}
void adopt_native_binding_environment(d::Connection &connection, const std::string &environment) {
    adopt_native_binding_environment(*connection.context, environment);
}
void adopt_native_binding_environment(d::ClientContext &context, const std::string &environment) {
    const auto previous = context.registered_state->Get<EnvironmentState>(state_key);
    if (previous) {
        if (!matches_installed(*previous, environment)) {
            const auto settings = decode(environment);
            require(previous->ready && previous->settings == settings, "mixed execution environments");
        }
        check_expected(context, previous->settings);
        return;
    }
    const auto settings = decode(environment);
    const auto available = read_settings(context);
    for (size_t i = 0; i < settings.size(); ++i)
        require(bool(settings[i]) == bool(available[i]), "setting capability mismatch: ", setting_names[i]);
    auto state = context.registered_state->GetOrCreate<EnvironmentState>(state_key, settings, false);
    const auto apply = [&] {
        // Pin even equal values locally: otherwise a later global SET would
        // change an apparently frozen connection through inherited defaults.
        for (size_t i = 0; i < settings.size(); ++i) if (settings[i])
            d::PhysicalSet::SetVariable(context, d::Identifier(setting_names[i]),
                d::SetScope::SESSION, d::Value(*settings[i]));
        require(read_settings(context) == settings, "installed settings mismatch");
    };
    // Native callbacks may access the catalog (collation/extension settings).
    // Do not recursively lock a context already borrowed by native restore.
    if (context.transaction.HasActiveTransaction()) apply();
    else context.RunFunctionInTransaction(apply);
    state->ready = true;
}
} // namespace lemo
