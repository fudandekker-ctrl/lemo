#include "view_metadata.hpp"

#include <iceberg/json_serde_internal.h>
#include <iceberg/util/macros.h>

#include <algorithm>
#include <charconv>
#include <limits>
#include <set>
#include <span>

namespace lemo::metadata {
using namespace iceberg;
namespace {
using Json = nlohmann::json;
constexpr size_t max_view_metadata = 8 * 1024 * 1024;

bool string_map(const Json &value) {
    return value.is_object() && std::all_of(value.begin(), value.end(), [](const Json &entry) {
        return entry.is_string();
    });
}

std::string ascii_lower(std::string value) {
    for (auto &ch : value)
        if (ch >= 'A' && ch <= 'Z') ch += 'a' - 'A';
    return value;
}

int32_t metadata_id(const Json &field) {
    if (!field.is_number_integer() ||
        (field.is_number_unsigned() && field.get<uint64_t>() > std::numeric_limits<int32_t>::max()))
        return -1;
    const auto value = field.get<int64_t>();
    return value >= 0 && value <= std::numeric_limits<int32_t>::max() ? static_cast<int32_t>(value) : -1;
}

Status validate(const Json &document) {
    if (metadata_id(document.at("format-version")) != 1 || document.at("view-uuid").get<std::string>().empty() ||
        document.at("location").get<std::string>().empty())
        return ValidationFailed("invalid Iceberg v1 view metadata identity");
    if (document.contains("properties") && !string_map(document.at("properties")))
        return ValidationFailed("invalid Iceberg view properties");
    const auto &schemas = document.at("schemas");
    const auto &versions = document.at("versions");
    const auto &history = document.at("version-log");
    if (!schemas.is_array() || !versions.is_array() || !history.is_array() || history.empty())
        return ValidationFailed("invalid Iceberg view schema or version collections");
    std::set<int32_t> schema_ids;
    for (const auto &schema_json : schemas) {
        ICEBERG_ASSIGN_OR_RAISE(auto schema, SchemaFromJson(schema_json));
        const auto id = metadata_id(schema_json.at("schema-id"));
        if (id < 0 || schema->schema_id() != id || !schema_ids.insert(id).second)
            return ValidationFailed("duplicate Iceberg view schema ID");
    }
    std::set<int32_t> version_ids;
    for (const auto &version : versions) {
        const auto id = metadata_id(version.at("version-id"));
        const auto schema = metadata_id(version.at("schema-id"));
        if (id < 1 || !version_ids.insert(id).second || !schema_ids.contains(schema) ||
            !version.at("timestamp-ms").is_number_integer() || !string_map(version.at("summary")) ||
            !version.at("default-namespace").is_array())
            return ValidationFailed("invalid Iceberg view version");
        (void)version.at("default-namespace").get<std::vector<std::string>>();
        if (version.contains("default-catalog") && !version.at("default-catalog").is_string())
            return ValidationFailed("invalid Iceberg view default catalog");
        const auto &representations = version.at("representations");
        if (!representations.is_array() || representations.empty())
            return ValidationFailed("Iceberg view version requires SQL representations");
        for (const auto &representation : representations) {
            if (representation.at("type") != "sql" || representation.at("dialect").get<std::string>().empty() ||
                representation.at("sql").get<std::string>().empty())
                return ValidationFailed("invalid Iceberg SQL view representation");
        }
    }
    const auto current = metadata_id(document.at("current-version-id"));
    for (const auto &entry : history) {
        if (!version_ids.contains(metadata_id(entry.at("version-id"))) ||
            !entry.at("timestamp-ms").is_number_integer())
            return ValidationFailed("invalid Iceberg view version log");
    }
    if (!version_ids.contains(current) || history.back().at("version-id") != current)
        return ValidationFailed("Iceberg view current version is missing");
    return {};
}

Status expire_versions(Json &document) {
    constexpr int32_t default_history_size = 10;
    int32_t history_size = default_history_size;
    const auto properties = document.value("properties", Json::object());
    if (properties.contains("version.history.num-entries")) {
        const auto text = properties.at("version.history.num-entries").get<std::string>();
        auto begin = text.data();
        const auto end = begin + text.size();
        if (begin != end && *begin == '+') ++begin;
        const auto parsed = std::from_chars(begin, end, history_size);
        if (parsed.ec != std::errc{} || parsed.ptr != end || history_size <= 0)
            return ValidationFailed("Iceberg view version.history.num-entries must be a positive integer");
    }
    auto &versions = document.at("versions");
    if (versions.size() <= static_cast<size_t>(history_size)) return {};

    // The current version may be older than the highest ID after a rollback.
    const auto current = metadata_id(document.at("current-version-id"));
    std::sort(versions.begin(), versions.end(), [current](const Json &left, const Json &right) {
        const auto left_id = metadata_id(left.at("version-id"));
        const auto right_id = metadata_id(right.at("version-id"));
        if (left_id == current || right_id == current) return left_id == current && right_id != current;
        return left_id > right_id;
    });
    versions.erase(versions.begin() + history_size, versions.end());
    std::set<int32_t> retained;
    for (const auto &version : versions) retained.insert(metadata_id(version.at("version-id")));

    auto &history = document.at("version-log");
    auto first_retained = history.begin();
    for (auto entry = history.begin(); entry != history.end(); ++entry) {
        if (!retained.contains(metadata_id(entry->at("version-id"))))
            first_retained = entry + 1;
    }
    history.erase(history.begin(), first_retained);
    return {};
}

Status append_version(Json &document, const Schema &schema, const ViewMetadata::Definition &definition) {
    if (definition.dialect.empty() || definition.sql.empty())
        return ValidationFailed("Iceberg view requires a SQL dialect and definition");
    ICEBERG_ASSIGN_OR_RAISE(auto next_schema, ToJson(schema));
    int32_t last_schema_id = -1;
    std::optional<int32_t> existing_id;
    auto &schemas = document.at("schemas");
    for (const auto &existing : schemas) {
        const auto id = existing.at("schema-id").get<int32_t>();
        last_schema_id = std::max(last_schema_id, id);
        next_schema["schema-id"] = id;
        if (existing == next_schema) existing_id = id;
    }
    if (!existing_id && last_schema_id == std::numeric_limits<int32_t>::max())
        return ValidationFailed("Iceberg view schema ID exhausted");
    const auto schema_id = existing_id ? *existing_id : last_schema_id + 1;
    if (!existing_id) {
        next_schema["schema-id"] = schema_id;
        schemas.push_back(std::move(next_schema));
    }

    int32_t last_version_id = 0;
    auto &versions = document.at("versions");
    for (const auto &version : versions)
        last_version_id = std::max(last_version_id, version.at("version-id").get<int32_t>());
    if (last_version_id == std::numeric_limits<int32_t>::max())
        return ValidationFailed("Iceberg view version ID exhausted");
    const auto version_id = last_version_id + 1;
    Json version = {{"version-id", version_id}, {"schema-id", schema_id},
        {"timestamp-ms", definition.timestamp_ms}, {"summary", definition.summary},
        {"default-namespace", definition.default_namespace},
        {"representations", Json::array({{{"type", "sql"}, {"dialect", definition.dialect}, {"sql", definition.sql}}})}};
    if (definition.default_catalog) version["default-catalog"] = *definition.default_catalog;
    versions.push_back(std::move(version));
    document["current-version-id"] = version_id;
    document.at("version-log").push_back({{"version-id", version_id}, {"timestamp-ms", definition.timestamp_ms}});
    ICEBERG_RETURN_UNEXPECTED(expire_versions(document));
    return validate(document);
}
} // namespace

Result<ViewMetadata> ViewMetadata::Create(std::string uuid, std::string location,
        const Schema &schema, const Definition &definition, const std::map<std::string, std::string> &properties) {
    Json document = {{"view-uuid", std::move(uuid)}, {"location", std::move(location)}, {"format-version", 1},
        {"schemas", Json::array()}, {"versions", Json::array()}, {"version-log", Json::array()}};
    if (!properties.empty()) document["properties"] = properties;
    ICEBERG_RETURN_UNEXPECTED(append_version(document, schema, definition));
    return ViewMetadata(std::move(document));
}

Result<ViewMetadata> ViewMetadata::Parse(std::string_view contents) {
    if (contents.size() > max_view_metadata) return ValidationFailed("Iceberg view metadata exceeds size limit");
    try {
        auto document = Json::parse(contents);
        ICEBERG_RETURN_UNEXPECTED(validate(document));
        return ViewMetadata(std::move(document));
    } catch (const Json::exception &failure) {
        return ValidationFailed(failure.what());
    }
}

Result<ViewMetadata> ViewMetadata::Read(FileIO &io, const std::string &file) {
    ICEBERG_ASSIGN_OR_RAISE(auto input, io.NewInputFile(file));
    ICEBERG_ASSIGN_OR_RAISE(auto size, input->Size());
    if (size < 0 || static_cast<uint64_t>(size) > max_view_metadata)
        return ValidationFailed("Iceberg view metadata exceeds size limit");
    ICEBERG_ASSIGN_OR_RAISE(auto stream, input->Open());
    std::string contents(static_cast<size_t>(size), '\0');
    auto bytes = std::as_writable_bytes(std::span(contents.data(), contents.size()));
    const auto read = stream->ReadFully(0, bytes);
    const auto closed = stream->Close();
    ICEBERG_RETURN_UNEXPECTED(read);
    ICEBERG_RETURN_UNEXPECTED(closed);
    return Parse(contents);
}

Result<ViewMetadata> ViewMetadata::Replace(const Schema &schema, const Definition &definition,
        const std::map<std::string, std::string> &updates, PropertyUpdate update) const {
    auto next = document_;
    auto properties = next.value("properties", Json::object());
    if (update == PropertyUpdate::Replace) {
        properties = Json::object();
    } else if (update == PropertyUpdate::RefreshDefinition) {
        for (auto item = properties.begin(); item != properties.end();) {
            const auto &key = item.key();
            if (key.starts_with("view.query.out.") || key.starts_with("view.sqlConfig.") ||
                    key.starts_with("lemo.view.column-comment."))
                item = properties.erase(item);
            else
                ++item;
        }
    }
    for (const auto &[key, value] : updates) properties[key] = value;
    if (properties.empty()) next.erase("properties");
    else next["properties"] = properties;
    if (ascii_lower(properties.value("replace.drop-dialect.allowed", std::string{"false"})) != "true") {
        const auto dialect = ascii_lower(definition.dialect);
        for (const auto &version : document_.at("versions")) {
            if (version.at("version-id") != document_.at("current-version-id")) continue;
            for (const auto &representation : version.at("representations")) {
                if (ascii_lower(representation.at("dialect").get<std::string>()) != dialect)
                    return ValidationFailed("Iceberg view replacement would drop an existing SQL dialect");
            }
            break;
        }
    }
    ICEBERG_RETURN_UNEXPECTED(append_version(next, schema, definition));
    return ViewMetadata(std::move(next));
}

Result<ViewMetadata> ViewMetadata::UpdateProperties(const std::map<std::string, std::string> &updates,
        const std::set<std::string> &removals) const {
    auto next = document_;
    auto properties = next.value("properties", Json::object());
    for (const auto &[key, value] : updates) {
        if (removals.contains(key))
            return ValidationFailed("cannot set and remove the same Iceberg view property");
        properties[key] = value;
    }
    for (const auto &key : removals) properties.erase(key);
    if (properties.empty()) next.erase("properties");
    else next["properties"] = std::move(properties);
    ICEBERG_RETURN_UNEXPECTED(expire_versions(next));
    return ViewMetadata(std::move(next));
}

Result<std::string> ViewMetadata::Serialize() const {
    try {
        auto contents = document_.dump();
        if (contents.size() > max_view_metadata) return ValidationFailed("Iceberg view metadata exceeds size limit");
        return contents;
    } catch (const Json::exception &failure) {
        return ValidationFailed(failure.what());
    }
}

Status ViewMetadata::Write(FileIO &io, const std::string &file) const {
    ICEBERG_ASSIGN_OR_RAISE(auto contents, Serialize());
    ICEBERG_ASSIGN_OR_RAISE(auto output, io.NewOutputFile(file));
    ICEBERG_ASSIGN_OR_RAISE(auto stream, output->Create());
    const auto bytes = std::as_bytes(std::span(contents.data(), contents.size()));
    auto written = stream->Write(bytes);
    if (written) written = stream->Flush();
    const auto closed = stream->Close();
    return written ? closed : written;
}

std::string ViewMetadata::uuid() const { return document_.at("view-uuid").get<std::string>(); }
} // namespace lemo::metadata
