#pragma once

#include <iceberg/file_io.h>
#include <iceberg/schema.h>
#include <nlohmann/json.hpp>

#include <map>
#include <set>

namespace lemo::metadata {
// Iceberg view metadata v1. Metadata files are immutable; the catalog head is
// published separately after a successful file write.
class ViewMetadata {
public:
    struct Definition {
        std::string dialect;
        std::string sql;
        std::optional<std::string> default_catalog;
        std::vector<std::string> default_namespace;
        std::map<std::string, std::string> summary;
        int64_t timestamp_ms;
    };

    static iceberg::Result<ViewMetadata> Create(std::string uuid, std::string location,
        const iceberg::Schema &, const Definition &, const std::map<std::string, std::string> &properties = {});
    static iceberg::Result<ViewMetadata> Parse(std::string_view contents);
    static iceberg::Result<ViewMetadata> Read(iceberg::FileIO &, const std::string &file);
    enum class PropertyUpdate { Merge, Replace, RefreshDefinition };
    iceberg::Result<ViewMetadata> Replace(const iceberg::Schema &, const Definition &,
        const std::map<std::string, std::string> &properties = {}, PropertyUpdate = PropertyUpdate::Merge) const;
    iceberg::Result<ViewMetadata> UpdateProperties(const std::map<std::string, std::string> &updates,
        const std::set<std::string> &removals = {}) const;
    iceberg::Result<std::string> Serialize() const;
    iceberg::Status Write(iceberg::FileIO &, const std::string &file) const;
    std::string uuid() const;
    const nlohmann::json &document() const { return document_; }

private:
    explicit ViewMetadata(nlohmann::json document) : document_(std::move(document)) {}
    nlohmann::json document_;
};
} // namespace lemo::metadata
