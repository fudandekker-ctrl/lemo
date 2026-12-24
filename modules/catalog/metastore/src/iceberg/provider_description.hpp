#pragma once
#include "lemo/catalog/managed_types.hpp"
#include "provider.hpp"
#include <iceberg/table_metadata.h>
#include <iceberg/partition_spec.h>
#include <iceberg/transform.h>
namespace lemo::metadata::provider_description_detail {
template <class T> T take(iceberg::Result<T> value) {
    if (value) return std::move(*value);
    MetadataErrorCode code = MetadataErrorCode::Validation;
    switch (value.error().kind) {
    case iceberg::ErrorKind::kIOError: code = MetadataErrorCode::IO; break;
    case iceberg::ErrorKind::kNotFound:
    case iceberg::ErrorKind::kNoSuchNamespace:
    case iceberg::ErrorKind::kNoSuchTable: code = MetadataErrorCode::NotFound; break;
    default: break;
    }
    throw MetadataError(code, value.error().message);
}

// Only fields derived from the file. Catalog identity, revision, ownership and
// version are always supplied by the current protected read.
struct Decoded {
    std::string location, source_identity;
    int64_t snapshot;
    int32_t schema_id;
    LogicalSchema schema;
    StorageSchema storage_schema;
    MetadataLayout layout;
};

struct Entry {
    std::string json;
    bool schema;
    Decoded decoded;
};

inline std::shared_ptr<const Entry> Cache::find(const std::string &json, bool schema) const {
    std::lock_guard lock(mutex_);
    for (const auto &entry : entries_)
        if (entry && entry->schema == schema && entry->json == json) return entry;
    return {};
}

inline void Cache::insert(std::shared_ptr<const Entry> entry) {
    std::lock_guard lock(mutex_);
    // Concurrent misses may decode independently. Keep just one copy.
    for (const auto &existing : entries_)
        if (existing && existing->schema == entry->schema && existing->json == entry->json) return;
    entries_[next_].swap(entry);
    next_ = (next_ + 1) % capacity;
}

inline Decoded decode(const iceberg::TableMetadata &md, bool schema) {
    Decoded result;
    result.location = md.location;
    result.source_identity = md.table_uuid;
    result.snapshot = md.current_snapshot_id > 0 ? md.current_snapshot_id : 0;
    result.schema_id = md.current_schema_id;
    if (schema) {
        auto current = take(md.Schema());
        auto [logical, storage] = iceberg_schemas(*current);
        result.schema = std::move(logical);
        if (storage != managed_storage_schema(result.schema)) result.storage_schema = std::move(storage);
    }
    result.layout.default_spec_id = md.default_spec_id;
    for (const auto &spec : md.partition_specs) {
        MetadataPartitionSpec value;
        value.spec_id = spec->spec_id();
        for (const auto &field : spec->fields())
            value.fields.push_back({field.source_id(), field.field_id(), std::string(field.name()),
                                    field.transform()->ToString()});
        result.layout.specs.push_back(std::move(value));
    }
    return result;
}

// Feed the exact bytes just checked to the native parser without reopening the file.
class MetadataInput final : public iceberg::FileIO {
  public:
    explicit MetadataInput(std::string content) : content_(std::move(content)) {}
    iceberg::Result<std::string> ReadFile(const std::string &, std::optional<size_t>) override {
        return std::move(content_);
    }
  private:
    std::string content_;
};

inline Decoded load(iceberg::FileIO &io, const std::string &uri, bool schema, Cache &cache) {
    using Metadata = iceberg::TableMetadataUtil;
    // A compressed length cannot bound the size of the retained description.
    if (take(Metadata::Codec::FromFileName(uri)) != iceberg::MetadataFileCodecType::kNone)
        return decode(*take(Metadata::Read(io, uri)), schema);

    auto json = take(io.ReadFile(uri, std::nullopt));
    const bool admit = json.size() <= Cache::max_json_bytes;
    if (admit) {
        if (auto hit = cache.find(json, schema)) return hit->decoded;
    }
    MetadataInput input(admit ? std::string(json) : std::move(json));
    auto decoded = decode(*take(Metadata::Read(input, uri)), schema);
    if (admit) cache.insert(std::make_shared<Entry>(Entry{std::move(json), schema, decoded}));
    return decoded;
}

inline MetadataTableDescription read(InternalIcebergProvider::DescriptionRead prepared, Cache &cache,
                                     const std::function<void()> &cancelled = {}) {
    if (cancelled) cancelled();
    auto result = std::move(prepared.description);
    auto &info = result.table;
    auto decoded = load(*prepared.io, info.metadata, prepared.schema, cache);
    info.location = std::move(decoded.location);
    info.snapshot = decoded.snapshot;
    info.schema_id = decoded.schema_id;
    info.schema = std::move(decoded.schema);
    info.storage_schema = std::move(decoded.storage_schema);
    result.layout = std::move(decoded.layout);
    result.source_identity = std::move(decoded.source_identity);
    result.definition_version = info.metadata;
    result.capabilities = {"table.describe", "layout.describe"};
    return result;
}
} // namespace lemo::metadata::provider_description_detail
