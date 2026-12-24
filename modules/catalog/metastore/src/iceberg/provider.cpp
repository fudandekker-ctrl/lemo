#include "provider.hpp"
#include "lemo/common/schema.hpp"
#include "lemo/catalog/managed_types.hpp"
#include "provider_description.hpp"
#include <iomanip>
#include <sstream>
#include <iceberg/table_metadata.h>
#include <iceberg/partition_spec.h>
#include <iceberg/transform.h>
#include <iceberg/type.h>
namespace lemo::metadata {
using provider_description_detail::take;

InternalIcebergProvider::InternalIcebergProvider(CatalogManager &manager, std::filesystem::path root, IOFactory io, std::string warehouse)
    : manager_(manager), root_(std::move(root)), io_(std::move(io)), warehouse_(warehouse.empty() ? root_.string() : std::move(warehouse)) {}
MetadataCatalog InternalIcebergProvider::info(const CatalogObject &value) const {
    return {value.id, value.name, "sqlite-iceberg", warehouse_ + "/" + value.id, value.configuration_version, value.managed};
}
std::vector<MetadataCatalog> InternalIcebergProvider::catalogs() const {
    std::vector<MetadataCatalog> result;
    for (const auto &value : manager_.list()) result.push_back(info(value));
    return result;
}
MetadataCatalogDescription InternalIcebergProvider::catalog(const std::string &name) const {
    // Old 'managed' is a write-ownership flag, not an external connector tag.
    auto value = info(manager_.get(name));
    MetadataCapabilities caps{"catalog.describe", "namespace.list", "namespace.describe", "table.list",
                              "table.describe", "table.exists", "layout.describe", "catalog.create", "catalog.rename.empty",
                              "catalog.drop.empty", "namespace.create", "namespace.replace-properties", "namespace.drop.empty"};
    if (value.managed) {caps.push_back("table.create.unpartitioned-v2");caps.push_back("table.create.identity-bigint-v2");caps.push_back("table.drop.retain-or-purge");caps.push_back("table.schema.add-nullable.unpartitioned-v2");}
    return {std::move(value), "internal", std::move(caps)};
}
std::vector<MetadataNamespace> InternalIcebergProvider::namespaces(const std::string &name) const {
    std::vector<MetadataNamespace> result;
    for (const auto &value : manager_.namespaces(name)) result.push_back({name, value.name, value.properties});
    return result;
}
MetadataNamespace InternalIcebergProvider::database(const std::string &name, const std::string &ns) const {
    auto value = manager_.describe_namespace(name, ns);
    return {name, ns, value.properties};
}
std::shared_ptr<SqliteStore> InternalIcebergProvider::store(const std::string &catalog_id) const {
    auto value = std::make_shared<SqliteStore>(root_ / "catalog.db", catalog_id);
    auto status = value->Initialize();
    if (status) status = value->enable_query_only();
    if (!status) throw MetadataError(MetadataErrorCode::IO, status.error().message);
    return value;
}
std::shared_ptr<SqliteStore> InternalIcebergProvider::description_reader(const std::string &catalog_id) const {
    {
        std::lock_guard lock(reader_mutex_);
        // A captured FileIO can still own the reader. Prefer a separate connection
        // under contention; SqliteStore itself synchronizes each read.
        if (reader_catalog_ == catalog_id && reader_.use_count() == 1) return reader_;
    }
    auto fresh = store(catalog_id);
    std::shared_ptr<SqliteStore> previous;
    {
        std::lock_guard lock(reader_mutex_);
        reader_catalog_ = catalog_id;
        previous = std::move(reader_);
        reader_ = fresh;
    }
    return fresh; // Open and close SQLite connections outside the slot lock.
}
std::vector<MetadataTable> InternalIcebergProvider::tables(const std::string &name, const std::string &ns) const {
    (void)database(name, ns);
    auto source = store(manager_.get(name).id);
    std::vector<MetadataTable> result;
    for (const auto &table : take(source->ListTableNames(ns))) result.push_back({name, ns, table});
    return result;
}
bool InternalIcebergProvider::exists(const MetadataTable &t) const {
    return take(store(manager_.get(t.catalog).id)->GetTableMetadataLocation(t.ns, t.name)).has_value();
}
MetadataTableDescription InternalIcebergProvider::table(const MetadataTable &t, const std::string &version) const {
    return load(t, version, true);
}
MetadataTableDescription InternalIcebergProvider::table_layout(const MetadataTable &t, const std::string &version) const {
    return load(t, version, false);
}
MetadataTableDescription InternalIcebergProvider::table(const MetadataTable &t, const std::string &version,
                                                       const std::function<void()> &cancelled) const {
    return load(t, version, true, cancelled);
}
MetadataTableDescription InternalIcebergProvider::table_layout(const MetadataTable &t, const std::string &version,
                                                              const std::function<void()> &cancelled) const {
    return load(t, version, false, cancelled);
}
MetadataTableDescription InternalIcebergProvider::load(const MetadataTable &t, const std::string &version, bool schema,
                                                      const std::function<void()> &cancelled) const {
    return read_description(prepare_description(t, version, schema), cancelled);
}
InternalIcebergProvider::DescriptionRead InternalIcebergProvider::prepare_description(
        const MetadataTable &t, const std::string &version, bool schema) const {
    const auto catalog = manager_.get(t.catalog);
    auto source = description_reader(catalog.id);
    auto location = version.empty() ? take(source->GetTableMetadataLocation(t.ns, t.name)) : std::optional<std::string>(version);
    if (!location) throw MetadataError(MetadataErrorCode::NotFound, "table not found");
    if(!version.empty() && !take(source->version_readable(version)))throw MetadataError(MetadataErrorCode::NotFound,"table version expired");
    DescriptionRead prepared{catalog.id, {}, io_(source), schema};
    auto &result = prepared.description;
    auto &info = result.table;
    info.table = t; info.table_id = take(source->table_identity(t.ns, t.name));
    info.format = "iceberg"; info.ownership = catalog.managed ? "managed" : "external";
    info.metadata = *location;
    info.revision = take(source->revision_by_id(info.table_id, *location));
    if (!version.empty() && !info.revision) {
        const auto head=take(source->GetTableMetadataLocation(t.ns,t.name));
        if (!head || *head!=version)
            throw MetadataError(MetadataErrorCode::NotFound,"metadata version does not belong to table");
    }
    return prepared;
}
MetadataTableDescription InternalIcebergProvider::read_description(DescriptionRead prepared,
        const std::function<void()> &cancelled) const {
    return provider_description_detail::read(std::move(prepared), descriptions_, cancelled);
}

void InternalIcebergProvider::manage(const std::string &op, const std::string &action, const std::string &name,
                                     const std::string &ns, const MetadataProperties &props) {
    std::ostringstream canonical;
    canonical << std::quoted(action) << ' ' << std::quoted(name) << ' ' << std::quoted(ns) << ' ';
    metadata_properties(canonical, props);
    try {
        if (!manager_.manage(op, canonical.str(), action, name, ns, props))
            throw MetadataError(MetadataErrorCode::Conflict, "management operation content changed");
    } catch (const ManagementUnknown &e) {
        throw MetadataError(MetadataErrorCode::Unknown, e.what());
    } catch (const std::out_of_range &e) {
        throw MetadataError(MetadataErrorCode::NotFound, e.what());
    } catch (const std::invalid_argument &e) {
        throw MetadataError(MetadataErrorCode::Validation, e.what());
    } catch (const std::logic_error &e) {
        throw MetadataError(MetadataErrorCode::Conflict, e.what());
    }
}
IcebergSchemas iceberg_schemas(const iceberg::Schema &schema) {
    IcebergSchemas result;
    result.logical.reserve(schema.fields().size());
    result.storage.reserve(schema.fields().size());
    for (const auto &f : schema.fields()) {
        StorageType t;
        switch (f.type()->type_id()) {
        case iceberg::TypeId::kLong:
            t.kind = StorageTypeId::BigInt;
            break;
        case iceberg::TypeId::kInt:
            t.kind = StorageTypeId::Integer;
            break;
        case iceberg::TypeId::kBoolean:
            t.kind = StorageTypeId::Boolean;
            break;
        case iceberg::TypeId::kString:
            t.kind = StorageTypeId::Varchar;
            break;
        case iceberg::TypeId::kDate:
            t.kind = StorageTypeId::Date;
            break;
        case iceberg::TypeId::kFloat:
            t.kind = StorageTypeId::Float;
            break;
        case iceberg::TypeId::kDouble:
            t.kind = StorageTypeId::Double;
            break;
        case iceberg::TypeId::kBinary:
            t.kind = StorageTypeId::Blob;
            break;
        case iceberg::TypeId::kTimestamp:
            t.kind = StorageTypeId::Timestamp;
            break;
        case iceberg::TypeId::kTimestampTz:
            t.kind = StorageTypeId::TimestampTz;
            break;
        case iceberg::TypeId::kTime:
            t.kind = StorageTypeId::Time;
            break;
        case iceberg::TypeId::kUuid:
            t.kind = StorageTypeId::Uuid;
            break;
        case iceberg::TypeId::kDecimal: {
            const auto &decimal = static_cast<const iceberg::DecimalType &>(*f.type());
            t = {StorageTypeId::Decimal, static_cast<uint32_t>(decimal.precision()),
                 static_cast<uint32_t>(decimal.scale())};
            break;
        }
        default:
            throw MetadataError(MetadataErrorCode::Unsupported, "unsupported Iceberg type");
        }
        const auto id = static_cast<uint32_t>(f.field_id());
        try {
            result.logical.push_back({id, std::string(f.name()), managed_logical_type(t, f.doc()), f.optional()});
        } catch (const std::invalid_argument &error) {
            throw MetadataError(MetadataErrorCode::Validation, error.what());
        }
        result.storage.push_back({id, std::string(f.name()), t, f.optional()});
    }
    validate_schema(result.logical);
    return result;
}
} // namespace lemo::metadata
