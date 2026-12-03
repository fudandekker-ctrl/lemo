#include "provider.hpp"
#include <iomanip>
#include <sstream>
#include <iceberg/table_metadata.h>
#include <iceberg/partition_spec.h>
#include <iceberg/transform.h>
#include <iceberg/type.h>
namespace lemo::metadata {
namespace {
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
}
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
std::shared_ptr<SqliteStore> InternalIcebergProvider::store(const MetadataTable &t) const {
    auto value = std::make_shared<SqliteStore>(root_ / "catalog.db", manager_.get(t.catalog).id);
    auto status = value->Initialize();
    if (status) status = value->enable_query_only();
    if (!status) throw MetadataError(MetadataErrorCode::IO, status.error().message);
    return value;
}
std::vector<MetadataTable> InternalIcebergProvider::tables(const std::string &name, const std::string &ns) const {
    (void)database(name, ns);
    auto source = store({name, ns, "_"});
    std::vector<MetadataTable> result;
    for (const auto &table : take(source->ListTableNames(ns))) result.push_back({name, ns, table});
    return result;
}
bool InternalIcebergProvider::exists(const MetadataTable &t) const {
    return take(store(t)->GetTableMetadataLocation(t.ns, t.name)).has_value();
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
    auto source = store(t);
    auto location = version.empty() ? take(source->GetTableMetadataLocation(t.ns, t.name)) : std::optional<std::string>(version);
    if (!location) throw MetadataError(MetadataErrorCode::NotFound, "table not found");
    if(!version.empty() && !take(source->version_readable(version)))throw MetadataError(MetadataErrorCode::NotFound,"table version expired");
    const auto catalog = manager_.get(t.catalog);
    DescriptionRead prepared{catalog.id, {}, io_(source), schema};
    auto &result = prepared.description;
    auto &info = result.table;
    info.table = t; info.table_id = take(source->table_identity(t.ns, t.name));
    info.format = "iceberg"; info.ownership = catalog.managed ? "managed" : "external";
    info.metadata = *location;
    info.revision = take(source->revision_of(t.ns, t.name, *location));
    if (!version.empty() && !info.revision) {
        const auto head=take(source->GetTableMetadataLocation(t.ns,t.name));
        if (!head || *head!=version)
            throw MetadataError(MetadataErrorCode::NotFound,"metadata version does not belong to table");
    }
    return prepared;
}
MetadataTableDescription InternalIcebergProvider::read_description(DescriptionRead prepared,
        const std::function<void()> &cancelled) const {
    if (cancelled) cancelled();
    auto md = take(iceberg::TableMetadataUtil::Read(*prepared.io, prepared.description.table.metadata));
    auto result = std::move(prepared.description);
    auto &info = result.table;
    info.location = md->location;
    info.snapshot = md->current_snapshot_id > 0 ? md->current_snapshot_id : 0;
    info.schema_id = md->current_schema_id;
    if (prepared.schema) {
        auto current = take(md->Schema());
        info.schema = iceberg_public_schema(*current);
    }
    result.source_identity = md->table_uuid;
    result.definition_version = info.metadata;
    result.layout.default_spec_id = md->default_spec_id;
    for (const auto &spec : md->partition_specs) {
        MetadataPartitionSpec value; value.spec_id = spec->spec_id();
        for (const auto &field : spec->fields())
            value.fields.push_back({field.source_id(), field.field_id(), std::string(field.name()),
                                    field.transform()->ToString()});
        result.layout.specs.push_back(std::move(value));
    }
    result.capabilities = {"table.describe", "layout.describe"};
    return result;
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
Schema iceberg_public_schema(const iceberg::Schema &schema) {
    Schema result;
    for (const auto &f : schema.fields()) {
        DataType t;
        switch (f.type()->type_id()) {
        case iceberg::TypeId::kLong:
            t.kind = TypeKind::BigInt;
            break;
        case iceberg::TypeId::kInt:
            t.kind = TypeKind::Integer;
            break;
        case iceberg::TypeId::kBoolean:
            t.kind = TypeKind::Boolean;
            break;
        case iceberg::TypeId::kString:
            t.kind = TypeKind::Varchar;
            break;
        case iceberg::TypeId::kDate:
            t.kind = TypeKind::Date;
            break;
        case iceberg::TypeId::kFloat:
            t.kind = TypeKind::Float;
            break;
        case iceberg::TypeId::kDouble:
            t.kind = TypeKind::Double;
            break;
        case iceberg::TypeId::kBinary:
            t.kind = TypeKind::Blob;
            break;
        case iceberg::TypeId::kTimestamp:
            t.kind = TypeKind::Timestamp;
            break;
        case iceberg::TypeId::kTimestampTz:
            t.kind = TypeKind::TimestampTz;
            break;
        case iceberg::TypeId::kTime:
            t.kind = TypeKind::Time;
            break;
        case iceberg::TypeId::kUuid:
            t.kind = TypeKind::Uuid;
            break;
        case iceberg::TypeId::kDecimal: {
            const auto &decimal = static_cast<const iceberg::DecimalType &>(*f.type());
            t = {TypeKind::Decimal, static_cast<uint32_t>(decimal.precision()),
                 static_cast<uint32_t>(decimal.scale())};
            break;
        }
        default:
            throw MetadataError(MetadataErrorCode::Unsupported, "unsupported Iceberg type");
        }
        result.push_back({static_cast<uint32_t>(f.field_id()), std::string(f.name()), t, f.optional()});
    }
    validate_schema(result);
    return result;
}
} // namespace lemo::metadata
