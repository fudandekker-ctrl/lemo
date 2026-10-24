#include "cspark/catalog/metadata_client.hpp"
#include <iomanip>
#include <sstream>
#include <stdexcept>
#include <set>
namespace cspark {
namespace {
void require(bool value) {
    if (!value)
        throw std::invalid_argument("invalid metadata protocol");
}
std::string text(std::istream &in) {
    std::string value;
    require(bool(in >> std::quoted(value)) && value.size() <= 1048576 && value.find('\0') == value.npos);
    return value;
}
void end(std::istream &in) {
    in >> std::ws;
    require(in.eof());
}
} // namespace
MetadataTable resolve_metadata_table(const std::string &name, const std::string &catalog,
                                     const std::string &ns) {
    std::vector<std::string> parts;
    size_t start = 0;
    do {
        auto dot = name.find('.', start);
        parts.push_back(name.substr(start, dot == name.npos ? dot : dot - start));
        if (dot == name.npos) break;
        start = dot + 1;
    } while (true);
    require(parts.size() <= 3);
    MetadataTable t = parts.size() == 1 ? MetadataTable{catalog, ns, parts[0]} :
                      parts.size() == 2 ? MetadataTable{catalog, parts[0], parts[1]} :
                                          MetadataTable{parts[0], parts[1], parts[2]};
    for (const auto &v : {t.catalog, t.ns, t.name})
        require(!v.empty() && v.size() <= 128 &&
                v.find_first_not_of("abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_-") == v.npos);
    return t;
}
void metadata_properties(std::ostream &out, const MetadataProperties &p) {
    require(p.size() <= 1000);
    out << p.size() << ' ';
    for (const auto &v : p) out << std::quoted(v.first) << ' ' << std::quoted(v.second) << ' ';
}
MetadataProperties metadata_properties(std::istream &in) {
    size_t n = 0;
    require(bool(in >> n) && n <= 1000);
    MetadataProperties p;
    while (n--) {
        auto key = text(in), value = text(in);
        require(!key.empty() && key.size() <= 128 && value.size() <= 16384 && key != "exists" &&
                key != "location" && p.emplace(key, value).second);
    }
    return p;
}
void metadata_catalog(std::ostream &out, const MetadataCatalog &c) {
    out << std::quoted(c.id) << ' ' << std::quoted(c.name) << ' ' << std::quoted(c.type) << ' '
        << std::quoted(c.warehouse) << ' ' << c.configuration_version << ' ' << c.managed << ' ';
}
MetadataCatalog metadata_catalog(std::istream &in) {
    MetadataCatalog c;
    c.id = text(in); c.name = text(in); c.type = text(in); c.warehouse = text(in);
    require(bool(in >> c.configuration_version >> c.managed));
    return c;
}
void metadata_namespace(std::ostream &out, const MetadataNamespace &n) {
    out << std::quoted(n.catalog) << ' ' << std::quoted(n.name) << ' ';
    metadata_properties(out, n.properties);
}
MetadataNamespace metadata_namespace(std::istream &in) {
    MetadataNamespace n;
    n.catalog = text(in); n.name = text(in); n.properties = metadata_properties(in);
    return n;
}
void metadata_table_info(std::ostream &out, const MetadataTableInfo &t) {
    metadata_table(out, t.table);
    out << std::quoted(t.table_id) << ' ' << std::quoted(t.format) << ' ' << std::quoted(t.ownership) << ' '
        << std::quoted(t.metadata) << ' ' << std::quoted(t.location) << ' ' << t.revision << ' '
        << t.snapshot << ' ' << t.schema_id << ' ';
    metadata_schema(out, t.schema);
}
MetadataTableInfo metadata_table_info(std::istream &in) {
    MetadataTableInfo t;
    t.table = metadata_table(in); t.table_id = text(in); t.format = text(in); t.ownership = text(in);
    t.metadata = text(in); t.location = text(in);
    require(bool(in >> t.revision >> t.snapshot >> t.schema_id));
    t.schema = metadata_schema(in);
    return t;
}
void metadata_table(std::ostream &out, const MetadataTable &v) {
    out << std::quoted(v.catalog) << ' ' << std::quoted(v.ns) << ' ' << std::quoted(v.name) << ' ';
}
MetadataTable metadata_table(std::istream &in) { return {text(in), text(in), text(in)}; }
void metadata_schema(std::ostream &out, const Schema &schema) {
    validate_schema(schema);
    out << schema.size() << ' ';
    for (const auto &f : schema)
        out << f.id << ' ' << std::quoted(f.name) << ' ' << static_cast<int>(f.type.kind) << ' '
            << f.type.precision << ' ' << f.type.scale << ' ' << f.nullable << ' ';
}
Schema metadata_schema(std::istream &in) {
    size_t count = 0;
    require(bool(in >> count) && count > 0 && count <= 1000);
    Schema result;
    for (size_t i = 0; i < count; ++i) {
        ColumnField f;
        int kind = 0;
        require(bool(in >> f.id));
        f.name = text(in);
        require(bool(in >> kind >> f.type.precision >> f.type.scale >> f.nullable) && kind >= 0 && kind <= static_cast<int>(TypeKind::Last));
        f.type.kind = static_cast<TypeKind>(kind);
        result.push_back(f);
    }
    validate_schema(result);
    return result;
}
void metadata_write(std::ostream &out, const MetadataWrite &w) {
    metadata_table(out, w.table);
    out << std::quoted(w.operation) << ' ' << std::quoted(w.query) << ' ' << std::quoted(w.table_id) << ' '
        << std::quoted(w.base_metadata) << ' ' << w.overwrite << ' ' << w.schema_id << ' ';
    metadata_schema(out, w.schema);
}
MetadataWrite metadata_write(std::istream &in) {
    MetadataWrite w;
    w.table = metadata_table(in);
    w.operation = text(in);
    w.query = text(in);
    w.table_id = text(in);
    w.base_metadata = text(in);
    require(bool(in >> w.overwrite >> w.schema_id));
    w.schema = metadata_schema(in);
    return w;
}
void metadata_files(std::ostream &out, const std::vector<MetadataFile> &files) {
    out << files.size() << ' ';
    for (const auto &f : files)
        out << std::quoted(f.query) << ' ' << f.stage << ' ' << f.task << ' ' << f.attempt << ' '
            << std::quoted(f.path) << ' ' << f.rows << ' ' << f.bytes << ' ' << std::quoted(f.sha256) << ' ';
}
std::vector<MetadataFile> metadata_files(std::istream &in) {
    size_t count = 0;
    require(bool(in >> count) && count <= 10000);
    std::vector<MetadataFile> files;
    for (size_t i = 0; i < count; ++i) {
        MetadataFile f;
        f.query = text(in);
        require(bool(in >> f.stage >> f.task >> f.attempt));
        f.path = text(in);
        require(bool(in >> f.rows >> f.bytes));
        f.sha256 = text(in);
        files.push_back(f);
    }
    return files;
}
void metadata_read(std::ostream &out, const MetadataRead &r) {
    metadata_table(out, r.table);
    out << std::quoted(r.read_id) << ' ' << std::quoted(r.table_id) << ' ' << std::quoted(r.metadata) << ' '
        << r.snapshot << ' ' << r.schema_id << ' ' << r.revision << ' ';
    metadata_schema(out, r.schema);
    out << r.files.size() << ' ';
    for (const auto &f : r.files)
        out << std::quoted(f) << ' ';
}
MetadataRead metadata_read(std::istream &in) {
    MetadataRead r;
    r.table = metadata_table(in);
    r.read_id = text(in);
    r.table_id = text(in);
    r.metadata = text(in);
    require(bool(in >> r.snapshot >> r.schema_id >> r.revision));
    r.schema = metadata_schema(in);
    size_t count = 0;
    require(bool(in >> count) && count <= 100000);
    for (size_t i = 0; i < count; ++i)
        r.files.push_back(text(in));
    return r;
}
std::string MetadataClient::call(const std::string &body) {
    return exchange(body, 1);
}
std::string MetadataClient::call_v2(const std::string &body) { return exchange(body, 2); }
std::string MetadataClient::exchange(const std::string &body, int version) {
    auto result = client_.service("CSPARK_METADATA " + std::to_string(version) + " " + body);
    if (result.rfind("CSPARK_METADATA_ERROR ", 0) == 0) {
        std::istringstream error(result.substr(22));
        int code = 0;
        std::string message;
        require(bool(error >> code >> std::quoted(message)) && code >= 1 && code <= (version == 1 ? 5 : 7));
        throw MetadataError(static_cast<MetadataErrorCode>(code), message);
    };
    return result;
}
MetadataRead MetadataClient::create(const MetadataTable &t, const std::string &id, const Schema &schema) {
    std::ostringstream out;
    out << "create ";
    metadata_table(out, t);
    out << std::quoted(id) << ' ';
    metadata_schema(out, schema);
    std::istringstream in(call(out.str()));
    auto r = metadata_read(in);
    end(in);
    return r;
}
MetadataRead MetadataClient::acquire(const MetadataTable &t, const std::string &id, int64_t revision) {
    std::ostringstream out;
    out << "acquire ";
    metadata_table(out, t);
    out << std::quoted(id) << ' ' << revision;
    std::istringstream in(call(out.str()));
    auto r = metadata_read(in);
    end(in);
    return r;
}
void MetadataClient::release(const MetadataTable &t, const std::string &id) {
    std::ostringstream out;
    out << "release ";
    metadata_table(out, t);
    out << std::quoted(id);
    call(out.str());
}
void MetadataClient::begin(const MetadataWrite &w) {
    std::ostringstream out;
    out << "begin ";
    metadata_write(out, w);
    call(out.str());
}
void MetadataClient::seal(const MetadataWrite &w, const std::vector<MetadataFile> &f) {
    std::ostringstream out;
    out << "seal ";
    metadata_write(out, w);
    metadata_files(out, f);
    call(out.str());
}
MetadataRead MetadataClient::commit(const MetadataWrite &w) {
    std::ostringstream out;
    out << "commit ";
    metadata_write(out, w);
    std::istringstream in(call(out.str()));
    auto r = metadata_read(in);
    end(in);
    return r;
}
std::string MetadataClient::status(const MetadataWrite &w) {
    std::ostringstream out;
    out << "status ";
    metadata_write(out, w);
    return call(out.str());
}
void MetadataClient::abort(const MetadataWrite &w) {
    std::ostringstream out;
    out << "abort ";
    metadata_write(out, w);
    call(out.str());
}
void MetadataClient::reclaim(const MetadataWrite &w) {
    std::ostringstream out;
    out << "reclaim ";
    metadata_write(out, w);
    call(out.str());
}
} // namespace cspark

namespace cspark {
namespace {
template <class T, class Decode> std::vector<T> management_list(const std::string &body, Decode decode) {
    std::istringstream in(body);
    size_t count = 0;
    require(bool(in >> count) && count <= 100000);
    std::vector<T> result;
    while (count--) result.push_back(decode(in));
    end(in);
    return result;
}
std::string management_request(const std::string &verb, const std::string &catalog,
                               const std::string &ns = "") {
    std::ostringstream out;
    out << verb << ' ' << std::quoted(catalog) << ' ';
    if (!ns.empty()) out << std::quoted(ns) << ' ';
    return out.str();
}
void management_mutation(MetadataClient &client, const std::string &verb, const std::string &op,
                         const std::string &catalog, const std::string &ns = "",
                         const MetadataProperties &props = {}) {
    std::ostringstream out;
    out << "manage " << std::quoted(op) << ' ' << std::quoted(verb) << ' '
        << std::quoted(catalog) << ' ' << std::quoted(ns) << ' ';
    metadata_properties(out, props);
    require(client.call(out.str()) == "ok");
}
}
std::vector<MetadataCatalog> MetadataClient::list_catalogs() {
    return management_list<MetadataCatalog>(call("catalogs"), [](std::istream &in) { return metadata_catalog(in); });
}
MetadataCatalog MetadataClient::describe_catalog(const std::string &name) {
    std::istringstream in(call(management_request("catalog-describe", name)));
    auto c = metadata_catalog(in); end(in); return c;
}
void MetadataClient::create_catalog(const std::string &name, const std::string &op) {
    management_mutation(*this, "catalog-create", op, name);
}
void MetadataClient::rename_catalog(const std::string &name, const std::string &replacement, const std::string &op) {
    management_mutation(*this, "catalog-rename", op, name, replacement);
}
void MetadataClient::drop_catalog(const std::string &name, const std::string &op) {
    management_mutation(*this, "catalog-drop", op, name);
}
std::vector<MetadataNamespace> MetadataClient::list_namespaces(const std::string &name) {
    return management_list<MetadataNamespace>(call(management_request("namespaces", name)),
                                               [](std::istream &in) { return metadata_namespace(in); });
}
MetadataNamespace MetadataClient::describe_namespace(const std::string &c, const std::string &n) {
    std::istringstream in(call(management_request("namespace-describe", c, n)));
    auto value = metadata_namespace(in); end(in); return value;
}
void MetadataClient::create_namespace(const std::string &c, const std::string &n, const std::string &op,
                                      const MetadataProperties &p) {
    management_mutation(*this, "namespace-create", op, c, n, p);
}
void MetadataClient::replace_namespace_properties(const std::string &c, const std::string &n,
                                                  const std::string &op, const MetadataProperties &p) {
    management_mutation(*this, "namespace-replace", op, c, n, p);
}
void MetadataClient::drop_namespace(const std::string &c, const std::string &n, const std::string &op) {
    management_mutation(*this, "namespace-drop", op, c, n);
}
std::vector<MetadataTable> MetadataClient::list_tables(const std::string &c, const std::string &n) {
    return management_list<MetadataTable>(call(management_request("tables", c, n)),
                                          [](std::istream &in) { return metadata_table(in); });
}
MetadataTableInfo MetadataClient::describe_table(const MetadataTable &t) {
    std::ostringstream out; out << "table-describe "; metadata_table(out, t);
    std::istringstream in(call(out.str())); auto value = metadata_table_info(in); end(in); return value;
}
bool MetadataClient::table_exists(const MetadataTable &t) {
    std::ostringstream out; out << "table-exists "; metadata_table(out, t);
    auto result = call(out.str()); require(result == "0" || result == "1"); return result == "1";
}
} // namespace cspark

namespace cspark {
namespace {
void capabilities(std::ostream &out, const MetadataCapabilities &values) {
    require(values.size() <= 64);
    out << values.size() << ' ';
    std::set<std::string> seen;
    for (const auto &value : values) {
        require(!value.empty() && value.size() <= 128 && seen.insert(value).second);
        out << std::quoted(value) << ' ';
    }
}
MetadataCapabilities capabilities(std::istream &in) {
    size_t count = 0;
    require(bool(in >> count) && count <= 64);
    MetadataCapabilities result;
    std::set<std::string> seen;
    while (count--) {
        auto value = text(in);
        require(!value.empty() && value.size() <= 128 && seen.insert(value).second);
        result.push_back(std::move(value));
    }
    return result;
}
void layout(std::ostream &out, const MetadataLayout &value) {
    require(!value.specs.empty() && value.specs.size() <= 10000);
    out << value.default_spec_id << ' ' << value.specs.size() << ' ';
    for (const auto &spec : value.specs) {
        require(spec.fields.size() <= 1000);
        out << spec.spec_id << ' ' << spec.fields.size() << ' ';
        for (const auto &field : spec.fields)
            out << field.source_id << ' ' << field.field_id << ' ' << std::quoted(field.name)
                << ' ' << std::quoted(field.transform) << ' ';
    }
}
MetadataLayout layout(std::istream &in) {
    MetadataLayout value;
    size_t count = 0;
    require(bool(in >> value.default_spec_id >> count) && count > 0 && count <= 10000 && value.default_spec_id >= 0);
    std::set<int32_t> ids;
    while (count--) {
        MetadataPartitionSpec spec;
        size_t fields = 0;
        require(bool(in >> spec.spec_id >> fields) && spec.spec_id >= 0 && fields <= 1000 && ids.insert(spec.spec_id).second);
        std::set<int32_t> field_ids;
        std::set<std::string> names;
        while (fields--) {
            MetadataPartitionField field;
            require(bool(in >> field.source_id >> field.field_id) && field.source_id > 0 && field.field_id > 0 &&
                    field_ids.insert(field.field_id).second);
            field.name = text(in); field.transform = text(in);
            require(!field.name.empty() && !field.transform.empty() && names.insert(field.name).second);
            spec.fields.push_back(std::move(field));
        }
        value.specs.push_back(std::move(spec));
    }
    require(ids.count(value.default_spec_id) == 1);
    return value;
}
}
void metadata_catalog_description(std::ostream &out, const MetadataCatalogDescription &value) {
    metadata_catalog(out, value.catalog);
    out << std::quoted(value.kind) << ' ';
    capabilities(out, value.capabilities);
}
MetadataCatalogDescription metadata_catalog_description(std::istream &in) {
    MetadataCatalogDescription value;
    value.catalog = metadata_catalog(in); value.kind = text(in);
    require(value.kind == "internal" || value.kind == "external");
    value.capabilities = capabilities(in);
    return value;
}
void metadata_table_description(std::ostream &out, const MetadataTableDescription &value) {
    metadata_table_info(out, value.table);
    out << std::quoted(value.source_identity) << ' ' << std::quoted(value.definition_version) << ' ';
    layout(out, value.layout); capabilities(out, value.capabilities);
}
MetadataTableDescription metadata_table_description(std::istream &in) {
    MetadataTableDescription value;
    value.table = metadata_table_info(in);
    value.source_identity = text(in); value.definition_version = text(in);
    require(!value.source_identity.empty() && !value.definition_version.empty());
    value.layout = layout(in); value.capabilities = capabilities(in);
    return value;
}
MetadataCatalogDescription MetadataClient::describe_catalog_v2(const std::string &name) {
    std::istringstream in(call_v2(management_request("catalog-describe", name)));
    auto value = metadata_catalog_description(in); end(in); return value;
}
MetadataTableDescription MetadataClient::describe_table_v2(const MetadataTable &table) {
    std::ostringstream out; out << "table-describe "; metadata_table(out, table);
    std::istringstream in(call_v2(out.str()));
    auto value = metadata_table_description(in); end(in); return value;
}
void MetadataClient::attach_catalog(const std::string &name, const std::string &connector,
                                     const std::string &warehouse, const std::string &operation) {
    std::ostringstream out;
    out << "catalog-attach " << std::quoted(operation) << ' ' << std::quoted(name) << ' '
        << std::quoted(connector) << ' ' << std::quoted(warehouse);
    require(call_v2(out.str()) == "ok");
}
void MetadataClient::detach_catalog(const std::string &name, const std::string &operation) {
    std::ostringstream out; out << "catalog-detach " << std::quoted(operation) << ' ' << std::quoted(name);
    require(call_v2(out.str()) == "ok");
}
void MetadataClient::refresh_catalog(const std::string &name) {
    require(call_v2(management_request("catalog-refresh", name)) == "ok");
}
} // namespace cspark
