#include "cspark/catalog/provider.hpp"
#include <iomanip>
#include <sstream>
namespace cspark::metadata {
namespace {
void require(bool value) {
    if (!value) throw MetadataError(MetadataErrorCode::Validation, "invalid metadata request");
}
std::string text(std::istream &in) {
    std::string value;
    require(bool(in >> std::quoted(value)) && value.size() <= 16384 && value.find('\0') == value.npos);
    return value;
}
void identifier(const std::string &value) {
    require(!value.empty() && value.size() <= 128 &&
            value.find_first_not_of("abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_-") == value.npos);
}
void end(std::istream &in) { in >> std::ws; require(in.eof()); }
MetadataTable table_name(std::istream &in) {
    auto t = metadata_table(in); identifier(t.catalog); identifier(t.ns); identifier(t.name); return t;
}
}
std::optional<std::string> dispatch_metadata(CatalogProvider &provider, int version, const std::string &verb,
                                             std::istream &in) {
    std::ostringstream out;
    // V2 directory attachment is independent of business table transactions.
    if (version == 2) {
        if (verb == "catalog-describe") {
            auto name = text(in); identifier(name); end(in);
            metadata_catalog_description(out, provider.catalog(name));
        } else if (verb == "table-describe") {
            auto t = table_name(in); end(in); metadata_table_description(out, provider.table(t));
        } else if (verb == "catalog-attach") {
            auto op = text(in), name = text(in), connector = text(in), root = text(in);
            identifier(op); identifier(name); end(in);
            provider.attach(op, name, connector, root); return "ok";
        } else if (verb == "catalog-detach") {
            auto op = text(in), name = text(in); identifier(op); identifier(name); end(in);
            provider.detach(op, name); return "ok";
        } else if (verb == "catalog-refresh") {
            auto name = text(in); identifier(name); end(in); provider.refresh(name); return "ok";
        } else if (verb != "catalogs" && verb != "namespaces" && verb != "namespace-describe" &&
                   verb != "tables" && verb != "table-exists") {
            throw MetadataError(MetadataErrorCode::Unsupported, "operation not supported by metadata v2");
        } else return dispatch_metadata(provider, 1, verb, in);
        return out.str();
    }
    if (verb == "manage") {
        auto op = text(in), action = text(in), name = text(in), ns = text(in);
        auto props = metadata_properties(in); end(in); identifier(op); identifier(name);
        require(action == "catalog-create" || action == "catalog-rename" || action == "catalog-drop" ||
                action == "namespace-create" || action == "namespace-replace" || action == "namespace-drop");
        bool namespace_action = action.rfind("namespace-", 0) == 0;
        if (namespace_action || action == "catalog-rename") identifier(ns); else require(ns.empty());
        require((namespace_action && action != "namespace-drop") || props.empty());
        provider.manage(op, action, name, ns, props); return "ok";
    }
    if (verb == "catalogs" || verb == "catalog-list") {
        end(in); auto values = provider.catalogs();
        if (verb == "catalogs") {
            out << values.size() << ' ';
            for (const auto &value : values) metadata_catalog(out, value);
        } else for (const auto &value : values)
            out << std::quoted(value.id) << ' ' << std::quoted(value.name) << ' ' << value.configuration_version
                << ' ' << value.managed << '\n';
    } else if (verb == "catalog-describe") {
        auto name = text(in); identifier(name); end(in); metadata_catalog(out, provider.catalog(name).catalog);
    } else if (verb == "namespaces" || verb == "namespace-describe" || verb == "tables") {
        auto name = text(in); identifier(name);
        if (verb == "namespaces") {
            end(in); auto values = provider.namespaces(name); out << values.size() << ' ';
            for (const auto &value : values) metadata_namespace(out, value);
        } else {
            auto ns = text(in); identifier(ns); end(in);
            if (verb == "namespace-describe") metadata_namespace(out, provider.database(name, ns));
            else {
                auto values = provider.tables(name, ns); out << values.size() << ' ';
                for (const auto &value : values) metadata_table(out, value);
            }
        }
    } else if (verb == "table-describe" || verb == "table-exists" || verb == "table-layout") {
        auto t = table_name(in);
        auto location = verb == "table-layout" ? text(in) : ""; end(in);
        if (verb == "table-layout") require(!location.empty());
        if (verb == "table-exists") return provider.exists(t) ? "1" : "0";
        auto value = verb == "table-layout" ? provider.table_layout(t, location) : provider.table(t);
        if (verb == "table-describe") metadata_table_info(out, value.table);
        else {
            out << "CSPARK_TABLE_LAYOUT 2 " << std::quoted(value.table.table_id) << ' ' << value.table.revision
                << ' ' << value.table.snapshot << ' ' << value.layout.default_spec_id << ' ' << value.layout.specs.size();
            for (const auto &spec : value.layout.specs) {
                out << ' ' << spec.spec_id << ' ' << spec.fields.size();
                for (const auto &field : spec.fields) out << ' ' << field.source_id << ' ' << field.field_id
                    << ' ' << std::quoted(field.name) << ' ' << std::quoted(field.transform);
            }
        }
    } else if (verb == "catalog-create" || verb == "catalog-rename" || verb == "catalog-drop") {
        auto name = text(in); auto next = verb == "catalog-rename" ? text(in) : ""; end(in);
        provider.legacy_manage(verb, name, next); return "ok";
    } else {
        if (verb == "create" || verb == "acquire" || verb == "release" || verb == "begin" ||
            verb == "seal" || verb == "commit" || verb == "status" || verb == "abort" || verb == "reclaim") {
            auto position = in.tellg(); auto t = metadata_table(in); in.clear(); in.seekg(position);
            if (provider.external(t.catalog))
                throw MetadataError(MetadataErrorCode::Unsupported, "external catalog is metadata-only; execution and writes unsupported");
        }
        return std::nullopt;
    }
    return out.str();
}
} // namespace cspark::metadata
