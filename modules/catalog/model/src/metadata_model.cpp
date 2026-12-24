#include "lemo/catalog/metadata_model.hpp"
#include "lemo/catalog/managed_types.hpp"
#include <algorithm>
#include <iomanip>
#include <sstream>
#include <stdexcept>
#include <set>
namespace lemo {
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
std::string partition_hex(const std::string &bytes) {
    static constexpr char digits[] = "0123456789abcdef";
    std::string result;
    for (const unsigned char byte : bytes) {
        result += digits[byte >> 4]; result += digits[byte & 15];
    }
    return result;
}
std::string partition_bytes(const std::string &hex) {
    require(hex.size() % 2 == 0);
    std::string result;
    const auto digit = [](char c) {
        const auto index = std::string("0123456789abcdef").find(c);
        require(index != std::string::npos);
        return index;
    };
    for (size_t i = 0; i < hex.size(); i += 2)
        result += static_cast<char>((digit(hex[i]) << 4) | digit(hex[i + 1]));
    return result;
}
} // namespace
IcebergRowWriteSettings iceberg_row_write_settings(IcebergRowWriteCommand command,
                                                    const MetadataProperties &properties) {
    const char *name = nullptr;
    const char *mode_key = nullptr;
    const char *isolation_key = nullptr;
    switch (command) {
    case IcebergRowWriteCommand::Delete:
        name = "DELETE";
        mode_key = "write.delete.mode";
        isolation_key = "write.delete.isolation-level";
        break;
    case IcebergRowWriteCommand::Update:
        name = "UPDATE";
        mode_key = "write.update.mode";
        isolation_key = "write.update.isolation-level";
        break;
    case IcebergRowWriteCommand::Merge:
        name = "MERGE";
        mode_key = "write.merge.mode";
        isolation_key = "write.merge.isolation-level";
        break;
    default:
        throw MetadataError(MetadataErrorCode::Unsupported, "unsupported Iceberg row write command");
    }
    const auto property = [&](const char *key, const char *fallback) {
        const auto found = properties.find(key);
        auto value = found == properties.end() ? std::string(fallback) : found->second;
        for (auto &character : value)
            if (character >= 'A' && character <= 'Z') character += 'a' - 'A';
        return value;
    };
    const auto mode_name = property(mode_key, "copy-on-write");
    IcebergRowWriteMode mode;
    if (mode_name == "copy-on-write") mode = IcebergRowWriteMode::CopyOnWrite;
    else if (mode_name == "merge-on-read") mode = IcebergRowWriteMode::MergeOnRead;
    else throw MetadataError(MetadataErrorCode::Unsupported,
        std::string(name) + " write mode is not supported: " + mode_name);
    const auto isolation_name = property(isolation_key, "serializable");
    if (isolation_name == "serializable") return {mode, IcebergRowWriteIsolation::Serializable};
    if (isolation_name == "snapshot") return {mode, IcebergRowWriteIsolation::Snapshot};
    throw MetadataError(MetadataErrorCode::Unsupported,
        std::string(name) + " isolation level is not supported: " + isolation_name);
}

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
    validate_catalog_storage(t.schema, t.storage_schema);
    if (!t.storage_schema.empty()) {out << "physical_schema ";metadata_schema(out,logical_scalar_schema(t.storage_schema));}
    metadata_table(out, t.table);
    out << std::quoted(t.table_id) << ' ' << std::quoted(t.format) << ' ' << std::quoted(t.ownership) << ' '
        << std::quoted(t.metadata) << ' ' << std::quoted(t.location) << ' ' << t.revision << ' '
        << t.snapshot << ' ' << t.schema_id << ' ';
    metadata_schema(out, t.schema);
}
MetadataTableInfo metadata_table_info(std::istream &in) {
    MetadataTableInfo t;
    in >> std::ws;
    if (in.peek()=='p') {
        std::string marker;in >> marker;require(marker=="physical_schema");
        t.storage_schema = scalar_storage_schema(metadata_schema(in));
    }
    t.table = metadata_table(in); t.table_id = text(in); t.format = text(in); t.ownership = text(in);
    t.metadata = text(in); t.location = text(in);
    require(bool(in >> t.revision >> t.snapshot >> t.schema_id));
    t.schema = metadata_schema(in);
    validate_catalog_storage(t.schema, t.storage_schema);
    return t;
}
void metadata_table(std::ostream &out, const MetadataTable &v) {
    out << std::quoted(v.catalog) << ' ' << std::quoted(v.ns) << ' ' << std::quoted(v.name) << ' ';
}
MetadataTable metadata_table(std::istream &in) { return {text(in), text(in), text(in)}; }
void metadata_schema(std::ostream &out, const LogicalSchema &schema) {
    validate_schema(schema);
    out << schema.size() << ' ';
    for (const auto &f : schema)
        out << f.id << ' ' << std::quoted(f.name) << ' ' << static_cast<int>(f.type.kind) << ' '
            << f.type.precision << ' ' << f.type.scale << ' ' << f.nullable << ' ';
}
LogicalSchema metadata_schema(std::istream &in) {
    size_t count = 0;
    require(bool(in >> count) && count > 0 && count <= 1000);
    LogicalSchema result;
    for (size_t i = 0; i < count; ++i) {
        LogicalField f;
        int kind = 0;
        require(bool(in >> f.id));
        f.name = text(in);
        require(bool(in >> kind >> f.type.precision >> f.type.scale >> f.nullable) && kind >= 0 && kind <= static_cast<int>(LogicalTypeId::Last));
        f.type.kind = static_cast<LogicalTypeId>(kind);
        result.push_back(f);
    }
    validate_schema(result);
    return result;
}
void normalize_overwrite_partitions(std::vector<int64_t> &values) {
    if (values.empty() || values.size() > metadata_overwrite_partition_limit)
        throw MetadataError(MetadataErrorCode::Validation, "partition overwrite requires 1 to 10000 values");
    std::sort(values.begin(), values.end());
    if (std::adjacent_find(values.begin(), values.end()) != values.end())
        throw MetadataError(MetadataErrorCode::Validation, "partition overwrite values must be distinct");
}
void normalize_overwrite_values(MetadataPartitionValues &scope) {
    if (!scope.source_id || scope.values.empty() || scope.values.size() > metadata_overwrite_partition_limit)
        throw MetadataError(MetadataErrorCode::Validation, "typed overwrite requires a source and 1 to 10000 values");
    size_t bytes = 0;
    for (const auto &value : scope.values) {
        if (value && value->size() > 512 * 1024 - bytes)
            throw MetadataError(MetadataErrorCode::Validation, "partition overwrite values exceed the metadata limit");
        if (value) bytes += value->size();
    }
    std::sort(scope.values.begin(), scope.values.end());
    if (std::adjacent_find(scope.values.begin(), scope.values.end()) != scope.values.end())
        throw MetadataError(MetadataErrorCode::Validation, "partition overwrite values must be distinct");
}
void validate_metadata_row_delta(const MetadataWrite &write) {
    if (!write.row_delta) return;
    const auto command = static_cast<unsigned>(write.row_delta->command);
    if (command < static_cast<unsigned>(IcebergRowWriteCommand::Delete) ||
        command > static_cast<unsigned>(IcebergRowWriteCommand::Merge) ||
        write.row_delta->base_snapshot < 0 || write.schema_id < 0 || write.base_metadata.empty() ||
        write.overwrite || write.is_partition_overwrite() || write.cow_delete || write.cow_update ||
        !write.rewrite_files.empty() || write.rewrite_partition)
        throw MetadataError(MetadataErrorCode::Validation, "invalid Iceberg row delta envelope");
}
void normalize_position_delete_references(MetadataPositionDeleteFile &file) {
    auto &references = file.referenced_data_files;
    if (references.empty() || references.size() > metadata_seal_file_limit ||
        std::any_of(references.begin(), references.end(), [](const std::string &path) {
            return path.empty() || path.size() > 1048576 || path.find('\0') != std::string::npos;
        }))
        throw MetadataError(MetadataErrorCode::Validation, "invalid position delete references");
    size_t bytes = 0;
    for (const auto &path : references) {
        if (path.size() > metadata_seal_selection_limit - bytes)
            throw MetadataError(MetadataErrorCode::Validation, "position delete references exceed the Seal limit");
        bytes += path.size();
    }
    std::sort(references.begin(), references.end());
    if (std::adjacent_find(references.begin(), references.end()) != references.end())
        throw MetadataError(MetadataErrorCode::Validation, "position delete references must be distinct");
}
void metadata_write(std::ostream &out, const MetadataWrite &w) {
    validate_metadata_row_delta(w);
    if (w.overwrite_values && (w.overwrite_partition || w.overwrite_partitions || w.cow_delete ||
        w.rewrite_partition || !w.rewrite_files.empty() || !w.overwrite))
        throw MetadataError(MetadataErrorCode::Validation, "typed overwrite envelopes are mutually exclusive");
    if (!w.rewrite_files.empty()) {
        if (w.rewrite_partition) out << "rewrite_partition " << *w.rewrite_partition << ' ';
        else out << "rewrite_files ";
        out << w.rewrite_files.size() << ' ';
        for (const auto &file : w.rewrite_files) out << std::quoted(file) << ' ';
    }
    if (w.pg_receipt) out << "pg_receipt ";
    if (w.row_delta)
        out << "row_delta " << static_cast<unsigned>(w.row_delta->command) << ' ' << w.row_delta->base_snapshot << ' ';
    if (w.cow_delete) out << (w.cow_update ? "cow_update " : "cow_delete ") << w.cow_delete->field_id << ' ' << w.cow_delete->value << ' ';
    if (w.overwrite_values) {
        auto scope = *w.overwrite_values;
        normalize_overwrite_values(scope);
        out << "partition_values_overwrite " << scope.source_id << ' ' << scope.values.size() << ' ';
        for (const auto &value : scope.values) {
            out << value.has_value() << ' ';
            if (value) out << std::quoted(partition_hex(*value)) << ' ';
        }
    } else if (w.overwrite_partitions) {
        if (w.overwrite_partition)
            throw MetadataError(MetadataErrorCode::Validation, "partition overwrite envelopes are mutually exclusive");
        auto values = *w.overwrite_partitions;
        normalize_overwrite_partitions(values);
        out << "partition_set_overwrite " << values.size() << ' ';
        for (auto value : values) out << value << ' ';
    } else if (w.overwrite_partition) {
        out << "partition_overwrite " << *w.overwrite_partition << ' ';
    }
    metadata_table(out, w.table);
    out << std::quoted(w.operation) << ' ' << std::quoted(w.query) << ' ' << std::quoted(w.table_id) << ' '
        << std::quoted(w.base_metadata) << ' ' << w.overwrite << ' ' << w.schema_id << ' ';
    metadata_schema(out, w.schema);
}
MetadataWrite metadata_write(std::istream &in) {
    MetadataWrite w;
    const auto read_row_delta = [&] {
        require(!w.row_delta);
        auto &delta = w.row_delta.emplace();
        unsigned command;
        require(bool(in >> command >> delta.base_snapshot));
        delta.command = static_cast<IcebergRowWriteCommand>(command);
    };
    in >> std::ws;
    if (in.peek() == 'r') {
        std::string marker;
        require(bool(in >> marker));
        if (marker == "row_delta") {
            read_row_delta();
        } else {
            if (marker == "rewrite_partition") require(bool(in >> w.rewrite_partition.emplace()));
            else require(marker == "rewrite_files");
            size_t count;
            require(bool(in >> count) && count >= 2 && count <= 32);
            for (size_t i = 0; i < count; ++i) w.rewrite_files.push_back(text(in));
        }
        in >> std::ws;
    }
    std::string tag;
    if (in.peek() == 'p') {
        require(bool(in >> tag));
        if (tag == "pg_receipt") {
            w.pg_receipt = true;
            tag.clear();
            in >> std::ws;
        }
    }
    if (w.pg_receipt && in.peek() == 'r') {
        std::string marker;
        require(bool(in >> marker) && marker == "row_delta");
        read_row_delta();
        in >> std::ws;
    }
    if (tag.empty() && in.peek() == 'c') {
        std::string marker;
        auto &predicate = w.cow_delete.emplace();
        require(bool(in >> marker >> predicate.field_id >> predicate.value) && (marker == "cow_delete" || marker == "cow_update"));
        w.cow_update = marker == "cow_update";
        in >> std::ws;
    }
    if (tag.empty() && in.peek() == 'p') require(bool(in >> tag));
    if (!tag.empty()) {
        if (tag == "partition_values_overwrite") {
            auto &scope = w.overwrite_values.emplace();
            size_t count;
            require(bool(in >> scope.source_id >> count) && count > 0 && count <= metadata_overwrite_partition_limit);
            for (size_t i = 0; i < count; ++i) {
                unsigned present;
                require(bool(in >> present) && present <= 1);
                scope.values.push_back(present ? std::optional<std::string>(partition_bytes(text(in))) : std::nullopt);
            }
            normalize_overwrite_values(scope);
        } else if (tag == "partition_set_overwrite") {
            size_t count;
            require(bool(in >> count) && count > 0 && count <= metadata_overwrite_partition_limit);
            auto &values = w.overwrite_partitions.emplace(count);
            for (auto &value : values) require(bool(in >> value));
            normalize_overwrite_partitions(values);
        } else {
            int64_t value;
            require(tag == "partition_overwrite" && bool(in >> value));
            w.overwrite_partition = value;
        }
    }
    w.table = metadata_table(in);
    w.operation = text(in);
    w.query = text(in);
    w.table_id = text(in);
    w.base_metadata = text(in);
    require(bool(in >> w.overwrite >> w.schema_id));
    w.schema = metadata_schema(in);
    validate_metadata_row_delta(w);
    return w;
}
void metadata_files(std::ostream &out, const std::vector<MetadataFile> &files) {
    const bool counted = std::any_of(files.begin(), files.end(), [](const auto &f) {return f.matched_rows.has_value();});
    const bool typed = std::any_of(files.begin(), files.end(), [](const auto &f) { return f.position_delete.has_value(); });
    if (counted && typed)
        throw MetadataError(MetadataErrorCode::Validation, "position delete files cannot carry UPDATE match counts");
    if (counted) out << "matched_rows ";
    if (typed) out << "position_deletes ";
    out << files.size() << ' ';
    for (const auto &f : files) {
        require(!counted || f.matched_rows.has_value());
        out << std::quoted(f.query) << ' ' << f.stage << ' ' << f.task << ' ' << f.attempt << ' '
            << std::quoted(f.path) << ' ' << f.rows << ' ' << f.bytes << ' ' << std::quoted(f.sha256) << ' ';
        if (counted) out << *f.matched_rows << ' ';
        if (typed) {
            out << f.position_delete.has_value() << ' ';
            if (f.position_delete) {
                auto deletion = *f.position_delete;
                normalize_position_delete_references(deletion);
                out << deletion.referenced_data_files.size() << ' ';
                for (const auto &path : deletion.referenced_data_files) out << std::quoted(path) << ' ';
            }
        }
    }
}
std::string encode_metadata_seal_selection(const std::vector<MetadataFile> &files) {
    if (files.size() > metadata_seal_file_limit)
        throw MetadataError(MetadataErrorCode::Validation, "too many selected files for SealWrite (limit 10000)");
    std::ostringstream out;
    metadata_files(out, files);
    auto encoded = out.str();
    if (encoded.size() > metadata_seal_selection_limit)
        throw MetadataError(MetadataErrorCode::Validation, "selected file record too large for SealWrite (limit 1 MiB)");
    return encoded;
}
std::vector<MetadataFile> metadata_files(std::istream &in) {
    in >> std::ws;
    const bool counted = in.peek() == 'm';
    if (counted) { std::string tag; require(bool(in >> tag) && tag == "matched_rows"); }
    const bool typed = !counted && in.peek() == 'p';
    if (typed) { std::string tag; require(bool(in >> tag) && tag == "position_deletes"); }
    size_t count = 0;
    require(bool(in >> count) && count <= metadata_seal_file_limit);
    std::vector<MetadataFile> files;
    for (size_t i = 0; i < count; ++i) {
        MetadataFile f;
        f.query = text(in);
        require(bool(in >> f.stage >> f.task >> f.attempt));
        f.path = text(in);
        require(bool(in >> f.rows >> f.bytes));
        f.sha256 = text(in);
        if (counted) require(bool(in >> f.matched_rows.emplace()) && *f.matched_rows <= f.rows);
        if (typed) {
            bool deletion;
            require(bool(in >> deletion));
            if (deletion) {
                size_t references;
                require(bool(in >> references) && references > 0 && references <= metadata_seal_file_limit);
                auto &position = f.position_delete.emplace();
                for (size_t index = 0; index < references; ++index)
                    position.referenced_data_files.push_back(text(in));
                normalize_position_delete_references(position);
            }
        }
        files.push_back(std::move(f));
    }
    require(!typed || std::any_of(files.begin(), files.end(), [](const auto &file) { return file.position_delete.has_value(); }));
    return files;
}
void metadata_read(std::ostream &out, const MetadataRead &r) {
    validate_catalog_storage(r.schema, r.storage_schema);
    if (!r.storage_schema.empty()) {
        out << "physical_schema "; metadata_schema(out,logical_scalar_schema(r.storage_schema));
    }
    metadata_table(out, r.table);
    out << std::quoted(r.transaction_id) << ' ' << std::quoted(r.table_id) << ' ' << std::quoted(r.metadata) << ' '
        << r.snapshot << ' ' << r.schema_id << ' ' << r.revision << ' ';
    metadata_schema(out, r.schema);
    out << r.files.size() << ' ';
    for (const auto &f : r.files)
        out << std::quoted(f) << ' ';
}
MetadataRead metadata_read(std::istream &in) {
    MetadataRead r;
    in >> std::ws;
    if (in.peek() == 'p') {
        std::string marker; in >> marker; require(marker == "physical_schema");
        r.storage_schema = scalar_storage_schema(metadata_schema(in));
    }
    r.table = metadata_table(in);
    r.transaction_id = text(in);
    r.table_id = text(in);
    r.metadata = text(in);
    require(bool(in >> r.snapshot >> r.schema_id >> r.revision));
    r.schema = metadata_schema(in);
    validate_catalog_storage(r.schema, r.storage_schema);
    size_t count = 0;
    require(bool(in >> count) && count <= 100000);
    for (size_t i = 0; i < count; ++i)
        r.files.push_back(text(in));
    return r;
}
void metadata_rewrite_preview(std::ostream &out, const MetadataRewritePreview &preview) {
    out << "LEMO_REWRITE_PREVIEW " << (preview.partition ? 1 : 2) << ' ';
    metadata_read(out, preview.base);
    if (preview.partition) out << *preview.partition << ' ';
    out << preview.files.size() << '\n';
    for (const auto &file : preview.files)
        out << std::quoted(file.path) << ' ' << file.bytes << ' ' << file.rows << '\n';
}
MetadataRewritePreview metadata_rewrite_preview(std::istream &in) {
    std::string tag;
    int version = 0;
    require(bool(in >> tag >> version) && tag == "LEMO_REWRITE_PREVIEW" && (version == 1 || version == 2));
    MetadataRewritePreview preview;
    preview.base = metadata_read(in);
    require(preview.base.files.empty() && preview.base.transaction_id.empty());
    size_t count = 0;
    if (version == 1) require(bool(in >> preview.partition.emplace()));
    require(bool(in >> count) && count != 1 && count <= metadata_rewrite_file_limit);
    uint64_t bytes = 0;
    for (size_t i = 0; i < count; ++i) {
        MetadataRewriteCandidate file;
        file.path = text(in);
        require(!file.path.empty() && file.path.size() <= 4096 && bool(in >> file.bytes >> file.rows) &&
                file.bytes > 0 && file.bytes <= metadata_rewrite_byte_limit - bytes && file.rows <= INT64_MAX);
        bytes += file.bytes;
        preview.files.push_back(std::move(file));
    }
    return preview;
}
} // namespace lemo


namespace lemo {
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
} // namespace lemo
