#include "cspark/catalog/metadata_client.hpp"
#include <iomanip>
#include <sstream>
#include <stdexcept>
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
        require(bool(in >> kind >> f.type.precision >> f.type.scale >> f.nullable) && kind >= 0 && kind <= 5);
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
    auto result = client_.service("CSPARK_METADATA 1 " + body);
    if (result.rfind("CSPARK_METADATA_ERROR ", 0) == 0) {
        std::istringstream error(result.substr(22));
        int code = 0;
        std::string message;
        require(bool(error >> code >> std::quoted(message)) && code >= 1 && code <= 5);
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
