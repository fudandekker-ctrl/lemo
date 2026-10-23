#include "cspark/catalog/catalog_service.hpp"
#include <charconv>
#include <iomanip>
#include <limits>
#include <sstream>

namespace cspark {
namespace {
void require(bool ok) { if (!ok) throw std::runtime_error("invalid catalog protocol"); }
void tag(std::istream &in, const char *expected) {
    std::string value; require(bool(in >> value) && value == expected);
}
int64_t number(std::istream &in, int64_t maximum = std::numeric_limits<int64_t>::max()) {
    std::string value; require(bool(in >> value));
    int64_t result = 0;
    const auto parsed = std::from_chars(value.data(), value.data() + value.size(), result);
    require(parsed.ec == std::errc{} && parsed.ptr == value.data() + value.size() && result >= 0 && result <= maximum);
    return result;
}
std::string quoted(std::istream &in) {
    in >> std::ws; require(in.peek() == '"');
    std::string value; require(bool(in >> std::quoted(value)) && !value.empty() && value.size() <= 16384 && value.find('\0') == std::string::npos);
    return value;
}
void end(std::istream &in) { in >> std::ws; require(in.eof()); }
void write_schema(std::ostream &out, const Schema &schema) {
    validate_schema(schema);
    out << schema.size() << '\n';
    for (const auto &column : schema) out << column.id << ' ' << std::quoted(column.name) << ' '
        << static_cast<unsigned>(column.type.kind) << ' ' << column.type.precision << ' ' << column.type.scale << ' ' << column.nullable << '\n';
}
Schema read_schema(std::istream &in) {
    const auto count = number(in, 10000); require(count > 0);
    Schema schema;
    for (int64_t i = 0; i < count; ++i) {
        ColumnField field;
        field.id = static_cast<uint32_t>(number(in, UINT32_MAX)); field.name = quoted(in);
        field.type.kind = static_cast<TypeKind>(number(in, static_cast<int64_t>(TypeKind::Integer)));
        field.type.precision = static_cast<uint32_t>(number(in, 38));
        field.type.scale = static_cast<uint32_t>(number(in, 38)); field.nullable = number(in, 1) != 0;
        schema.push_back(std::move(field));
    }
    validate_schema(schema); return schema;
}
void write_snapshot(std::ostream &out, const CatalogSnapshot &s) {
    out << std::quoted(s.table_id) << ' ' << std::quoted(s.name) << ' ' << s.revision << ' ' << std::quoted(s.metadata_uri) << '\n';
    write_schema(out, s.schema);
}
std::optional<CatalogSnapshot> response(const std::string &text) {
    std::istringstream in(text); tag(in, "CSPARK_CATALOG"); tag(in, "1");
    std::string status; require(bool(in >> status));
    if (status == "conflict" || status == "revision-conflict" || status == "error") {
        const auto message = quoted(in); end(in);
        if (status == "revision-conflict") throw CatalogRevisionConflict(message);
        if (status == "conflict") throw CatalogConflict(message);
        throw std::runtime_error(message);
    }
    if (status == "absent") { end(in); return {}; }
    require(status == "ok");
    CatalogSnapshot s; s.table_id = quoted(in); s.name = quoted(in); s.revision = number(in); require(s.revision > 0);
    s.metadata_uri = quoted(in); s.schema = read_schema(in); end(in); return s;
}
CatalogCommit read_commit(std::istream &in) {
    CatalogCommit r;
    r.request_id = quoted(in); r.table_id = quoted(in); r.name = quoted(in);
    r.expected_revision = number(in); r.metadata_uri = quoted(in); r.schema = read_schema(in); end(in);
    return r;
}
std::string commit_request(const char *operation, const CatalogCommit &r) {
    std::ostringstream out; out << "CSPARK_CATALOG 1 " << operation << '\n' << std::quoted(r.request_id) << ' '
        << std::quoted(r.table_id) << ' ' << std::quoted(r.name) << ' ' << r.expected_revision << ' ' << std::quoted(r.metadata_uri) << '\n';
    write_schema(out, r.schema); return out.str();
}
std::string state_text(std::optional<WriteState> state) {
    if (!state) return "absent";
    switch (*state) {
    case WriteState::Prepared: return "prepared";
    case WriteState::Committed: return "committed";
    case WriteState::Aborted: return "aborted";
    }
    throw std::runtime_error("invalid write state");
}
std::optional<WriteState> state_response(const std::string &text) {
    std::istringstream in(text); tag(in, "CSPARK_CATALOG"); tag(in, "1");
    std::string status; require(bool(in >> status));
    if (status == "error" || status == "conflict" || status == "revision-conflict") {
        const auto message = quoted(in); end(in);
        if (status == "revision-conflict") throw CatalogRevisionConflict(message);
        if (status == "conflict") throw CatalogConflict(message);
        throw std::runtime_error(message);
    }
    end(in);
    if (status == "absent") return {};
    if (status == "prepared") return WriteState::Prepared;
    if (status == "committed") return WriteState::Committed;
    require(status == "aborted"); return WriteState::Aborted;
}
PublishedFile read_group(std::istream &in) {
    PublishedFile group; group.uri = quoted(in); group.bytes = number(in, 8 * 1024 * 1024); group.sha256 = quoted(in);
    require(group.bytes > 0 && group.sha256.size() == 64 && group.sha256.find_first_not_of("0123456789abcdef") == std::string::npos);
    return group;
}
void write_group(std::ostream &out, const PublishedFile &group) {
    out << std::quoted(group.uri) << ' ' << group.bytes << ' ' << std::quoted(group.sha256) << '\n';
}
std::string index_response(const std::optional<ReferenceIndex> &index) {
    if (!index) return "CSPARK_CATALOG 1 unsealed";
    std::ostringstream out; out << "CSPARK_CATALOG 1 reference-index " << index->roots.size() << '\n';
    for (const auto &uri : index->roots) out << std::quoted(uri) << '\n';
    out << index->groups.size() << '\n'; for (const auto &g : index->groups) write_group(out, g);
    return out.str();
}
std::optional<ReferenceIndex> read_index_response(const std::string &text) {
    if (text == "CSPARK_CATALOG 1 unsealed") return {};
    std::istringstream in(text); tag(in, "CSPARK_CATALOG"); tag(in, "1"); std::string status; require(bool(in >> status));
    if (status != "reference-index") { response(text); require(false); }
    ReferenceIndex index; const auto roots = number(in, 10000);
    for (int64_t i = 0; i < roots; ++i) index.roots.push_back(quoted(in));
    const auto groups = number(in, 10000);
    for (int64_t i = 0; i < groups; ++i) index.groups.push_back(read_group(in));
    end(in); return index;
}
CatalogSnapshot required(std::optional<CatalogSnapshot> value) { require(value.has_value()); return *value; }
}
std::string handle_catalog_request(const CatalogStore &store, const std::string &request) {
    try {
        require(request.size() <= 8 * 1024 * 1024);
        std::istringstream in(request); tag(in, "CSPARK_CATALOG"); tag(in, "1");
        std::string operation; require(bool(in >> operation));
        if (operation == "rebase-write") {
            std::string old_text, next_text;
            require(bool(in >> std::quoted(old_text) >> std::quoted(next_text))); end(in);
            std::istringstream old_in(old_text), next_in(next_text);
            tag(old_in, "CSPARK_CATALOG"); tag(old_in, "1"); tag(old_in, "candidate");
            tag(next_in, "CSPARK_CATALOG"); tag(next_in, "1"); tag(next_in, "candidate");
            return "CSPARK_CATALOG 1 " + state_text(store.rebase_write(read_commit(old_in), read_commit(next_in)));
        }
        if (operation == "write-request") {
            const auto id = quoted(in); end(in); const auto r = store.write_request(id);
            if (!r) return "CSPARK_CATALOG 1 absent";
            // Snapshot-shaped response carries expected revision + 1.
            std::ostringstream out; out << "CSPARK_CATALOG 1 ok ";
            write_snapshot(out, {r->table_id, r->name, r->expected_revision + 1, r->metadata_uri, r->schema});
            return out.str();
        }
        if (operation == "begin-write") {
            return "CSPARK_CATALOG 1 " + state_text(store.begin_write(read_commit(in)));
        }
        if (operation == "abort-write-request") {
            return "CSPARK_CATALOG 1 " + state_text(store.abort_write(read_commit(in)));
        }
        if (operation == "abort-write" || operation == "write-state") {
            const auto id = quoted(in); end(in);
            return "CSPARK_CATALOG 1 " + state_text(operation == "abort-write" ?
                std::optional<WriteState>(store.abort_write(id)) : store.write_state(id));
        }
        if (operation == "reserve-files") {
            const auto id = quoted(in); const auto count = number(in, 10000);
            std::vector<std::string> files;
            for (int64_t i = 0; i < count; ++i) files.push_back(quoted(in));
            end(in); store.reserve_files(id, files); return "CSPARK_CATALOG 1 reserved";
        }
        if (operation == "record-published-file" || operation == "record-published-file-v2") {
            const auto id = quoted(in); const auto uri = quoted(in); const auto bytes = number(in);
            const auto digest = operation == "record-published-file-v2" ? quoted(in) : "";
            end(in); store.record_published_file(id, {uri, bytes, digest}); return "CSPARK_CATALOG 1 recorded";
        }
        if (operation == "published-files" || operation == "published-files-v2") {
            const auto id = quoted(in); end(in); const auto files = store.published_files(id);
            std::ostringstream out; out << "CSPARK_CATALOG 1 published " << files.size() << '\n';
            for (const auto &file : files) {
                out << std::quoted(file.uri) << ' ' << file.bytes;
                if (operation == "published-files-v2") out << ' ' << std::quoted(file.sha256.empty() ? "-" : file.sha256);
                out << '\n';
            }
            return out.str();
        }
        if (operation == "register-reference-group") {
            const auto id = quoted(in); const auto object = read_group(in); const auto count = number(in, 10000);
            std::vector<std::string> leaves;
            for (int64_t i = 0; i < count; ++i) leaves.push_back(quoted(in));
            end(in); store.register_reference_group(id, object, leaves); return "CSPARK_CATALOG 1 registered-group";
        }
        if (operation == "reference-group-registered") {
            const auto table = quoted(in); const auto object = read_group(in); end(in);
            return store.reference_group_registered(table, object) ? "CSPARK_CATALOG 1 registered-group" : "CSPARK_CATALOG 1 absent";
        }
        if (operation == "seal-reference-groups") {
            const auto id = quoted(in); const auto count = number(in, 10000); std::vector<std::string> roots;
            for (int64_t i = 0; i < count; ++i) roots.push_back(quoted(in));
            const auto group_count = number(in, 10000); std::vector<PublishedFile> groups;
            for (int64_t i = 0; i < group_count; ++i) groups.push_back(read_group(in));
            end(in); store.seal_reference_groups(id, roots, groups); return "CSPARK_CATALOG 1 sealed";
        }
        if (operation == "reference-index") {
            const auto id = quoted(in); end(in); return index_response(store.reference_index(id));
        }
        if (operation == "snapshot-reference-index") {
            const auto table = quoted(in); const auto revision = number(in); end(in);
            return index_response(store.snapshot_reference_index(table, revision));
        }
        if (operation == "seal-references") {
            const auto id = quoted(in); const auto count = number(in, 10000); std::vector<std::string> uris;
            for (int64_t i = 0; i < count; ++i) uris.push_back(quoted(in));
            end(in); store.seal_references(id, uris); return "CSPARK_CATALOG 1 sealed";
        }
        if (operation == "references") {
            const auto id = quoted(in); end(in); const auto refs = store.references(id);
            if (!refs) return "CSPARK_CATALOG 1 unsealed";
            std::ostringstream out; out << "CSPARK_CATALOG 1 references " << refs->size() << '\n';
            for (const auto &uri : *refs) out << std::quoted(uri) << '\n';
            return out.str();
        }
        if (operation == "backfill-references") {
            const auto id = quoted(in); const auto revision = number(in); const auto metadata = quoted(in);
            const auto count = number(in, 10000); std::vector<std::string> refs;
            for (int64_t i = 0; i < count; ++i) refs.push_back(quoted(in));
            end(in); store.backfill_references(id, revision, metadata, refs); return "CSPARK_CATALOG 1 backfilled";
        }
        if (operation == "snapshot-references") {
            const auto id = quoted(in); const auto revision = number(in); end(in);
            const auto refs = store.snapshot_references(id, revision);
            if (!refs) return "CSPARK_CATALOG 1 unsealed";
            std::ostringstream out; out << "CSPARK_CATALOG 1 references " << refs->size() << '\n';
            for (const auto &uri : *refs) out << std::quoted(uri) << '\n';
            return out.str();
        }
        if (operation == "fence-orphan-files") {
            const auto id = quoted(in); end(in); const auto files = store.fence_orphan_files(id);
            std::ostringstream out; out << "CSPARK_CATALOG 1 fenced " << files.size() << '\n';
            for (const auto &file : files) out << std::quoted(file.uri) << ' ' << file.bytes << ' ' << std::quoted(file.sha256) << '\n';
            return out.str();
        }
        if (operation == "owned-files") {
            const auto id = quoted(in); end(in); const auto files = store.owned_files(id);
            std::ostringstream out; out << "CSPARK_CATALOG 1 files " << files.size() << '\n';
            for (const auto &file : files) out << std::quoted(file) << '\n';
            return out.str();
        }
        std::optional<CatalogSnapshot> result;
        if (operation == "commit") {
            result = store.commit(read_commit(in));
        } else if (operation == "load") {
            const auto name = quoted(in); const auto revision = number(in); end(in);
            result = store.load(name, revision ? std::optional<int64_t>(revision) : std::nullopt);
        } else if (operation == "committed") {
            const auto id = quoted(in); end(in); result = store.committed(id);
        } else require(false);
        std::ostringstream out; out << "CSPARK_CATALOG 1 " << (result ? "ok\n" : "absent\n");
        if (result) write_snapshot(out, *result);
        return out.str();
    } catch (const CatalogRevisionConflict &e) {
        std::ostringstream out; out << "CSPARK_CATALOG 1 revision-conflict " << std::quoted(e.what()); return out.str();
    } catch (const CatalogConflict &e) {
        std::ostringstream out; out << "CSPARK_CATALOG 1 conflict " << std::quoted(e.what()); return out.str();
    } catch (const std::exception &e) {
        std::ostringstream out; out << "CSPARK_CATALOG 1 error " << std::quoted(e.what()); return out.str();
    }
}
CatalogClient::CatalogClient(Endpoint endpoint, int timeout_ms) : client_(std::move(endpoint), timeout_ms) {}
WriteState CatalogClient::begin_write(const CatalogCommit &request) {
    const auto state = state_response(client_.service(commit_request("begin-write", request)));
    require(state.has_value()); return *state;
}
WriteState CatalogClient::rebase_write(const CatalogCommit &previous, const CatalogCommit &next) {
    std::ostringstream out; out << "CSPARK_CATALOG 1 rebase-write "
        << std::quoted(commit_request("candidate", previous)) << ' ' << std::quoted(commit_request("candidate", next));
    const auto state = state_response(client_.service(out.str())); require(state.has_value()); return *state;
}
std::optional<CatalogCommit> CatalogClient::write_request(const std::string &request_id) {
    std::ostringstream out; out << "CSPARK_CATALOG 1 write-request " << std::quoted(request_id);
    const auto s = response(client_.service(out.str()));
    if (!s) return {};
    return CatalogCommit{request_id, s->table_id, s->name, s->revision - 1, s->metadata_uri, s->schema};
}
WriteState CatalogClient::abort_write(const CatalogCommit &request) {
    const auto state = state_response(client_.service(commit_request("abort-write-request", request)));
    require(state.has_value()); return *state;
}
WriteState CatalogClient::abort_write(const std::string &request_id) {
    std::ostringstream out; out << "CSPARK_CATALOG 1 abort-write " << std::quoted(request_id);
    const auto state = state_response(client_.service(out.str())); require(state.has_value()); return *state;
}
std::optional<WriteState> CatalogClient::write_state(const std::string &request_id) {
    std::ostringstream out; out << "CSPARK_CATALOG 1 write-state " << std::quoted(request_id);
    return state_response(client_.service(out.str()));
}
void CatalogClient::reserve_files(const std::string &request_id, const std::vector<std::string> &uris) {
    std::ostringstream out; out << "CSPARK_CATALOG 1 reserve-files " << std::quoted(request_id) << ' ' << uris.size() << '\n';
    for (const auto &uri : uris) out << std::quoted(uri) << '\n';
    const auto result = client_.service(out.str());
    if (result != "CSPARK_CATALOG 1 reserved") { response(result); require(false); }
}
std::vector<std::string> CatalogClient::owned_files(const std::string &request_id) {
    std::ostringstream out; out << "CSPARK_CATALOG 1 owned-files " << std::quoted(request_id);
    const auto result = client_.service(out.str());
    std::istringstream in(result); tag(in, "CSPARK_CATALOG"); tag(in, "1");
    std::string status; require(bool(in >> status));
    if (status != "files") { response(result); require(false); }
    const auto count = number(in, 10000);
    std::vector<std::string> files;
    for (int64_t i = 0; i < count; ++i) files.push_back(quoted(in));
    end(in); return files;
}
void CatalogClient::record_published_file(const std::string &request_id, const PublishedFile &file) {
    std::ostringstream out; out << "CSPARK_CATALOG 1 " << (file.sha256.empty() ? "record-published-file " : "record-published-file-v2 ") << std::quoted(request_id) << ' '
        << std::quoted(file.uri) << ' ' << file.bytes;
    if (!file.sha256.empty()) out << ' ' << std::quoted(file.sha256);
    const auto result = client_.service(out.str());
    if (result != "CSPARK_CATALOG 1 recorded") { response(result); require(false); }
}
std::vector<PublishedFile> CatalogClient::published_files(const std::string &request_id) {
    std::ostringstream out; out << "CSPARK_CATALOG 1 published-files-v2 " << std::quoted(request_id);
    const auto result = client_.service(out.str());
    std::istringstream in(result); tag(in, "CSPARK_CATALOG"); tag(in, "1");
    std::string status; require(bool(in >> status));
    if (status != "published") { response(result); require(false); }
    const auto count = number(in, 10000); std::vector<PublishedFile> files;
    for (int64_t i = 0; i < count; ++i) {
        const auto uri = quoted(in); const auto bytes = number(in); const auto digest = quoted(in);
        require(digest == "-" || (digest.size() == 64 && digest.find_first_not_of("0123456789abcdef") == std::string::npos));
        files.push_back({uri, bytes, digest == "-" ? "" : digest});
    }
    end(in); return files;
}
void CatalogClient::register_reference_group(const std::string &request_id, const PublishedFile &object,
                                               const std::vector<std::string> &leaves) {
    std::ostringstream out; out << "CSPARK_CATALOG 1 register-reference-group " << std::quoted(request_id) << ' ';
    write_group(out, object); out << leaves.size() << '\n';
    for (const auto &leaf : leaves) out << std::quoted(leaf) << '\n';
    const auto result = client_.service(out.str());
    if (result != "CSPARK_CATALOG 1 registered-group") { response(result); require(false); }
}
bool CatalogClient::reference_group_registered(const std::string &table_id, const PublishedFile &object) {
    std::ostringstream out; out << "CSPARK_CATALOG 1 reference-group-registered " << std::quoted(table_id) << ' ';
    write_group(out, object); const auto result = client_.service(out.str());
    if (result == "CSPARK_CATALOG 1 registered-group") return true;
    if (result == "CSPARK_CATALOG 1 absent") return false;
    response(result); require(false); return false;
}
void CatalogClient::seal_reference_groups(const std::string &request_id, const std::vector<std::string> &roots,
                                           const std::vector<PublishedFile> &groups) {
    std::ostringstream out; out << "CSPARK_CATALOG 1 seal-reference-groups " << std::quoted(request_id) << ' ' << roots.size() << '\n';
    for (const auto &uri : roots) out << std::quoted(uri) << '\n';
    out << groups.size() << '\n'; for (const auto &group : groups) write_group(out, group);
    const auto result = client_.service(out.str());
    if (result != "CSPARK_CATALOG 1 sealed") { response(result); require(false); }
}
std::optional<ReferenceIndex> CatalogClient::reference_index(const std::string &request_id) {
    std::ostringstream out; out << "CSPARK_CATALOG 1 reference-index " << std::quoted(request_id);
    return read_index_response(client_.service(out.str()));
}
std::optional<ReferenceIndex> CatalogClient::snapshot_reference_index(const std::string &table_id, int64_t revision) {
    std::ostringstream out; out << "CSPARK_CATALOG 1 snapshot-reference-index " << std::quoted(table_id) << ' ' << revision;
    return read_index_response(client_.service(out.str()));
}
void CatalogClient::seal_references(const std::string &request_id, const std::vector<std::string> &uris) {
    std::ostringstream out; out << "CSPARK_CATALOG 1 seal-references " << std::quoted(request_id) << ' ' << uris.size() << '\n';
    for (const auto &uri : uris) out << std::quoted(uri) << '\n';
    const auto result = client_.service(out.str());
    if (result != "CSPARK_CATALOG 1 sealed") { response(result); require(false); }
}
std::optional<std::vector<std::string>> CatalogClient::references(const std::string &request_id) {
    std::ostringstream out; out << "CSPARK_CATALOG 1 references " << std::quoted(request_id);
    const auto result = client_.service(out.str());
    if (result == "CSPARK_CATALOG 1 unsealed") return {};
    std::istringstream in(result); tag(in, "CSPARK_CATALOG"); tag(in, "1"); std::string status; require(bool(in >> status));
    if (status != "references") { response(result); require(false); }
    const auto count = number(in, 10000); std::vector<std::string> refs;
    for (int64_t i = 0; i < count; ++i) refs.push_back(quoted(in));
    end(in); return refs;
}
void CatalogClient::backfill_references(const std::string &table_id, int64_t revision, const std::string &metadata_uri,
    const std::vector<std::string> &uris) {
    std::ostringstream out; out << "CSPARK_CATALOG 1 backfill-references " << std::quoted(table_id) << ' ' << revision << ' '
        << std::quoted(metadata_uri) << ' ' << uris.size() << '\n';
    for (const auto &uri : uris) out << std::quoted(uri) << '\n';
    const auto result = client_.service(out.str());
    if (result != "CSPARK_CATALOG 1 backfilled") { response(result); require(false); }
}
std::optional<std::vector<std::string>> CatalogClient::snapshot_references(const std::string &table_id, int64_t revision) {
    std::ostringstream out; out << "CSPARK_CATALOG 1 snapshot-references " << std::quoted(table_id) << ' ' << revision;
    const auto result = client_.service(out.str());
    if (result == "CSPARK_CATALOG 1 unsealed") return {};
    std::istringstream in(result); tag(in, "CSPARK_CATALOG"); tag(in, "1"); std::string status; require(bool(in >> status));
    if (status != "references") { response(result); require(false); }
    const auto count = number(in, 10000); std::vector<std::string> refs;
    for (int64_t i = 0; i < count; ++i) refs.push_back(quoted(in));
    end(in); return refs;
}
std::vector<PublishedFile> CatalogClient::fence_orphan_files(const std::string &request_id) {
    std::ostringstream out; out << "CSPARK_CATALOG 1 fence-orphan-files " << std::quoted(request_id);
    const auto result = client_.service(out.str());
    std::istringstream in(result); tag(in, "CSPARK_CATALOG"); tag(in, "1"); std::string status; require(bool(in >> status));
    if (status != "fenced") { response(result); require(false); }
    const auto count = number(in, 10000); std::vector<PublishedFile> files;
    for (int64_t i = 0; i < count; ++i) {
        const auto uri = quoted(in); const auto bytes = number(in); const auto digest = quoted(in);
        require(digest.size() == 64 && digest.find_first_not_of("0123456789abcdef") == std::string::npos);
        files.push_back({uri, bytes, digest});
    }
    end(in); return files;
}
CatalogSnapshot CatalogClient::commit(const CatalogCommit &r) {
    return required(response(client_.service(commit_request("commit", r))));
}
CatalogSnapshot CatalogClient::load(const std::string &name, std::optional<int64_t> revision) {
    if (revision) require(*revision > 0);
    std::ostringstream out; out << "CSPARK_CATALOG 1 load " << std::quoted(name) << ' ' << revision.value_or(0);
    return required(response(client_.service(out.str())));
}
std::optional<CatalogSnapshot> CatalogClient::committed(const std::string &id) {
    std::ostringstream out; out << "CSPARK_CATALOG 1 committed " << std::quoted(id);
    return response(client_.service(out.str()));
}
} // namespace cspark
