#include "lemo/common/temporary_cleanup.hpp"
#include "lemo/catalog/managed_types.hpp"
#include "lemo/common/environment.hpp"
#include "external_catalog.hpp"
#include "iceberg/provider.hpp"
#include "iceberg/external_io.hpp"
#include "iceberg/rest_reader.hpp"
#include <iceberg/table_metadata.h>
#include <iceberg/table.h>
#include <iceberg/manifest/manifest_entry.h>
#include <iceberg/data_table_scan.h>
#include <iceberg/table_identifier.h>
#include <charconv>
#include <set>
#include <iceberg/partition_spec.h>
#include <iceberg/transform.h>
#include "sqlite_registry.hpp"
#include <algorithm>
#include <fstream>
#include <iomanip>
#include <sstream>
#include <spawn.h>
#include <sys/wait.h>
#include <unistd.h>
#include <fcntl.h>
#include <cerrno>
#include <chrono>
#include <thread>
#include <signal.h>
extern char **environ;
namespace lemo::metadata {
namespace fs = std::filesystem;
namespace {
[[noreturn]] void fail(MetadataErrorCode code, const std::string &message) { throw MetadataError(code, message); }
struct RegistryErrors {
    static constexpr const char *open_message = "open external catalog registry";
    static constexpr const char *bind_message = "registry bind";
    static constexpr bool c_string_binding = true, null_as_empty = false;
    [[noreturn]] static void fail(const char *message) { throw MetadataError(MetadataErrorCode::IO, message); }
};
using DB = RegistryDatabase<RegistryErrors>;
using Row = DB::Row;
bool identifier(const std::string &value) {
    return !value.empty() && value.size() <= 128 && value.find_first_not_of("abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_-") == value.npos;
}
void source_root(const fs::path &p) {
    if (!fs::is_directory(p)) fail(MetadataErrorCode::IO, "external warehouse unavailable: " + p.string());
}
std::string text_file(const fs::path &p) {
    if (fs::file_size(p) > 16 * 1024 * 1024) fail(MetadataErrorCode::IO, "metadata response too large");
    std::ifstream in(p); if (!in) fail(MetadataErrorCode::IO, "cannot read source metadata: " + p.string());
    std::string value((std::istreambuf_iterator<char>(in)), {});
    if (in.bad() || value.size() > 16 * 1024 * 1024) fail(MetadataErrorCode::IO, "invalid metadata response size");
    return value;
}
template <class T> T take(iceberg::Result<T> value) {
    if (!value) fail(value.error().kind == iceberg::ErrorKind::kNotSupported ? MetadataErrorCode::Unsupported : MetadataErrorCode::IO, value.error().message);
    return std::move(*value);
}
void plan_iceberg_files(const MetadataTableInfo &info, const std::shared_ptr<iceberg::TableMetadata> &md,
                        const std::shared_ptr<ExternalIcebergIO> &io, MetadataRead &read,
                        const std::function<void()> &cancelled) {
    if (md->format_version != 2)
        fail(MetadataErrorCode::Unsupported, "external scan requires Iceberg v2");
    if (info.table_id != read.table_id || info.revision != read.revision)
        fail(MetadataErrorCode::Conflict, "external table identity or version changed");
    read.metadata = info.metadata;
    read.snapshot = info.snapshot;
    read.schema_id = info.schema_id;
    read.schema = info.schema;
    read.storage_schema = info.storage_schema;
    read.selected_file_rows = 0;
    if (!info.snapshot) return;
    auto table = take(iceberg::StaticTable::Make({{{info.table.ns}}, info.table.name}, md, info.metadata, io));
    auto builder = take(table->NewScan());
    builder->UseSnapshot(info.snapshot).Project(take(table->schema()));
    auto scan = take(builder->Build());
    auto stream = take(scan->PlanFilesStream());
    std::set<std::string> seen;
    while (true) {
        if (cancelled) cancelled();
        auto next = take(stream->Next());
        if (!next) break;
        const auto &task = *next;
        const auto &file = *task->data_file();
        if (!task->delete_files().empty() || file.file_format != iceberg::FileFormatType::kParquet)
            fail(MetadataErrorCode::Unsupported, "external scan requires Parquet without applicable deletes");
        auto path = io->resolve(file.file_path);
        if (!seen.insert(path).second || file.file_size_in_bytes <= 0 || file.record_count < 0 ||
            uint64_t(file.record_count) > UINT64_MAX - *read.selected_file_rows)
            fail(MetadataErrorCode::Validation, "invalid external Iceberg file or record count");
        read.files.push_back(std::move(path));
        read.file_bytes.push_back(file.file_size_in_bytes);
        *read.selected_file_rows += file.record_count;
    }
}
std::vector<std::string> children(const fs::path &p) {
    std::vector<std::string> values;
    for (const auto &entry : fs::directory_iterator(p))
        if (!entry.is_symlink() && entry.is_directory() && identifier(entry.path().filename().string()))
            values.push_back(entry.path().filename().string());
    std::sort(values.begin(), values.end()); return values;
}
using StaticIndex = std::map<std::string, std::map<std::string, std::string>>;

// A publisher supplies an immutable directory of exact metadata references.
// No object listing, timestamps or filename ordering can elect an S3 table head.
StaticIndex static_index(const std::string &root) {
    try {
        ExternalIcebergIO io(root);
        const auto index = io.resolve(root + "/catalog.json");
        auto document = nlohmann::json::parse(root.starts_with("/") ? text_file(index) : io.read(index));
        StaticIndex result;
        const auto &tables = document.at("tables");
        if (!tables.is_array()) fail(MetadataErrorCode::Validation, "invalid static Iceberg table list");
        for (const auto &row : tables) {
            auto ns = row.at("namespace").get<std::string>();
            auto name = row.at("name").get<std::string>();
            auto path = io.resolve(row.at("metadata-location").get<std::string>());
            if (!identifier(ns) || !identifier(name) || !path.starts_with(root + "/" + ns + "/" + name + "/metadata/") ||
                !path.ends_with(".metadata.json") || !result[ns].emplace(name, path).second)
                fail(MetadataErrorCode::Validation, "invalid or duplicate static Iceberg reference");
        }
        return result;
    } catch (const MetadataError &) { throw; }
    catch (const std::exception &e) { fail(MetadataErrorCode::IO, e.what()); }
}

std::vector<std::string> hdfs_directories(const std::string &uri) {
    try {
        auto dirs = ExternalIcebergIO(uri).directories(uri);
        std::erase_if(dirs, [](const auto &name) { return !identifier(name); });
        std::sort(dirs.begin(), dirs.end());
        return dirs;
    } catch (const MetadataError &) { throw; }
    catch (const std::exception &e) { fail(MetadataErrorCode::IO, e.what()); }
}

std::pair<int64_t, std::string> hadoop_metadata(ExternalIcebergIO &io, const std::string &dir,
        const std::string &requested, int64_t fixed, const std::function<void()> &cancelled) {
    const auto prefix = dir + "/metadata/";
    const auto hint = prefix + "version-hint.text";
    const bool local = !dir.starts_with("hdfs://");
    if (local && fs::is_symlink(hint)) fail(MetadataErrorCode::Unsupported,"metadata hint symlinks unsupported");
    if (!io.exists(hint)) fail(MetadataErrorCode::Unsupported,"Hadoop version-hint.text required; REST/HMS/SQL locations are not Hadoop tables");
    std::istringstream in(local ? text_file(hint) : io.read(hint));
    int64_t version = 0;
    if (!(in >> version) || !(in >> std::ws).eof() || version <= 0 || version > 1000000000)
        fail(MetadataErrorCode::IO,"invalid Hadoop version hint");
    const auto file = [&](int64_t v) { return prefix + "v" + std::to_string(v) + ".metadata.json"; };
    const auto published = [&](int64_t v) {
        const auto base = prefix + "v" + std::to_string(v);
        if (io.exists(base + ".gz.metadata.json") || io.exists(base + ".metadata.json.gz"))
            fail(MetadataErrorCode::Unsupported, "compressed Hadoop metadata unsupported");
        if (local && fs::is_symlink(file(v))) fail(MetadataErrorCode::Unsupported, "metadata file symlinks unsupported");
        return io.exists(file(v));
    };
    if (!published(version)) fail(MetadataErrorCode::IO,"hinted uncompressed metadata version missing");
    while (published(version + 1)) {
        if (cancelled) cancelled();
        if (++version > 1000000000) fail(MetadataErrorCode::IO, "metadata version limit");
    }
    if (!requested.empty()) {
        const auto name = fs::path(requested).filename().string();
        if (name.size() < 2 || std::from_chars(name.data()+1, name.data()+name.size(), fixed).ec != std::errc{} ||
            requested != file(fixed) || fixed <= 0)
            fail(MetadataErrorCode::Unsupported, "invalid external metadata version");
    }
    if (fixed > version) fail(MetadataErrorCode::Conflict, "unpublished external metadata version");
    if (fixed) version = fixed;
    return {version, file(version)};
}
struct Temporary {
    fs::path path;
    explicit Temporary(const fs::path &root) {
        auto name = (root / "external-description-XXXXXX").string();
        if (!mkdtemp(name.data())) fail(MetadataErrorCode::IO, "create bridge response directory");
        path = name;
    }
    ~Temporary() { lemo::temporary_cleanup().remove(path); }
};
void hudi(const std::string &bridge, const fs::path &table, const fs::path &result, const fs::path &log,
          const std::function<void()> &cancelled) {
    if(cancelled)cancelled();
    if (!fs::is_regular_file(bridge)) fail(MetadataErrorCode::Unsupported, "provision native Hudi bridge before describing tables");
    std::vector<std::string> args{bridge, "describe", table.string(), result.string()};
    std::vector<char *> argv; for (auto &arg : args) argv.push_back(arg.data()); argv.push_back(nullptr);
    posix_spawn_file_actions_t actions; posix_spawn_file_actions_init(&actions);
    int setup = posix_spawn_file_actions_addopen(&actions, STDOUT_FILENO, log.c_str(), O_CREAT | O_TRUNC | O_WRONLY, 0600);
    if (!setup) setup = posix_spawn_file_actions_adddup2(&actions, STDOUT_FILENO, STDERR_FILENO);
    pid_t pid = -1;
    int code = setup ? setup : posix_spawn(&pid, bridge.c_str(), &actions, nullptr, argv.data(), environ);
    posix_spawn_file_actions_destroy(&actions);
    if (code) fail(MetadataErrorCode::IO, "cannot start native Hudi metadata bridge");
    struct Child {
        pid_t pid;
        ~Child() {
            if(pid<=0)return;
            kill(pid,SIGKILL);
            while(waitpid(pid,nullptr,0)==-1 && errno==EINTR) {}
        }
    } child{pid};
    int status = 0;
    auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(30);
    while (true) {
        if(cancelled)cancelled();
        auto waited = waitpid(pid, &status, WNOHANG);
        if (waited == pid) {child.pid=-1;break;}
        if (waited == -1 && errno != EINTR) {
            if(errno==ECHILD)child.pid=-1;
            fail(MetadataErrorCode::IO, "wait for Hudi metadata bridge");
        }
        if (std::chrono::steady_clock::now() >= deadline) {
            fail(MetadataErrorCode::IO, "native Hudi metadata bridge timed out");
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
    }
    if(cancelled)cancelled();
    if (!WIFEXITED(status) || WEXITSTATUS(status) != 0) fail(MetadataErrorCode::IO, "native Hudi metadata bridge failed");
}
}
struct CatalogRouter::RegistryReader {
    DB db;
    explicit RegistryReader(const fs::path &path) : db(path) { db.exec("PRAGMA query_only=ON"); }
};
CatalogRouter::~CatalogRouter() = default;
CatalogRouter::CatalogRouter(CatalogProvider &internal, fs::path root, std::string bridge)
    : internal_(internal), root_(std::move(root)), hudi_bridge_(std::move(bridge)) {
    DB db(root_ / "catalog.db");
    db.exec("CREATE TABLE IF NOT EXISTS external_catalogs(id TEXT PRIMARY KEY,name TEXT UNIQUE NOT NULL,connector TEXT NOT NULL,warehouse TEXT NOT NULL)");
}
std::vector<CatalogRouter::Mount> CatalogRouter::mounts() const {
    DB db(root_ / "catalog.db"); Row row(db, "SELECT id,name,connector,warehouse FROM external_catalogs ORDER BY name");
    std::vector<Mount> result; while (row.next()) result.push_back({row.text(0),row.text(1),row.text(2),row.text(3)}); return result;
}
std::optional<CatalogRouter::Mount> CatalogRouter::lookup_mount(const std::string &name) const {
    // Reuse only the connection. Each lookup must see the current registration,
    // including a detach and reattach under the same name.
    std::unique_ptr<RegistryReader> reader;
    {
        std::lock_guard guard(reader_mutex_);
        reader.swap(idle_reader_);
    }
    if (!reader) reader = std::make_unique<RegistryReader>(root_ / "catalog.db");
    std::optional<Mount> result;
    {
        Row row(reader->db, "SELECT id,name,connector,warehouse FROM external_catalogs WHERE name=?");
        row.bind(1, name);
        // Registry bindings use C strings. Preserve exact matching for embedded NULs.
        if (row.next() && row.text(1) == name)
            result = Mount{row.text(0), name, row.text(2), row.text(3)};
    }
    // Finalize the statement before returning the reader. Errors discard it.
    {
        std::lock_guard guard(reader_mutex_);
        reader.swap(idle_reader_);
    }
    return result;
}
bool CatalogRouter::external(const std::string &name) const {
    return lookup_mount(name).has_value();
}
CatalogRouter::Mount CatalogRouter::mount(const std::string &name) const {
    if (auto value = lookup_mount(name)) return std::move(*value);
    fail(MetadataErrorCode::NotFound, "external catalog not found");
}
fs::path CatalogRouter::directory(const Mount &m, const std::string &ns, const std::string &table) const {
    fs::path root(m.warehouse); source_root(root); auto result = root;
    for (const auto &part : {ns, table}) {
        if (part.empty()) continue;
        if (!identifier(part)) fail(MetadataErrorCode::Validation, "invalid source identifier");
        result /= part;
        if (fs::is_symlink(result)) fail(MetadataErrorCode::Unsupported, "source namespace/table symlinks unsupported");
        if (!fs::exists(result)) fail(MetadataErrorCode::NotFound, "source object not found");
        if (!fs::is_directory(result)) fail(MetadataErrorCode::Unsupported, "source object is not a directory");
    }
    return result;
}
bool CatalogRouter::marker(const Mount &m, const fs::path &path) const {
    const auto marker = path / (m.connector == "iceberg-hadoop-local" ? "metadata" : ".hoodie");
    if (fs::is_symlink(marker)) fail(MetadataErrorCode::Unsupported, "source metadata symlink unsupported");
    return fs::is_directory(marker);
}
std::vector<MetadataCatalog> CatalogRouter::catalogs() const {
    auto result = internal_.catalogs();
    for (const auto &m : mounts()) result.push_back({m.id,m.name,m.connector,m.warehouse,1,false}); return result;
}
MetadataCatalogDescription CatalogRouter::catalog(const std::string &name) const {
    if (!external(name)) {
        auto value = internal_.catalog(name);
        value.capabilities.push_back("catalog.attach.iceberg-hadoop-local");
        value.capabilities.push_back("catalog.attach.hudi-cow-local");
        value.capabilities.push_back("catalog.attach.iceberg-hadoop-hdfs");
        value.capabilities.push_back("catalog.attach.iceberg-static");
        value.capabilities.push_back("catalog.attach.iceberg-rest");
        return value;
    }
    auto m = mount(name);
    return {{m.id,m.name,m.connector,m.warehouse,1,false},"external",
            {"catalog.describe","namespace.list","namespace.describe","table.list","table.exists","table.describe","layout.describe","catalog.refresh","catalog.detach"}};
}
std::vector<MetadataNamespace> CatalogRouter::namespaces(const std::string &name) const {
    if (!external(name)) return internal_.namespaces(name);
    auto m = mount(name); std::vector<MetadataNamespace> result;
    if (m.connector == "iceberg-rest") {
        for (const auto &ns : RestReader(m.warehouse).list()) if (identifier(ns)) result.push_back({name, ns, {}});
    } else if (m.connector == "iceberg-static") {
        for (const auto &[ns, _] : static_index(m.warehouse)) result.push_back({name, ns, {}});
    } else {
        auto names = m.connector == "iceberg-hadoop-hdfs" ? hdfs_directories(m.warehouse) : children(directory(m));
        for (const auto &ns : names) result.push_back({name, ns, {}});
    }
    return result;
}
MetadataNamespace CatalogRouter::database(const std::string &name, const std::string &ns) const {
    if (!external(name)) return internal_.database(name,ns);
    const auto m = mount(name);
    if (!m.connector.ends_with("-local")) {
        for (auto &entry : namespaces(name)) if (entry.name == ns) return entry;
        fail(MetadataErrorCode::NotFound, "external namespace not found");
    }
    (void)directory(m, ns);
    return {name,ns,{}};
}
std::vector<MetadataTable> CatalogRouter::tables(const std::string &name, const std::string &ns) const {
    if (!external(name)) return internal_.tables(name,ns);
    auto m = mount(name);
    std::vector<MetadataTable> result;
    if (!identifier(ns)) fail(MetadataErrorCode::Validation, "invalid external namespace");
    if (m.connector == "iceberg-rest") {
        for (const auto &table : RestReader(m.warehouse).list(ns))
            if (identifier(table)) result.push_back({name, ns, table});
        return result;
    }
    if (m.connector == "iceberg-static") {
        auto index = static_index(m.warehouse);
        if (!index.contains(ns)) fail(MetadataErrorCode::NotFound, "external namespace not found");
        for (const auto &[table, _] : index.at(ns)) result.push_back({name, ns, table});
        return result;
    }
    if (m.connector == "iceberg-hadoop-hdfs") {
        const auto base = m.warehouse + "/" + ns;
        for (const auto &table : hdfs_directories(base)) {
            const auto entries = hdfs_directories(base + "/" + table);
            if (std::binary_search(entries.begin(), entries.end(), "metadata")) result.push_back({name, ns, table});
        }
        return result;
    }
    auto dir = directory(m,ns);
    for (const auto &t : children(dir)) if (marker(m,dir/t)) result.push_back({name,ns,t}); return result;
}
bool CatalogRouter::exists(const MetadataTable &t) const {
    if (!external(t.catalog)) return internal_.exists(t);
    auto m = mount(t.catalog);
    if (!m.connector.ends_with("-local")) {
        for (const auto &entry : namespaces(t.catalog)) if (entry.name == t.ns) {
            for (const auto &table : tables(t.catalog, t.ns)) if (table.name == t.name) return true;
        }
        return false;
    }
    source_root(m.warehouse);
    try { return marker(m,directory(m,t.ns,t.name)); }
    catch (const MetadataError &e) { if (e.code == MetadataErrorCode::NotFound) return false; throw; }
}
MetadataTableDescription CatalogRouter::table(const MetadataTable &t, const std::string &version) const {
    if (!external(t.catalog)) return internal_.table(t,version);
    return read_description(prepare_description(t,version));
}
CatalogRouter::DescriptionRead CatalogRouter::prepare_description(const MetadataTable &t, const std::string &version) const {

    if(!identifier(t.catalog) || !identifier(t.ns) || !identifier(t.name))
        fail(MetadataErrorCode::Validation,"invalid source identifier");
    return {mount(t.catalog),t,version};
}
MetadataTableDescription CatalogRouter::read_description(DescriptionRead read, const std::function<void()> &cancelled) const {
    if(cancelled)cancelled();
    try {
        if (read.mount_.connector.ends_with("-local") &&
            !marker(read.mount_,directory(read.mount_,read.table_.ns,read.table_.name)))
            fail(MetadataErrorCode::NotFound, "source table marker absent");
        if(cancelled)cancelled();
        auto result=load(read.mount_,read.table_,cancelled,read.version_);
        if(cancelled)cancelled();
        return result;
    }
    catch (const fs::filesystem_error &e) { fail(MetadataErrorCode::IO,e.what()); }
}
MetadataRead CatalogRouter::plan_read(DescriptionRead source, const std::string &expected_id,
                                      int64_t revision, const std::string &request,
                                      const std::function<void()> &cancelled) const {
    if (source.mount_.connector == "hudi-cow-local" || revision <= 0 || expected_id.empty() || request.empty())
        fail(MetadataErrorCode::Unsupported, "external catalog is metadata-only without a fixed Iceberg binding");
    MetadataRead read;
    read.table = source.table_;
    read.table_id = expected_id;
    read.revision = revision;
    read.transaction_id = request;
    try {
        load(source.mount_, source.table_, cancelled, {}, &read);
    } catch (const fs::filesystem_error &e) {
        fail(MetadataErrorCode::IO, e.what());
    }
    if (cancelled) cancelled();
    return read;
}
MetadataTableDescription CatalogRouter::table_layout(const MetadataTable &t, const std::string &version) const {
    if (!external(t.catalog)) return internal_.table_layout(t,version);
    return table(t,version);
}
void CatalogRouter::refresh(const std::string &name) const {
    if (!external(name)) { internal_.refresh(name); return; }
    const auto m = mount(name);
    if (m.connector.ends_with("-local")) (void)directory(m);
    else (void)namespaces(name);
}
void CatalogRouter::change(const std::string &op, const std::string &action, const std::string &name,
                            const std::string &connector, const std::string &warehouse,
                            const std::function<void()> &lock_catalog) {
    if (!identifier(op) || !identifier(name)) fail(MetadataErrorCode::Validation,"invalid management identity");
    std::ostringstream payload; payload << "external " << std::quoted(action) << ' ' << std::quoted(name) << ' '
                                      << std::quoted(connector) << ' ' << std::quoted(warehouse);
    DB db(root_/"catalog.db");
    const auto replay = [&] {
        Row receipt(db,"SELECT payload FROM ice_management WHERE operation=?");
        receipt.bind(1,op);
        if (!receipt.next()) return false;
        if (receipt.text(0) != payload.str()) fail(MetadataErrorCode::Conflict,"management operation content changed");
        return true;
    };
    std::string canonical = warehouse;
    if (action == "attach") {
        // A replay must succeed even when the source has since disappeared.
        // Probe a new source without holding either publication lock.
        if (replay()) return;
        if (connector == "iceberg-static" && fs::path(warehouse).is_absolute()) {
            source_root(warehouse);
            canonical = fs::canonical(warehouse).string();
            (void)static_index(canonical);
        } else if (connector == "iceberg-hadoop-hdfs" || connector == "iceberg-static" || connector == "iceberg-rest") {
            if ((!warehouse.starts_with("hdfs://") &&
                 !(connector != "iceberg-hadoop-hdfs" && warehouse.starts_with("s3://"))) || warehouse.ends_with("/"))
                fail(MetadataErrorCode::Validation, "invalid external warehouse URI");
            validate_object_uri(warehouse);
            if (connector == "iceberg-rest") (void)RestReader(warehouse).list();
            else if (connector == "iceberg-static") (void)static_index(warehouse);
            else (void)hdfs_directories(warehouse);
        } else {
            if (connector!="iceberg-hadoop-local" && connector!="hudi-cow-local") fail(MetadataErrorCode::Unsupported,"unsupported external connector");
            if (!fs::path(warehouse).is_absolute()) fail(MetadataErrorCode::Validation,"warehouse must be absolute");
            source_root(warehouse);
            canonical = fs::canonical(warehouse).string();
        }
    }
    if (lock_catalog) lock_catalog();
    db.exec("BEGIN IMMEDIATE");
    try {
        if (replay()) { db.exec("ROLLBACK"); return; }
        Row local(db,"SELECT 1 FROM ice_catalogs WHERE name=?"); local.bind(1,name);
        if (local.next()) fail(MetadataErrorCode::Conflict,"name belongs to an internal catalog");
        if (action=="attach") {
            Row exists(db,"SELECT 1 FROM external_catalogs WHERE name=?"); exists.bind(1,name);
            if (exists.next()) fail(MetadataErrorCode::Conflict,"catalog name exists");
            Row insert(db,"INSERT INTO external_catalogs VALUES(lower(hex(randomblob(16))),?,?,?)");
            insert.bind(1,name);insert.bind(2,connector);insert.bind(3,canonical);insert.next();
        } else {
            Row remove(db,"DELETE FROM external_catalogs WHERE name=?"); remove.bind(1,name);remove.next();
            if (sqlite3_changes(db.db)!=1) fail(MetadataErrorCode::NotFound,"external catalog not found");
        }
        Row save(db,"INSERT INTO ice_management VALUES(?,?)");save.bind(1,op);save.bind(2,payload.str());save.next();
        try { db.exec("COMMIT"); } catch (...) { fail(MetadataErrorCode::Unknown,"external management COMMIT unknown; replay original operation"); }
    } catch (...) { sqlite3_exec(db.db,"ROLLBACK",nullptr,nullptr,nullptr);throw; }
}
void CatalogRouter::attach(const std::string &op,const std::string &name,const std::string &connector,const std::string &warehouse) { change(op,"attach",name,connector,warehouse); }
void CatalogRouter::attach(const std::string &op, const std::string &name, const std::string &connector,
                           const std::string &warehouse, const std::function<void()> &lock_catalog) {
    change(op, "attach", name, connector, warehouse, lock_catalog);
}
void CatalogRouter::detach(const std::string &op,const std::string &name) { change(op,"detach",name,"",""); }
void CatalogRouter::manage(const std::string &op,const std::string &verb,const std::string &name,const std::string &ns,const MetadataProperties &props) {
    // Acknowledged historical internal operations remain replayable even if
    // their former name has since been reused by an external attachment.
    bool replay = false;
    { DB db(root_/"catalog.db"); Row receipt(db,"SELECT 1 FROM ice_management WHERE operation=?"); receipt.bind(1,op); replay=receipt.next(); }
    if (!replay && (external(name) || (verb=="catalog-rename" && external(ns))))
        fail(MetadataErrorCode::Unsupported,"external catalog is read-only; use explicit detach");
    internal_.manage(op,verb,name,ns,props);
}
MetadataTableDescription CatalogRouter::load(const Mount &m, const MetadataTable &t,
        const std::function<void()> &cancelled, const std::string &requested, MetadataRead *scan) const {
    if(cancelled)cancelled();
    MetadataTableDescription result;
    auto &info = result.table;
    info.table = t;
    info.ownership = "external";
    info.format = m.connector == "hudi-cow-local" ? "hudi" : "iceberg";
    info.location = m.connector.ends_with("-local") ? directory(m,t.ns,t.name).string()
                                                   : m.warehouse + "/" + t.ns + "/" + t.name;
    if (info.format == "iceberg") {
        std::optional<RestReader::Definition> rest;
        if (m.connector == "iceberg-rest") {
            rest = RestReader(m.warehouse).load(t, requested,
                scan ? scan->revision : 0, m.warehouse);
            info.metadata = rest->uri;
            info.location = rest->location;
            info.revision = RestReader::revision(info.metadata);
        }
        auto io = std::make_shared<ExternalIcebergIO>(info.location);
        if (m.connector == "iceberg-static") {
            auto index = static_index(m.warehouse);
            if (!index.contains(t.ns) || !index.at(t.ns).contains(t.name))
                fail(MetadataErrorCode::NotFound, "static Iceberg table not found");
            info.metadata = index.at(t.ns).at(t.name);
            info.revision = 1;
            if (!requested.empty() && requested != info.metadata)
                fail(MetadataErrorCode::Conflict, "static Iceberg reference changed");
        } else if (m.connector != "iceberg-rest") {
            std::tie(info.revision, info.metadata) = hadoop_metadata(*io, info.location, requested,
                                                                   scan ? scan->revision : 0, cancelled);
        }
        if (cancelled) cancelled();
        std::shared_ptr<iceberg::TableMetadata> md = take(iceberg::TableMetadataUtil::Read(*io, info.metadata));
        if (rest && (md->table_uuid != rest->uuid || md->location != rest->location ||
                     (rest->schema && md->current_schema_id != *rest->schema) ||
                     (rest->snapshot && md->current_snapshot_id != *rest->snapshot)))
            fail(MetadataErrorCode::Conflict, "Iceberg REST metadata identity mismatch");
        info.schema_id = md->current_schema_id;
        info.snapshot=md->current_snapshot_id>0?md->current_snapshot_id:0;
        auto [logical, storage_schema] = iceberg_schemas(*take(md->Schema()));
        info.schema = std::move(logical);
        if (storage_schema!=managed_storage_schema(info.schema)) info.storage_schema = std::move(storage_schema);
        result.source_identity=md->table_uuid;result.definition_version=info.metadata;
        info.table_id = m.id + ":" + md->table_uuid;
        if (md->format_version == 2) result.capabilities.push_back("table.scan");
        if (scan) plan_iceberg_files(info, md, io, *scan, cancelled);
        result.layout.default_spec_id=md->default_spec_id;
        for (const auto &spec:md->partition_specs) {
            MetadataPartitionSpec value;value.spec_id=spec->spec_id();
            for (const auto &field:spec->fields()) value.fields.push_back({field.source_id(),field.field_id(),std::string(field.name()),field.transform()->ToString()});
            result.layout.specs.push_back(std::move(value));
        }
    } else {
        if (!requested.empty() || scan) fail(MetadataErrorCode::Unsupported, "external Hudi is metadata-only");
        const fs::path dir(info.location);
        Temporary tmp(lemo::get_environment("LEMO_METADATA_WAREHOUSE_URI") ? fs::temp_directory_path() : root_); auto output=tmp.path/"description.wire";
        hudi(hudi_bridge_,dir,output,tmp.path/"bridge.log",cancelled);
        if(cancelled)cancelled();
        std::istringstream in(text_file(output));std::string magic;int version=0;in>>magic>>version;
        if (magic=="LEMO_HUDI_METADATA_ERROR") {
            std::string message;in>>std::quoted(message);fail(version==6?MetadataErrorCode::Unsupported:MetadataErrorCode::IO,message);
        }
        if (magic!="LEMO_HUDI_METADATA" || version!=1 || !(in>>std::quoted(result.source_identity)>>std::quoted(result.definition_version)))
            fail(MetadataErrorCode::IO,"invalid native Hudi metadata response");
        info.schema=metadata_schema(in);in>>std::ws;
        if (!in.eof()) fail(MetadataErrorCode::IO,"trailing native Hudi metadata response");
        info.metadata=(dir/".hoodie").string();result.layout.specs.push_back({0,{}});
    }
    if (result.source_identity.empty() || result.definition_version.empty()) fail(MetadataErrorCode::IO,"source identity/version missing");
    info.table_id=m.id+":"+result.source_identity;
    result.capabilities.insert(result.capabilities.begin(), {"table.describe", "layout.describe"});
    if (info.format=="hudi") {
        result.capabilities.push_back("schema.ids.definition-local");
        result.capabilities.push_back("table.identity.config-fingerprint");
    }
    return result;
}
} // namespace lemo::metadata
